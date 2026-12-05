//! Stage 11C: replication. A master and a replica (often with a different number of shard
//! threads): full sync of a data set written before `REPLICAOF`, live writes, writes during the
//! full sync, cross-shard transactions, expiry sent as `DEL`, `READONLY` on the replica, partial
//! resync after a short disconnect, full resync when the backlog lost the gap, promotion with
//! `REPLICAOF NO ONE`, `--replicaof`.

mod common;

use common::TestServer;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

#[derive(Debug, PartialEq, Clone)]
enum R {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Arr(Option<Vec<R>>),
}

fn ok() -> R {
    R::Simple("OK".into())
}

struct Client(BufReader<TcpStream>);

impl Client {
    fn connect(srv: &TestServer) -> Self {
        let s = TcpStream::connect(("127.0.0.1", srv.port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        Client(BufReader::new(s))
    }

    fn encode(args: &[&str]) -> Vec<u8> {
        let mut v = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            v.extend(format!("${}\r\n", a.len()).bytes());
            v.extend_from_slice(a.as_bytes());
            v.extend(b"\r\n");
        }
        v
    }

    fn send(&mut self, args: &[&str]) {
        self.0.get_mut().write_all(&Self::encode(args)).unwrap();
    }

    fn line(&mut self) -> String {
        let mut l = String::new();
        self.0.read_line(&mut l).unwrap();
        assert!(l.ends_with("\r\n"), "bad line {l:?}");
        l.truncate(l.len() - 2);
        l
    }

    fn read(&mut self) -> R {
        let l = self.line();
        let (t, rest) = l.split_at(1);
        match t {
            "+" => R::Simple(rest.into()),
            "-" => R::Err(rest.into()),
            ":" => R::Int(rest.parse().unwrap()),
            "$" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return R::Bulk(None);
                }
                let mut buf = vec![0; n as usize + 2];
                self.0.read_exact(&mut buf).unwrap();
                buf.truncate(n as usize);
                R::Bulk(Some(buf))
            }
            "*" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return R::Arr(None);
                }
                R::Arr(Some((0..n).map(|_| self.read()).collect()))
            }
            _ => panic!("bad reply {l:?}"),
        }
    }

    fn cmd(&mut self, args: &[&str]) -> R {
        self.send(args);
        self.read()
    }

    /// Send all commands, then read all replies.
    fn pipeline(&mut self, cmds: &[Vec<String>]) -> Vec<R> {
        let mut buf = Vec::new();
        for c in cmds {
            let a: Vec<&str> = c.iter().map(String::as_str).collect();
            buf.extend(Self::encode(&a));
        }
        self.0.get_mut().write_all(&buf).unwrap();
        cmds.iter().map(|_| self.read()).collect()
    }

    fn info(&mut self) -> String {
        match self.cmd(&["INFO"]) {
            R::Bulk(Some(s)) => String::from_utf8(s).unwrap(),
            r => panic!("INFO: {r:?}"),
        }
    }

    fn info_field(&mut self, field: &str) -> String {
        let info = self.info();
        info.lines()
            .find_map(|l| l.strip_prefix(&format!("{field}:")))
            .unwrap_or_else(|| panic!("no {field} in INFO"))
            .to_string()
    }

    fn info_num(&mut self, field: &str) -> i64 {
        self.info_field(field).parse().unwrap()
    }

    fn get(&mut self, k: &str) -> Option<String> {
        match self.cmd(&["GET", k]) {
            R::Bulk(b) => b.map(|v| String::from_utf8(v).unwrap()),
            r => panic!("GET {k}: {r:?}"),
        }
    }
}

fn bulk_str(r: &R) -> Option<String> {
    match r {
        R::Bulk(b) => b.as_ref().map(|v| String::from_utf8(v.clone()).unwrap()),
        r => panic!("not a bulk: {r:?}"),
    }
}

fn int(r: R) -> i64 {
    match r {
        R::Int(n) => n,
        r => panic!("not an integer: {r:?}"),
    }
}

/// Every string key of the selected database with its value (KEYS, then MGET in chunks).
fn dump(c: &mut Client) -> BTreeMap<String, String> {
    let R::Arr(Some(keys)) = c.cmd(&["KEYS", "*"]) else {
        panic!("KEYS")
    };
    let keys: Vec<String> = keys.iter().map(|k| bulk_str(k).unwrap()).collect();
    let mut m = BTreeMap::new();
    for chunk in keys.chunks(500) {
        let mut args = vec!["MGET"];
        args.extend(chunk.iter().map(String::as_str));
        let R::Arr(Some(vals)) = c.cmd(&args) else {
            panic!("MGET")
        };
        for (k, v) in chunk.iter().zip(vals) {
            if let Some(v) = bulk_str(&v) {
                m.insert(k.clone(), v);
            }
        }
    }
    m
}

fn start(n: usize) -> TestServer {
    TestServer::start_threads(n, &[])
}

/// Make `replica` a replica of `master` and wait until it is in sync.
fn attach(replica: &TestServer, master: &TestServer) {
    let mut r = Client::connect(replica);
    assert_eq!(
        r.cmd(&["REPLICAOF", "127.0.0.1", &master.port.to_string()]),
        ok()
    );
    wait_sync(master);
}

/// Wait until every replica of `master` acknowledged everything written so far.
fn wait_sync(master: &TestServer) {
    let mut m = Client::connect(master);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let want = m.info_num("connected_slaves");
        if want == 0 {
            sleep(Duration::from_millis(10));
        } else if int(m.cmd(&["WAIT", &want.to_string(), "200"])) >= want {
            return;
        }
        assert!(Instant::now() < deadline, "the replica never caught up");
    }
}

/// Load a mixed data set on the master: strings in db 0 and db 3, a hash, a list, a set, a
/// sorted set, keys with a TTL.
fn load_dataset(m: &mut Client, n: usize) {
    let cmds: Vec<Vec<String>> = (0..n)
        .map(|i| vec!["SET".into(), format!("k{i}"), format!("v{i}")])
        .collect();
    assert!(m.pipeline(&cmds).iter().all(|r| *r == ok()));
    assert_eq!(m.cmd(&["HSET", "h", "f1", "a", "f2", "b"]), R::Int(2));
    assert_eq!(m.cmd(&["RPUSH", "l", "x", "y", "z"]), R::Int(3));
    assert_eq!(m.cmd(&["SADD", "s", "1", "2", "three"]), R::Int(3));
    assert_eq!(m.cmd(&["ZADD", "z", "1.5", "a", "2", "b"]), R::Int(2));
    assert_eq!(m.cmd(&["SET", "ttl", "t", "EX", "1000"]), ok());
    assert_eq!(m.cmd(&["SELECT", "3"]), ok());
    assert_eq!(m.cmd(&["SET", "db3", "x"]), ok());
    assert_eq!(m.cmd(&["SELECT", "0"]), ok());
}

fn check_types(r: &mut Client) {
    assert_eq!(r.cmd(&["HGET", "h", "f2"]), R::Bulk(Some(b"b".to_vec())));
    assert_eq!(
        r.cmd(&["LRANGE", "l", "0", "-1"]),
        R::Arr(Some(vec![
            R::Bulk(Some(b"x".to_vec())),
            R::Bulk(Some(b"y".to_vec())),
            R::Bulk(Some(b"z".to_vec()))
        ]))
    );
    assert_eq!(r.cmd(&["SCARD", "s"]), R::Int(3));
    assert_eq!(r.cmd(&["ZSCORE", "z", "a"]), R::Bulk(Some(b"1.5".to_vec())));
    let ttl = int(r.cmd(&["TTL", "ttl"]));
    assert!((990..=1000).contains(&ttl), "ttl {ttl}");
    assert_eq!(r.cmd(&["SELECT", "3"]), ok());
    assert_eq!(r.get("db3").as_deref(), Some("x"));
    assert_eq!(r.cmd(&["SELECT", "0"]), ok());
}

/// Full sync of a data set written before REPLICAOF, then live writes (including a
/// cross-shard MSET, a transaction and FLUSHDB of another database).
fn full_sync_and_live(master_n: usize, replica_n: usize) {
    let master = start(master_n);
    let replica = start(replica_n);
    let mut m = Client::connect(&master);
    load_dataset(&mut m, 3000);
    attach(&replica, &master);
    let mut r = Client::connect(&replica);
    assert_eq!(dump(&mut r), dump(&mut m));
    check_types(&mut r);
    let mut ri = r.info();
    assert!(ri.contains("role:slave"), "{ri}");
    assert!(ri.contains("master_link_status:up"), "{ri}");
    let mi = m.info();
    assert!(mi.contains("connected_slaves:1"), "{mi}");
    assert!(mi.contains("state=online"), "{mi}");

    // Live writes.
    assert_eq!(m.cmd(&["SET", "live", "1"]), ok());
    assert_eq!(m.cmd(&["INCRBY", "counter", "5"]), R::Int(5));
    assert_eq!(m.cmd(&["DEL", "k1", "k2", "k3"]), R::Int(3));
    assert_eq!(
        m.cmd(&[
            "MSET", "m1", "a", "m2", "b", "m3", "c", "m4", "d", "m5", "e"
        ]),
        ok()
    );
    assert_eq!(m.cmd(&["HSET", "h", "f3", "c"]), R::Int(1));
    assert_eq!(m.cmd(&["LPOP", "l"]), R::Bulk(Some(b"x".to_vec())));
    assert_eq!(m.cmd(&["RENAME", "k10", "renamed"]), ok());
    assert_eq!(m.cmd(&["MULTI"]), ok());
    for k in ["t1", "t2", "t3", "t4"] {
        assert_eq!(m.cmd(&["SET", k, "tx"]), R::Simple("QUEUED".into()));
    }
    assert!(matches!(m.cmd(&["EXEC"]), R::Arr(Some(_))));
    assert_eq!(m.cmd(&["SELECT", "3"]), ok());
    assert_eq!(m.cmd(&["FLUSHDB"]), ok());
    assert_eq!(m.cmd(&["SET", "after", "flush"]), ok());
    assert_eq!(m.cmd(&["SELECT", "0"]), ok());
    wait_sync(&master);
    assert_eq!(dump(&mut r), dump(&mut m));
    assert_eq!(r.cmd(&["HLEN", "h"]), R::Int(3));
    assert_eq!(r.cmd(&["LLEN", "l"]), R::Int(2));
    assert_eq!(r.cmd(&["SELECT", "3"]), ok());
    assert_eq!(r.get("db3"), None);
    assert_eq!(r.get("after").as_deref(), Some("flush"));
    assert_eq!(r.cmd(&["SELECT", "0"]), ok());
    // FLUSHALL with the data of every master shard.
    assert_eq!(m.cmd(&["FLUSHALL"]), ok());
    assert_eq!(m.cmd(&["SET", "x", "1"]), ok());
    assert_eq!(m.cmd(&["SET", "y", "2"]), ok());
    wait_sync(&master);
    assert_eq!(int(r.cmd(&["DBSIZE"])), 2);
    assert_eq!(dump(&mut r), dump(&mut m));
    ri = r.info();
    let off_r: i64 = field(&ri, "master_repl_offset");
    let off_m: i64 = field(&m.info(), "master_repl_offset");
    assert_eq!(off_r, off_m);
}

fn field(info: &str, name: &str) -> i64 {
    info.lines()
        .find_map(|l| l.strip_prefix(&format!("{name}:")))
        .unwrap_or_else(|| panic!("no {name}"))
        .parse()
        .unwrap()
}

#[test]
fn full_sync_and_live_writes_1_to_4() {
    full_sync_and_live(1, 4);
}

#[test]
fn full_sync_and_live_writes_4_to_1() {
    full_sync_and_live(4, 1);
}

#[test]
fn full_sync_and_live_writes_env_to_3() {
    full_sync_and_live(common::threads(), 3);
}

/// Writes made while the snapshot is streamed (before, during and after the cut) all reach
/// the replica.
fn writes_during_sync(master_n: usize, replica_n: usize) {
    let master = start(master_n);
    let replica = start(replica_n);
    let mut m = Client::connect(&master);
    for b in 0..20 {
        let cmds: Vec<Vec<String>> = (0..1000)
            .map(|i| {
                let k = b * 1000 + i;
                vec!["SET".into(), format!("k{k}"), format!("v{k}")]
            })
            .collect();
        m.pipeline(&cmds);
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(AtomicU64::new(0));
    let writers: Vec<_> = (0..2)
        .map(|w| {
            let stop = Arc::clone(&stop);
            let writes = Arc::clone(&writes);
            let port = master.port;
            std::thread::spawn(move || {
                let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                let mut c = Client(BufReader::new(s));
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    // Overwrites of old keys (saved by the snapshot hook), new keys, counters,
                    // deletes.
                    let k = format!("k{}", (i * 7919 + w) % 20_000);
                    c.cmd(&["SET", &k, &format!("w{w}-{i}")]);
                    c.cmd(&["SET", &format!("new{w}-{i}"), "n"]);
                    c.cmd(&["INCR", &format!("c{}", i % 50)]);
                    if i.is_multiple_of(10) {
                        c.cmd(&["DEL", &format!("k{}", (i * 31 + 7) % 20_000)]);
                    }
                    i += 1;
                    writes.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    sleep(Duration::from_millis(100));
    let mut r = Client::connect(&replica);
    assert_eq!(
        r.cmd(&["REPLICAOF", "127.0.0.1", &master.port.to_string()]),
        ok()
    );
    // Keep writing until the replica has loaded the snapshot, and a bit longer.
    let deadline = Instant::now() + Duration::from_secs(60);
    while r.info_field("master_link_status") != "up" {
        assert!(Instant::now() < deadline, "sync never finished");
        sleep(Duration::from_millis(20));
    }
    sleep(Duration::from_millis(200));
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        w.join().unwrap();
    }
    assert!(writes.load(Ordering::Relaxed) > 0);
    wait_sync(&master);
    let (dm, dr) = (dump(&mut m), dump(&mut r));
    assert_eq!(dm.len(), dr.len());
    assert!(dm == dr, "replica differs from master");
}

#[test]
fn writes_during_full_sync_are_not_lost_1_to_4() {
    writes_during_sync(1, 4);
}

#[test]
fn writes_during_full_sync_are_not_lost_4_to_2() {
    writes_during_sync(4, 2);
}

/// Master with one shard: its transactions are single groups in the stream; on a replica
/// with 4 shards they run as cross-shard transactions there, so a reader on the replica never
/// sees a half-applied transfer.
#[test]
fn transactions_stay_atomic_on_replica() {
    let master = start(1);
    let replica = start(4);
    let mut m = Client::connect(&master);
    const ACCOUNTS: usize = 8;
    let keys: Vec<String> = (0..ACCOUNTS).map(|i| format!("acct{i}")).collect();
    for k in &keys {
        assert_eq!(m.cmd(&["SET", k, "100"]), ok());
    }
    attach(&replica, &master);
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let stop = Arc::clone(&stop);
        let keys = keys.clone();
        let port = master.port;
        std::thread::spawn(move || {
            let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
            let mut c = Client(BufReader::new(s));
            let mut i = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let (a, b) = (&keys[i % ACCOUNTS], &keys[(i * 3 + 1) % ACCOUNTS]);
                c.cmd(&["MULTI"]);
                c.cmd(&["DECRBY", a, "7"]);
                c.cmd(&["INCRBY", b, "7"]);
                assert!(matches!(c.cmd(&["EXEC"]), R::Arr(Some(_))));
                // A cross-key MSET too (one command).
                c.cmd(&["MSET", "p", &i.to_string(), "q", &i.to_string()]);
                i += 1;
            }
            i
        })
    };
    let mut r = Client::connect(&replica);
    let mut args = vec!["MGET"];
    args.extend(keys.iter().map(String::as_str));
    let start_t = Instant::now();
    let mut reads = 0;
    while start_t.elapsed() < Duration::from_secs(2) {
        let R::Arr(Some(vals)) = r.cmd(&args) else {
            panic!("MGET")
        };
        let sum: i64 = vals
            .iter()
            .map(|v| bulk_str(v).unwrap().parse::<i64>().unwrap())
            .sum();
        assert_eq!(sum, 100 * ACCOUNTS as i64, "a transfer is half applied");
        let R::Arr(Some(pq)) = r.cmd(&["MGET", "p", "q"]) else {
            panic!("MGET")
        };
        assert_eq!(pq[0], pq[1], "MSET half applied");
        reads += 1;
    }
    stop.store(true, Ordering::Relaxed);
    let transfers = writer.join().unwrap();
    assert!(
        transfers > 10 && reads > 10,
        "{transfers} transfers, {reads} reads"
    );
    wait_sync(&master);
    assert_eq!(dump(&mut r), dump(&mut m));
}

/// Master with 4 shards: cross-shard MSET and MULTI arrive completely (one group per master
/// shard; see COMPAT.md for atomicity).
#[test]
fn cross_shard_commands_of_a_sharded_master_arrive_completely() {
    let master = start(4);
    let replica = start(2);
    attach(&replica, &master);
    let mut m = Client::connect(&master);
    let mut args: Vec<String> = vec!["MSET".into()];
    for i in 0..40 {
        args.push(format!("ms{i}"));
        args.push(format!("{i}"));
    }
    let a: Vec<&str> = args.iter().map(String::as_str).collect();
    assert_eq!(m.cmd(&a), ok());
    assert_eq!(m.cmd(&["MULTI"]), ok());
    for i in 0..20 {
        m.cmd(&["INCRBY", &format!("tx{i}"), &i.to_string()]);
    }
    m.cmd(&["RENAME", "ms0", "renamed0"]);
    assert!(matches!(m.cmd(&["EXEC"]), R::Arr(Some(_))));
    assert_eq!(
        m.cmd(&["SUNIONSTORE", "u", "nosuch1", "nosuch2"]),
        R::Int(0)
    );
    assert_eq!(m.cmd(&["SADD", "s1", "a", "b"]), R::Int(2));
    assert_eq!(m.cmd(&["SADD", "s2", "c"]), R::Int(1));
    assert_eq!(m.cmd(&["SUNIONSTORE", "u", "s1", "s2"]), R::Int(3));
    wait_sync(&master);
    let mut r = Client::connect(&replica);
    assert_eq!(dump(&mut r), dump(&mut m));
    assert_eq!(r.cmd(&["SCARD", "u"]), R::Int(3));
}

/// The replica never expires keys itself: reads hide an expired key, but it stays until the
/// master's `DEL` arrives. The master is stopped (SIGSTOP) to hold that `DEL` back.
#[test]
fn expiry_is_propagated_as_del() {
    let master = start(common::threads());
    let replica = start(2);
    attach(&replica, &master);
    let mut m = Client::connect(&master);
    let mut r = Client::connect(&replica);
    assert_eq!(m.cmd(&["SET", "gone", "v", "PX", "400"]), ok());
    assert_eq!(m.cmd(&["SET", "stays", "v"]), ok());
    wait_sync(&master);
    assert_eq!(r.get("gone").as_deref(), Some("v"));
    let stop = |sig: &str| {
        let st = std::process::Command::new("kill")
            .args([sig, &master.pid().to_string()])
            .status()
            .unwrap();
        assert!(st.success());
    };
    stop("-STOP");
    sleep(Duration::from_millis(600));
    let hidden = r.get("gone");
    let size = int(r.cmd(&["DBSIZE"]));
    let ttl = int(r.cmd(&["PTTL", "gone"]));
    stop("-CONT");
    assert_eq!(
        hidden, None,
        "an expired key is hidden from reads on the replica"
    );
    assert_eq!(size, 2, "the replica must not delete it by itself");
    assert_eq!(ttl, -2);
    // The master's active expiry deletes it and sends DEL.
    let deadline = Instant::now() + Duration::from_secs(10);
    while int(r.cmd(&["DBSIZE"])) != 1 {
        assert!(Instant::now() < deadline, "DEL never arrived");
        sleep(Duration::from_millis(20));
    }
    assert_eq!(r.get("stays").as_deref(), Some("v"));
    // Lazy expiry on the master (a read) is propagated too.
    assert_eq!(m.cmd(&["SET", "lazy", "v", "PX", "50"]), ok());
    wait_sync(&master);
    sleep(Duration::from_millis(100));
    assert_eq!(m.get("lazy"), None);
    wait_sync(&master);
    assert_eq!(int(r.cmd(&["EXISTS", "lazy"])), 0);
    assert_eq!(int(r.cmd(&["DBSIZE"])), 1);
}

#[test]
fn replica_rejects_writes() {
    let master = start(common::threads());
    let replica = start(common::threads());
    let mut m = Client::connect(&master);
    assert_eq!(m.cmd(&["SET", "k", "v"]), ok());
    attach(&replica, &master);
    let mut r = Client::connect(&replica);
    let ro = |x: R| matches!(x, R::Err(e) if e.starts_with("READONLY"));
    assert!(ro(r.cmd(&["SET", "k", "x"])));
    assert!(ro(r.cmd(&["DEL", "k"])));
    assert!(ro(r.cmd(&["MSET", "a", "1", "b", "2"])));
    assert!(ro(r.cmd(&["FLUSHALL"])));
    assert!(ro(r.cmd(&["EXPIRE", "k", "10"])));
    assert!(ro(r.cmd(&["REPLFLUSH", "1", "0", "ALL"])));
    // Pipelined writes are refused one by one, reads in between are answered.
    let rs = r.pipeline(&[
        vec!["SET".into(), "a".into(), "1".into()],
        vec!["GET".into(), "k".into()],
        vec!["INCR".into(), "n".into()],
    ]);
    assert!(ro(rs[0].clone()) && ro(rs[2].clone()), "{rs:?}");
    assert_eq!(rs[1], R::Bulk(Some(b"v".to_vec())));
    // A transaction with a write is aborted.
    assert_eq!(r.cmd(&["MULTI"]), ok());
    assert!(ro(r.cmd(&["SET", "k", "y"])));
    assert_eq!(r.cmd(&["GET", "k"]), R::Simple("QUEUED".into()));
    assert!(matches!(r.cmd(&["EXEC"]), R::Err(e) if e.starts_with("EXECABORT")));
    // Read-only transactions work.
    assert_eq!(r.cmd(&["MULTI"]), ok());
    r.cmd(&["GET", "k"]);
    assert_eq!(
        r.cmd(&["EXEC"]),
        R::Arr(Some(vec![R::Bulk(Some(b"v".to_vec()))]))
    );
    assert_eq!(r.get("k").as_deref(), Some("v"));
    assert_eq!(int(r.cmd(&["DBSIZE"])), 1);
    // ROLE on both sides.
    let R::Arr(Some(role)) = r.cmd(&["ROLE"]) else {
        panic!("ROLE")
    };
    assert_eq!(role[0], R::Bulk(Some(b"slave".to_vec())));
    assert_eq!(role[3], R::Bulk(Some(b"connected".to_vec())));
    let R::Arr(Some(role)) = m.cmd(&["ROLE"]) else {
        panic!("ROLE")
    };
    assert_eq!(role[0], R::Bulk(Some(b"master".to_vec())));
    assert!(matches!(&role[2], R::Arr(Some(v)) if v.len() == 1));
    assert!(matches!(r.cmd(&["WAIT", "1", "0"]), R::Err(_)));
}

/// A short disconnect: the replica continues from its offset with only the missing part.
fn partial_resync(master_n: usize, replica_n: usize) {
    let master = start(master_n);
    let replica = start(replica_n);
    let mut m = Client::connect(&master);
    load_dataset(&mut m, 500);
    attach(&replica, &master);
    let mut r = Client::connect(&replica);
    for round in 0..2 {
        // Cut the link from the replica's side, then from the master's side.
        let side = if round == 0 { &mut r } else { &mut m };
        let what = if round == 0 { "master" } else { "replica" };
        assert_eq!(side.cmd(&["CLIENT", "KILL", "TYPE", what]), R::Int(1));
        let cmds: Vec<Vec<String>> = (0..300)
            .map(|i| vec!["SET".into(), format!("gap{round}-{i}"), format!("{i}")])
            .collect();
        m.pipeline(&cmds);
        m.cmd(&["DEL", "k5"]);
        m.cmd(&["HSET", "h", &format!("r{round}"), "x"]);
        let deadline = Instant::now() + Duration::from_secs(20);
        while m.info_num("sync_partial_ok") < round + 1 {
            assert!(Instant::now() < deadline, "no partial resync");
            sleep(Duration::from_millis(20));
        }
        wait_sync(&master);
        assert_eq!(dump(&mut r), dump(&mut m));
        assert_eq!(r.cmd(&["HLEN", "h"]), R::Int(3 + round));
    }
    assert_eq!(m.info_num("sync_full"), 1);
    assert_eq!(m.info_num("sync_partial_err"), 0);
}

#[test]
fn partial_resync_after_short_disconnect_1_to_3() {
    partial_resync(1, 3);
}

#[test]
fn partial_resync_after_short_disconnect_4_to_1() {
    partial_resync(4, 1);
}

/// The gap no longer fits in the backlog: a full resync, and the data is still right.
#[test]
fn full_resync_when_the_backlog_lost_the_gap() {
    let master = TestServer::start_threads(
        common::threads(),
        &["--repl-backlog-size".into(), "16kb".into()],
    );
    let replica = start(2);
    let mut m = Client::connect(&master);
    load_dataset(&mut m, 100);
    attach(&replica, &master);
    let mut r = Client::connect(&replica);
    assert_eq!(r.cmd(&["CLIENT", "KILL", "TYPE", "master"]), R::Int(1));
    // Far more than 16 KB right away (the replica reconnects after ~100 ms).
    let big = "x".repeat(1000);
    let cmds: Vec<Vec<String>> = (0..100)
        .map(|i| vec!["SET".into(), format!("big{i}"), big.clone()])
        .collect();
    m.pipeline(&cmds);
    let deadline = Instant::now() + Duration::from_secs(20);
    while m.info_num("sync_full") < 2 {
        assert!(Instant::now() < deadline, "no full resync");
        sleep(Duration::from_millis(20));
    }
    wait_sync(&master);
    assert_eq!(dump(&mut r), dump(&mut m));
    assert_eq!(m.info_num("sync_partial_err"), 1);
    check_types(&mut r);
}

#[test]
fn replicaof_no_one_promotes() {
    let master = start(common::threads());
    let replica = start(3);
    let mut m = Client::connect(&master);
    assert_eq!(m.cmd(&["SET", "a", "1"]), ok());
    attach(&replica, &master);
    let mut r = Client::connect(&replica);
    let old_id = r.info_field("master_replid");
    assert_eq!(r.cmd(&["REPLICAOF", "NO", "ONE"]), ok());
    assert_eq!(r.info_field("role"), "master");
    assert_ne!(r.info_field("master_replid"), old_id);
    assert_eq!(r.cmd(&["SET", "b", "2"]), ok());
    assert_eq!(r.get("a").as_deref(), Some("1"));
    // The old master's writes do not arrive any more.
    assert_eq!(m.cmd(&["SET", "a", "changed"]), ok());
    sleep(Duration::from_millis(200));
    assert_eq!(r.get("a").as_deref(), Some("1"));
    let deadline = Instant::now() + Duration::from_secs(10);
    while m.info_num("connected_slaves") != 0 {
        assert!(Instant::now() < deadline, "the old link stays");
        sleep(Duration::from_millis(20));
    }
    // Expiry works normally again on the promoted server.
    assert_eq!(r.cmd(&["SET", "e", "v", "PX", "30"]), ok());
    sleep(Duration::from_millis(60));
    assert_eq!(r.get("e"), None);
    assert_eq!(int(r.cmd(&["DBSIZE"])), 2);
    // And it can become a replica again (a full sync replaces its data).
    attach(&replica, &master);
    assert_eq!(r.get("a").as_deref(), Some("changed"));
    assert_eq!(r.get("b"), None);
}

/// `--replicaof` at startup; the master has the AOF on (the stream is the AOF buffer) and
/// rewrites it meanwhile.
#[test]
fn replicaof_argument_and_master_with_aof() {
    let dir = std::env::temp_dir().join(format!("rudis-repl-aof-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let master = TestServer::start_threads(
        common::threads(),
        &[
            "--appendonly".into(),
            "yes".into(),
            "--dir".into(),
            dir.to_string_lossy().into_owned(),
        ],
    );
    let mut m = Client::connect(&master);
    load_dataset(&mut m, 1000);
    let replica = TestServer::start_threads(
        2,
        &[
            "--replicaof".into(),
            "127.0.0.1".into(),
            master.port.to_string(),
        ],
    );
    wait_sync(&master);
    let mut r = Client::connect(&replica);
    assert_eq!(dump(&mut r), dump(&mut m));
    assert!(matches!(m.cmd(&["BGREWRITEAOF"]), R::Simple(_)));
    for i in 0..200 {
        m.cmd(&["SET", &format!("after{i}"), "x"]);
    }
    wait_sync(&master);
    assert_eq!(dump(&mut r), dump(&mut m));
    drop(replica);
    drop(master);
    let _ = std::fs::remove_dir_all(&dir);
}
