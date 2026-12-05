//! Stage 9: what needs several shards to cooperate (always run with at least 4 shard threads):
//! cross-shard MULTI/EXEC and WATCH under the global barrier, atomic cross-shard multi-key
//! commands, blocking commands on keys of several shards, pipeline grouping per shard, and 1000
//! concurrent clients.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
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

fn b(s: &str) -> R {
    R::Bulk(Some(s.as_bytes().to_vec()))
}
fn ok() -> R {
    R::Simple("OK".into())
}
fn int(n: i64) -> R {
    R::Int(n)
}
fn arr(v: Vec<R>) -> R {
    R::Arr(Some(v))
}
fn bulks(v: &[&str]) -> R {
    arr(v.iter().map(|s| b(s)).collect())
}
fn queued() -> R {
    R::Simple("QUEUED".into())
}

struct Client(BufReader<TcpStream>);

impl Client {
    fn connect(srv: &common::TestServer) -> Self {
        let s = TcpStream::connect(("127.0.0.1", srv.port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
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

    /// True if nothing arrives within `ms` (the client is still blocked).
    fn silent_for(&mut self, ms: u64) -> bool {
        self.0
            .get_ref()
            .set_read_timeout(Some(Duration::from_millis(ms)))
            .unwrap();
        let r = self.0.fill_buf().map(|b| b.is_empty());
        self.0
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        match r {
            Ok(eof) => {
                assert!(!eof, "connection closed");
                false
            }
            Err(_) => true,
        }
    }
}

fn start() -> common::TestServer {
    common::TestServer::start_threads(common::threads().max(4), &[])
}

/// Keys `k0` .. `k{n-1}`: with 4 shards they spread over all of them.
fn keys(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i}")).collect()
}

fn info_num(c: &mut Client, field: &str) -> i64 {
    let R::Bulk(Some(s)) = c.cmd(&["info"]) else {
        panic!("info")
    };
    let s = String::from_utf8(s).unwrap();
    s.lines()
        .find_map(|l| l.strip_prefix(&format!("{field}:")))
        .unwrap_or_else(|| panic!("no {field} in INFO"))
        .trim()
        .parse()
        .unwrap()
}

fn wait_blocked(c: &mut Client, n: i64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while info_num(c, "blocked_clients") != n {
        assert!(
            Instant::now() < deadline,
            "blocked_clients never reached {n}"
        );
        sleep(Duration::from_millis(5));
    }
}

// ---------------- transactions ----------------

#[test]
fn cross_shard_exec_is_atomic() {
    let srv = start();
    let ks = keys("acct", 8);
    let mut setup = Client::connect(&srv);
    for k in &ks {
        assert_eq!(setup.cmd(&["set", k, "0"]), ok());
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let (port, ks, stop) = (srv.port, ks.clone(), Arc::clone(&stop));
            std::thread::spawn(move || {
                let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                let mut c = Client(BufReader::new(s));
                let mut n = 0;
                while !stop.load(Ordering::Relaxed) {
                    assert_eq!(c.cmd(&["multi"]), ok());
                    for k in &ks {
                        assert_eq!(c.cmd(&["incr", k]), queued());
                    }
                    let R::Arr(Some(r)) = c.cmd(&["exec"]) else {
                        panic!("exec")
                    };
                    assert_eq!(r.len(), ks.len());
                    n += 1;
                }
                n
            })
        })
        .collect();
    // A reader sees every key with the same value: no transaction is seen half-done.
    let mut r = Client::connect(&srv);
    let deadline = Instant::now() + Duration::from_millis(1500);
    let mut reads = 0;
    while Instant::now() < deadline {
        r.send(&["multi"]);
        for k in &ks {
            r.send(&["get", k]);
        }
        r.send(&["exec"]);
        for _ in 0..=ks.len() {
            r.read();
        }
        let R::Arr(Some(vals)) = r.read() else {
            panic!("exec")
        };
        assert!(vals.windows(2).all(|w| w[0] == w[1]), "{vals:?}");
        reads += 1;
    }
    stop.store(true, Ordering::Relaxed);
    let total: i64 = writers.into_iter().map(|t| t.join().unwrap()).sum();
    assert!(total > 0 && reads > 0);
    for k in &ks {
        assert_eq!(r.cmd(&["get", k]), b(&total.to_string()));
    }
}

#[test]
fn watch_across_shards() {
    let srv = start();
    let mut c = Client::connect(&srv);
    let mut other = Client::connect(&srv);
    let ks = keys("w", 8);
    let mut watch: Vec<&str> = vec!["watch"];
    watch.extend(ks.iter().map(String::as_str));

    // Untouched: EXEC runs (the queued keys are on other shards than some watched ones).
    assert_eq!(c.cmd(&watch), ok());
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["set", "w0", "a"]), queued());
    assert_eq!(c.cmd(&["set", "w7", "b"]), queued());
    assert_eq!(c.cmd(&["exec"]), arr(vec![ok(), ok()]));

    // Any watched key changed by another client, on any shard: EXEC fails.
    for k in &ks {
        assert_eq!(c.cmd(&watch), ok());
        assert_eq!(other.cmd(&["set", k, "changed"]), ok());
        assert_eq!(c.cmd(&["multi"]), ok());
        assert_eq!(c.cmd(&["set", "w0", "mine"]), queued());
        assert_eq!(c.cmd(&["set", "w5", "mine"]), queued());
        assert_eq!(c.cmd(&["exec"]), R::Arr(None), "{k}");
    }
    assert_eq!(c.cmd(&["get", "w5"]), b("changed"));

    // UNWATCH drops watches on every shard; so does EXEC (the next one succeeds).
    assert_eq!(c.cmd(&watch), ok());
    assert_eq!(c.cmd(&["unwatch"]), ok());
    other.cmd(&["set", "w3", "x"]);
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["get", "w3"]), queued());
    assert_eq!(c.cmd(&["get", "w6"]), queued());
    assert_eq!(c.cmd(&["exec"]), arr(vec![b("x"), b("changed")]));

    // A transaction aborted at queue time drops remote watches too.
    assert_eq!(c.cmd(&watch), ok());
    assert_eq!(c.cmd(&["multi"]), ok());
    assert!(matches!(c.cmd(&["nosuchcommand"]), R::Err(_)));
    assert!(matches!(c.cmd(&["exec"]), R::Err(e) if e.starts_with("EXECABORT")));
    other.cmd(&["set", "w2", "y"]);
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["set", "w1", "z"]), queued());
    assert_eq!(c.cmd(&["set", "w4", "z"]), queued());
    assert_eq!(c.cmd(&["exec"]), arr(vec![ok(), ok()]));
}

#[test]
fn server_wide_and_subscribe_inside_multi() {
    let srv = start();
    let mut c = Client::connect(&srv);
    let mut p = Client::connect(&srv);
    assert_eq!(c.cmd(&["multi"]), ok());
    for k in ["a", "b", "c", "d", "e"] {
        assert_eq!(c.cmd(&["set", k, "1"]), queued());
    }
    assert_eq!(c.cmd(&["dbsize"]), queued());
    assert_eq!(c.cmd(&["mget", "a", "e", "nope"]), queued());
    assert_eq!(c.cmd(&["rename", "a", "z"]), queued());
    assert_eq!(c.cmd(&["keys", "z"]), queued());
    assert_eq!(c.cmd(&["flushdb"]), queued());
    assert_eq!(c.cmd(&["dbsize"]), queued());
    assert_eq!(c.cmd(&["blpop", "l1", "l2", "l3", "0"]), queued());
    assert_eq!(
        c.cmd(&["exec"]),
        arr(vec![
            ok(),
            ok(),
            ok(),
            ok(),
            ok(),
            int(5),
            arr(vec![b("1"), b("1"), R::Bulk(None)]),
            ok(),
            bulks(&["z"]),
            ok(),
            int(0),
            R::Arr(None),
        ])
    );

    // SUBSCRIBE queued in a transaction subscribes on this connection's thread.
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["set", "x1", "1"]), queued());
    assert_eq!(c.cmd(&["set", "x2", "1"]), queued());
    assert_eq!(c.cmd(&["subscribe", "news"]), queued());
    assert_eq!(
        c.cmd(&["exec"]),
        arr(vec![
            ok(),
            ok(),
            arr(vec![b("subscribe"), b("news"), int(1)])
        ])
    );
    assert_eq!(p.cmd(&["publish", "news", "hi"]), int(1));
    assert_eq!(c.read(), bulks(&["message", "news", "hi"]));
}

// ---------------- stage 11A: transactions with intents ----------------

/// xorshift for the test threads.
fn rnd(s: &mut u64) -> u64 {
    *s ^= *s << 13;
    *s ^= *s >> 7;
    *s ^= *s << 17;
    *s
}

fn int_of(r: &R) -> i64 {
    match r {
        R::Bulk(Some(v)) => std::str::from_utf8(v).unwrap().parse().unwrap(),
        other => panic!("not a number: {other:?}"),
    }
}

/// The invariant of the plan: transfers between accounts on different shards (MULTI, DECRBY,
/// INCRBY, EXEC; some pairs share a shard and run on the fast path or wait there) while other
/// clients read every account with one MGET (atomic across shards: shared intents) or inside
/// MULTI: the sum read is always the initial one.
fn transfers_keep_the_sum(shards: usize) {
    let srv = common::TestServer::start_threads(shards, &[]);
    let ks = keys("acct:", 2 * shards);
    let mut setup = Client::connect(&srv);
    for k in &ks {
        assert_eq!(setup.cmd(&["set", k, "1000"]), ok());
    }
    let total = 1000 * ks.len() as i64;
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..4)
        .map(|t| {
            let (port, ks, stop) = (srv.port, ks.clone(), Arc::clone(&stop));
            std::thread::spawn(move || {
                let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                let mut c = Client(BufReader::new(s));
                let mut seed = 0x9E37_79B9_7F4A_7C15u64 ^ (t as u64 + 1);
                let mut n = 0;
                while !stop.load(Ordering::Relaxed) {
                    let a = &ks[(rnd(&mut seed) % ks.len() as u64) as usize];
                    let b = &ks[(rnd(&mut seed) % ks.len() as u64) as usize];
                    let amount = (rnd(&mut seed) % 50).to_string();
                    // Pipelined: the whole transaction in one write.
                    c.send(&["multi"]);
                    c.send(&["decrby", a, &amount]);
                    c.send(&["incrby", b, &amount]);
                    c.send(&["exec"]);
                    assert_eq!(c.read(), ok());
                    assert_eq!(c.read(), queued());
                    assert_eq!(c.read(), queued());
                    let R::Arr(Some(r)) = c.read() else {
                        panic!("exec")
                    };
                    assert_eq!(r.len(), 2);
                    n += 1;
                }
                n
            })
        })
        .collect();
    let readers: Vec<_> = (0..2)
        .map(|t| {
            let (port, ks) = (srv.port, ks.clone());
            std::thread::spawn(move || {
                let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                let mut c = Client(BufReader::new(s));
                let deadline = Instant::now() + Duration::from_millis(2500);
                let mut mget: Vec<&str> = vec!["mget"];
                mget.extend(ks.iter().map(String::as_str));
                let (mut reads, mut distinct) = (0, std::collections::HashSet::new());
                while Instant::now() < deadline {
                    let vals = if t == 0 || reads % 2 == 0 {
                        let R::Arr(Some(v)) = c.cmd(&mget) else {
                            panic!("mget")
                        };
                        v
                    } else {
                        c.send(&["multi"]);
                        for k in &ks {
                            c.send(&["get", k]);
                        }
                        c.send(&["exec"]);
                        for _ in 0..=ks.len() {
                            c.read();
                        }
                        let R::Arr(Some(v)) = c.read() else {
                            panic!("exec")
                        };
                        v
                    };
                    let parts: Vec<i64> = vals.iter().map(int_of).collect();
                    assert_eq!(parts.iter().sum::<i64>(), total, "torn read: {parts:?}");
                    distinct.insert(parts);
                    reads += 1;
                }
                (reads, distinct.len())
            })
        })
        .collect();
    let mut seen = 0;
    for r in readers {
        let (reads, distinct) = r.join().unwrap();
        assert!(reads > 0);
        seen += distinct;
    }
    stop.store(true, Ordering::Relaxed);
    let moves: i64 = writers.into_iter().map(|t| t.join().unwrap()).sum();
    assert!(moves > 0, "no transfer ran");
    assert!(seen > 2, "the readers saw no transfer");
    let R::Arr(Some(vals)) = setup.cmd(&{
        let mut v = vec!["mget"];
        v.extend(ks.iter().map(String::as_str));
        v
    }) else {
        panic!("mget")
    };
    assert_eq!(vals.iter().map(int_of).sum::<i64>(), total);
}

#[test]
fn transfers_keep_the_sum_4_shards() {
    transfers_keep_the_sum(4);
}

#[test]
fn transfers_keep_the_sum_8_shards() {
    transfers_keep_the_sum(8);
}

/// MSET over every shard is atomic (a reader's MGET sees all keys from one MSET), and a key
/// renamed back and forth across shards always exists under exactly one name.
#[test]
fn cross_shard_mset_and_rename_are_atomic() {
    let srv = start();
    let ks = keys("m", 8);
    let mut setup = Client::connect(&srv);
    assert_eq!(setup.cmd(&["set", "ren:a", "v"]), ok());
    let stop = Arc::new(AtomicBool::new(false));
    let mset = {
        let (port, ks, stop) = (srv.port, ks.clone(), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut c = Client(BufReader::new(
                TcpStream::connect(("127.0.0.1", port)).unwrap(),
            ));
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                i += 1;
                let v = i.to_string();
                let mut args = vec!["mset"];
                for k in &ks {
                    args.push(k);
                    args.push(&v);
                }
                assert_eq!(c.cmd(&args), ok());
            }
            i
        })
    };
    let rename = {
        let (port, stop) = (srv.port, Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut c = Client(BufReader::new(
                TcpStream::connect(("127.0.0.1", port)).unwrap(),
            ));
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                assert_eq!(c.cmd(&["rename", "ren:a", "ren:b"]), ok());
                assert_eq!(c.cmd(&["rename", "ren:b", "ren:a"]), ok());
                i += 1;
            }
            i
        })
    };
    let mut c = Client::connect(&srv);
    let mut mget = vec!["mget"];
    mget.extend(ks.iter().map(String::as_str));
    let deadline = Instant::now() + Duration::from_millis(1500);
    let mut reads = 0;
    while Instant::now() < deadline {
        let R::Arr(Some(vals)) = c.cmd(&mget) else {
            panic!("mget")
        };
        assert!(vals.windows(2).all(|w| w[0] == w[1]), "torn MSET: {vals:?}");
        assert_eq!(c.cmd(&["exists", "ren:a", "ren:b"]), int(1));
        reads += 1;
    }
    stop.store(true, Ordering::Relaxed);
    assert!(mset.join().unwrap() > 0 && rename.join().unwrap() > 0 && reads > 0);
}

/// BGSAVE (global barrier) and FLUSHALL while cross-shard transactions run: no deadlock, and
/// the transactions keep their invariant around the barrier.
#[test]
fn barrier_and_transactions_interleave() {
    let dir = tempfile_dir("tx-barrier");
    let srv = common::TestServer::start_threads(
        common::threads().max(4),
        &["--dir".into(), dir.to_string_lossy().into_owned()],
    );
    let ks = keys("b", 8);
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let (port, ks, stop) = (srv.port, ks.clone(), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut c = Client(BufReader::new(
                    TcpStream::connect(("127.0.0.1", port)).unwrap(),
                ));
                let mut n = 0;
                while !stop.load(Ordering::Relaxed) {
                    let mut args = vec!["mset"];
                    for k in &ks {
                        args.push(k);
                        args.push("x");
                    }
                    assert_eq!(c.cmd(&args), ok());
                    let mut d = vec!["del"];
                    d.extend(ks.iter().map(String::as_str));
                    let R::Int(gone) = c.cmd(&d) else {
                        panic!("del")
                    };
                    assert!(gone == 0 || gone == 8, "DEL saw a torn state: {gone}");
                    n += 1;
                }
                n
            })
        })
        .collect();
    let mut c = Client::connect(&srv);
    for _ in 0..5 {
        let r = c.cmd(&["bgsave"]);
        assert!(matches!(r, R::Simple(_) | R::Err(_)), "{r:?}");
        assert_eq!(c.cmd(&["flushall"]), ok());
        sleep(Duration::from_millis(50));
    }
    stop.store(true, Ordering::Relaxed);
    assert!(writers.into_iter().map(|t| t.join().unwrap()).sum::<i32>() > 0);
}

fn tempfile_dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("rudis-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

// ---------------- cross-shard multi-key commands ----------------

#[test]
fn cross_shard_smove_is_atomic() {
    let srv = start();
    let mut c = Client::connect(&srv);
    // Find two set names on different shards: with 4 shards one of these pairs is.
    let names = keys("set", 8);
    let mut members = vec!["sadd", names[0].as_str()];
    let items: Vec<String> = (0..200).map(|i| format!("m{i}")).collect();
    members.extend(items.iter().map(String::as_str));
    assert_eq!(c.cmd(&members), int(200));
    let stop = Arc::new(AtomicBool::new(false));
    let movers: Vec<_> = (0..3)
        .map(|t| {
            let (port, names, items, stop) =
                (srv.port, names.clone(), items.clone(), Arc::clone(&stop));
            std::thread::spawn(move || {
                let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                let mut c = Client(BufReader::new(s));
                let mut i = t;
                while !stop.load(Ordering::Relaxed) {
                    let from = &names[i % names.len()];
                    let to = &names[(i * 7 + 3) % names.len()];
                    c.cmd(&["smove", from, to, &items[i % items.len()]]);
                    i += 1;
                }
            })
        })
        .collect();
    let mut scard: Vec<&str> = Vec::new();
    for n in &names {
        scard.push(n);
    }
    let deadline = Instant::now() + Duration::from_millis(1000);
    while Instant::now() < deadline {
        c.send(&["multi"]);
        for n in &scard {
            c.send(&["scard", n]);
        }
        c.send(&["exec"]);
        for _ in 0..=scard.len() {
            c.read();
        }
        let R::Arr(Some(v)) = c.read() else { panic!() };
        let total: i64 = v
            .iter()
            .map(|r| match r {
                R::Int(n) => *n,
                _ => panic!("{r:?}"),
            })
            .sum();
        assert_eq!(total, 200);
    }
    stop.store(true, Ordering::Relaxed);
    for t in movers {
        t.join().unwrap();
    }
}

// ---------------- blocking commands across shards ----------------

#[test]
fn blocking_on_several_shards() {
    let srv = start();
    let mut p = Client::connect(&srv);
    let mut c1 = Client::connect(&srv);
    let mut c2 = Client::connect(&srv);
    let ks = keys("q", 8);
    let mut blpop: Vec<&str> = vec!["blpop"];
    blpop.extend(ks.iter().map(String::as_str));
    blpop.push("0");

    // Served at once from the first non-empty key in argument order.
    p.cmd(&["rpush", "q5", "five"]);
    p.cmd(&["rpush", "q6", "six"]);
    assert_eq!(c1.cmd(&blpop), bulks(&["q5", "five"]));

    // FIFO across shards: c1 (all keys) blocked before c2 (q6 only); one push to q6 serves
    // c1, the next one c2.
    p.cmd(&["del", "q6"]);
    c1.send(&blpop);
    wait_blocked(&mut p, 1);
    c2.send(&["blpop", "q6", "0"]);
    wait_blocked(&mut p, 2);
    assert_eq!(p.cmd(&["rpush", "q6", "a"]), int(1));
    assert_eq!(c1.read(), bulks(&["q6", "a"]));
    assert!(c2.silent_for(100));
    assert_eq!(p.cmd(&["rpush", "q6", "b", "c"]), int(2));
    assert_eq!(c2.read(), bulks(&["q6", "b"]));
    assert_eq!(p.cmd(&["lrange", "q6", "0", "-1"]), bulks(&["c"]));
    wait_blocked(&mut p, 0);
    p.cmd(&["del", "q6"]);

    // A push of two elements serves two clients blocked on several shards in order.
    c1.send(&blpop);
    wait_blocked(&mut p, 1);
    c2.send(&blpop);
    wait_blocked(&mut p, 2);
    p.cmd(&["rpush", "q2", "x", "y"]);
    assert_eq!(c1.read(), bulks(&["q2", "x"]));
    assert_eq!(c2.read(), bulks(&["q2", "y"]));
    wait_blocked(&mut p, 0);

    // Timeout.
    let mut short = blpop.clone();
    *short.last_mut().unwrap() = "0.2";
    let t = Instant::now();
    assert_eq!(c1.cmd(&short), R::Arr(None));
    assert!(t.elapsed() >= Duration::from_millis(150));
    wait_blocked(&mut p, 0);

    // A disconnect removes the client from every shard's queue.
    c1.send(&blpop);
    wait_blocked(&mut p, 1);
    drop(c1);
    wait_blocked(&mut p, 0);
    p.cmd(&["rpush", "q0", "kept"]);
    assert_eq!(p.cmd(&["lrange", "q0", "0", "-1"]), bulks(&["kept"]));

    // BLMOVE into a key of another shard, and a chain of them.
    let mut c3 = Client::connect(&srv);
    c2.send(&["blmove", "src", "mid", "left", "right", "0"]);
    wait_blocked(&mut p, 1);
    c3.send(&["blmove", "mid", "dst9", "left", "right", "0"]);
    wait_blocked(&mut p, 2);
    p.cmd(&["rpush", "src", "v"]);
    assert_eq!(c2.read(), b("v"));
    assert_eq!(c3.read(), b("v"));
    assert_eq!(p.cmd(&["lrange", "dst9", "0", "-1"]), bulks(&["v"]));
    assert_eq!(p.cmd(&["exists", "src", "mid"]), int(0));

    // Sorted sets on several shards.
    c2.send(&["bzpopmin", "z1", "z2", "z3", "z4", "0"]);
    wait_blocked(&mut p, 1);
    p.cmd(&["zadd", "z3", "2", "b", "1", "a"]);
    assert_eq!(c2.read(), bulks(&["z3", "a", "1"]));
}

// ---------------- pipelines ----------------

#[test]
fn pipelined_groups_keep_order() {
    let srv = start();
    let mut c = Client::connect(&srv);
    let mut req = Vec::new();
    let mut expected: Vec<R> = Vec::new();
    for i in 0..3000 {
        let k = format!("p{}", i % 97);
        match i % 10 {
            0 => {
                req.extend(Client::encode(&["select", &((i / 10) % 3).to_string()]));
                expected.push(ok());
            }
            1 => {
                // A transaction in the middle of the pipeline.
                req.extend(Client::encode(&["multi"]));
                req.extend(Client::encode(&["incr", &k]));
                req.extend(Client::encode(&["exec"]));
                expected.push(ok());
                expected.push(queued());
                expected.push(R::Arr(None)); // placeholder, checked below
            }
            2 => {
                req.extend(Client::encode(&["echo", &i.to_string()]));
                expected.push(b(&i.to_string()));
            }
            _ => {
                req.extend(Client::encode(&["set", &k, &i.to_string()]));
                req.extend(Client::encode(&["get", &k]));
                expected.push(ok());
                expected.push(b(&i.to_string()));
            }
        }
    }
    let mut w = c.0.get_ref().try_clone().unwrap();
    let t = std::thread::spawn(move || w.write_all(&req).unwrap());
    for (n, e) in expected.iter().enumerate() {
        let r = c.read();
        if *e == R::Arr(None) {
            assert!(matches!(&r, R::Arr(Some(v)) if v.len() == 1), "{n}: {r:?}");
        } else {
            assert_eq!(&r, e, "reply {n}");
        }
    }
    t.join().unwrap();
    // And plain SET/GET over many keys, one write.
    let mut req = Vec::new();
    for i in 0..5000 {
        req.extend(Client::encode(&["set", &format!("g{i}"), &i.to_string()]));
        req.extend(Client::encode(&["get", &format!("g{}", i / 2)]));
    }
    let mut w = c.0.get_ref().try_clone().unwrap();
    let t = std::thread::spawn(move || w.write_all(&req).unwrap());
    for i in 0..5000 {
        assert_eq!(c.read(), ok());
        assert_eq!(c.read(), b(&(i / 2).to_string()));
    }
    t.join().unwrap();
}

// ---------------- many clients ----------------

/// 1000 clients connected at once (50 threads with 20 connections each: the container allows
/// 512 threads), each running a pipeline and single commands, some of them cross-shard
/// transactions. Part of the stage 9 checklist under `--release`; cheap enough in debug too.
#[test]
fn thousand_concurrent_clients() {
    const THREADS: usize = 50;
    const PER_THREAD: usize = 20;
    const CLIENTS: usize = THREADS * PER_THREAD;
    let srv = start();
    let port = srv.port;
    let barrier = Arc::new(Barrier::new(THREADS));
    let threads: Vec<_> = (0..THREADS)
        .map(|t| {
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                let mut conns: Vec<Client> = (0..PER_THREAD)
                    .map(|_| {
                        let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                        s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
                        Client(BufReader::new(s))
                    })
                    .collect();
                // Every connection is open before anyone sends.
                barrier.wait();
                for (j, c) in conns.iter_mut().enumerate() {
                    let mut req = Vec::new();
                    for i in 0..20 {
                        req.extend(Client::encode(&["set", &format!("c{t}:{j}:{i}"), "v"]));
                        req.extend(Client::encode(&["incr", "shared"]));
                    }
                    c.0.get_mut().write_all(&req).unwrap();
                }
                for c in conns.iter_mut() {
                    for _ in 0..20 {
                        assert_eq!(c.read(), ok());
                        assert!(matches!(c.read(), R::Int(_)));
                    }
                }
                for (j, c) in conns.iter_mut().enumerate() {
                    if j % 10 == 0 {
                        assert_eq!(c.cmd(&["multi"]), ok());
                        assert_eq!(c.cmd(&["incr", "tx_a"]), queued());
                        assert_eq!(c.cmd(&["incr", "tx_b"]), queued());
                        assert_eq!(c.cmd(&["incr", "tx_c"]), queued());
                        assert!(matches!(c.cmd(&["exec"]), R::Arr(Some(v)) if v.len() == 3));
                    }
                    for i in 0..3 {
                        assert_eq!(c.cmd(&["get", &format!("c{t}:{j}:{i}")]), b("v"));
                    }
                    let k: Vec<String> = (0..3).map(|i| format!("c{t}:{j}:{i}")).collect();
                    assert_eq!(c.cmd(&["exists", &k[0], &k[1], &k[2]]), int(3));
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let mut c = Client::connect(&srv);
    assert_eq!(c.cmd(&["get", "shared"]), b(&(CLIENTS * 20).to_string()));
    let tx = (CLIENTS / 10).to_string();
    assert_eq!(
        c.cmd(&["mget", "tx_a", "tx_b", "tx_c"]),
        bulks(&[&tx, &tx, &tx])
    );
    assert_eq!(c.cmd(&["dbsize"]), int((CLIENTS * 20 + 4) as i64));
}
