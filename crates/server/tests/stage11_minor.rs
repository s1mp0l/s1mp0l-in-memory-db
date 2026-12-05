//! Stage 11, minor additions: RESP3 (`HELLO 3`), `OBJECT`/`DEBUG`, the idle client timeout and
//! cursor-based `SSCAN`/`HSCAN`/`ZSCAN`. Run with `RUDIS_TEST_THREADS` = 1 and 4.

mod common;

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

/// A raw client: replies are returned as the exact bytes of one RESP2/RESP3 frame.
struct Raw {
    r: BufReader<TcpStream>,
}

impl Raw {
    fn connect(srv: &common::TestServer) -> Raw {
        let s = TcpStream::connect(("127.0.0.1", srv.port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        Raw {
            r: BufReader::new(s),
        }
    }

    fn send(&mut self, args: &[&str]) {
        let mut v = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            v.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
        }
        self.r.get_mut().write_all(&v).unwrap();
    }

    fn line(&mut self, into: &mut Vec<u8>) -> String {
        let mut l = Vec::new();
        self.r.read_until(b'\n', &mut l).unwrap();
        assert!(l.ends_with(b"\r\n"), "connection closed or bad line: {l:?}");
        into.extend_from_slice(&l);
        String::from_utf8_lossy(&l[..l.len() - 2]).into_owned()
    }

    fn frame_into(&mut self, into: &mut Vec<u8>) {
        let mut first = [0u8; 1];
        self.r.read_exact(&mut first).unwrap();
        into.push(first[0]);
        let l = self.line(into);
        let n: i64 = l.parse().unwrap_or(0);
        match first[0] {
            b'$' | b'=' | b'!' if n >= 0 => {
                let mut b = vec![0u8; n as usize + 2];
                self.r.read_exact(&mut b).unwrap();
                into.extend_from_slice(&b);
            }
            b'*' | b'~' | b'>' => (0..n.max(0)).for_each(|_| self.frame_into(into)),
            b'%' => (0..2 * n).for_each(|_| self.frame_into(into)),
            _ => {}
        }
    }

    /// The next frame, as text.
    fn read(&mut self) -> String {
        let mut v = Vec::new();
        self.frame_into(&mut v);
        String::from_utf8_lossy(&v).into_owned()
    }

    fn cmd(&mut self, args: &[&str]) -> String {
        self.send(args);
        self.read()
    }

    /// The peer closed the connection (EOF) within `limit`.
    fn closed_within(&mut self, limit: Duration) -> bool {
        self.r.get_ref().set_read_timeout(Some(limit)).unwrap();
        let mut b = [0u8; 1];
        let r = matches!(self.r.read(&mut b), Ok(0));
        self.r
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        r
    }
}

fn bulk(s: &str) -> String {
    format!("${}\r\n{s}\r\n", s.len())
}

#[test]
fn resp3_hello_and_reply_types() {
    let srv = common::TestServer::start();
    let mut c = Raw::connect(&srv);
    // RESP2 stays as it was.
    assert_eq!(c.cmd(&["get", "nokey"]), "$-1\r\n");
    let h2 = c.cmd(&["hello", "2"]);
    assert!(
        h2.starts_with("*14\r\n") && h2.contains("$5\r\nproto\r\n:2\r\n"),
        "{h2}"
    );
    assert!(c.cmd(&["hello", "4"]).starts_with("-NOPROTO"));
    assert!(c.cmd(&["hello", "x"]).starts_with("-ERR Protocol version"));
    assert!(
        c.cmd(&["hello", "3", "auth", "bob", "pw"])
            .starts_with("-WRONGPASS")
    );
    assert!(
        c.cmd(&["hello", "3", "foo"])
            .starts_with("-ERR Syntax error in HELLO option 'foo'")
    );

    let h3 = c.cmd(&["hello", "3", "auth", "default", "x", "setname", "me"]);
    assert!(h3.starts_with("%7\r\n"), "{h3}");
    assert!(h3.contains("$5\r\nproto\r\n:3\r\n"), "{h3}");
    assert!(h3.ends_with("$7\r\nmodules\r\n*0\r\n"), "{h3}");
    assert_eq!(c.cmd(&["client", "getname"]), bulk("me"));

    assert_eq!(c.cmd(&["get", "nokey"]), "_\r\n");
    assert_eq!(c.cmd(&["set", "k", "v"]), "+OK\r\n");
    assert_eq!(
        c.cmd(&["mget", "k", "nokey"]),
        format!("*2\r\n{}_\r\n", bulk("v"))
    );
    c.cmd(&["hset", "h", "f", "1"]);
    assert_eq!(
        c.cmd(&["hgetall", "h"]),
        format!("%1\r\n{}{}", bulk("f"), bulk("1"))
    );
    assert_eq!(c.cmd(&["hgetall", "nokey"]), "%0\r\n");
    c.cmd(&["sadd", "s", "a"]);
    assert_eq!(c.cmd(&["smembers", "s"]), format!("~1\r\n{}", bulk("a")));
    assert_eq!(c.cmd(&["sinter", "s", "s"]), format!("~1\r\n{}", bulk("a")));
    c.cmd(&["zadd", "z", "1.5", "a", "2", "b"]);
    assert_eq!(c.cmd(&["zscore", "z", "a"]), ",1.5\r\n");
    assert_eq!(c.cmd(&["zscore", "z", "nope"]), "_\r\n");
    assert_eq!(c.cmd(&["zincrby", "z", "1", "b"]), ",3\r\n");
    assert_eq!(c.cmd(&["zadd", "z", "incr", "1", "a"]), ",2.5\r\n");
    assert_eq!(c.cmd(&["zmscore", "z", "a", "x"]), "*2\r\n,2.5\r\n_\r\n");
    assert_eq!(
        c.cmd(&["zrange", "z", "0", "-1", "withscores"]),
        format!("*2\r\n*2\r\n{},2.5\r\n*2\r\n{},3\r\n", bulk("a"), bulk("b"))
    );
    assert_eq!(
        c.cmd(&["zrange", "z", "0", "-1"]),
        format!("*2\r\n{}{}", bulk("a"), bulk("b"))
    );
    assert_eq!(
        c.cmd(&["zrank", "z", "b", "withscore"]),
        "*2\r\n:1\r\n,3\r\n"
    );
    let cfg = c.cmd(&["config", "get", "maxmemory"]);
    assert_eq!(cfg, format!("%1\r\n{}{}", bulk("maxmemory"), bulk("0")));
    // Transactions: every queued reply in its own shape, a failed WATCH is a null.
    c.cmd(&["multi"]);
    c.cmd(&["zscore", "z", "a"]);
    c.cmd(&["hgetall", "h"]);
    c.cmd(&["get", "nokey"]);
    assert_eq!(
        c.cmd(&["exec"]),
        format!("*3\r\n,2.5\r\n%1\r\n{}{}_\r\n", bulk("f"), bulk("1"))
    );
    assert_eq!(c.cmd(&["debug", "protocol", "true"]), "#t\r\n");
    assert_eq!(c.cmd(&["debug", "protocol", "false"]), "#f\r\n");
    assert_eq!(c.cmd(&["debug", "protocol", "double"]), ",3.141\r\n");
    assert_eq!(c.cmd(&["debug", "protocol", "null"]), "_\r\n");
    assert_eq!(
        c.cmd(&["debug", "protocol", "bignum"]),
        "(1234567999999999999999999999999999999\r\n"
    );
    assert_eq!(
        c.cmd(&["debug", "protocol", "map"]),
        "%3\r\n:0\r\n#f\r\n:1\r\n#t\r\n:2\r\n#f\r\n"
    );
    assert_eq!(
        c.cmd(&["debug", "protocol", "set"]),
        "~3\r\n:0\r\n:1\r\n:2\r\n"
    );
    assert_eq!(
        c.cmd(&["debug", "protocol", "verbatim"]),
        "=29\r\ntxt:This is a verbatim\nstring\r\n"
    );
    assert_eq!(
        c.cmd(&["debug", "protocol", "push"]),
        format!("{}{}", ">2\r\n$16\r\nserver-cpu-usage\r\n:42\r\n", "")
    );
    assert_eq!(c.read(), bulk("Some real reply following the push reply"));
    // Pipelined commands keep their own shapes (no per-shard grouping in RESP3).
    c.send(&["get", "nokey"]);
    c.send(&["zscore", "z", "a"]);
    c.send(&["smembers", "s"]);
    assert_eq!(c.read(), "_\r\n");
    assert_eq!(c.read(), ",2.5\r\n");
    assert_eq!(c.read(), format!("~1\r\n{}", bulk("a")));
    // Back to RESP2; RESET also switches back.
    assert!(c.cmd(&["hello", "2"]).starts_with("*14\r\n"));
    assert_eq!(c.cmd(&["zscore", "z", "a"]), bulk("2.5"));
    assert_eq!(c.cmd(&["get", "nokey"]), "$-1\r\n");
    assert!(c.cmd(&["hello", "3"]).starts_with("%7\r\n"));
    assert_eq!(c.cmd(&["reset"]), "+RESET\r\n");
    assert_eq!(c.cmd(&["get", "nokey"]), "$-1\r\n");
    // Another client was never affected.
    let mut d = Raw::connect(&srv);
    assert_eq!(
        d.cmd(&["hgetall", "h"]),
        format!("*2\r\n{}{}", bulk("f"), bulk("1"))
    );
}

#[test]
fn resp3_pubsub_pushes_and_blocking() {
    let srv = common::TestServer::start();
    let mut sub = Raw::connect(&srv);
    let mut publ = Raw::connect(&srv);
    sub.cmd(&["hello", "3"]);
    sub.send(&["subscribe", "ch1", "ch2"]);
    assert_eq!(
        sub.read(),
        format!(">3\r\n{}{}:1\r\n", bulk("subscribe"), bulk("ch1"))
    );
    assert_eq!(
        sub.read(),
        format!(">3\r\n{}{}:2\r\n", bulk("subscribe"), bulk("ch2"))
    );
    // RESP3 allows ordinary commands while subscribed; PING is a plain PONG.
    assert_eq!(sub.cmd(&["ping"]), "+PONG\r\n");
    assert_eq!(sub.cmd(&["get", "nokey"]), "_\r\n");
    assert_eq!(publ.cmd(&["publish", "ch1", "hi"]), ":1\r\n");
    assert_eq!(
        sub.read(),
        format!(">3\r\n{}{}{}", bulk("message"), bulk("ch1"), bulk("hi"))
    );
    sub.send(&["psubscribe", "p*"]);
    assert_eq!(
        sub.read(),
        format!(">3\r\n{}{}:3\r\n", bulk("psubscribe"), bulk("p*"))
    );
    publ.cmd(&["publish", "px", "yo"]);
    assert_eq!(
        sub.read(),
        format!(
            ">4\r\n{}{}{}{}",
            bulk("pmessage"),
            bulk("p*"),
            bulk("px"),
            bulk("yo")
        )
    );
    // A RESP2 subscriber still gets arrays.
    let mut sub2 = Raw::connect(&srv);
    sub2.cmd(&["subscribe", "ch1"]);
    publ.cmd(&["publish", "ch1", "x"]);
    assert_eq!(
        sub2.read(),
        format!("*3\r\n{}{}{}", bulk("message"), bulk("ch1"), bulk("x"))
    );

    // Blocking commands: the late reply is converted too.
    let mut b = Raw::connect(&srv);
    b.cmd(&["hello", "3"]);
    assert_eq!(b.cmd(&["blpop", "nolist", "0.05"]), "_\r\n");
    b.send(&["bzpopmin", "zz", "5"]);
    std::thread::sleep(Duration::from_millis(100));
    publ.cmd(&["zadd", "zz", "4", "m"]);
    assert_eq!(b.read(), format!("*3\r\n{}{},4\r\n", bulk("zz"), bulk("m")));
    // Keys on (probably) different shards: BZMPOP over several keys.
    b.send(&["bzmpop", "5", "3", "q1", "q2", "q3", "min"]);
    std::thread::sleep(Duration::from_millis(100));
    publ.cmd(&["zadd", "q3", "1", "m"]);
    assert_eq!(
        b.read(),
        format!("*2\r\n{}*1\r\n*2\r\n{},1\r\n", bulk("q3"), bulk("m"))
    );
}

/// The protocol of a client never reaches the AOF or a replica.
#[test]
fn resp3_does_not_leak_into_aof_or_replication() {
    let dir = std::env::temp_dir().join(format!("rudis-s11-aof-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let master = common::TestServer::start_with(&[
        "--appendonly".into(),
        "yes".into(),
        "--dir".into(),
        dir.to_str().unwrap().into(),
    ]);
    let replica = common::TestServer::start_with(&[
        "--replicaof".into(),
        "127.0.0.1".into(),
        master.port.to_string(),
    ]);
    let mut c = Raw::connect(&master);
    c.cmd(&["hello", "3"]);
    assert_eq!(c.cmd(&["zincrby", "z", "1.5", "m"]), ",1.5\r\n");
    c.cmd(&["hset", "h", "f", "v"]);
    c.cmd(&["multi"]);
    c.cmd(&["zadd", "z", "incr", "1", "m"]);
    c.cmd(&["getdel", "nokey"]);
    assert_eq!(c.cmd(&["exec"]), "*2\r\n,2.5\r\n_\r\n");
    let mut r = Raw::connect(&replica);
    let deadline = Instant::now() + Duration::from_secs(10);
    while r.cmd(&["zscore", "z", "m"]) != bulk("2.5") {
        assert!(Instant::now() < deadline, "replica did not catch up");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        r.cmd(&["hgetall", "h"]),
        format!("*2\r\n{}{}", bulk("f"), bulk("v"))
    );
    drop(c);
    drop(master);
    // Restart from the AOF and read back over RESP2.
    let again = common::TestServer::start_with(&[
        "--appendonly".into(),
        "yes".into(),
        "--dir".into(),
        dir.to_str().unwrap().into(),
    ]);
    let mut c = Raw::connect(&again);
    assert_eq!(c.cmd(&["zscore", "z", "m"]), bulk("2.5"));
    assert_eq!(c.cmd(&["hget", "h", "f"]), bulk("v"));
    drop(again);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn object_encoding_debug_reload_and_digest() {
    let srv = common::TestServer::start();
    let mut c = Raw::connect(&srv);
    c.cmd(&["set", "i", "123"]);
    c.cmd(&["set", "e", "hello"]);
    c.cmd(&["set", "r", &"x".repeat(100)]);
    c.cmd(&["rpush", "l", "a", "b"]);
    c.cmd(&["rpush", "ql", &"y".repeat(9000)]);
    c.cmd(&["sadd", "si", "1", "2", "3"]);
    c.cmd(&["sadd", "sl", "a", "b"]);
    c.cmd(&["hset", "hl", "f", "v"]);
    c.cmd(&["hset", "hh", "f", &"v".repeat(100)]);
    c.cmd(&["zadd", "zl", "1", "a"]);
    let mut big = vec!["zadd", "zs"];
    let members: Vec<String> = (0..200).map(|i| format!("m{i}")).collect();
    for m in &members {
        big.push("1");
        big.push(m);
    }
    c.cmd(&big);
    for (k, enc) in [
        ("i", "int"),
        ("e", "embstr"),
        ("r", "raw"),
        ("l", "listpack"),
        ("ql", "quicklist"),
        ("si", "intset"),
        ("sl", "listpack"),
        ("hl", "listpack"),
        ("hh", "hashtable"),
        ("zl", "listpack"),
        ("zs", "skiplist"),
    ] {
        assert_eq!(c.cmd(&["object", "encoding", k]), bulk(enc), "{k}");
    }
    assert_eq!(c.cmd(&["object", "encoding", "nokey"]), "$-1\r\n");
    assert_eq!(c.cmd(&["object", "refcount", "e"]), ":1\r\n");
    assert!(c.cmd(&["object", "idletime", "e"]).starts_with(':'));
    assert!(c.cmd(&["object", "freq", "e"]).starts_with("-ERR An LFU"));
    // A hashtable stays one after shrinking; DEBUG RELOAD starts over.
    c.cmd(&["hset", "hh", "g", "1"]);
    c.cmd(&["hdel", "hh", "f"]);
    assert_eq!(c.cmd(&["object", "encoding", "hh"]), bulk("hashtable"));
    // CONFIG SET of the limits takes effect.
    assert_eq!(
        c.cmd(&["config", "set", "zset-max-ziplist-entries", "300"]),
        "+OK\r\n"
    );
    assert_eq!(
        c.cmd(&["config", "get", "zset-max-listpack-entries"]),
        format!("*2\r\n{}{}", bulk("zset-max-listpack-entries"), bulk("300"))
    );
    assert_eq!(c.cmd(&["object", "encoding", "zs"]), bulk("skiplist"));
    let d1 = c.cmd(&["debug", "digest"]);
    assert_ne!(d1, bulk(&"0".repeat(40)));
    let v1 = c.cmd(&["debug", "digest-value", "hh", "zs"]);
    assert_eq!(c.cmd(&["debug", "reload"]), "+OK\r\n");
    assert_eq!(c.cmd(&["object", "encoding", "hh"]), bulk("listpack"));
    assert_eq!(c.cmd(&["object", "encoding", "zs"]), bulk("listpack"));
    assert_eq!(
        c.cmd(&["config", "set", "zset-max-listpack-entries", "128"]),
        "+OK\r\n"
    );
    assert_eq!(c.cmd(&["debug", "digest"]), d1);
    assert_eq!(c.cmd(&["debug", "digest-value", "hh", "zs"]), v1);
    c.cmd(&["set", "e", "changed"]);
    assert_ne!(c.cmd(&["debug", "digest"]), d1);
    assert!(
        c.cmd(&["debug", "object", "ql"])
            .contains("encoding:quicklist")
    );
    assert_eq!(c.cmd(&["debug", "sleep", "0.01"]), "+OK\r\n");
    assert_eq!(c.cmd(&["debug", "jmap"]), "+OK\r\n");
    c.cmd(&["flushall"]);
    assert_eq!(c.cmd(&["debug", "digest"]), bulk(&"0".repeat(40)));
}

#[test]
fn debug_set_active_expire() {
    let srv = common::TestServer::start();
    let mut c = Raw::connect(&srv);
    assert_eq!(c.cmd(&["debug", "set-active-expire", "0"]), "+OK\r\n");
    for i in 0..20 {
        c.cmd(&["set", &format!("k{i}"), "v", "px", "20"]);
    }
    std::thread::sleep(Duration::from_millis(400));
    // Not actively expired: still counted (DBSIZE includes expired, undeleted keys).
    assert_eq!(c.cmd(&["dbsize"]), ":20\r\n");
    c.cmd(&["debug", "set-active-expire", "1"]);
    let deadline = Instant::now() + Duration::from_secs(5);
    while c.cmd(&["dbsize"]) != ":0\r\n" {
        assert!(Instant::now() < deadline, "active expiry did not resume");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// SSCAN/HSCAN/ZSCAN page through big collections by cursor and return small ones at once.
#[test]
fn collection_scans_use_a_cursor() {
    let srv = common::TestServer::start();
    let mut c = Raw::connect(&srv);
    let n = 1000;
    let names: Vec<String> = (0..n).map(|i| format!("m{i}")).collect();
    let mut sadd = vec!["sadd", "s"];
    let mut hset = vec!["hset", "h"];
    let mut zadd = vec!["zadd", "z"];
    for m in &names {
        sadd.push(m);
        hset.extend([m.as_str(), "v"]);
        zadd.extend(["1", m.as_str()]);
    }
    c.cmd(&sadd);
    c.cmd(&hset);
    c.cmd(&zadd);
    for (cmd, key, per) in [("sscan", "s", 1), ("hscan", "h", 2), ("zscan", "z", 2)] {
        let mut cursor = "0".to_string();
        let mut seen = HashSet::new();
        let mut calls = 0;
        loop {
            let reply = c.cmd(&[cmd, key, &cursor, "count", "10"]);
            calls += 1;
            let lines: Vec<&str> = reply.split("\r\n").collect();
            // *2, $len, cursor, *k, then k bulk strings
            cursor = lines[2].to_string();
            let k: usize = lines[3][1..].parse().unwrap();
            assert!(k / per <= 20, "{cmd}: page of {} elements", k / per);
            for j in 0..k / per {
                seen.insert(lines[5 + 2 * per * j].to_string());
            }
            if cursor == "0" {
                break;
            }
        }
        assert_eq!(seen.len(), n, "{cmd}");
        assert!(calls >= 50, "{cmd}: {calls} calls");
    }
    // HSCAN NOVALUES, MATCH on a big hash.
    let r = c.cmd(&[
        "hscan", "h", "0", "match", "m99*", "count", "2000", "novalues",
    ]);
    assert!(r.starts_with("*2\r\n$1\r\n0\r\n*11\r\n"), "{r}");
    // A small collection comes back whole with cursor 0 whatever COUNT says.
    c.cmd(&["sadd", "small", "a", "b", "c"]);
    let r = c.cmd(&["sscan", "small", "0", "count", "1"]);
    assert!(r.starts_with("*2\r\n$1\r\n0\r\n*3\r\n"), "{r}");
    assert_eq!(c.cmd(&["sscan", "nokey", "0"]), "*2\r\n$1\r\n0\r\n*0\r\n");
    assert!(
        c.cmd(&["sscan", "s", "x"])
            .starts_with("-ERR invalid cursor")
    );
    assert!(
        c.cmd(&["zscan", "z", "0", "count", "0"])
            .starts_with("-ERR syntax")
    );
    assert!(c.cmd(&["hscan", "s", "0"]).starts_with("-WRONGTYPE"));
}

#[test]
fn idle_clients_time_out() {
    let srv = common::TestServer::start_with(&["--timeout".into(), "1".into()]);
    // Every admin command on a fresh connection (an idle one would be closed too).
    let admin = |args: &[&str]| Raw::connect(&srv).cmd(args);
    assert_eq!(
        admin(&["config", "get", "timeout"]),
        format!("*2\r\n{}{}", bulk("timeout"), bulk("1"))
    );
    let mut idle = Raw::connect(&srv);
    assert_eq!(idle.cmd(&["ping"]), "+PONG\r\n");
    let mut sub = Raw::connect(&srv);
    sub.cmd(&["subscribe", "ch"]);
    let mut blocked = Raw::connect(&srv);
    blocked.send(&["blpop", "list", "0"]);
    let start = Instant::now();
    assert!(
        idle.closed_within(Duration::from_secs(4)),
        "idle client kept"
    );
    assert!(start.elapsed() >= Duration::from_millis(900));
    // A subscriber and a blocked client are never timed out.
    assert_eq!(admin(&["config", "set", "timeout", "0"]), "+OK\r\n");
    let mut other = Raw::connect(&srv);
    other.cmd(&["publish", "ch", "m"]);
    assert_eq!(
        sub.read(),
        format!("*3\r\n{}{}{}", bulk("message"), bulk("ch"), bulk("m"))
    );
    other.cmd(&["rpush", "list", "x"]);
    assert_eq!(
        blocked.read(),
        format!("*2\r\n{}{}", bulk("list"), bulk("x"))
    );
    // Disabled: an idle client stays; enabling it later reaches clients already idle.
    let mut waiting = Raw::connect(&srv);
    waiting.cmd(&["ping"]);
    assert!(!waiting.closed_within(Duration::from_millis(1500)));
    admin(&["config", "set", "timeout", "1"]);
    assert!(waiting.closed_within(Duration::from_secs(4)));
    assert!(admin(&["config", "set", "timeout", "-1"]).starts_with("-ERR CONFIG SET failed"));
}
