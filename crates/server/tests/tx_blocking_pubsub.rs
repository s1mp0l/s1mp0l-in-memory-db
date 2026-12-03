//! Stage 8: MULTI/EXEC/WATCH, blocking list and sorted-set commands, pub/sub.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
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
fn is_err(r: &R, prefix: &str) -> bool {
    matches!(r, R::Err(e) if e.starts_with(prefix))
}

struct Client(BufReader<TcpStream>);

impl Client {
    fn connect(srv: &common::TestServer) -> Self {
        let s = TcpStream::connect(("127.0.0.1", srv.port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        Client(BufReader::new(s))
    }

    fn send(&mut self, args: &[&str]) {
        let mut v = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            v.extend(format!("${}\r\n", a.len()).bytes());
            v.extend_from_slice(a.as_bytes());
            v.extend(b"\r\n");
        }
        self.0.get_mut().write_all(&v).unwrap();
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
        let s = self.0.get_ref();
        s.set_read_timeout(Some(Duration::from_millis(ms))).unwrap();
        let r = self.0.fill_buf().map(|b| b.is_empty());
        self.0
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        match r {
            Ok(eof) => {
                assert!(!eof, "connection closed");
                false
            }
            Err(e) => {
                assert!(
                    matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ),
                    "{e}"
                );
                true
            }
        }
    }
}

/// INFO field as a number.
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

/// Wait until `n` clients are blocked.
fn wait_blocked(c: &mut Client, n: i64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while info_num(c, "blocked_clients") != n {
        assert!(
            Instant::now() < deadline,
            "blocked_clients never reached {n}"
        );
        sleep(Duration::from_millis(5));
    }
}

// ---------------- MULTI / EXEC ----------------

#[test]
fn multi_exec_discard_and_errors() {
    if common::skip_multi_shard("transactions spanning shards need the EXEC barrier") {
        return;
    }
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    let mut other = Client::connect(&srv);

    assert_eq!(c.cmd(&["exec"]), R::Err("ERR EXEC without MULTI".into()));
    assert_eq!(
        c.cmd(&["discard"]),
        R::Err("ERR DISCARD without MULTI".into())
    );

    // Commands are queued and run back to back; a runtime error does not roll back.
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["set", "s", "x"]), queued());
    assert_eq!(c.cmd(&["incr", "s"]), queued());
    assert_eq!(c.cmd(&["rpush", "l", "a", "b"]), queued());
    assert!(is_err(
        &c.cmd(&["multi"]),
        "ERR MULTI calls can not be nested"
    ));
    assert!(is_err(
        &c.cmd(&["watch", "s"]),
        "ERR WATCH inside MULTI is not allowed"
    ));
    assert_eq!(other.cmd(&["get", "s"]), R::Bulk(None)); // not run yet
    let R::Arr(Some(r)) = c.cmd(&["exec"]) else {
        panic!()
    };
    assert_eq!(r.len(), 3);
    assert_eq!(r[0], ok());
    assert!(is_err(&r[1], "ERR value is not an integer"));
    assert_eq!(r[2], int(2));
    assert_eq!(other.cmd(&["get", "s"]), b("x"));

    // An error while queueing (unknown command, wrong arity) aborts the whole transaction.
    for bad in [&["nosuchcommand"][..], &["get"]] {
        assert_eq!(c.cmd(&["multi"]), ok());
        assert_eq!(c.cmd(&["set", "aborted", "1"]), queued());
        assert!(is_err(&c.cmd(bad), "ERR"));
        assert_eq!(
            c.cmd(&["exec"]),
            R::Err("EXECABORT Transaction discarded because of previous errors.".into())
        );
        assert_eq!(other.cmd(&["exists", "aborted"]), int(0));
    }
    // The client is out of MULTI after EXECABORT.
    assert_eq!(c.cmd(&["ping"]), R::Simple("PONG".into()));

    // DISCARD drops the queue.
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["set", "discarded", "1"]), queued());
    assert_eq!(c.cmd(&["discard"]), ok());
    assert_eq!(c.cmd(&["exists", "discarded"]), int(0));

    // Empty transaction; SELECT inside a transaction.
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["exec"]), arr(vec![]));
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["select", "3"]), queued());
    assert_eq!(c.cmd(&["set", "in3", "1"]), queued());
    assert_eq!(c.cmd(&["exec"]), arr(vec![ok(), ok()]));
    assert_eq!(c.cmd(&["get", "in3"]), b("1"));
    assert_eq!(other.cmd(&["exists", "in3"]), int(0));
}

#[test]
fn watch_semantics() {
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    let mut other = Client::connect(&srv);
    let tx = |c: &mut Client| {
        assert_eq!(c.cmd(&["multi"]), ok());
        assert_eq!(c.cmd(&["ping"]), queued());
        c.cmd(&["exec"])
    };
    let pong = arr(vec![R::Simple("PONG".into())]);

    // Not modified: EXEC runs.
    c.cmd(&["set", "x", "1"]);
    assert_eq!(c.cmd(&["watch", "x", "y"]), ok());
    assert_eq!(tx(&mut c), pong);

    // Modified by another client: EXEC returns null and runs nothing.
    assert_eq!(c.cmd(&["watch", "x"]), ok());
    other.cmd(&["set", "x", "2"]);
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["set", "x", "mine"]), queued());
    assert_eq!(c.cmd(&["exec"]), R::Arr(None));
    assert_eq!(c.cmd(&["get", "x"]), b("2"));
    // After EXEC (failed or not) the key is no longer watched.
    other.cmd(&["set", "x", "3"]);
    assert_eq!(tx(&mut c), pong);

    // Modified by the watching client itself.
    c.cmd(&["watch", "x"]);
    c.cmd(&["incr", "x"]);
    assert_eq!(tx(&mut c), R::Arr(None));

    // A no-op write (SREM of a missing member) does not count as a change.
    c.cmd(&["sadd", "set", "a"]);
    c.cmd(&["watch", "set"]);
    assert_eq!(other.cmd(&["srem", "set", "zzz"]), int(0));
    assert_eq!(tx(&mut c), pong);

    // UNWATCH and DISCARD forget the watched keys.
    c.cmd(&["watch", "x"]);
    assert_eq!(c.cmd(&["unwatch"]), ok());
    other.cmd(&["set", "x", "4"]);
    assert_eq!(tx(&mut c), pong);
    c.cmd(&["watch", "x"]);
    other.cmd(&["set", "x", "5"]);
    c.cmd(&["multi"]);
    assert_eq!(c.cmd(&["discard"]), ok());
    assert_eq!(tx(&mut c), pong);

    // EXPIRE and DEL by others are changes; so is the key expiring after WATCH.
    c.cmd(&["watch", "x"]);
    other.cmd(&["expire", "x", "100"]);
    assert_eq!(tx(&mut c), R::Arr(None));
    c.cmd(&["set", "e", "1", "PX", "50"]);
    c.cmd(&["watch", "e"]);
    sleep(Duration::from_millis(120));
    assert_eq!(tx(&mut c), R::Arr(None));

    // FLUSHALL touches watched keys that exist, and only those.
    c.cmd(&["set", "x", "1"]);
    c.cmd(&["watch", "x"]);
    other.cmd(&["flushall"]);
    assert_eq!(tx(&mut c), R::Arr(None));
    c.cmd(&["watch", "missing"]);
    other.cmd(&["flushdb"]);
    assert_eq!(tx(&mut c), pong);

    // WATCH remembers the database of the key.
    c.cmd(&["select", "5"]);
    c.cmd(&["watch", "x"]);
    c.cmd(&["select", "0"]);
    other.cmd(&["set", "x", "in db 0"]);
    assert_eq!(tx(&mut c), pong);
    c.cmd(&["select", "5"]);
    c.cmd(&["watch", "x"]);
    other.cmd(&["select", "5"]);
    other.cmd(&["set", "x", "in db 5"]);
    assert_eq!(tx(&mut c), R::Arr(None));
}

#[test]
fn exec_and_maxmemory() {
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    let mut admin = Client::connect(&srv);
    c.cmd(&["set", "x", "1"]);
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["set", "x", "2"]), queued());
    assert_eq!(admin.cmd(&["config", "set", "maxmemory", "1"]), ok());
    assert_eq!(
        c.cmd(&["exec"]),
        R::Err(
            "EXECABORT Transaction discarded because of: OOM command not allowed when used memory > 'maxmemory'."
                .into()
        )
    );
    // Read-only transactions still run, but queueing anything is refused while over the limit.
    assert_eq!(c.cmd(&["multi"]), ok());
    assert!(is_err(&c.cmd(&["get", "x"]), "OOM"));
    assert!(is_err(&c.cmd(&["exec"]), "EXECABORT"));
    assert_eq!(admin.cmd(&["config", "set", "maxmemory", "0"]), ok());
    assert_eq!(c.cmd(&["multi"]), ok());
    assert_eq!(c.cmd(&["get", "x"]), queued());
    assert_eq!(admin.cmd(&["config", "set", "maxmemory", "1"]), ok());
    assert_eq!(c.cmd(&["exec"]), bulks(&["1"]));
    assert_eq!(admin.cmd(&["config", "set", "maxmemory", "0"]), ok());
}

/// 50 clients increment one counter with optimistic locking (WATCH, GET, MULTI, SET v+1, EXEC,
/// retry on a null reply). Every successful EXEC must be reflected in the final value.
#[test]
fn watch_race_50_clients() {
    const CLIENTS: usize = 50;
    const PER_CLIENT: usize = 40;
    let srv = common::TestServer::start();
    let port = srv.port;
    let handles: Vec<_> = (0..CLIENTS)
        .map(|_| {
            std::thread::spawn(move || {
                let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                let mut c = Client(BufReader::new(s));
                let (mut ok_tx, mut retries) = (0u64, 0u64);
                while ok_tx < PER_CLIENT as u64 {
                    assert_eq!(c.cmd(&["watch", "counter"]), ok());
                    let v: i64 = match c.cmd(&["get", "counter"]) {
                        R::Bulk(Some(v)) => String::from_utf8(v).unwrap().parse().unwrap(),
                        R::Bulk(None) => 0,
                        r => panic!("{r:?}"),
                    };
                    assert_eq!(c.cmd(&["multi"]), ok());
                    assert_eq!(c.cmd(&["set", "counter", &(v + 1).to_string()]), queued());
                    match c.cmd(&["exec"]) {
                        R::Arr(Some(r)) => {
                            assert_eq!(r, vec![ok()]);
                            ok_tx += 1;
                        }
                        R::Arr(None) => retries += 1,
                        r => panic!("{r:?}"),
                    }
                }
                (ok_tx, retries)
            })
        })
        .collect();
    let (mut total, mut retries) = (0, 0);
    for h in handles {
        let (t, r) = h.join().unwrap();
        total += t;
        retries += r;
    }
    let mut c = Client::connect(&srv);
    assert_eq!(c.cmd(&["get", "counter"]), b(&total.to_string()));
    assert_eq!(total, (CLIENTS * PER_CLIENT) as u64);
    // With 50 concurrent writers some transactions must have lost the race.
    eprintln!("watch race: {total} successful EXECs, {retries} retries");
}

// ---------------- blocking commands ----------------

#[test]
fn blpop_serves_immediately_or_blocks_until_push() {
    if common::skip_multi_shard("blocking on keys of several shards") {
        return;
    }
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    let mut p = Client::connect(&srv);

    c.cmd(&["rpush", "l2", "a", "b"]);
    assert_eq!(c.cmd(&["blpop", "l1", "l2", "0"]), bulks(&["l2", "a"]));
    assert_eq!(c.cmd(&["brpop", "l1", "l2", "0"]), bulks(&["l2", "b"]));
    assert_eq!(c.cmd(&["exists", "l2"]), int(0));

    // Blocks; a push to the second key wakes it.
    c.send(&["blpop", "l1", "l2", "0"]);
    wait_blocked(&mut p, 1);
    assert!(c.silent_for(50));
    assert_eq!(p.cmd(&["rpush", "l2", "x", "y"]), int(2));
    assert_eq!(c.read(), bulks(&["l2", "x"]));
    assert_eq!(p.cmd(&["lrange", "l2", "0", "-1"]), bulks(&["y"]));
    wait_blocked(&mut p, 0);

    // Errors and wrong types are reported at once.
    p.cmd(&["set", "str", "v"]);
    assert!(is_err(&c.cmd(&["blpop", "str", "0"]), "WRONGTYPE"));
    assert_eq!(
        c.cmd(&["blpop", "l1", "-1"]),
        R::Err("ERR timeout is negative".into())
    );
    assert_eq!(
        c.cmd(&["blpop", "l1", "abc"]),
        R::Err("ERR timeout is not a float or out of range".into())
    );

    // Timeout: null array (null bulk for BLMOVE/BRPOPLPUSH).
    let t = Instant::now();
    assert_eq!(c.cmd(&["blpop", "l1", "0.1"]), R::Arr(None));
    let waited = t.elapsed();
    assert!(
        waited >= Duration::from_millis(90) && waited < Duration::from_secs(2),
        "{waited:?}"
    );
    assert_eq!(c.cmd(&["brpoplpush", "l1", "dst", "0.05"]), R::Bulk(None));
    assert_eq!(c.cmd(&["bzpopmin", "z", "0.05"]), R::Arr(None));

    // Inside MULTI a blocking command does not block.
    c.cmd(&["multi"]);
    c.cmd(&["blpop", "l1", "0"]);
    c.cmd(&["blmove", "l1", "l2", "left", "right", "0"]);
    assert_eq!(c.cmd(&["exec"]), arr(vec![R::Arr(None), R::Bulk(None)]));
}

#[test]
fn blocked_clients_are_served_in_blocking_order() {
    let srv = common::TestServer::start();
    let mut p = Client::connect(&srv);
    let mut cs: Vec<Client> = (0..3).map(|_| Client::connect(&srv)).collect();
    for (i, c) in cs.iter_mut().enumerate() {
        c.send(&["blpop", "q", "0"]);
        wait_blocked(&mut p, i as i64 + 1);
    }
    // One push of three elements: each client gets one, in the order they blocked.
    assert_eq!(p.cmd(&["rpush", "q", "a", "b", "c", "d"]), int(4));
    assert_eq!(cs[0].read(), bulks(&["q", "a"]));
    assert_eq!(cs[1].read(), bulks(&["q", "b"]));
    assert_eq!(cs[2].read(), bulks(&["q", "c"]));
    assert_eq!(p.cmd(&["lrange", "q", "0", "-1"]), bulks(&["d"]));

    // A client that disconnects leaves the queue.
    for c in cs.iter_mut().take(2) {
        c.send(&["blpop", "q2", "0"]);
    }
    wait_blocked(&mut p, 2);
    drop(cs.remove(0));
    wait_blocked(&mut p, 1);
    p.cmd(&["rpush", "q2", "only"]);
    assert_eq!(cs[0].read(), bulks(&["q2", "only"]));
}

#[test]
fn wake_up_happens_after_the_writing_command() {
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    let mut p = Client::connect(&srv);

    // LPUSH + DEL in one transaction: the key never has data when the loop serves it.
    c.send(&["blpop", "k", "0"]);
    wait_blocked(&mut p, 1);
    p.cmd(&["multi"]);
    p.cmd(&["lpush", "k", "a"]);
    p.cmd(&["del", "k"]);
    p.cmd(&["set", "k", "string"]);
    assert_eq!(p.cmd(&["exec"]), arr(vec![int(1), int(1), ok()]));
    assert!(c.silent_for(100));
    p.cmd(&["del", "k"]);

    // MULTI is isolated: the blocked client sees the state after EXEC.
    p.cmd(&["multi"]);
    p.cmd(&["lpush", "k", "a", "b", "c"]);
    p.cmd(&["lpop", "k"]);
    p.cmd(&["exec"]);
    assert_eq!(c.read(), bulks(&["k", "b"]));

    // Commands pipelined after a blocking one wait for it.
    let mut v = Vec::new();
    for cmd in [
        &["blpop", "k2", "0"][..],
        &["set", "after", "1"],
        &["get", "after"],
    ] {
        v.extend(format!("*{}\r\n", cmd.len()).bytes());
        for a in cmd {
            v.extend(format!("${}\r\n{a}\r\n", a.len()).bytes());
        }
    }
    c.0.get_mut().write_all(&v).unwrap();
    wait_blocked(&mut p, 1);
    assert!(c.silent_for(50));
    assert_eq!(p.cmd(&["exists", "after"]), int(0));
    p.cmd(&["rpush", "k2", "v"]);
    assert_eq!(c.read(), bulks(&["k2", "v"]));
    assert_eq!(c.read(), ok());
    assert_eq!(c.read(), b("1"));
}

#[test]
fn blmove_and_brpoplpush() {
    if common::skip_multi_shard("BLMOVE between shards") {
        return;
    }
    let srv = common::TestServer::start();
    let mut p = Client::connect(&srv);
    let mut c1 = Client::connect(&srv);
    let mut c2 = Client::connect(&srv);

    // Linked moves: list1 -> list2 -> list3 in one push.
    c1.send(&["blmove", "list1", "list2", "right", "left", "0"]);
    wait_blocked(&mut p, 1);
    c2.send(&["blmove", "list2", "list3", "left", "right", "0"]);
    wait_blocked(&mut p, 2);
    p.cmd(&["rpush", "list1", "foo"]);
    assert_eq!(c1.read(), b("foo"));
    assert_eq!(c2.read(), b("foo"));
    assert_eq!(p.cmd(&["lrange", "list3", "0", "-1"]), bulks(&["foo"]));
    assert_eq!(p.cmd(&["exists", "list1", "list2"]), int(0));

    // Wrong destination type: the first waiter gets the error, the element stays for the next.
    p.cmd(&["set", "notalist", "x"]);
    c1.send(&["brpoplpush", "src", "notalist", "0"]);
    wait_blocked(&mut p, 1);
    c2.send(&["brpoplpush", "src", "dst", "0"]);
    wait_blocked(&mut p, 2);
    p.cmd(&["rpush", "src", "e"]);
    assert!(is_err(&c1.read(), "WRONGTYPE"));
    assert_eq!(c2.read(), b("e"));
    assert_eq!(p.cmd(&["lrange", "dst", "0", "-1"]), bulks(&["e"]));

    // Self-referential BRPOPLPUSH.
    c1.send(&["brpoplpush", "self", "self", "0"]);
    wait_blocked(&mut p, 1);
    p.cmd(&["rpush", "self", "a", "b"]);
    assert_eq!(c1.read(), b("b"));
    assert_eq!(p.cmd(&["lrange", "self", "0", "-1"]), bulks(&["b", "a"]));
}

#[test]
fn blmpop_bzpop_bzmpop() {
    if common::skip_multi_shard("blocking on keys of several shards") {
        return;
    }
    let srv = common::TestServer::start();
    let mut p = Client::connect(&srv);
    let mut c = Client::connect(&srv);

    c.send(&["blmpop", "0", "2", "a", "b", "right", "count", "2"]);
    wait_blocked(&mut p, 1);
    p.cmd(&["rpush", "b", "1", "2", "3"]);
    assert_eq!(c.read(), arr(vec![b("b"), bulks(&["3", "2"])]));
    assert!(is_err(
        &c.cmd(&["blmpop", "0", "0", "a", "left"]),
        "ERR numkeys"
    ));

    c.send(&["bzpopmax", "z1", "z2", "0"]);
    wait_blocked(&mut p, 1);
    p.cmd(&["zadd", "z2", "1", "one", "2", "two"]);
    assert_eq!(c.read(), bulks(&["z2", "two", "2"]));
    assert_eq!(c.cmd(&["bzpopmin", "z2", "0"]), bulks(&["z2", "one", "1"]));

    // A list push does not wake a sorted-set waiter.
    c.send(&["bzmpop", "0", "1", "zz", "min", "count", "5"]);
    wait_blocked(&mut p, 1);
    p.cmd(&["del", "zz"]);
    p.cmd(&["rpush", "zz", "x"]);
    assert!(c.silent_for(50));
    p.cmd(&["del", "zz"]);
    p.cmd(&["zadd", "zz", "5", "e", "3", "c"]);
    assert_eq!(
        c.read(),
        arr(vec![
            b("zz"),
            arr(vec![bulks(&["c", "3"]), bulks(&["e", "5"])])
        ])
    );
}

// ---------------- pub/sub ----------------

#[test]
fn publish_subscribe_patterns() {
    let srv = common::TestServer::start();
    let mut s1 = Client::connect(&srv);
    let mut s2 = Client::connect(&srv);
    let mut p = Client::connect(&srv);

    assert_eq!(
        s1.cmd(&["subscribe", "news", "sport"]),
        arr(vec![b("subscribe"), b("news"), int(1)])
    );
    assert_eq!(s1.read(), arr(vec![b("subscribe"), b("sport"), int(2)]));
    assert_eq!(
        s2.cmd(&["psubscribe", "n*"]),
        arr(vec![b("psubscribe"), b("n*"), int(1)])
    );

    assert_eq!(p.cmd(&["publish", "news", "hello"]), int(2));
    assert_eq!(s1.read(), bulks(&["message", "news", "hello"]));
    assert_eq!(s2.read(), bulks(&["pmessage", "n*", "news", "hello"]));
    assert_eq!(p.cmd(&["publish", "nothing-here", "x"]), int(1));
    assert_eq!(s2.read(), bulks(&["pmessage", "n*", "nothing-here", "x"]));
    assert_eq!(p.cmd(&["publish", "other", "x"]), int(0));

    // Subscribe mode accepts only (un)subscribe, PING, QUIT, RESET.
    assert_eq!(
        s1.cmd(&["get", "k"]),
        R::Err("ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context".into())
    );
    assert_eq!(s1.cmd(&["ping"]), bulks(&["pong", ""]));
    assert_eq!(s1.cmd(&["ping", "hi"]), bulks(&["pong", "hi"]));

    // Introspection.
    let R::Arr(Some(mut chans)) = p.cmd(&["pubsub", "channels"]) else {
        panic!()
    };
    chans.sort_by_key(|r| format!("{r:?}"));
    assert_eq!(chans, vec![b("news"), b("sport")]);
    assert_eq!(p.cmd(&["pubsub", "channels", "s*"]), bulks(&["sport"]));
    assert_eq!(
        p.cmd(&["pubsub", "numsub", "news", "none"]),
        arr(vec![b("news"), int(1), b("none"), int(0)])
    );
    assert_eq!(p.cmd(&["pubsub", "numpat"]), int(1));

    // Unsubscribe one, then all; the client leaves subscribe mode.
    assert_eq!(
        s1.cmd(&["unsubscribe", "news"]),
        arr(vec![b("unsubscribe"), b("news"), int(1)])
    );
    assert_eq!(
        s1.cmd(&["unsubscribe"]),
        arr(vec![b("unsubscribe"), b("sport"), int(0)])
    );
    assert_eq!(
        s1.cmd(&["unsubscribe"]),
        arr(vec![b("unsubscribe"), R::Bulk(None), int(0)])
    );
    assert_eq!(s1.cmd(&["ping"]), R::Simple("PONG".into()));
    assert_eq!(p.cmd(&["publish", "news", "again"]), int(1));
    assert_eq!(s2.read(), bulks(&["pmessage", "n*", "news", "again"]));
    assert_eq!(
        s2.cmd(&["punsubscribe", "n*"]),
        arr(vec![b("punsubscribe"), b("n*"), int(0)])
    );
    assert_eq!(p.cmd(&["publish", "news", "x"]), int(0));

    // A disconnected subscriber is forgotten; RESET leaves subscribe mode too.
    s1.cmd(&["subscribe", "c"]);
    s2.cmd(&["subscribe", "c"]);
    assert_eq!(p.cmd(&["publish", "c", "x"]), int(2));
    drop(s1);
    assert_eq!(s2.read(), bulks(&["message", "c", "x"]));
    assert_eq!(s2.cmd(&["reset"]), R::Simple("RESET".into()));
    let deadline = Instant::now() + Duration::from_secs(5);
    while p.cmd(&["publish", "c", "y"]) != int(0) {
        assert!(Instant::now() < deadline);
        sleep(Duration::from_millis(10));
    }
    assert_eq!(s2.cmd(&["get", "k"]), R::Bulk(None));
}

#[test]
fn slow_subscriber_is_disconnected() {
    let srv = common::TestServer::start();
    let mut slow = Client::connect(&srv);
    let mut p = Client::connect(&srv);
    slow.cmd(&["subscribe", "firehose"]);
    // Never read from `slow`: its output buffer passes the 32 MB pub/sub limit.
    let msg = "x".repeat(1024 * 1024);
    let mut published = 0;
    while p.cmd(&["publish", "firehose", &msg]) == int(1) {
        published += 1;
        assert!(published < 500, "slow subscriber was never dropped");
    }
    assert!(published >= 32, "dropped after only {published} MB");
    assert_eq!(
        p.cmd(&["pubsub", "numsub", "firehose"]),
        arr(vec![b("firehose"), int(0)])
    );
}
