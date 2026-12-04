//! Stage 7: maxmemory, eviction policies, lazy free.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[derive(Debug, PartialEq, Clone)]
enum R {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Arr(Option<Vec<R>>),
}

struct Client(BufReader<TcpStream>);

fn encode(v: &mut Vec<u8>, args: &[&[u8]]) {
    v.extend(format!("*{}\r\n", args.len()).bytes());
    for a in args {
        v.extend(format!("${}\r\n", a.len()).bytes());
        v.extend_from_slice(a);
        v.extend(b"\r\n");
    }
}

impl Client {
    fn connect(srv: &common::TestServer) -> Client {
        let s = TcpStream::connect(("127.0.0.1", srv.port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        Client(BufReader::new(s))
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
        let mut v = Vec::new();
        let a: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        encode(&mut v, &a);
        self.0.get_mut().write_all(&v).unwrap();
        self.read()
    }

    fn ok(&mut self, args: &[&str]) {
        let r = self.cmd(args);
        assert!(!matches!(r, R::Err(_)), "{args:?} -> {r:?}");
    }

    fn int(&mut self, args: &[&str]) -> i64 {
        match self.cmd(args) {
            R::Int(n) => n,
            r => panic!("{args:?} -> {r:?}"),
        }
    }

    /// Send `cmds` pipelined; returns the error replies.
    fn pipeline(&mut self, cmds: &[Vec<Vec<u8>>]) -> Vec<String> {
        let mut v = Vec::new();
        for c in cmds {
            let a: Vec<&[u8]> = c.iter().map(|x| x.as_slice()).collect();
            encode(&mut v, &a);
        }
        self.0.get_mut().write_all(&v).unwrap();
        let mut errs = Vec::new();
        for _ in cmds {
            if let R::Err(e) = self.read() {
                errs.push(e);
            }
        }
        errs
    }

    /// A numeric field of INFO.
    fn info(&mut self, field: &str) -> u64 {
        let R::Bulk(Some(b)) = self.cmd(&["info"]) else {
            panic!("info")
        };
        let s = String::from_utf8(b).unwrap();
        s.lines()
            .find_map(|l| l.strip_prefix(&format!("{field}:")))
            .unwrap_or_else(|| panic!("no {field} in INFO"))
            .parse()
            .unwrap()
    }
}

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(|s| s.to_string()).collect()
}

const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";

/// Done criterion (scaled down): continuous writes of new keys under allkeys-lru keep
/// `used_memory` near the limit and never get OOM.
#[test]
fn allkeys_lru_holds_the_limit_without_oom() {
    const LIMIT: u64 = 16 << 20;
    let srv = common::TestServer::start_with(&args(&[
        "--maxmemory",
        "16mb",
        "--maxmemory-policy",
        "allkeys-lru",
    ]));
    let mut c = Client::connect(&srv);
    assert_eq!(c.info("maxmemory"), LIMIT);
    let value = vec![b'x'; 100];
    let mut peak = 0;
    for batch in 0..200 {
        let cmds: Vec<Vec<Vec<u8>>> = (0..1000)
            .map(|i| {
                vec![
                    b"SET".to_vec(),
                    format!("key:{}", batch * 1000 + i).into_bytes(),
                    value.clone(),
                ]
            })
            .collect();
        let errs = c.pipeline(&cmds);
        assert!(errs.is_empty(), "batch {batch}: {:?}", &errs[..1]);
        if batch % 10 == 9 {
            peak = peak.max(c.info("used_memory"));
        }
    }
    let used = c.info("used_memory");
    let keys = c.int(&["dbsize"]) as u64;
    let evicted = c.info("evicted_keys");
    assert!(
        evicted > 0 && keys + evicted == 200_000,
        "{keys} + {evicted}"
    );
    assert!(keys > 20_000, "kept only {keys} keys");
    // Overshoot comes from the hash table doubling its bucket array in one allocation.
    assert!(peak < LIMIT + LIMIT / 4, "peak {peak}");
    assert!(used <= LIMIT + LIMIT / 4, "used {used}");
    // Recently written keys survive, the oldest are mostly gone (statistical: the LRU clock
    // has 1 s resolution, so keys written within the same second tie).
    let exists = |c: &mut Client, range: std::ops::Range<u32>| {
        let keys: Vec<String> = range.map(|i| format!("key:{i}")).collect();
        let mut a = vec!["exists"];
        a.extend(keys.iter().map(|s| s.as_str()));
        c.int(&a)
    };
    assert!(exists(&mut c, 199_000..200_000) >= 900);
    assert!(exists(&mut c, 0..1000) <= 300);
}

#[test]
fn noeviction_refuses_denyoom_commands_only() {
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    c.ok(&["set", "a", "1"]);
    c.ok(&["rpush", "l", "x"]);
    c.ok(&["config", "set", "maxmemory", "1"]);
    assert_eq!(c.cmd(&["set", "b", "1"]), R::Err(OOM.into()));
    assert_eq!(c.cmd(&["rpush", "l", "y"]), R::Err(OOM.into()));
    // Reads and deletes still work.
    assert_eq!(c.cmd(&["get", "a"]), R::Bulk(Some(b"1".to_vec())));
    assert_eq!(c.cmd(&["lpop", "l"]), R::Bulk(Some(b"x".to_vec())));
    assert_eq!(c.int(&["del", "a"]), 1);
    c.ok(&["config", "set", "maxmemory", "0"]);
    c.ok(&["set", "b", "1"]);
}

#[test]
fn volatile_lru_evicts_only_keys_with_ttl() {
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    let big = "v".repeat(1000);
    let mut cmds = Vec::new();
    for i in 0..2000 {
        cmds.push(vec![
            b"SET".to_vec(),
            format!("p{i}").into_bytes(),
            big.clone().into_bytes(),
        ]);
        cmds.push(vec![
            b"SET".to_vec(),
            format!("t{i}").into_bytes(),
            big.clone().into_bytes(),
            b"EX".to_vec(),
            b"1000".to_vec(),
        ]);
    }
    assert!(c.pipeline(&cmds).is_empty());
    let used = c.info("used_memory");
    c.ok(&["config", "set", "maxmemory-policy", "volatile-lru"]);
    c.ok(&["config", "set", "maxmemory", &(used - 500_000).to_string()]);
    c.ok(&["set", "new", "1"]);
    wait_below_limit(&mut c);
    let evicted = c.info("evicted_keys");
    assert!(evicted >= 300, "evicted {evicted}");
    assert!(c.int(&["dbsize"]) < 4001);
    let persistent: Vec<String> = (0..2000).map(|i| format!("p{i}")).collect();
    let mut ex = vec!["exists"];
    ex.extend(persistent.iter().map(|s| s.as_str()));
    assert_eq!(c.int(&ex), 2000);
    // No candidates left: OOM even though persistent keys could be freed.
    c.ok(&["config", "set", "maxmemory", "1"]);
    assert!(set_until_oom(&mut c));
    assert_eq!(c.int(&ex), 2000);
    // allkeys-random can free them (a time-limited round that freed something lets the
    // command through; OOM comes once nothing is left).
    c.ok(&["config", "set", "maxmemory-policy", "allkeys-random"]);
    assert!(set_until_oom(&mut c));
    assert_eq!(c.int(&["dbsize"]), 0);
}

/// Repeat a write until it is refused with OOM; false if it never is.
fn set_until_oom(c: &mut Client) -> bool {
    (0..10_000).any(|_| c.cmd(&["set", "x", "1"]) == R::Err(OOM.into()))
}

#[test]
fn config_get_set_memory_parameters() {
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    c.ok(&["config", "set", "maxmemory", "100mb"]);
    c.ok(&["config", "set", "maxmemory-policy", "ALLKEYS-LRU"]);
    c.ok(&["config", "set", "maxmemory-samples", "10"]);
    let get = |c: &mut Client, k: &str| match c.cmd(&["config", "get", k]) {
        R::Arr(Some(v)) => v[1].clone(),
        r => panic!("{r:?}"),
    };
    assert_eq!(
        get(&mut c, "maxmemory"),
        R::Bulk(Some(b"104857600".to_vec()))
    );
    assert_eq!(
        get(&mut c, "maxmemory-policy"),
        R::Bulk(Some(b"allkeys-lru".to_vec()))
    );
    assert_eq!(
        get(&mut c, "maxmemory-samples"),
        R::Bulk(Some(b"10".to_vec()))
    );
    assert!(matches!(
        c.cmd(&["config", "set", "maxmemory-policy", "lru-please"]),
        R::Err(e) if e.starts_with("ERR CONFIG SET failed")
    ));
    assert!(matches!(
        c.cmd(&["config", "set", "maxmemory", "lots"]),
        R::Err(e) if e.starts_with("ERR CONFIG SET failed")
    ));
    assert!(c.info("used_memory") > 0);
    assert_eq!(c.info("maxmemory"), 100 << 20);
}

/// Wait until eviction (continued by later commands and the cron tick) brought memory under
/// `maxmemory`.
fn wait_below_limit(c: &mut Client) {
    let deadline = Instant::now() + Duration::from_secs(10);
    // INFO itself allocates its reply after the eviction check: allow a little slack.
    while c.info("used_memory") > c.info("maxmemory") + 64 * 1024 {
        assert!(
            Instant::now() < deadline,
            "memory stays above maxmemory: used {} max {} keys {}",
            c.info("used_memory"),
            c.info("maxmemory"),
            c.int(&["dbsize"])
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn sadd_many(c: &mut Client, key: &str, n: usize) {
    let mut cmd = vec![b"SADD".to_vec(), key.as_bytes().to_vec()];
    cmd.extend((0..n).map(|i| format!("member:{i}").into_bytes()));
    assert!(c.pipeline(&[cmd]).is_empty());
}

fn wait_lazyfreed(c: &mut Client, at_least: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.info("lazyfreed_objects") < at_least {
        assert!(Instant::now() < deadline, "background free did not happen");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn unlink_del_and_flush_async_free_in_background() {
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    // UNLINK: always lazy, even for a small value.
    c.ok(&["set", "s", "v"]);
    assert_eq!(c.int(&["unlink", "s", "missing"]), 1);
    wait_lazyfreed(&mut c, 1);
    // DEL: big collections go to the background, small ones are freed in place.
    sadd_many(&mut c, "big", 1000);
    sadd_many(&mut c, "small", 10);
    assert_eq!(c.int(&["del", "small"]), 1);
    assert_eq!(c.info("lazyfreed_objects"), 1);
    assert_eq!(c.int(&["del", "big"]), 1);
    wait_lazyfreed(&mut c, 2);
    // With lazyfree-lazy-user-del off DEL is synchronous.
    c.ok(&["config", "set", "lazyfree-lazy-user-del", "no"]);
    sadd_many(&mut c, "big", 1000);
    assert_eq!(c.int(&["del", "big"]), 1);
    assert_eq!(c.info("lazyfreed_objects"), 2);
    assert_eq!(c.int(&["exists", "big"]), 0);
    // FLUSHALL ASYNC hands whole tables over: one job per non-empty database.
    sadd_many(&mut c, "big", 1000);
    c.ok(&["select", "3"]);
    c.ok(&["set", "k", "v"]);
    c.ok(&["flushall", "async"]);
    assert_eq!(c.int(&["dbsize"]), 0);
    c.ok(&["select", "0"]);
    assert_eq!(c.int(&["dbsize"]), 0);
    wait_lazyfreed(&mut c, 4);
    c.ok(&["set", "k", "v"]);
    c.ok(&["flushdb", "ASYNC"]);
    assert_eq!(c.int(&["dbsize"]), 0);
    wait_lazyfreed(&mut c, 5);
    c.ok(&["flushdb", "sync"]);
    assert_eq!(
        c.cmd(&["flushall", "later"]),
        R::Err("ERR syntax error".into())
    );
    assert_eq!(c.info("lazyfree_pending_objects"), 0);
}

#[test]
fn del_of_an_expired_key_returns_zero() {
    let srv = common::TestServer::start();
    let mut c = Client::connect(&srv);
    c.ok(&["set", "k", "v", "px", "1"]);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(c.int(&["del", "k"]), 0);
    assert_eq!(c.int(&["unlink", "k"]), 0);
}

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Evicted keys reach the AOF as DEL: after a restart the dataset is the same.
#[test]
fn evictions_are_logged_to_the_aof() {
    let dir = Dir(std::env::temp_dir().join(format!("rudis-evict-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();
    let base = args(&[
        "--appendonly",
        "yes",
        "--appendfsync",
        "always",
        "--dir",
        dir.0.to_str().unwrap(),
    ]);
    let srv = common::TestServer::start_with(&base);
    let mut c = Client::connect(&srv);
    let value = vec![b'x'; 200];
    let cmds: Vec<Vec<Vec<u8>>> = (0..5000)
        .map(|i| vec![b"SET".to_vec(), format!("k{i}").into_bytes(), value.clone()])
        .collect();
    assert!(c.pipeline(&cmds).is_empty());
    let used = c.info("used_memory");
    c.ok(&["config", "set", "maxmemory-policy", "allkeys-lru"]);
    c.ok(&["config", "set", "maxmemory", &(used - 300_000).to_string()]);
    c.ok(&["set", "trigger", "1"]);
    wait_below_limit(&mut c);
    let left = c.int(&["dbsize"]);
    assert!(left < 5000, "{left}");
    drop(c);
    drop(srv);
    let aof: Vec<u8> = common::aof_paths(&dir.0)
        .iter()
        .flat_map(|p| std::fs::read(p).unwrap())
        .collect();
    assert!(aof.windows(9).any(|w| w == b"$3\r\nDEL\r\n"));
    let srv = common::TestServer::start_with(&base);
    let mut c = Client::connect(&srv);
    assert_eq!(c.int(&["dbsize"]), left);
}
