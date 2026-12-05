//! Stage 10: snapshots without fork. BGSAVE under concurrent writes is an image of the moment
//! it was started; kill -9 at any point of BGSAVE or BGREWRITEAOF leaves a loadable,
//! consistent state. Run with `RUDIS_TEST_THREADS` = 1 and 4.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, PartialEq, Clone)]
enum R {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Arr(Option<Vec<R>>),
}

struct Client(BufReader<TcpStream>);

impl Client {
    fn connect(port: u16) -> Client {
        let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        Client(BufReader::new(s))
    }

    fn encode(out: &mut Vec<u8>, args: &[&str]) {
        out.extend(format!("*{}\r\n", args.len()).bytes());
        for a in args {
            out.extend(format!("${}\r\n", a.len()).bytes());
            out.extend_from_slice(a.as_bytes());
            out.extend(b"\r\n");
        }
    }

    fn read(&mut self) -> R {
        let mut l = String::new();
        self.0.read_line(&mut l).unwrap();
        assert!(l.ends_with("\r\n"), "bad line {l:?}");
        l.truncate(l.len() - 2);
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
        Self::encode(&mut v, args);
        self.0.get_mut().write_all(&v).unwrap();
        self.read()
    }

    /// Send many commands at once, read every reply; panics on an error reply.
    fn pipeline(&mut self, cmds: &[Vec<String>]) {
        let mut v = Vec::new();
        for c in cmds {
            let a: Vec<&str> = c.iter().map(String::as_str).collect();
            Self::encode(&mut v, &a);
        }
        self.0.get_mut().write_all(&v).unwrap();
        for c in cmds {
            let r = self.read();
            assert!(!matches!(r, R::Err(_)), "{c:?} -> {r:?}");
        }
    }

    fn info(&mut self, name: &str) -> String {
        let R::Bulk(Some(b)) = self.cmd(&["info"]) else {
            panic!("info")
        };
        String::from_utf8(b)
            .unwrap()
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{name}:")).map(str::to_string))
            .unwrap_or_else(|| panic!("no {name} in INFO"))
    }

    /// Wait until no BGSAVE / AOF rewrite runs; returns the status of the last one.
    fn wait_jobs(&mut self) -> (String, String) {
        for _ in 0..6000 {
            if self.info("rdb_bgsave_in_progress") == "0"
                && self.info("aof_rewrite_in_progress") == "0"
            {
                return (
                    self.info("rdb_last_bgsave_status"),
                    self.info("aof_last_bgrewrite_status"),
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("background job did not finish");
    }

    /// MGET of `keys` in batches.
    fn mget(&mut self, keys: &[String]) -> Vec<Option<String>> {
        let mut out = Vec::new();
        for chunk in keys.chunks(500) {
            let mut args = vec!["mget"];
            args.extend(chunk.iter().map(String::as_str));
            let R::Arr(Some(v)) = self.cmd(&args) else {
                panic!("mget")
            };
            out.extend(v.into_iter().map(|r| match r {
                R::Bulk(b) => b.map(|b| String::from_utf8(b).unwrap()),
                r => panic!("{r:?}"),
            }));
        }
        out
    }
}

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Dir {
        let p = std::env::temp_dir().join(format!("rudis-bg-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }

    fn args(&self, aof: bool) -> Vec<String> {
        let mut a = vec!["--dir".into(), self.0.to_str().unwrap().into()];
        if aof {
            a.extend(["--appendonly".into(), "yes".into()]);
            a.extend(["--appendfsync".into(), "always".into()]);
        }
        a
    }

    fn start(&self, aof: bool) -> common::TestServer {
        common::TestServer::start_with(&self.args(aof))
    }

    fn names(&self) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(&self.0)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn keys(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i}")).collect()
}

/// SET `prefix<i>` = `value` for `n` keys, pipelined.
fn fill(c: &mut Client, prefix: &str, n: usize, value: &str) {
    let all = keys(prefix, n);
    for chunk in all.chunks(2000) {
        let cmds: Vec<Vec<String>> = chunk
            .iter()
            .map(|k| vec!["set".into(), k.clone(), value.into()])
            .collect();
        c.pipeline(&cmds);
    }
}

const N: usize = 100_000;

#[test]
fn bgsave_is_the_image_of_its_start_under_writes() {
    let dir = Dir::new("pit");
    let srv = dir.start(false);
    let mut c = Client::connect(srv.port);
    fill(&mut c, "k", N, "before");
    c.cmd(&["select", "1"]);
    fill(&mut c, "d1-", 1000, "x");
    c.cmd(&["select", "0"]);
    for i in 0..100 {
        c.cmd(&["set", &format!("t{i}"), "ttl", "ex", "100000"]);
    }
    let R::Int(lastsave) = c.cmd(&["lastsave"]) else {
        panic!()
    };
    assert_eq!(
        c.cmd(&["bgsave"]),
        R::Simple("Background saving started".into())
    );
    // Everything below runs after the cut.
    let port = srv.port;
    let writers: Vec<_> = (0..3)
        .map(|t| {
            std::thread::spawn(move || {
                let mut c = Client::connect(port);
                let mut i = t;
                let mut rounds = 0;
                while rounds < 3 || c.info("rdb_bgsave_in_progress") == "1" {
                    rounds += 1;
                    let mut cmds: Vec<Vec<String>> = Vec::new();
                    for _ in 0..500 {
                        let k = format!("k{}", i % N);
                        match i % 5 {
                            0 => cmds.push(vec!["del".into(), k]),
                            1 => cmds.push(vec!["set".into(), format!("new{i}"), "n".into()]),
                            2 => cmds.push(vec!["pexpire".into(), k, "1".into()]),
                            3 => cmds.push(vec!["append".into(), k, "+".into()]),
                            _ => cmds.push(vec!["set".into(), k, "after".into()]),
                        }
                        i += 3;
                    }
                    cmds.push(vec!["del".into(), format!("t{}", i % 100)]);
                    c.pipeline(&cmds);
                }
                // The other databases change too.
                c.cmd(&["select", "1"]);
                c.cmd(&["flushdb"]);
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
    assert_eq!(c.wait_jobs().0, "ok");
    let R::Int(t) = c.cmd(&["lastsave"]) else {
        panic!()
    };
    assert!(t >= lastsave && lastsave > 0);
    // Parts plus the manifest; nothing else left behind.
    let names = dir.names();
    assert_eq!(names.len(), common::threads() + 1, "{names:?}");
    drop(c);
    drop(srv);

    let srv = dir.start(false);
    let mut c = Client::connect(srv.port);
    assert_eq!(c.cmd(&["dbsize"]), R::Int(N as i64 + 100));
    let vals = c.mget(&keys("k", N));
    assert!(vals.iter().all(|v| v.as_deref() == Some("before")));
    assert!(c.mget(&keys("new", 3000)).iter().all(Option::is_none));
    let R::Int(ttl) = c.cmd(&["ttl", "t5"]) else {
        panic!()
    };
    assert!(ttl > 99_000, "{ttl}");
    c.cmd(&["select", "1"]);
    assert_eq!(c.cmd(&["dbsize"]), R::Int(1000));
}

#[test]
fn bgsave_and_bgrewriteaof_refuse_to_overlap_and_save_works_after() {
    let dir = Dir::new("overlap");
    let srv = dir.start(true);
    let mut c = Client::connect(srv.port);
    fill(&mut c, "k", N, "v");
    assert_eq!(
        c.cmd(&["bgsave"]),
        R::Simple("Background saving started".into())
    );
    match c.cmd(&["bgsave"]) {
        // Already finished on a fast machine.
        R::Simple(_) => {}
        R::Err(e) => assert!(e.contains("in progress"), "{e}"),
        r => panic!("{r:?}"),
    }
    match c.cmd(&["bgrewriteaof"]) {
        R::Simple(_) => {}
        R::Err(e) => assert!(e.contains("in progress"), "{e}"),
        r => panic!("{r:?}"),
    }
    assert_eq!(c.wait_jobs(), ("ok".into(), "ok".into()));
    assert_eq!(
        c.cmd(&["bgsave", "schedule"]),
        R::Simple("Background saving started".into())
    );
    c.wait_jobs();
    // SAVE replaces the manifest with a single file; the parts go away.
    c.cmd(&["set", "after-save", "1"]);
    assert_eq!(c.cmd(&["save"]), R::Simple("OK".into()));
    assert!(
        dir.names().iter().all(|n| !n.ends_with(".part")),
        "{:?}",
        dir.names()
    );
    assert_eq!(
        c.cmd(&["bgrewriteaof"]),
        R::Simple("Background append only file rewriting started".into())
    );
    c.wait_jobs();
    let expected = c.cmd(&["dbsize"]);
    drop(c);
    drop(srv);
    let srv = dir.start(true);
    let mut c = Client::connect(srv.port);
    assert_eq!(c.cmd(&["dbsize"]), expected);
    assert_eq!(c.cmd(&["get", "after-save"]), R::Bulk(Some(b"1".to_vec())));
}

/// kill -9 at different moments of BGREWRITEAOF (with writes going on): every acknowledged
/// write survives (appendfsync always) and nothing else appears.
#[test]
fn kill9_during_bgrewriteaof_loses_nothing() {
    let dir = Dir::new("kill-rewrite");
    {
        let srv = dir.start(true);
        let mut c = Client::connect(srv.port);
        fill(&mut c, "k", N, "base");
    }
    let mut acked = 0usize;
    for (round, delay_ms) in [0u64, 2, 10, 30, 80, 200, 1000].into_iter().enumerate() {
        let srv = dir.start(true);
        let mut c = Client::connect(srv.port);
        // Everything acknowledged before is there.
        assert_eq!(
            c.cmd(&["dbsize"]),
            R::Int((N + acked) as i64),
            "round {round}"
        );
        assert_eq!(c.cmd(&["get", "k77"]), R::Bulk(Some(b"base".to_vec())));
        if acked > 0 {
            let w = c.mget(&keys("w", acked));
            assert!(w.iter().all(|v| v.as_deref() == Some("1")), "round {round}");
        }
        assert!(matches!(c.cmd(&["bgrewriteaof"]), R::Simple(_)));
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_millis(delay_ms) || !acked.is_multiple_of(50) {
            assert_eq!(
                c.cmd(&["set", &format!("w{acked}"), "1"]),
                R::Simple("OK".into())
            );
            acked += 1;
        }
        drop(c);
        drop(srv); // kill -9
    }
    let srv = dir.start(true);
    let mut c = Client::connect(srv.port);
    assert_eq!(c.cmd(&["dbsize"]), R::Int((N + acked) as i64));
    c.wait_jobs();
    // Only the files of the manifest are left.
    let listed = common::aof_files(&dir.0);
    let aof_names: Vec<String> = dir
        .names()
        .into_iter()
        .filter(|n| n.starts_with("appendonly.aof") && !n.ends_with(".manifest"))
        .collect();
    assert_eq!(aof_names.len(), listed.len(), "{aof_names:?}");
}

/// kill -9 during BGSAVE: the restart loads either the previous snapshot or the new one, each
/// complete; partial files are removed.
#[test]
fn kill9_during_bgsave_keeps_a_complete_snapshot() {
    let dir = Dir::new("kill-bgsave");
    {
        let srv = dir.start(false);
        let mut c = Client::connect(srv.port);
        fill(&mut c, "k", N, "v0");
        assert_eq!(c.cmd(&["save"]), R::Simple("OK".into()));
    }
    let mut prev = "v0".to_string();
    let delays = [0u64, 5, 20, 60, 150, 3000];
    for (round, delay_ms) in delays.into_iter().enumerate() {
        let srv = dir.start(false);
        let mut c = Client::connect(srv.port);
        // Leftovers of the killed BGSAVE are gone: a single file or a complete set of parts.
        let parts = dir.names().iter().filter(|n| n.ends_with(".part")).count();
        assert!(
            parts == 0 || parts == common::threads(),
            "{:?}",
            dir.names()
        );
        let vals = c.mget(&keys("k", N));
        let got = vals[0].clone().unwrap();
        assert!(
            vals.iter().all(|v| v.as_deref() == Some(got.as_str())),
            "mixed snapshot after a kill at round {round}"
        );
        // The previous snapshot or the one the killed BGSAVE was writing.
        assert!(got == prev || got == format!("v{round}"), "{got} {prev}");
        if round > 0 && delays[round - 1] >= 3000 {
            assert_eq!(got, format!("v{round}"), "a finished BGSAVE was lost");
        }
        prev = got;
        if round + 1 == delays.len() {
            break;
        }
        fill(&mut c, "k", N, &format!("v{}", round + 1));
        assert!(matches!(c.cmd(&["bgsave"]), R::Simple(_)));
        std::thread::sleep(Duration::from_millis(delay_ms));
        // Written after the cut: never part of any snapshot.
        fill(&mut c, "k", 1000, "later");
        if delay_ms >= 3000 {
            assert_eq!(c.wait_jobs().0, "ok");
        }
        drop(c);
        drop(srv); // kill -9
    }
}
