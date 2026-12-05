mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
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
    fn connect(srv: &common::TestServer) -> Client {
        let s = TcpStream::connect(("127.0.0.1", srv.port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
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
                std::io::Read::read_exact(&mut self.0, &mut buf).unwrap();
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
        let mut v = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            v.extend(format!("${}\r\n", a.len()).bytes());
            v.extend_from_slice(a.as_bytes());
            v.extend(b"\r\n");
        }
        self.0.get_mut().write_all(&v).unwrap();
        self.read()
    }

    fn ok(&mut self, args: &[&str]) {
        let r = self.cmd(args);
        assert!(!matches!(r, R::Err(_)), "{args:?} -> {r:?}");
    }
}

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Dir {
        let p = std::env::temp_dir().join(format!("rudis-aof-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }
    /// The AOF of a single-shard server; with `--threads N` the first of the N shard files.
    fn aof(&self) -> PathBuf {
        self.aofs().swap_remove(0)
    }
    /// Every shard's AOF file (`appendonly.aof`, or `appendonly.aof.<i>-of-<n>`).
    fn aofs(&self) -> Vec<PathBuf> {
        common::aof_paths(&self.0)
    }
    /// Where a stage 6 server kept shard 0's AOF (adopted into a manifest at startup).
    fn legacy_aof(&self) -> PathBuf {
        match common::threads() {
            1 => self.0.join("appendonly.aof"),
            n => self.0.join(format!("appendonly.aof.0-of-{n}")),
        }
    }
    /// Every file of the AOF, bases included.
    fn files(&self) -> Vec<PathBuf> {
        common::aof_files(&self.0)
    }
    /// The current incr files concatenated.
    fn read_all(&self) -> Vec<u8> {
        self.aofs()
            .iter()
            .flat_map(|p| std::fs::read(p).unwrap())
            .collect()
    }
    fn args(&self, fsync: &str) -> Vec<String> {
        vec![
            "--appendonly".into(),
            "yes".into(),
            "--appendfsync".into(),
            fsync.into(),
            "--dir".into(),
            self.0.to_str().unwrap().into(),
        ]
    }
    fn start(&self, fsync: &str) -> common::TestServer {
        common::TestServer::start_with(&self.args(fsync))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sorted_pairs(r: R) -> Vec<String> {
    let R::Arr(Some(v)) = r else {
        panic!("not an array: {r:?}")
    };
    let mut out: Vec<String> = v
        .into_iter()
        .map(|x| match x {
            R::Bulk(Some(b)) => String::from_utf8_lossy(&b).into_owned(),
            other => format!("{other:?}"),
        })
        .collect();
    out.sort();
    out
}

/// Full logical dump of databases 0..4: type, content and absolute expiry of every key.
fn dump(c: &mut Client) -> Vec<String> {
    let mut all = Vec::new();
    for db in 0..4 {
        c.ok(&["select", &db.to_string()]);
        for k in sorted_pairs(c.cmd(&["keys", "*"])) {
            let R::Simple(t) = c.cmd(&["type", &k]) else {
                panic!()
            };
            let body = match t.as_str() {
                "string" => format!("{:?}", c.cmd(&["get", &k])),
                "list" => format!("{:?}", c.cmd(&["lrange", &k, "0", "-1"])),
                "hash" => format!("{:?}", sorted_pairs(c.cmd(&["hgetall", &k]))),
                "set" => format!("{:?}", sorted_pairs(c.cmd(&["smembers", &k]))),
                "zset" => format!("{:?}", c.cmd(&["zrange", &k, "0", "-1", "withscores"])),
                _ => panic!("type {t}"),
            };
            let exp = c.cmd(&["pexpiretime", &k]);
            all.push(format!("{db} {k} {t} {body} {exp:?}"));
        }
    }
    c.ok(&["select", "0"]);
    all.sort();
    all
}

fn populate(c: &mut Client) {
    for i in 0..200 {
        c.ok(&["set", &format!("s{i}"), &format!("v{i}")]);
    }
    c.ok(&["set", "ttl", "x", "ex", "1000"]);
    c.ok(&["set", "ttl2", "x", "px", "900000"]);
    c.ok(&["setex", "ttl3", "500", "y"]);
    c.ok(&["set", "n", "10"]);
    c.ok(&["incr", "n"]);
    c.ok(&["incrbyfloat", "f", "0.1"]);
    c.ok(&["incrbyfloat", "f", "0.2"]);
    c.ok(&["rpush", "l", "a", "b", "c"]);
    c.ok(&["lpush", "l", "z"]);
    c.ok(&["lpop", "l"]);
    c.ok(&["hset", "h", "a", "1", "b", "2"]);
    c.ok(&["hincrbyfloat", "h", "c", "1.5"]);
    c.ok(&["sadd", "set", "1", "2", "3", "4", "5", "6"]);
    c.ok(&["spop", "set", "2"]);
    c.ok(&["spop", "set"]);
    c.ok(&["zadd", "z", "1", "a", "2.5", "b", "-3", "c"]);
    c.ok(&["zincrby", "z", "1", "a"]);
    c.ok(&["zpopmin", "z"]);
    c.ok(&["expire", "l", "1000"]);
    c.ok(&["rpush", "big", "x"]);
    for i in 0..300 {
        c.ok(&["sadd", "bigset", &format!("m{i}")]);
        c.ok(&["rpush", "big", &format!("e{i}")]);
        c.ok(&["zadd", "bigz", &i.to_string(), &format!("m{i}")]);
        c.ok(&["hset", "bigh", &format!("f{i}"), &format!("v{i}")]);
    }
    c.ok(&["pexpire", "bigz", "800000"]);
    c.ok(&["select", "2"]);
    c.ok(&["set", "other", "db2"]);
    c.ok(&["set", "gone", "1"]);
    c.ok(&["del", "gone"]);
    c.ok(&["set", "moved", "1"]);
    c.ok(&["move", "moved", "3"]);
    c.ok(&["copy", "other", "copied", "db", "1"]);
    c.ok(&["rename", "other", "renamed"]);
    c.ok(&["select", "1"]);
    c.ok(&["set", "tmp", "x"]);
    c.ok(&["flushdb"]);
    c.ok(&["set", "after-flush", "1"]);
    c.ok(&["select", "0"]);
}

#[test]
fn state_survives_kill9() {
    let dir = Dir::new("kill9");
    let before = {
        let srv = dir.start("everysec");
        let mut c = Client::connect(&srv);
        populate(&mut c);
        dump(&mut c)
    }; // server killed (SIGKILL) here
    assert!(before.len() > 200);
    let srv = dir.start("everysec");
    let mut c = Client::connect(&srv);
    assert_eq!(dump(&mut c), before);
    // Keeps appending after the restart.
    c.ok(&["set", "post", "restart"]);
    drop(c);
    drop(srv);
    let srv = dir.start("everysec");
    let mut c = Client::connect(&srv);
    assert_eq!(c.cmd(&["get", "post"]), R::Bulk(Some(b"restart".to_vec())));
}

#[test]
fn torn_tail_is_truncated() {
    let dir = Dir::new("torn");
    {
        let srv = dir.start("always");
        let mut c = Client::connect(&srv);
        c.ok(&["set", "a", "1"]);
        c.ok(&["set", "b", "2"]);
    }
    // Every shard file gets a torn tail (one file with a single shard).
    let lens = |d: &Dir| -> Vec<u64> { d.aofs().iter().map(|p| size(p)).collect() };
    let good_lens = lens(&dir);
    for p in dir.aofs() {
        let mut f = std::fs::OpenOptions::new().append(true).open(p).unwrap();
        f.write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nc\r\n$5\r\nhel")
            .unwrap();
    }
    let srv = dir.start("always");
    let mut c = Client::connect(&srv);
    assert_eq!(c.cmd(&["get", "b"]), R::Bulk(Some(b"2".to_vec())));
    assert_eq!(c.cmd(&["get", "c"]), R::Bulk(None));
    assert_eq!(lens(&dir), good_lens);
    c.ok(&["set", "c", "3"]);
    drop(c);
    drop(srv);
    let srv = dir.start("always");
    let mut c = Client::connect(&srv);
    assert_eq!(c.cmd(&["get", "c"]), R::Bulk(Some(b"3".to_vec())));
    assert_eq!(c.cmd(&["dbsize"]), R::Int(3));
}

#[test]
fn corruption_in_the_middle_stops_startup() {
    let dir = Dir::new("corrupt");
    std::fs::write(
        dir.legacy_aof(),
        b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$3\r\nBAD\r\n$1\r\nx\r\n*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_server"))
        .args(["--port", "0"])
        .args(["--threads", &common::threads().to_string()])
        .args(dir.args("no"))
        .stdout(Stdio::null())
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("corrupted append-only file"), "{err}");
    assert!(err.contains("BAD"), "{err}");
    // The file is left untouched for inspection.
    assert!(std::fs::metadata(dir.legacy_aof()).unwrap().len() > 50);
}

/// Value of an INFO field.
fn info_field(c: &mut Client, name: &str) -> String {
    let R::Bulk(Some(b)) = c.cmd(&["info"]) else {
        panic!("info")
    };
    let text = String::from_utf8(b).unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix(&format!("{name}:")))
        .unwrap_or_else(|| panic!("no {name} in INFO"))
        .to_string()
}

/// Wait until no AOF rewrite runs (BGREWRITEAOF is asynchronous since stage 10).
fn wait_rewrite(c: &mut Client) {
    for _ in 0..1000 {
        if info_field(c, "aof_rewrite_in_progress") == "0" {
            assert_eq!(info_field(c, "aof_last_bgrewrite_status"), "ok");
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("the AOF rewrite did not finish");
}

fn size(p: &Path) -> u64 {
    std::fs::metadata(p).unwrap().len()
}

#[test]
fn bgrewriteaof_shrinks_and_preserves_state() {
    let dir = Dir::new("rewrite");
    let srv = dir.start("everysec");
    let mut c = Client::connect(&srv);
    populate(&mut c);
    // Churn: overwrites make the log much bigger than the data.
    for round in 0..20 {
        for i in 0..100 {
            c.ok(&["set", &format!("s{i}"), &format!("round{round}")]);
        }
        c.ok(&["incr", "counter"]);
    }
    let before = dump(&mut c);
    let total = |d: &Dir| -> u64 { d.files().iter().map(|p| size(p)).sum() };
    let big = total(&dir);
    assert!(matches!(c.cmd(&["bgrewriteaof"]), R::Simple(_)));
    assert_eq!(c.cmd(&["ping"]), R::Simple("PONG".into()));
    wait_rewrite(&mut c);
    let small = total(&dir);
    // Only the files of the manifest are left.
    let on_disk = std::fs::read_dir(&dir.0)
        .unwrap()
        .filter(|e| {
            let n = e.as_ref().unwrap().file_name();
            let n = n.to_string_lossy();
            n.starts_with("appendonly.aof") && !n.ends_with(".manifest")
        })
        .count();
    assert_eq!(on_disk, dir.files().len());
    assert!(dir.files().iter().all(|p| p.exists()));
    assert!(small < big / 2, "{small} !< {big}/2");
    assert_eq!(dump(&mut c), before);
    // Writes after the rewrite go to the new file.
    c.ok(&["set", "after", "rewrite"]);
    c.ok(&["select", "3"]);
    c.ok(&["set", "after3", "rewrite"]);
    c.ok(&["select", "0"]);
    let expected = dump(&mut c);
    drop(c);
    drop(srv);
    let srv = dir.start("everysec");
    let mut c = Client::connect(&srv);
    assert_eq!(dump(&mut c), expected);
}

#[test]
fn appendfsync_always_loses_no_acknowledged_write() {
    let dir = Dir::new("always");
    let srv = dir.start("always");
    let port = srv.port;
    let handles: Vec<_> = (0..4)
        .map(|t| {
            std::thread::spawn(move || {
                let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                let mut c = Client(BufReader::new(s));
                for i in 0..500 {
                    let k = format!("k{t}-{i}");
                    assert_eq!(c.cmd(&["set", &k, &k]), R::Simple("OK".into()));
                    c.cmd(&["incr", &format!("cnt{t}")]);
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    drop(srv); // kill -9
    let srv = dir.start("always");
    let mut c = Client::connect(&srv);
    assert_eq!(c.cmd(&["dbsize"]), R::Int(4 * 500 + 4));
    for t in 0..4 {
        for i in 0..500 {
            let k = format!("k{t}-{i}");
            assert_eq!(c.cmd(&["get", &k]), R::Bulk(Some(k.clone().into_bytes())));
        }
        assert_eq!(
            c.cmd(&["get", &format!("cnt{t}")]),
            R::Bulk(Some(b"500".to_vec()))
        );
    }
}

#[test]
fn expiry_is_logged_as_del() {
    let dir = Dir::new("expire");
    {
        let srv = dir.start("always");
        let mut c = Client::connect(&srv);
        c.ok(&["set", "short", "x", "px", "100"]);
        c.ok(&["set", "lazy", "x", "px", "100"]);
        c.ok(&["set", "long", "x", "ex", "1000"]);
        std::thread::sleep(Duration::from_millis(400));
        // `lazy` may be removed by either path; reading it must not resurrect anything.
        assert_eq!(c.cmd(&["get", "lazy"]), R::Bulk(None));
        assert_eq!(c.cmd(&["dbsize"]), R::Int(1));
    }
    let log = dir.read_all();
    assert!(log.windows(3).any(|w| w == b"DEL"));
    assert!(log.windows(4).any(|w| w == b"PXAT"));
    let srv = dir.start("always");
    let mut c = Client::connect(&srv);
    assert_eq!(c.cmd(&["dbsize"]), R::Int(1));
    assert_eq!(c.cmd(&["get", "short"]), R::Bulk(None));
}

#[test]
fn appendonly_off_writes_nothing() {
    let dir = Dir::new("off");
    let srv = common::TestServer::start_with(&["--dir".into(), dir.0.to_str().unwrap().into()]);
    let mut c = Client::connect(&srv);
    c.ok(&["set", "a", "1"]);
    let names: Vec<String> = std::fs::read_dir(&dir.0)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().all(|n| !n.starts_with("appendonly")),
        "{names:?}"
    );
}

#[test]
fn transaction_is_logged_as_multi_exec_and_a_torn_one_is_dropped() {
    let dir = Dir::new("multi");
    {
        let srv = dir.start("always");
        let mut c = Client::connect(&srv);
        c.ok(&["set", "before", "1"]);
        c.ok(&["multi"]);
        c.ok(&["set", "t1", "a"]);
        c.ok(&["select", "2"]);
        c.ok(&["incr", "t2"]);
        c.ok(&["get", "t2"]);
        assert_eq!(
            c.cmd(&["exec"]),
            R::Arr(Some(vec![
                R::Simple("OK".into()),
                R::Simple("OK".into()),
                R::Int(1),
                R::Bulk(Some(b"1".to_vec())),
            ]))
        );
        // A transaction with a single write is logged as that write alone.
        c.ok(&["multi"]);
        c.ok(&["set", "single", "1"]);
        c.ok(&["get", "single"]);
        c.ok(&["exec"]);
        // Blocking pops inside MULTI do not block; a served one is logged as RPOP.
        c.ok(&["rpush", "l", "x"]);
        c.ok(&["multi"]);
        c.ok(&["brpop", "l", "0"]);
        c.ok(&["brpop", "l", "0"]);
        assert_eq!(
            c.cmd(&["exec"]),
            R::Arr(Some(vec![
                R::Arr(Some(vec![
                    R::Bulk(Some(b"l".to_vec())),
                    R::Bulk(Some(b"x".to_vec()))
                ])),
                R::Arr(None),
            ]))
        );
        // Stage 11A: with several shards this one may span shards (a transaction with intents):
        // each shard's part with more than one command is still one MULTI / EXEC group.
        c.ok(&["multi"]);
        c.ok(&["incr", "txa"]);
        c.ok(&["incr", "txa"]);
        c.ok(&["set", "txb", "1"]);
        c.ok(&["set", "txc", "1"]);
        assert_eq!(c.cmd(&["exec"]), {
            let ok = R::Simple("OK".into());
            R::Arr(Some(vec![R::Int(1), R::Int(2), ok.clone(), ok]))
        });
    }
    let text = String::from_utf8_lossy(&dir.read_all()).into_owned();
    let cmds: Vec<&str> = text
        .split("\r\n")
        .filter(|l| !l.starts_with('*') && !l.starts_with('$') && !l.is_empty())
        .collect();
    let joined = cmds.join(" ");
    let at = joined
        .find("incr txa incr txa")
        .expect("transaction logged");
    let before = joined[..at].trim_end();
    assert!(
        before.ends_with("MULTI") || before.ends_with("MULTI SELECT 2"),
        "{joined}"
    );
    if common::threads() == 1 {
        assert!(
            joined.contains("MULTI set t1 a SELECT 2 incr t2 EXEC set single 1 rpush l x RPOP l"),
            "{joined}"
        );
        assert_eq!(joined.matches("MULTI").count(), 2, "{joined}");
    } else {
        // Each shard logs its part of the cross-shard transaction (wrapped in MULTI / EXEC
        // where that part has more than one command).
        for part in ["set t1 a", "incr t2", "set single 1", "rpush l x RPOP l"] {
            assert!(joined.contains(part), "{part}: {joined}");
        }
        assert_eq!(
            joined.matches("MULTI").count(),
            joined.matches("EXEC").count(),
            "{joined}"
        );
    }

    // A crash in the middle of writing a transaction: drop the whole MULTI block.
    let good_len = std::fs::metadata(dir.aof()).unwrap().len();
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(dir.aof())
        .unwrap();
    f.write_all(b"*1\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$4\r\nhalf\r\n$1\r\n1\r\n*3\r\n$3\r\nSET\r\n$4\r\nhal")
        .unwrap();
    drop(f);
    let srv = dir.start("always");
    let mut c = Client::connect(&srv);
    assert_eq!(c.cmd(&["get", "t1"]), R::Bulk(Some(b"a".to_vec())));
    assert_eq!(c.cmd(&["get", "half"]), R::Bulk(None));
    c.ok(&["select", "2"]);
    assert_eq!(c.cmd(&["llen", "l"]), R::Int(0));
    assert_eq!(c.cmd(&["get", "single"]), R::Bulk(Some(b"1".to_vec())));
    assert_eq!(c.cmd(&["get", "t2"]), R::Bulk(Some(b"1".to_vec())));
    assert_eq!(std::fs::metadata(dir.aof()).unwrap().len(), good_len);
}
