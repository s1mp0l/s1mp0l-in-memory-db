mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

fn tmp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("rudis-it-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn dir_args(dir: &std::path::Path) -> Vec<String> {
    vec!["--dir".into(), dir.to_str().unwrap().into()]
}

/// Sends one command and returns the raw reply (enough to compare answers verbatim).
fn cmd(s: &mut TcpStream, args: &[&str]) -> String {
    let mut v = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        v.extend(format!("${}\r\n{a}\r\n", a.len()).bytes());
    }
    s.write_all(&v).unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let mut buf = vec![0u8; 65536];
    let n = s.read(&mut buf).unwrap();
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

fn connect(port: u16) -> TcpStream {
    let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s
}

const QUERIES: &[&[&str]] = &[
    &["GET", "s"],
    &["PTTL", "s"],
    &["LRANGE", "l", "0", "-1"],
    &["HGETALL", "h"],
    &["SMEMBERS", "si"],
    &["SCARD", "sh"],
    &["ZRANGE", "z", "0", "-1", "WITHSCORES"],
    &["TTL", "t"],
    &["SELECT", "3"],
    &["GET", "other"],
    &["DBSIZE"],
];

#[test]
fn save_restart_keeps_data() {
    let dir = tmp_dir("save");
    let srv = common::TestServer::start_with(&dir_args(&dir));
    let mut c = connect(srv.port);
    for a in [
        &["SET", "s", "hello"][..],
        &["RPUSH", "l", "a", "b", "c"],
        &["HSET", "h", "f", "v"], // one field: HGETALL order is unspecified
        &["SADD", "si", "3", "1", "2"],
        &["SADD", "sh", "x", "y"],
        &["ZADD", "z", "1.5", "a", "-2", "b"],
        &["SET", "t", "v", "EX", "1000"],
        &["SELECT", "3"],
        &["SET", "other", "o"],
        &["SELECT", "0"],
    ] {
        cmd(&mut c, a);
    }
    assert_eq!(cmd(&mut c, &["SAVE"]), "+OK\r\n");
    // Expiry can differ by the load time only; compare the rest verbatim.
    let before: Vec<String> = QUERIES
        .iter()
        .filter(|q| q[0] != "TTL")
        .map(|q| cmd(&mut c, q))
        .collect();
    drop(c);
    drop(srv);

    let srv = common::TestServer::start_with(&dir_args(&dir));
    let mut c = connect(srv.port);
    let after: Vec<String> = QUERIES
        .iter()
        .filter(|q| q[0] != "TTL")
        .map(|q| cmd(&mut c, q))
        .collect();
    assert_eq!(before, after);
    cmd(&mut c, &["SELECT", "0"]);
    let ttl = cmd(&mut c, &["TTL", "t"]);
    let secs: i64 = ttl.trim_start_matches(':').trim().parse().unwrap();
    assert!((990..=1000).contains(&secs), "{ttl:?}");
    drop(c);
    drop(srv);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn custom_dbfilename_and_corrupt_file_fails_startup() {
    let dir = tmp_dir("corrupt");
    let mut args = dir_args(&dir);
    args.extend(["--dbfilename".into(), "x.snap".into()]);
    let srv = common::TestServer::start_with(&args);
    let mut c = connect(srv.port);
    cmd(&mut c, &["SET", "k", "v"]);
    assert_eq!(cmd(&mut c, &["SAVE"]), "+OK\r\n");
    drop(c);
    drop(srv);
    let file = dir.join("x.snap");
    let mut bytes = std::fs::read(&file).unwrap();
    assert!(bytes.starts_with(b"RUDISSNP"));
    let n = bytes.len();
    bytes[n - 1] ^= 0xFF;
    std::fs::write(&file, bytes).unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_server"))
        .args(["--port", "0"])
        .args(["--threads", &common::threads().to_string()])
        .args(&args)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("corrupt") && err.contains("checksum"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}
