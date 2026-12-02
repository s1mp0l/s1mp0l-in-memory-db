mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::thread::sleep;
use std::time::Duration;

fn connect(s: &common::TestServer) -> TcpStream {
    let c = TcpStream::connect(("127.0.0.1", s.port)).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    c
}

fn cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut v = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        v.extend(format!("${}\r\n", a.len()).bytes());
        v.extend_from_slice(a);
        v.extend(b"\r\n");
    }
    v
}

fn read_n(c: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut b = vec![0; n];
    c.read_exact(&mut b).unwrap();
    b
}

#[test]
fn byte_by_byte_with_pauses() {
    let srv = common::TestServer::start();
    let mut c = connect(&srv);
    c.set_nodelay(true).unwrap();
    for b in cmd(&[b"ECHO", b"hello"]) {
        c.write_all(&[b]).unwrap();
        sleep(Duration::from_millis(5));
    }
    assert_eq!(read_n(&mut c, 11), b"$5\r\nhello\r\n");
}

#[test]
fn ten_thousand_pipelined_in_order() {
    let srv = common::TestServer::start();
    let mut c = connect(&srv);
    let mut req = Vec::new();
    let mut expected = Vec::new();
    for i in 0..10_000 {
        let v = i.to_string();
        req.extend(cmd(&[b"ECHO", v.as_bytes()]));
        expected.extend(format!("${}\r\n{}\r\n", v.len(), v).bytes());
    }
    let mut w = c.try_clone().unwrap();
    let t = std::thread::spawn(move || w.write_all(&req).unwrap());
    assert_eq!(read_n(&mut c, expected.len()), expected);
    t.join().unwrap();
}

#[test]
fn big_value_roundtrip() {
    let srv = common::TestServer::start();
    let mut c = connect(&srv);
    let val: Vec<u8> = (0..32 * 1024 * 1024)
        .map(|i: usize| (i % 251) as u8)
        .collect();
    let mut w = c.try_clone().unwrap();
    let req = [cmd(&[b"SET", b"big", &val]), cmd(&[b"GET", b"big"])].concat();
    let t = std::thread::spawn(move || w.write_all(&req).unwrap());
    assert_eq!(read_n(&mut c, 5), b"+OK\r\n");
    let header = format!("${}\r\n", val.len());
    assert_eq!(read_n(&mut c, header.len()), header.as_bytes());
    assert!(read_n(&mut c, val.len()) == val);
    assert_eq!(read_n(&mut c, 2), b"\r\n");
    t.join().unwrap();
}

#[test]
fn slab_reuse_is_safe() {
    let srv = common::TestServer::start();
    for round in 0..100 {
        // Open several connections, leave half-sent commands and close abruptly.
        let mut dying: Vec<TcpStream> = (0..8).map(|_| connect(&srv)).collect();
        for d in &mut dying {
            d.write_all(b"*1\r\n$4\r\nPI").unwrap();
        }
        drop(dying);
        let mut c = connect(&srv);
        let tag = format!("r{round}");
        c.write_all(&cmd(&[b"ECHO", tag.as_bytes()])).unwrap();
        let exp = format!("${}\r\n{}\r\n", tag.len(), tag);
        assert_eq!(read_n(&mut c, exp.len()), exp.as_bytes());
    }
}

#[test]
fn protocol_error_closes() {
    let srv = common::TestServer::start();
    let mut c = connect(&srv);
    c.write_all(b"*1\r\n$abc\r\n").unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).unwrap();
    assert!(out.starts_with("-ERR Protocol error: "), "{out}");
}

#[test]
fn unknown_command_and_set_get() {
    let srv = common::TestServer::start();
    let mut c = connect(&srv);
    c.write_all(
        &[
            cmd(&[b"NOPE"]),
            cmd(&[b"SET", b"k", b"v"]),
            cmd(&[b"GET", b"k"]),
            cmd(&[b"GET", b"x"]),
        ]
        .concat(),
    )
    .unwrap();
    let exp =
        b"-ERR unknown command 'NOPE', with args beginning with: \r\n+OK\r\n$1\r\nv\r\n$-1\r\n";
    assert_eq!(read_n(&mut c, exp.len()), exp);
}
