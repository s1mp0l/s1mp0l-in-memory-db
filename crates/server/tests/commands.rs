mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Duration;

#[derive(Debug, PartialEq, Clone)]
enum R {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Arr(Option<Vec<R>>),
}

struct Client {
    r: BufReader<TcpStream>,
    _srv: Option<common::TestServer>,
}

fn b(s: &str) -> R {
    R::Bulk(Some(s.as_bytes().to_vec()))
}
fn ok() -> R {
    R::Simple("OK".into())
}
fn nil() -> R {
    R::Bulk(None)
}
fn int(n: i64) -> R {
    R::Int(n)
}
fn arr(v: Vec<R>) -> R {
    R::Arr(Some(v))
}
fn err(s: &str) -> R {
    R::Err(s.into())
}

const NOT_INT: &str = "ERR value is not an integer or out of range";

impl Client {
    fn new() -> Self {
        let srv = common::TestServer::start();
        let mut c = Self::connect(&srv);
        c._srv = Some(srv);
        c
    }

    fn connect(srv: &common::TestServer) -> Self {
        let s = TcpStream::connect(("127.0.0.1", srv.port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        Client {
            r: BufReader::new(s),
            _srv: None,
        }
    }

    fn send(&mut self, args: &[&[u8]]) {
        let mut v = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            v.extend(format!("${}\r\n", a.len()).bytes());
            v.extend_from_slice(a);
            v.extend(b"\r\n");
        }
        self.r.get_mut().write_all(&v).unwrap();
    }

    fn line(&mut self) -> String {
        let mut l = String::new();
        self.r.read_line(&mut l).unwrap();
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
                std::io::Read::read_exact(&mut self.r, &mut buf).unwrap();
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
        let a: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        self.send(&a);
        self.read()
    }

    fn raw(&mut self, args: &[&[u8]]) -> R {
        self.send(args);
        self.read()
    }
}

/// Sorted bulk strings of an array reply.
fn sorted(r: R) -> Vec<String> {
    let R::Arr(Some(v)) = r else {
        panic!("not an array: {r:?}")
    };
    let mut out: Vec<String> = v
        .into_iter()
        .map(|e| match e {
            R::Bulk(Some(b)) => String::from_utf8(b).unwrap(),
            e => panic!("{e:?}"),
        })
        .collect();
    out.sort();
    out
}

#[test]
fn dispatch_errors() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["PiNg"]), R::Simple("PONG".into()));
    assert_eq!(c.cmd(&["ping", "hi"]), b("hi"));
    assert_eq!(
        c.cmd(&["get"]),
        err("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(
        c.cmd(&["GET", "a", "b"]),
        err("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(
        c.cmd(&["set", "a"]),
        err("ERR wrong number of arguments for 'set' command")
    );
    assert_eq!(
        c.cmd(&["mset", "a", "1", "b"]),
        err("ERR wrong number of arguments for 'mset' command")
    );
    assert_eq!(
        c.cmd(&["foo", "bar", "baz"]),
        err("ERR unknown command 'foo', with args beginning with: 'bar' 'baz' ")
    );
    assert!(matches!(c.cmd(&["hello", "3"]), R::Err(e) if e.starts_with("NOPROTO")));
}

#[test]
fn set_get_options() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["get", "k"]), nil());
    assert_eq!(c.cmd(&["set", "k", "v"]), ok());
    assert_eq!(c.cmd(&["get", "k"]), b("v"));
    // NX / XX
    assert_eq!(c.cmd(&["set", "k", "x", "NX"]), nil());
    assert_eq!(c.cmd(&["get", "k"]), b("v"));
    assert_eq!(c.cmd(&["set", "n", "1", "nx"]), ok());
    assert_eq!(c.cmd(&["set", "missing", "1", "XX"]), nil());
    assert_eq!(c.cmd(&["get", "missing"]), nil());
    assert_eq!(c.cmd(&["set", "k", "w", "xx"]), ok());
    assert_eq!(c.cmd(&["get", "k"]), b("w"));
    // GET
    assert_eq!(c.cmd(&["set", "k", "z", "GET"]), b("w"));
    assert_eq!(c.cmd(&["set", "fresh", "1", "GET"]), nil());
    assert_eq!(c.cmd(&["get", "fresh"]), b("1"));
    assert_eq!(c.cmd(&["set", "k", "q", "NX", "GET"]), b("z"));
    assert_eq!(c.cmd(&["get", "k"]), b("z"));
    assert_eq!(c.cmd(&["set", "nokey", "q", "XX", "GET"]), nil());
    assert_eq!(c.cmd(&["exists", "nokey"]), int(0));
    // syntax errors
    for args in [
        &["set", "k", "v", "NX", "XX"][..],
        &["set", "k", "v", "XX", "NX"],
        &["set", "k", "v", "foo"],
        &["set", "k", "v", "EX"],
        &["set", "k", "v", "EX", "10", "PX", "10"],
        &["set", "k", "v", "KEEPTTL", "EX", "10"],
        &["set", "k", "v", "EX", "10", "KEEPTTL"],
    ] {
        assert_eq!(c.cmd(args), err("ERR syntax error"), "{args:?}");
    }
    assert_eq!(c.cmd(&["set", "k", "v", "EX", "abc"]), err(NOT_INT));
    for t in ["0", "-1"] {
        assert_eq!(
            c.cmd(&["set", "k", "v", "EX", t]),
            err("ERR invalid expire time in 'set' command")
        );
    }
    assert_eq!(
        c.cmd(&["set", "k", "v", "EX", "9223372036854775807"]),
        err("ERR invalid expire time in 'set' command")
    );
    // Syntax failures must not modify the key.
    assert_eq!(c.cmd(&["get", "k"]), b("z"));
}

#[test]
fn binary_safe_values() {
    let mut c = Client::new();
    let v: Vec<u8> = (0..=255u8).collect();
    assert_eq!(c.raw(&[b"SET", b"bin\0key", &v]), ok());
    assert_eq!(c.raw(&[b"GET", b"bin\0key"]), R::Bulk(Some(v.clone())));
    assert_eq!(c.cmd(&["strlen", "bin\0key"]), int(256));
    assert_eq!(c.raw(&[b"SET", b"empty", b""]), ok());
    assert_eq!(c.cmd(&["get", "empty"]), b(""));
    assert_eq!(c.cmd(&["strlen", "empty"]), int(0));
    assert_eq!(c.cmd(&["exists", "empty"]), int(1));
}

#[test]
fn getset_getdel_setnx() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["getset", "k", "a"]), nil());
    assert_eq!(c.cmd(&["getset", "k", "b"]), b("a"));
    assert_eq!(c.cmd(&["get", "k"]), b("b"));
    assert_eq!(c.cmd(&["getdel", "k"]), b("b"));
    assert_eq!(c.cmd(&["getdel", "k"]), nil());
    assert_eq!(c.cmd(&["exists", "k"]), int(0));
    assert_eq!(c.cmd(&["setnx", "k", "1"]), int(1));
    assert_eq!(c.cmd(&["setnx", "k", "2"]), int(0));
    assert_eq!(c.cmd(&["get", "k"]), b("1"));
    assert_eq!(
        c.cmd(&["getdel", "a", "b"]),
        err("ERR wrong number of arguments for 'getdel' command")
    );
}

#[test]
fn mget_mset_msetnx() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["mset", "a", "1", "b", "2", "a", "3"]), ok());
    assert_eq!(
        c.cmd(&["mget", "a", "b", "c", "a"]),
        arr(vec![b("3"), b("2"), nil(), b("3")])
    );
    assert_eq!(c.cmd(&["msetnx", "x", "1", "b", "9"]), int(0));
    assert_eq!(c.cmd(&["exists", "x"]), int(0));
    assert_eq!(c.cmd(&["get", "b"]), b("2"));
    assert_eq!(c.cmd(&["msetnx", "x", "1", "y", "2"]), int(1));
    assert_eq!(c.cmd(&["mget", "x", "y"]), arr(vec![b("1"), b("2")]));
    assert_eq!(
        c.cmd(&["msetnx", "x", "1", "y"]),
        err("ERR wrong number of arguments for 'msetnx' command")
    );
}

#[test]
fn append_strlen() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["strlen", "k"]), int(0));
    assert_eq!(c.cmd(&["append", "k", "Hello"]), int(5));
    assert_eq!(c.cmd(&["append", "k", " World"]), int(11));
    assert_eq!(c.cmd(&["get", "k"]), b("Hello World"));
    assert_eq!(c.cmd(&["strlen", "k"]), int(11));
    assert_eq!(c.cmd(&["append", "e", ""]), int(0));
    assert_eq!(c.cmd(&["exists", "e"]), int(1));
    // append to a counter keeps working as a string
    c.cmd(&["set", "n", "10"]);
    assert_eq!(c.cmd(&["append", "n", "5"]), int(3));
    assert_eq!(c.cmd(&["incr", "n"]), int(106));
}

#[test]
fn getrange() {
    let mut c = Client::new();
    c.cmd(&["set", "s", "This is a string"]);
    let cases: &[(&str, &str, &str)] = &[
        ("0", "3", "This"),
        ("-3", "-1", "ing"),
        ("0", "-1", "This is a string"),
        ("10", "100", "string"),
        ("-100", "5", "This i"),
        ("-100", "-1", "This is a string"),
        ("5", "3", ""),
        ("-1", "-3", ""),
        ("-3", "-5", ""),
        ("100", "200", ""),
        ("-100", "-50", "T"),
        ("0", "0", "T"),
        ("15", "15", "g"),
        ("16", "20", ""),
        ("0", "-100", "T"),
        ("-1", "-1", "g"),
    ];
    for (s, e, want) in cases {
        assert_eq!(c.cmd(&["getrange", "s", s, e]), b(want), "{s} {e}");
    }
    assert_eq!(c.cmd(&["getrange", "none", "0", "-1"]), b(""));
    c.cmd(&["set", "empty", ""]);
    assert_eq!(c.cmd(&["getrange", "empty", "0", "-1"]), b(""));
    assert_eq!(c.cmd(&["getrange", "s", "a", "1"]), err(NOT_INT));
    assert_eq!(c.cmd(&["getrange", "s", "0", "x"]), err(NOT_INT));
    assert_eq!(
        c.cmd(&["getrange", "s", "-9223372036854775808", "-1"]),
        b("This is a string")
    );
}

#[test]
fn setrange() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["setrange", "k", "0", ""]), int(0));
    assert_eq!(c.cmd(&["exists", "k"]), int(0));
    assert_eq!(c.cmd(&["setrange", "k", "5", ""]), int(0));
    assert_eq!(c.cmd(&["exists", "k"]), int(0));
    assert_eq!(c.cmd(&["setrange", "k", "3", "ab"]), int(5));
    assert_eq!(c.raw(&[b"GET", b"k"]), R::Bulk(Some(b"\0\0\0ab".to_vec())));
    assert_eq!(c.cmd(&["setrange", "k", "1", "XYZW"]), int(5));
    assert_eq!(c.raw(&[b"GET", b"k"]), R::Bulk(Some(b"\0XYZW".to_vec())));
    c.cmd(&["set", "s", "Hello World"]);
    assert_eq!(c.cmd(&["setrange", "s", "6", "Redis"]), int(11));
    assert_eq!(c.cmd(&["get", "s"]), b("Hello Redis"));
    assert_eq!(c.cmd(&["setrange", "s", "11", "!!"]), int(13));
    assert_eq!(c.cmd(&["get", "s"]), b("Hello Redis!!"));
    assert_eq!(c.cmd(&["setrange", "s", "0", ""]), int(13));
    assert_eq!(
        c.cmd(&["setrange", "s", "-1", "a"]),
        err("ERR offset is out of range")
    );
    assert_eq!(c.cmd(&["setrange", "s", "x", "a"]), err(NOT_INT));
    assert_eq!(
        c.cmd(&["setrange", "s", "536870911", "ab"]),
        err("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
    );
    assert_eq!(c.cmd(&["strlen", "s"]), int(13));
}

#[test]
fn incr_decr() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["incr", "n"]), int(1));
    assert_eq!(c.cmd(&["incr", "n"]), int(2));
    assert_eq!(c.cmd(&["decr", "n"]), int(1));
    assert_eq!(c.cmd(&["incrby", "n", "10"]), int(11));
    assert_eq!(c.cmd(&["decrby", "n", "20"]), int(-9));
    assert_eq!(c.cmd(&["decr", "fresh"]), int(-1));
    assert_eq!(c.cmd(&["incrby", "n", "9"]), int(0));
    assert_eq!(c.cmd(&["get", "n"]), b("0"));
    assert_eq!(c.cmd(&["incrby", "n", "x"]), err(NOT_INT));
    assert_eq!(c.cmd(&["incrby", "n", "1.5"]), err(NOT_INT));
    assert_eq!(c.cmd(&["decrby", "n", "x"]), err(NOT_INT));
    // bad stored values
    for bad in [
        " 11",
        "11 ",
        "+1",
        "01",
        "1.5",
        "abc",
        "",
        "-0",
        "9223372036854775808",
    ] {
        c.cmd(&["set", "bad", bad]);
        assert_eq!(c.cmd(&["incr", "bad"]), err(NOT_INT), "{bad:?}");
        assert_eq!(c.cmd(&["get", "bad"]), b(bad));
    }
    // overflow
    let ovf = err("ERR increment or decrement would overflow");
    c.cmd(&["set", "m", "9223372036854775807"]);
    assert_eq!(c.cmd(&["incr", "m"]), ovf);
    assert_eq!(c.cmd(&["incrby", "m", "1"]), ovf);
    assert_eq!(c.cmd(&["get", "m"]), b("9223372036854775807"));
    assert_eq!(c.cmd(&["decr", "m"]), int(i64::MAX - 1));
    c.cmd(&["set", "m", "-9223372036854775808"]);
    assert_eq!(c.cmd(&["decr", "m"]), ovf);
    assert_eq!(c.cmd(&["incrby", "m", "-1"]), ovf);
    assert_eq!(c.cmd(&["incr", "m"]), int(i64::MIN + 1));
    assert_eq!(
        c.cmd(&["incrby", "fresh2", "9223372036854775807"]),
        int(i64::MAX)
    );
    assert_eq!(c.cmd(&["incrby", "fresh2", "1"]), ovf);
    assert_eq!(
        c.cmd(&["decrby", "z", "-9223372036854775808"]),
        err("ERR decrement would overflow")
    );
    assert_eq!(
        c.cmd(&["decrby", "z", "9223372036854775807"]),
        int(-i64::MAX)
    );
    assert_eq!(c.cmd(&["incrby", "z", "-2"]), ovf);
    // string longer than an i64
    c.cmd(&["set", "long", "123456789012345678901234567890"]);
    assert_eq!(c.cmd(&["incr", "long"]), err(NOT_INT));
}

#[test]
fn incrbyfloat() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["incrbyfloat", "f", "1.5"]), b("1.5"));
    assert_eq!(c.cmd(&["incrbyfloat", "f", "1.5"]), b("3"));
    assert_eq!(c.cmd(&["get", "f"]), b("3"));
    c.cmd(&["set", "f", "10.50"]);
    assert_eq!(c.cmd(&["incrbyfloat", "f", "0.1"]), b("10.6"));
    assert_eq!(c.cmd(&["incrbyfloat", "f", "-5"]), b("5.6"));
    c.cmd(&["set", "f", "5.0e3"]);
    assert_eq!(c.cmd(&["incrbyfloat", "f", "2.0e2"]), b("5200"));
    c.cmd(&["set", "f", "0"]);
    assert_eq!(c.cmd(&["incrbyfloat", "f", "0.1"]), b("0.1"));
    assert_eq!(c.cmd(&["incrbyfloat", "f", "0.2"]), b("0.3"));
    assert_eq!(c.cmd(&["incrbyfloat", "f", "-0.3"]), b("0"));
    // integer counter accepts float increments, and INCR after float result works
    c.cmd(&["set", "i", "5"]);
    assert_eq!(c.cmd(&["incrbyfloat", "i", "1"]), b("6"));
    assert_eq!(c.cmd(&["incr", "i"]), int(7));
    // errors
    let nf = err("ERR value is not a valid float");
    assert_eq!(c.cmd(&["incrbyfloat", "f", "abc"]), nf);
    assert_eq!(c.cmd(&["incrbyfloat", "f", " 1"]), nf);
    assert_eq!(c.cmd(&["incrbyfloat", "f", "1 "]), nf);
    assert_eq!(c.cmd(&["incrbyfloat", "f", "nan"]), nf);
    c.cmd(&["set", "s", "abc"]);
    assert_eq!(c.cmd(&["incrbyfloat", "s", "1"]), nf);
    c.cmd(&["set", "s", " 1"]);
    assert_eq!(c.cmd(&["incrbyfloat", "s", "1"]), nf);
    c.cmd(&["set", "z", "1"]);
    let inf = err("ERR increment would produce NaN or Infinity");
    assert_eq!(c.cmd(&["incrbyfloat", "z", "+inf"]), inf);
    assert_eq!(c.cmd(&["incrbyfloat", "z", "-inf"]), inf);
    assert_eq!(c.cmd(&["incrbyfloat", "z", "1e999"]), inf);
    assert_eq!(c.cmd(&["get", "z"]), b("1"));
}

#[test]
fn del_unlink_exists_type() {
    let mut c = Client::new();
    c.cmd(&["mset", "a", "1", "b", "2", "c", "3"]);
    assert_eq!(c.cmd(&["exists", "a", "b", "z", "a"]), int(3));
    assert_eq!(c.cmd(&["type", "a"]), R::Simple("string".into()));
    assert_eq!(c.cmd(&["type", "z"]), R::Simple("none".into()));
    assert_eq!(c.cmd(&["del", "a", "z", "a"]), int(1));
    assert_eq!(c.cmd(&["unlink", "b", "c", "z"]), int(2));
    assert_eq!(c.cmd(&["dbsize"]), int(0));
    assert_eq!(
        c.cmd(&["del"]),
        err("ERR wrong number of arguments for 'del' command")
    );
    assert_eq!(
        c.cmd(&["exists"]),
        err("ERR wrong number of arguments for 'exists' command")
    );
}

#[test]
fn rename_family() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["rename", "a", "b"]), err("ERR no such key"));
    assert_eq!(c.cmd(&["renamenx", "a", "b"]), err("ERR no such key"));
    c.cmd(&["set", "a", "1"]);
    assert_eq!(c.cmd(&["rename", "a", "a"]), ok());
    assert_eq!(c.cmd(&["renamenx", "a", "a"]), int(0));
    assert_eq!(c.cmd(&["rename", "a", "b"]), ok());
    assert_eq!(c.cmd(&["exists", "a"]), int(0));
    assert_eq!(c.cmd(&["get", "b"]), b("1"));
    c.cmd(&["set", "c", "2"]);
    assert_eq!(c.cmd(&["renamenx", "b", "c"]), int(0));
    assert_eq!(c.cmd(&["get", "b"]), b("1"));
    assert_eq!(c.cmd(&["get", "c"]), b("2"));
    assert_eq!(c.cmd(&["rename", "b", "c"]), ok());
    assert_eq!(c.cmd(&["get", "c"]), b("1"));
    assert_eq!(c.cmd(&["renamenx", "c", "d"]), int(1));
    assert_eq!(c.cmd(&["get", "d"]), b("1"));
    assert_eq!(c.cmd(&["dbsize"]), int(1));
}

#[test]
fn randomkey_dbsize_flush() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["randomkey"]), nil());
    assert_eq!(c.cmd(&["dbsize"]), int(0));
    c.cmd(&["mset", "a", "1", "b", "2", "c", "3"]);
    assert_eq!(c.cmd(&["dbsize"]), int(3));
    let mut seen = std::collections::HashSet::new();
    for _ in 0..200 {
        let R::Bulk(Some(k)) = c.cmd(&["randomkey"]) else {
            panic!()
        };
        seen.insert(k);
    }
    assert_eq!(seen.len(), 3, "randomkey should reach all keys");
    assert_eq!(c.cmd(&["flushdb", "bogus"]), err("ERR syntax error"));
    assert_eq!(c.cmd(&["flushdb", "async", "x"]), err("ERR syntax error"));
    assert_eq!(c.cmd(&["flushdb", "ASYNC"]), ok());
    assert_eq!(c.cmd(&["dbsize"]), int(0));
    c.cmd(&["set", "a", "1"]);
    assert_eq!(c.cmd(&["flushdb", "sync"]), ok());
    assert_eq!(c.cmd(&["flushdb"]), ok());
    assert_eq!(c.cmd(&["randomkey"]), nil());
}

#[test]
fn select_and_isolation() {
    let mut c = Client::new();
    c.cmd(&["set", "k", "db0"]);
    assert_eq!(c.cmd(&["select", "9"]), ok());
    assert_eq!(c.cmd(&["get", "k"]), nil());
    c.cmd(&["set", "k", "db9"]);
    assert_eq!(c.cmd(&["select", "15"]), ok());
    assert_eq!(c.cmd(&["dbsize"]), int(0));
    assert_eq!(
        c.cmd(&["select", "16"]),
        err("ERR DB index is out of range")
    );
    assert_eq!(
        c.cmd(&["select", "-1"]),
        err("ERR DB index is out of range")
    );
    assert_eq!(c.cmd(&["select", "x"]), err(NOT_INT));
    // failed SELECT keeps the current db
    c.cmd(&["set", "k", "db15"]);
    assert_eq!(c.cmd(&["select", "9"]), ok());
    assert_eq!(c.cmd(&["get", "k"]), b("db9"));
    assert_eq!(c.cmd(&["select", "0"]), ok());
    assert_eq!(c.cmd(&["get", "k"]), b("db0"));
    // other connections start in db 0
    let mut c2 = Client::connect(c._srv.as_ref().unwrap());
    assert_eq!(c2.cmd(&["get", "k"]), b("db0"));
    // FLUSHDB only affects the current db
    c.cmd(&["select", "9"]);
    c.cmd(&["flushdb"]);
    assert_eq!(c.cmd(&["dbsize"]), int(0));
    assert_eq!(c2.cmd(&["get", "k"]), b("db0"));
    // FLUSHALL clears all
    c.cmd(&["select", "15"]);
    assert_eq!(c.cmd(&["get", "k"]), b("db15"));
    assert_eq!(c.cmd(&["flushall"]), ok());
    assert_eq!(c.cmd(&["dbsize"]), int(0));
    assert_eq!(c2.cmd(&["dbsize"]), int(0));
    assert_eq!(c.cmd(&["flushall", "nope"]), err("ERR syntax error"));
}

#[test]
fn keys_glob() {
    let mut c = Client::new();
    for k in [
        "hello", "hallo", "hillo", "hllo", "heeeello", "h*llo", "foo", "foobar", "a-b",
    ] {
        c.cmd(&["set", k, "1"]);
    }
    let k = |c: &mut Client, p: &str| sorted(c.cmd(&["keys", p]));
    assert_eq!(k(&mut c, "*").len(), 9);
    assert_eq!(k(&mut c, "h?llo"), ["h*llo", "hallo", "hello", "hillo"]);
    assert_eq!(
        k(&mut c, "h*llo"),
        ["h*llo", "hallo", "heeeello", "hello", "hillo", "hllo"]
    );
    assert_eq!(k(&mut c, "h[ae]llo"), ["hallo", "hello"]);
    assert_eq!(k(&mut c, "h[^e]llo"), ["h*llo", "hallo", "hillo"]);
    assert_eq!(k(&mut c, "h[a-b]llo"), ["hallo"]);
    assert_eq!(k(&mut c, "h\\*llo"), ["h*llo"]);
    assert_eq!(k(&mut c, "foo*"), ["foo", "foobar"]);
    assert_eq!(k(&mut c, "nomatch*"), Vec::<String>::new());
    assert_eq!(k(&mut c, ""), Vec::<String>::new());
    assert_eq!(
        c.cmd(&["keys", "*", "extra"]),
        err("ERR wrong number of arguments for 'keys' command")
    );
}

#[test]
fn stubs() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["command"]), arr(vec![]));
    assert_eq!(c.cmd(&["command", "docs"]), arr(vec![]));
    assert_eq!(c.cmd(&["COMMAND", "DOCS", "get"]), arr(vec![]));
    assert_eq!(c.cmd(&["config", "set", "save", ""]), ok());
    assert_eq!(
        c.cmd(&["config", "set", "save"]),
        err("ERR wrong number of arguments for 'config|set' command")
    );
    assert_eq!(
        c.cmd(&["config", "get", "databases"]),
        arr(vec![b("databases"), b("16")])
    );
    assert_eq!(c.cmd(&["config", "get", "nonexistent"]), arr(vec![]));
    assert_eq!(
        c.cmd(&["config", "bogus"]),
        err("ERR unknown subcommand 'bogus'. Try CONFIG HELP.")
    );
    let R::Arr(Some(all)) = c.cmd(&["config", "get", "*"]) else {
        panic!()
    };
    assert!(all.len() >= 2 && all.len() % 2 == 0);
    let R::Bulk(Some(info)) = c.cmd(&["info"]) else {
        panic!()
    };
    let info = String::from_utf8(info).unwrap();
    assert!(info.contains("redis_version:") && info.contains("# Keyspace"));
    c.cmd(&["set", "a", "1"]);
    let R::Bulk(Some(info)) = c.cmd(&["info", "keyspace"]) else {
        panic!()
    };
    assert!(String::from_utf8(info).unwrap().contains("db0:keys=1,"));
    // CLIENT
    assert_eq!(c.cmd(&["client", "setinfo", "LIB-NAME", "x"]), ok());
    assert_eq!(c.cmd(&["client", "setinfo", "LIB-VER", "1"]), ok());
    assert!(matches!(
        c.cmd(&["client", "setinfo", "foo", "1"]),
        R::Err(_)
    ));
    assert_eq!(c.cmd(&["client", "getname"]), nil());
    assert_eq!(c.cmd(&["client", "setname", "myconn"]), ok());
    assert_eq!(c.cmd(&["client", "getname"]), b("myconn"));
    assert_eq!(
        c.cmd(&["client", "setname", "has space"]),
        err("ERR Client names cannot contain spaces, newlines or special characters.")
    );
    assert_eq!(c.cmd(&["client", "setname", ""]), ok());
    assert_eq!(c.cmd(&["client", "getname"]), nil());
}

#[test]
fn quit_closes_connection() {
    let mut c = Client::new();
    c.send(&[b"QUIT"]);
    c.send(&[b"PING"]);
    assert_eq!(c.read(), ok());
    let mut rest = Vec::new();
    std::io::Read::read_to_end(&mut c.r, &mut rest).unwrap();
    assert!(
        rest.is_empty(),
        "commands after QUIT must not run: {rest:?}"
    );
}

#[test]
fn pipelined_mixed_commands() {
    let mut c = Client::new();
    for i in 0..100 {
        c.send(&[b"INCR", b"n"]);
        c.send(&[b"SET", format!("k{i}").as_bytes(), b"v"]);
    }
    for i in 0..100 {
        assert_eq!(c.read(), int(i + 1));
        assert_eq!(c.read(), ok());
    }
    assert_eq!(c.cmd(&["dbsize"]), int(101));
}

#[test]
fn copy_move_substr() {
    let mut c = Client::new();
    c.cmd(&["set", "a", "foobar"]);
    assert_eq!(c.cmd(&["substr", "a", "0", "2"]), b("foo"));
    assert_eq!(c.cmd(&["copy", "a", "b"]), int(1));
    assert_eq!(c.cmd(&["copy", "a", "b"]), int(0));
    assert_eq!(
        c.cmd(&["copy", "a", "a"]),
        err("ERR source and destination objects are the same")
    );
    assert_eq!(c.cmd(&["copy", "nokey", "z"]), int(0));
    c.cmd(&["set", "b", "other"]);
    assert_eq!(c.cmd(&["copy", "a", "b", "REPLACE"]), int(1));
    assert_eq!(c.cmd(&["get", "b"]), b("foobar"));
    assert_eq!(c.cmd(&["copy", "a", "a", "DB", "10"]), int(1));
    assert_eq!(c.cmd(&["copy", "a", "a", "DB", "10"]), int(0));
    assert_eq!(c.cmd(&["copy", "a", "a", "DB", "x"]), err(NOT_INT));
    assert_eq!(
        c.cmd(&["copy", "a", "a", "DB", "16"]),
        err("ERR DB index is out of range")
    );
    assert_eq!(c.cmd(&["move", "a", "10"]), int(0)); // exists in target
    assert_eq!(c.cmd(&["move", "b", "10"]), int(1));
    assert_eq!(c.cmd(&["exists", "b"]), int(0));
    assert_eq!(c.cmd(&["move", "b", "10"]), int(0));
    assert_eq!(
        c.cmd(&["move", "a", "0"]),
        err("ERR source and destination objects are the same")
    );
    assert_eq!(c.cmd(&["move", "a", "x"]), err(NOT_INT));
    assert_eq!(
        c.cmd(&["move", "a", "99"]),
        err("ERR DB index is out of range")
    );
    c.cmd(&["select", "10"]);
    assert_eq!(c.cmd(&["get", "b"]), b("foobar"));
    assert_eq!(c.cmd(&["dbsize"]), int(2));
    assert_eq!(c.cmd(&["function", "flush"]), ok());
}

#[test]
fn scan_walks_all_keys_with_match_count_type() {
    let mut c = Client::new();
    for i in 0..500 {
        c.cmd(&["set", &format!("key:{i}"), "v"]);
    }
    for i in 0..20 {
        c.cmd(&["set", &format!("other:{i}"), "v"]);
    }
    let walk = |c: &mut Client, extra: &[&str]| {
        let mut seen = std::collections::HashSet::new();
        let mut cursor = "0".to_string();
        loop {
            let mut args = vec!["scan", cursor.as_str()];
            args.extend_from_slice(extra);
            let R::Arr(Some(r)) = c.cmd(&args) else {
                panic!("bad scan reply")
            };
            let R::Bulk(Some(cur)) = &r[0] else { panic!() };
            let R::Arr(Some(keys)) = &r[1] else { panic!() };
            for k in keys {
                let R::Bulk(Some(k)) = k else { panic!() };
                seen.insert(k.clone());
            }
            cursor = String::from_utf8(cur.clone()).unwrap();
            if cursor == "0" {
                return seen;
            }
        }
    };
    assert_eq!(walk(&mut c, &[]).len(), 520);
    assert_eq!(walk(&mut c, &["COUNT", "7"]).len(), 520);
    assert_eq!(walk(&mut c, &["MATCH", "other:*"]).len(), 20);
    assert_eq!(walk(&mut c, &["TYPE", "string"]).len(), 520);
    assert_eq!(walk(&mut c, &["TYPE", "list"]).len(), 0);
    assert_eq!(c.cmd(&["scan", "abc"]), err("ERR invalid cursor"));
    assert_eq!(c.cmd(&["scan", "0", "COUNT", "0"]), err("ERR syntax error"));
    assert_eq!(c.cmd(&["scan", "0", "FOO"]), err("ERR syntax error"));
    let R::Arr(Some(k)) = c.cmd(&["keys", "key:*"]) else {
        panic!()
    };
    assert_eq!(k.len(), 500);
    assert!(matches!(c.cmd(&["randomkey"]), R::Bulk(Some(_))));
}

#[test]
fn ttl_commands() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["ttl", "k"]), int(-2));
    c.cmd(&["set", "k", "v"]);
    assert_eq!(c.cmd(&["ttl", "k"]), int(-1));
    assert_eq!(c.cmd(&["pexpiretime", "k"]), int(-1));
    assert_eq!(c.cmd(&["expire", "k", "100"]), int(1));
    assert_eq!(c.cmd(&["ttl", "k"]), int(100));
    assert_eq!(c.cmd(&["expire", "k", "50", "NX"]), int(0));
    assert_eq!(c.cmd(&["expire", "k", "50", "GT"]), int(0));
    assert_eq!(c.cmd(&["expire", "k", "50", "LT"]), int(1));
    // GT/LT compare absolute ms expire times (as Redis does), and each command computes
    // `now + 50 s` at its own loop time: a second `EXPIRE k 50 GT` one ms later is a larger
    // deadline and succeeds. Use values that differ by more than the time between commands.
    assert_eq!(c.cmd(&["expire", "k", "40", "XX", "GT"]), int(0));
    assert_eq!(c.cmd(&["expire", "k", "60", "XX", "LT"]), int(0));
    assert_eq!(c.cmd(&["expire", "k", "60", "XX", "GT"]), int(1));
    assert_eq!(c.cmd(&["ttl", "k"]), int(60));
    assert_eq!(
        c.cmd(&["expire", "k", "50", "NX", "XX"]),
        err("ERR NX and XX, GT or LT options at the same time are not compatible")
    );
    assert_eq!(c.cmd(&["expire", "nokey", "5"]), int(0));
    // INCR and SETRANGE keep the TTL, plain SET and GETSET drop it.
    c.cmd(&["set", "n", "1", "EX", "100"]);
    c.cmd(&["incr", "n"]);
    assert_eq!(c.cmd(&["ttl", "n"]), int(100));
    c.cmd(&["set", "n", "1", "KEEPTTL"]);
    assert_eq!(c.cmd(&["ttl", "n"]), int(100));
    c.cmd(&["set", "n", "1"]);
    assert_eq!(c.cmd(&["ttl", "n"]), int(-1));
    // RENAME / COPY / MOVE carry the TTL.
    c.cmd(&["set", "a", "1", "PX", "100000"]);
    c.cmd(&["rename", "a", "b"]);
    assert_eq!(c.cmd(&["ttl", "a"]), int(-2));
    assert_eq!(c.cmd(&["ttl", "b"]), int(100));
    c.cmd(&["copy", "b", "c"]);
    assert_eq!(c.cmd(&["ttl", "c"]), int(100));
    c.cmd(&["move", "b", "1"]);
    c.cmd(&["select", "1"]);
    assert_eq!(c.cmd(&["ttl", "b"]), int(100));
    c.cmd(&["select", "0"]);
    // PERSIST, GETEX, non-positive expire deletes.
    assert_eq!(c.cmd(&["persist", "c"]), int(1));
    assert_eq!(c.cmd(&["persist", "c"]), int(0));
    assert_eq!(c.cmd(&["getex", "c", "EX", "100"]), b("1"));
    assert_eq!(c.cmd(&["ttl", "c"]), int(100));
    assert_eq!(c.cmd(&["getex", "c", "PERSIST"]), b("1"));
    assert_eq!(c.cmd(&["ttl", "c"]), int(-1));
    assert_eq!(c.cmd(&["expire", "c", "-1"]), int(1));
    assert_eq!(c.cmd(&["exists", "c"]), int(0));
    assert_eq!(
        c.cmd(&["setex", "e", "0", "v"]),
        err("ERR invalid expire time in 'setex' command")
    );
    assert_eq!(c.cmd(&["psetex", "e", "100000", "v"]), ok());
    assert_eq!(c.cmd(&["ttl", "e"]), int(100));
}

#[test]
fn keys_expire_on_their_own() {
    let mut c = Client::new();
    c.cmd(&["set", "a", "1", "PX", "150"]);
    c.cmd(&["set", "b", "1"]);
    assert_eq!(c.cmd(&["pexpireat", "b", "1"]), int(1));
    assert_eq!(c.cmd(&["exists", "b"]), int(0));
    std::thread::sleep(Duration::from_millis(400));
    // Never read in between: the active cycle must have removed it.
    assert_eq!(c.cmd(&["dbsize"]), int(0));
}

fn strs(v: &[&str]) -> R {
    arr(v.iter().map(|s| b(s)).collect())
}

const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

#[test]
fn list_basic_and_autodelete() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["rpush", "l", "a", "b", "c"]), int(3));
    assert_eq!(c.cmd(&["lpush", "l", "x", "y"]), int(5));
    assert_eq!(
        c.cmd(&["lrange", "l", "0", "-1"]),
        strs(&["y", "x", "a", "b", "c"])
    );
    assert_eq!(
        c.cmd(&["lrange", "l", "-100", "100"]),
        strs(&["y", "x", "a", "b", "c"])
    );
    assert_eq!(c.cmd(&["lrange", "l", "3", "1"]), arr(vec![]));
    assert_eq!(c.cmd(&["type", "l"]), R::Simple("list".into()));
    assert_eq!(c.cmd(&["lindex", "l", "-1"]), b("c"));
    assert_eq!(c.cmd(&["lindex", "l", "9"]), nil());
    assert_eq!(c.cmd(&["lset", "l", "1", "X"]), ok());
    assert_eq!(
        c.cmd(&["lset", "l", "9", "X"]),
        err("ERR index out of range")
    );
    assert_eq!(c.cmd(&["lset", "nokey", "0", "X"]), err("ERR no such key"));
    assert_eq!(c.cmd(&["lpushx", "nokey", "a"]), int(0));
    assert_eq!(c.cmd(&["exists", "nokey"]), int(0));
    assert_eq!(c.cmd(&["linsert", "l", "before", "a", "i"]), int(6));
    assert_eq!(c.cmd(&["linsert", "l", "after", "zz", "i"]), int(-1));
    assert_eq!(
        c.cmd(&["linsert", "l", "mid", "a", "i"]),
        err("ERR syntax error")
    );
    assert_eq!(c.cmd(&["lrem", "l", "-1", "i"]), int(1));
    assert_eq!(c.cmd(&["lpop", "l", "2"]), strs(&["y", "X"]));
    assert_eq!(c.cmd(&["rpop", "l"]), b("c"));
    assert_eq!(
        c.cmd(&["lpop", "l", "-1"]),
        err("ERR value is out of range, must be positive")
    );
    assert_eq!(c.cmd(&["lpop", "l", "0"]), arr(vec![]));
    assert_eq!(c.cmd(&["ltrim", "l", "1", "1"]), ok());
    assert_eq!(c.cmd(&["lrange", "l", "0", "-1"]), strs(&["b"]));
    assert_eq!(c.cmd(&["lpop", "l", "5"]), strs(&["b"]));
    assert_eq!(c.cmd(&["exists", "l"]), int(0));
    assert_eq!(c.cmd(&["lpop", "l"]), nil());
    assert_eq!(c.cmd(&["lpop", "l", "1"]), R::Arr(None));
    assert_eq!(c.cmd(&["rpush", "t", "a", "b"]), int(2));
    assert_eq!(c.cmd(&["ltrim", "t", "5", "9"]), ok());
    assert_eq!(c.cmd(&["exists", "t"]), int(0));
}

#[test]
fn list_move_pos_and_wrongtype() {
    let mut c = Client::new();
    c.cmd(&["rpush", "s", "a", "b", "c", "a", "b", "a"]);
    assert_eq!(c.cmd(&["lpos", "s", "a"]), int(0));
    assert_eq!(c.cmd(&["lpos", "s", "a", "rank", "-1"]), int(5));
    assert_eq!(
        c.cmd(&["lpos", "s", "a", "count", "0"]),
        arr(vec![int(0), int(3), int(5)])
    );
    assert_eq!(
        c.cmd(&["lpos", "s", "a", "count", "2", "maxlen", "4"]),
        arr(vec![int(0), int(3)])
    );
    assert_eq!(c.cmd(&["lpos", "s", "zz"]), nil());
    assert!(matches!(c.cmd(&["lpos", "s", "a", "rank", "0"]), R::Err(_)));
    assert_eq!(c.cmd(&["lmove", "s", "d", "left", "right"]), b("a"));
    assert_eq!(c.cmd(&["rpoplpush", "s", "d"]), b("a"));
    assert_eq!(c.cmd(&["lrange", "d", "0", "-1"]), strs(&["a", "a"]));
    assert_eq!(c.cmd(&["lmove", "d", "d", "left", "right"]), b("a"));
    assert_eq!(
        c.cmd(&["lmove", "s", "d", "up", "right"]),
        err("ERR syntax error")
    );
    assert_eq!(c.cmd(&["lmove", "nokey", "d", "left", "right"]), nil());
    c.cmd(&["rpush", "one", "x"]);
    assert_eq!(c.cmd(&["rpoplpush", "one", "one"]), b("x"));
    assert_eq!(c.cmd(&["lrange", "one", "0", "-1"]), strs(&["x"]));
    c.cmd(&["set", "str", "v"]);
    assert_eq!(
        c.cmd(&["lmove", "s", "str", "left", "left"]),
        err(WRONGTYPE)
    );
    assert_eq!(c.cmd(&["llen", "s"]), int(4));
    assert_eq!(c.cmd(&["lpush", "str", "a"]), err(WRONGTYPE));
    assert_eq!(c.cmd(&["get", "s"]), err(WRONGTYPE));
    assert_eq!(c.cmd(&["hget", "s", "f"]), err(WRONGTYPE));
    assert_eq!(c.cmd(&["lrange", "s", "a", "1"]), err(NOT_INT));
    // keyspace: rename/copy/scan type
    assert_eq!(c.cmd(&["copy", "s", "s2"]), int(1));
    assert_eq!(c.cmd(&["rename", "s2", "s3"]), ok());
    assert_eq!(
        c.cmd(&["lrange", "s3", "0", "-1"]),
        c.cmd(&["lrange", "s", "0", "-1"])
    );
    let R::Arr(Some(r)) = c.cmd(&["scan", "0", "type", "list", "count", "100"]) else {
        panic!()
    };
    assert_eq!(sorted(r[1].clone()), vec!["d", "one", "s", "s3"]);
}

#[test]
fn hash_commands() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["hset", "h", "a", "1", "b", "2"]), int(2));
    assert_eq!(c.cmd(&["hset", "h", "a", "3", "c", "4"]), int(1));
    assert_eq!(
        c.cmd(&["hset", "h", "a"]),
        err("ERR wrong number of arguments for 'hset' command")
    );
    assert_eq!(c.cmd(&["type", "h"]), R::Simple("hash".into()));
    assert_eq!(c.cmd(&["hget", "h", "a"]), b("3"));
    assert_eq!(c.cmd(&["hget", "h", "zz"]), nil());
    assert_eq!(
        c.cmd(&["hmget", "h", "a", "zz", "c"]),
        arr(vec![b("3"), nil(), b("4")])
    );
    assert_eq!(c.cmd(&["hlen", "h"]), int(3));
    assert_eq!(c.cmd(&["hexists", "h", "b"]), int(1));
    assert_eq!(c.cmd(&["hstrlen", "h", "a"]), int(1));
    assert_eq!(sorted(c.cmd(&["hkeys", "h"])), vec!["a", "b", "c"]);
    assert_eq!(sorted(c.cmd(&["hvals", "h"])), vec!["2", "3", "4"]);
    let R::Arr(Some(all)) = c.cmd(&["hgetall", "h"]) else {
        panic!()
    };
    assert_eq!(all.len(), 6);
    assert_eq!(c.cmd(&["hsetnx", "h", "a", "9"]), int(0));
    assert_eq!(c.cmd(&["hsetnx", "h", "n", "9"]), int(1));
    assert_eq!(c.cmd(&["hincrby", "h", "a", "5"]), int(8));
    assert_eq!(c.cmd(&["hincrby", "h", "new", "-2"]), int(-2));
    assert_eq!(c.cmd(&["hincrby", "h", "a", "x"]), err(NOT_INT));
    c.cmd(&["hset", "h", "s", "abc"]);
    assert_eq!(
        c.cmd(&["hincrby", "h", "s", "1"]),
        err("ERR hash value is not an integer")
    );
    assert_eq!(c.cmd(&["hincrbyfloat", "h", "f", "1.5"]), b("1.5"));
    assert_eq!(c.cmd(&["hincrbyfloat", "h", "f", "1.5"]), b("3"));
    assert_eq!(
        c.cmd(&["hincrbyfloat", "h", "s", "1"]),
        err("ERR hash value is not a float")
    );
    c.cmd(&["hset", "h", "m", "9223372036854775807"]);
    assert_eq!(
        c.cmd(&["hincrby", "h", "m", "1"]),
        err("ERR increment or decrement would overflow")
    );
    let R::Arr(Some(r)) = c.cmd(&["hrandfield", "h", "-10"]) else {
        panic!()
    };
    assert_eq!(r.len(), 10);
    let R::Arr(Some(r)) = c.cmd(&["hrandfield", "h", "100", "withvalues"]) else {
        panic!()
    };
    assert_eq!(r.len(), 2 * 8);
    let R::Arr(Some(r)) = c.cmd(&["hscan", "h", "0", "match", "a", "novalues"]) else {
        panic!()
    };
    assert_eq!(r[0], b("0"));
    assert_eq!(r[1], strs(&["a"]));
    assert_eq!(c.cmd(&["hdel", "h", "a", "b", "zz"]), int(2));
    assert_eq!(c.cmd(&["set", "str", "x"]), ok());
    assert_eq!(c.cmd(&["hset", "str", "a", "b"]), err(WRONGTYPE));
    assert_eq!(c.cmd(&["lpush", "h", "a"]), err(WRONGTYPE));
    // deleting the last field deletes the key; failed HINCRBY must not create one
    assert_eq!(c.cmd(&["hset", "e", "f", "v"]), int(1));
    assert_eq!(c.cmd(&["hdel", "e", "f"]), int(1));
    assert_eq!(c.cmd(&["exists", "e"]), int(0));
    assert_eq!(c.cmd(&["hincrby", "e2", "f", "x"]), err(NOT_INT));
    assert_eq!(c.cmd(&["exists", "e2"]), int(0));
    assert_eq!(c.cmd(&["hgetall", "e"]), arr(vec![]));
}

#[test]
fn lmpop_and_memory_usage() {
    let mut c = Client::new();
    c.cmd(&["rpush", "m2", "a", "b", "c"]);
    assert_eq!(
        c.cmd(&["lmpop", "2", "m1", "m2", "right", "count", "2"]),
        arr(vec![b("m2"), strs(&["c", "b"])])
    );
    assert_eq!(
        c.cmd(&["lmpop", "1", "m2", "left"]),
        arr(vec![b("m2"), strs(&["a"])])
    );
    assert_eq!(c.cmd(&["lmpop", "1", "m2", "left"]), R::Arr(None));
    assert_eq!(c.cmd(&["exists", "m2"]), int(0));
    assert_eq!(
        c.cmd(&["lmpop", "0", "m2", "left"]),
        err("ERR numkeys should be greater than 0")
    );
    assert_eq!(c.cmd(&["lmpop", "1", "m2", "up"]), err("ERR syntax error"));
    assert_eq!(
        c.cmd(&["lmpop", "1", "m2", "left", "count", "0"]),
        err("ERR count should be greater than 0")
    );
    c.cmd(&["hset", "h", "a", "b"]);
    assert!(matches!(c.cmd(&["memory", "usage", "h"]), R::Int(n) if n > 0));
    assert_eq!(c.cmd(&["memory", "usage", "nokey"]), nil());
}

#[test]
fn set_basic_commands() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["sadd", "s", "1", "2", "2", "x"]), int(3));
    assert_eq!(c.cmd(&["sadd", "s", "x"]), int(0));
    assert_eq!(c.cmd(&["scard", "s"]), int(3));
    assert_eq!(c.cmd(&["type", "s"]), R::Simple("set".into()));
    assert_eq!(sorted(c.cmd(&["smembers", "s"])), ["1", "2", "x"]);
    assert_eq!(c.cmd(&["sismember", "s", "x"]), int(1));
    assert_eq!(c.cmd(&["sismember", "s", "01"]), int(0));
    assert_eq!(
        c.cmd(&["smismember", "s", "1", "9", "x"]),
        arr(vec![int(1), int(0), int(1)])
    );
    assert_eq!(c.cmd(&["srem", "s", "1", "nope"]), int(1));
    assert_eq!(c.cmd(&["srem", "s", "2", "x"]), int(2));
    assert_eq!(c.cmd(&["exists", "s"]), int(0));
    assert_eq!(c.cmd(&["srem", "s", "x"]), int(0));
    assert_eq!(c.cmd(&["smembers", "s"]), arr(vec![]));
    // intset -> hash conversion keeps members (non-integer, and > 512 entries)
    for i in 0..600 {
        c.cmd(&["sadd", "big", &i.to_string()]);
    }
    assert_eq!(c.cmd(&["scard", "big"]), int(600));
    assert_eq!(c.cmd(&["sismember", "big", "599"]), int(1));
    assert_eq!(c.cmd(&["srem", "big", "0"]), int(1));
    assert_eq!(c.cmd(&["sismember", "big", "0"]), int(0));
    // wrong type
    c.cmd(&["set", "str", "v"]);
    let wt = err("WRONGTYPE Operation against a key holding the wrong kind of value");
    for cmd in [
        &["sadd", "str", "a"][..],
        &["srem", "str", "a"],
        &["sismember", "str", "a"],
        &["smembers", "str"],
        &["scard", "str"],
        &["spop", "str"],
        &["srandmember", "str"],
        &["sscan", "str", "0"],
        &["sinter", "str"],
        &["sunion", "s", "str"],
        &["sdiff", "str", "s"],
    ] {
        assert_eq!(c.cmd(cmd), wt, "{cmd:?}");
    }
    c.cmd(&["sadd", "s", "a"]);
    assert_eq!(c.cmd(&["lpush", "s", "a"]), wt);
}

#[test]
fn set_spop_srandmember() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["spop", "nope"]), nil());
    assert_eq!(c.cmd(&["spop", "nope", "3"]), arr(vec![]));
    assert_eq!(c.cmd(&["srandmember", "nope"]), nil());
    assert_eq!(c.cmd(&["srandmember", "nope", "-3"]), arr(vec![]));
    c.cmd(&["sadd", "s", "a", "b", "c", "d", "e"]);
    assert_eq!(c.cmd(&["spop", "s", "0"]), arr(vec![]));
    assert_eq!(c.cmd(&["scard", "s"]), int(5));
    assert_eq!(
        c.cmd(&["spop", "s", "-1"]),
        err("ERR value is out of range, must be positive")
    );
    assert_eq!(c.cmd(&["spop", "s", "x"]), err(NOT_INT));
    assert_eq!(c.cmd(&["srandmember", "s", "x"]), err(NOT_INT));
    assert_eq!(
        c.cmd(&["srandmember", "s", "-9223372036854775808"]),
        err("ERR value is out of range")
    );
    assert_eq!(
        sorted(c.cmd(&["srandmember", "s", "10"])),
        ["a", "b", "c", "d", "e"]
    );
    let R::Arr(Some(r)) = c.cmd(&["srandmember", "s", "-12"]) else {
        panic!()
    };
    assert_eq!(r.len(), 12);
    assert_eq!(sorted(c.cmd(&["srandmember", "s", "3"])).len(), 3);
    assert_eq!(c.cmd(&["scard", "s"]), int(5));
    assert_eq!(sorted(c.cmd(&["spop", "s", "2"])).len(), 2);
    assert_eq!(c.cmd(&["scard", "s"]), int(3));
    assert!(matches!(c.cmd(&["spop", "s"]), R::Bulk(Some(_))));
    assert_eq!(sorted(c.cmd(&["spop", "s", "100"])).len(), 2);
    assert_eq!(c.cmd(&["exists", "s"]), int(0));
}

#[test]
fn set_smove_and_algebra() {
    let mut c = Client::new();
    c.cmd(&["sadd", "a", "1", "2", "3", "x"]);
    c.cmd(&["sadd", "b", "2", "3", "4"]);
    c.cmd(&["sadd", "c", "3", "x", "9"]);
    assert_eq!(sorted(c.cmd(&["sinter", "a", "b"])), ["2", "3"]);
    assert_eq!(sorted(c.cmd(&["sinter", "a", "b", "c"])), ["3"]);
    assert_eq!(c.cmd(&["sinter", "a", "none"]), arr(vec![]));
    assert_eq!(
        sorted(c.cmd(&["sunion", "b", "c", "none"])),
        ["2", "3", "4", "9", "x"]
    );
    assert_eq!(sorted(c.cmd(&["sdiff", "a", "b", "c"])), ["1"]);
    assert_eq!(c.cmd(&["sdiff", "none", "a"]), arr(vec![]));
    assert_eq!(sorted(c.cmd(&["sdiff", "a"])), ["1", "2", "3", "x"]);
    assert_eq!(c.cmd(&["sintercard", "2", "a", "b"]), int(2));
    assert_eq!(c.cmd(&["sintercard", "2", "a", "b", "limit", "1"]), int(1));
    assert_eq!(c.cmd(&["sintercard", "2", "a", "none"]), int(0));
    assert_eq!(
        c.cmd(&["sintercard", "0", "a"]),
        err("ERR numkeys should be greater than 0")
    );
    assert_eq!(
        c.cmd(&["sintercard", "3", "a", "b"]),
        err("ERR Number of keys can't be greater than number of args")
    );
    assert_eq!(
        c.cmd(&["sintercard", "1", "a", "limit", "-1"]),
        err("ERR LIMIT can't be negative")
    );
    assert_eq!(
        c.cmd(&["sintercard", "1", "a", "bar"]),
        err("ERR syntax error")
    );
    c.cmd(&["set", "dst", "str"]);
    assert_eq!(c.cmd(&["sinterstore", "dst", "a", "b"]), int(2));
    assert_eq!(sorted(c.cmd(&["smembers", "dst"])), ["2", "3"]);
    assert_eq!(c.cmd(&["sunionstore", "dst", "a", "b"]), int(5));
    assert_eq!(c.cmd(&["sdiffstore", "dst", "a", "a"]), int(0));
    assert_eq!(c.cmd(&["exists", "dst"]), int(0));
    assert_eq!(c.cmd(&["sinterstore", "dst", "a", "none"]), int(0));
    // destination may be a source
    assert_eq!(c.cmd(&["sinterstore", "a", "a", "b"]), int(2));
    assert_eq!(sorted(c.cmd(&["smembers", "a"])), ["2", "3"]);
    // smove
    assert_eq!(c.cmd(&["smove", "a", "b", "2"]), int(1));
    assert_eq!(c.cmd(&["smove", "a", "b", "2"]), int(0));
    assert_eq!(c.cmd(&["smove", "a", "a", "3"]), int(1));
    assert_eq!(c.cmd(&["smove", "a", "new", "3"]), int(1));
    assert_eq!(c.cmd(&["exists", "a"]), int(0));
    assert_eq!(c.cmd(&["smove", "none", "new", "3"]), int(0));
    c.cmd(&["set", "str", "v"]);
    let wt = err("WRONGTYPE Operation against a key holding the wrong kind of value");
    assert_eq!(c.cmd(&["smove", "b", "str", "2"]), wt);
    assert_eq!(c.cmd(&["smove", "str", "b", "2"]), wt);
    assert_eq!(c.cmd(&["sinter", "none", "str"]), wt);
    assert_eq!(c.cmd(&["sinter", "b", "str"]), wt);
}

#[test]
fn set_sscan() {
    let mut c = Client::new();
    c.cmd(&["sadd", "s", "foo", "bar", "10"]);
    let R::Arr(Some(r)) = c.cmd(&["sscan", "s", "0", "match", "b*", "count", "5"]) else {
        panic!()
    };
    assert_eq!(r[0], b("0"));
    assert_eq!(r[1], arr(vec![b("bar")]));
    assert_eq!(
        c.cmd(&["sscan", "none", "0"]),
        arr(vec![b("0"), arr(vec![])])
    );
    assert_eq!(c.cmd(&["sscan", "s", "x"]), err("ERR invalid cursor"));
    assert_eq!(
        c.cmd(&["sscan", "s", "0", "count", "0"]),
        err("ERR syntax error")
    );
}

#[test]
fn zset_add_flags_and_scores() {
    let mut c = Client::new();
    assert_eq!(c.cmd(&["zadd", "z", "1", "a", "2", "b", "3", "c"]), int(3));
    assert_eq!(c.cmd(&["zadd", "z", "nx", "5", "a"]), int(0));
    assert_eq!(
        c.cmd(&["zadd", "z", "xx", "ch", "5", "a", "9", "zz"]),
        int(1)
    );
    assert_eq!(
        c.cmd(&["zadd", "z", "gt", "ch", "4", "a", "10", "b"]),
        int(1)
    );
    assert_eq!(c.cmd(&["zadd", "z", "lt", "ch", "1", "a"]), int(1));
    assert_eq!(c.cmd(&["zadd", "z", "incr", "1.5", "a"]), b("2.5"));
    assert_eq!(c.cmd(&["zadd", "z", "nx", "incr", "1", "a"]), nil());
    assert_eq!(c.cmd(&["zscore", "z", "b"]), b("10"));
    assert_eq!(c.cmd(&["zadd", "z", "inf", "p", "-inf", "m"]), int(2));
    assert_eq!(c.cmd(&["zscore", "z", "p"]), b("inf"));
    assert_eq!(c.cmd(&["zscore", "z", "m"]), b("-inf"));
    assert_eq!(
        c.cmd(&["zadd", "z", "nan", "n"]),
        err("ERR value is not a valid float")
    );
    assert_eq!(
        c.cmd(&["zincrby", "z", "-inf", "p"]),
        err("ERR resulting score is not a number (NaN)")
    );
    assert_eq!(
        c.cmd(&["zadd", "z", "nx", "xx", "1", "q"]),
        err("ERR XX and NX options at the same time are not compatible")
    );
    assert_eq!(
        c.cmd(&["zadd", "z", "gt", "lt", "1", "q"]),
        err("ERR GT, LT, and/or NX options at the same time are not compatible")
    );
    assert_eq!(
        c.cmd(&["zadd", "z", "incr", "1", "q", "2", "r"]),
        err("ERR INCR option supports a single increment-element pair")
    );
    assert_eq!(
        c.cmd(&["zadd", "z", "1", "a", "2"]),
        err("ERR syntax error")
    );
    assert_eq!(c.cmd(&["zadd", "zx", "xx", "1", "a"]), int(0));
    assert_eq!(c.cmd(&["exists", "zx"]), int(0));
    assert_eq!(c.cmd(&["zincrby", "z", "0.1", "t"]), b("0.1"));
    assert_eq!(
        c.cmd(&["zincrby", "z", "x", "t"]),
        err("ERR value is not a valid float")
    );
    c.cmd(&["set", "s", "v"]);
    assert_eq!(c.cmd(&["zadd", "s", "1", "a"]), err(WRONGTYPE));
    assert_eq!(c.cmd(&["zcard", "s"]), err(WRONGTYPE));
    assert_eq!(c.cmd(&["type", "z"]), R::Simple("zset".into()));
}

#[test]
fn zset_ranges_and_ranks() {
    let mut c = Client::new();
    c.cmd(&[
        "zadd", "z", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e",
    ]);
    assert_eq!(c.cmd(&["zrank", "z", "c"]), int(2));
    assert_eq!(c.cmd(&["zrevrank", "z", "c"]), int(2));
    assert_eq!(
        c.cmd(&["zrank", "z", "a", "withscore"]),
        arr(vec![int(0), b("1")])
    );
    assert_eq!(c.cmd(&["zrank", "z", "zz"]), nil());
    assert_eq!(c.cmd(&["zrank", "z", "zz", "withscore"]), R::Arr(None));
    assert_eq!(
        c.cmd(&["zrange", "z", "0", "-1"]),
        strs(&["a", "b", "c", "d", "e"])
    );
    assert_eq!(
        c.cmd(&["zrange", "z", "1", "2", "withscores"]),
        strs(&["b", "2", "c", "3"])
    );
    assert_eq!(c.cmd(&["zrange", "z", "0", "1", "rev"]), strs(&["e", "d"]));
    assert_eq!(c.cmd(&["zrevrange", "z", "-2", "-1"]), strs(&["b", "a"]));
    assert_eq!(c.cmd(&["zrange", "z", "3", "1"]), arr(vec![]));
    assert_eq!(
        c.cmd(&["zrange", "z", "(1", "3", "byscore"]),
        strs(&["b", "c"])
    );
    assert_eq!(
        c.cmd(&["zrange", "z", "(3", "1", "byscore", "rev"]),
        strs(&["b", "a"])
    );
    assert_eq!(
        c.cmd(&["zrangebyscore", "z", "-inf", "+inf", "limit", "1", "2"]),
        strs(&["b", "c"])
    );
    assert_eq!(
        c.cmd(&["zrevrangebyscore", "z", "(5", "2", "withscores"]),
        strs(&["d", "4", "c", "3", "b", "2"])
    );
    assert_eq!(
        c.cmd(&["zrangebyscore", "z", "a", "2"]),
        err("ERR min or max is not a float")
    );
    assert_eq!(
        c.cmd(&["zrange", "z", "0", "1", "limit", "0", "1"]),
        err(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX"
        )
    );
    assert_eq!(c.cmd(&["zcount", "z", "(1", "4"]), int(3));
    assert_eq!(c.cmd(&["zcount", "z", "-inf", "+inf"]), int(5));
    assert_eq!(c.cmd(&["zremrangebyscore", "z", "-inf", "(2"]), int(1));
    assert_eq!(c.cmd(&["zremrangebyrank", "z", "-1", "-1"]), int(1));
    assert_eq!(c.cmd(&["zrange", "z", "0", "-1"]), strs(&["b", "c", "d"]));
    assert_eq!(c.cmd(&["zpopmin", "z"]), strs(&["b", "2"]));
    assert_eq!(c.cmd(&["zpopmax", "z", "5"]), strs(&["d", "4", "c", "3"]));
    assert_eq!(c.cmd(&["exists", "z"]), int(0));
    assert_eq!(c.cmd(&["zpopmin", "z"]), arr(vec![]));
    assert_eq!(
        c.cmd(&["zpopmin", "z", "-1"]),
        err("ERR value is out of range, must be positive")
    );
}

#[test]
fn zset_lex_and_setops() {
    let mut c = Client::new();
    c.cmd(&["zadd", "l", "0", "a", "0", "b", "0", "c", "0", "d"]);
    assert_eq!(c.cmd(&["zrangebylex", "l", "[b", "(d"]), strs(&["b", "c"]));
    assert_eq!(
        c.cmd(&["zrevrangebylex", "l", "+", "[c"]),
        strs(&["d", "c"])
    );
    assert_eq!(c.cmd(&["zlexcount", "l", "-", "+"]), int(4));
    assert_eq!(c.cmd(&["zremrangebylex", "l", "[a", "[b"]), int(2));
    assert_eq!(
        c.cmd(&["zrangebylex", "l", "a", "b"]),
        err("ERR min or max not valid string range item")
    );
    c.cmd(&["zadd", "a", "1", "x", "2", "y", "3", "z"]);
    c.cmd(&["zadd", "b", "10", "y", "20", "z", "30", "w"]);
    assert_eq!(c.cmd(&["zunionstore", "u", "2", "a", "b"]), int(4));
    assert_eq!(
        c.cmd(&["zrange", "u", "0", "-1", "withscores"]),
        strs(&["x", "1", "y", "12", "z", "23", "w", "30"])
    );
    assert_eq!(
        c.cmd(&[
            "zinter",
            "2",
            "a",
            "b",
            "weights",
            "2",
            "1",
            "aggregate",
            "max",
            "withscores"
        ]),
        strs(&["y", "10", "z", "20"])
    );
    assert_eq!(
        c.cmd(&["zinterstore", "i", "2", "a", "b", "aggregate", "min"]),
        int(2)
    );
    assert_eq!(c.cmd(&["zscore", "i", "z"]), b("3"));
    assert_eq!(c.cmd(&["zdiff", "2", "a", "b"]), strs(&["x"]));
    assert_eq!(c.cmd(&["zintercard", "2", "a", "b"]), int(2));
    assert_eq!(c.cmd(&["zinterstore", "i", "2", "a", "nokey"]), int(0));
    assert_eq!(c.cmd(&["exists", "i"]), int(0));
    assert_eq!(
        c.cmd(&["zunionstore", "u", "0", "a"]),
        err("ERR at least 1 input key is needed for 'zunionstore' command")
    );
    assert_eq!(
        c.cmd(&["zmpop", "2", "nokey", "a", "max", "count", "2"]),
        arr(vec![
            b("a"),
            arr(vec![strs(&["z", "3"]), strs(&["y", "2"])])
        ])
    );
    assert_eq!(c.cmd(&["zrangestore", "r", "b", "0", "1"]), int(2));
    assert_eq!(c.cmd(&["zrange", "r", "0", "-1"]), strs(&["y", "z"]));
    assert_eq!(
        c.cmd(&["zmscore", "b", "y", "nope"]),
        arr(vec![b("10"), nil()])
    );
    assert_eq!(
        c.cmd(&["zscan", "b", "0"]),
        arr(vec![b("0"), strs(&["y", "10", "z", "20", "w", "30"])])
    );
    assert!(matches!(c.cmd(&["zrandmember", "b", "-5"]), R::Arr(Some(v)) if v.len() == 5));
}
