//! RESP3 replies (stage 11, `HELLO 3`).
//!
//! Command handlers write RESP2 only; a connection in RESP3 mode converts each reply in
//! `conn.rs`, guided by the shape of the command (`shape_of`): which arrays are maps, sets or
//! pairs, which bulk strings are doubles, which frames are pushes. Every null (`$-1`, `*-1`)
//! becomes `_`. Doing it at the edge keeps the RESP2 path byte-identical and keeps the protocol
//! of a client out of the shards, the AOF and the replication stream (they never see it).

use crate::cmd::ClientState;
use bytes::{Bytes, BytesMut};
use resp::RespWrite;

/// How to convert one RESP2 frame.
#[derive(Debug, Clone, PartialEq)]
pub enum S {
    /// Nulls become `_`, nested arrays stay arrays.
    Plain,
    /// A flat array of 2n elements becomes a map of n entries (values with the inner shape).
    MapOf(Box<S>),
    /// An array becomes a set.
    Set,
    /// A bulk string holding a number becomes a double.
    Double,
    /// An integer 0/1 becomes a boolean.
    Bool,
    /// A bulk string of digits becomes a big number.
    BigNum,
    /// A bulk string becomes a verbatim `txt` string.
    Verbatim,
    /// An array becomes a push.
    Push,
    /// An array whose elements all have the inner shape.
    Each(Box<S>),
    /// An array with a shape per position (the rest are `Plain`).
    Tuple(Vec<S>),
    /// A flat array of 2n elements becomes n two-element arrays.
    Pairs(Box<S>, Box<S>),
}

/// Shapes of the top-level frames of one command's reply: the first, then every other one
/// (SUBSCRIBE replies once per channel).
#[derive(Debug, Clone, PartialEq)]
pub struct Shape {
    pub first: S,
    pub rest: S,
}

impl Shape {
    fn one(s: S) -> Shape {
        Shape {
            first: s,
            rest: S::Plain,
        }
    }

    pub fn plain() -> Shape {
        Shape::one(S::Plain)
    }
}

fn map() -> S {
    S::MapOf(Box::new(S::Plain))
}

fn score_pairs() -> S {
    S::Pairs(Box::new(S::Plain), Box::new(S::Double))
}

fn has(argv: &[Bytes], word: &[u8]) -> bool {
    argv.iter().skip(1).any(|a| a.eq_ignore_ascii_case(word))
}

/// The reply shape of `argv` for `client` (queued commands of MULTI for EXEC).
pub fn shape_of(client: &ClientState, argv: &[Bytes]) -> Shape {
    let Some(name) = argv.first() else {
        return Shape::plain();
    };
    let name = name.to_ascii_lowercase();
    let sub = |i: usize| {
        argv.get(i)
            .map(|a| a.to_ascii_lowercase())
            .unwrap_or_default()
    };
    let s = match &name[..] {
        b"exec" => match &client.multi {
            Some(m) => S::Tuple(
                m.queued
                    .iter()
                    .map(|(_, a)| shape_of(client, a).first)
                    .collect(),
            ),
            None => S::Plain,
        },
        b"hgetall" | b"hello" => map(),
        b"config" if sub(1) == b"get" => map(),
        b"command" if sub(1) == b"docs" => map(),
        b"smembers" | b"sinter" | b"sunion" | b"sdiff" => S::Set,
        b"spop" if argv.len() == 3 => S::Set,
        b"info" => S::Verbatim,
        b"zscore" | b"zincrby" => S::Double,
        b"zadd" if has(argv, b"INCR") => S::Double,
        b"zmscore" => S::Each(Box::new(S::Double)),
        b"zrank" | b"zrevrank" if argv.len() == 4 => S::Tuple(vec![S::Plain, S::Double]),
        b"zpopmin" | b"zpopmax" if argv.len() == 3 => score_pairs(),
        b"zpopmin" | b"zpopmax" => S::Tuple(vec![S::Plain, S::Double]),
        b"bzpopmin" | b"bzpopmax" => S::Tuple(vec![S::Plain, S::Plain, S::Double]),
        b"zmpop" | b"bzmpop" => S::Tuple(vec![
            S::Plain,
            S::Each(Box::new(S::Tuple(vec![S::Plain, S::Double]))),
        ]),
        b"zrange" | b"zrevrange" | b"zrangebyscore" | b"zrevrangebyscore" | b"zunion"
        | b"zinter" | b"zdiff" | b"zrandmember"
            if has(argv, b"WITHSCORES") =>
        {
            score_pairs()
        }
        b"hrandfield" if has(argv, b"WITHVALUES") => {
            S::Pairs(Box::new(S::Plain), Box::new(S::Plain))
        }
        b"subscribe" | b"unsubscribe" | b"psubscribe" | b"punsubscribe" => {
            return Shape {
                first: S::Push,
                rest: S::Push,
            };
        }
        b"debug" if sub(1) == b"protocol" => match &sub(2)[..] {
            b"double" => S::Double,
            b"bignum" => S::BigNum,
            b"set" => S::Set,
            b"map" => S::MapOf(Box::new(S::Bool)),
            b"verbatim" => S::Verbatim,
            b"true" | b"false" => S::Bool,
            b"push" => S::Push,
            _ => S::Plain,
        },
        _ => S::Plain,
    };
    Shape::one(s)
}

/// One parsed RESP2 frame (borrowed from the reply).
enum F<'a> {
    /// `+`, `-` or `:` line, with its prefix and CRLF.
    Line(&'a [u8]),
    Int(&'a [u8]),
    Bulk(Option<&'a [u8]>),
    Arr(Option<Vec<F<'a>>>),
}

fn line(b: &[u8], pos: usize) -> (&[u8], usize) {
    let end = b[pos..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map_or(b.len(), |i| pos + i);
    (&b[pos..end], (end + 2).min(b.len()))
}

fn num(s: &[u8]) -> i64 {
    std::str::from_utf8(s)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(-1)
}

/// Parse one frame at `pos` of a well-formed RESP2 reply; returns it and the next position.
fn parse(b: &[u8], pos: usize) -> (F<'_>, usize) {
    match b[pos] {
        b'$' => {
            let (l, next) = line(b, pos + 1);
            let n = num(l);
            if n < 0 {
                return (F::Bulk(None), next);
            }
            let end = (next + n as usize).min(b.len());
            (F::Bulk(Some(&b[next..end])), (end + 2).min(b.len()))
        }
        b'*' => {
            let (l, mut next) = line(b, pos + 1);
            let n = num(l);
            if n < 0 {
                return (F::Arr(None), next);
            }
            let mut v = Vec::with_capacity((n as usize).min(1024));
            for _ in 0..n {
                if next >= b.len() {
                    break;
                }
                let (f, nx) = parse(b, next);
                v.push(f);
                next = nx;
            }
            (F::Arr(Some(v)), next)
        }
        b':' => {
            let (l, next) = line(b, pos + 1);
            (F::Int(l), next)
        }
        _ => {
            let (_, next) = line(b, pos + 1);
            (F::Line(&b[pos..next]), next)
        }
    }
}

fn emit(f: &F, s: &S, out: &mut BytesMut) {
    match (f, s) {
        (F::Bulk(None) | F::Arr(None), _) => out.null3(),
        (F::Bulk(Some(b)), S::Double) => out.double_str(b),
        (F::Bulk(Some(b)), S::BigNum) => out.big_number(b),
        (F::Bulk(Some(b)), S::Verbatim) => out.verbatim(b"txt", b),
        (F::Int(n), S::Bool) => out.boolean(*n != b"0"),
        (F::Arr(Some(v)), S::MapOf(inner)) if v.len() % 2 == 0 => {
            out.map_len(v.len() / 2);
            for kv in v.chunks(2) {
                emit(&kv[0], &S::Plain, out);
                emit(&kv[1], inner, out);
            }
        }
        (F::Arr(Some(v)), S::Set) => {
            out.set_header(v.len());
            v.iter().for_each(|e| emit(e, &S::Plain, out));
        }
        (F::Arr(Some(v)), S::Push) => {
            out.push_len(v.len());
            v.iter().for_each(|e| emit(e, &S::Plain, out));
        }
        (F::Arr(Some(v)), S::Each(inner)) => {
            out.array_len(v.len());
            v.iter().for_each(|e| emit(e, inner, out));
        }
        (F::Arr(Some(v)), S::Tuple(shapes)) => {
            out.array_len(v.len());
            for (i, e) in v.iter().enumerate() {
                emit(e, shapes.get(i).unwrap_or(&S::Plain), out);
            }
        }
        (F::Arr(Some(v)), S::Pairs(a, b)) if v.len() % 2 == 0 => {
            out.array_len(v.len() / 2);
            for kv in v.chunks(2) {
                out.array_len(2);
                emit(&kv[0], a, out);
                emit(&kv[1], b, out);
            }
        }
        (F::Arr(Some(v)), _) => {
            out.array_len(v.len());
            v.iter().for_each(|e| emit(e, &S::Plain, out));
        }
        (F::Bulk(Some(b)), _) => out.bulk(b),
        (F::Int(n), _) => {
            out.extend_from_slice(b":");
            out.extend_from_slice(n);
            out.extend_from_slice(b"\r\n");
        }
        (F::Line(l), _) => out.extend_from_slice(l),
    }
}

/// Nothing to convert: no nulls (a quick byte check that may give false positives) and only
/// plain shapes.
fn untouched(reply: &[u8], shape: &Shape) -> bool {
    shape.first == S::Plain
        && shape.rest == S::Plain
        && !reply.windows(4).any(|w| w == b"$-1\r" || w == b"*-1\r")
}

/// Append the RESP3 form of `reply` (whole RESP2 frames) to `out`.
pub fn convert(reply: &[u8], shape: &Shape, out: &mut BytesMut) {
    if untouched(reply, shape) {
        return out.extend_from_slice(reply);
    }
    let mut pos = 0;
    let mut first = true;
    while pos < reply.len() {
        let (f, next) = parse(reply, pos);
        emit(&f, if first { &shape.first } else { &shape.rest }, out);
        first = false;
        pos = next;
    }
}

/// Convert the tail of `out` from `mark` on in place.
pub fn convert_tail(out: &mut BytesMut, mark: usize, shape: &Shape) {
    if mark >= out.len() {
        return;
    }
    let tail = out.split_off(mark);
    convert(&tail, shape, out);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conv(reply: &[u8], argv: &[&str]) -> String {
        let argv: Vec<Bytes> = argv.iter().map(|a| Bytes::from(a.to_string())).collect();
        let mut out = BytesMut::new();
        convert(reply, &shape_of(&ClientState::default(), &argv), &mut out);
        String::from_utf8_lossy(&out).into_owned()
    }

    #[test]
    fn shapes() {
        assert_eq!(conv(b"$-1\r\n", &["get", "k"]), "_\r\n");
        assert_eq!(
            conv(b"*2\r\n$1\r\na\r\n$-1\r\n", &["mget", "a", "b"]),
            "*2\r\n$1\r\na\r\n_\r\n"
        );
        assert_eq!(
            conv(
                b"*4\r\n$1\r\nf\r\n$1\r\nv\r\n$1\r\ng\r\n$1\r\nw\r\n",
                &["HGETALL", "h"]
            ),
            "%2\r\n$1\r\nf\r\n$1\r\nv\r\n$1\r\ng\r\n$1\r\nw\r\n"
        );
        assert_eq!(
            conv(b"*1\r\n$1\r\na\r\n", &["smembers", "s"]),
            "~1\r\n$1\r\na\r\n"
        );
        assert_eq!(conv(b"$3\r\n1.5\r\n", &["zscore", "z", "m"]), ",1.5\r\n");
        assert_eq!(conv(b"$-1\r\n", &["zscore", "z", "m"]), "_\r\n");
        assert_eq!(
            conv(
                b"*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$3\r\ninf\r\n",
                &["zrange", "z", "0", "-1", "withscores"]
            ),
            "*2\r\n*2\r\n$1\r\na\r\n,1\r\n*2\r\n$1\r\nb\r\n,inf\r\n"
        );
        assert_eq!(
            conv(b"*2\r\n$1\r\na\r\n$1\r\n1\r\n", &["zpopmin", "z"]),
            "*2\r\n$1\r\na\r\n,1\r\n"
        );
        assert_eq!(
            conv(b"*2\r\n$1\r\na\r\n$1\r\n1\r\n", &["zpopmin", "z", "1"]),
            "*1\r\n*2\r\n$1\r\na\r\n,1\r\n"
        );
        assert_eq!(
            conv(b"*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n*3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:2\r\n", &["subscribe", "a", "b"]),
            ">3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n>3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:2\r\n"
        );
        // Errors and plain replies pass through.
        assert_eq!(conv(b"-ERR x\r\n", &["hgetall", "h"]), "-ERR x\r\n");
        assert_eq!(conv(b"+OK\r\n:1\r\n", &["set", "a", "b"]), "+OK\r\n:1\r\n");
        assert_eq!(conv(b"*-1\r\n", &["exec"]), "_\r\n");
        assert_eq!(conv(b":1\r\n", &["debug", "protocol", "true"]), "#t\r\n");
        assert_eq!(
            conv(
                b"*6\r\n:0\r\n:0\r\n:1\r\n:1\r\n:2\r\n:0\r\n",
                &["debug", "protocol", "map"]
            ),
            "%3\r\n:0\r\n#f\r\n:1\r\n#t\r\n:2\r\n#f\r\n"
        );
        // A bulk string that merely contains "$-1\r\n" is left alone.
        assert_eq!(
            conv(b"$5\r\n$-1\r\n\r\n", &["get", "k"]),
            "$5\r\n$-1\r\n\r\n"
        );
    }
}
