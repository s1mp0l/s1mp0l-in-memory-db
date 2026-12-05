//! RESP protocol: resumable request parser and reply writer.

use bytes::{Buf, BufMut, Bytes, BytesMut};

pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
pub const MAX_ARGS: usize = 1_048_576;
const MAX_LINE: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtoError {
    Invalid(&'static str),
    TooBig,
}

impl std::fmt::Display for ProtoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtoError::Invalid(m) => write!(f, "protocol error: {m}"),
            ProtoError::TooBig => write!(f, "protocol error: too big"),
        }
    }
}

impl std::error::Error for ProtoError {}

#[derive(Debug, Default)]
enum State {
    #[default]
    Start,
    /// Waiting for `$len` header; `remaining` args still to read.
    Header { remaining: usize, args: Vec<Bytes> },
    /// Waiting for `len` bytes + CRLF.
    Bulk {
        remaining: usize,
        len: usize,
        args: Vec<Bytes>,
    },
}

/// Stateful, resumable parser of client commands.
#[derive(Debug, Default)]
pub struct Parser {
    state: State,
}

/// Finds a line ending in `\r\n` (or `\n` when `lenient`); returns (line_len, consumed).
fn find_line(buf: &[u8], lenient: bool) -> Result<Option<(usize, usize)>, ProtoError> {
    match buf.iter().position(|&b| b == b'\n') {
        Some(i) => {
            if i > 0 && buf[i - 1] == b'\r' {
                Ok(Some((i - 1, i + 1)))
            } else if lenient {
                Ok(Some((i, i + 1)))
            } else {
                Err(ProtoError::Invalid("expected CRLF"))
            }
        }
        None if buf.len() > MAX_LINE => Err(ProtoError::TooBig),
        None => Ok(None),
    }
}

fn parse_int(line: &[u8]) -> Result<i64, ProtoError> {
    let (neg, digits) = match line.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, line),
    };
    if digits.is_empty() || digits.len() > 18 {
        return Err(ProtoError::Invalid("invalid integer"));
    }
    let mut n: i64 = 0;
    for &d in digits {
        if !d.is_ascii_digit() {
            return Err(ProtoError::Invalid("invalid integer"));
        }
        n = n * 10 + i64::from(d - b'0');
    }
    Ok(if neg { -n } else { n })
}

impl Parser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Tries to parse one command from `buf`, consuming what it uses.
    /// Returns `Ok(None)` if more data is needed (state is kept).
    pub fn parse(&mut self, buf: &mut BytesMut) -> Result<Option<Vec<Bytes>>, ProtoError> {
        loop {
            match std::mem::take(&mut self.state) {
                State::Start => {
                    if buf.is_empty() {
                        return Ok(None);
                    }
                    if buf[0] == b'*' {
                        let Some((len, used)) = find_line(&buf[1..], false)? else {
                            return Ok(None);
                        };
                        let n = parse_int(&buf[1..1 + len])?;
                        buf.advance(1 + used);
                        if n <= 0 {
                            continue; // empty / null array: ignored
                        }
                        if n as u64 > MAX_ARGS as u64 {
                            return Err(ProtoError::TooBig);
                        }
                        let remaining = n as usize;
                        self.state = State::Header {
                            remaining,
                            args: Vec::with_capacity(remaining.min(1024)),
                        };
                    } else {
                        let Some((len, used)) = find_line(buf, true)? else {
                            return Ok(None);
                        };
                        let args: Vec<Bytes> = buf[..len]
                            .split(|b| b.is_ascii_whitespace())
                            .filter(|w| !w.is_empty())
                            .map(Bytes::copy_from_slice)
                            .collect();
                        buf.advance(used);
                        if args.len() > MAX_ARGS {
                            return Err(ProtoError::TooBig);
                        }
                        if !args.is_empty() {
                            return Ok(Some(args));
                        }
                    }
                }
                State::Header { remaining, args } => {
                    if buf.is_empty() {
                        self.state = State::Header { remaining, args };
                        return Ok(None);
                    }
                    if buf[0] != b'$' {
                        return Err(ProtoError::Invalid("expected '$'"));
                    }
                    let Some((len, used)) = find_line(&buf[1..], false)? else {
                        self.state = State::Header { remaining, args };
                        return Ok(None);
                    };
                    let n = parse_int(&buf[1..1 + len])?;
                    if n < 0 {
                        return Err(ProtoError::Invalid("invalid bulk length"));
                    }
                    if n as u64 > MAX_BULK_LEN as u64 {
                        return Err(ProtoError::TooBig);
                    }
                    buf.advance(1 + used);
                    self.state = State::Bulk {
                        remaining,
                        len: n as usize,
                        args,
                    };
                }
                State::Bulk {
                    remaining,
                    len,
                    mut args,
                } => {
                    if buf.len() < len + 2 {
                        self.state = State::Bulk {
                            remaining,
                            len,
                            args,
                        };
                        return Ok(None);
                    }
                    if &buf[len..len + 2] != b"\r\n" {
                        return Err(ProtoError::Invalid("expected CRLF after bulk"));
                    }
                    args.push(buf.split_to(len).freeze());
                    buf.advance(2);
                    if remaining == 1 {
                        return Ok(Some(args));
                    }
                    self.state = State::Header {
                        remaining: remaining - 1,
                        args,
                    };
                }
            }
        }
    }
}

/// Reply serialization.
pub trait RespWrite {
    fn simple(&mut self, s: &str);
    fn error(&mut self, s: &str);
    fn int(&mut self, n: i64);
    fn bulk(&mut self, b: &[u8]);
    fn null(&mut self);
    fn null_array(&mut self);
    fn array_len(&mut self, n: usize);
    // RESP3 types (`HELLO 3`).
    /// `%n`: a map of `n` key/value pairs follows.
    fn map_len(&mut self, n: usize);
    /// `~n`: a set of `n` elements follows.
    fn set_header(&mut self, n: usize);
    /// `>n`: an out-of-band push of `n` elements follows.
    fn push_len(&mut self, n: usize);
    /// `_`: the RESP3 null.
    fn null3(&mut self);
    /// `,`: a double, already formatted (`1.5`, `inf`, `-inf`, `nan`).
    fn double_str(&mut self, s: &[u8]);
    /// `#t` / `#f`.
    fn boolean(&mut self, b: bool);
    /// `(`: a big number, as decimal digits.
    fn big_number(&mut self, digits: &[u8]);
    /// `=`: a verbatim string with its three-letter format (`txt`, `mkd`).
    fn verbatim(&mut self, format: &[u8; 3], b: &[u8]);
}

fn put_prefixed(buf: &mut BytesMut, prefix: u8, n: impl itoa::Integer) {
    let mut ib = itoa::Buffer::new();
    buf.put_u8(prefix);
    buf.put_slice(ib.format(n).as_bytes());
    buf.put_slice(b"\r\n");
}

impl RespWrite for BytesMut {
    fn simple(&mut self, s: &str) {
        self.put_u8(b'+');
        self.put_slice(s.as_bytes());
        self.put_slice(b"\r\n");
    }
    fn error(&mut self, s: &str) {
        self.put_u8(b'-');
        self.put_slice(s.as_bytes());
        self.put_slice(b"\r\n");
    }
    fn int(&mut self, n: i64) {
        put_prefixed(self, b':', n);
    }
    fn bulk(&mut self, b: &[u8]) {
        put_prefixed(self, b'$', b.len());
        self.put_slice(b);
        self.put_slice(b"\r\n");
    }
    fn null(&mut self) {
        self.put_slice(b"$-1\r\n");
    }
    fn null_array(&mut self) {
        self.put_slice(b"*-1\r\n");
    }
    fn array_len(&mut self, n: usize) {
        put_prefixed(self, b'*', n);
    }
    fn map_len(&mut self, n: usize) {
        put_prefixed(self, b'%', n);
    }
    fn set_header(&mut self, n: usize) {
        put_prefixed(self, b'~', n);
    }
    fn push_len(&mut self, n: usize) {
        put_prefixed(self, b'>', n);
    }
    fn null3(&mut self) {
        self.put_slice(b"_\r\n");
    }
    fn double_str(&mut self, s: &[u8]) {
        self.put_u8(b',');
        self.put_slice(s);
        self.put_slice(b"\r\n");
    }
    fn boolean(&mut self, b: bool) {
        self.put_slice(if b { b"#t\r\n" } else { b"#f\r\n" });
    }
    fn big_number(&mut self, digits: &[u8]) {
        self.put_u8(b'(');
        self.put_slice(digits);
        self.put_slice(b"\r\n");
    }
    fn verbatim(&mut self, format: &[u8; 3], b: &[u8]) {
        put_prefixed(self, b'=', b.len() + 4);
        self.put_slice(format);
        self.put_u8(b':');
        self.put_slice(b);
        self.put_slice(b"\r\n");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn enc(cmds: &[Vec<Vec<u8>>]) -> Vec<u8> {
        let mut out = BytesMut::new();
        for c in cmds {
            out.array_len(c.len());
            for a in c {
                out.bulk(a);
            }
        }
        out.to_vec()
    }

    fn feed(chunks: &[&[u8]]) -> Result<Vec<Vec<Bytes>>, ProtoError> {
        let mut p = Parser::new();
        let mut buf = BytesMut::new();
        let mut res = vec![];
        for c in chunks {
            buf.extend_from_slice(c);
            while let Some(cmd) = p.parse(&mut buf)? {
                res.push(cmd);
            }
        }
        Ok(res)
    }

    #[test]
    fn simple_command() {
        let r = feed(&[b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"]).unwrap();
        assert_eq!(r, vec![vec![Bytes::from("GET"), Bytes::from("k")]]);
    }

    #[test]
    fn pipelined_and_binary() {
        let r = feed(&[b"*1\r\n$4\r\nPING\r\n*2\r\n$1\r\na\r\n$3\r\n\r\n\0\r\n"]).unwrap();
        assert_eq!(r.len(), 2);
        assert_eq!(r[1][1].as_ref(), b"\r\n\0");
    }

    #[test]
    fn inline() {
        let r = feed(&[b"PING\r\nSET  a   b\n\r\n"]).unwrap();
        assert_eq!(r[0], vec![Bytes::from("PING")]);
        assert_eq!(r[1].len(), 3);
        assert_eq!(r.len(), 2);
    }

    #[test]
    fn partial_then_complete() {
        let mut p = Parser::new();
        let mut b = BytesMut::from(&b"*1\r\n$4\r\nPI"[..]);
        assert_eq!(p.parse(&mut b), Ok(None));
        b.extend_from_slice(b"NG\r\n");
        assert_eq!(p.parse(&mut b), Ok(Some(vec![Bytes::from("PING")])));
        assert!(b.is_empty());
    }

    #[test]
    fn errors() {
        assert!(matches!(feed(&[b"*x\r\n"]), Err(ProtoError::Invalid(_))));
        assert!(matches!(
            feed(&[b"*1\r\n+a\r\n"]),
            Err(ProtoError::Invalid(_))
        ));
        assert!(matches!(
            feed(&[b"*1\r\n$-1\r\n"]),
            Err(ProtoError::Invalid(_))
        ));
        assert!(matches!(
            feed(&[b"*1\r\n$1\r\nabc\r\n"]),
            Err(ProtoError::Invalid(_))
        ));
        assert_eq!(feed(&[b"*1048577\r\n"]), Err(ProtoError::TooBig));
        assert_eq!(feed(&[b"*1\r\n$536870913\r\n"]), Err(ProtoError::TooBig));
        assert!(feed(&[b"*1048576\r\n"]).is_ok());
        assert!(feed(&[b"*1\r\n$536870912\r\n"]).is_ok());
    }

    #[test]
    fn big_value_small_chunks() {
        let val = vec![b'x'; 1 << 20];
        let data = enc(&[vec![b"SET".to_vec(), b"k".to_vec(), val.clone()]]);
        let chunks: Vec<&[u8]> = data.chunks(7).collect();
        let r = feed(&chunks).unwrap();
        assert_eq!(r[0][2].as_ref(), &val[..]);
    }

    #[test]
    fn writer() {
        let mut b = BytesMut::new();
        b.simple("OK");
        b.error("ERR x");
        b.int(-42);
        b.bulk(b"hi");
        b.null();
        b.null_array();
        b.array_len(3);
        assert_eq!(
            &b[..],
            b"+OK\r\n-ERR x\r\n:-42\r\n$2\r\nhi\r\n$-1\r\n*-1\r\n*3\r\n"
        );
    }

    #[test]
    fn resp3_writer() {
        let mut b = BytesMut::new();
        b.map_len(1);
        b.set_header(2);
        b.push_len(3);
        b.null3();
        b.double_str(b"1.5");
        b.boolean(true);
        b.boolean(false);
        b.big_number(b"12345678901234567890");
        b.verbatim(b"txt", b"hi");
        assert_eq!(
            &b[..],
            b"%1\r\n~2\r\n>3\r\n_\r\n,1.5\r\n#t\r\n#f\r\n(12345678901234567890\r\n=6\r\ntxt:hi\r\n"
        );
    }

    proptest! {
        #[test]
        fn chunked_roundtrip(
            cmds in prop::collection::vec(
                prop::collection::vec(prop::collection::vec(any::<u8>(), 0..64), 1..6), 0..8),
            cuts in prop::collection::vec(any::<usize>(), 0..20),
        ) {
            let data = enc(&cmds);
            let mut points: Vec<usize> = cuts.iter().map(|c| c % (data.len() + 1)).collect();
            points.push(0);
            points.push(data.len());
            points.sort_unstable();
            let chunks: Vec<&[u8]> = points.windows(2).map(|w| &data[w[0]..w[1]]).collect();
            let got = feed(&chunks).unwrap();
            let want: Vec<Vec<Bytes>> = cmds
                .iter()
                .map(|c| c.iter().map(|a| Bytes::copy_from_slice(a)).collect())
                .collect();
            prop_assert_eq!(got, want);
        }
    }
}
