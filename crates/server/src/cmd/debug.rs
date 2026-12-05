//! `OBJECT` and `DEBUG` (stage 11): what the Redis Tcl suite needs from them.
//!
//! `DEBUG RELOAD` re-creates every value from its snapshot encoding in memory (no file is
//! written: a dump + flush + load round trip without the disk); `DEBUG DIGEST` is an
//! order-independent 160-bit digest of the dataset (xxh3, not Redis' SHA1 mix, so the values
//! differ from Redis but are equal exactly when the data is). Subcommands for internals rudis
//! does not have (`JMAP`, `QUICKLIST-PACKED-THRESHOLD`, `CHANGE-REPL-ID`, ...) reply OK.

use super::{Ctx, ERR_NO_KEY, wrong_args};
use crate::db::{Db, Entry, SetRepr, Value};
use crate::encoding;
use bytes::Bytes;
use resp::RespWrite;
use xxhash_rust::xxh3::{Xxh3, xxh3_64, xxh3_128};

fn unknown_sub(ctx: &mut Ctx, argv: &[Bytes], cmd: &str) {
    ctx.out.error(&format!(
        "ERR unknown subcommand '{}'. Try {} HELP.",
        String::from_utf8_lossy(&argv[1]).replace(['\r', '\n'], " "),
        cmd
    ));
}

fn help(ctx: &mut Ctx, lines: &[&str]) {
    ctx.out.array_len(lines.len());
    for l in lines {
        ctx.out.simple(l);
    }
}

const ERR_NO_LFU: &str = "ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.";

/// OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ key, OBJECT HELP.
pub fn object(ctx: &mut Ctx, argv: &[Bytes]) {
    let sub = argv[1].to_ascii_uppercase();
    if sub == b"HELP" && argv.len() == 2 {
        return help(
            ctx,
            &[
                "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "ENCODING <key>",
                "    Return the kind of internal representation used in order to store the value",
                "    associated with a <key>.",
                "FREQ <key>",
                "    Return the access frequency index of the <key>. The returned integer is",
                "    proportional to the logarithm of the recent access frequency of the key.",
                "IDLETIME <key>",
                "    Return the idle time of the <key>, that is the approximated number of",
                "    seconds elapsed since the last access to the key.",
                "REFCOUNT <key>",
                "    Return the number of references of the value associated with the specified",
                "    <key>.",
                "HELP",
                "    Print this help.",
            ],
        );
    }
    let name = match &sub[..] {
        b"ENCODING" => "object|encoding",
        b"REFCOUNT" => "object|refcount",
        b"IDLETIME" => "object|idletime",
        b"FREQ" => "object|freq",
        _ => return unknown_sub(ctx, argv, "OBJECT"),
    };
    if argv.len() != 3 {
        return wrong_args(ctx.out, name);
    }
    let clock = ctx.db.lru_clock();
    let Some(e) = ctx.db.lookup_entry(&argv[2], false) else {
        return ctx.out.null();
    };
    match &sub[..] {
        b"ENCODING" => ctx
            .out
            .bulk(encoding::name(&e.value, e.converted).as_bytes()),
        b"REFCOUNT" => ctx.out.int(1),
        b"IDLETIME" => ctx.out.int(clock.saturating_sub(e.lru) as i64),
        _ => ctx.out.error(ERR_NO_LFU),
    }
}

const DEBUG_HELP: &[&str] = &[
    "DEBUG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "DIGEST",
    "    Output a hex signature representing the current DB content.",
    "DIGEST-VALUE <key> [<key> ...]",
    "    Output a hex signature of the values of all the specified keys.",
    "OBJECT <key>",
    "    Show low level info about the key and associated value.",
    "PROTOCOL <type>",
    "    Reply with a test value of the specified type (string, integer, double, bignum,",
    "    null, array, set, map, attrib, push, verbatim, true, false).",
    "RELOAD [MERGE] [NOFLUSH] [NOSAVE]",
    "    Re-create every value from its snapshot encoding (in memory).",
    "SET-ACTIVE-EXPIRE <0|1>",
    "    Setting it to 0 disables expiring keys in background when they are not accessed.",
    "SLEEP <seconds>",
    "    Stop the server's thread for <seconds>. Decimals allowed.",
    "JMAP | QUICKLIST-PACKED-THRESHOLD <size> | LISTPACK <key> | QUICKLIST <key> | CHANGE-REPL-ID",
    "    Accepted for compatibility; they do nothing.",
    "HELP",
    "    Print this help.",
];

/// Subcommands accepted for compatibility that do nothing: (name, minimum argc).
const DEBUG_NOOPS: &[(&[u8], usize)] = &[
    (b"JMAP", 2),
    (b"QUICKLIST-PACKED-THRESHOLD", 3),
    (b"CHANGE-REPL-ID", 2),
    (b"LOG", 3),
    (b"SET-SKIP-CHECKSUM-VALIDATION", 3),
    (b"DICT-RESIZING", 3),
    (b"PAUSE-CRON", 3),
    (b"REPLYBUFFER", 3),
    (b"SET-DISABLE-DENY-SCRIPTS", 3),
    (b"STRINGMATCH-LEN", 2),
];

pub fn debug(ctx: &mut Ctx, argv: &[Bytes]) {
    let sub = argv[1].to_ascii_uppercase();
    let n = argv.len();
    match &sub[..] {
        b"HELP" => help(ctx, DEBUG_HELP),
        b"SLEEP" if n == 3 => {
            let Some(secs) = std::str::from_utf8(&argv[2])
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|s| s.is_finite())
            else {
                return ctx.out.error(super::ERR_NOT_FLOAT);
            };
            if secs > 0.0 {
                std::thread::sleep(std::time::Duration::from_secs_f64(secs));
            }
            ctx.out.simple("OK");
        }
        b"SET-ACTIVE-EXPIRE" if n == 3 => {
            crate::config::set_active_expire(&argv[2][..] != b"0");
            ctx.out.simple("OK");
        }
        b"RELOAD" => match reload_all(ctx) {
            Ok(()) => ctx.out.simple("OK"),
            Err(e) => ctx.out.error(&format!(
                "ERR Error trying to load the RDB dump: {}",
                e.to_string().replace(['\r', '\n'], " ")
            )),
        },
        b"DIGEST" if n == 2 => {
            let dbs: Vec<&Db> = all_dbs(ctx);
            ctx.out.bulk(hex(&digest_dbs(dbs.into_iter())).as_bytes());
        }
        b"DIGEST-VALUE" => {
            ctx.out.array_len(n - 2);
            for k in &argv[2..] {
                let d = ctx
                    .db
                    .lookup_entry(k, false)
                    .map_or([0; 20], |e| expand(value_digest(&e.value)));
                ctx.out.bulk(hex(&d).as_bytes());
            }
        }
        b"OBJECT" if n == 3 => {
            let clock = ctx.db.lru_clock();
            let Some(e) = ctx.db.lookup_entry(&argv[2], false) else {
                return ctx.out.error(ERR_NO_KEY);
            };
            let line = object_line(&argv[2], e, clock);
            ctx.out.simple(&line);
        }
        b"LISTPACK" | b"QUICKLIST" if n >= 3 => {
            if ctx.db.lookup_entry(&argv[2], false).is_none() {
                return ctx.out.error(ERR_NO_KEY);
            }
            ctx.out.simple(if &sub[..] == b"LISTPACK" {
                "Listpack structure printed on stdout"
            } else {
                "Quicklist structure printed on stdout"
            });
        }
        b"PROTOCOL" if n == 3 => protocol(ctx, &argv[2]),
        _ if DEBUG_NOOPS
            .iter()
            .any(|(s, min)| *s == &sub[..] && n >= *min) =>
        {
            ctx.out.simple("OK")
        }
        _ => unknown_sub(ctx, argv, "DEBUG"),
    }
}

/// `DEBUG PROTOCOL <type>`: the RESP2 form; a RESP3 connection gets the RESP3 type
/// (`net/resp3.rs`, `Shape::DebugProtocol`).
fn protocol(ctx: &mut Ctx, ty: &[u8]) {
    let out = &mut *ctx.out;
    match &ty.to_ascii_lowercase()[..] {
        b"string" => out.bulk(b"Hello World"),
        b"integer" => out.int(12345),
        b"double" => out.bulk(b"3.141"),
        b"bignum" => out.bulk(b"1234567999999999999999999999999999999"),
        b"null" => out.null(),
        b"array" | b"set" => {
            out.array_len(3);
            (0..3).for_each(|j| out.int(j));
        }
        b"map" => {
            out.array_len(6);
            for j in 0..3 {
                out.int(j);
                out.int(i64::from(j == 1));
            }
        }
        b"attrib" => out.bulk(b"Some real reply following the attribute"),
        b"push" => {
            if !ctx.client.resp3 {
                return out.error("ERR RESP2 is not supported by this command");
            }
            out.array_len(2);
            out.bulk(b"server-cpu-usage");
            out.int(42);
            out.bulk(b"Some real reply following the push reply");
        }
        b"verbatim" => out.bulk(b"This is a verbatim\nstring"),
        b"true" => out.int(1),
        b"false" => out.int(0),
        _ => out.error(
            "ERR Wrong protocol type name. Please use one of the following: string|integer|double|bignum|null|array|set|map|attrib|push|verbatim|true|false",
        ),
    }
}

fn all_dbs<'a>(ctx: &'a Ctx) -> Vec<&'a Db> {
    ctx.before
        .iter()
        .chain(std::iter::once(&*ctx.db))
        .chain(ctx.after.iter())
        .collect()
}

fn reload_all(ctx: &mut Ctx) -> std::io::Result<()> {
    for db in ctx.before.iter_mut() {
        db.reload_values()?;
    }
    ctx.db.reload_values()?;
    for db in ctx.after.iter_mut() {
        db.reload_values()?;
    }
    Ok(())
}

/// `DEBUG OBJECT` line (Redis format; `serializedlength` is the snapshot record size).
fn object_line(key: &[u8], e: &Entry, clock: u32) -> String {
    let enc = encoding::name(&e.value, e.converted);
    let mut buf = Vec::new();
    let _ = crate::persist::snapshot::serialize_entry(&mut buf, 0, key, e);
    let mut s = format!(
        "Value at:{:p} refcount:1 encoding:{enc} serializedlength:{} lru:{} lru_seconds_idle:{}",
        &e.value as *const Value,
        buf.len(),
        e.lru & 0xFF_FFFF,
        clock.saturating_sub(e.lru)
    );
    if let Value::List(l) = &e.value {
        let bytes: usize = l.iter().map(|x| x.len() + 2).sum::<usize>() + 7;
        let nodes = if enc == "quicklist" {
            bytes.div_ceil(8192).max(1)
        } else {
            1
        };
        s.push_str(&format!(
            " ql_nodes:{nodes} ql_avg_node:{:.2} ql_listpack_max:-2 ql_compressed:0 ql_uncompressed_size:{bytes}",
            l.len() as f64 / nodes as f64
        ));
    }
    s
}

// ---- digests ----

fn h128(parts: &[&[u8]]) -> u128 {
    let mut h = Xxh3::new();
    for p in parts {
        h.update(&(p.len() as u64).to_le_bytes());
        h.update(p);
    }
    h.digest128()
}

/// Digest of a value: ordered for lists and sorted sets, order-independent (XOR of the
/// elements) for hashes and sets; a set digests the same whatever its representation.
pub fn value_digest(v: &Value) -> u128 {
    match v {
        Value::Str(s) => h128(&[b"string", s]),
        Value::List(l) => {
            let mut h = Xxh3::new();
            h.update(b"list");
            for x in l {
                h.update(&(x.len() as u64).to_le_bytes());
                h.update(x);
            }
            h.digest128()
        }
        Value::Set(s) => {
            let x = match s {
                SetRepr::Int(i) => i
                    .iter()
                    .fold(0, |a, v| a ^ xxh3_128(v.to_string().as_bytes())),
                SetRepr::Hash(h) => h.iter().fold(0, |a, m| a ^ xxh3_128(m)),
            };
            h128(&[b"set", &x.to_le_bytes()])
        }
        Value::Hash(h) => {
            let x = h.iter().fold(0, |a, (k, v)| a ^ h128(&[k, v]));
            h128(&[b"hash", &x.to_le_bytes()])
        }
        Value::ZSet(z) => {
            let mut h = Xxh3::new();
            h.update(b"zset");
            for (m, s) in z.iter() {
                let s = super::format_score(s);
                h.update(&(m.len() as u64).to_le_bytes());
                h.update(m);
                h.update(&(s.len() as u64).to_le_bytes());
                h.update(s.as_bytes());
            }
            h.digest128()
        }
    }
}

/// 160 bits (Redis prints 20-byte SHA1 digests) from a 128-bit one.
fn expand(x: u128) -> [u8; 20] {
    let mut d = [0u8; 20];
    d[..16].copy_from_slice(&x.to_le_bytes());
    d[16..].copy_from_slice(&(xxh3_64(&x.to_le_bytes()) as u32).to_le_bytes());
    d
}

/// `DEBUG DIGEST` of databases in index order: XOR of per-key digests (key, database, value,
/// TTL); all zeros for an empty dataset. Shards XOR their parts together.
pub fn digest_dbs<'a>(dbs: impl Iterator<Item = &'a Db>) -> [u8; 20] {
    let mut acc = [0u8; 20];
    for (i, db) in dbs.enumerate() {
        for (k, e) in db.live_entries() {
            let ttl = e.expire_at.map_or([0; 8], u64::to_le_bytes);
            let d = expand(h128(&[
                &(i as u64).to_le_bytes(),
                k,
                &value_digest(&e.value).to_le_bytes(),
                &ttl,
            ]));
            xor_into(&mut acc, &d);
        }
    }
    acc
}

pub fn xor_into(acc: &mut [u8; 20], d: &[u8; 20]) {
    acc.iter_mut().zip(d).for_each(|(a, b)| *a ^= b);
}

pub fn hex(d: &[u8; 20]) -> String {
    d.iter().map(|b| format!("{b:02x}")).collect()
}

/// `DEBUG` subcommands that cover the whole dataset: with several shards the router runs them
/// on every shard (`Router::debug_global`).
pub fn is_global(sub: &[u8]) -> bool {
    sub.eq_ignore_ascii_case(b"DIGEST") || sub.eq_ignore_ascii_case(b"RELOAD")
}

/// Keys of OBJECT / DEBUG subcommands that take them (routing).
pub fn key_indices(name: &str, argv: &[Bytes]) -> Vec<usize> {
    let n = argv.len();
    let sub = |s: &[u8]| argv.get(1).is_some_and(|a| a.eq_ignore_ascii_case(s));
    match name {
        "object" if n == 3 && !sub(b"HELP") => vec![2],
        "debug" if n >= 3 && (sub(b"OBJECT") || sub(b"LISTPACK") || sub(b"QUICKLIST")) => {
            vec![2]
        }
        "debug" if sub(b"DIGEST-VALUE") => (2..n).collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cmd::{ClientState, run};

    #[test]
    fn object_encoding_and_idletime() {
        let (mut db, mut c) = (Db::new(), ClientState::default());
        run(&mut db, &mut c, &["set", "n", "12345"]);
        run(&mut db, &mut c, &["set", "s", "hello"]);
        run(&mut db, &mut c, &["set", "r", &"x".repeat(50)]);
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "n"]),
            "$3\r\nint\r\n"
        );
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "s"]),
            "$6\r\nembstr\r\n"
        );
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "r"]),
            "$3\r\nraw\r\n"
        );
        run(&mut db, &mut c, &["append", "n", "6"]);
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "n"]),
            "$3\r\nraw\r\n"
        );
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "none"]),
            "$-1\r\n"
        );
        run(&mut db, &mut c, &["sadd", "set", "1", "2"]);
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "set"]),
            "$6\r\nintset\r\n"
        );
        run(&mut db, &mut c, &["sadd", "set", "a"]);
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "set"]),
            "$8\r\nlistpack\r\n"
        );
        let many: Vec<String> = (0..200).map(|i| format!("m{i}")).collect();
        let mut args = vec!["sadd", "set"];
        args.extend(many.iter().map(String::as_str));
        run(&mut db, &mut c, &args);
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "set"]),
            "$9\r\nhashtable\r\n"
        );
        // One-way: shrinking keeps the big encoding, a reload starts over.
        let mut args = vec!["srem", "set"];
        args.extend(many.iter().map(String::as_str));
        run(&mut db, &mut c, &args);
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "set"]),
            "$9\r\nhashtable\r\n"
        );
        assert_eq!(run(&mut db, &mut c, &["debug", "reload"]), "+OK\r\n");
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "set"]),
            "$8\r\nlistpack\r\n"
        );
        run(&mut db, &mut c, &["srem", "set", "a"]);
        run(&mut db, &mut c, &["debug", "reload"]);
        assert_eq!(
            run(&mut db, &mut c, &["object", "encoding", "set"]),
            "$6\r\nintset\r\n"
        );

        db.set_lru_clock(100);
        run(&mut db, &mut c, &["get", "s"]);
        db.set_lru_clock(107);
        assert_eq!(run(&mut db, &mut c, &["object", "idletime", "s"]), ":7\r\n");
        assert_eq!(run(&mut db, &mut c, &["object", "refcount", "s"]), ":1\r\n");
        assert!(run(&mut db, &mut c, &["object", "freq", "s"]).starts_with("-ERR An LFU"));
        assert!(
            run(&mut db, &mut c, &["object", "nope", "s"]).starts_with("-ERR unknown subcommand")
        );
        assert!(run(&mut db, &mut c, &["object", "help"]).starts_with("*15\r\n"));
    }

    #[test]
    fn digest_tracks_content_not_layout() {
        let (mut db, mut c) = (Db::new(), ClientState::default());
        let zero = format!("$40\r\n{}\r\n", "0".repeat(40));
        assert_eq!(run(&mut db, &mut c, &["debug", "digest"]), zero);
        run(&mut db, &mut c, &["hset", "h", "a", "1", "b", "2"]);
        run(&mut db, &mut c, &["rpush", "l", "x", "y"]);
        let d1 = run(&mut db, &mut c, &["debug", "digest"]);
        assert_ne!(d1, zero);
        run(&mut db, &mut c, &["debug", "reload"]);
        assert_eq!(run(&mut db, &mut c, &["debug", "digest"]), d1);
        let v1 = run(&mut db, &mut c, &["debug", "digest-value", "h", "nokey"]);
        let mut db2 = Db::new();
        run(&mut db2, &mut c, &["hset", "h", "b", "2", "a", "1"]);
        assert_eq!(
            run(&mut db2, &mut c, &["debug", "digest-value", "h", "nokey"]),
            v1
        );
        assert!(v1.ends_with(&zero));
        run(&mut db, &mut c, &["rpush", "l", "z"]);
        assert_ne!(run(&mut db, &mut c, &["debug", "digest"]), d1);
    }

    #[test]
    fn debug_stubs() {
        let (mut db, mut c) = (Db::new(), ClientState::default());
        assert_eq!(run(&mut db, &mut c, &["debug", "sleep", "0"]), "+OK\r\n");
        assert_eq!(run(&mut db, &mut c, &["debug", "jmap"]), "+OK\r\n");
        assert_eq!(
            run(
                &mut db,
                &mut c,
                &["debug", "quicklist-packed-threshold", "100"]
            ),
            "+OK\r\n"
        );
        assert_eq!(
            run(&mut db, &mut c, &["debug", "object", "k"]),
            "-ERR no such key\r\n"
        );
        run(&mut db, &mut c, &["rpush", "k", "a"]);
        let line = run(&mut db, &mut c, &["debug", "object", "k"]);
        assert!(
            line.contains(" encoding:listpack ") && line.contains("ql_nodes:1"),
            "{line}"
        );
        assert!(run(&mut db, &mut c, &["debug", "nope"]).starts_with("-ERR unknown subcommand"));
        assert_eq!(
            run(&mut db, &mut c, &["debug", "protocol", "map"]),
            "*6\r\n:0\r\n:0\r\n:1\r\n:1\r\n:2\r\n:0\r\n"
        );
        assert_eq!(
            run(&mut db, &mut c, &["debug", "set-active-expire", "1"]),
            "+OK\r\n"
        );
    }
}
