//! Generic keyspace commands.

use super::{Ctx, ERR_NO_KEY, ERR_SYNTAX, Effect};
use crate::config;
use crate::db::{Db, free_value};
use crate::glob::glob_match;
use bytes::Bytes;
use resp::RespWrite;

/// DEL and UNLINK. `always_lazy`: every value goes to the background thread (UNLINK);
/// otherwise only big collections do, and only with `lazyfree-lazy-user-del yes`.
fn del_generic(ctx: &mut Ctx, argv: &[Bytes], always_lazy: bool) {
    let lazy = always_lazy || config::lazy_user_del();
    let mut n = 0;
    for k in &argv[1..] {
        if let Some(v) = ctx.db.remove_live(k) {
            n += 1;
            if lazy {
                free_value(v, always_lazy);
            }
        }
    }
    ctx.dirty += n;
    ctx.out.int(n as i64);
}

pub fn del(ctx: &mut Ctx, argv: &[Bytes]) {
    del_generic(ctx, argv, false)
}

pub fn unlink(ctx: &mut Ctx, argv: &[Bytes]) {
    del_generic(ctx, argv, true)
}

pub fn exists(ctx: &mut Ctx, argv: &[Bytes]) {
    let mut n = 0;
    for k in &argv[1..] {
        if ctx.db.lookup_read(k).is_some() {
            n += 1;
        }
    }
    ctx.out.int(n);
}

pub fn type_(ctx: &mut Ctx, argv: &[Bytes]) {
    let t = ctx
        .db
        .lookup_read(&argv[1])
        .map_or("none", |v| v.type_name());
    ctx.out.simple(t);
}

fn rename_generic(ctx: &mut Ctx, argv: &[Bytes], nx: bool) {
    let (src, dst) = (&argv[1], &argv[2]);
    if ctx.db.lookup_read(src).is_none() {
        return ctx.out.error(ERR_NO_KEY);
    }
    if src == dst {
        return if nx {
            ctx.out.int(0)
        } else {
            ctx.out.simple("OK")
        };
    }
    if nx && ctx.db.lookup_read(dst).is_some() {
        return ctx.out.int(0);
    }
    let (v, ttl) = ctx.db.take_with_ttl(src).expect("checked above");
    ctx.db.insert(dst, v, ttl);
    ctx.dirty += 1;
    if nx {
        ctx.out.int(1);
    } else {
        ctx.out.simple("OK");
    }
}

pub fn rename(ctx: &mut Ctx, argv: &[Bytes]) {
    rename_generic(ctx, argv, false)
}

pub fn renamenx(ctx: &mut Ctx, argv: &[Bytes]) {
    rename_generic(ctx, argv, true)
}

pub fn randomkey(ctx: &mut Ctx, _argv: &[Bytes]) {
    match ctx.db.random_key() {
        Some(k) => ctx.out.bulk(&k),
        None => ctx.out.null(),
    }
}

pub fn dbsize(ctx: &mut Ctx, _argv: &[Bytes]) {
    ctx.out.int(ctx.db.len() as i64);
}

/// Optional ASYNC|SYNC argument: `Some(lazy)`, `None` on a syntax error. Without an argument
/// the flush is synchronous (Redis `lazyfree-lazy-user-flush no`).
fn flush_mode(argv: &[Bytes]) -> Option<bool> {
    match argv.len() {
        1 => Some(false),
        2 if argv[1].eq_ignore_ascii_case(b"ASYNC") => Some(true),
        2 if argv[1].eq_ignore_ascii_case(b"SYNC") => Some(false),
        _ => None,
    }
}

pub fn flushdb(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(lazy) = flush_mode(argv) else {
        return ctx.out.error(ERR_SYNTAX);
    };
    // Always logged, even when this database is empty.
    ctx.dirty += ctx.db.flush(lazy).max(1) as u64;
    ctx.out.simple("OK");
}

pub fn flushall(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(lazy) = flush_mode(argv) else {
        return ctx.out.error(ERR_SYNTAX);
    };
    ctx.dirty += ctx.db.flush(lazy).max(1) as u64;
    // The other databases are not reachable from here; the event loop applies this.
    ctx.effects.push(Effect::FlushAll { lazy });
    ctx.out.simple("OK");
}

/// Every live key of `db` matching `pat` (KEYS). Walks with the scan cursor: correct
/// regardless of the rehash state.
pub fn matching_keys(db: &Db, pat: &[u8]) -> Vec<Bytes> {
    let mut matched: Vec<Bytes> = Vec::new();
    let mut cursor = 0;
    loop {
        cursor = db.scan(cursor, |k, _| {
            if glob_match(pat, k) {
                matched.push(k.clone());
            }
        });
        if cursor == 0 {
            break;
        }
    }
    matched
}

pub fn keys(ctx: &mut Ctx, argv: &[Bytes]) {
    let matched = matching_keys(ctx.db, &argv[1]);
    ctx.out.array_len(matched.len());
    for k in &matched {
        ctx.out.bulk(k);
    }
}

/// Parsed `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]` (owned: it travels to other
/// shards).
#[derive(Clone)]
pub struct ScanArgs {
    pub cursor: u64,
    pub count: usize,
    /// `None` for no pattern or `*`.
    pub pat: Option<Bytes>,
    pub ty: Option<Bytes>,
}

/// The error is the reply text.
pub fn parse_scan(argv: &[Bytes]) -> Result<ScanArgs, &'static str> {
    let cursor = std::str::from_utf8(&argv[1])
        .ok()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or("ERR invalid cursor")?;
    let mut a = ScanArgs {
        cursor,
        count: 10,
        pat: None,
        ty: None,
    };
    let mut i = 2;
    while i < argv.len() {
        let arg = &argv[i];
        let has_arg = i + 1 < argv.len();
        if arg.eq_ignore_ascii_case(b"COUNT") && has_arg {
            match super::parse_i64(&argv[i + 1]) {
                None => return Err(super::ERR_NOT_INT),
                Some(n) if n < 1 => return Err(ERR_SYNTAX),
                Some(n) => a.count = n as usize,
            }
        } else if arg.eq_ignore_ascii_case(b"MATCH") && has_arg {
            // "*" matches everything: skip the matcher.
            a.pat = Some(argv[i + 1].clone()).filter(|p| &p[..] != b"*");
        } else if arg.eq_ignore_ascii_case(b"TYPE") && has_arg {
            a.ty = Some(argv[i + 1].clone());
        } else {
            return Err(ERR_SYNTAX);
        }
        i += 2;
    }
    Ok(a)
}

/// One SCAN step over `db` from `cursor`: the next cursor (0 = done) and the keys found.
pub fn scan_page(db: &Db, mut cursor: u64, a: &ScanArgs) -> (u64, Vec<Bytes>) {
    let mut found: Vec<Bytes> = Vec::new();
    let mut max_iter = a.count.saturating_mul(10);
    loop {
        cursor = db.scan(cursor, |k, v| {
            if a.pat.as_ref().is_none_or(|p| glob_match(p, k))
                && a.ty
                    .as_ref()
                    .is_none_or(|t| t.eq_ignore_ascii_case(v.type_name().as_bytes()))
            {
                found.push(k.clone());
            }
        });
        max_iter -= 1;
        if cursor == 0 || max_iter == 0 || found.len() >= a.count {
            break;
        }
    }
    (cursor, found)
}

/// SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
pub fn scan(ctx: &mut Ctx, argv: &[Bytes]) {
    let a = match parse_scan(argv) {
        Ok(a) => a,
        Err(e) => return ctx.out.error(e),
    };
    let (cursor, found) = scan_page(ctx.db, a.cursor, &a);
    scan_reply(ctx.out, cursor, &found);
}

pub fn scan_reply(out: &mut bytes::BytesMut, cursor: u64, found: &[Bytes]) {
    out.array_len(2);
    out.bulk(cursor.to_string().as_bytes());
    out.array_len(found.len());
    for k in found {
        out.bulk(k);
    }
}

/// Parse a target db index like Redis: not-an-int and out-of-range errors differ.
fn parse_db(out: &mut bytes::BytesMut, arg: &[u8]) -> Option<usize> {
    let Some(id) = super::parse_i64(arg) else {
        out.error(super::ERR_NOT_INT);
        return None;
    };
    if id < 0 || id as usize >= crate::db::NUM_DBS {
        out.error("ERR DB index is out of range");
        return None;
    }
    Some(id as usize)
}

/// COPY source destination [DB destination-db] [REPLACE]
pub fn copy(ctx: &mut Ctx, argv: &[Bytes]) {
    let mut replace = false;
    let mut target = ctx.client.db;
    let mut i = 3;
    while i < argv.len() {
        let a = &argv[i];
        if a.eq_ignore_ascii_case(b"REPLACE") {
            replace = true;
        } else if a.eq_ignore_ascii_case(b"DB") && i + 1 < argv.len() {
            let Some(id) = parse_db(ctx.out, &argv[i + 1]) else {
                return;
            };
            target = id;
            i += 1;
        } else {
            return ctx.out.error(ERR_SYNTAX);
        }
        i += 1;
    }
    let (src, dst) = (&argv[1], &argv[2]);
    if target == ctx.client.db && src == dst {
        return ctx
            .out
            .error("ERR source and destination objects are the same");
    }
    let Some((v, ttl)) = ctx.db.lookup_with_ttl(src) else {
        return ctx.out.int(0);
    };
    let ok = if target == ctx.client.db {
        let exists = ctx.db.lookup_read(dst).is_some();
        if exists && !replace {
            false
        } else {
            ctx.db.insert(dst, v, ttl);
            true
        }
    } else {
        let other = ctx.other_db(target).expect("index validated");
        if other.lookup_read(dst).is_some() && !replace {
            false
        } else {
            other.insert(dst, v, ttl);
            true
        }
    };
    if ok {
        ctx.dirty += 1;
    }
    ctx.out.int(ok as i64);
}

/// MOVE key db
pub fn move_(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(target) = parse_db(ctx.out, &argv[2]) else {
        return;
    };
    if target == ctx.client.db {
        return ctx
            .out
            .error("ERR source and destination objects are the same");
    }
    let key = &argv[1];
    if ctx.db.lookup_read(key).is_none() {
        return ctx.out.int(0);
    }
    let other = ctx.other_db(target).expect("index validated");
    if other.lookup_read(key).is_some() {
        return ctx.out.int(0);
    }
    let (v, ttl) = ctx.db.take_with_ttl(key).expect("checked above");
    ctx.other_db(target)
        .expect("index validated")
        .insert(key, v, ttl);
    ctx.dirty += 1;
    ctx.out.int(1);
}
