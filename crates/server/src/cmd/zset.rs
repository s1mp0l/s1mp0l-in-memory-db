//! Sorted set commands on `ds::ZSet` (hash map member -> score plus a span skiplist for order).
//!
//! Scores are never NaN: input is rejected at parse time and arithmetic that would produce NaN
//! is an error (ZADD INCR / ZINCRBY) or collapses to 0 (aggregation, like Redis).

use super::hash::rand_u64;
use super::string::parse_float;
use super::{Ctx, ERR_NOT_FLOAT, ERR_NOT_INT, ERR_SYNTAX, ERR_WRONGTYPE, parse_i64};
use crate::db::{BlockKind, Db, Value};
use crate::glob::glob_match;
use bytes::{Bytes, BytesMut};
use ds::{ScoreBound, ZSet};
use resp::RespWrite;
use std::collections::HashMap;

const ERR_NAN: &str = "ERR resulting score is not a number (NaN)";
const ERR_RANGE_FLOAT: &str = "ERR min or max is not a float";
const ERR_RANGE_LEX: &str = "ERR min or max not valid string range item";

/// Redis formats scores with the shortest representation that round-trips: integers have no
/// fraction, infinities are `inf`/`-inf`, and very large/small magnitudes use an exponent.
pub fn format_score(v: f64) -> String {
    if v.is_infinite() {
        return if v > 0.0 { "inf" } else { "-inf" }.into();
    }
    if v == 0.0 {
        return "0".into();
    }
    let a = v.abs();
    if !(1e-6..1e21).contains(&a) {
        let s = format!("{v:e}"); // e.g. 1.5e-7, 1e21
        return match s.split_once('e') {
            Some((m, e)) if !e.starts_with('-') => format!("{m}e+{e}"),
            _ => s,
        };
    }
    format!("{v}")
}

fn put_score(out: &mut BytesMut, v: f64) {
    out.bulk(format_score(v).as_bytes());
}

fn put_pairs(out: &mut BytesMut, items: &[(Bytes, f64)], withscores: bool) {
    out.array_len(items.len() * if withscores { 2 } else { 1 });
    for (m, s) in items {
        out.bulk(m);
        if withscores {
            put_score(out, *s);
        }
    }
}

fn parse_bound(b: &[u8]) -> Option<ScoreBound> {
    match b.strip_prefix(b"(") {
        Some(rest) => parse_float(rest).map(ScoreBound::exclusive),
        None => parse_float(b).map(ScoreBound::inclusive),
    }
}

#[derive(Clone)]
enum Lex {
    NegInf,
    PosInf,
    Incl(Bytes),
    Excl(Bytes),
}

fn parse_lex(b: &[u8]) -> Option<Lex> {
    match b.first()? {
        b'+' if b.len() == 1 => Some(Lex::PosInf),
        b'-' if b.len() == 1 => Some(Lex::NegInf),
        b'[' => Some(Lex::Incl(Bytes::copy_from_slice(&b[1..]))),
        b'(' => Some(Lex::Excl(Bytes::copy_from_slice(&b[1..]))),
        _ => None,
    }
}

fn lex_ge_min(m: &[u8], min: &Lex) -> bool {
    match min {
        Lex::NegInf => true,
        Lex::PosInf => false,
        Lex::Incl(x) => m >= &x[..],
        Lex::Excl(x) => m > &x[..],
    }
}

fn lex_le_max(m: &[u8], max: &Lex) -> bool {
    match max {
        Lex::NegInf => false,
        Lex::PosInf => true,
        Lex::Incl(x) => m <= &x[..],
        Lex::Excl(x) => m < &x[..],
    }
}

/// Resolve `[start, end]` (inclusive, negatives from the end) to a half-open rank range.
fn norm_range(start: i64, end: i64, len: usize) -> Option<(usize, usize)> {
    let len = len as i64;
    let (mut s, mut e) = (start, end);
    if s < 0 {
        s += len;
    }
    if e < 0 {
        e += len;
    }
    s = s.max(0);
    if s > e || s >= len {
        return None;
    }
    Some((s as usize, (e.min(len - 1) + 1) as usize))
}

fn get_z<'a>(db: &'a mut Db, key: &[u8]) -> Result<Option<&'a ZSet>, ()> {
    db.get_typed::<ZSet>(key).map_err(|_| ())
}

// ---- ZADD / ZINCRBY ----

pub fn zadd(ctx: &mut Ctx, argv: &[Bytes]) {
    let (mut nx, mut xx, mut gt, mut lt, mut ch, mut incr) =
        (false, false, false, false, false, false);
    let mut i = 2;
    while i < argv.len() {
        let a = &argv[i];
        if a.eq_ignore_ascii_case(b"NX") {
            nx = true;
        } else if a.eq_ignore_ascii_case(b"XX") {
            xx = true;
        } else if a.eq_ignore_ascii_case(b"GT") {
            gt = true;
        } else if a.eq_ignore_ascii_case(b"LT") {
            lt = true;
        } else if a.eq_ignore_ascii_case(b"CH") {
            ch = true;
        } else if a.eq_ignore_ascii_case(b"INCR") {
            incr = true;
        } else {
            break;
        }
        i += 1;
    }
    let pairs = &argv[i..];
    if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
        return ctx.out.error(ERR_SYNTAX);
    }
    if nx && xx {
        return ctx
            .out
            .error("ERR XX and NX options at the same time are not compatible");
    }
    if (gt && nx) || (lt && nx) || (gt && lt) {
        return ctx
            .out
            .error("ERR GT, LT, and/or NX options at the same time are not compatible");
    }
    if incr && pairs.len() > 2 {
        return ctx
            .out
            .error("ERR INCR option supports a single increment-element pair");
    }
    let mut parsed = Vec::with_capacity(pairs.len() / 2);
    for p in pairs.as_chunks::<2>().0 {
        match parse_float(&p[0]) {
            Some(s) => parsed.push((s, &p[1])),
            None => return ctx.out.error(ERR_NOT_FLOAT),
        }
    }
    let key = &argv[1];
    match ctx.db.get_typed::<ZSet>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) if xx => {
            return if incr { ctx.out.null() } else { ctx.out.int(0) };
        }
        Ok(_) => {}
    }
    let z = ctx.db.get_or_create::<ZSet>(key).expect("checked");
    let (mut added, mut updated, mut processed) = (0i64, 0i64, 0i64);
    let mut last = None;
    for (score, member) in parsed {
        let mut score = score;
        match z.score(member) {
            Some(cur) => {
                if nx {
                    continue;
                }
                if incr {
                    score += cur;
                    if score.is_nan() {
                        ctx.db.drop_if_empty(key);
                        return ctx.out.error(ERR_NAN);
                    }
                }
                if (lt && score >= cur) || (gt && score <= cur) {
                    continue;
                }
                processed += 1;
                last = Some(score);
                if score != cur {
                    z.insert_or_update(member.clone(), score);
                    updated += 1;
                }
            }
            None => {
                if xx {
                    continue;
                }
                z.insert_or_update(member.clone(), score);
                added += 1;
                processed += 1;
                last = Some(score);
            }
        }
    }
    ctx.dirty += (added + updated) as u64;
    ctx.db.drop_if_empty(key);
    if incr {
        match last {
            Some(s) => put_score(ctx.out, s),
            None => ctx.out.null(),
        }
    } else {
        let _ = processed;
        ctx.out.int(if ch { added + updated } else { added });
    }
}

pub fn zincrby(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(by) = parse_float(&argv[2]) else {
        return ctx.out.error(ERR_NOT_FLOAT);
    };
    let key = &argv[1];
    if ctx.db.get_typed::<ZSet>(key).is_err() {
        return ctx.out.error(ERR_WRONGTYPE);
    }
    let z = ctx.db.get_or_create::<ZSet>(key).expect("checked");
    let new = by + z.score(&argv[3]).unwrap_or(0.0);
    if new.is_nan() {
        ctx.db.drop_if_empty(key);
        return ctx.out.error(ERR_NAN);
    }
    z.insert_or_update(argv[3].clone(), new);
    ctx.dirty += 1;
    put_score(ctx.out, new);
}

// ---- simple reads ----

pub fn zcard(ctx: &mut Ctx, argv: &[Bytes]) {
    match get_z(ctx.db, &argv[1]) {
        Err(()) => ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => ctx.out.int(z.map_or(0, |z| z.len()) as i64),
    }
}

pub fn zscore(ctx: &mut Ctx, argv: &[Bytes]) {
    match get_z(ctx.db, &argv[1]) {
        Err(()) => ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => match z.and_then(|z| z.score(&argv[2])) {
            Some(s) => put_score(ctx.out, s),
            None => ctx.out.null(),
        },
    }
}

pub fn zmscore(ctx: &mut Ctx, argv: &[Bytes]) {
    match get_z(ctx.db, &argv[1]) {
        Err(()) => ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => {
            ctx.out.array_len(argv.len() - 2);
            for m in &argv[2..] {
                match z.and_then(|z| z.score(m)) {
                    Some(s) => put_score(ctx.out, s),
                    None => ctx.out.null(),
                }
            }
        }
    }
}

fn rank_generic(ctx: &mut Ctx, argv: &[Bytes], rev: bool) {
    let withscore = match argv.len() {
        3 => false,
        4 if argv[3].eq_ignore_ascii_case(b"WITHSCORE") => true,
        _ => return ctx.out.error(ERR_SYNTAX),
    };
    let z = match get_z(ctx.db, &argv[1]) {
        Err(()) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => z,
    };
    let found = z.and_then(|z| {
        let r = if rev {
            z.rev_rank(&argv[2])
        } else {
            z.rank(&argv[2])
        };
        r.map(|r| (r, z.score(&argv[2]).unwrap_or(0.0)))
    });
    match found {
        None if withscore => ctx.out.null_array(),
        None => ctx.out.null(),
        Some((r, s)) if withscore => {
            ctx.out.array_len(2);
            ctx.out.int(r as i64);
            put_score(ctx.out, s);
        }
        Some((r, _)) => ctx.out.int(r as i64),
    }
}

pub fn zrank(ctx: &mut Ctx, argv: &[Bytes]) {
    rank_generic(ctx, argv, false)
}

pub fn zrevrank(ctx: &mut Ctx, argv: &[Bytes]) {
    rank_generic(ctx, argv, true)
}

pub fn zrem(ctx: &mut Ctx, argv: &[Bytes]) {
    let key = &argv[1];
    let z = match ctx.db.get_typed_mut::<ZSet>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.int(0),
        Ok(Some(z)) => z,
    };
    let n = argv[2..].iter().filter(|m| z.remove(m).is_some()).count();
    ctx.dirty += n as u64;
    ctx.db.drop_if_empty(key);
    ctx.out.int(n as i64);
}

// ---- counting ----

pub fn zcount(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(min), Some(max)) = (parse_bound(&argv[2]), parse_bound(&argv[3])) else {
        return ctx.out.error(ERR_RANGE_FLOAT);
    };
    match get_z(ctx.db, &argv[1]) {
        Err(()) => ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => ctx
            .out
            .int(z.map_or(0, |z| z.order().count_in_range(min, max)) as i64),
    }
}

fn lex_filter<'a>(
    z: &'a ZSet,
    min: &'a Lex,
    max: &'a Lex,
) -> impl Iterator<Item = (&'a Bytes, f64)> + 'a {
    z.iter()
        .filter(move |(m, _)| lex_ge_min(m, min) && lex_le_max(m, max))
}

pub fn zlexcount(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(min), Some(max)) = (parse_lex(&argv[2]), parse_lex(&argv[3])) else {
        return ctx.out.error(ERR_RANGE_LEX);
    };
    match get_z(ctx.db, &argv[1]) {
        Err(()) => ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => ctx
            .out
            .int(z.map_or(0, |z| lex_filter(z, &min, &max).count()) as i64),
    }
}

// ---- ranges ----

#[derive(PartialEq, Clone, Copy)]
enum Kind {
    Rank,
    Score,
    Lex,
}

struct RangeSpec {
    kind: Kind,
    rev: bool,
    withscores: bool,
    limit: Option<(i64, i64)>,
    // raw (already swapped for REV so that lo <= hi semantically) arguments
    lo: Bytes,
    hi: Bytes,
}

enum RangeErr {
    Msg(&'static str),
}

/// Parse `min max [BYSCORE|BYLEX] [REV] [LIMIT off cnt] [WITHSCORES]` (the ZRANGE grammar).
/// `legacy` fixes the kind/rev for ZRANGEBYSCORE & co, which only accept LIMIT/WITHSCORES.
fn parse_range(args: &[Bytes], legacy: Option<(Kind, bool)>) -> Result<RangeSpec, RangeErr> {
    let (mut kind, mut rev) = legacy.unwrap_or((Kind::Rank, false));
    let (mut withscores, mut limit) = (false, None);
    let mut i = 2;
    while i < args.len() {
        let a = &args[i];
        let more = args.len() - i - 1;
        if a.eq_ignore_ascii_case(b"WITHSCORES") {
            withscores = true;
        } else if a.eq_ignore_ascii_case(b"LIMIT") && more >= 2 {
            let (Some(o), Some(c)) = (parse_i64(&args[i + 1]), parse_i64(&args[i + 2])) else {
                return Err(RangeErr::Msg(ERR_NOT_INT));
            };
            limit = Some((o, c));
            i += 2;
        } else if legacy.is_none() && a.eq_ignore_ascii_case(b"REV") {
            rev = true;
        } else if legacy.is_none() && a.eq_ignore_ascii_case(b"BYSCORE") {
            kind = Kind::Score;
        } else if legacy.is_none() && a.eq_ignore_ascii_case(b"BYLEX") {
            kind = Kind::Lex;
        } else {
            return Err(RangeErr::Msg(ERR_SYNTAX));
        }
        i += 1;
    }
    if limit.is_some() && kind == Kind::Rank {
        return Err(RangeErr::Msg(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ));
    }
    if withscores && kind == Kind::Lex {
        return Err(RangeErr::Msg(
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
        ));
    }
    // With REV (or the legacy ZREV* forms) the first bound is the maximum.
    let (lo, hi) = if rev && kind != Kind::Rank {
        (args[1].clone(), args[0].clone())
    } else {
        (args[0].clone(), args[1].clone())
    };
    Ok(RangeSpec {
        kind,
        rev,
        withscores,
        limit,
        lo,
        hi,
    })
}

fn apply_limit<T>(it: impl Iterator<Item = T>, limit: Option<(i64, i64)>) -> Vec<T> {
    match limit {
        None => it.collect(),
        Some((off, _)) if off < 0 => Vec::new(),
        Some((off, cnt)) => {
            let it = it.skip(off as usize);
            if cnt < 0 {
                it.collect()
            } else {
                it.take(cnt as usize).collect()
            }
        }
    }
}

/// Evaluate a range query against a (possibly absent) zset.
fn run_range(z: Option<&ZSet>, spec: &RangeSpec) -> Result<Vec<(Bytes, f64)>, RangeErr> {
    let own = |(m, s): (&Bytes, f64)| (m.clone(), s);
    match spec.kind {
        Kind::Rank => {
            let (Some(s), Some(e)) = (parse_i64(&spec.lo), parse_i64(&spec.hi)) else {
                return Err(RangeErr::Msg(ERR_NOT_INT));
            };
            let Some(z) = z else { return Ok(Vec::new()) };
            let Some((a, b)) = norm_range(s, e, z.len()) else {
                return Ok(Vec::new());
            };
            let o = z.order();
            Ok(if spec.rev {
                // Reversed index i corresponds to rank len-1-i.
                o.rev_range_by_rank(z.len() - b, z.len() - a)
                    .map(own)
                    .collect()
            } else {
                o.range_by_rank(a, b).map(own).collect()
            })
        }
        Kind::Score => {
            let (Some(min), Some(max)) = (parse_bound(&spec.lo), parse_bound(&spec.hi)) else {
                return Err(RangeErr::Msg(ERR_RANGE_FLOAT));
            };
            let Some(z) = z else { return Ok(Vec::new()) };
            let o = z.order();
            Ok(if spec.rev {
                apply_limit(o.rev_range_by_score(min, max).map(own), spec.limit)
            } else {
                apply_limit(o.range_by_score(min, max).map(own), spec.limit)
            })
        }
        Kind::Lex => {
            let (Some(min), Some(max)) = (parse_lex(&spec.lo), parse_lex(&spec.hi)) else {
                return Err(RangeErr::Msg(ERR_RANGE_LEX));
            };
            let Some(z) = z else { return Ok(Vec::new()) };
            let mut v: Vec<(Bytes, f64)> = lex_filter(z, &min, &max).map(own).collect();
            if spec.rev {
                v.reverse();
            }
            Ok(apply_limit(v.into_iter(), spec.limit))
        }
    }
}

fn range_reply(ctx: &mut Ctx, key: &Bytes, spec: Result<RangeSpec, RangeErr>) {
    let spec = match spec {
        Ok(s) => s,
        Err(RangeErr::Msg(m)) => return ctx.out.error(m),
    };
    let z = match ctx.db.get_typed::<ZSet>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => z,
    };
    match run_range(z, &spec) {
        Ok(items) => put_pairs(ctx.out, &items, spec.withscores),
        Err(RangeErr::Msg(m)) => ctx.out.error(m),
    }
}

pub fn zrange(ctx: &mut Ctx, argv: &[Bytes]) {
    let spec = parse_range(&argv[2..], None);
    range_reply(ctx, &argv[1], spec)
}

pub fn zrevrange(ctx: &mut Ctx, argv: &[Bytes]) {
    // ZREVRANGE key start stop [WITHSCORES]
    let spec = parse_range(&argv[2..], Some((Kind::Rank, true)));
    range_reply(ctx, &argv[1], spec)
}

pub fn zrangebyscore(ctx: &mut Ctx, argv: &[Bytes]) {
    let spec = parse_range(&argv[2..], Some((Kind::Score, false)));
    range_reply(ctx, &argv[1], spec)
}

pub fn zrevrangebyscore(ctx: &mut Ctx, argv: &[Bytes]) {
    let spec = parse_range(&argv[2..], Some((Kind::Score, true)));
    range_reply(ctx, &argv[1], spec)
}

pub fn zrangebylex(ctx: &mut Ctx, argv: &[Bytes]) {
    let spec = parse_range(&argv[2..], Some((Kind::Lex, false)));
    range_reply(ctx, &argv[1], spec)
}

pub fn zrevrangebylex(ctx: &mut Ctx, argv: &[Bytes]) {
    let spec = parse_range(&argv[2..], Some((Kind::Lex, true)));
    range_reply(ctx, &argv[1], spec)
}

/// ZRANGESTORE dst src min max [BYSCORE|BYLEX] [REV] [LIMIT off cnt]
pub fn zrangestore(ctx: &mut Ctx, argv: &[Bytes]) {
    let spec = match parse_range(&argv[3..], None) {
        Ok(s) if s.withscores => return ctx.out.error(ERR_SYNTAX),
        Ok(s) => s,
        Err(RangeErr::Msg(m)) => return ctx.out.error(m),
    };
    let items = match ctx.db.get_typed::<ZSet>(&argv[2]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => match run_range(z, &spec) {
            Ok(v) => v,
            Err(RangeErr::Msg(m)) => return ctx.out.error(m),
        },
    };
    let n = items.len();
    store_result(ctx, &argv[1], items);
    ctx.out.int(n as i64);
}

/// Replace `dst` with a zset of `items` (or delete it when empty).
fn store_result(ctx: &mut Ctx, dst: &[u8], items: Vec<(Bytes, f64)>) {
    if items.is_empty() {
        if ctx.db.remove(dst).is_some() {
            ctx.dirty += 1;
        }
        return;
    }
    let mut z = ZSet::new();
    for (m, s) in items {
        z.insert_or_update(m, s);
    }
    ctx.db.set(dst, Value::ZSet(z));
    ctx.dirty += 1;
}

// ---- range removal ----

pub fn zremrangebyrank(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(s), Some(e)) = (parse_i64(&argv[2]), parse_i64(&argv[3])) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    let key = &argv[1];
    let z = match ctx.db.get_typed_mut::<ZSet>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.int(0),
        Ok(Some(z)) => z,
    };
    let n = match norm_range(s, e, z.len()) {
        Some((a, b)) => z.remove_range_by_rank(a, b).len(),
        None => 0,
    };
    ctx.dirty += n as u64;
    ctx.db.drop_if_empty(key);
    ctx.out.int(n as i64);
}

pub fn zremrangebyscore(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(min), Some(max)) = (parse_bound(&argv[2]), parse_bound(&argv[3])) else {
        return ctx.out.error(ERR_RANGE_FLOAT);
    };
    let key = &argv[1];
    let z = match ctx.db.get_typed_mut::<ZSet>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.int(0),
        Ok(Some(z)) => z,
    };
    let n = z.remove_range_by_score(min, max).len();
    ctx.dirty += n as u64;
    ctx.db.drop_if_empty(key);
    ctx.out.int(n as i64);
}

pub fn zremrangebylex(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(min), Some(max)) = (parse_lex(&argv[2]), parse_lex(&argv[3])) else {
        return ctx.out.error(ERR_RANGE_LEX);
    };
    let key = &argv[1];
    let z = match ctx.db.get_typed_mut::<ZSet>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.int(0),
        Ok(Some(z)) => z,
    };
    let victims: Vec<Bytes> = lex_filter(z, &min, &max).map(|(m, _)| m.clone()).collect();
    for m in &victims {
        z.remove(m);
    }
    ctx.dirty += victims.len() as u64;
    ctx.db.drop_if_empty(key);
    ctx.out.int(victims.len() as i64);
}

// ---- pop ----

fn pop_n(z: &mut ZSet, max: bool, count: usize) -> Vec<(Bytes, f64)> {
    let mut v = Vec::new();
    while v.len() < count {
        match if max { z.pop_max() } else { z.pop_min() } {
            Some(p) => v.push(p),
            None => break,
        }
    }
    v
}

fn pop_generic(ctx: &mut Ctx, argv: &[Bytes], max: bool) {
    if argv.len() > 3 {
        return ctx.out.error(ERR_SYNTAX);
    }
    let count = match argv.get(2) {
        None => 1,
        Some(c) => match parse_i64(c) {
            None => return ctx.out.error(ERR_NOT_INT),
            Some(n) if n < 0 => {
                return ctx.out.error("ERR value is out of range, must be positive");
            }
            Some(n) => n as usize,
        },
    };
    let key = &argv[1];
    let z = match ctx.db.get_typed_mut::<ZSet>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.array_len(0),
        Ok(Some(z)) => z,
    };
    let v = pop_n(z, max, count);
    ctx.dirty += v.len() as u64;
    ctx.db.drop_if_empty(key);
    put_pairs(ctx.out, &v, true);
}

pub fn zpopmin(ctx: &mut Ctx, argv: &[Bytes]) {
    pop_generic(ctx, argv, false)
}

pub fn zpopmax(ctx: &mut Ctx, argv: &[Bytes]) {
    pop_generic(ctx, argv, true)
}

/// ZMPOP numkeys key [key ...] MIN|MAX [COUNT count]
pub fn zmpop(ctx: &mut Ctx, argv: &[Bytes]) {
    mpop_generic(ctx, argv, 1, None)
}

/// BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT count]
pub fn bzmpop(ctx: &mut Ctx, argv: &[Bytes]) {
    mpop_generic(ctx, argv, 2, Some(&argv[1]))
}

fn pop_name(max: bool) -> &'static [u8] {
    if max { b"ZPOPMAX" } else { b"ZPOPMIN" }
}

/// BZPOPMIN / BZPOPMAX key [key ...] timeout: reply [key, member, score]; logged as ZPOP*.
fn bzpop_generic(ctx: &mut Ctx, argv: &[Bytes], max: bool) {
    let deadline = match super::parse_timeout(&argv[argv.len() - 1], ctx.db.now()) {
        Ok(d) => d,
        Err(e) => return ctx.out.error(e),
    };
    let keys = &argv[1..argv.len() - 1];
    for key in keys {
        let z = match ctx.db.get_typed_mut::<ZSet>(key) {
            Err(_) => return ctx.out.error(ERR_WRONGTYPE),
            Ok(None) => continue,
            Ok(Some(z)) => z,
        };
        let v = pop_n(z, max, 1);
        ctx.db.drop_if_empty(key);
        let Some((m, s)) = v.into_iter().next() else {
            continue;
        };
        ctx.dirty += 1;
        ctx.out.array_len(3);
        ctx.out.bulk(key);
        ctx.out.bulk(&m);
        put_score(ctx.out, s);
        ctx.propagate(vec![Bytes::from_static(pop_name(max)), key.clone()]);
        return;
    }
    if ctx.client.deny_blocking {
        return ctx.out.null_array();
    }
    ctx.block(keys, deadline, BlockKind::ZSet, argv, false);
}

pub fn bzpopmin(ctx: &mut Ctx, argv: &[Bytes]) {
    bzpop_generic(ctx, argv, false)
}

pub fn bzpopmax(ctx: &mut Ctx, argv: &[Bytes]) {
    bzpop_generic(ctx, argv, true)
}

/// ZMPOP / BZMPOP: `nk` is the index of numkeys; `timeout` is set for the blocking form.
fn mpop_generic(ctx: &mut Ctx, argv: &[Bytes], nk: usize, timeout: Option<&Bytes>) {
    let numkeys = match parse_i64(&argv[nk]) {
        Some(n) if n >= 1 => n as usize,
        _ => return ctx.out.error("ERR numkeys should be greater than 0"),
    };
    let dir = nk + 1 + numkeys;
    if dir >= argv.len() {
        return ctx.out.error(ERR_SYNTAX);
    }
    let max = if argv[dir].eq_ignore_ascii_case(b"MAX") {
        true
    } else if argv[dir].eq_ignore_ascii_case(b"MIN") {
        false
    } else {
        return ctx.out.error(ERR_SYNTAX);
    };
    let mut count = 1usize;
    match &argv[dir + 1..] {
        [] => {}
        [opt, n] if opt.eq_ignore_ascii_case(b"COUNT") => match parse_i64(n) {
            Some(c) if c >= 1 => count = c as usize,
            _ => return ctx.out.error("ERR count should be greater than 0"),
        },
        _ => return ctx.out.error(ERR_SYNTAX),
    }
    let deadline = match timeout.map(|t| super::parse_timeout(t, ctx.db.now())) {
        Some(Err(e)) => return ctx.out.error(e),
        Some(Ok(d)) => d,
        None => None,
    };
    let keys = &argv[nk + 1..dir];
    for key in keys {
        let z = match ctx.db.get_typed_mut::<ZSet>(key) {
            Err(_) => return ctx.out.error(ERR_WRONGTYPE),
            Ok(None) => continue,
            Ok(Some(z)) => z,
        };
        let v = pop_n(z, max, count);
        ctx.dirty += v.len() as u64;
        ctx.db.drop_if_empty(key);
        ctx.out.array_len(2);
        ctx.out.bulk(key);
        ctx.out.array_len(v.len());
        for (m, s) in &v {
            ctx.out.array_len(2);
            ctx.out.bulk(m);
            put_score(ctx.out, *s);
        }
        if timeout.is_some() {
            ctx.propagate(vec![
                Bytes::from_static(pop_name(max)),
                key.clone(),
                Bytes::from(v.len().to_string()),
            ]);
        }
        return;
    }
    if timeout.is_none() || ctx.client.deny_blocking {
        return ctx.out.null_array();
    }
    ctx.block(keys, deadline, BlockKind::ZSet, argv, false);
}

// ---- union / inter / diff ----

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Union,
    Inter,
    Diff,
}

#[derive(Clone, Copy)]
enum Agg {
    Sum,
    Min,
    Max,
}

fn aggregate(agg: Agg, a: f64, b: f64) -> f64 {
    match agg {
        Agg::Sum => {
            let s = a + b;
            if s.is_nan() { 0.0 } else { s }
        }
        Agg::Min => a.min(b),
        Agg::Max => a.max(b),
    }
}

/// Members and scores of an input key: a zset, or a plain set (every member scores 1).
fn load_source(ctx: &mut Ctx, key: &[u8]) -> Result<HashMap<Bytes, f64>, ()> {
    match ctx.db.lookup_read(key) {
        None => Ok(HashMap::new()),
        Some(Value::ZSet(z)) => Ok(z.iter().map(|(m, s)| (m.clone(), s)).collect()),
        Some(Value::Set(s)) => Ok(s.members().into_iter().map(|m| (m, 1.0)).collect()),
        Some(_) => Err(()),
    }
}

struct SetOpArgs {
    keys_at: usize,
    numkeys: usize,
    weights: Vec<f64>,
    agg: Agg,
    withscores: bool,
    limit: Option<usize>,
}

/// Parse `numkeys key... [WEIGHTS w...] [AGGREGATE ..] [WITHSCORES] [LIMIT n]` starting at `at`.
fn parse_setop(
    argv: &[Bytes],
    at: usize,
    cmd: &str,
    op: Op,
    allow_withscores: bool,
    is_card: bool,
) -> Result<SetOpArgs, String> {
    let numkeys = match parse_i64(&argv[at]) {
        None => return Err(ERR_NOT_INT.into()),
        Some(n) if n < 1 => {
            return Err(format!(
                "ERR at least 1 input key is needed for '{cmd}' command"
            ));
        }
        Some(n) => n as usize,
    };
    let keys_at = at + 1;
    if numkeys > argv.len() - keys_at {
        return Err(ERR_SYNTAX.into());
    }
    let mut r = SetOpArgs {
        keys_at,
        numkeys,
        weights: vec![1.0; numkeys],
        agg: Agg::Sum,
        withscores: false,
        limit: None,
    };
    let mut i = keys_at + numkeys;
    while i < argv.len() {
        let a = &argv[i];
        let more = argv.len() - i - 1;
        if op != Op::Diff && !is_card && a.eq_ignore_ascii_case(b"WEIGHTS") && more >= numkeys {
            for j in 0..numkeys {
                match parse_float(&argv[i + 1 + j]) {
                    Some(w) => r.weights[j] = w,
                    None => return Err("ERR weight value is not a float".into()),
                }
            }
            i += numkeys;
        } else if op != Op::Diff && !is_card && a.eq_ignore_ascii_case(b"AGGREGATE") && more >= 1 {
            let v = &argv[i + 1];
            r.agg = if v.eq_ignore_ascii_case(b"SUM") {
                Agg::Sum
            } else if v.eq_ignore_ascii_case(b"MIN") {
                Agg::Min
            } else if v.eq_ignore_ascii_case(b"MAX") {
                Agg::Max
            } else {
                return Err(ERR_SYNTAX.into());
            };
            i += 1;
        } else if allow_withscores && a.eq_ignore_ascii_case(b"WITHSCORES") {
            r.withscores = true;
        } else if is_card && a.eq_ignore_ascii_case(b"LIMIT") && more >= 1 {
            match parse_i64(&argv[i + 1]) {
                Some(n) if n >= 0 => r.limit = Some(n as usize),
                _ => return Err("ERR LIMIT can't be negative".into()),
            }
            i += 1;
        } else {
            return Err(ERR_SYNTAX.into());
        }
        i += 1;
    }
    Ok(r)
}

fn compute(ctx: &mut Ctx, argv: &[Bytes], a: &SetOpArgs, op: Op) -> Result<Vec<(Bytes, f64)>, ()> {
    let mut srcs = Vec::with_capacity(a.numkeys);
    for k in &argv[a.keys_at..a.keys_at + a.numkeys] {
        srcs.push(load_source(ctx, k)?);
    }
    let weighted = |s: f64, w: f64| {
        let v = s * w;
        if v.is_nan() { 0.0 } else { v }
    };
    let mut acc: HashMap<Bytes, f64> = HashMap::new();
    match op {
        Op::Union => {
            for (src, w) in srcs.iter().zip(&a.weights) {
                for (m, s) in src {
                    let s = weighted(*s, *w);
                    acc.entry(m.clone())
                        .and_modify(|c| *c = aggregate(a.agg, *c, s))
                        .or_insert(s);
                }
            }
        }
        Op::Inter => {
            // Drive from the smallest input.
            let smallest = (0..srcs.len()).min_by_key(|&i| srcs[i].len()).unwrap_or(0);
            'm: for (m, s) in &srcs[smallest] {
                let mut cur = weighted(*s, a.weights[smallest]);
                for (i, other) in srcs.iter().enumerate() {
                    if i == smallest {
                        continue;
                    }
                    match other.get(m) {
                        None => continue 'm,
                        Some(os) => cur = aggregate(a.agg, cur, weighted(*os, a.weights[i])),
                    }
                }
                acc.insert(m.clone(), cur);
            }
        }
        Op::Diff => {
            for (m, s) in &srcs[0] {
                if !srcs[1..].iter().any(|o| o.contains_key(m)) {
                    acc.insert(m.clone(), *s);
                }
            }
        }
    }
    let mut v: Vec<(Bytes, f64)> = acc.into_iter().collect();
    v.sort_by(|x, y| x.1.total_cmp(&y.1).then_with(|| x.0.cmp(&y.0)));
    Ok(v)
}

fn setop_store(ctx: &mut Ctx, argv: &[Bytes], op: Op, cmd: &str) {
    let a = match parse_setop(argv, 2, cmd, op, false, false) {
        Ok(a) => a,
        Err(e) => return ctx.out.error(&e),
    };
    match compute(ctx, argv, &a, op) {
        Err(()) => ctx.out.error(ERR_WRONGTYPE),
        Ok(v) => {
            let n = v.len();
            store_result(ctx, &argv[1], v);
            ctx.out.int(n as i64);
        }
    }
}

fn setop_reply(ctx: &mut Ctx, argv: &[Bytes], op: Op, cmd: &str) {
    let a = match parse_setop(argv, 1, cmd, op, true, false) {
        Ok(a) => a,
        Err(e) => return ctx.out.error(&e),
    };
    match compute(ctx, argv, &a, op) {
        Err(()) => ctx.out.error(ERR_WRONGTYPE),
        Ok(v) => put_pairs(ctx.out, &v, a.withscores),
    }
}

pub fn zunionstore(ctx: &mut Ctx, argv: &[Bytes]) {
    setop_store(ctx, argv, Op::Union, "zunionstore")
}
pub fn zinterstore(ctx: &mut Ctx, argv: &[Bytes]) {
    setop_store(ctx, argv, Op::Inter, "zinterstore")
}
pub fn zdiffstore(ctx: &mut Ctx, argv: &[Bytes]) {
    setop_store(ctx, argv, Op::Diff, "zdiffstore")
}
pub fn zunion(ctx: &mut Ctx, argv: &[Bytes]) {
    setop_reply(ctx, argv, Op::Union, "zunion")
}
pub fn zinter(ctx: &mut Ctx, argv: &[Bytes]) {
    setop_reply(ctx, argv, Op::Inter, "zinter")
}
pub fn zdiff(ctx: &mut Ctx, argv: &[Bytes]) {
    setop_reply(ctx, argv, Op::Diff, "zdiff")
}

/// ZINTERCARD numkeys key... [LIMIT n]
pub fn zintercard(ctx: &mut Ctx, argv: &[Bytes]) {
    let a = match parse_setop(argv, 1, "zintercard", Op::Inter, false, true) {
        Ok(a) => a,
        Err(e) => return ctx.out.error(&e),
    };
    match compute(ctx, argv, &a, Op::Inter) {
        Err(()) => ctx.out.error(ERR_WRONGTYPE),
        Ok(v) => {
            let n = v.len();
            ctx.out.int(match a.limit {
                Some(l) if l > 0 && l < n => l,
                _ => n,
            } as i64);
        }
    }
}

// ---- random / scan ----

/// ZRANDMEMBER key [count [WITHSCORES]]
pub fn zrandmember(ctx: &mut Ctx, argv: &[Bytes]) {
    let mut count = None;
    let mut withscores = false;
    if argv.len() > 2 {
        let Some(c) = parse_i64(&argv[2]) else {
            return ctx.out.error(ERR_NOT_INT);
        };
        if argv.len() > 4 {
            return ctx.out.error(ERR_SYNTAX);
        }
        if argv.len() == 4 {
            if !argv[3].eq_ignore_ascii_case(b"WITHSCORES") {
                return ctx.out.error(ERR_SYNTAX);
            }
            withscores = true;
        }
        if c.unsigned_abs() > (i64::MAX / 2) as u64 {
            return ctx.out.error("ERR value is out of range");
        }
        count = Some(c);
    }
    let z = match get_z(ctx.db, &argv[1]) {
        Err(()) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => {
            return if count.is_some() {
                ctx.out.array_len(0)
            } else {
                ctx.out.null()
            };
        }
        Ok(Some(z)) => z,
    };
    let len = z.len();
    let at = |r: usize| {
        let (m, s) = z.order().get_by_rank(r).expect("rank in range");
        (m.clone(), s)
    };
    let Some(c) = count else {
        let (m, _) = at((rand_u64() % len as u64) as usize);
        return ctx.out.bulk(&m);
    };
    let picked: Vec<(Bytes, f64)> = if c < 0 {
        (0..c.unsigned_abs())
            .map(|_| at((rand_u64() % len as u64) as usize))
            .collect()
    } else {
        let n = (c as usize).min(len);
        // Partial Fisher-Yates over rank indexes.
        let mut idx: Vec<usize> = (0..len).collect();
        for i in 0..n {
            let j = i + (rand_u64() % (len - i) as u64) as usize;
            idx.swap(i, j);
        }
        idx[..n].iter().map(|&r| at(r)).collect()
    };
    put_pairs(ctx.out, &picked, withscores);
}

/// ZSCAN key cursor [MATCH pattern] [COUNT count] [NOSCORES]
///
/// Every call returns the whole (filtered) set with cursor 0, which the SCAN contract allows.
pub fn zscan(ctx: &mut Ctx, argv: &[Bytes]) {
    if std::str::from_utf8(&argv[2])
        .ok()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<u64>().ok())
        .is_none()
    {
        return ctx.out.error("ERR invalid cursor");
    }
    let mut pat: Option<&[u8]> = None;
    let mut noscores = false;
    let mut i = 3;
    while i < argv.len() {
        let a = &argv[i];
        let has_arg = i + 1 < argv.len();
        if a.eq_ignore_ascii_case(b"COUNT") && has_arg {
            match parse_i64(&argv[i + 1]) {
                None => return ctx.out.error(ERR_NOT_INT),
                Some(n) if n < 1 => return ctx.out.error(ERR_SYNTAX),
                Some(_) => {}
            }
            i += 1;
        } else if a.eq_ignore_ascii_case(b"MATCH") && has_arg {
            pat = Some(&argv[i + 1][..]).filter(|p| *p != b"*");
            i += 1;
        } else if a.eq_ignore_ascii_case(b"NOSCORES") {
            noscores = true;
        } else {
            return ctx.out.error(ERR_SYNTAX);
        }
        i += 1;
    }
    let z = match get_z(ctx.db, &argv[1]) {
        Err(()) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(z) => z,
    };
    let items: Vec<(&Bytes, f64)> = z
        .into_iter()
        .flat_map(|z| z.iter())
        .filter(|(m, _)| pat.is_none_or(|p| glob_match(p, m)))
        .collect();
    ctx.out.array_len(2);
    ctx.out.bulk(b"0");
    ctx.out
        .array_len(items.len() * if noscores { 1 } else { 2 });
    for (m, s) in items {
        ctx.out.bulk(m);
        if !noscores {
            put_score(ctx.out, s);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn score_format() {
        assert_eq!(format_score(1.0), "1");
        assert_eq!(format_score(-3.0), "-3");
        assert_eq!(format_score(1.5), "1.5");
        assert_eq!(format_score(0.1), "0.1");
        assert_eq!(format_score(f64::INFINITY), "inf");
        assert_eq!(format_score(f64::NEG_INFINITY), "-inf");
        assert_eq!(format_score(1e21), "1e+21");
        assert_eq!(format_score(1.5e-7), "1.5e-7");
        assert_eq!(format_score(0.1 + 0.2), "0.30000000000000004");
    }

    #[test]
    fn index_range() {
        assert_eq!(norm_range(0, -1, 5), Some((0, 5)));
        assert_eq!(norm_range(-100, 100, 5), Some((0, 5)));
        assert_eq!(norm_range(3, 1, 5), None);
        assert_eq!(norm_range(5, 9, 5), None);
        assert_eq!(norm_range(-2, -1, 5), Some((3, 5)));
    }
}
