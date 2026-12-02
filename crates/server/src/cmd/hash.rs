//! Hash commands. Hashes are `HashMap<Bytes, Bytes>`; an emptied hash deletes its key.

use super::string::{format_float, parse_float};
use super::{Ctx, ERR_NOT_FLOAT, ERR_NOT_INT, ERR_SYNTAX, ERR_WRONGTYPE, parse_i64, wrong_args};
use crate::glob::glob_match;
use bytes::Bytes;
use resp::RespWrite;
use std::collections::HashMap;

type Hash = HashMap<Bytes, Bytes>;

fn set_generic(ctx: &mut Ctx, argv: &[Bytes], reply_ok: bool) {
    if !argv.len().is_multiple_of(2) {
        return wrong_args(ctx.out, std::str::from_utf8(&argv[0]).unwrap_or("hset"));
    }
    let Ok(h) = ctx.db.get_or_create::<Hash>(&argv[1]) else {
        return ctx.out.error(ERR_WRONGTYPE);
    };
    let mut added = 0;
    for kv in argv[2..].as_chunks::<2>().0 {
        if h.insert(kv[0].clone(), kv[1].clone()).is_none() {
            added += 1;
        }
    }
    ctx.dirty += ((argv.len() - 2) / 2) as u64;
    if reply_ok {
        ctx.out.simple("OK");
    } else {
        ctx.out.int(added);
    }
}

pub fn hset(ctx: &mut Ctx, argv: &[Bytes]) {
    set_generic(ctx, argv, false)
}

pub fn hmset(ctx: &mut Ctx, argv: &[Bytes]) {
    set_generic(ctx, argv, true)
}

pub fn hsetnx(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(Some(h)) if h.contains_key(&argv[2]) => return ctx.out.int(0),
        Ok(_) => {}
    }
    let h = ctx.db.get_or_create::<Hash>(&argv[1]).expect("checked");
    h.insert(argv[2].clone(), argv[3].clone());
    ctx.dirty += 1;
    ctx.out.int(1);
}

pub fn hget(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(h) => match h.and_then(|h| h.get(&argv[2])) {
            Some(v) => ctx.out.bulk(v),
            None => ctx.out.null(),
        },
    }
}

pub fn hmget(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(h) => {
            ctx.out.array_len(argv.len() - 2);
            for f in &argv[2..] {
                match h.and_then(|h| h.get(f)) {
                    Some(v) => ctx.out.bulk(v),
                    None => ctx.out.null(),
                }
            }
        }
    }
}

pub fn hdel(ctx: &mut Ctx, argv: &[Bytes]) {
    let key = &argv[1];
    let h = match ctx.db.get_typed_mut::<Hash>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.int(0),
        Ok(Some(h)) => h,
    };
    let n = argv[2..].iter().filter(|f| h.remove(*f).is_some()).count();
    ctx.dirty += n as u64;
    ctx.db.drop_if_empty(key);
    ctx.out.int(n as i64);
}

fn dump(ctx: &mut Ctx, key: &[u8], keys: bool, vals: bool) {
    match ctx.db.get_typed::<Hash>(key) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => ctx.out.array_len(0),
        Ok(Some(h)) => {
            ctx.out.array_len(h.len() * (keys as usize + vals as usize));
            for (k, v) in h {
                if keys {
                    ctx.out.bulk(k);
                }
                if vals {
                    ctx.out.bulk(v);
                }
            }
        }
    }
}

pub fn hgetall(ctx: &mut Ctx, argv: &[Bytes]) {
    dump(ctx, &argv[1], true, true)
}
pub fn hkeys(ctx: &mut Ctx, argv: &[Bytes]) {
    dump(ctx, &argv[1], true, false)
}
pub fn hvals(ctx: &mut Ctx, argv: &[Bytes]) {
    dump(ctx, &argv[1], false, true)
}

pub fn hexists(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(h) => ctx
            .out
            .int(h.is_some_and(|h| h.contains_key(&argv[2])) as i64),
    }
}

pub fn hlen(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(h) => ctx.out.int(h.map_or(0, |h| h.len()) as i64),
    }
}

pub fn hstrlen(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(h) => ctx
            .out
            .int(h.and_then(|h| h.get(&argv[2])).map_or(0, |v| v.len()) as i64),
    }
}

pub fn hincrby(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(incr) = parse_i64(&argv[3]) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    let cur = match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(h) => match h.and_then(|h| h.get(&argv[2])) {
            None => 0,
            Some(v) => match parse_i64(v) {
                Some(n) => n,
                None => return ctx.out.error("ERR hash value is not an integer"),
            },
        },
    };
    let Some(new) = cur.checked_add(incr) else {
        return ctx.out.error("ERR increment or decrement would overflow");
    };
    let h = ctx.db.get_or_create::<Hash>(&argv[1]).expect("checked");
    h.insert(argv[2].clone(), Bytes::from(new.to_string()));
    ctx.dirty += 1;
    ctx.out.int(new);
}

pub fn hincrbyfloat(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(incr) = parse_float(&argv[3]) else {
        return ctx.out.error(ERR_NOT_FLOAT);
    };
    if !incr.is_finite() {
        return ctx.out.error("ERR value is NaN or Infinity");
    }
    let cur = match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(h) => match h.and_then(|h| h.get(&argv[2])) {
            None => 0.0,
            Some(v) => match parse_float(v) {
                Some(f) => f,
                None => return ctx.out.error("ERR hash value is not a float"),
            },
        },
    };
    let new = cur + incr;
    if !new.is_finite() {
        return ctx.out.error("ERR increment would produce NaN or Infinity");
    }
    let s = Bytes::from(format_float(new));
    ctx.out.bulk(&s);
    let h = ctx.db.get_or_create::<Hash>(&argv[1]).expect("checked");
    h.insert(argv[2].clone(), s.clone());
    ctx.dirty += 1;
    ctx.propagate(super::argv_of(&[b"HSET", &argv[1], &argv[2], &s]));
}

/// Small xorshift generator seeded from the clock; good enough for random sampling.
pub(super) fn rand_u64() -> u64 {
    use std::cell::Cell;
    thread_local! { static S: Cell<u64> = const { Cell::new(0) }; }
    S.with(|s| {
        let mut x = s.get();
        if x == 0 {
            let t = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1, |d| d.as_nanos() as u64);
            x = t | 1;
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        s.set(x);
        x
    })
}

/// HRANDFIELD key [count [WITHVALUES]]
pub fn hrandfield(ctx: &mut Ctx, argv: &[Bytes]) {
    let mut count = None;
    let mut withvalues = false;
    if argv.len() > 2 {
        let Some(c) = parse_i64(&argv[2]) else {
            return ctx.out.error(ERR_NOT_INT);
        };
        if argv.len() > 4 {
            return ctx.out.error(ERR_SYNTAX);
        }
        if argv.len() == 4 {
            if !argv[3].eq_ignore_ascii_case(b"WITHVALUES") {
                return ctx.out.error(ERR_SYNTAX);
            }
            withvalues = true;
        }
        if c.unsigned_abs() > (i64::MAX / 2) as u64 {
            return ctx.out.error("ERR value is out of range");
        }
        count = Some(c);
    }
    let h = match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => {
            return if count.is_some() {
                ctx.out.array_len(0)
            } else {
                ctx.out.null()
            };
        }
        Ok(Some(h)) => h,
    };
    let entries: Vec<(&Bytes, &Bytes)> = h.iter().collect();
    let Some(c) = count else {
        let (k, _) = entries[(rand_u64() % entries.len() as u64) as usize];
        return ctx.out.bulk(k);
    };
    let picked: Vec<(&Bytes, &Bytes)> = if c < 0 {
        // Repeats allowed.
        (0..c.unsigned_abs())
            .map(|_| entries[(rand_u64() % entries.len() as u64) as usize])
            .collect()
    } else {
        // Distinct: partial Fisher-Yates.
        let mut e = entries;
        let n = (c as usize).min(e.len());
        for i in 0..n {
            let j = i + (rand_u64() % (e.len() - i) as u64) as usize;
            e.swap(i, j);
        }
        e.truncate(n);
        e
    };
    ctx.out
        .array_len(picked.len() * if withvalues { 2 } else { 1 });
    for (k, v) in picked {
        ctx.out.bulk(k);
        if withvalues {
            ctx.out.bulk(v);
        }
    }
}

/// HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]
///
/// Every call returns the whole (filtered) hash with cursor 0, which the SCAN contract allows.
pub fn hscan(ctx: &mut Ctx, argv: &[Bytes]) {
    if std::str::from_utf8(&argv[2])
        .ok()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<u64>().ok())
        .is_none()
    {
        return ctx.out.error("ERR invalid cursor");
    }
    let mut pat: Option<&[u8]> = None;
    let mut novalues = false;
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
        } else if a.eq_ignore_ascii_case(b"NOVALUES") {
            novalues = true;
        } else {
            return ctx.out.error(ERR_SYNTAX);
        }
        i += 1;
    }
    let h = match ctx.db.get_typed::<Hash>(&argv[1]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(h) => h,
    };
    let items: Vec<(&Bytes, &Bytes)> = h
        .into_iter()
        .flatten()
        .filter(|(k, _)| pat.is_none_or(|p| glob_match(p, k)))
        .collect();
    ctx.out.array_len(2);
    ctx.out.bulk(b"0");
    ctx.out
        .array_len(items.len() * if novalues { 1 } else { 2 });
    for (k, v) in items {
        ctx.out.bulk(k);
        if !novalues {
            ctx.out.bulk(v);
        }
    }
}
