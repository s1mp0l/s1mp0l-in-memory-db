//! List commands (non-blocking). Lists are `VecDeque<Bytes>`; an emptied list deletes its key.

use super::{
    Ctx, ERR_NOT_INT, ERR_SYNTAX, ERR_WRONGTYPE, normalize_index, normalize_range, parse_i64,
};
use crate::db::BlockKind;
use bytes::Bytes;
use resp::RespWrite;
use std::collections::VecDeque;

type List = VecDeque<Bytes>;

#[derive(Clone, Copy, PartialEq)]
enum End {
    Head,
    Tail,
}

fn push_generic(ctx: &mut Ctx, argv: &[Bytes], end: End, only_existing: bool) {
    let key = &argv[1];
    if only_existing {
        match ctx.db.get_typed::<List>(key) {
            Err(_) => return ctx.out.error(ERR_WRONGTYPE),
            Ok(None) => return ctx.out.int(0),
            Ok(Some(_)) => {}
        }
    }
    let Ok(list) = ctx.db.get_or_create::<List>(key) else {
        return ctx.out.error(ERR_WRONGTYPE);
    };
    for e in &argv[2..] {
        match end {
            End::Head => list.push_front(e.clone()),
            End::Tail => list.push_back(e.clone()),
        }
    }
    let n = list.len();
    ctx.dirty += (argv.len() - 2) as u64;
    ctx.out.int(n as i64);
}

pub fn lpush(ctx: &mut Ctx, argv: &[Bytes]) {
    push_generic(ctx, argv, End::Head, false)
}
pub fn rpush(ctx: &mut Ctx, argv: &[Bytes]) {
    push_generic(ctx, argv, End::Tail, false)
}
pub fn lpushx(ctx: &mut Ctx, argv: &[Bytes]) {
    push_generic(ctx, argv, End::Head, true)
}
pub fn rpushx(ctx: &mut Ctx, argv: &[Bytes]) {
    push_generic(ctx, argv, End::Tail, true)
}

fn pop_one(list: &mut List, end: End) -> Option<Bytes> {
    match end {
        End::Head => list.pop_front(),
        End::Tail => list.pop_back(),
    }
}

fn pop_generic(ctx: &mut Ctx, argv: &[Bytes], end: End) {
    if argv.len() > 3 {
        return super::wrong_args(ctx.out, std::str::from_utf8(&argv[0]).unwrap_or("pop"));
    }
    let count = match argv.get(2) {
        None => None,
        Some(c) => match parse_i64(c) {
            None => return ctx.out.error(ERR_NOT_INT),
            Some(n) if n < 0 => {
                return ctx.out.error("ERR value is out of range, must be positive");
            }
            Some(n) => Some(n as usize),
        },
    };
    let key = &argv[1];
    let list = match ctx.db.get_typed_mut::<List>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => {
            return if count.is_some() {
                ctx.out.null_array()
            } else {
                ctx.out.null()
            };
        }
        Ok(Some(l)) => l,
    };
    match count {
        None => {
            let e = pop_one(list, end).expect("lists are never empty");
            ctx.out.bulk(&e);
            ctx.dirty += 1;
        }
        Some(c) => {
            let n = c.min(list.len());
            ctx.out.array_len(n);
            for _ in 0..n {
                let e = pop_one(list, end).expect("n <= len");
                ctx.out.bulk(&e);
            }
            ctx.dirty += n as u64;
        }
    }
    ctx.db.drop_if_empty(key);
}

pub fn lpop(ctx: &mut Ctx, argv: &[Bytes]) {
    pop_generic(ctx, argv, End::Head)
}
pub fn rpop(ctx: &mut Ctx, argv: &[Bytes]) {
    pop_generic(ctx, argv, End::Tail)
}

pub fn llen(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<List>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(l) => ctx.out.int(l.map_or(0, |l| l.len()) as i64),
    }
}

pub fn lrange(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(start), Some(end)) = (parse_i64(&argv[2]), parse_i64(&argv[3])) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    match ctx.db.get_typed::<List>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => ctx.out.array_len(0),
        Ok(Some(l)) => match normalize_range(start, end, l.len()) {
            None => ctx.out.array_len(0),
            Some(r) => {
                ctx.out.array_len(r.len());
                for e in l.range(r) {
                    ctx.out.bulk(e);
                }
            }
        },
    }
}

pub fn lindex(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(idx) = parse_i64(&argv[2]) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    match ctx.db.get_typed::<List>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => ctx.out.null(),
        Ok(Some(l)) => match normalize_index(idx, l.len()) {
            Some(i) => ctx.out.bulk(&l[i]),
            None => ctx.out.null(),
        },
    }
}

pub fn lset(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(idx) = parse_i64(&argv[2]) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    match ctx.db.get_typed_mut::<List>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => ctx.out.error(super::ERR_NO_KEY),
        Ok(Some(l)) => match normalize_index(idx, l.len()) {
            None => ctx.out.error("ERR index out of range"),
            Some(i) => {
                l[i] = argv[3].clone();
                ctx.dirty += 1;
                ctx.out.simple("OK");
            }
        },
    }
}

/// LREM key count element
pub fn lrem(ctx: &mut Ctx, argv: &[Bytes]) {
    let Some(count) = parse_i64(&argv[2]) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    let key = &argv[1];
    let l = match ctx.db.get_typed_mut::<List>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.int(0),
        Ok(Some(l)) => l,
    };
    let limit = if count == 0 {
        usize::MAX
    } else {
        count.unsigned_abs() as usize
    };
    let mut removed = 0usize;
    if count >= 0 {
        // Head to tail: one compacting pass.
        let old = std::mem::take(l);
        for e in old {
            if removed < limit && e == argv[3] {
                removed += 1;
            } else {
                l.push_back(e);
            }
        }
    } else {
        // Tail to head.
        let old = std::mem::take(l);
        for e in old.into_iter().rev() {
            if removed < limit && e == argv[3] {
                removed += 1;
            } else {
                l.push_front(e);
            }
        }
    }
    ctx.dirty += removed as u64;
    ctx.db.drop_if_empty(key);
    ctx.out.int(removed as i64);
}

pub fn ltrim(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(start), Some(end)) = (parse_i64(&argv[2]), parse_i64(&argv[3])) else {
        return ctx.out.error(ERR_NOT_INT);
    };
    let key = &argv[1];
    match ctx.db.get_typed_mut::<List>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.simple("OK"),
        Ok(Some(l)) => {
            match normalize_range(start, end, l.len()) {
                None => l.clear(),
                Some(r) => {
                    l.truncate(r.end);
                    l.drain(..r.start);
                }
            }
            ctx.dirty += 1;
        }
    }
    ctx.db.drop_if_empty(key);
    ctx.out.simple("OK");
}

pub fn linsert(ctx: &mut Ctx, argv: &[Bytes]) {
    let after = if argv[2].eq_ignore_ascii_case(b"AFTER") {
        true
    } else if argv[2].eq_ignore_ascii_case(b"BEFORE") {
        false
    } else {
        return ctx.out.error(ERR_SYNTAX);
    };
    match ctx.db.get_typed_mut::<List>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => ctx.out.int(0),
        Ok(Some(l)) => match l.iter().position(|e| *e == argv[3]) {
            None => ctx.out.int(-1),
            Some(p) => {
                l.insert(p + after as usize, argv[4].clone());
                let n = l.len();
                ctx.dirty += 1;
                ctx.out.int(n as i64);
            }
        },
    }
}

fn parse_end(arg: &[u8]) -> Option<End> {
    if arg.eq_ignore_ascii_case(b"LEFT") {
        Some(End::Head)
    } else if arg.eq_ignore_ascii_case(b"RIGHT") {
        Some(End::Tail)
    } else {
        None
    }
}

fn move_generic(ctx: &mut Ctx, src: &Bytes, dst: &Bytes, from: End, to: End) {
    match ctx.db.get_typed::<List>(src) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.null(),
        Ok(Some(_)) => {}
    }
    if ctx.db.get_typed::<List>(dst).is_err() {
        return ctx.out.error(ERR_WRONGTYPE);
    }
    let l = ctx
        .db
        .get_typed_mut::<List>(src)
        .ok()
        .flatten()
        .expect("checked above");
    let e = pop_one(l, from).expect("lists are never empty");
    // Source may be the destination: it is momentarily empty, so create-or-extend below
    // works because we only drop empties after the push.
    let dl = ctx.db.get_or_create::<List>(dst).expect("checked above");
    match to {
        End::Head => dl.push_front(e.clone()),
        End::Tail => dl.push_back(e.clone()),
    }
    if src != dst {
        ctx.db.drop_if_empty(src);
    }
    ctx.dirty += 1;
    ctx.out.bulk(&e);
}

pub fn lmove(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(from), Some(to)) = (parse_end(&argv[3]), parse_end(&argv[4])) else {
        return ctx.out.error(ERR_SYNTAX);
    };
    move_generic(ctx, &argv[1], &argv[2], from, to)
}

pub fn rpoplpush(ctx: &mut Ctx, argv: &[Bytes]) {
    move_generic(ctx, &argv[1], &argv[2], End::Tail, End::Head)
}

fn end_pop_name(end: End) -> &'static [u8] {
    match end {
        End::Head => b"LPOP",
        End::Tail => b"RPOP",
    }
}

fn end_name(end: End) -> &'static [u8] {
    match end {
        End::Head => b"LEFT",
        End::Tail => b"RIGHT",
    }
}

/// BLPOP / BRPOP key [key ...] timeout: pop from the first non-empty list, else block.
/// Served pops go to the AOF as LPOP / RPOP.
fn bpop_generic(ctx: &mut Ctx, argv: &[Bytes], end: End) {
    let deadline = match super::parse_timeout(&argv[argv.len() - 1], ctx.db.now()) {
        Ok(d) => d,
        Err(e) => return ctx.out.error(e),
    };
    let keys = &argv[1..argv.len() - 1];
    for key in keys {
        let l = match ctx.db.get_typed_mut::<List>(key) {
            Err(_) => return ctx.out.error(ERR_WRONGTYPE),
            Ok(None) => continue,
            Ok(Some(l)) => l,
        };
        let e = pop_one(l, end).expect("lists are never empty");
        ctx.db.drop_if_empty(key);
        ctx.dirty += 1;
        ctx.out.array_len(2);
        ctx.out.bulk(key);
        ctx.out.bulk(&e);
        ctx.propagate(vec![Bytes::from_static(end_pop_name(end)), key.clone()]);
        return;
    }
    if ctx.client.deny_blocking {
        return ctx.out.null_array();
    }
    ctx.block(keys, deadline, BlockKind::List, argv, false);
}

pub fn blpop(ctx: &mut Ctx, argv: &[Bytes]) {
    bpop_generic(ctx, argv, End::Head)
}
pub fn brpop(ctx: &mut Ctx, argv: &[Bytes]) {
    bpop_generic(ctx, argv, End::Tail)
}

/// BLMOVE / BRPOPLPUSH: move at once if the source has elements, else block on the source.
/// The destination type is only checked when an element is moved. Logged as LMOVE.
fn bmove_generic(ctx: &mut Ctx, argv: &[Bytes], from: End, to: End, timeout: &[u8]) {
    let deadline = match super::parse_timeout(timeout, ctx.db.now()) {
        Ok(d) => d,
        Err(e) => return ctx.out.error(e),
    };
    let (src, dst) = (&argv[1], &argv[2]);
    match ctx.db.get_typed::<List>(src) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(Some(_)) => {
            move_generic(ctx, src, dst, from, to);
            if ctx.dirty > 0 {
                ctx.propagate(vec![
                    Bytes::from_static(b"LMOVE"),
                    src.clone(),
                    dst.clone(),
                    Bytes::from_static(end_name(from)),
                    Bytes::from_static(end_name(to)),
                ]);
            }
        }
        Ok(None) if ctx.client.deny_blocking => ctx.out.null(),
        Ok(None) => ctx.block(
            std::slice::from_ref(src),
            deadline,
            BlockKind::List,
            argv,
            true,
        ),
    }
}

/// BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout
pub fn blmove(ctx: &mut Ctx, argv: &[Bytes]) {
    let (Some(from), Some(to)) = (parse_end(&argv[3]), parse_end(&argv[4])) else {
        return ctx.out.error(ERR_SYNTAX);
    };
    bmove_generic(ctx, argv, from, to, &argv[5])
}

/// BRPOPLPUSH source destination timeout
pub fn brpoplpush(ctx: &mut Ctx, argv: &[Bytes]) {
    bmove_generic(ctx, argv, End::Tail, End::Head, &argv[3])
}

/// LPOS key element [RANK rank] [COUNT num] [MAXLEN len]
pub fn lpos(ctx: &mut Ctx, argv: &[Bytes]) {
    let (mut rank, mut count, mut maxlen) = (1i64, None::<i64>, 0i64);
    let mut i = 3;
    while i < argv.len() {
        let a = &argv[i];
        let Some(v) = argv.get(i + 1) else {
            return ctx.out.error(ERR_SYNTAX);
        };
        let Some(n) = parse_i64(v) else {
            if a.eq_ignore_ascii_case(b"RANK")
                || a.eq_ignore_ascii_case(b"COUNT")
                || a.eq_ignore_ascii_case(b"MAXLEN")
            {
                return ctx.out.error(ERR_NOT_INT);
            }
            return ctx.out.error(ERR_SYNTAX);
        };
        if a.eq_ignore_ascii_case(b"RANK") {
            if n == 0 {
                return ctx.out.error(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list",
                );
            }
            if n == i64::MIN {
                return ctx.out.error("ERR value is out of range");
            }
            rank = n;
        } else if a.eq_ignore_ascii_case(b"COUNT") {
            if n < 0 {
                return ctx.out.error("ERR COUNT can't be negative");
            }
            count = Some(n);
        } else if a.eq_ignore_ascii_case(b"MAXLEN") {
            if n < 0 {
                return ctx.out.error("ERR MAXLEN can't be negative");
            }
            maxlen = n;
        } else {
            return ctx.out.error(ERR_SYNTAX);
        }
        i += 2;
    }
    let l = match ctx.db.get_typed::<List>(&argv[1]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => {
            return if count.is_some() {
                ctx.out.array_len(0)
            } else {
                ctx.out.null()
            };
        }
        Ok(Some(l)) => l,
    };
    let want = match count {
        None => 1,
        Some(0) => usize::MAX,
        Some(c) => c as usize,
    };
    let len = l.len();
    let limit = if maxlen == 0 {
        len
    } else {
        (maxlen as usize).min(len)
    };
    let mut skip = rank.unsigned_abs() - 1;
    let mut found: Vec<usize> = Vec::new();
    for step in 0..limit {
        let idx = if rank > 0 { step } else { len - 1 - step };
        if l[idx] == argv[2] {
            if skip > 0 {
                skip -= 1;
                continue;
            }
            found.push(idx);
            if found.len() >= want {
                break;
            }
        }
    }
    if count.is_some() {
        ctx.out.array_len(found.len());
        for p in found {
            ctx.out.int(p as i64);
        }
    } else {
        match found.first() {
            Some(&p) => ctx.out.int(p as i64),
            None => ctx.out.null(),
        }
    }
}

/// LMPOP numkeys key [key ...] <LEFT | RIGHT> [COUNT count]
pub fn lmpop(ctx: &mut Ctx, argv: &[Bytes]) {
    mpop_generic(ctx, argv, 1, None)
}

/// BLMPOP timeout numkeys key [key ...] <LEFT | RIGHT> [COUNT count]
pub fn blmpop(ctx: &mut Ctx, argv: &[Bytes]) {
    mpop_generic(ctx, argv, 2, Some(&argv[1]))
}

/// LMPOP / BLMPOP: `nk` is the index of numkeys; `timeout` is set for the blocking form.
fn mpop_generic(ctx: &mut Ctx, argv: &[Bytes], nk: usize, timeout: Option<&Bytes>) {
    const BAD_NUMKEYS: &str = "ERR numkeys should be greater than 0";
    let numkeys = match parse_i64(&argv[nk]) {
        Some(n) if n >= 1 => n as usize,
        _ => return ctx.out.error(BAD_NUMKEYS),
    };
    let dir_idx = nk + 1 + numkeys;
    if dir_idx >= argv.len() {
        return ctx.out.error(ERR_SYNTAX);
    }
    let Some(end) = parse_end(&argv[dir_idx]) else {
        return ctx.out.error(ERR_SYNTAX);
    };
    let mut count = 1usize;
    match &argv[dir_idx + 1..] {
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
    let keys = &argv[nk + 1..dir_idx];
    for key in keys {
        let l = match ctx.db.get_typed_mut::<List>(key) {
            Err(_) => return ctx.out.error(ERR_WRONGTYPE),
            Ok(None) => continue,
            Ok(Some(l)) => l,
        };
        let n = count.min(l.len());
        let popped: Vec<Bytes> = (0..n).filter_map(|_| pop_one(l, end)).collect();
        ctx.dirty += n as u64;
        ctx.db.drop_if_empty(key);
        ctx.out.array_len(2);
        ctx.out.bulk(key);
        ctx.out.array_len(popped.len());
        for e in &popped {
            ctx.out.bulk(e);
        }
        if timeout.is_some() {
            ctx.propagate(vec![
                Bytes::from_static(end_pop_name(end)),
                key.clone(),
                Bytes::from(n.to_string()),
            ]);
        }
        return;
    }
    if timeout.is_none() || ctx.client.deny_blocking {
        return ctx.out.null_array();
    }
    ctx.block(keys, deadline, BlockKind::List, argv, false);
}
