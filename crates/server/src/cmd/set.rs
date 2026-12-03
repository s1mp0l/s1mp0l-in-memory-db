//! Set commands. `SetRepr` is an `IntSet` while all members are canonical i64s (at most 512),
//! otherwise a `HashSet`; it only ever converts IntSet -> HashSet. An emptied set deletes its key.

use super::hash::rand_u64;
use super::{Ctx, ERR_NOT_INT, ERR_SYNTAX, ERR_WRONGTYPE, parse_i64};
use crate::db::{SetRepr, Value};
use crate::glob::glob_match;
use bytes::Bytes;
use ds::IntSet;
use resp::RespWrite;
use std::collections::HashSet;

/// Maximum number of members kept in the compact integer representation.
const MAX_INTSET_ENTRIES: usize = 512;

impl SetRepr {
    pub fn len(&self) -> usize {
        match self {
            SetRepr::Int(s) => s.len(),
            SetRepr::Hash(s) => s.len(),
        }
    }

    pub fn contains(&self, m: &[u8]) -> bool {
        match self {
            SetRepr::Int(s) => parse_i64(m).is_some_and(|v| s.contains(v)),
            SetRepr::Hash(s) => s.contains(m),
        }
    }

    fn convert_to_hash(&mut self) {
        if let SetRepr::Int(s) = self {
            let h = s.iter().map(|v| Bytes::from(v.to_string())).collect();
            *self = SetRepr::Hash(h);
        }
    }

    /// True if the member was newly added.
    pub fn insert(&mut self, m: Bytes) -> bool {
        if let SetRepr::Int(s) = self {
            match parse_i64(&m) {
                Some(v) if s.contains(v) => return false,
                Some(v) if s.len() < MAX_INTSET_ENTRIES => return s.insert(v),
                _ => self.convert_to_hash(),
            }
        }
        match self {
            SetRepr::Hash(h) => h.insert(m),
            SetRepr::Int(_) => unreachable!(),
        }
    }

    /// True if the member was present.
    pub fn remove(&mut self, m: &[u8]) -> bool {
        match self {
            SetRepr::Int(s) => parse_i64(m).is_some_and(|v| s.remove(v)),
            SetRepr::Hash(s) => s.remove(m),
        }
    }

    pub fn members(&self) -> Vec<Bytes> {
        match self {
            SetRepr::Int(s) => s.iter().map(|v| Bytes::from(v.to_string())).collect(),
            SetRepr::Hash(s) => s.iter().cloned().collect(),
        }
    }

    /// A uniformly random member; `None` when empty.
    fn random(&self) -> Option<Bytes> {
        match self {
            SetRepr::Int(s) => s.pick(rand_u64()).map(|v| Bytes::from(v.to_string())),
            SetRepr::Hash(s) => {
                let n = s.len();
                (n > 0)
                    .then(|| s.iter().nth((rand_u64() % n as u64) as usize).cloned())
                    .flatten()
            }
        }
    }

    fn from_members(items: impl IntoIterator<Item = Bytes>) -> SetRepr {
        let mut s = SetRepr::Int(IntSet::new());
        for m in items {
            s.insert(m);
        }
        s
    }
}

pub fn sadd(ctx: &mut Ctx, argv: &[Bytes]) {
    let Ok(s) = ctx.db.get_or_create::<SetRepr>(&argv[1]) else {
        return ctx.out.error(ERR_WRONGTYPE);
    };
    let added = argv[2..].iter().filter(|m| s.insert((*m).clone())).count();
    ctx.dirty += added as u64;
    ctx.out.int(added as i64);
}

pub fn srem(ctx: &mut Ctx, argv: &[Bytes]) {
    let key = &argv[1];
    let s = match ctx.db.get_typed_mut::<SetRepr>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.int(0),
        Ok(Some(s)) => s,
    };
    let n = argv[2..].iter().filter(|m| s.remove(m)).count();
    ctx.dirty += n as u64;
    ctx.db.drop_if_empty(key);
    ctx.out.int(n as i64);
}

pub fn sismember(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<SetRepr>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(s) => ctx.out.int(s.is_some_and(|s| s.contains(&argv[2])) as i64),
    }
}

pub fn smismember(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<SetRepr>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(s) => {
            ctx.out.array_len(argv.len() - 2);
            for m in &argv[2..] {
                ctx.out.int(s.is_some_and(|s| s.contains(m)) as i64);
            }
        }
    }
}

pub fn smembers(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<SetRepr>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(s) => {
            let m = s.map(SetRepr::members).unwrap_or_default();
            reply_members(ctx, &m);
        }
    }
}

fn reply_members(ctx: &mut Ctx, m: &[Bytes]) {
    ctx.out.array_len(m.len());
    for e in m {
        ctx.out.bulk(e);
    }
}

pub fn scard(ctx: &mut Ctx, argv: &[Bytes]) {
    match ctx.db.get_typed::<SetRepr>(&argv[1]) {
        Err(_) => ctx.out.error(ERR_WRONGTYPE),
        Ok(s) => ctx.out.int(s.map_or(0, SetRepr::len) as i64),
    }
}

/// Partial Fisher-Yates: moves `n` distinct random elements to the front and truncates.
fn sample_distinct(mut v: Vec<Bytes>, n: usize) -> Vec<Bytes> {
    let n = n.min(v.len());
    for i in 0..n {
        let j = i + (rand_u64() % (v.len() - i) as u64) as usize;
        v.swap(i, j);
    }
    v.truncate(n);
    v
}

/// SPOP key [count]
pub fn spop(ctx: &mut Ctx, argv: &[Bytes]) {
    let key = &argv[1];
    if argv.len() > 3 {
        return ctx.out.error(ERR_SYNTAX);
    }
    let count = if argv.len() == 3 {
        match parse_i64(&argv[2]) {
            None => return ctx.out.error(ERR_NOT_INT),
            Some(c) if c < 0 => {
                return ctx.out.error("ERR value is out of range, must be positive");
            }
            Some(c) => Some(c as usize),
        }
    } else {
        None
    };
    let s = match ctx.db.get_typed_mut::<SetRepr>(key) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => {
            return if count.is_some() {
                ctx.out.array_len(0)
            } else {
                ctx.out.null()
            };
        }
        Ok(Some(s)) => s,
    };
    let Some(count) = count else {
        let m = s.random().expect("non-empty set");
        s.remove(&m);
        ctx.dirty += 1;
        ctx.db.drop_if_empty(key);
        ctx.propagate(vec![Bytes::from_static(b"SREM"), key.clone(), m.clone()]);
        return ctx.out.bulk(&m);
    };
    let all = count >= s.len();
    let picked = if all {
        s.members()
    } else {
        let p = sample_distinct(s.members(), count);
        for m in &p {
            s.remove(m);
        }
        p
    };
    ctx.dirty += picked.len() as u64;
    if !picked.is_empty() {
        let mut cmd = vec![Bytes::from_static(b"SREM"), key.clone()];
        cmd.extend(picked.iter().cloned());
        ctx.propagate(cmd);
    }
    if all {
        ctx.db.remove(key);
    }
    reply_members(ctx, &picked);
}

/// SRANDMEMBER key [count]
pub fn srandmember(ctx: &mut Ctx, argv: &[Bytes]) {
    if argv.len() > 3 {
        return ctx.out.error(ERR_SYNTAX);
    }
    let count = if argv.len() == 3 {
        match parse_i64(&argv[2]) {
            None => return ctx.out.error(ERR_NOT_INT),
            Some(i64::MIN) => return ctx.out.error("ERR value is out of range"),
            Some(c) => Some(c),
        }
    } else {
        None
    };
    let s = match ctx.db.get_typed::<SetRepr>(&argv[1]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => {
            return if count.is_some() {
                ctx.out.array_len(0)
            } else {
                ctx.out.null()
            };
        }
        Ok(Some(s)) => s,
    };
    let Some(c) = count else {
        return ctx.out.bulk(&s.random().expect("non-empty set"));
    };
    if c >= 0 {
        let p = sample_distinct(s.members(), c as usize);
        return reply_members(ctx, &p);
    }
    // Negative count: |c| draws with repetition.
    let n = c.unsigned_abs() as usize;
    if n == 1 {
        let m = s.random().expect("non-empty set");
        ctx.out.array_len(1);
        return ctx.out.bulk(&m);
    }
    let all = s.members();
    ctx.out.array_len(n);
    for _ in 0..n {
        ctx.out.bulk(&all[(rand_u64() % all.len() as u64) as usize]);
    }
}

pub fn smove(ctx: &mut Ctx, argv: &[Bytes]) {
    let (src, dst, m) = (&argv[1], &argv[2], &argv[3]);
    let present = match ctx.db.get_typed::<SetRepr>(src) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(None) => return ctx.out.int(0),
        Ok(Some(s)) => s.contains(m),
    };
    if ctx.db.get_typed::<SetRepr>(dst).is_err() {
        return ctx.out.error(ERR_WRONGTYPE);
    }
    if src == dst {
        return ctx.out.int(present as i64);
    }
    if !present {
        return ctx.out.int(0);
    }
    if let Ok(Some(s)) = ctx.db.get_typed_mut::<SetRepr>(src) {
        s.remove(m);
    }
    ctx.db.drop_if_empty(src);
    let d = ctx.db.get_or_create::<SetRepr>(dst).expect("checked");
    d.insert(m.clone());
    ctx.dirty += 1;
    ctx.out.int(1);
}

/// Loads (a clone of) the set at `key`; `Err` means the WRONGTYPE reply was written.
fn load(ctx: &mut Ctx, key: &[u8]) -> Result<Option<SetRepr>, ()> {
    match ctx.db.get_typed::<SetRepr>(key) {
        Err(_) => {
            ctx.out.error(ERR_WRONGTYPE);
            Err(())
        }
        Ok(s) => Ok(s.cloned()),
    }
}

/// Intersection of the sets at `keys`, stopping after `limit` members (0 = no limit).
/// Every key is type-checked first; a missing key then yields an empty result.
fn intersect(ctx: &mut Ctx, keys: &[Bytes], limit: usize) -> Result<Vec<Bytes>, ()> {
    let mut sets = Vec::with_capacity(keys.len());
    for k in keys {
        sets.push(load(ctx, k)?);
    }
    let Some(mut sets) = sets.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(Vec::new());
    };
    sets.sort_by_key(SetRepr::len);
    let mut out = Vec::new();
    for m in sets[0].members() {
        if sets[1..].iter().all(|s| s.contains(&m)) {
            out.push(m);
            if limit != 0 && out.len() >= limit {
                break;
            }
        }
    }
    Ok(out)
}

/// Union, or difference of the first set minus the others. Missing keys are empty sets.
fn union_diff(ctx: &mut Ctx, keys: &[Bytes], diff: bool) -> Result<Vec<Bytes>, ()> {
    let mut sets = Vec::with_capacity(keys.len());
    for k in keys {
        sets.push(load(ctx, k)?);
    }
    if diff {
        let Some(base) = sets[0].take() else {
            return Ok(Vec::new());
        };
        let others: Vec<SetRepr> = sets.into_iter().flatten().collect();
        Ok(base
            .members()
            .into_iter()
            .filter(|m| !others.iter().any(|s| s.contains(m)))
            .collect())
    } else {
        let mut all: HashSet<Bytes> = HashSet::new();
        for s in sets.into_iter().flatten() {
            all.extend(s.members());
        }
        Ok(all.into_iter().collect())
    }
}

fn store(ctx: &mut Ctx, dst: &[u8], res: Vec<Bytes>) {
    if res.is_empty() {
        if ctx.db.remove(dst).is_some() {
            ctx.dirty += 1;
        }
        return ctx.out.int(0);
    }
    let n = res.len();
    ctx.db.set(dst, Value::Set(SetRepr::from_members(res)));
    ctx.dirty += n as u64;
    ctx.out.int(n as i64);
}

pub fn sinter(ctx: &mut Ctx, argv: &[Bytes]) {
    if let Ok(r) = intersect(ctx, &argv[1..], 0) {
        reply_members(ctx, &r);
    }
}

pub fn sunion(ctx: &mut Ctx, argv: &[Bytes]) {
    if let Ok(r) = union_diff(ctx, &argv[1..], false) {
        reply_members(ctx, &r);
    }
}

pub fn sdiff(ctx: &mut Ctx, argv: &[Bytes]) {
    if let Ok(r) = union_diff(ctx, &argv[1..], true) {
        reply_members(ctx, &r);
    }
}

pub fn sinterstore(ctx: &mut Ctx, argv: &[Bytes]) {
    if let Ok(r) = intersect(ctx, &argv[2..], 0) {
        store(ctx, &argv[1], r);
    }
}

pub fn sunionstore(ctx: &mut Ctx, argv: &[Bytes]) {
    if let Ok(r) = union_diff(ctx, &argv[2..], false) {
        store(ctx, &argv[1], r);
    }
}

pub fn sdiffstore(ctx: &mut Ctx, argv: &[Bytes]) {
    if let Ok(r) = union_diff(ctx, &argv[2..], true) {
        store(ctx, &argv[1], r);
    }
}

/// SINTERCARD numkeys key [key ...] [LIMIT limit]
pub fn sintercard(ctx: &mut Ctx, argv: &[Bytes]) {
    let numkeys = match parse_i64(&argv[1]) {
        Some(n) if n >= 1 => n as usize,
        _ => return ctx.out.error("ERR numkeys should be greater than 0"),
    };
    if numkeys > argv.len() - 2 {
        return ctx
            .out
            .error("ERR Number of keys can't be greater than number of args");
    }
    let mut limit = 0usize;
    let mut i = 2 + numkeys;
    while i < argv.len() {
        if argv[i].eq_ignore_ascii_case(b"LIMIT") && i + 1 < argv.len() {
            match parse_i64(&argv[i + 1]) {
                Some(l) if l >= 0 => limit = l as usize,
                _ => return ctx.out.error("ERR LIMIT can't be negative"),
            }
            i += 2;
        } else {
            return ctx.out.error(ERR_SYNTAX);
        }
    }
    if let Ok(r) = intersect(ctx, &argv[2..2 + numkeys], limit) {
        ctx.out.int(r.len() as i64);
    }
}

/// SSCAN key cursor [MATCH pattern] [COUNT count]
///
/// Every call returns the whole (filtered) set with cursor 0, which the SCAN contract allows.
pub fn sscan(ctx: &mut Ctx, argv: &[Bytes]) {
    if std::str::from_utf8(&argv[2])
        .ok()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<u64>().ok())
        .is_none()
    {
        return ctx.out.error("ERR invalid cursor");
    }
    let mut pat: Option<&[u8]> = None;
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
        } else if a.eq_ignore_ascii_case(b"MATCH") && has_arg {
            pat = Some(&argv[i + 1][..]).filter(|p| *p != b"*");
        } else {
            return ctx.out.error(ERR_SYNTAX);
        }
        i += 2;
    }
    let items: Vec<Bytes> = match ctx.db.get_typed::<SetRepr>(&argv[1]) {
        Err(_) => return ctx.out.error(ERR_WRONGTYPE),
        Ok(s) => s
            .map(SetRepr::members)
            .unwrap_or_default()
            .into_iter()
            .filter(|m| pat.is_none_or(|p| glob_match(p, m)))
            .collect(),
    };
    ctx.out.array_len(2);
    ctx.out.bulk(b"0");
    reply_members(ctx, &items);
}
