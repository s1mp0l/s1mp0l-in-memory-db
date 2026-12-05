//! `SSCAN`, `HSCAN`, `ZSCAN` (stage 11).
//!
//! A collection in its compact encoding (`encoding::is_compact`: listpack / intset, at most 128
//! elements by default) is returned whole with cursor 0, like Redis does. A bigger one is walked
//! in the order of a fixed 64-bit hash of its elements: the cursor is the smallest hash not
//! returned yet, and a call returns the elements whose hash lies in `[cursor, t]`, with `t`
//! chosen so that about COUNT elements come back. The order does not depend on the table
//! layout, so an element present during the whole walk is returned exactly once, even if the
//! collection grows or shrinks in between. Unlike Redis (O(COUNT) per call) each call hashes the
//! whole collection, so a page holds at least 1/256 of it to bound a full walk to ~256 passes.

use super::keys::scan_reply;
use super::{Ctx, ERR_NOT_INT, ERR_SYNTAX, ERR_WRONGTYPE, parse_i64};
use crate::db::{SetRepr, Value};
use crate::encoding;
use crate::glob::glob_match;
use bytes::Bytes;
use resp::RespWrite;
use std::collections::BinaryHeap;

/// A page never holds less than this fraction of the collection (see the module docs).
const MIN_PAGE_DIVISOR: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Set,
    Hash,
    ZSet,
}

struct Args<'a> {
    cursor: u64,
    count: usize,
    pat: Option<&'a [u8]>,
    /// NOVALUES (HSCAN) / NOSCORES (ZSCAN).
    no_values: bool,
}

fn parse(argv: &[Bytes], kind: Kind) -> Result<Args<'_>, &'static str> {
    let cursor = std::str::from_utf8(&argv[2])
        .ok()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or("ERR invalid cursor")?;
    let flag: &[u8] = match kind {
        Kind::Set => b"",
        Kind::Hash => b"NOVALUES",
        Kind::ZSet => b"NOSCORES",
    };
    let mut a = Args {
        cursor,
        count: 10,
        pat: None,
        no_values: false,
    };
    let mut i = 3;
    while i < argv.len() {
        let arg = &argv[i];
        let has_arg = i + 1 < argv.len();
        if arg.eq_ignore_ascii_case(b"COUNT") && has_arg {
            match parse_i64(&argv[i + 1]) {
                None => return Err(ERR_NOT_INT),
                Some(n) if n < 1 => return Err(ERR_SYNTAX),
                Some(n) => a.count = n as usize,
            }
            i += 1;
        } else if arg.eq_ignore_ascii_case(b"MATCH") && has_arg {
            a.pat = Some(&argv[i + 1][..]).filter(|p| *p != b"*");
            i += 1;
        } else if !flag.is_empty() && arg.eq_ignore_ascii_case(flag) {
            a.no_values = true;
        } else {
            return Err(ERR_SYNTAX);
        }
        i += 1;
    }
    Ok(a)
}

/// Position of an element in the walk order.
pub fn scan_hash(member: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(member, 0x5ca9)
}

/// One page of the hash-ordered walk over `items` from `cursor`: the next cursor (0 = done)
/// and the elements of the page.
pub fn page<T, I: Iterator<Item = T>>(
    items: impl Fn() -> I,
    member: impl Fn(&T) -> &[u8],
    cursor: u64,
    count: usize,
) -> (u64, Vec<T>) {
    // The `count` smallest hashes at or after the cursor (max-heap of the kept ones).
    let mut heap: BinaryHeap<u64> = BinaryHeap::with_capacity(count.min(4096) + 1);
    let mut more = false;
    for it in items() {
        let h = scan_hash(member(&it));
        if h < cursor {
            continue;
        }
        if heap.len() < count {
            heap.push(h);
        } else if h < *heap.peek().expect("count >= 1") {
            heap.pop();
            heap.push(h);
            more = true;
        } else {
            more = true;
        }
    }
    let Some(&last) = heap.peek() else {
        return (0, Vec::new());
    };
    // Equal hashes all go into this page (`last` < u64::MAX when there are more).
    let (upto, next) = if more {
        (last, last + 1)
    } else {
        (u64::MAX, 0)
    };
    let found = items()
        .filter(|it| (cursor..=upto).contains(&scan_hash(member(it))))
        .collect();
    (next, found)
}

/// `SSCAN`/`HSCAN`/`ZSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES|NOSCORES]`.
pub fn xscan(ctx: &mut Ctx, argv: &[Bytes], kind: Kind) {
    let a = match parse(argv, kind) {
        Ok(a) => a,
        Err(e) => return ctx.out.error(e),
    };
    let Some(e) = ctx.db.lookup_entry(&argv[1], true) else {
        return scan_reply(ctx.out, 0, &[]);
    };
    let compact = encoding::is_compact(&e.value, e.converted);
    let len = e.value.free_effort().max(1);
    let (cursor, count) = if compact {
        (0, len)
    } else {
        (a.cursor, a.count.max(len / MIN_PAGE_DIVISOR).min(len))
    };
    let keep = |m: &[u8]| a.pat.is_none_or(|p| glob_match(p, m));
    // Flat reply items.
    let mut out: Vec<Bytes> = Vec::new();
    let next = match (&e.value, kind) {
        (Value::Set(s), Kind::Set) => match s {
            SetRepr::Int(_) => {
                out = s.members().into_iter().filter(|m| keep(m)).collect();
                0
            }
            SetRepr::Hash(h) => {
                let (next, found) = page(|| h.iter(), |m| &m[..], cursor, count);
                out.extend(found.into_iter().filter(|m| keep(m)).cloned());
                next
            }
        },
        (Value::Hash(h), Kind::Hash) => {
            let (next, found) = page(|| h.iter(), |(k, _)| &k[..], cursor, count);
            for (k, v) in found.into_iter().filter(|(k, _)| keep(k)) {
                out.push(k.clone());
                if !a.no_values {
                    out.push(v.clone());
                }
            }
            next
        }
        (Value::ZSet(z), Kind::ZSet) => {
            let (next, found) = page(|| z.iter(), |(m, _)| &m[..], cursor, count);
            for (m, s) in found.into_iter().filter(|(m, _)| keep(m)) {
                out.push(m.clone());
                if !a.no_values {
                    out.push(Bytes::from(super::format_score(s)));
                }
            }
            next
        }
        _ => return ctx.out.error(ERR_WRONGTYPE),
    };
    scan_reply(ctx.out, next, &out);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn walk(items: &[Bytes], count: usize) -> (Vec<Bytes>, usize) {
        let (mut cursor, mut seen, mut calls) = (0, Vec::new(), 0);
        loop {
            let (next, found) = page(|| items.iter(), |m| &m[..], cursor, count);
            seen.extend(found.into_iter().cloned());
            calls += 1;
            if next == 0 {
                return (seen, calls);
            }
            assert!(next > cursor);
            cursor = next;
        }
    }

    #[test]
    fn hash_order_walk_returns_each_element_once() {
        let items: Vec<Bytes> = (0..1000).map(|i| Bytes::from(format!("m{i}"))).collect();
        let (seen, calls) = walk(&items, 10);
        assert_eq!(seen.len(), 1000);
        let set: HashSet<&Bytes> = seen.iter().collect();
        assert_eq!(set.len(), 1000);
        assert!((100..=101).contains(&calls), "{calls}");
        let (seen, calls) = walk(&items, 5000);
        assert_eq!((seen.len(), calls), (1000, 1));
        assert_eq!(page(std::iter::empty::<&Bytes>, |m| &m[..], 0, 10).0, 0);
    }

    #[test]
    fn elements_present_throughout_survive_changes() {
        let mut items: Vec<Bytes> = (0..500).map(|i| Bytes::from(format!("a{i}"))).collect();
        let (mut cursor, mut seen) = (0, HashSet::new());
        let mut round = 0;
        loop {
            let (next, found) = page(|| items.iter(), |m| &m[..], cursor, 20);
            seen.extend(found.into_iter().cloned());
            // Grow and shrink between calls (the "b" elements come and go).
            round += 1;
            items.extend((0..50).map(|i| Bytes::from(format!("b{round}-{i}"))));
            items.retain(|m| !m.starts_with(format!("b{}-", round - 1).as_bytes()));
            if next == 0 {
                break;
            }
            cursor = next;
        }
        for i in 0..500 {
            assert!(seen.contains(&Bytes::from(format!("a{i}"))));
        }
    }
}
