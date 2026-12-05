//! Stage 11: the Redis encoding names reported by `OBJECT ENCODING` / `DEBUG OBJECT`, and the
//! "small collection" test used by `SSCAN`/`HSCAN`/`ZSCAN`.
//!
//! rudis has one representation per type (plus the set's `IntSet`), so the names are derived:
//! a hash, set or sorted set is reported as `listpack` while it is within the Redis limits
//! (`hash-max-listpack-entries`/`-value` and friends) and as `hashtable`/`skiplist` once it has
//! exceeded them; that conversion is one-way, like in Redis, and remembered in `Entry::converted`
//! (reset when the value is replaced, e.g. by `DEBUG RELOAD`). Lists are `listpack` or `quicklist`
//! by their current estimated listpack size (Redis 7.2 converts lists back too). Strings are
//! `int`, `embstr` (up to 44 bytes) or `raw`; a string modified in place (`APPEND`, `SETRANGE`)
//! is `raw`, as in Redis.

use crate::config::{EncLimit, enc_limit, enc_limit_usize};
use crate::db::{SetRepr, Value};
use bytes::Bytes;
use std::collections::VecDeque;

/// Longest string Redis stores as `embstr`.
const EMBSTR_MAX: usize = 44;

/// The value has outgrown Redis' compact encoding (hash/set/zset), or, for a string, is about
/// to be modified in place. Called when a command opens the key for writing (before the
/// change) and when the encoding is reported (after it), so a conversion is never missed.
pub fn converts(v: &Value) -> bool {
    match v {
        Value::Str(_) => true,
        Value::List(_) => false,
        Value::Hash(h) => {
            let max = enc_limit_usize(EncLimit::HashValue);
            h.len() > enc_limit_usize(EncLimit::HashEntries)
                || h.iter().any(|(k, v)| k.len() > max || v.len() > max)
        }
        Value::Set(SetRepr::Int(_)) => false,
        Value::Set(SetRepr::Hash(s)) => {
            let max = enc_limit_usize(EncLimit::SetValue);
            s.len() > enc_limit_usize(EncLimit::SetEntries) || s.iter().any(|m| m.len() > max)
        }
        Value::ZSet(z) => {
            let max = enc_limit_usize(EncLimit::ZsetValue);
            z.len() > enc_limit_usize(EncLimit::ZsetEntries) || z.iter().any(|(m, _)| m.len() > max)
        }
    }
}

/// A string Redis would store as an integer object.
fn is_int(s: &[u8]) -> bool {
    s.len() <= 20 && crate::cmd::parse_i64(s).is_some()
}

/// Bytes the list would take as one listpack (Redis `lpBytes`, approximated: entry header and
/// back-length of 1 byte each below 64 bytes, 2 + 2 up to 4 KB, more above).
fn list_bytes(l: &VecDeque<Bytes>, stop_above: usize) -> usize {
    let mut total = 7;
    for e in l {
        let n = e.len();
        total += n + if n < 64 {
            2
        } else if n < 4096 {
            4
        } else {
            10
        };
        if total > stop_above {
            break;
        }
    }
    total
}

/// The list exceeds one listpack node (`list-max-listpack-size`): Redis uses a quicklist.
fn list_is_quicklist(l: &VecDeque<Bytes>) -> bool {
    let limit = enc_limit(EncLimit::ListSize);
    if limit > 0 {
        // A count limit (with Redis' 8 KB safety limit on the size).
        return l.len() > limit as usize || list_bytes(l, 8192) > 8192;
    }
    let bytes = 4096usize << ((-limit).clamp(1, 5) - 1);
    // Every entry takes at least 2 bytes: long lists need no walk.
    l.len() * 2 > bytes || list_bytes(l, bytes) > bytes
}

/// Redis encoding name of `v`; `converted` is the entry's sticky flag (see the module docs).
pub fn name(v: &Value, converted: bool) -> &'static str {
    let big = || converted || converts(v);
    match v {
        Value::Str(s) if !converted && is_int(s) => "int",
        Value::Str(s) if !converted && s.len() <= EMBSTR_MAX => "embstr",
        Value::Str(_) => "raw",
        Value::List(l) if list_is_quicklist(l) => "quicklist",
        Value::List(_) => "listpack",
        Value::Set(SetRepr::Int(_)) => "intset",
        Value::Hash(_) | Value::Set(_) if big() => "hashtable",
        Value::ZSet(_) if big() => "skiplist",
        Value::Hash(_) | Value::Set(_) | Value::ZSet(_) => "listpack",
    }
}

/// A collection still in its compact encoding: `SSCAN`/`HSCAN`/`ZSCAN` return it whole in one
/// call, like Redis does for listpacks and intsets.
pub fn is_compact(v: &Value, converted: bool) -> bool {
    matches!(name(v, converted), "listpack" | "intset")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ds::IntSet;
    use std::collections::{HashMap, HashSet};

    #[test]
    fn names() {
        let s = |x: &str| Value::Str(x.as_bytes().to_vec());
        assert_eq!(name(&s("123"), false), "int");
        assert_eq!(name(&s("-9223372036854775808"), false), "int");
        assert_eq!(name(&s("0123"), false), "embstr");
        assert_eq!(name(&s(&"x".repeat(44)), false), "embstr");
        assert_eq!(name(&s(&"x".repeat(45)), false), "raw");
        assert_eq!(name(&s("12"), true), "raw");

        let mut l: VecDeque<Bytes> = (0..100).map(|i| Bytes::from(i.to_string())).collect();
        assert_eq!(name(&Value::List(l.clone()), false), "listpack");
        l.push_back(Bytes::from("x".repeat(9000)));
        assert_eq!(name(&Value::List(l), false), "quicklist");

        let mut is = IntSet::new();
        is.insert(1);
        assert_eq!(name(&Value::Set(SetRepr::Int(is)), true), "intset");
        let small: HashSet<Bytes> = (0..128).map(|i| Bytes::from(format!("m{i}"))).collect();
        assert_eq!(
            name(&Value::Set(SetRepr::Hash(small.clone())), false),
            "listpack"
        );
        assert_eq!(name(&Value::Set(SetRepr::Hash(small)), true), "hashtable");
        let big: HashSet<Bytes> = (0..129).map(|i| Bytes::from(format!("m{i}"))).collect();
        assert_eq!(name(&Value::Set(SetRepr::Hash(big)), false), "hashtable");

        let mut h = HashMap::new();
        h.insert(Bytes::from("f"), Bytes::from("v"));
        assert_eq!(name(&Value::Hash(h.clone()), false), "listpack");
        h.insert(Bytes::from("g"), Bytes::from("v".repeat(65)));
        assert_eq!(name(&Value::Hash(h), false), "hashtable");

        let mut z = ds::ZSet::new();
        z.insert_or_update(Bytes::from("a"), 1.0);
        assert_eq!(name(&Value::ZSet(z.clone()), false), "listpack");
        assert!(is_compact(&Value::ZSet(z.clone()), false));
        assert_eq!(name(&Value::ZSet(z), true), "skiplist");
    }
}
