//! Keyspace: `Db` is the single access point for all commands.

use bytes::Bytes;
use ds::{Dict, IntSet};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

pub const NUM_DBS: usize = 16;

/// Set payload: an `IntSet` while every member is a canonical i64 and there are at most 512 of
/// them; otherwise a `HashSet`. Converted one way only (never back). Operations: `cmd/set.rs`.
#[derive(Debug, Clone, PartialEq)]
pub enum SetRepr {
    Int(IntSet),
    Hash(HashSet<Bytes>),
}

/// A stored value. To add or change a type: edit the variant here, `type_name`,
/// `is_empty_collection`, and the `collection!`/`impl Collection` line (generic typed access
/// and empty-key cleanup are driven by it).
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Str(Vec<u8>),
    List(VecDeque<Bytes>),
    Hash(HashMap<Bytes, Bytes>),
    Set(SetRepr),
    ZSet(ds::ZSet),
}

/// Returned when a key holds a value of another type; commands reply `ERR_WRONGTYPE`.
#[derive(Debug, PartialEq, Eq)]
pub struct WrongType;

/// A collection payload that lives inside a `Value` variant. Gives the generic helpers
/// (`Db::get_typed`, `get_or_create`, `drop_if_empty`) their per-type hooks.
pub trait Collection: Sized {
    fn from_value(v: &Value) -> Option<&Self>;
    fn from_value_mut(v: &mut Value) -> Option<&mut Self>;
    fn into_value(self) -> Value;
    fn empty() -> Self;
}

macro_rules! collection {
    ($ty:ty, $variant:ident, $new:expr) => {
        impl Collection for $ty {
            fn from_value(v: &Value) -> Option<&Self> {
                match v {
                    Value::$variant(c) => Some(c),
                    _ => None,
                }
            }
            fn from_value_mut(v: &mut Value) -> Option<&mut Self> {
                match v {
                    Value::$variant(c) => Some(c),
                    _ => None,
                }
            }
            fn into_value(self) -> Value {
                Value::$variant(self)
            }
            fn empty() -> Self {
                $new
            }
        }
    };
}

collection!(VecDeque<Bytes>, List, VecDeque::new());
collection!(HashMap<Bytes, Bytes>, Hash, HashMap::new());
collection!(SetRepr, Set, SetRepr::Int(IntSet::new()));
collection!(ds::ZSet, ZSet, ds::ZSet::new());

impl Value {
    pub fn as_str(&self) -> Option<&Vec<u8>> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_str_mut(&mut self) -> Option<&mut Vec<u8>> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::List(_) => "list",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
        }
    }

    /// True for a collection with no elements (such a key must not exist).
    pub fn is_empty_collection(&self) -> bool {
        match self {
            Value::Str(_) => false,
            Value::List(c) => c.is_empty(),
            Value::Hash(c) => c.is_empty(),
            Value::Set(c) => c.len() == 0,
            Value::ZSet(c) => c.is_empty(),
        }
    }
}

pub struct Entry {
    pub value: Value,
    /// Absolute expiry time in unix milliseconds; the key is expired once `now > expire_at`.
    pub expire_at: Option<u64>,
}

/// Number of keys sampled per round of the active expire cycle.
const SAMPLE: usize = 20;
/// The clock is read once per this many sample rounds.
const CLOCK_CHECK_EVERY: u32 = 16;

pub struct Db {
    dict: Dict<Bytes, Entry>,
    /// Second index: only the keys that have a TTL (the value is unused).
    expires: Dict<Bytes, ()>,
    /// Time seen by every command of the current loop iteration.
    now: u64,
    /// When set, keys deleted by lazy or active expiry are recorded in `expired_log`
    /// (the AOF turns them into `DEL`).
    pub log_expired: bool,
    pub expired_log: Vec<Bytes>,
}

impl Default for Db {
    fn default() -> Self {
        Self::new()
    }
}

impl Db {
    pub fn new() -> Self {
        Db {
            dict: Dict::new(),
            expires: Dict::new(),
            now: 0,
            log_expired: false,
            expired_log: Vec::new(),
        }
    }

    pub fn set_now(&mut self, now_ms: u64) {
        self.now = now_ms;
    }

    pub fn now(&self) -> u64 {
        self.now
    }

    fn is_expired(&self, e: &Entry) -> bool {
        e.expire_at.is_some_and(|t| self.now > t)
    }

    /// Lazy expiry: step 1 decides (the shared borrow of the entry ends), step 2 deletes.
    fn live(&mut self, key: &[u8]) -> Option<&mut Entry> {
        if !self.expires.is_empty() {
            let expired = self.dict.peek(key).is_some_and(|e| self.is_expired(e));
            if expired {
                self.expire_remove(key);
                return None;
            }
        }
        self.dict.get_mut(key)
    }

    /// Delete a key found expired, remembering it for the AOF.
    fn expire_remove(&mut self, key: &[u8]) {
        self.remove(key);
        if self.log_expired {
            self.expired_log.push(Bytes::copy_from_slice(key));
        }
    }

    pub fn lookup_read(&mut self, key: &[u8]) -> Option<&Value> {
        self.live(key).map(|e| &e.value)
    }

    pub fn lookup_write(&mut self, key: &[u8]) -> Option<&mut Value> {
        self.live(key).map(|e| &mut e.value)
    }

    /// Read access to a collection of type `T`: `Ok(None)` if the key is absent.
    pub fn get_typed<T: Collection>(&mut self, key: &[u8]) -> Result<Option<&T>, WrongType> {
        match self.lookup_read(key) {
            None => Ok(None),
            Some(v) => T::from_value(v).map(Some).ok_or(WrongType),
        }
    }

    /// Write access to a collection of type `T`: `Ok(None)` if the key is absent.
    pub fn get_typed_mut<T: Collection>(
        &mut self,
        key: &[u8],
    ) -> Result<Option<&mut T>, WrongType> {
        match self.lookup_write(key) {
            None => Ok(None),
            Some(v) => T::from_value_mut(v).map(Some).ok_or(WrongType),
        }
    }

    /// Write access to the collection, creating an empty one when the key is absent.
    /// The caller must either add an element or call `drop_if_empty`.
    pub fn get_or_create<T: Collection>(&mut self, key: &[u8]) -> Result<&mut T, WrongType> {
        if self.live(key).is_none() {
            self.set(key, T::empty().into_value());
        }
        let v = self.lookup_write(key).expect("just checked or created");
        T::from_value_mut(v).ok_or(WrongType)
    }

    /// Delete the key if it holds an empty collection (call after every removing command).
    /// Returns true if the key was deleted.
    pub fn drop_if_empty(&mut self, key: &[u8]) -> bool {
        let empty = self
            .dict
            .peek(key)
            .is_some_and(|e| e.value.is_empty_collection());
        if empty {
            self.remove(key);
        }
        empty
    }

    /// Clone of the value and its expiry (for COPY).
    pub fn lookup_with_ttl(&mut self, key: &[u8]) -> Option<(Value, Option<u64>)> {
        self.live(key).map(|e| (e.value.clone(), e.expire_at))
    }

    /// Insert or overwrite, dropping any TTL.
    pub fn set(&mut self, key: &[u8], value: Value) {
        self.insert(key, value, None);
    }

    /// Insert or overwrite with an explicit expiry.
    pub fn insert(&mut self, key: &[u8], value: Value, expire_at: Option<u64>) {
        if let Some(e) = self.dict.get_mut(key) {
            e.value = value;
        } else {
            self.dict.insert(
                Bytes::copy_from_slice(key),
                Entry {
                    value,
                    expire_at: None,
                },
            );
        }
        self.set_expire(key, expire_at);
    }

    /// Overwrite the value but keep the TTL of an existing key (KEEPTTL, INCR, ...).
    pub fn set_keep_ttl(&mut self, key: &[u8], value: Value) {
        if let Some(e) = self.dict.get_mut(key) {
            e.value = value;
        } else {
            self.set(key, value);
        }
    }

    /// Expiry of a live key: `None` = no such key, `Some(None)` = no TTL.
    pub fn expire_of(&mut self, key: &[u8]) -> Option<Option<u64>> {
        self.live(key).map(|e| e.expire_at)
    }

    /// Set or clear the TTL of an existing key; false if the key is absent.
    pub fn set_expire(&mut self, key: &[u8], when: Option<u64>) -> bool {
        let Some(e) = self.dict.get_mut(key) else {
            return false;
        };
        let old = std::mem::replace(&mut e.expire_at, when);
        match (old, when) {
            (None, Some(_)) => {
                self.expires.insert(Bytes::copy_from_slice(key), ());
            }
            (Some(_), None) => {
                self.expires.remove(key);
            }
            _ => {}
        }
        true
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<Value> {
        let e = self.dict.remove(key)?;
        if e.expire_at.is_some() {
            self.expires.remove(key);
        }
        Some(e.value)
    }

    /// Remove a live key together with its TTL (RENAME / MOVE).
    pub fn take_with_ttl(&mut self, key: &[u8]) -> Option<(Value, Option<u64>)> {
        let ttl = self.live(key)?.expire_at;
        self.remove(key).map(|v| (v, ttl))
    }

    /// Number of keys, including expired ones that were not deleted yet.
    pub fn len(&self) -> usize {
        self.dict.len()
    }

    pub fn clear(&mut self) -> usize {
        let n = self.dict.len();
        self.dict.clear();
        self.expires.clear();
        n
    }

    /// One `Dict::scan` step: calls `f` for every live entry in the visited buckets and
    /// returns the next cursor (0 = finished).
    pub fn scan(&self, cursor: u64, mut f: impl FnMut(&Bytes, &Value)) -> u64 {
        self.dict.scan(cursor, |k, e| {
            if !self.is_expired(e) {
                f(k, &e.value)
            }
        })
    }

    /// Every entry that is not expired yet (at the loop time `now`), in no particular order.
    pub fn live_entries(&self) -> impl Iterator<Item = (&Bytes, &Entry)> {
        self.dict.iter().filter(|(_, e)| !self.is_expired(e))
    }

    /// Every entry, expired or not (exact snapshot comparison in tests).
    #[cfg(test)]
    pub fn all_entries(&self) -> impl Iterator<Item = (&Bytes, &Entry)> {
        self.dict.iter()
    }

    pub fn random_key(&mut self) -> Option<Bytes> {
        // Expired picks are deleted and retried (bounded).
        for _ in 0..100 {
            let (k, e) = self.dict.random_entry()?;
            let k = k.clone();
            if !self.is_expired(e) {
                return Some(k);
            }
            self.expire_remove(&k);
        }
        None
    }

    /// Cron work: let idle tables finish their incremental rehash.
    pub fn rehash_for(&mut self, budget: Duration) {
        self.dict.rehash_for(budget);
        self.expires.rehash_for(budget);
    }

    /// Active expiry: sample `SAMPLE` keys with a TTL, delete the expired ones, and repeat
    /// while more than 10% of the sample was expired. Stops at `deadline` (clock read once
    /// every `CLOCK_CHECK_EVERY` rounds). Returns the number of deleted keys.
    pub fn active_expire(&mut self, deadline: Instant) -> usize {
        let mut deleted = 0;
        let mut rounds = 0u32;
        loop {
            if rounds.is_multiple_of(CLOCK_CHECK_EVERY) && Instant::now() >= deadline {
                break;
            }
            rounds += 1;
            let mut expired = 0;
            for _ in 0..SAMPLE {
                let Some((k, _)) = self.expires.random_entry() else {
                    return deleted;
                };
                let k = k.clone();
                if self.dict.peek(&k).is_none_or(|e| self.is_expired(e)) {
                    self.expire_remove(&k);
                    expired += 1;
                }
            }
            deleted += expired;
            if expired * 10 <= SAMPLE {
                break;
            }
        }
        deleted
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{Clock, ManualClock};

    fn s(v: &str) -> Value {
        Value::Str(v.as_bytes().to_vec())
    }

    #[test]
    fn lazy_expiry_and_ttl_index() {
        let clock = ManualClock::new(1000);
        let mut db = Db::new();
        db.set_now(clock.now_ms());
        db.insert(b"a", s("1"), Some(1500));
        db.set(b"b", s("2"));
        assert_eq!(db.expires.len(), 1);
        assert!(db.lookup_read(b"a").is_some());
        clock.advance(500); // now == expire_at: still alive
        db.set_now(clock.now_ms());
        assert!(db.lookup_read(b"a").is_some());
        clock.advance(1);
        db.set_now(clock.now_ms());
        assert_eq!(db.len(), 2); // not deleted yet
        let mut seen = 0;
        let mut cur = 0;
        loop {
            cur = db.scan(cur, |_, _| seen += 1);
            if cur == 0 {
                break;
            }
        }
        assert_eq!(seen, 1); // scan hides it
        assert!(db.lookup_read(b"a").is_none());
        assert_eq!(db.len(), 1);
        assert!(db.expires.is_empty());
    }

    #[test]
    fn overwrite_clears_ttl_keepttl_keeps() {
        let mut db = Db::new();
        db.set_now(10);
        db.insert(b"a", s("1"), Some(100));
        db.set_keep_ttl(b"a", s("2"));
        assert_eq!(db.expire_of(b"a"), Some(Some(100)));
        db.set(b"a", s("3"));
        assert_eq!(db.expire_of(b"a"), Some(None));
        assert!(db.expires.is_empty());
    }

    #[test]
    fn active_expire_deletes_without_access() {
        let mut db = Db::new();
        db.set_now(0);
        for i in 0..1000 {
            db.insert(format!("k{i}").as_bytes(), s("v"), Some(10));
        }
        db.insert(b"keep", s("v"), None);
        db.set_now(11);
        let mut n = 0;
        while db.len() > 1 && n < 1000 {
            db.active_expire(Instant::now() + Duration::from_secs(1));
            n += 1;
        }
        assert_eq!(db.len(), 1);
        assert!(db.expires.is_empty());
    }
}
