//! Keyspace: `Db` is the single access point for all commands.

use crate::persist::bg::{self, Task};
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

    /// Roughly how many allocations dropping the value frees (elements of a collection).
    pub fn free_effort(&self) -> usize {
        match self {
            Value::Str(_) => 1,
            Value::List(c) => c.len(),
            Value::Hash(c) => c.len(),
            Value::Set(c) => c.len(),
            Value::ZSet(c) => c.len(),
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

/// Values with more elements than this are freed on the background thread (Redis
/// `LAZYFREE_THRESHOLD`).
pub const LAZYFREE_THRESHOLD: usize = 64;

/// Drop a removed value: a big collection (or any value when `always`) goes to the background
/// thread, the rest is freed in place. Returns true if the value was handed off.
pub fn free_value(v: Value, always: bool) -> bool {
    if always || v.free_effort() > LAZYFREE_THRESHOLD {
        bg::submit_global(Task::Drop(Box::new(v)));
        true
    } else {
        drop(v);
        false
    }
}

pub struct Entry {
    pub value: Value,
    /// Absolute expiry time in unix milliseconds; the key is expired once `now > expire_at`.
    pub expire_at: Option<u64>,
    /// LRU clock (`Db::lru_clock`) at the last access.
    pub lru: u32,
    /// Stage 11: the value went through a one-way encoding conversion (`encoding.rs`): a
    /// collection outgrew Redis' compact encoding, or a string was modified in place.
    pub converted: bool,
    /// Snapshot epoch of the last change seen by a running snapshot (stage 10): an entry with
    /// `version <= cut` has not been written to the running snapshot yet.
    pub version: u64,
}

/// A running snapshot of one database (stage 10, snapshot without fork).
///
/// Every entry that existed at the start (`version <= cut`) ends up in `buf` exactly once,
/// with its value at the start: either when the background walk (`Db::snapshot_step`) reaches
/// it, or earlier, from `Db::before_write`, right before a command changes or deletes it. Both
/// stamp it with the current version, so the other path skips it. Entries created later carry
/// the new version and are skipped too.
pub struct DbSnap {
    /// Database number written into every record.
    idx: usize,
    cut: u64,
    /// Time of the cut: entries already expired then are not part of the image.
    now: u64,
    /// `Dict::scan` cursor of the walk (0 before the first step and once done).
    cursor: u64,
    started: bool,
    done: bool,
    /// Tables emptied by FLUSHDB / FLUSHALL during the snapshot: frozen, walked first, in
    /// order (`detached_cursor` belongs to the first one).
    detached: Vec<Dict<Bytes, Entry>>,
    detached_cursor: u64,
    /// Serialized records not handed to the writer yet (`Shard` drains it).
    pub buf: Vec<u8>,
    /// Records written so far.
    pub records: u64,
}

impl DbSnap {
    fn emit(&mut self, key: &[u8], e: &Entry) {
        if e.version <= self.cut && e.expire_at.is_none_or(|t| t >= self.now) {
            crate::persist::snapshot::serialize_entry(&mut self.buf, self.idx, key, e)
                .expect("writing to a Vec cannot fail");
            self.records += 1;
        }
    }
}

/// Number of keys sampled per round of the active expire cycle.
const SAMPLE: usize = 20;
/// The clock is read once per this many sample rounds.
const CLOCK_CHECK_EVERY: u32 = 16;

/// How a database treats keys whose TTL passed (stage 11C).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expiry {
    /// Lazy and active expiry delete them (logged as `DEL`).
    Normal,
    /// Replica, client reads: they look absent but stay (the master's `DEL` removes them).
    Hide,
    /// Replica, applying the master's stream: they are live.
    Ignore,
}

/// What a blocked client waits for: a non-empty value of this type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockKind {
    List,
    ZSet,
}

/// A client watching a key (WATCH).
struct Watcher {
    client: usize,
    /// The key was already logically expired when WATCH ran: its deletion by expiry is not a
    /// change (Redis `watchedKey.expired`).
    expired: bool,
}

pub struct Db {
    dict: Dict<Bytes, Entry>,
    /// WATCH: key -> clients watching it in this database.
    watched: HashMap<Bytes, Vec<Watcher>>,
    /// Clients one of whose watched keys in this database changed since WATCH.
    cas_dirty: HashSet<usize>,
    /// Blocking commands: key -> clients waiting on it, in blocking order.
    blocking: HashMap<Bytes, VecDeque<usize>>,
    /// Keys with waiters that were touched since the event loop last served them.
    ready: Vec<Bytes>,
    ready_set: HashSet<Bytes>,
    /// Keys opened for writing by the current command (`lookup_write` and friends) that someone
    /// watches or waits on; touched at the end of the command only if it changed data.
    soft_touched: Vec<Bytes>,
    /// Second index: only the keys that have a TTL (the value is unused).
    expires: Dict<Bytes, ()>,
    /// Time seen by every command of the current loop iteration.
    now: u64,
    /// Cached coarse clock stamped into `Entry::lru` on every access (seconds; set by the
    /// cron tick).
    lru_clock: u32,
    /// When set, keys deleted by the server itself (lazy or active expiry, eviction) are
    /// recorded in `del_log` (the AOF turns them into `DEL`).
    pub log_deletes: bool,
    pub del_log: Vec<Bytes>,
    /// Version stamped on entries created (and, while a snapshot runs, changed) from now on.
    version: u64,
    /// How expired keys are treated (stage 11C: a replica never deletes them itself).
    expiry: Expiry,
    /// The running snapshot, if any.
    snap: Option<Box<DbSnap>>,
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
            watched: HashMap::new(),
            cas_dirty: HashSet::new(),
            blocking: HashMap::new(),
            ready: Vec::new(),
            ready_set: HashSet::new(),
            soft_touched: Vec::new(),
            expires: Dict::new(),
            now: 0,
            lru_clock: 0,
            log_deletes: false,
            del_log: Vec::new(),
            version: 0,
            snap: None,
            expiry: Expiry::Normal,
        }
    }

    // ---- snapshot without fork (stage 10) ----

    /// Start a snapshot of this database as database `idx`: entries with a version up to `cut`
    /// form the image; from now on entries are stamped with `cut + 1`. `now` is the time of
    /// the cut (entries expired by then are left out).
    pub fn begin_snapshot(&mut self, idx: usize, cut: u64, now: u64) {
        debug_assert!(self.version <= cut, "versions only grow");
        self.version = cut + 1;
        self.snap = Some(Box::new(DbSnap {
            idx,
            cut,
            now,
            cursor: 0,
            started: false,
            done: false,
            detached: Vec::new(),
            detached_cursor: 0,
            buf: Vec::new(),
            records: 0,
        }));
    }

    pub fn snapshot(&mut self) -> Option<&mut DbSnap> {
        self.snap.as_deref_mut()
    }

    /// Drop the snapshot state (finished or abandoned); returns it.
    pub fn end_snapshot(&mut self) -> Option<Box<DbSnap>> {
        let mut s = self.snap.take()?;
        for d in s.detached.drain(..) {
            bg::submit_global(Task::Drop(Box::new(d)));
        }
        Some(s)
    }

    /// Hook run before any change or deletion of `key`: while a snapshot runs and the entry was
    /// not written to it yet, write its current (= start) value first.
    #[inline]
    fn before_write(&mut self, key: &[u8]) {
        let Some(s) = self.snap.as_deref_mut() else {
            return;
        };
        if let Some(e) = self.dict.get_mut(key)
            && e.version <= s.cut
        {
            s.emit(key, e);
            e.version = self.version;
        }
    }

    /// One portion of the walk: visit at least `max` entries (whole buckets), writing the ones
    /// not written yet. Returns true when this database is done (every entry of the start is
    /// in `buf`).
    pub fn snapshot_step(&mut self, max: usize) -> bool {
        let Some(s) = self.snap.as_deref_mut() else {
            return true;
        };
        if s.done {
            return true;
        }
        let mut seen = 0;
        // Tables detached by a flush first: nobody changes them any more.
        while seen < max {
            let Some(d) = s.detached.first() else { break };
            let mut out = std::mem::take(&mut s.buf);
            let (cut, now, idx) = (s.cut, s.now, s.idx);
            let mut records = 0;
            s.detached_cursor = d.scan(s.detached_cursor, |k, e| {
                seen += 1;
                if e.version <= cut && e.expire_at.is_none_or(|t| t >= now) {
                    crate::persist::snapshot::serialize_entry(&mut out, idx, k, e)
                        .expect("writing to a Vec cannot fail");
                    records += 1;
                }
            });
            s.buf = out;
            s.records += records;
            if s.detached_cursor == 0 {
                let d = s.detached.remove(0);
                bg::submit_global(Task::Drop(Box::new(d)));
            }
        }
        // Keys to stamp once the scan borrow ends, copied into one buffer: cloning the `Bytes`
        // would turn each key into a shared one (a permanent extra allocation per key).
        let mut marks: Vec<u8> = Vec::new();
        let mut ends: Vec<usize> = Vec::new();
        while seen < max && s.detached.is_empty() {
            if s.started && s.cursor == 0 {
                s.done = true;
                break;
            }
            s.started = true;
            s.cursor = self.dict.scan(s.cursor, |k, e| {
                seen += 1;
                if e.version <= s.cut {
                    s.emit(k, e);
                    marks.extend_from_slice(k);
                    ends.push(marks.len());
                }
            });
        }
        if s.started && s.cursor == 0 && s.detached.is_empty() {
            s.done = true;
        }
        let v = self.version;
        let mut start = 0;
        for end in ends {
            let k = &marks[start..end];
            start = end;
            if let Some(e) = self.dict.get_mut(k) {
                e.version = v;
            }
        }
        s.done
    }

    pub fn set_now(&mut self, now_ms: u64) {
        self.now = now_ms;
    }

    pub fn now(&self) -> u64 {
        self.now
    }

    pub fn set_lru_clock(&mut self, clock: u32) {
        self.lru_clock = clock;
    }

    pub fn lru_clock(&self) -> u32 {
        self.lru_clock
    }

    fn is_expired(&self, e: &Entry) -> bool {
        self.expiry != Expiry::Ignore && e.expire_at.is_some_and(|t| self.now > t)
    }

    /// Stage 11C: this database belongs to a replica (`true`) or a master again. A replica
    /// hides logically expired keys from reads but never deletes them: the master sends `DEL`.
    pub fn set_replica(&mut self, on: bool) {
        self.expiry = if on { Expiry::Hide } else { Expiry::Normal };
    }

    pub fn is_replica(&self) -> bool {
        self.expiry != Expiry::Normal
    }

    /// On a replica, for the command about to run: a write (from the master's stream) sees
    /// every key as live, like Redis applying its master's stream; a read hides expired keys.
    pub fn set_expiry_ignored(&mut self, ignore: bool) {
        if self.expiry != Expiry::Normal {
            self.expiry = if ignore { Expiry::Ignore } else { Expiry::Hide };
        }
    }

    /// Expiry is not applied at all (a replica applying its master's stream).
    pub fn expiry_ignored(&self) -> bool {
        self.expiry == Expiry::Ignore
    }

    /// Lazy expiry: step 1 decides (the shared borrow of the entry ends), step 2 deletes.
    fn live(&mut self, key: &[u8]) -> Option<&mut Entry> {
        if !self.expires.is_empty() {
            let expired = self.dict.peek(key).is_some_and(|e| self.is_expired(e));
            if expired {
                if self.expiry == Expiry::Normal {
                    self.expire_remove(key);
                }
                return None;
            }
        }
        let clock = self.lru_clock;
        let e = self.dict.get_mut(key)?;
        e.lru = clock;
        Some(e)
    }

    /// Delete a key found expired, remembering it for the AOF.
    fn expire_remove(&mut self, key: &[u8]) {
        self.remove(key);
        self.log_delete(key);
    }

    fn log_delete(&mut self, key: &[u8]) {
        if self.log_deletes {
            self.del_log.push(Bytes::copy_from_slice(key));
        }
    }

    pub fn lookup_read(&mut self, key: &[u8]) -> Option<&Value> {
        self.live(key).map(|e| &e.value)
    }

    /// Mutable access: the key counts as modified (WATCH, blocked clients) if the running command
    /// ends up changing data (`end_command`).
    pub fn lookup_write(&mut self, key: &[u8]) -> Option<&mut Value> {
        if self.is_observed(key) {
            self.soft_touched.push(Bytes::copy_from_slice(key));
        }
        if self.snap.is_some() {
            // The caller may change the value in place: save the old one first.
            self.live(key)?;
            self.before_write(key);
        }
        let e = self.live(key)?;
        if !e.converted {
            e.converted = crate::encoding::converts(&e.value);
        }
        Some(&mut e.value)
    }

    /// The live entry, stamping the LRU clock only if `touch` (not for `OBJECT`, `DEBUG OBJECT`);
    /// updates the one-way encoding flag (`encoding.rs`) for the value as it is now.
    pub fn lookup_entry(&mut self, key: &[u8], touch: bool) -> Option<&Entry> {
        let clock = self.lru_clock;
        if !self.expires.is_empty() {
            let expired = self.dict.peek(key).is_some_and(|e| self.is_expired(e));
            if expired {
                if self.expiry == Expiry::Normal {
                    self.expire_remove(key);
                }
                return None;
            }
        }
        let e = self.dict.get_mut(key)?;
        if touch {
            e.lru = clock;
        }
        if !e.converted && !matches!(e.value, Value::Str(_)) {
            e.converted = crate::encoding::converts(&e.value);
        }
        Some(e)
    }

    // ---- change notification: WATCH and blocked clients ----

    /// Someone watches the key or is blocked on it.
    fn is_observed(&self, key: &[u8]) -> bool {
        (!self.watched.is_empty() && self.watched.contains_key(key))
            || (!self.blocking.is_empty() && self.blocking.contains_key(key))
    }

    /// The key changed (Redis `signalModifiedKey`): flag its watchers and, if clients are
    /// blocked on it, queue it for the event loop. Called by every mutating path, after the
    /// change, including expiry and eviction.
    pub fn touch(&mut self, key: &[u8]) {
        if !self.watched.is_empty()
            && let Some(ws) = self.watched.get_mut(key)
        {
            let gone = self.dict.peek(key).is_none();
            for w in ws {
                if w.expired && gone {
                    // A key that was already expired at WATCH time got deleted: no change.
                    w.expired = false;
                } else {
                    self.cas_dirty.insert(w.client);
                }
            }
        }
        if !self.blocking.is_empty()
            && self.blocking.contains_key(key)
            && !self.ready_set.contains(key)
        {
            let k = Bytes::copy_from_slice(key);
            self.ready_set.insert(k.clone());
            self.ready.push(k);
        }
    }

    /// End of a command: keys opened for writing are touched only if the command changed data.
    pub fn end_command(&mut self, changed: bool) {
        if self.soft_touched.is_empty() {
            return;
        }
        let keys = std::mem::take(&mut self.soft_touched);
        if changed {
            for k in &keys {
                self.touch(k);
            }
        }
    }

    /// WATCH `key` for `client` (the caller makes sure it is not watched twice).
    pub fn watch(&mut self, key: &Bytes, client: usize) {
        let expired = self.dict.peek(key).is_some_and(|e| self.is_expired(e));
        self.watched
            .entry(key.clone())
            .or_default()
            .push(Watcher { client, expired });
    }

    /// Drop `client`'s watch on `key` and its dirty flag in this database.
    pub fn unwatch(&mut self, key: &[u8], client: usize) {
        if let Some(ws) = self.watched.get_mut(key) {
            ws.retain(|w| w.client != client);
            if ws.is_empty() {
                self.watched.remove(key);
            }
        }
        self.cas_dirty.remove(&client);
    }

    /// EXEC must fail: a watched key changed, or it expired after WATCH.
    pub fn watch_failed(&self, key: &[u8], client: usize) -> bool {
        if self.cas_dirty.contains(&client) {
            return true;
        }
        let was_expired = self
            .watched
            .get(key)
            .and_then(|ws| ws.iter().find(|w| w.client == client))
            .is_none_or(|w| w.expired);
        !was_expired && self.dict.peek(key).is_some_and(|e| self.is_expired(e))
    }

    /// Queue `client` behind the clients already blocked on `key`.
    pub fn block_on(&mut self, key: &Bytes, client: usize) {
        let q = self.blocking.entry(key.clone()).or_default();
        if !q.contains(&client) {
            q.push_back(client);
        }
    }

    pub fn unblock(&mut self, key: &[u8], client: usize) {
        if let Some(q) = self.blocking.get_mut(key) {
            q.retain(|&c| c != client);
            if q.is_empty() {
                self.blocking.remove(key);
            }
        }
    }

    /// Clients blocked on `key`, in blocking order.
    pub fn waiters(&self, key: &[u8]) -> Vec<usize> {
        self.blocking
            .get(key)
            .map(|q| q.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Queue `key` for the blocked clients again without flagging watchers (a client that was
    /// holding the head of its queue left: the ones behind it get a chance).
    pub fn signal_ready(&mut self, key: &[u8]) {
        if self.blocking.contains_key(key) && !self.ready_set.contains(key) {
            let k = Bytes::copy_from_slice(key);
            self.ready_set.insert(k.clone());
            self.ready.push(k);
        }
    }

    /// Keys touched while clients were blocked on them (cleared).
    pub fn take_ready(&mut self) -> Vec<Bytes> {
        if self.ready.is_empty() {
            return Vec::new();
        }
        self.ready_set.clear();
        std::mem::take(&mut self.ready)
    }

    /// The key holds a live, non-empty value a client blocked with `kind` can consume.
    pub fn can_serve(&self, key: &[u8], kind: BlockKind) -> bool {
        self.dict.peek(key).is_some_and(|e| {
            !self.is_expired(e)
                && !e.value.is_empty_collection()
                && matches!(
                    (&e.value, kind),
                    (Value::List(_), BlockKind::List) | (Value::ZSet(_), BlockKind::ZSet)
                )
        })
    }

    /// Touch every watched key that exists (FLUSHDB / FLUSHALL), after the table was emptied.
    fn touch_flushed(&mut self, existed: Vec<Bytes>) {
        for k in existed {
            self.touch(&k);
        }
    }

    fn watched_existing(&self) -> Vec<Bytes> {
        if self.watched.is_empty() {
            return Vec::new();
        }
        self.watched
            .keys()
            .filter(|k| self.dict.peek(*k).is_some())
            .cloned()
            .collect()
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
        self.before_write(key);
        let lru = self.lru_clock;
        if let Some(e) = self.dict.get_mut(key) {
            e.value = value;
            e.lru = lru;
            e.converted = false;
        } else {
            self.dict.insert(
                Bytes::copy_from_slice(key),
                Entry {
                    value,
                    expire_at: None,
                    lru,
                    converted: false,
                    version: self.version,
                },
            );
        }
        self.set_expire(key, expire_at);
    }

    /// Overwrite the value but keep the TTL of an existing key (KEEPTTL, INCR, ...).
    pub fn set_keep_ttl(&mut self, key: &[u8], value: Value) {
        self.before_write(key);
        if let Some(e) = self.dict.get_mut(key) {
            e.value = value;
            e.converted = false;
        } else {
            self.set(key, value);
        }
        self.touch(key);
    }

    /// Expiry of a live key: `None` = no such key, `Some(None)` = no TTL.
    pub fn expire_of(&mut self, key: &[u8]) -> Option<Option<u64>> {
        self.live(key).map(|e| e.expire_at)
    }

    /// Set or clear the TTL of an existing key; false if the key is absent.
    pub fn set_expire(&mut self, key: &[u8], when: Option<u64>) -> bool {
        self.before_write(key);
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
        self.touch(key);
        true
    }

    /// Delete `key`. Every deletion (DEL, expiry, eviction, RENAME, ...) ends up here, after
    /// the snapshot hook.
    pub fn remove(&mut self, key: &[u8]) -> Option<Value> {
        self.before_write(key);
        let e = self.dict.remove(key)?;
        if e.expire_at.is_some() {
            self.expires.remove(key);
        }
        self.touch(key);
        Some(e.value)
    }

    /// Remove a key unless it is already expired (an expired key is deleted as by lazy
    /// expiry and `None` is returned).
    pub fn remove_live(&mut self, key: &[u8]) -> Option<Value> {
        self.live(key)?;
        self.remove(key)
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
        let watched = self.watched_existing();
        let n = self.dict.len();
        if !self.detach_for_snapshot() {
            self.dict.clear();
        }
        self.expires.clear();
        self.touch_flushed(watched);
        n
    }

    /// A flush while a snapshot walks this table: instead of serializing every entry not
    /// written yet right now, hand the whole table to the snapshot, which walks it later (no
    /// one changes it any more) and then frees it. False if no snapshot needs it.
    fn detach_for_snapshot(&mut self) -> bool {
        match self.snap.as_deref_mut() {
            Some(s) if !s.done && !self.dict.is_empty() => {
                s.detached.push(std::mem::take(&mut self.dict));
                true
            }
            _ => false,
        }
    }

    /// Remove every key (FLUSHDB). With `lazy` (ASYNC) the old tables are handed whole to the
    /// background thread instead of being freed here. Returns the number of keys.
    pub fn flush(&mut self, lazy: bool) -> usize {
        if !lazy {
            return self.clear();
        }
        let n = self.dict.len();
        if n > 0 && self.snap.as_ref().is_some_and(|s| !s.done) {
            return self.clear();
        }
        if n > 0 {
            let watched = self.watched_existing();
            let dict = std::mem::take(&mut self.dict);
            let expires = std::mem::take(&mut self.expires);
            bg::submit_global(Task::Drop(Box::new((dict, expires))));
            self.touch_flushed(watched);
        }
        n
    }

    /// Eviction candidates: every key, or (`volatile`) only keys with a TTL.
    pub fn candidates(&self, volatile: bool) -> usize {
        if volatile {
            self.expires.len()
        } else {
            self.dict.len()
        }
    }

    /// One random eviction candidate (see `candidates`).
    pub fn sample(&self, volatile: bool) -> Option<(&Bytes, &Entry)> {
        if volatile {
            let (k, _) = self.expires.random_entry()?;
            self.dict.peek(k).map(|e| (k, e))
        } else {
            self.dict.random_entry()
        }
    }

    /// Whether `key` is still a candidate (pool entries can be stale).
    pub fn is_candidate(&self, key: &[u8], volatile: bool) -> bool {
        self.dict
            .peek(key)
            .is_some_and(|e| !volatile || e.expire_at.is_some())
    }

    /// Delete a key chosen by eviction (logged as `DEL` for the AOF). The value is freed in
    /// place, so the memory counter drops before the eviction loop checks it again.
    pub fn evict(&mut self, key: &[u8]) -> bool {
        let found = self.remove(key).is_some();
        if found {
            self.log_delete(key);
        }
        found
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

    /// `DEBUG RELOAD`: re-create every value from its snapshot encoding, like a reload of the
    /// dump would (encodings start over: sets of integers become intsets again). TTLs, LRU
    /// clocks and expired-but-not-deleted keys are kept.
    pub fn reload_values(&mut self) -> std::io::Result<()> {
        use crate::persist::snapshot::{deserialize_entry, serialize_entry};
        let keys: Vec<Bytes> = self.dict.iter().map(|(k, _)| k.clone()).collect();
        let mut buf = Vec::new();
        for k in keys {
            self.before_write(&k);
            let e = self.dict.get_mut(&k[..]).expect("listed");
            buf.clear();
            serialize_entry(&mut buf, 0, &k, e)?;
            let (_, _, fresh) = deserialize_entry(&mut &buf[..])?
                .ok_or_else(|| std::io::Error::other("empty record"))?;
            e.value = match fresh.value {
                Value::Set(SetRepr::Hash(s)) => Value::Set(SetRepr::from_members(s)),
                v => v,
            };
            e.converted = false;
        }
        Ok(())
    }

    pub fn random_key(&mut self) -> Option<Bytes> {
        // Expired picks are deleted and retried (bounded).
        for _ in 0..100 {
            let (k, e) = self.dict.random_entry()?;
            let k = k.clone();
            if !self.is_expired(e) {
                return Some(k);
            }
            if self.expiry == Expiry::Normal {
                self.expire_remove(&k);
            }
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
        if self.expiry != Expiry::Normal {
            return 0;
        }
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
