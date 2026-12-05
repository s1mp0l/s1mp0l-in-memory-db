//! Stage 11A: atomic cross-shard operations without a global pause (a simplified version of
//! Dragonfly's transaction scheme).
//!
//! A cross-shard operation (MSET, MGET, RENAME, MULTI/EXEC, ... over keys of several shards) is
//! a *transaction* with an id from the process-wide counter `NEXT_TXID`. Its coordinator (the
//! connection task) schedules it on every shard involved (`TxTable::schedule`): the shard puts
//! it in its queue, ordered by id, and records an *intent* (shared or exclusive) on each of its
//! keys there. A scheduled transaction becomes *active* on a shard as soon as no transaction
//! with a smaller id holds a conflicting intent on one of its keys there: the first one in the
//! queue is always active, and so is one whose keys nobody else uses. Once it is active on
//! every shard the coordinator runs its hops (the active ones keep their intents, so nothing
//! else touches those keys meanwhile), and the last hop releases it (`TxTable::remove`), which
//! may activate the ones waiting behind it.
//!
//! Waits only ever go from a larger id to a smaller one, so there is no deadlock and the
//! smallest id always makes progress. Activation is irrevocable, so a transaction that reaches
//! a shard where a conflicting transaction with a *larger* id is already active is rejected
//! there (the larger one may already be running): the coordinator cancels it everywhere and
//! schedules it again with a new id. This keeps the order of conflicting transactions the same
//! on every shard (the order of their ids, or of the retried ids).
//!
//! A command that only touches one shard runs at once without an id or a queue (the fast path)
//! unless one of its keys carries a conflicting intent; then it is scheduled like a transaction
//! of one shard and waits for its turn (`Exec::Locked` in `shard.rs`).
//!
//! Locks are on key names, regardless of the database (simpler, and covers `MOVE`, `COPY ...
//! DB n` and `SELECT` inside a transaction).

use crate::cmd::{self, ClientState, CmdFlags};
use crate::persist::aof::LogBuf;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::oneshot;

pub type TxId = u64;

static NEXT_TXID: AtomicU64 = AtomicU64::new(1);

/// A fresh transaction id (larger than every one handed out before).
pub fn next_txid() -> TxId {
    NEXT_TXID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Shared,
    Exclusive,
}

fn conflict(a: Mode, b: Mode) -> bool {
    a == Mode::Exclusive || b == Mode::Exclusive
}

/// Keys of one shard with the intent a transaction takes on each.
pub type TxKeys = Vec<(Bytes, Mode)>;

/// Add `(key, mode)` to `keys`; an exclusive intent wins over a shared one on the same key.
pub fn add_key(keys: &mut TxKeys, key: Bytes, mode: Mode) {
    match keys.iter_mut().find(|(k, _)| *k == key) {
        Some((_, m)) => {
            if mode == Mode::Exclusive {
                *m = Mode::Exclusive;
            }
        }
        None => keys.push((key, mode)),
    }
}

/// The intent a command takes on its keys: shared for read-only commands.
pub fn mode_of(spec: &cmd::CommandSpec) -> Mode {
    if spec.flags.contains(CmdFlags::READONLY) {
        Mode::Shared
    } else {
        Mode::Exclusive
    }
}

/// The keys a command needs, with their intents: the queued commands and the watched keys for
/// `EXEC`. `None`: a command that touches no key (or only queues).
pub fn command_keys(client: &ClientState, argv: &[Bytes]) -> Option<TxKeys> {
    let spec = cmd::table().lookup(argv.first()?)?;
    let mut keys = TxKeys::new();
    if spec.name == "exec" {
        let m = client.multi.as_ref()?;
        for (s, a) in &m.queued {
            let mode = mode_of(s);
            for i in s.key_indices(a) {
                add_key(&mut keys, a[i].clone(), mode);
            }
        }
        for (_, k) in &client.watched {
            add_key(&mut keys, k.clone(), Mode::Shared);
        }
    } else {
        if client.multi.is_some() && !spec.flags.contains(CmdFlags::NO_QUEUE) {
            return None;
        }
        let mode = mode_of(spec);
        for i in spec.key_indices(argv) {
            if i < argv.len() {
                add_key(&mut keys, argv[i].clone(), mode);
            }
        }
    }
    (!keys.is_empty()).then_some(keys)
}

struct Entry {
    keys: TxKeys,
    /// Conflicts with everything (the global barrier, stage 9, is one of these).
    global: bool,
    active: bool,
    /// Tells the coordinator the transaction became active here.
    notify: Option<oneshot::Sender<()>>,
    /// What its hops logged here (appended to the AOF as one group when it ends).
    log: LogBuf,
}

/// A shard's transaction queue and intent table.
#[derive(Default)]
pub struct TxTable {
    queue: BTreeMap<TxId, Entry>,
    /// Intents per key, by transaction id.
    locks: HashMap<Bytes, BTreeMap<TxId, Mode>>,
    /// Scheduled global transactions.
    globals: BTreeSet<TxId>,
}

impl TxTable {
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Whether a command outside any transaction must wait before touching `key` with `mode`
    /// (a scheduled transaction holds a conflicting intent on it).
    pub fn conflicts(&self, key: &[u8], mode: Mode) -> bool {
        !self.globals.is_empty()
            || self
                .locks
                .get(key)
                .is_some_and(|h| h.values().any(|&m| conflict(m, mode)))
    }

    fn is_active(&self, id: TxId) -> bool {
        self.queue.get(&id).is_some_and(|e| e.active)
    }

    /// Queue transaction `id` with its intents on `keys`. False: rejected, because a
    /// conflicting transaction with a larger id is already active here (the coordinator
    /// retries with a new id). When it becomes active (now or later) `notify` fires.
    pub fn schedule(
        &mut self,
        id: TxId,
        keys: TxKeys,
        global: bool,
        notify: oneshot::Sender<()>,
    ) -> bool {
        let later_active =
            |t: &TxTable, from: TxId| t.queue.range(from + 1..).any(|(_, e)| e.active);
        if global {
            if later_active(self, id) {
                return false;
            }
        } else {
            if self.globals.range(id + 1..).any(|&g| self.is_active(g)) {
                return false;
            }
            for (k, m) in &keys {
                if let Some(h) = self.locks.get(k)
                    && h.range(id + 1..)
                        .any(|(&t, &hm)| conflict(hm, *m) && self.is_active(t))
                {
                    return false;
                }
            }
        }
        for (k, m) in &keys {
            self.locks.entry(k.clone()).or_default().insert(id, *m);
        }
        if global {
            self.globals.insert(id);
        }
        self.queue.insert(
            id,
            Entry {
                keys,
                global,
                active: false,
                notify: Some(notify),
                log: LogBuf::default(),
            },
        );
        self.try_activate(id);
        true
    }

    /// Whether `id` may run: no transaction with a smaller id holds a conflicting intent.
    fn runnable(&self, id: TxId, e: &Entry) -> bool {
        if e.global {
            return self.queue.range(..id).next().is_none();
        }
        if self.globals.range(..id).next().is_some() {
            return false;
        }
        e.keys.iter().all(|(k, m)| {
            self.locks
                .get(k)
                .is_none_or(|h| !h.range(..id).any(|(_, &hm)| conflict(hm, *m)))
        })
    }

    fn try_activate(&mut self, id: TxId) {
        let Some(e) = self.queue.get(&id) else { return };
        if e.active || !self.runnable(id, e) {
            return;
        }
        let e = self.queue.get_mut(&id).expect("present");
        e.active = true;
        if let Some(n) = e.notify.take() {
            let _ = n.send(());
        }
    }

    /// The AOF buffer of transaction `id` while it runs here.
    pub fn log_of(&mut self, id: TxId) -> Option<&mut LogBuf> {
        self.queue.get_mut(&id).map(|e| &mut e.log)
    }

    /// The transaction ended (or was cancelled): drop it and its intents, activate the ones
    /// that were waiting for it. Returns what it logged.
    pub fn remove(&mut self, id: TxId) -> Option<LogBuf> {
        let e = self.queue.remove(&id)?;
        for (k, _) in &e.keys {
            if let Some(h) = self.locks.get_mut(k) {
                h.remove(&id);
                if h.is_empty() {
                    self.locks.remove(k);
                }
            }
        }
        if e.global {
            self.globals.remove(&id);
        }
        // Whether a waiting transaction may run depends only on the ones before it, so one
        // pass in id order is enough.
        let waiting: Vec<TxId> = self
            .queue
            .iter()
            .filter(|(_, w)| !w.active)
            .map(|(&t, _)| t)
            .collect();
        for t in waiting {
            self.try_activate(t);
        }
        Some(e.log)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(v: &[(&'static str, Mode)]) -> TxKeys {
        v.iter().map(|(k, m)| (Bytes::from(*k), *m)).collect()
    }

    use Mode::{Exclusive as X, Shared as S};

    #[test]
    fn queue_order_and_activation() {
        let mut t = TxTable::default();
        assert!(t.schedule(1, keys(&[("a", X)]), false, oneshot::channel().0));
        assert!(t.is_active(1));
        // Waits for 1 on `a`.
        assert!(t.schedule(3, keys(&[("a", S), ("b", X)]), false, oneshot::channel().0));
        assert!(!t.is_active(3));
        // Free keys: active out of order.
        assert!(t.schedule(4, keys(&[("c", X)]), false, oneshot::channel().0));
        assert!(t.is_active(4));
        // A smaller id arriving late on a key held by an active larger one: rejected.
        assert!(!t.schedule(2, keys(&[("c", S)]), false, oneshot::channel().0));
        // ... but fine where only waiting ones conflict: it goes before them.
        assert!(t.schedule(2, keys(&[("b", S)]), false, oneshot::channel().0));
        assert!(t.is_active(2));
        assert!(t.conflicts(b"a", S));
        assert!(t.conflicts(b"b", S) && !t.conflicts(b"zz", X));
        t.remove(1);
        assert!(!t.is_active(3), "still behind 2 on b");
        t.remove(2);
        assert!(t.is_active(3));
        // Two readers share a key.
        assert!(t.schedule(5, keys(&[("c", S)]), false, oneshot::channel().0));
        assert!(!t.is_active(5));
        t.remove(4);
        assert!(t.is_active(5));
        assert!(t.schedule(6, keys(&[("c", S)]), false, oneshot::channel().0));
        assert!(t.is_active(6));
    }

    #[test]
    fn global_entries() {
        let mut t = TxTable::default();
        assert!(t.schedule(1, keys(&[("a", X)]), false, oneshot::channel().0));
        assert!(t.schedule(2, Vec::new(), true, oneshot::channel().0));
        assert!(!t.is_active(2));
        assert!(t.conflicts(b"zz", S));
        // After the global one: waits even on free keys.
        assert!(t.schedule(3, keys(&[("b", X)]), false, oneshot::channel().0));
        assert!(!t.is_active(3));
        t.remove(1);
        assert!(t.is_active(2) && !t.is_active(3));
        // A late smaller id is rejected while the global one is active.
        assert!(!t.schedule(0, keys(&[("q", S)]), false, oneshot::channel().0));
        t.remove(2);
        assert!(t.is_active(3));
        // A global one is rejected while a larger id is active.
        assert!(!t.schedule(2, Vec::new(), true, oneshot::channel().0));
        assert!(t.schedule(9, Vec::new(), true, oneshot::channel().0));
        t.remove(3);
        assert!(t.is_active(9));
        t.remove(9);
        assert!(t.is_empty() && t.locks.is_empty() && t.globals.is_empty());
    }
}
