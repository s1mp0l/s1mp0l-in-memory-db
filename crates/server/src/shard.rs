//! A shard: the part of the keyspace owned by one thread, with everything attached to it
//! (databases, expiry, the eviction pool, clients blocked on its keys, its AOF file, and the
//! pub/sub table and output channels of the connections served by its thread).
//!
//! A `Shard` is only touched by its own thread: either directly by a connection task of that
//! thread (the fast path) or by the shard loop running closures sent by other threads
//! (`net::server::ShardHandle`). Nothing in here is shared or locked.

use crate::clock::{Clock, SystemClock};
use crate::cmd::{self, Blocked, ClientState, Effect, PubSub, run_command};
use crate::config;
use crate::db::{BlockKind, Db, NUM_DBS, Value, free_value};
use crate::evict::{self, Evictor};
use crate::mem;
use crate::persist::aof::{self, Aof, AofConfig};
use crate::persist::job::{self, Chunk, Target};
use crate::persist::manifest::ShardFiles;
use crate::txn::{self, TxId, TxKeys, TxTable};
use bytes::{Bytes, BytesMut};
use resp::RespWrite;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::TrySendError;
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc, oneshot};
use xxhash_rust::xxh3::xxh3_64;

/// Owner shard of `key` among `n`.
pub fn shard_of(key: &[u8], n: usize) -> usize {
    if n == 1 {
        0
    } else {
        (xxh3_64(key) % n as u64) as usize
    }
}

const REHASH_BUDGET: Duration = Duration::from_millis(1);
/// Entries visited per `Db::snapshot_step` call (the time budget is checked in between).
const SNAPSHOT_STEP: usize = 128;
/// Serialized records a shard may hold beyond the writer's queue before it waits for the writer.
const SNAPSHOT_HIGH_WATER: usize = 8 * 1024 * 1024;
/// Max time per cron tick spent on active expiry (25% of the 100 ms period).
const EXPIRE_BUDGET: Duration = Duration::from_millis(25);
/// Output limit for messages pushed to a subscriber (Redis `client-output-buffer-limit pubsub`
/// hard limit): a subscriber that does not read is disconnected.
pub const PUBSUB_OUT_LIMIT: usize = 32 * 1024 * 1024;

/// A key copied out of a shard or written back to it: database, key, value and expiry (`None`:
/// no such key).
pub type KeyState = (usize, Bytes, Option<(Value, Option<u64>)>);

/// Output channel of a connection served by this shard's thread (pub/sub messages).
pub struct PushTx {
    tx: mpsc::UnboundedSender<Bytes>,
    /// Bytes queued or being written; the connection subtracts what it wrote.
    pending: Arc<AtomicUsize>,
}

impl PushTx {
    pub fn new(tx: mpsc::UnboundedSender<Bytes>, pending: Arc<AtomicUsize>) -> Self {
        PushTx { tx, pending }
    }
}

/// What the shard loop does about a running snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapState {
    Idle,
    /// Walk the next portion as soon as other work allows.
    Running,
    /// The writer is behind: wait a little before the next portion.
    Waiting,
}

enum Pump {
    Sent,
    Full,
    Gone,
}

/// This shard's part of a running background snapshot.
struct ShardSnap {
    /// Blocks of records to the writer thread (bounded).
    tx: std::sync::mpsc::SyncSender<Chunk>,
    started: Instant,
    /// The last portion stopped because the writer's queue was full.
    waiting: bool,
    /// Test builds only: a full copy of the live data at the cut, to compare the file with.
    #[cfg(test)]
    copy: Vec<Vec<(Bytes, Value, Option<u64>)>>,
}

/// A client blocked on keys of this shard.
struct Waiter {
    blocked: Blocked,
    tx: WaiterTx,
}

enum WaiterTx {
    /// The command runs here when a key is ready; the reply goes to the connection.
    Local(oneshot::Sender<Bytes>),
    /// The command needs keys of other shards too (`BLPOP a b` across shards, `BLMOVE` to
    /// another shard). When one of its keys here is ready the connection is notified and
    /// retries the whole command under the global barrier. Until it does, the client holds the
    /// head of the key's queue (the ones behind it are not served: FIFO across shards).
    Remote {
        notify: Arc<Notify>,
        /// Counted in `blocked_clients` (only on one of its shards).
        primary: bool,
    },
}

/// How a command decides that memory is exhausted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Oom {
    /// Only this shard's eviction counts (one shard, or a sub-command of a split).
    Local,
    /// If this shard cannot free memory and the command would be refused, return
    /// `Exec::NeedMemory` without running it: the router tries the other shards first.
    Ask,
    /// Second attempt after `NeedMemory`: whether another shard managed to free memory.
    OthersFreed(bool),
    /// Never refuse (a command of a cross-shard transaction: `EXEC` checked memory once).
    Ignore,
}

pub enum Exec {
    /// The reply is in `out`.
    Done,
    /// The client blocked; its reply arrives on the receiver (wake-up or timeout).
    Blocked(oneshot::Receiver<Bytes>),
    /// Nothing ran: memory is over the limit, this shard cannot evict, and the command would be
    /// refused (see `Oom::Ask`).
    NeedMemory,
    /// Nothing ran: a transaction holds a conflicting intent on one of its keys (stage 11A).
    /// The router schedules it as a transaction of this shard, to run in its turn.
    Locked,
}

pub struct Shard {
    pub id: usize,
    /// Number of shards in the process.
    pub n: usize,
    pub dbs: Vec<Db>,
    clock: Box<dyn Clock + Send>,
    evictor: Evictor,
    aof: Option<Aof>,
    /// Snapshot epoch: entries changed from now on get this version (stage 10).
    epoch: u64,
    /// The running background snapshot (BGSAVE / BGREWRITEAOF), if any.
    snap: Option<ShardSnap>,
    /// A snapshot to start at the next `flush` (requested inside a cross-shard transaction).
    pending_snap: Option<Target>,
    /// Entries per `Db::snapshot_step` call (`SNAPSHOT_STEP`; tests use small portions).
    snap_step: usize,
    /// Subscriptions of the connections served by this thread.
    pubsub: PubSub,
    /// Clients blocked on keys of this shard, by client id.
    waiters: HashMap<usize, Waiter>,
    /// Connections served by this thread (pub/sub output).
    clients: HashMap<usize, PushTx>,
    /// Replies to send once the AOF buffer is written (`flush`).
    deferred: Vec<Box<dyn FnOnce() + Send>>,
    last_cron: Instant,
    /// Transactions scheduled here and their intents on keys (stage 11A).
    txs: TxTable,
    /// This shard is inside the global barrier: commands skip the intent check.
    in_barrier: bool,
    /// Keys with data for blocked clients whose command waits for a transaction to end.
    stalled: Vec<(usize, Bytes)>,
    /// Set by the shutdown message; the shard loop exits after the current batch.
    pub stopping: bool,
}

impl Shard {
    pub fn new(id: usize, n: usize) -> Self {
        Self::with_clock(id, n, Box::new(SystemClock))
    }

    pub fn with_clock(id: usize, n: usize, clock: Box<dyn Clock + Send>) -> Self {
        let mut dbs: Vec<Db> = (0..NUM_DBS).map(|_| Db::new()).collect();
        let lru = evict::lru_clock_now(clock.now_ms());
        dbs.iter_mut().for_each(|d| d.set_lru_clock(lru));
        Shard {
            id,
            n,
            dbs,
            clock,
            evictor: Evictor::new(),
            aof: None,
            epoch: 0,
            snap: None,
            pending_snap: None,
            snap_step: SNAPSHOT_STEP,
            pubsub: PubSub::default(),
            waiters: HashMap::new(),
            clients: HashMap::new(),
            deferred: Vec::new(),
            last_cron: Instant::now(),
            stopping: false,
            txs: TxTable::default(),
            in_barrier: false,
            stalled: Vec::new(),
        }
    }

    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    // ---------------------------------------------------------------- persistence

    /// Load this shard's part of a multi-part AOF: base, then incr files (startup, before
    /// `enable_aof`).
    pub fn load_aof(
        &mut self,
        dir: &std::path::Path,
        files: &ShardFiles,
    ) -> Result<(usize, aof::LoadStats), String> {
        aof::load_shard(dir, files, &mut self.dbs, &*self.clock)
    }

    /// Start appending to `path` (this shard's current incr file).
    pub fn enable_aof(&mut self, cfg: AofConfig, path: std::path::PathBuf) -> std::io::Result<()> {
        self.aof = Some(Aof::open(cfg, path, self.id)?);
        self.dbs.iter_mut().for_each(|d| d.log_deletes = true);
        Ok(())
    }

    /// Append `DEL` for every key the server deleted by itself (expiry, eviction).
    fn log_deletes(&mut self) {
        let Some(aof) = &mut self.aof else { return };
        for (i, db) in self.dbs.iter_mut().enumerate() {
            for k in db.del_log.drain(..) {
                aof.feed(i, &[&b"DEL"[..], &k]);
            }
        }
    }

    /// Queue a reply that must not leave before the AOF buffer is written.
    pub fn defer(&mut self, f: Box<dyn FnOnce() + Send>) {
        self.deferred.push(f);
    }

    /// Write the AOF buffer out, then release the replies that waited for it. Called by the
    /// shard loop after every batch of jobs and by a connection of this thread before it writes
    /// replies of fast-path commands. Full blocks of a running snapshot go to its writer here.
    pub fn flush(&mut self) {
        if let Some(t) = self.pending_snap.take() {
            self.start_snapshot(t);
        }
        self.pump_snapshot(false);
        if let Some(aof) = &mut self.aof {
            aof.flush();
        }
        for f in std::mem::take(&mut self.deferred) {
            f();
        }
    }

    // ---------------------------------------------------------------- snapshot (stage 10)

    /// Start this shard's part of a background snapshot job (BGSAVE, BGREWRITEAOF). Called
    /// between commands (never inside an AOF group with commands already logged): the cut is
    /// taken here, and for an AOF rewrite the log switches to the new incr file at the same
    /// moment, so the new base plus the new incr file hold exactly the state.
    pub fn start_snapshot(&mut self, t: Target) {
        if self.snap.is_some() {
            // Not expected (one job at a time); the new job fails.
            job::fail_part("a snapshot is already running".into());
            return;
        }
        if let Some(incr) = t.incr {
            let switched = match &mut self.aof {
                Some(aof) => aof.switch(incr).map_err(|e| e.to_string()),
                None => Err("appendonly is off".to_string()),
            };
            if let Err(e) = switched {
                eprintln!("rudis: shard {}: cannot switch the AOF: {e}", self.id);
                job::fail_part(e);
                return;
            }
        }
        let tx = job::spawn_writer(t.path, self.id);
        self.begin_snapshot(tx);
    }

    /// Take the cut and start streaming records to `tx`.
    fn begin_snapshot(&mut self, tx: std::sync::mpsc::SyncSender<Chunk>) {
        self.refresh_time();
        let now = self.clock.now_ms();
        let cut = self.epoch;
        self.epoch += 1;
        for (i, db) in self.dbs.iter_mut().enumerate() {
            db.begin_snapshot(i, cut, now);
        }
        self.snap = Some(ShardSnap {
            tx,
            started: Instant::now(),
            waiting: false,
            #[cfg(test)]
            copy: self
                .dbs
                .iter()
                .map(|d| {
                    d.live_entries()
                        .map(|(k, e)| (k.clone(), e.value.clone(), e.expire_at))
                        .collect()
                })
                .collect(),
        });
    }

    /// Stage 11C: the cut of a replication full sync (under the global barrier). The shard gets
    /// a log if it has none (appendonly off: the log then only feeds the backlog), writes out
    /// what it logged before the cut, and starts streaming its records to `tx`.
    pub fn start_sync(&mut self, tx: std::sync::mpsc::SyncSender<Chunk>) {
        if self.aof.is_none() {
            self.aof = Some(Aof::feed_only(self.id));
            self.dbs.iter_mut().for_each(|d| d.log_deletes = true);
        }
        self.log_deletes();
        if let Some(aof) = &mut self.aof {
            aof.cut();
        }
        self.begin_snapshot(tx);
    }

    /// Stage 11C: this shard belongs to a replica (or a master again): see `Db::set_replica`.
    pub fn set_replica(&mut self, on: bool) {
        self.dbs.iter_mut().for_each(|d| d.set_replica(on));
    }

    /// Start a snapshot at the next `flush`, after the running transaction.
    pub fn request_snapshot(&mut self, t: Target) {
        self.pending_snap = Some(t);
    }

    pub fn snapshot_state(&self) -> SnapState {
        match &self.snap {
            None => SnapState::Idle,
            Some(s) if s.waiting => SnapState::Waiting,
            Some(_) => SnapState::Running,
        }
    }

    #[cfg(test)]
    pub fn snapshot_active(&self) -> bool {
        self.snap.is_some()
    }

    /// One portion of the snapshot walk, about `budget` long (run by the shard loop between
    /// batches of client commands). Finishes the snapshot when the walk is complete. The walk
    /// stops early, without blocking, when the writer is behind (`SnapState::Waiting`). Returns
    /// whether a snapshot is still running.
    pub fn snapshot_step(&mut self, budget: Duration) -> bool {
        if self.snap.is_none() {
            return false;
        }
        let start = Instant::now();
        let mut i = 0;
        loop {
            match self.pump_snapshot(false) {
                Pump::Gone => return false,
                Pump::Full => return self.set_waiting(true),
                Pump::Sent => {}
            }
            while i < self.dbs.len() && self.dbs[i].snapshot_step(self.snap_step) {
                i += 1;
            }
            if i == self.dbs.len() {
                break;
            }
            if start.elapsed() >= budget {
                return self.set_waiting(false);
            }
        }
        // The walk is complete: nothing new can be added. Hand over the rest, then finish.
        match self.pump_snapshot(true) {
            Pump::Gone => return false,
            Pump::Full => return self.set_waiting(true),
            Pump::Sent => {}
        }
        let records: u64 = self
            .dbs
            .iter_mut()
            .filter_map(|d| d.snapshot().map(|s| s.records))
            .sum();
        let s = self.snap.as_ref().expect("checked");
        match s.tx.try_send(Chunk::Finish { records }) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => return self.set_waiting(true),
            Err(TrySendError::Disconnected(_)) => {
                self.abort_snapshot();
                return false;
            }
        }
        let s = self.snap.take().expect("checked");
        for db in &mut self.dbs {
            db.end_snapshot();
        }
        eprintln!(
            "rudis: shard {} snapshot walk done: {records} keys in {:.1} ms",
            self.id,
            s.started.elapsed().as_secs_f64() * 1000.0
        );
        false
    }

    fn set_waiting(&mut self, waiting: bool) -> bool {
        if let Some(s) = &mut self.snap {
            s.waiting = waiting;
        }
        true
    }

    /// Hand serialized records to the writer: blocks of at least `job::CHUNK` bytes, or
    /// everything with `all`, without waiting while the writer's queue is full (`Pump::Full`:
    /// the rest stays buffered). Only when the records buffered here pass `SNAPSHOT_HIGH_WATER`
    /// (writes during the snapshot save old values faster than the disk takes them) does it
    /// wait: the shard slows down rather than buffering without limit.
    fn pump_snapshot(&mut self, all: bool) -> Pump {
        let Some(snap) = &self.snap else {
            return Pump::Sent;
        };
        let mut buffered: usize = self
            .dbs
            .iter_mut()
            .filter_map(|d| d.snapshot().map(|s| s.buf.len()))
            .sum();
        let mut res = Pump::Sent;
        for db in &mut self.dbs {
            let Some(s) = db.snapshot() else { continue };
            if s.buf.len() < job::CHUNK && !(all && !s.buf.is_empty()) {
                continue;
            }
            let b = std::mem::take(&mut s.buf);
            let n = b.len();
            let sent = if buffered > SNAPSHOT_HIGH_WATER {
                snap.tx.send(Chunk::Data(b)).is_ok()
            } else {
                match snap.tx.try_send(Chunk::Data(b)) {
                    Ok(()) => true,
                    Err(TrySendError::Full(Chunk::Data(b))) => {
                        s.buf = b;
                        res = Pump::Full;
                        break;
                    }
                    Err(_) => false,
                }
            };
            if !sent {
                res = Pump::Gone;
                break;
            }
            buffered -= n;
        }
        if matches!(res, Pump::Gone) {
            eprintln!("rudis: shard {}: snapshot writer failed", self.id);
            self.abort_snapshot();
        }
        res
    }

    /// Drop the running snapshot (its writer sees the channel close and fails the job).
    fn abort_snapshot(&mut self) {
        for db in &mut self.dbs {
            db.end_snapshot();
        }
        self.snap = None;
    }

    // ---------------------------------------------------------------- execution

    /// Read the clock once; the whole command (a transaction included) sees the same time.
    fn refresh_time(&mut self) {
        let now = self.clock.now_ms();
        for db in &mut self.dbs {
            db.set_now(now);
        }
    }

    /// Evict this shard's keys while the process is above `maxmemory`. False: nothing could
    /// be freed here (a DENYOOM command must get OOM unless another shard frees memory).
    ///
    /// Memory is counted process-wide (`mem::used_memory`), so the limit applies to the total:
    /// every shard evicts its own keys while the total is over it. Keys hash uniformly, so in
    /// steady state each shard ends up holding about `maxmemory / N`.
    pub fn evict_to_limit(&mut self) -> bool {
        let limit = config::maxmemory();
        // A replica does not evict (Redis `replica-ignore-maxmemory`): its master does, and
        // the deletions arrive as `DEL`.
        limit == 0
            || self.dbs[0].is_replica()
            || self.evictor.perform(
                &mut self.dbs,
                limit,
                config::policy(),
                config::samples(),
                mem::used_memory,
            )
    }

    /// Run one client command on this shard (the client state travels with the command).
    /// The reply is appended to `out`.
    pub fn execute(
        &mut self,
        client: &mut ClientState,
        argv: &[Bytes],
        out: &mut BytesMut,
        oom: Oom,
    ) -> Exec {
        if self.must_wait(client, argv) {
            return Exec::Locked;
        }
        self.refresh_time();
        let local_fail = !self.evict_to_limit();
        let oom = match oom {
            Oom::Local => local_fail,
            Oom::Ask => {
                if local_fail && cmd::refused_on_oom(cmd::table(), client, argv) {
                    return Exec::NeedMemory;
                }
                local_fail
            }
            Oom::OthersFreed(freed) => local_fail && !freed,
            Oom::Ignore => false,
        };
        let (outcome, effects) = run_command(
            &mut self.dbs,
            &mut self.pubsub,
            client,
            out,
            argv,
            oom,
            self.waiters.len(),
        );
        self.log_command(client.tx, &outcome.log);
        self.apply_effects(effects);
        let res = match client.blocked.take() {
            Some(b) => {
                let (tx, rx) = oneshot::channel();
                self.waiters.insert(
                    client.id,
                    Waiter {
                        blocked: b,
                        tx: WaiterTx::Local(tx),
                    },
                );
                Exec::Blocked(rx)
            }
            None => Exec::Done,
        };
        self.serve_ready_keys();
        res
    }

    /// Log what a command changed; a command of transaction `tx` logs to its group instead.
    fn log_command(&mut self, tx: Option<TxId>, log: &[(usize, Vec<Bytes>)]) {
        if self.aof.is_none() {
            return;
        }
        // Evictions and expiries not attributed to a command come first.
        self.log_deletes();
        if let Some(buf) = tx.and_then(|t| self.txs.log_of(t)) {
            // The group gets its own MULTI / EXEC (an EXEC run inside logs them too).
            for (db, cmd) in log {
                if !(cmd.len() == 1
                    && (cmd[0].eq_ignore_ascii_case(b"MULTI")
                        || cmd[0].eq_ignore_ascii_case(b"EXEC")))
                {
                    buf.feed(*db, cmd);
                }
            }
            return;
        }
        let aof = self.aof.as_mut().expect("checked");
        for (db, cmd) in log {
            aof.feed(*db, cmd);
        }
    }

    fn apply_effects(&mut self, effects: Vec<Effect>) {
        for e in effects {
            match e {
                Effect::StartSnapshot(t) => self.start_snapshot(t),
                Effect::FlushAll { .. } => {}
                Effect::Send { client, data } => self.push(client, data),
            }
        }
    }

    // ---------------------------------------------------------------- pub/sub

    /// A connection of this thread starts (it can receive pub/sub messages).
    pub fn register_client(&mut self, id: usize, tx: PushTx) {
        self.clients.insert(id, tx);
    }

    /// A connection of this thread closes: forget its subscriptions and output channel.
    pub fn unregister_client(&mut self, client: &mut ClientState) {
        self.pubsub.remove_client(client);
        self.clients.remove(&client.id);
    }

    /// Queue a message for a connection of this thread; drop a subscriber whose backlog
    /// passed `PUBSUB_OUT_LIMIT` (it stops receiving at once; its connection then closes).
    fn push(&mut self, id: usize, data: Bytes) {
        let Some(p) = self.clients.get(&id) else {
            return;
        };
        let len = data.len();
        if p.pending.fetch_add(len, Ordering::Relaxed) + len > PUBSUB_OUT_LIMIT
            || p.tx.send(data).is_err()
        {
            self.clients.remove(&id);
            self.pubsub.remove_id(id);
        }
    }

    /// PUBLISH to the subscribers of this thread; returns how many received it.
    pub fn publish(&mut self, channel: &[u8], msg: &[u8]) -> usize {
        let mut effects = Vec::new();
        let n = self.pubsub.publish(channel, msg, &mut effects);
        self.apply_effects(effects);
        n
    }

    pub fn pubsub(&self) -> &PubSub {
        &self.pubsub
    }

    // ---------------------------------------------------------------- blocking commands

    /// Blocked clients (one waiting on several shards counts on one of them).
    pub fn blocked_clients(&self) -> usize {
        self.waiters
            .values()
            .filter(|w| !matches!(w.tx, WaiterTx::Remote { primary: false, .. }))
            .count()
    }

    /// Wake clients blocked on keys that were touched, in blocking order, while the key can
    /// still serve them. A woken client re-runs its command, which may make more keys ready
    /// (BLMOVE into a list others wait on), so repeat until nothing is ready.
    fn serve_ready_keys(&mut self) {
        loop {
            let mut ready: Vec<(usize, Bytes)> = Vec::new();
            for (i, db) in self.dbs.iter_mut().enumerate() {
                ready.extend(db.take_ready().into_iter().map(|k| (i, k)));
            }
            if ready.is_empty() {
                return;
            }
            for (dbi, k) in ready {
                for id in self.dbs[dbi].waiters(&k) {
                    let Some(w) = self.waiters.get(&id) else {
                        continue;
                    };
                    if !self.dbs[dbi].can_serve(&k, w.blocked.kind) {
                        break;
                    }
                    if let WaiterTx::Remote { notify, .. } = &w.tx {
                        // It holds the key until it retries (see `WaiterTx::Remote`).
                        notify.notify_one();
                        break;
                    }
                    if self.waiter_locked(&w.blocked.argv) {
                        // A transaction holds one of its keys: served when it ends (the ones
                        // behind it wait too, to keep the order).
                        self.stalled.push((dbi, k.clone()));
                        break;
                    }
                    self.wake(id);
                }
            }
        }
    }

    /// Whether the blocked command `argv` must not run now: a transaction holds an intent on one
    /// of its keys (it would see or change the transaction's keys in the middle of it).
    fn waiter_locked(&self, argv: &[Bytes]) -> bool {
        !self.txs.is_empty()
            && !self.in_barrier
            && txn::command_keys(&ClientState::default(), argv)
                .is_some_and(|keys| keys.iter().any(|(k, m)| self.txs.conflicts(k, *m)))
    }

    /// Remove the waiter and take it out of every blocking queue.
    fn take_waiter(&mut self, id: usize) -> Option<Waiter> {
        let w = self.waiters.remove(&id)?;
        for k in &w.blocked.keys {
            self.dbs[w.blocked.db].unblock(k, id);
        }
        Some(w)
    }

    /// Unblock `id` and re-run its blocking command (it finds the data now). Only the
    /// database and the id of the client matter to a blocking command, so it runs with a
    /// stand-in client state; the reply goes to the connection after the AOF flush.
    fn wake(&mut self, id: usize) {
        let Some(w) = self.take_waiter(id) else {
            return;
        };
        let WaiterTx::Local(tx) = w.tx else {
            unreachable!("remote waiters are only notified");
        };
        let mut client = ClientState {
            id,
            db: w.blocked.db,
            ..Default::default()
        };
        let mut out = BytesMut::new();
        let (outcome, effects) = run_command(
            &mut self.dbs,
            &mut self.pubsub,
            &mut client,
            &mut out,
            &w.blocked.argv,
            false,
            self.waiters.len(),
        );
        self.log_command(None, &outcome.log);
        self.apply_effects(effects);
        match client.blocked.take() {
            // Still nothing to take: keep waiting with the same reply channel.
            Some(b) => {
                self.waiters.insert(
                    id,
                    Waiter {
                        blocked: b,
                        tx: WaiterTx::Local(tx),
                    },
                );
            }
            None => {
                let reply = out.freeze();
                self.defer(Box::new(move || {
                    let _ = tx.send(reply);
                }));
            }
        }
    }

    /// The connection of a blocked client went away, or a client waiting on several shards
    /// was served or timed out. False if it was not blocked here. The keys a remote waiter was
    /// holding are offered to the clients behind it.
    pub fn cancel_blocked(&mut self, id: usize) -> bool {
        let Some(w) = self.take_waiter(id) else {
            return false;
        };
        if matches!(w.tx, WaiterTx::Remote { .. }) {
            self.refresh_time();
            for k in &w.blocked.keys {
                self.dbs[w.blocked.db].signal_ready(k);
            }
            self.serve_ready_keys();
        }
        true
    }

    /// Block client `id` on `keys` of database `db` for a command spanning shards (see
    /// `WaiterTx::Remote`); the connection handles the timeout.
    pub fn block_remote(
        &mut self,
        id: usize,
        db: usize,
        keys: Vec<Bytes>,
        kind: BlockKind,
        notify: Arc<Notify>,
        primary: bool,
    ) {
        for k in &keys {
            self.dbs[db].block_on(k, id);
        }
        let blocked = Blocked {
            db,
            keys,
            deadline_ms: None,
            kind,
            argv: Vec::new(),
            null_bulk: false,
        };
        let tx = WaiterTx::Remote { notify, primary };
        self.waiters.insert(id, Waiter { blocked, tx });
    }

    /// Earliest deadline (unix ms) of a client blocked here.
    pub fn next_block_deadline(&self) -> Option<u64> {
        self.waiters
            .values()
            .filter_map(|w| w.blocked.deadline_ms)
            .min()
    }

    /// Blocked clients whose timeout passed get a null reply.
    pub fn timeout_blocked(&mut self) {
        if self.waiters.is_empty() {
            return;
        }
        let now = self.clock.now_ms();
        let due: Vec<usize> = self
            .waiters
            .iter()
            .filter(|(_, w)| w.blocked.deadline_ms.is_some_and(|d| d <= now))
            .map(|(&id, _)| id)
            .collect();
        for id in due {
            let w = self.take_waiter(id).expect("listed");
            let WaiterTx::Local(tx) = w.tx else {
                continue;
            };
            let mut out = BytesMut::new();
            if w.blocked.null_bulk {
                out.null();
            } else {
                out.null_array();
            }
            let _ = tx.send(out.freeze());
        }
    }

    // ---------------------------------------------------------------- cross-shard commands

    /// Copies of the live values (with expiry) of `keys` (pairs of database and key).
    pub fn read_keys(&mut self, keys: Vec<(usize, Bytes)>) -> Vec<KeyState> {
        self.refresh_time();
        // On a replica the command is either the master's write (expired keys are live) or a
        // read whose scratch keyspace hides them again.
        self.dbs.iter_mut().for_each(|d| d.set_expiry_ignored(true));
        let states = keys
            .into_iter()
            .map(|(db, k)| {
                let v = self.dbs[db].lookup_with_ttl(&k);
                (db, k, v)
            })
            .collect();
        self.dbs
            .iter_mut()
            .for_each(|d| d.set_expiry_ignored(false));
        states
    }

    /// Write back keys changed by a command run elsewhere (`None` deletes). Logged to the AOF
    /// as `DEL` plus the value's rewrite form; watchers and blocked clients see a change.
    /// With `tx` the log goes to that transaction's group.
    pub fn write_keys(&mut self, items: Vec<KeyState>, tx: Option<TxId>) {
        self.refresh_time();
        self.log_deletes();
        for (db, k, v) in items {
            let value = v.as_ref().map(|(v, t)| (v, *t));
            if self.aof.is_some() {
                match tx.and_then(|t| self.txs.log_of(t)) {
                    Some(buf) => buf.feed_key(db, &k, value),
                    None => {
                        if let Some(aof) = &mut self.aof {
                            aof.feed_key(db, &k, value);
                        }
                    }
                }
            }
            match v {
                None => {
                    if let Some(old) = self.dbs[db].remove(&k) {
                        free_value(old, false);
                    }
                }
                Some((v, t)) => self.dbs[db].insert(&k, v, t),
            }
        }
        self.serve_ready_keys();
    }

    // ---------------------------------------------------------------- WATCH

    /// Drop the watches of client `id` on `keys` (pairs of database and key) of this shard.
    pub fn unwatch(&mut self, id: usize, keys: &[(usize, Bytes)]) {
        for (db, k) in keys {
            self.dbs[*db].unwatch(k, id);
        }
    }

    /// EXEC of a cross-shard transaction: whether one of the client's watched `keys` of this
    /// shard changed (or expired) since WATCH. The watches are dropped either way.
    pub fn check_watches(&mut self, id: usize, keys: &[(usize, Bytes)]) -> bool {
        self.refresh_time();
        let failed = keys.iter().any(|(db, k)| self.dbs[*db].watch_failed(k, id));
        self.unwatch(id, keys);
        failed
    }

    // ---------------------------------------------------------------- global barrier

    /// The global barrier reached this shard: what it logs until `end_barrier` is one group
    /// for the AOF loader (`MULTI` / `EXEC` if more than one command).
    pub fn begin_barrier(&mut self) {
        self.in_barrier = true;
        if let Some(aof) = &mut self.aof {
            aof.begin_multi();
        }
    }

    pub fn end_barrier(&mut self) {
        self.in_barrier = false;
        if let Some(aof) = &mut self.aof {
            aof.end_multi();
        }
    }

    // ---------------------------------------------------------------- transactions (11A)

    /// Whether a command outside any transaction must wait: one of its keys carries a
    /// conflicting intent of a scheduled transaction (`txn::TxTable::conflicts`). One branch
    /// when no transaction is scheduled here (the usual fast path).
    fn must_wait(&self, client: &ClientState, argv: &[Bytes]) -> bool {
        if self.txs.is_empty() || self.in_barrier || client.tx.is_some() {
            return false;
        }
        txn::command_keys(client, argv)
            .is_some_and(|keys| keys.iter().any(|(k, m)| self.txs.conflicts(k, *m)))
    }

    /// Queue transaction `id` here with its intents on `keys` (see `TxTable::schedule`).
    pub fn tx_schedule(
        &mut self,
        id: TxId,
        keys: TxKeys,
        global: bool,
        notify: oneshot::Sender<()>,
    ) -> bool {
        self.txs.schedule(id, keys, global, notify)
    }

    /// Transaction `id` ended here (or was cancelled; nothing if it is not scheduled here):
    /// append its AOF group, drop its intents (activating the transactions waiting for it), and
    /// serve the blocked clients that waited for its keys.
    pub fn tx_release(&mut self, id: TxId) {
        let Some(log) = self.txs.remove(id) else {
            return;
        };
        self.log_deletes();
        if let Some(aof) = &mut self.aof {
            aof.append_group(log);
        }
        if !self.stalled.is_empty() {
            for (db, k) in std::mem::take(&mut self.stalled) {
                self.dbs[db].signal_ready(&k);
            }
            self.refresh_time();
            self.serve_ready_keys();
        }
    }

    /// Transactions scheduled here (INFO `tx_queue_lengths`).
    pub fn tx_queue_len(&self) -> usize {
        self.txs.len()
    }

    // ---------------------------------------------------------------- pipelines

    /// Run consecutive pipelined commands of one connection whose keys all belong to this shard
    /// (one message instead of one per command). Returns the replies and the end offset of
    /// each one. It stops before a command that needs memory freed on other shards first
    /// (`Exec::NeedMemory`) or one that must wait for a transaction (`Exec::Locked`); the
    /// connection runs the rest one by one.
    pub fn execute_batch(
        &mut self,
        id: usize,
        db: usize,
        cmds: &[Vec<Bytes>],
    ) -> (BytesMut, Vec<usize>) {
        let mut c = ClientState {
            id,
            db,
            ..Default::default()
        };
        let mut out = BytesMut::new();
        let mut ends = Vec::with_capacity(cmds.len());
        for argv in cmds {
            match self.execute(&mut c, argv, &mut out, Oom::Ask) {
                Exec::Done => ends.push(out.len()),
                Exec::NeedMemory | Exec::Locked => break,
                Exec::Blocked(_) => {
                    // Not expected: blocking commands are not batched.
                    self.cancel_blocked(id);
                    out.null_array();
                    ends.push(out.len());
                }
            }
        }
        (out, ends)
    }

    // ---------------------------------------------------------------- cron

    /// Periodic tick (10 Hz): incremental rehash (1 ms total), active expiry (25 ms total),
    /// eviction down to the limit, AOF upkeep.
    pub fn cron(&mut self) {
        self.last_cron = Instant::now();
        self.refresh_time();
        let lru = evict::lru_clock_now(self.clock.now_ms());
        self.dbs.iter_mut().for_each(|d| d.set_lru_clock(lru));
        let start = Instant::now();
        for db in &mut self.dbs {
            let left = REHASH_BUDGET.saturating_sub(start.elapsed());
            if left.is_zero() {
                break;
            }
            db.rehash_for(left);
        }
        let deadline = Instant::now() + EXPIRE_BUDGET;
        // `DEBUG SET-ACTIVE-EXPIRE 0` turns the active cycle off.
        for db in self
            .dbs
            .iter_mut()
            .filter(|_| crate::config::active_expire())
        {
            if Instant::now() >= deadline {
                break;
            }
            db.active_expire(deadline);
        }
        // Keep evicting between commands too (a time-limited call can leave memory above).
        self.evict_to_limit();
        self.log_deletes();
        self.flush();
        if let Some(aof) = &mut self.aof {
            aof.tick();
        }
    }
}

/// Stage 10 correctness check: a snapshot taken under random writes, deletes, expiry,
/// eviction and flushes holds exactly the data of the cut (the test-only copy taken there).
#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use crate::clock::ManualClock;
    use crate::persist::snapshot::deserialize_entry;
    use std::collections::BTreeMap;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        fn chance(&mut self, pct: u64) -> bool {
            self.below(100) < pct
        }
    }

    type Image = BTreeMap<(usize, Bytes), (Value, Option<u64>)>;

    struct World {
        clock: Arc<ManualClock>,
        shards: Vec<Shard>,
        rng: Rng,
        keys: u64,
    }

    impl World {
        fn key(&mut self) -> String {
            format!("k{}", self.rng.below(self.keys))
        }

        /// A key owned by the same shard as `k`.
        fn key_near(&mut self, k: &str) -> String {
            let n = self.shards.len();
            loop {
                let o = self.key();
                if shard_of(o.as_bytes(), n) == shard_of(k.as_bytes(), n) {
                    return o;
                }
            }
        }

        fn db(&mut self) -> usize {
            // Mostly database 0, so that the walk of one table is long.
            if self.rng.chance(70) {
                0
            } else {
                self.rng.below(4) as usize
            }
        }

        fn run(&mut self, db: usize, args: &[String]) {
            let argv: Vec<Bytes> = args.iter().map(|a| Bytes::from(a.clone())).collect();
            let i = args
                .get(1)
                .map_or(0, |k| shard_of(k.as_bytes(), self.shards.len()));
            let mut c = ClientState {
                db,
                ..Default::default()
            };
            let mut out = BytesMut::new();
            self.shards[i].execute(&mut c, &argv, &mut out, Oom::Ignore);
        }

        fn random_write(&mut self, db: usize) {
            let k = self.key();
            let v = format!("v{}", self.rng.next() % 1000);
            let n = self.rng.below(1000).to_string();
            let ttl = (1 + self.rng.below(50)).to_string();
            let cmd: Vec<String> = match self.rng.below(24) {
                0 | 1 => vec!["SET".into(), k, v],
                2 => vec!["SET".into(), k, v, "PX".into(), ttl],
                3 => vec!["APPEND".into(), k, v],
                4 => vec!["DEL".into(), k],
                5 => vec!["UNLINK".into(), k],
                6 => vec!["GETDEL".into(), k],
                7 => vec!["PEXPIRE".into(), k, ttl],
                8 => vec!["PERSIST".into(), k],
                9 => vec!["INCR".into(), format!("n{}", self.rng.below(5))],
                10 => vec!["RPUSH".into(), k, v, n],
                11 => vec!["LPOP".into(), k],
                12 => vec!["HSET".into(), k, n, v],
                13 => vec!["HDEL".into(), k, n],
                14 => vec!["SADD".into(), k, n, v],
                15 => vec!["SREM".into(), k, n],
                16 => vec!["ZADD".into(), k, n, v],
                17 => vec!["ZINCRBY".into(), k, "1.5".into(), v],
                18 => {
                    let o = self.key_near(&k);
                    vec!["RENAME".into(), k, o]
                }
                19 => {
                    let o = self.key_near(&k);
                    vec!["COPY".into(), k, o, "REPLACE".into()]
                }
                20 => vec!["MOVE".into(), k, self.rng.below(4).to_string()],
                21 => vec!["GET".into(), k],
                22 => vec!["SETRANGE".into(), k, "3".into(), v],
                _ => {
                    // Eviction of a random key (the evictor deletes through `Db::evict`).
                    let i = shard_of(k.as_bytes(), self.shards.len());
                    self.shards[i].dbs[db].evict(k.as_bytes());
                    return;
                }
            };
            self.run(db, &cmd);
        }

        fn populate(&mut self) {
            for _ in 0..self.keys * 2 {
                let db = self.db();
                self.random_write(db);
            }
            // A big collection (freed lazily when deleted).
            let mut big = vec!["SADD".to_string(), "k1".to_string()];
            big.extend((0..200).map(|i| format!("m{i}")));
            self.run(0, &big);
            // Keys already expired at the cut must not be in the image.
            for _ in 0..10 {
                let k = self.key();
                self.run(0, &["SET".into(), k, "old".into(), "PX".into(), "1".into()]);
            }
            self.clock.advance(5);
        }
    }

    /// Decode the records a shard streamed: (db, key) -> (value, expiry); a key twice fails.
    fn decode(rx: std::sync::mpsc::Receiver<Chunk>) -> Image {
        let mut data = Vec::new();
        let mut finished = None;
        for c in rx.try_iter() {
            match c {
                Chunk::Data(b) => data.extend_from_slice(&b),
                Chunk::Finish { records } => finished = Some(records),
            }
        }
        data.push(0xFF); // EOF marker
        let mut img = Image::new();
        let mut cur = &data[..];
        while let Some((db, k, e)) = deserialize_entry(&mut cur).unwrap() {
            let dup = img.insert((db, k.clone()), (e.value, e.expire_at));
            assert!(
                dup.is_none(),
                "key {k:?} of db {db} written twice: {dup:?} then {:?}",
                img.get(&(db, k.clone()))
            );
        }
        assert!(cur.is_empty());
        assert_eq!(
            finished,
            Some(img.len() as u64),
            "records reported by the shard"
        );
        img
    }

    fn copy_image(s: &ShardSnap) -> Image {
        let mut img = Image::new();
        for (db, entries) in s.copy.iter().enumerate() {
            for (k, v, t) in entries {
                img.insert((db, k.clone()), (v.clone(), *t));
            }
        }
        img
    }

    fn one_run(seed: u64, n: usize) {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let mut w = World {
            shards: (0..n)
                .map(|i| Shard::with_clock(i, n, Box::new(Arc::clone(&clock))))
                .collect(),
            clock,
            rng: Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            keys: 0,
        };
        w.keys = 20 + w.rng.below(400);
        w.populate();
        let mut rxs = Vec::new();
        let mut copies = Vec::new();
        for s in &mut w.shards {
            let (tx, rx) = std::sync::mpsc::sync_channel(4096);
            s.begin_snapshot(tx);
            copies.push(copy_image(s.snap.as_ref().unwrap()));
            rxs.push(rx);
        }
        let mut rounds = 0;
        while w.shards.iter().any(|s| s.snapshot_active()) {
            rounds += 1;
            assert!(rounds < 100_000, "the snapshot never finishes");
            for _ in 0..w.rng.below(6) {
                let db = w.db();
                w.random_write(db);
            }
            match w.rng.below(100) {
                0 => {
                    let db = w.db();
                    let lazy = if w.rng.chance(50) { "ASYNC" } else { "SYNC" };
                    let k = w.key();
                    let i = shard_of(k.as_bytes(), n);
                    let mut c = ClientState {
                        db,
                        ..Default::default()
                    };
                    let argv = vec![Bytes::from("FLUSHDB"), Bytes::from(lazy)];
                    w.shards[i].execute(&mut c, &argv, &mut BytesMut::new(), Oom::Ignore);
                }
                1 if w.rng.chance(30) => {
                    let i = w.rng.below(n as u64) as usize;
                    let argv = vec![Bytes::from("FLUSHALL")];
                    let mut c = ClientState::default();
                    w.shards[i].execute(&mut c, &argv, &mut BytesMut::new(), Oom::Ignore);
                }
                2..=20 => w.clock.advance(w.rng.below(20)),
                21..=25 => {
                    let i = w.rng.below(n as u64) as usize;
                    w.shards[i].cron(); // active expiry
                }
                _ => {}
            }
            let i = w.rng.below(n as u64) as usize;
            w.shards[i].snap_step = 1 + w.rng.below(16) as usize;
            w.shards[i].snapshot_step(Duration::ZERO);
        }
        for (i, rx) in rxs.into_iter().enumerate() {
            let got = decode(rx);
            assert_eq!(got.len(), copies[i].len(), "seed {seed} n {n} shard {i}");
            assert!(
                got == copies[i],
                "seed {seed} n {n} shard {i}: image differs"
            );
        }
    }

    #[test]
    fn snapshot_equals_copy_at_cut_one_shard() {
        for seed in 0..1000 {
            one_run(seed, 1);
        }
    }

    #[test]
    fn snapshot_equals_copy_at_cut_four_shards() {
        for seed in 0..1000 {
            one_run(seed + 1_000_000, 4);
        }
    }
}
