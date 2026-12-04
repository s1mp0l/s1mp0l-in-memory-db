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
use bytes::{Bytes, BytesMut};
use resp::RespWrite;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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
}

pub struct Shard {
    pub id: usize,
    /// Number of shards in the process.
    pub n: usize,
    pub dbs: Vec<Db>,
    clock: Box<dyn Clock + Send>,
    evictor: Evictor,
    aof: Option<Aof>,
    want_rewrite: bool,
    /// Subscriptions of the connections served by this thread.
    pubsub: PubSub,
    /// Clients blocked on keys of this shard, by client id.
    waiters: HashMap<usize, Waiter>,
    /// Connections served by this thread (pub/sub output).
    clients: HashMap<usize, PushTx>,
    /// Replies to send once the AOF buffer is written (`flush`).
    deferred: Vec<Box<dyn FnOnce() + Send>>,
    last_cron: Instant,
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
            want_rewrite: false,
            pubsub: PubSub::default(),
            waiters: HashMap::new(),
            clients: HashMap::new(),
            deferred: Vec::new(),
            last_cron: Instant::now(),
            stopping: false,
        }
    }

    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    // ---------------------------------------------------------------- persistence

    /// Replay this shard's AOF file (startup, before `enable_aof`).
    pub fn load_aof(&mut self, path: &std::path::Path) -> Result<aof::LoadStats, String> {
        aof::load(path, &mut self.dbs, &*self.clock)
    }

    /// Start appending to this shard's AOF file.
    pub fn enable_aof(&mut self, cfg: AofConfig) -> std::io::Result<()> {
        let path = cfg.shard_path(self.id, self.n);
        self.aof = Some(Aof::open(cfg, path)?);
        self.dbs.iter_mut().for_each(|d| d.log_deletes = true);
        Ok(())
    }

    /// Compact this shard's AOF now (BGREWRITEAOF; the shard pauses while it runs).
    pub fn rewrite_aof(&mut self) {
        self.want_rewrite = false;
        let Some(aof) = &mut self.aof else {
            eprintln!("rudis: BGREWRITEAOF ignored: appendonly is off");
            return;
        };
        match aof.rewrite(&self.dbs) {
            Ok(s) => eprintln!(
                "rudis: AOF rewrite of shard {} done: {} keys, {} bytes, paused {:.1} ms",
                self.id,
                s.keys,
                s.bytes,
                s.elapsed.as_secs_f64() * 1000.0
            ),
            Err(e) => eprintln!("rudis: AOF rewrite of shard {} failed: {e}", self.id),
        }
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

    /// Write the AOF buffer out (running a pending rewrite first), then release the replies
    /// that waited for it. Called by the shard loop after every batch of jobs and by a
    /// connection of this thread before it writes replies of fast-path commands.
    pub fn flush(&mut self) {
        if self.want_rewrite {
            self.rewrite_aof();
        }
        if let Some(aof) = &mut self.aof {
            aof.flush();
        }
        for f in std::mem::take(&mut self.deferred) {
            f();
        }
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
        limit == 0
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
        self.log_command(&outcome.log);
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

    fn log_command(&mut self, log: &[(usize, Vec<Bytes>)]) {
        if self.aof.is_none() {
            return;
        }
        // Evictions and expiries not attributed to a command come first.
        self.log_deletes();
        let aof = self.aof.as_mut().expect("checked");
        for (db, cmd) in log {
            aof.feed(*db, cmd);
        }
    }

    fn apply_effects(&mut self, effects: Vec<Effect>) {
        for e in effects {
            match e {
                Effect::RewriteAof => self.want_rewrite = true,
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
                    self.wake(id);
                }
            }
        }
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
        self.log_command(&outcome.log);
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
        keys.into_iter()
            .map(|(db, k)| {
                let v = self.dbs[db].lookup_with_ttl(&k);
                (db, k, v)
            })
            .collect()
    }

    /// Write back keys changed by a command run elsewhere (`None` deletes). Logged to the AOF
    /// as `DEL` plus the value's rewrite form; watchers and blocked clients see a change.
    pub fn write_keys(&mut self, items: Vec<KeyState>) {
        self.refresh_time();
        self.log_deletes();
        for (db, k, v) in items {
            if let Some(aof) = &mut self.aof {
                aof.feed_key(db, &k, v.as_ref().map(|(v, t)| (v, *t)));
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
        if let Some(aof) = &mut self.aof {
            aof.begin_multi();
        }
    }

    pub fn end_barrier(&mut self) {
        if let Some(aof) = &mut self.aof {
            aof.end_multi();
        }
    }

    // ---------------------------------------------------------------- pipelines

    /// Run consecutive pipelined commands of one connection whose keys all belong to this shard
    /// (one message instead of one per command). Returns the replies and the end offset of
    /// each one. It stops before a command that needs memory freed on other shards first
    /// (`Exec::NeedMemory`); the connection runs the rest one by one.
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
                Exec::NeedMemory => break,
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
        for db in &mut self.dbs {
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
