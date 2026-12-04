//! Command routing across shards (runs in the connection task).
//!
//! - One shard (`--threads 1`): every command runs on it, exactly as before stage 9.
//! - Commands whose keys all belong to one shard run there as a whole, with the client state
//!   moved along (fast path without a channel when it is this thread's shard). This covers
//!   every single-key command, blocking commands on one shard, WATCH and EXEC of a
//!   single-shard transaction, and multi-key commands whose keys happen to share a shard.
//! - `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS` with keys on several shards are split per shard,
//!   sent in parallel and merged in argument order (`MSET` is not atomic across shards).
//! - Global commands (`DBSIZE`, `FLUSHDB`, `FLUSHALL`, `KEYS`, `SCAN`, `RANDOMKEY`, `INFO`,
//!   `SAVE`, `BGREWRITEAOF`, `PUBLISH`, `PUBSUB`) run on every shard and are merged.
//! - Everything else that spans shards runs under the global barrier (`Router::barrier`: every
//!   other shard is parked, this thread does not yield): other multi-key commands (copied to a
//!   scratch keyspace, run, written back), `EXEC` of a transaction spanning shards or queueing
//!   a server-wide command, and blocking commands whose keys span shards (they wait on every
//!   shard involved and retry under the barrier when one of them has data).
//! - Pipelines: consecutive single-shard commands already parsed are sent as one message per
//!   shard (`dispatch_next`); replies are reassembled in the original order.
//!
//! A connection awaits each command (or group) before the next one, so replies stay in order.

use super::server::{Pending, Router, run_now};
use crate::cmd::keys::{matching_keys, parse_scan, scan_page, scan_reply};
use crate::cmd::server::{InfoStats, format_info};
use crate::cmd::{
    self, Blocked, ClientState, CmdFlags, CommandSpec, MultiState, PubSub, run_command,
};
use crate::db::{Db, NUM_DBS};
use crate::evict::ERR_OOM;
use crate::persist::job::{self, Kind};
use crate::persist::snapshot;
use crate::shard::KeyState;
use crate::shard::{Exec, Oom, shard_of};
use crate::{config, mem};
use bytes::{Bytes, BytesMut};
use resp::RespWrite;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, oneshot};

/// What the connection does after a command.
pub enum Step {
    /// The reply is in `out`.
    Done,
    /// The client blocked on shard `.1`; the reply arrives on `.0`.
    Blocked(oneshot::Receiver<Bytes>, usize),
    /// The client blocked on keys of several shards: `Router::wait_multi` serves it.
    BlockedMulti(MultiWait),
    /// A shard is shutting down: close the connection.
    Closed,
}

/// A blocking command waiting on keys of several shards (or needing several shards to run).
pub struct MultiWait {
    spec: &'static CommandSpec,
    argv: Vec<Bytes>,
    idx: Vec<usize>,
    /// Notified by a shard when one of the keys has data.
    notify: Arc<Notify>,
    /// Shards the client is registered on.
    shards: Vec<usize>,
    deadline_ms: Option<u64>,
    null_bulk: bool,
}

/// Outcome of a command run on a scratch keyspace (`gather`).
enum Gathered {
    Done,
    /// It would block; nothing changed.
    Blocked(Blocked),
    Closed,
}

/// Commands served from every shard.
const GLOBAL: &[&str] = &[
    "dbsize",
    "flushdb",
    "flushall",
    "keys",
    "scan",
    "randomkey",
    "info",
    "save",
    "bgsave",
    "bgrewriteaof",
    "publish",
    "pubsub",
];

/// Commands that need the pub/sub table of the connection's own thread.
const THREAD_LOCAL: &[&str] = &["subscribe", "unsubscribe", "psubscribe", "punsubscribe"];

/// Longest run of pipelined commands grouped per shard at once.
const MAX_GROUP: usize = 1024;

/// The process is above `maxmemory`.
fn over_limit() -> bool {
    let max = config::maxmemory();
    max > 0 && mem::used_memory() as u64 > max
}

fn arity_ok(spec: &CommandSpec, n: usize) -> bool {
    let (n, arity) = (n as i32, spec.arity as i32);
    !((arity > 0 && n != arity) || n < -arity)
}

/// The client state a sub-command needs on another shard (no MULTI, no subscriptions).
fn lite(client: &ClientState) -> ClientState {
    ClientState {
        id: client.id,
        db: client.db,
        ..Default::default()
    }
}

/// Group `(database, key)` pairs by owner shard.
fn by_shard(keys: Vec<(usize, Bytes)>, n: usize) -> BTreeMap<usize, Vec<(usize, Bytes)>> {
    let mut groups: BTreeMap<usize, Vec<(usize, Bytes)>> = BTreeMap::new();
    for (db, k) in keys {
        groups.entry(shard_of(&k, n)).or_default().push((db, k));
    }
    groups
}

impl Router {
    /// Run the command at the front of `queue` (parsed, not yet run), or a group of them: with
    /// several shards, consecutive commands whose keys each belong to one shard are sent as one
    /// message per shard and their replies appended in the original order. Consumes at least
    /// one command.
    pub async fn dispatch_next(
        &self,
        client: &mut ClientState,
        queue: &mut VecDeque<Vec<Bytes>>,
        out: &mut BytesMut,
    ) -> Step {
        if self.n > 1 && queue.len() > 1 {
            let targets: Vec<usize> = queue
                .iter()
                .take(MAX_GROUP)
                .map_while(|a| self.group_target(client, a))
                .collect();
            // A run of only local commands goes through `run_group` too: it runs them in place
            // in one go (looking at the same commands again for each one would be quadratic).
            if targets.len() > 1 {
                return self.run_group(client, queue, &targets, out).await;
            }
        }
        let argv = queue.pop_front().expect("non-empty queue");
        self.dispatch(client, argv, out).await
    }

    /// The shard of a command that can be grouped with its neighbours in a pipeline: one with
    /// keys, all on one shard, that does not block, is not server-wide and does not change the
    /// client state, sent outside MULTI and subscribe mode.
    fn group_target(&self, client: &ClientState, argv: &[Bytes]) -> Option<usize> {
        if client.multi.is_some() || client.in_pubsub() {
            return None;
        }
        let spec = cmd::table().lookup(argv.first()?)?;
        if !arity_ok(spec, argv.len())
            || spec.flags.contains(CmdFlags::BLOCKING)
            || spec.flags.contains(CmdFlags::NO_QUEUE)
            || GLOBAL.contains(&spec.name)
            || THREAD_LOCAL.contains(&spec.name)
        {
            return None;
        }
        let mut target = None;
        for i in spec.key_indices(argv) {
            let s = shard_of(&argv[i], self.n);
            match target {
                None => target = Some(s),
                Some(t) if t != s => return None,
                _ => {}
            }
        }
        target
    }

    /// Run the first `targets.len()` commands of `queue`, one message per shard.
    async fn run_group(
        &self,
        client: &mut ClientState,
        queue: &mut VecDeque<Vec<Bytes>>,
        targets: &[usize],
        out: &mut BytesMut,
    ) -> Step {
        let mut groups: BTreeMap<usize, (Vec<usize>, Vec<Vec<Bytes>>)> = BTreeMap::new();
        for (pos, (&t, argv)) in targets.iter().zip(queue.drain(..targets.len())).enumerate() {
            let g = groups.entry(t).or_default();
            g.0.push(pos);
            g.1.push(argv);
        }
        let (id, db) = (client.id, client.db);
        // Other shards first, so that they work while this thread runs its own part.
        let local = groups.remove(&self.id);
        let mut pending = Vec::with_capacity(groups.len() + 1);
        for (s, (pos, cmds)) in groups.into_iter().chain(local.map(|g| (self.id, g))) {
            let p = self.submit(s, move |sh| {
                let (o, ends) = sh.execute_batch(id, db, &cmds);
                (o.freeze(), ends, cmds)
            });
            pending.push((pos, p));
        }
        let mut replies: Vec<Bytes> = vec![Bytes::new(); targets.len()];
        let mut rest: Vec<(usize, Vec<Bytes>)> = Vec::new();
        for (pos, p) in pending {
            let Some((o, ends, cmds)) = p.get().await else {
                return Step::Closed;
            };
            let mut start = 0;
            for (k, end) in ends.iter().enumerate() {
                replies[pos[k]] = o.slice(start..*end);
                start = *end;
            }
            rest.extend(
                pos[ends.len()..]
                    .iter()
                    .copied()
                    .zip(cmds.into_iter().skip(ends.len())),
            );
        }
        // Commands a shard stopped at (memory to free elsewhere first) run one by one, in order
        // per shard (commands of different shards touch different keys).
        rest.sort_by_key(|(p, _)| *p);
        for (p, argv) in rest {
            let mut o = BytesMut::new();
            if let Step::Closed = self.dispatch(client, argv, &mut o).await {
                return Step::Closed;
            }
            replies[p] = o.freeze();
        }
        for r in replies {
            out.extend_from_slice(&r);
        }
        Step::Done
    }

    /// Run one parsed command for `client`; the reply (if any yet) is appended to `out`.
    pub async fn dispatch(
        &self,
        client: &mut ClientState,
        argv: Vec<Bytes>,
        out: &mut BytesMut,
    ) -> Step {
        if self.n == 1 {
            return self.exec_on(0, client, argv, out).await;
        }
        self.route(client, argv, out).await
    }

    /// `dispatch` with several shards. Inside a cross-shard EXEC (`in_tx`) the queued commands
    /// come through here too, with the barrier held.
    async fn route(&self, client: &mut ClientState, argv: Vec<Bytes>, out: &mut BytesMut) -> Step {
        let spec = match argv.first().and_then(|a| cmd::table().lookup(a)) {
            Some(s) if arity_ok(s, argv.len()) => s,
            // Unknown command or wrong arity: the error is produced locally.
            _ => return self.exec_on(self.id, client, argv, out).await,
        };
        let in_tx = self.in_tx.get();
        if !in_tx {
            let queueing = client.multi.is_some() && !spec.flags.contains(CmdFlags::NO_QUEUE);
            if queueing || (client.in_pubsub() && !spec.flags.contains(CmdFlags::PUBSUB)) {
                return self.exec_on(self.id, client, argv, out).await;
            }
        }
        match spec.name {
            "exec" if !in_tx => return self.exec_tx(client, argv, out).await,
            "watch" if client.multi.is_none() && !in_tx => {
                return self.watch(spec, client, argv, out).await;
            }
            // WATCH inside MULTI: the local handler replies with the error.
            "watch" => return self.exec_on(self.id, client, argv, out).await,
            "unwatch" | "reset" => {
                if !self.release_watches(client).await {
                    return Step::Closed;
                }
            }
            "discard" if client.multi.is_some() => {
                if !self.release_watches(client).await {
                    return Step::Closed;
                }
            }
            name if GLOBAL.contains(&name) => return self.global(name, client, argv, out).await,
            _ => {}
        }
        let idx = spec.key_indices(&argv);
        let shards: BTreeSet<usize> = idx.iter().map(|&i| shard_of(&argv[i], self.n)).collect();
        match shards.len() {
            0 => self.exec_on(self.id, client, argv, out).await,
            1 => {
                let target = *shards.first().expect("one");
                self.exec_on(target, client, argv, out).await
            }
            _ => match spec.name {
                "mget" | "del" | "unlink" | "exists" => {
                    self.split(spec.name, client, &argv, &idx, out).await
                }
                // An odd argument count is reported by the handler.
                "mset" if argv.len() % 2 == 1 => {
                    self.split(spec.name, client, &argv, &idx, out).await
                }
                _ if spec.flags.contains(CmdFlags::BLOCKING) && !client.deny_blocking => {
                    self.block_multi(spec, client, argv, idx, out).await
                }
                _ => self.gather_run(spec, client, argv, &idx, out).await,
            },
        }
    }

    /// Run the whole command on shard `i` with the client state (fast path when local).
    async fn exec_on(
        &self,
        i: usize,
        client: &mut ClientState,
        mut argv: Vec<Bytes>,
        out: &mut BytesMut,
    ) -> Step {
        let mut oom = if self.in_tx.get() {
            Oom::Ignore
        } else if self.n > 1 {
            Oom::Ask
        } else {
            Oom::Local
        };
        loop {
            let res = if i == self.id {
                let r = self.local.borrow_mut().execute(client, &argv, out, oom);
                if matches!(r, Exec::Blocked(_)) {
                    // The shard loop must recompute its timeout.
                    self.wake_loop.notify_one();
                }
                r
            } else {
                let mut c = std::mem::take(client);
                let p = self.submit(i, move |s| {
                    let mut o = BytesMut::new();
                    let r = s.execute(&mut c, &argv, &mut o, oom);
                    (c, argv, o, r)
                });
                let Some((c, a, o, r)) = p.get().await else {
                    return Step::Closed;
                };
                *client = c;
                argv = a;
                out.extend_from_slice(&o);
                r
            };
            match res {
                Exec::Done => return Step::Done,
                Exec::Blocked(rx) => return Step::Blocked(rx, i),
                Exec::NeedMemory => {
                    let Some(freed) = self.evict_elsewhere(i).await else {
                        return Step::Closed;
                    };
                    oom = Oom::OthersFreed(freed);
                }
            }
        }
    }

    /// Ask the shards other than `except` to evict, one by one, until one frees memory.
    async fn evict_elsewhere(&self, except: usize) -> Option<bool> {
        for j in (0..self.n).filter(|&j| j != except) {
            if self.on(j, |s| s.evict_to_limit()).await? {
                return Some(true);
            }
        }
        Some(false)
    }

    /// A blocked client's connection went away: take it out of the shard's queues.
    pub async fn cancel_blocked(&self, shard: usize, id: usize) {
        let _ = self.on(shard, move |s| s.cancel_blocked(id)).await;
    }

    /// Drop every WATCH of the client, on whichever shards they live. False: shutting down.
    pub async fn release_watches(&self, client: &mut ClientState) -> bool {
        if client.watched.is_empty() {
            return true;
        }
        let id = client.id;
        let pending: Vec<Pending<()>> = by_shard(std::mem::take(&mut client.watched), self.n)
            .into_iter()
            .map(|(i, keys)| self.submit(i, move |s| s.unwatch(id, &keys)))
            .collect();
        for p in pending {
            if p.get().await.is_none() {
                return false;
            }
        }
        true
    }

    /// WATCH with keys on several shards: one WATCH per shard, in turn (the client state
    /// records every key; each shard flags the watches of its own keys).
    async fn watch(
        &self,
        spec: &CommandSpec,
        client: &mut ClientState,
        argv: Vec<Bytes>,
        out: &mut BytesMut,
    ) -> Step {
        let mut groups: Vec<(usize, Vec<Bytes>)> = Vec::new();
        for i in spec.key_indices(&argv) {
            let s = shard_of(&argv[i], self.n);
            match groups.iter_mut().find(|(g, _)| *g == s) {
                Some((_, v)) => v.push(argv[i].clone()),
                None => groups.push((s, vec![argv[0].clone(), argv[i].clone()])),
            }
        }
        let mut scratch = BytesMut::new();
        for (k, (s, sub)) in groups.into_iter().enumerate() {
            let o = if k == 0 { &mut *out } else { &mut scratch };
            if let Step::Closed = self.exec_on(s, client, sub, o).await {
                return Step::Closed;
            }
        }
        Step::Done
    }

    /// EXEC. A transaction whose queued and watched keys all belong to one shard runs there
    /// (atomic on its own). Otherwise it runs under the global barrier.
    async fn exec_tx(
        &self,
        client: &mut ClientState,
        argv: Vec<Bytes>,
        out: &mut BytesMut,
    ) -> Step {
        let Some(m) = &client.multi else {
            return self.exec_on(self.id, client, argv, out).await;
        };
        if m.dirty {
            // EXECABORT from the local handler; the watches may live on other shards.
            if !self.release_watches(client).await {
                return Step::Closed;
            }
            return self.exec_on(self.id, client, argv, out).await;
        }
        let mut shards = BTreeSet::new();
        let mut global = false;
        for (spec, a) in &m.queued {
            global |= GLOBAL.contains(&spec.name);
            if THREAD_LOCAL.contains(&spec.name) {
                shards.insert(self.id);
            }
            shards.extend(
                spec.key_indices(a)
                    .into_iter()
                    .map(|i| shard_of(&a[i], self.n)),
            );
        }
        shards.extend(client.watched.iter().map(|(_, k)| shard_of(k, self.n)));
        if !global && shards.len() <= 1 {
            let target = shards.first().copied().unwrap_or(self.id);
            return self.exec_on(target, client, argv, out).await;
        }
        let m = client.multi.take().expect("checked");
        if m.flags.contains(CmdFlags::DENYOOM) && over_limit() {
            match self.evict_elsewhere(self.n).await {
                None => return Step::Closed,
                Some(true) => {}
                Some(false) => {
                    if !self.release_watches(client).await {
                        return Step::Closed;
                    }
                    out.error(&format!(
                        "EXECABORT Transaction discarded because of: {ERR_OOM}"
                    ));
                    return Step::Done;
                }
            }
        }
        let Some(g) = self.barrier().await else {
            return Step::Closed;
        };
        let step = run_now(self.exec_section(client, m, out));
        if !self.release(g).await {
            return Step::Closed;
        }
        step
    }

    /// The body of a cross-shard EXEC, under the barrier: check the watches on their shards,
    /// then route every queued command as if sent alone (blocking ones do not block).
    async fn exec_section(
        &self,
        client: &mut ClientState,
        m: MultiState,
        out: &mut BytesMut,
    ) -> Step {
        let id = client.id;
        let mut failed = false;
        for (s, keys) in by_shard(std::mem::take(&mut client.watched), self.n) {
            match self.submit(s, move |sh| sh.check_watches(id, &keys)).now() {
                None => return Step::Closed,
                Some(f) => failed |= f,
            }
        }
        if failed {
            out.null_array();
            return Step::Done;
        }
        out.array_len(m.queued.len());
        let deny = std::mem::replace(&mut client.deny_blocking, true);
        self.in_tx.set(true);
        let mut step = Step::Done;
        for (_, argv) in m.queued {
            // Boxed: `route` can come back here (it is what calls `exec_tx`).
            if let Step::Closed = Box::pin(self.route(client, argv, out)).await {
                step = Step::Closed;
                break;
            }
        }
        self.in_tx.set(false);
        client.deny_blocking = deny;
        step
    }

    /// A multi-key command whose keys live on several shards (RENAME, SMOVE, LMOVE, COPY,
    /// SINTERSTORE, ZUNIONSTORE, MSETNX, ...), run atomically under the global barrier: the
    /// keys are copied from their shards, the command runs on a scratch keyspace here, and the
    /// keys it changed are written back.
    async fn gather_run(
        &self,
        spec: &CommandSpec,
        client: &ClientState,
        argv: Vec<Bytes>,
        idx: &[usize],
        out: &mut BytesMut,
    ) -> Step {
        if self.in_barrier() {
            return match self.gather(spec, client, &argv, idx, out, false) {
                Gathered::Closed => Step::Closed,
                _ => Step::Done,
            };
        }
        if spec.flags.contains(CmdFlags::DENYOOM) && over_limit() {
            match self.evict_elsewhere(self.n).await {
                None => return Step::Closed,
                Some(false) => {
                    out.error(ERR_OOM);
                    return Step::Done;
                }
                Some(true) => {}
            }
        }
        let Some(g) = self.barrier().await else {
            return Step::Closed;
        };
        let r = self.gather(spec, client, &argv, idx, out, false);
        if !self.release(g).await {
            return Step::Closed;
        }
        match r {
            Gathered::Closed => Step::Closed,
            _ => Step::Done,
        }
    }

    /// Copy the keys of `argv` from their shards, run the command on a scratch keyspace, and
    /// write back the keys it changed. Must run under the barrier (every hop is in place). With
    /// `may_block` a blocking command that finds nothing returns `Gathered::Blocked` without
    /// changing anything or replying.
    fn gather(
        &self,
        spec: &CommandSpec,
        client: &ClientState,
        argv: &[Bytes],
        idx: &[usize],
        out: &mut BytesMut,
        may_block: bool,
    ) -> Gathered {
        // COPY src dst DB n: the destination is in database n.
        let copy_db = (spec.name == "copy")
            .then(|| {
                argv[3..]
                    .windows(2)
                    .find(|w| w[0].eq_ignore_ascii_case(b"DB"))
                    .and_then(|w| cmd::parse_i64(&w[1]))
                    .filter(|d| (0..NUM_DBS as i64).contains(d))
            })
            .flatten();
        let mut groups: BTreeMap<usize, Vec<(usize, Bytes)>> = BTreeMap::new();
        for &i in idx {
            let db = match copy_db {
                Some(d) if i == 2 => d as usize,
                _ => client.db,
            };
            let g = groups.entry(shard_of(&argv[i], self.n)).or_default();
            if !g.iter().any(|(d, k)| *d == db && *k == argv[i]) {
                g.push((db, argv[i].clone()));
            }
        }
        let mut scratch: Vec<Db> = (0..NUM_DBS).map(|_| Db::new()).collect();
        let now = self.local.borrow().now_ms();
        scratch.iter_mut().for_each(|d| d.set_now(now));
        let mut before: Vec<(usize, KeyState)> = Vec::new();
        for (s, keys) in groups {
            let Some(states) = self.submit(s, move |sh| sh.read_keys(keys)).now() else {
                return Gathered::Closed;
            };
            for st in states {
                if let Some((v, t)) = &st.2 {
                    scratch[st.0].insert(&st.1, v.clone(), *t);
                }
                before.push((s, st));
            }
        }
        let mut c = ClientState {
            id: client.id,
            db: client.db,
            deny_blocking: !may_block,
            ..Default::default()
        };
        let mut pubsub = PubSub::default();
        let mut o = BytesMut::new();
        run_command(&mut scratch, &mut pubsub, &mut c, &mut o, argv, false, 0);
        if let Some(b) = c.blocked.take() {
            return Gathered::Blocked(b);
        }
        let mut writes: BTreeMap<usize, Vec<KeyState>> = BTreeMap::new();
        for (s, (db, k, old)) in before {
            let new = scratch[db].lookup_with_ttl(&k);
            if new != old {
                writes.entry(s).or_default().push((db, k, new));
            }
        }
        for (s, items) in writes {
            if self
                .submit(s, move |sh| sh.write_keys(items))
                .now()
                .is_none()
            {
                return Gathered::Closed;
            }
        }
        out.extend_from_slice(&o);
        Gathered::Done
    }

    /// A blocking command whose keys span shards. Under the barrier: try it; if it would block,
    /// register the client on every shard owning one of the keys it waits on (each shard
    /// notifies it when such a key has data, and keeps that key for it until it retries).
    async fn block_multi(
        &self,
        spec: &'static CommandSpec,
        client: &ClientState,
        argv: Vec<Bytes>,
        idx: Vec<usize>,
        out: &mut BytesMut,
    ) -> Step {
        let Some(g) = self.barrier().await else {
            return Step::Closed;
        };
        let step = match self.gather(spec, client, &argv, &idx, out, true) {
            Gathered::Done => Step::Done,
            Gathered::Closed => Step::Closed,
            Gathered::Blocked(b) => {
                let notify = Arc::new(Notify::new());
                let mut keys: BTreeMap<usize, Vec<Bytes>> = BTreeMap::new();
                for k in b.keys {
                    keys.entry(shard_of(&k, self.n)).or_default().push(k);
                }
                let shards: Vec<usize> = keys.keys().copied().collect();
                let (id, db, kind) = (client.id, b.db, b.kind);
                let mut ok = true;
                for (n, (s, ks)) in keys.into_iter().enumerate() {
                    let nf = Arc::clone(&notify);
                    ok &= self
                        .submit(s, move |sh| sh.block_remote(id, db, ks, kind, nf, n == 0))
                        .now()
                        .is_some();
                }
                if ok {
                    Step::BlockedMulti(MultiWait {
                        spec,
                        argv,
                        idx,
                        notify,
                        shards,
                        deadline_ms: b.deadline_ms,
                        null_bulk: b.null_bulk,
                    })
                } else {
                    Step::Closed
                }
            }
        };
        if !self.release(g).await {
            return Step::Closed;
        }
        step
    }

    /// Wait until a client blocked on several shards is served or times out; the reply is
    /// appended to `out`. False: shutting down. Cancel-safe at its await points (the
    /// connection drops it when the peer goes away, then calls `cancel_multi`).
    pub async fn wait_multi(
        &self,
        w: &MultiWait,
        client: &ClientState,
        out: &mut BytesMut,
    ) -> bool {
        loop {
            let timeout = w.deadline_ms.map(|d| {
                let now = self.local.borrow().now_ms();
                Duration::from_millis(d.saturating_sub(now))
            });
            tokio::select! {
                _ = w.notify.notified() => {}
                _ = async {
                    match timeout {
                        Some(t) => tokio::time::sleep(t).await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.cancel_multi(w, client.id).await;
                    if w.null_bulk {
                        out.null();
                    } else {
                        out.null_array();
                    }
                    return true;
                }
            }
            let Some(g) = self.barrier().await else {
                return false;
            };
            let served = match self.gather(w.spec, client, &w.argv, &w.idx, out, true) {
                Gathered::Blocked(_) => Some(false),
                Gathered::Closed => None,
                Gathered::Done => {
                    // Written back first, then the held keys are offered to the next waiters.
                    let id = client.id;
                    let mut ok = true;
                    for &s in &w.shards {
                        ok &= self
                            .submit(s, move |sh| sh.cancel_blocked(id))
                            .now()
                            .is_some();
                    }
                    ok.then_some(true)
                }
            };
            if !self.release(g).await {
                return false;
            }
            match served {
                Some(true) => return true,
                Some(false) => {}
                None => return false,
            }
        }
    }

    /// Take a client blocked on several shards out of their queues.
    pub async fn cancel_multi(&self, w: &MultiWait, id: usize) {
        let pending: Vec<_> = w
            .shards
            .iter()
            .map(|&s| self.submit(s, move |sh| sh.cancel_blocked(id)))
            .collect();
        for p in pending {
            let _ = p.get().await;
        }
    }

    /// MGET / MSET / DEL / UNLINK / EXISTS with keys on several shards: one sub-command per
    /// shard, sent in parallel, merged in argument order.
    async fn split(
        &self,
        name: &str,
        client: &ClientState,
        argv: &[Bytes],
        idx: &[usize],
        out: &mut BytesMut,
    ) -> Step {
        let pairs = name == "mset";
        let mut groups: BTreeMap<usize, (Vec<Bytes>, Vec<usize>)> = BTreeMap::new();
        for (pos, &i) in idx.iter().enumerate() {
            let g = groups
                .entry(shard_of(&argv[i], self.n))
                .or_insert_with(|| (vec![argv[0].clone()], Vec::new()));
            g.0.push(argv[i].clone());
            if pairs {
                g.0.push(argv[i + 1].clone());
            }
            g.1.push(pos);
        }
        let base = lite(client);
        let oom = if self.in_tx.get() {
            Oom::Ignore
        } else {
            Oom::Local
        };
        let mut pending = Vec::with_capacity(groups.len());
        let mut positions = Vec::with_capacity(groups.len());
        for (s, (sub, pos)) in groups {
            let mut c = lite(&base);
            pending.push(self.submit(s, move |sh| {
                let mut o = BytesMut::new();
                sh.execute(&mut c, &sub, &mut o, oom);
                o.freeze()
            }));
            positions.push(pos);
        }
        let mut replies = Vec::with_capacity(pending.len());
        for p in pending {
            let Some(r) = p.get().await else {
                return Step::Closed;
            };
            replies.push(r);
        }
        if let Some(e) = replies.iter().find(|r| r.first() == Some(&b'-')) {
            out.extend_from_slice(e);
            return Step::Done;
        }
        match name {
            "mget" => {
                let mut items: Vec<&[u8]> = vec![&[]; idx.len()];
                for (r, pos) in replies.iter().zip(&positions) {
                    let Some(parts) = array_items(r) else {
                        out.error("ERR internal: bad shard reply");
                        return Step::Done;
                    };
                    for (p, item) in pos.iter().zip(parts) {
                        items[*p] = item;
                    }
                }
                out.array_len(items.len());
                for it in items {
                    out.extend_from_slice(it);
                }
            }
            "mset" => out.simple("OK"),
            _ => out.int(replies.iter().filter_map(|r| int_reply(r)).sum()),
        }
        Step::Done
    }

    /// Commands that read or change every shard.
    async fn global(
        &self,
        name: &str,
        client: &mut ClientState,
        argv: Vec<Bytes>,
        out: &mut BytesMut,
    ) -> Step {
        let db = client.db;
        let done = match name {
            "dbsize" => self
                .all(move |s| s.dbs[db].len())
                .await
                .map(|v| out.int(v.iter().sum::<usize>() as i64)),
            "flushdb" | "flushall" => {
                let id = client.id;
                self.all(move |s| {
                    let mut c = ClientState {
                        id,
                        db,
                        ..Default::default()
                    };
                    let mut o = BytesMut::new();
                    s.execute(&mut c, &argv, &mut o, Oom::Local);
                    o.freeze()
                })
                .await
                .map(|v| out.extend_from_slice(&v[0]))
            }
            "keys" => {
                let pat = argv[1].clone();
                self.all(move |s| matching_keys(&s.dbs[db], &pat))
                    .await
                    .map(|v| {
                        out.array_len(v.iter().map(Vec::len).sum());
                        for k in v.iter().flatten() {
                            out.bulk(k);
                        }
                    })
            }
            "scan" => return self.scan(db, &argv, out).await,
            "randomkey" => return self.randomkey(db, out).await,
            "info" => {
                let all = self
                    .all(move |s| {
                        (
                            s.dbs[db].len(),
                            s.blocked_clients(),
                            s.pubsub().channel_names(None),
                            s.pubsub().pattern_names(),
                        )
                    })
                    .await;
                all.map(|v| {
                    let channels: HashSet<&Bytes> = v.iter().flat_map(|x| &x.2).collect();
                    let patterns: HashSet<&Bytes> = v.iter().flat_map(|x| &x.3).collect();
                    let st = InfoStats {
                        blocked_clients: v.iter().map(|x| x.1).sum(),
                        pubsub_channels: channels.len(),
                        pubsub_patterns: patterns.len(),
                        db,
                        keys: v.iter().map(|x| x.0).sum(),
                        threads: self.n,
                        queue_lens: self.shards.iter().map(|h| h.queue_len()).collect(),
                    };
                    out.bulk(format_info(&st).as_bytes());
                })
            }
            "save" => return self.save(out).await,
            "bgrewriteaof" => return self.bg_job(Kind::Rewrite, &argv, out).await,
            "bgsave" => return self.bg_job(Kind::Save, &argv, out).await,
            "publish" => {
                let (ch, msg) = (argv[1].clone(), argv[2].clone());
                self.all(move |s| s.publish(&ch, &msg))
                    .await
                    .map(|v| out.int(v.iter().sum::<usize>() as i64))
            }
            "pubsub" => return self.pubsub(client, argv, out).await,
            _ => unreachable!("not a global command: {name}"),
        };
        match done {
            Some(()) => Step::Done,
            None => Step::Closed,
        }
    }

    /// SCAN over all shards: the cursor is `inner * N + shard`, where `inner` is the cursor
    /// of that shard's table. A shard is finished before the next one starts.
    async fn scan(&self, db: usize, argv: &[Bytes], out: &mut BytesMut) -> Step {
        let a = match parse_scan(argv) {
            Ok(a) => a,
            Err(e) => {
                out.error(e);
                return Step::Done;
            }
        };
        let n = self.n as u64;
        let mut shard = (a.cursor % n) as usize;
        let mut inner = a.cursor / n;
        let mut found = Vec::new();
        // A shard that is done hands over to the next one within the same call while COUNT is
        // not reached.
        let cursor = loop {
            let args = a.clone();
            let Some((next, keys)) = self
                .on(shard, move |s| scan_page(&s.dbs[db], inner, &args))
                .await
            else {
                return Step::Closed;
            };
            found.extend(keys);
            if next != 0 {
                break next.saturating_mul(n) + shard as u64;
            }
            if shard + 1 == self.n {
                break 0;
            }
            shard += 1;
            inner = 0;
            if found.len() >= a.count {
                break shard as u64;
            }
        };
        scan_reply(out, cursor, &found);
        Step::Done
    }

    /// RANDOMKEY: a random key of the first non-empty shard, starting at a random one.
    async fn randomkey(&self, db: usize, out: &mut BytesMut) -> Step {
        let start = (xxhash_rust::xxh3::xxh3_64(
            &std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
                .to_le_bytes(),
        ) % self.n as u64) as usize;
        for k in 0..self.n {
            let i = (start + k) % self.n;
            match self.on(i, move |s| s.dbs[db].random_key()).await {
                None => return Step::Closed,
                Some(Some(key)) => {
                    out.bulk(&key);
                    return Step::Done;
                }
                Some(None) => {}
            }
        }
        out.null();
        Step::Done
    }

    /// SAVE: every shard serializes its records (in parallel, each at its own instant: the
    /// file is not a point-in-time image across shards), then the file is written off the
    /// shard threads (on this thread when inside a cross-shard transaction: the barrier section
    /// must not wait; the file is then a point-in-time image).
    async fn save(&self, out: &mut BytesMut) -> Step {
        if let Err(e) = job::check_idle_for_save() {
            out.error(&e);
            return Step::Done;
        }
        let Some(parts) = self.all(|s| snapshot::serialize_dbs(&s.dbs)).await else {
            return Step::Closed;
        };
        let path = snapshot::config().path();
        let write = move || snapshot::atomic_write(&path, |w| snapshot::write_parts(w, &parts));
        let res = if self.in_barrier() {
            Ok(write())
        } else {
            tokio::task::spawn_blocking(write).await
        };
        match res {
            Ok(Ok(())) => {
                job::after_save();
                out.simple("OK")
            }
            Ok(Err(e)) => out.error(&format!(
                "ERR snapshot failed: {}",
                e.to_string().replace(['\r', '\n'], " ")
            )),
            Err(e) => out.error(&format!("ERR snapshot failed: {e}")),
        }
        Step::Done
    }

    /// BGSAVE / BGREWRITEAOF with several shards (stage 10). The job is prepared off the shard
    /// threads (file names; for a rewrite, the new incr files listed in the manifest), then
    /// every shard takes its cut under the global barrier: the snapshot is one point in time
    /// across shards. Inside a cross-shard EXEC (the barrier is already held) each shard
    /// starts right after the transaction instead (at its next flush), so the cut and the AOF
    /// switch never split a transaction; the cuts are then not simultaneous.
    async fn bg_job(&self, kind: Kind, argv: &[Bytes], out: &mut BytesMut) -> Step {
        if kind == Kind::Save
            && (argv.len() > 2 || (argv.len() == 2 && !argv[1].eq_ignore_ascii_case(b"SCHEDULE")))
        {
            out.error("ERR syntax error");
            return Step::Done;
        }
        let n = self.n;
        let prepare = move || match kind {
            Kind::Save => job::prepare_save(n).map(Some),
            Kind::Rewrite => job::prepare_rewrite(n),
        };
        let prepared = if self.in_barrier() {
            prepare()
        } else {
            tokio::task::spawn_blocking(prepare)
                .await
                .unwrap_or_else(|e| Err(format!("ERR {e}")))
        };
        let reply = match kind {
            Kind::Save => "Background saving started",
            Kind::Rewrite => "Background append only file rewriting started",
        };
        let targets = match prepared {
            Err(e) => {
                out.error(&e);
                return Step::Done;
            }
            Ok(None) => {
                eprintln!("rudis: BGREWRITEAOF ignored: appendonly is off");
                out.simple(reply);
                return Step::Done;
            }
            Ok(Some(t)) => t,
        };
        if self.in_barrier() {
            for (i, t) in targets.into_iter().enumerate() {
                if self
                    .submit(i, move |s| s.request_snapshot(t))
                    .now()
                    .is_none()
                {
                    return Step::Closed;
                }
            }
        } else {
            let Some(g) = self.barrier().await else {
                // Shutting down: the shards that never start leave the job unfinished; the
                // process is exiting anyway.
                return Step::Closed;
            };
            let mut ok = true;
            for (i, t) in targets.into_iter().enumerate() {
                ok &= self.submit(i, move |s| s.start_snapshot(t)).now().is_some();
            }
            ok &= self.release(g).await;
            if !ok {
                return Step::Closed;
            }
        }
        out.simple(reply);
        Step::Done
    }

    /// PUBSUB CHANNELS / NUMSUB / NUMPAT merged over the per-thread subscription tables.
    async fn pubsub(&self, client: &mut ClientState, argv: Vec<Bytes>, out: &mut BytesMut) -> Step {
        let sub = &argv[1];
        let done = if sub.eq_ignore_ascii_case(b"CHANNELS") && argv.len() <= 3 {
            let pat = argv.get(2).cloned();
            self.all(move |s| s.pubsub().channel_names(pat.as_deref()))
                .await
                .map(|v| {
                    let names: BTreeSet<&Bytes> = v.iter().flatten().collect();
                    out.array_len(names.len());
                    for c in names {
                        out.bulk(c);
                    }
                })
        } else if sub.eq_ignore_ascii_case(b"NUMSUB") {
            let chans: Vec<Bytes> = argv[2..].to_vec();
            let c2 = chans.clone();
            self.all(move |s| c2.iter().map(|c| s.pubsub().numsub(c)).collect::<Vec<_>>())
                .await
                .map(|v| {
                    out.array_len(chans.len() * 2);
                    for (i, c) in chans.iter().enumerate() {
                        out.bulk(c);
                        out.int(v.iter().map(|x| x[i]).sum::<usize>() as i64);
                    }
                })
        } else if sub.eq_ignore_ascii_case(b"NUMPAT") && argv.len() == 2 {
            self.all(|s| s.pubsub().pattern_names()).await.map(|v| {
                let names: HashSet<&Bytes> = v.iter().flatten().collect();
                out.int(names.len() as i64);
            })
        } else {
            // SHARDCHANNELS, SHARDNUMSUB, errors: the local handler answers.
            return self.exec_on(self.id, client, argv, out).await;
        };
        match done {
            Some(()) => Step::Done,
            None => Step::Closed,
        }
    }
}

/// End of the RESP value starting at `pos` (replies produced by this server).
fn skip_value(b: &[u8], pos: usize) -> Option<usize> {
    let line_end = pos + b.get(pos..)?.windows(2).position(|w| w == b"\r\n")?;
    let after = line_end + 2;
    match b.get(pos)? {
        b'+' | b'-' | b':' => Some(after),
        b'$' => {
            let n: i64 = std::str::from_utf8(&b[pos + 1..line_end])
                .ok()?
                .parse()
                .ok()?;
            if n < 0 {
                Some(after)
            } else {
                Some(after + n as usize + 2)
            }
        }
        b'*' => {
            let n: i64 = std::str::from_utf8(&b[pos + 1..line_end])
                .ok()?
                .parse()
                .ok()?;
            let mut p = after;
            for _ in 0..n.max(0) {
                p = skip_value(b, p)?;
            }
            Some(p)
        }
        _ => None,
    }
}

/// The raw elements of an array reply.
fn array_items(b: &[u8]) -> Option<Vec<&[u8]>> {
    if b.first() != Some(&b'*') {
        return None;
    }
    let line_end = b.windows(2).position(|w| w == b"\r\n")?;
    let n: usize = std::str::from_utf8(&b[1..line_end]).ok()?.parse().ok()?;
    let mut p = line_end + 2;
    let mut v = Vec::with_capacity(n);
    for _ in 0..n {
        let end = skip_value(b, p)?;
        v.push(&b[p..end]);
        p = end;
    }
    Some(v)
}

fn int_reply(b: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(b.strip_prefix(b":")?).ok()?;
    s.trim_end().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reply_splitting() {
        let r = b"*3\r\n$1\r\na\r\n$-1\r\n$3\r\nb\r\n\r\n";
        let v = array_items(r).unwrap();
        assert_eq!(v, vec![&b"$1\r\na\r\n"[..], b"$-1\r\n", b"$3\r\nb\r\n\r\n"]);
        assert_eq!(int_reply(b":42\r\n"), Some(42));
        assert_eq!(array_items(b"*0\r\n").unwrap().len(), 0);
    }
}
