//! Command routing across shards (runs in the connection task).
//!
//! - One shard (`--threads 1`): every command runs on it, exactly as before stage 9.
//! - Commands whose keys all belong to one shard run there as a whole, with the client state
//!   moved along (fast path without a channel when it is this thread's shard). This covers
//!   every single-key command, blocking commands, WATCH and EXEC of a single-shard
//!   transaction, and multi-key commands whose keys happen to share a shard.
//! - `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS` with keys on several shards are split per shard,
//!   sent in parallel and merged in argument order (`MSET` is not atomic across shards).
//! - Global commands (`DBSIZE`, `FLUSHDB`, `FLUSHALL`, `KEYS`, `SCAN`, `RANDOMKEY`, `INFO`,
//!   `SAVE`, `BGREWRITEAOF`, `PUBLISH`, `PUBSUB`) run on every shard and are merged.
//! - Other multi-key commands spanning shards get a `CROSSSLOT` error (stage 9 part 2).
//!
//! A connection awaits each command before parsing the next one, so replies stay in order.

use super::server::{Pending, Router};
use crate::cmd::keys::{matching_keys, parse_scan, scan_page, scan_reply};
use crate::cmd::server::{InfoStats, format_info};
use crate::cmd::{self, ClientState, CmdFlags, CommandSpec, PubSub, run_command};
use crate::db::{Db, NUM_DBS};
use crate::evict::ERR_OOM;
use crate::persist::snapshot;
use crate::shard::KeyState;
use crate::shard::{Exec, Oom, shard_of};
use crate::{config, mem};
use bytes::{Bytes, BytesMut};
use resp::RespWrite;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use tokio::sync::oneshot;

/// What the connection does after a command.
pub enum Step {
    /// The reply is in `out`.
    Done,
    /// The client blocked on shard `.1`; the reply arrives on `.0`.
    Blocked(oneshot::Receiver<Bytes>, usize),
    /// A shard is shutting down: close the connection.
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
    "bgrewriteaof",
    "publish",
    "pubsub",
];

/// Commands that need the pub/sub table of the connection's own thread.
const THREAD_LOCAL: &[&str] = &["subscribe", "unsubscribe", "psubscribe", "punsubscribe"];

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

impl Router {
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
        let spec = match argv.first().and_then(|a| cmd::table().lookup(a)) {
            Some(s) if arity_ok(s, argv.len()) => s,
            // Unknown command or wrong arity: the error is produced locally.
            _ => return self.exec_on(self.id, client, argv, out).await,
        };
        let queueing = client.multi.is_some() && !spec.flags.contains(CmdFlags::NO_QUEUE);
        if queueing || (client.in_pubsub() && !spec.flags.contains(CmdFlags::PUBSUB)) {
            return self.exec_on(self.id, client, argv, out).await;
        }
        match spec.name {
            "exec" => return self.exec_tx(client, argv, out).await,
            "watch" if client.multi.is_none() => return self.watch(spec, client, argv, out).await,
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
                // Blocking commands wait on one shard.
                name if spec.flags.contains(CmdFlags::BLOCKING) => {
                    out.error(&format!(
                        "CROSSSLOT Keys in request don't hash to the same shard ('{name}' across shards is not supported yet; use --threads 1)"
                    ));
                    Step::Done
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
        let mut oom = if self.n > 1 { Oom::Ask } else { Oom::Local };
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
                let rx = self.shards[i].submit(move |s| {
                    let mut o = BytesMut::new();
                    let r = s.execute(&mut c, &argv, &mut o, oom);
                    (c, argv, o, r)
                });
                let Ok((c, a, o, r)) = rx.await else {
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
        let mut groups: BTreeMap<usize, Vec<(usize, Bytes)>> = BTreeMap::new();
        for (db, k) in std::mem::take(&mut client.watched) {
            groups
                .entry(shard_of(&k, self.n))
                .or_default()
                .push((db, k));
        }
        let pending: Vec<Pending<()>> = groups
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
    /// records every key).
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

    /// EXEC: runs on the one shard that owns every key of the transaction (queued and
    /// watched). Transactions spanning shards need the global barrier of stage 9 part 2.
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
        client.multi = None;
        if !self.release_watches(client).await {
            return Step::Closed;
        }
        out.error(
            "CROSSSLOT EXECABORT Transaction discarded: its keys belong to several shards (or it contains a server-wide command); not supported yet with --threads > 1",
        );
        Step::Done
    }

    /// A multi-key command whose keys live on several shards (RENAME, SMOVE, LMOVE, COPY,
    /// SINTERSTORE, ZUNIONSTORE, MSETNX, ...): copy the keys from their shards, run the command
    /// on a scratch keyspace here, then write back the keys it changed. Not atomic: another
    /// client can change a key between the copy and the write-back.
    async fn gather_run(
        &self,
        spec: &CommandSpec,
        client: &ClientState,
        argv: Vec<Bytes>,
        idx: &[usize],
        out: &mut BytesMut,
    ) -> Step {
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
        let pending: Vec<_> = groups
            .into_iter()
            .map(|(s, keys)| (s, self.submit(s, move |sh| sh.read_keys(keys))))
            .collect();
        let mut scratch: Vec<Db> = (0..NUM_DBS).map(|_| Db::new()).collect();
        let now = self.local.borrow().now_ms();
        scratch.iter_mut().for_each(|d| d.set_now(now));
        let mut before: Vec<(usize, KeyState)> = Vec::new();
        for (s, p) in pending {
            let Some(states) = p.get().await else {
                return Step::Closed;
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
            deny_blocking: true,
            ..Default::default()
        };
        let mut pubsub = PubSub::default();
        run_command(&mut scratch, &mut pubsub, &mut c, out, &argv, false, 0);
        let mut writes: BTreeMap<usize, Vec<KeyState>> = BTreeMap::new();
        for (s, (db, k, old)) in before {
            let new = scratch[db].lookup_with_ttl(&k);
            if new != old {
                writes.entry(s).or_default().push((db, k, new));
            }
        }
        let pending: Vec<_> = writes
            .into_iter()
            .map(|(s, items)| self.submit(s, move |sh| sh.write_keys(items)))
            .collect();
        for p in pending {
            if p.get().await.is_none() {
                return Step::Closed;
            }
        }
        Step::Done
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
        let mut pending = Vec::with_capacity(groups.len());
        let mut positions = Vec::with_capacity(groups.len());
        for (s, (sub, pos)) in groups {
            let mut c = lite(&base);
            pending.push(self.submit(s, move |sh| {
                let mut o = BytesMut::new();
                sh.execute(&mut c, &sub, &mut o, Oom::Local);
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
            "bgrewriteaof" => self.all(|s| s.rewrite_aof()).await.map(|_| {
                out.simple("Background append only file rewriting started");
            }),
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
    /// shard threads.
    async fn save(&self, out: &mut BytesMut) -> Step {
        let Some(parts) = self.all(|s| snapshot::serialize_dbs(&s.dbs)).await else {
            return Step::Closed;
        };
        let path = snapshot::config().path();
        let res = tokio::task::spawn_blocking(move || {
            snapshot::atomic_write(&path, |w| snapshot::write_parts(w, &parts))
        })
        .await;
        match res {
            Ok(Ok(())) => out.simple("OK"),
            Ok(Err(e)) => out.error(&format!(
                "ERR snapshot failed: {}",
                e.to_string().replace(['\r', '\n'], " ")
            )),
            Err(e) => out.error(&format!("ERR snapshot failed: {e}")),
        }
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
