use super::conn::Conn;
use crate::clock::{Clock, SystemClock};
use crate::cmd::{self, CommandTable, Effect, PubSub, release_client, run_command, unblock_client};
use crate::config;
use crate::db::{Db, NUM_DBS};
use crate::evict::{self, Evictor};
use crate::mem;
use crate::persist::aof::{self, Aof, AofConfig};
use bytes::{Buf, Bytes, BytesMut};
use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token};
use resp::{ProtoError, RespWrite};
use slab::Slab;
use std::collections::HashSet;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Period of the background tick (incremental rehash of idle tables).
const CRON_INTERVAL: Duration = Duration::from_millis(100);
const REHASH_BUDGET: Duration = Duration::from_millis(1);
/// Max time per tick spent on active expiry (25% of the 100 ms period).
const EXPIRE_BUDGET: Duration = Duration::from_millis(25);
const LISTENER: Token = Token(0);
const READ_CHUNK: usize = 16 * 1024;
/// Max bytes read from one connection per event (fairness).
const READ_BUDGET: usize = 1024 * 1024;
/// Max commands executed per connection per iteration (fairness).
const MAX_CMDS_PER_EVENT: usize = 1000;
pub const MAX_OUT_BUF: usize = 64 * 1024 * 1024;
/// Output limit for messages pushed to subscribers (Redis `client-output-buffer-limit pubsub`
/// hard limit): a subscriber that does not read is disconnected.
pub const PUBSUB_OUT_LIMIT: usize = 32 * 1024 * 1024;
const SHRINK_ABOVE: usize = 1024 * 1024;

fn key_of(t: Token) -> usize {
    t.0 - 1
}
fn token_of(key: usize) -> Token {
    Token(key + 1)
}

pub struct EventLoop {
    poll: Poll,
    listener: TcpListener,
    conns: Slab<Conn>,
    dbs: Vec<Db>,
    table: CommandTable,
    clock: Box<dyn Clock>,
    last_cron: Instant,
    pending_writes: Vec<usize>,
    resume: Vec<usize>,
    to_close: Vec<usize>,
    aof: Option<Aof>,
    want_rewrite: bool,
    evictor: Evictor,
    pubsub: PubSub,
    /// Connections waiting in a blocking command.
    blocked: HashSet<usize>,
}

/// Evict keys while memory is above `maxmemory`. False: a DENYOOM command must get OOM.
fn evict_to_limit(ev: &mut Evictor, dbs: &mut [Db]) -> bool {
    let limit = config::maxmemory();
    limit == 0
        || ev.perform(
            dbs,
            limit,
            config::policy(),
            config::samples(),
            mem::used_memory,
        )
}

/// Append `DEL` for every key the server deleted by itself (expiry, eviction).
fn log_deletes(aof: &mut Aof, dbs: &mut [Db]) {
    for (i, db) in dbs.iter_mut().enumerate() {
        for k in db.del_log.drain(..) {
            aof.feed(i, &[&b"DEL"[..], &k]);
        }
    }
}

pub fn bind(addr: SocketAddr) -> io::Result<TcpListener> {
    let sock = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        None,
    )?;
    sock.set_reuse_address(true)?;
    sock.set_nonblocking(true)?;
    sock.bind(&addr.into())?;
    sock.listen(1024)?;
    Ok(TcpListener::from_std(sock.into()))
}

impl EventLoop {
    pub fn new(listener: TcpListener) -> io::Result<Self> {
        Self::with_clock(listener, Box::new(SystemClock))
    }

    pub fn with_clock(mut listener: TcpListener, clock: Box<dyn Clock>) -> io::Result<Self> {
        let poll = Poll::new()?;
        poll.registry()
            .register(&mut listener, LISTENER, Interest::READABLE)?;
        let mut dbs: Vec<Db> = (0..NUM_DBS).map(|_| Db::new()).collect();
        let lru = evict::lru_clock_now(clock.now_ms());
        dbs.iter_mut().for_each(|d| d.set_lru_clock(lru));
        Ok(EventLoop {
            poll,
            listener,
            conns: Slab::new(),
            dbs,
            table: CommandTable::new(),
            clock,
            last_cron: Instant::now(),
            pending_writes: Vec::new(),
            resume: Vec::new(),
            to_close: Vec::new(),
            aof: None,
            want_rewrite: false,
            evictor: Evictor::new(),
            pubsub: PubSub::default(),
            blocked: HashSet::new(),
        })
    }

    /// All databases (startup loading).
    pub fn dbs_mut(&mut self) -> &mut [Db] {
        &mut self.dbs
    }

    /// Replay the AOF into the databases (startup, before `enable_aof`).
    pub fn load_aof(&mut self, cfg: &AofConfig) -> Result<aof::LoadStats, String> {
        aof::load(&cfg.path(), &mut self.dbs, &self.table, &*self.clock)
    }

    /// Start appending to the AOF.
    pub fn enable_aof(&mut self, cfg: AofConfig) -> io::Result<()> {
        self.aof = Some(Aof::open(cfg)?);
        self.dbs.iter_mut().for_each(|d| d.log_deletes = true);
        Ok(())
    }

    /// Turn keys deleted by the server (expiry, eviction) into `DEL` records.
    fn log_deletes(&mut self) {
        let Some(aof) = &mut self.aof else { return };
        log_deletes(aof, &mut self.dbs);
    }

    /// Write the AOF buffer out; replies must not be sent before this returns.
    fn flush_aof(&mut self) {
        if let Some(aof) = &mut self.aof {
            aof.flush();
        }
    }

    pub fn rewrite_aof(&mut self) {
        let Some(aof) = &mut self.aof else {
            eprintln!("rudis: BGREWRITEAOF ignored: appendonly is off");
            return;
        };
        match aof.rewrite(&self.dbs) {
            Ok(s) => eprintln!(
                "rudis: AOF rewrite done: {} keys, {} bytes, paused {:.1} ms",
                s.keys,
                s.bytes,
                s.elapsed.as_secs_f64() * 1000.0
            ),
            Err(e) => eprintln!("rudis: AOF rewrite failed: {e}"),
        }
    }

    pub fn run(&mut self, stop: &Arc<AtomicBool>) -> io::Result<()> {
        let mut events = Events::with_capacity(1024);
        let mut ready: Vec<(usize, bool, bool)> = Vec::new();
        while !stop.load(Ordering::Relaxed) {
            // Do not sleep while some connection still has unprocessed input.
            let timeout = if self.resume.is_empty() {
                let cron = CRON_INTERVAL.saturating_sub(self.last_cron.elapsed());
                match self.next_block_deadline() {
                    Some(d) => {
                        cron.min(Duration::from_millis(d.saturating_sub(self.clock.now_ms())))
                    }
                    None => cron,
                }
            } else {
                Duration::ZERO
            };
            match self.poll.poll(&mut events, Some(timeout)) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }

            self.refresh_time();
            self.timeout_blocked();
            let mut accept = false;
            ready.clear();
            for ev in events.iter() {
                if ev.token() == LISTENER {
                    accept = true;
                } else {
                    let r = ev.is_readable() || ev.is_read_closed() || ev.is_error();
                    ready.push((key_of(ev.token()), r, ev.is_writable()));
                }
            }
            if accept {
                self.accept();
            }
            for &(key, readable, writable) in &ready {
                if !self.conns.contains(key) {
                    continue;
                }
                if writable {
                    self.queue_write(key);
                }
                if readable {
                    self.drive(key, true);
                }
            }
            for key in std::mem::take(&mut self.resume) {
                if let Some(c) = self.conns.get_mut(key) {
                    c.in_resume = false;
                    self.drive(key, true);
                }
            }
            if std::mem::take(&mut self.want_rewrite) {
                self.rewrite_aof();
            }
            self.flush_aof();
            self.flush_pending();
            self.close_dead();
            if self.last_cron.elapsed() >= CRON_INTERVAL {
                self.cron();
            }
        }
        Ok(())
    }

    /// Read the clock once; every command of this iteration sees the same time.
    fn refresh_time(&mut self) {
        let now = self.clock.now_ms();
        for db in &mut self.dbs {
            db.set_now(now);
        }
    }

    /// Periodic tick (10 Hz): incremental rehash (1 ms total), then active expiry
    /// (25 ms total).
    fn cron(&mut self) {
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
        evict_to_limit(&mut self.evictor, &mut self.dbs);
        self.log_deletes();
        self.flush_aof();
        if let Some(aof) = &mut self.aof {
            aof.tick();
        }
    }

    fn accept(&mut self) {
        loop {
            match self.listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nodelay(true);
                    let entry = self.conns.vacant_entry();
                    let key = entry.key();
                    if self
                        .poll
                        .registry()
                        .register(&mut stream, token_of(key), Interest::READABLE)
                        .is_ok()
                    {
                        let mut conn = Conn::new(stream);
                        conn.state.id = key;
                        entry.insert(conn);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => {
                    // e.g. EMFILE: give up for this iteration.
                    eprintln!("accept error: {e}");
                    break;
                }
            }
        }
    }

    fn queue_write(&mut self, key: usize) {
        let c = &mut self.conns[key];
        if !c.in_pending && !c.dead {
            c.in_pending = true;
            self.pending_writes.push(key);
        }
    }

    fn mark_dead(&mut self, key: usize) {
        let c = &mut self.conns[key];
        if !c.dead {
            c.dead = true;
            self.to_close.push(key);
        }
    }

    /// Read (if `read`) until WouldBlock/budget, then parse and execute commands.
    fn drive(&mut self, key: usize, read: bool) {
        let c = &mut self.conns[key];
        if c.dead || c.closing {
            return;
        }
        let mut more_input = false;
        if read {
            let mut budget = READ_BUDGET;
            loop {
                if budget == 0 {
                    // Edge-triggered: no new event will come, so resume ourselves.
                    more_input = true;
                    break;
                }
                c.inbuf.reserve(READ_CHUNK);
                let len = c.inbuf.len();
                c.inbuf.resize(len + READ_CHUNK, 0);
                let res = c.stream.read(&mut c.inbuf[len..]);
                c.inbuf.truncate(len + *res.as_ref().unwrap_or(&0));
                match res {
                    Ok(0) => {
                        c.eof = true;
                        break;
                    }
                    Ok(m) => {
                        budget = budget.saturating_sub(m);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => {
                        self.mark_dead(key);
                        return;
                    }
                }
            }
        }

        let mut n_cmds = 0;
        loop {
            let c = &mut self.conns[key];
            // A blocked client does not run the rest of its pipeline until it is woken up.
            if c.state.blocked.is_some() {
                break;
            }
            if n_cmds >= MAX_CMDS_PER_EVENT {
                more_input = true;
                break;
            }
            match c.parser.parse(&mut c.inbuf) {
                Ok(Some(argv)) => {
                    n_cmds += 1;
                    // maxmemory: evict first; if that fails, commands that may grow memory get OOM.
                    let oom = !evict_to_limit(&mut self.evictor, &mut self.dbs);
                    self.run_for(key, &argv, oom);
                    let c = &mut self.conns[key];
                    if c.state.close {
                        c.closing = true;
                        c.inbuf.clear();
                        break;
                    }
                    if c.out.len() > MAX_OUT_BUF {
                        self.mark_dead(key);
                        return;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    match e {
                        ProtoError::Invalid(m) => c.out.error(&format!("ERR Protocol error: {m}")),
                        ProtoError::TooBig => {
                            c.out.error("ERR Protocol error: invalid bulk length")
                        }
                    }
                    c.closing = true;
                    c.inbuf.clear();
                    break;
                }
            }
        }
        let c = &mut self.conns[key];
        if c.inbuf.is_empty() && c.inbuf.capacity() > SHRINK_ABOVE {
            c.inbuf = BytesMut::new();
        }
        if more_input && !c.closing && !c.in_resume {
            c.in_resume = true;
            self.resume.push(key);
        }
        // A closing conn with leftover input (EOF) still gets its replies flushed.
        if !c.out.is_empty() || c.closing || c.eof {
            self.queue_write(key);
        }
    }

    /// Run one command of connection `key`, log it, apply its effects, then serve clients
    /// blocked on keys it touched (after the command, never from its middle).
    fn run_for(&mut self, key: usize, argv: &[Bytes], oom: bool) {
        let c = &mut self.conns[key];
        let (outcome, effects) = run_command(
            &self.table,
            &mut self.dbs,
            &mut self.pubsub,
            &mut c.state,
            &mut c.out,
            argv,
            oom,
        );
        if c.state.blocked.is_some() && self.blocked.insert(key) {
            cmd::set_blocked_clients(self.blocked.len());
        }
        if let Some(aof) = &mut self.aof {
            // Evictions and expiries not attributed to a command come first.
            log_deletes(aof, &mut self.dbs);
            for (db, cmd) in &outcome.log {
                aof.feed(*db, cmd);
            }
        }
        self.apply_effects(effects);
        self.serve_ready_keys();
    }

    fn apply_effects(&mut self, effects: Vec<Effect>) {
        for e in effects {
            match e {
                Effect::RewriteAof => self.want_rewrite = true,
                Effect::FlushAll { .. } => {}
                Effect::Send { client, data } => {
                    let Some(c) = self.conns.get_mut(client) else {
                        continue;
                    };
                    if c.dead {
                        continue;
                    }
                    c.out.extend_from_slice(&data);
                    if c.out.len() > PUBSUB_OUT_LIMIT {
                        // Slow subscriber: drop it rather than buffer without bound.
                        self.mark_dead(client);
                    } else {
                        self.queue_write(client);
                    }
                }
            }
        }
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
                    let Some(c) = self.conns.get(id) else {
                        continue;
                    };
                    let Some(b) = &c.state.blocked else { continue };
                    if c.dead {
                        continue;
                    }
                    if !self.dbs[dbi].can_serve(&k, b.kind) {
                        break;
                    }
                    self.wake(id);
                }
            }
        }
    }

    /// Unblock `id` and re-run its blocking command (it finds the data now).
    fn wake(&mut self, id: usize) {
        let c = &mut self.conns[id];
        let Some(b) = unblock_client(&mut self.dbs, &mut c.state) else {
            return;
        };
        self.blocked.remove(&id);
        let c = &mut self.conns[id];
        let (outcome, effects) = run_command(
            &self.table,
            &mut self.dbs,
            &mut self.pubsub,
            &mut c.state,
            &mut c.out,
            &b.argv,
            false,
        );
        if c.state.blocked.is_some() {
            self.blocked.insert(id);
        }
        cmd::set_blocked_clients(self.blocked.len());
        if let Some(aof) = &mut self.aof {
            log_deletes(aof, &mut self.dbs);
            for (db, cmd) in &outcome.log {
                aof.feed(*db, cmd);
            }
        }
        self.apply_effects(effects);
        self.after_unblock(id);
    }

    /// A client left the blocked state: flush its reply and continue its pipeline.
    fn after_unblock(&mut self, id: usize) {
        self.queue_write(id);
        let c = &mut self.conns[id];
        if !c.in_resume && !c.dead {
            c.in_resume = true;
            self.resume.push(id);
        }
    }

    /// Earliest deadline of a blocked client (to shorten the poll timeout).
    fn next_block_deadline(&self) -> Option<u64> {
        self.blocked
            .iter()
            .filter_map(|&id| self.conns.get(id)?.state.blocked.as_ref()?.deadline_ms)
            .min()
    }

    /// Blocked clients whose timeout passed get a null reply.
    fn timeout_blocked(&mut self) {
        if self.blocked.is_empty() {
            return;
        }
        let now = self.dbs[0].now();
        let due: Vec<usize> = self
            .blocked
            .iter()
            .copied()
            .filter(|&id| {
                self.conns
                    .get(id)
                    .and_then(|c| c.state.blocked.as_ref()?.deadline_ms)
                    .is_some_and(|d| d <= now)
            })
            .collect();
        for id in due {
            self.blocked.remove(&id);
            let c = &mut self.conns[id];
            if let Some(b) = unblock_client(&mut self.dbs, &mut c.state) {
                if b.null_bulk {
                    c.out.null();
                } else {
                    c.out.null_array();
                }
            }
            self.after_unblock(id);
        }
        cmd::set_blocked_clients(self.blocked.len());
    }

    fn flush_pending(&mut self) {
        for key in std::mem::take(&mut self.pending_writes) {
            let Some(c) = self.conns.get_mut(key) else {
                continue;
            };
            c.in_pending = false;
            if c.dead {
                continue;
            }
            let mut failed = false;
            while !c.out.is_empty() {
                match c.stream.write(&c.out) {
                    Ok(0) => {
                        failed = true;
                        break;
                    }
                    Ok(n) => c.out.advance(n),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => {
                        failed = true;
                        break;
                    }
                }
            }
            if failed {
                self.mark_dead(key);
                continue;
            }
            if c.out.is_empty() {
                if c.out.capacity() > SHRINK_ABOVE {
                    c.out = BytesMut::new();
                }
                if c.closing || (c.eof && !c.in_resume) {
                    self.mark_dead(key);
                    continue;
                }
                if c.want_write {
                    c.want_write = false;
                    if self
                        .poll
                        .registry()
                        .reregister(&mut c.stream, token_of(key), Interest::READABLE)
                        .is_err()
                    {
                        self.mark_dead(key);
                    }
                }
            } else if !c.want_write {
                c.want_write = true;
                if self
                    .poll
                    .registry()
                    .reregister(
                        &mut c.stream,
                        token_of(key),
                        Interest::READABLE | Interest::WRITABLE,
                    )
                    .is_err()
                {
                    self.mark_dead(key);
                }
            }
        }
    }

    fn close_dead(&mut self) {
        for key in std::mem::take(&mut self.to_close) {
            if self.conns.contains(key) {
                let mut c = self.conns.remove(key);
                let _ = self.poll.registry().deregister(&mut c.stream);
                release_client(&mut self.dbs, &mut self.pubsub, &mut c.state);
                if self.blocked.remove(&key) {
                    cmd::set_blocked_clients(self.blocked.len());
                }
                self.resume.retain(|&k| k != key);
            }
        }
    }
}
