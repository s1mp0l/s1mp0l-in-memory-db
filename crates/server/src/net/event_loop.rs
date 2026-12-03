use super::conn::Conn;
use crate::clock::{Clock, SystemClock};
use crate::cmd::{CmdFlags, CommandTable, Effect, Outcome, run_command};
use crate::config;
use crate::db::{Db, NUM_DBS};
use crate::evict::{self, Evictor};
use crate::mem;
use crate::persist::aof::{self, Aof, AofConfig};
use bytes::{Buf, BytesMut};
use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token};
use resp::{ProtoError, RespWrite};
use slab::Slab;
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
                CRON_INTERVAL.saturating_sub(self.last_cron.elapsed())
            } else {
                Duration::ZERO
            };
            match self.poll.poll(&mut events, Some(timeout)) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }

            self.refresh_time();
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
                        entry.insert(Conn::new(stream));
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
            if n_cmds >= MAX_CMDS_PER_EVENT {
                more_input = true;
                break;
            }
            match c.parser.parse(&mut c.inbuf) {
                Ok(Some(argv)) => {
                    n_cmds += 1;
                    // maxmemory: evict first; if that fails, refuse commands that may grow memory.
                    let refused = !evict_to_limit(&mut self.evictor, &mut self.dbs)
                        && argv
                            .first()
                            .and_then(|n| self.table.lookup(n))
                            .is_some_and(|s| s.flags.contains(CmdFlags::DENYOOM));
                    let (outcome, effects) = if refused {
                        c.out.error(evict::ERR_OOM);
                        (Outcome::none(), Vec::new())
                    } else {
                        run_command(&self.table, &mut self.dbs, &mut c.state, &mut c.out, &argv)
                    };
                    if let Some(aof) = &mut self.aof {
                        // Evicted and lazily expired keys were deleted before the command's own
                        // change.
                        log_deletes(aof, &mut self.dbs);
                        if outcome.is_logged_write() {
                            match &outcome.rewrite {
                                Some(cmds) => cmds.iter().for_each(|cmd| aof.feed(c.state.db, cmd)),
                                None => aof.feed(c.state.db, &argv),
                            }
                        }
                    }
                    for e in effects {
                        match e {
                            Effect::RewriteAof => self.want_rewrite = true,
                            Effect::FlushAll { .. } => {}
                        }
                    }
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
                self.resume.retain(|&k| k != key);
            }
        }
    }
}
