use super::conn::Conn;
use crate::clock::{Clock, SystemClock};
use crate::cmd::{CommandTable, Ctx, Effect};
use crate::db::{Db, NUM_DBS};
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
        Ok(EventLoop {
            poll,
            listener,
            conns: Slab::new(),
            dbs: (0..NUM_DBS).map(|_| Db::new()).collect(),
            table: CommandTable::new(),
            clock,
            last_cron: Instant::now(),
            pending_writes: Vec::new(),
            resume: Vec::new(),
            to_close: Vec::new(),
        })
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
                    let (before, rest) = self.dbs.split_at_mut(c.state.db);
                    let (db, after) = rest.split_first_mut().expect("db index in range");
                    let mut ctx = Ctx {
                        db,
                        before,
                        after,
                        out: &mut c.out,
                        client: &mut c.state,
                        dirty: 0,
                        effects: Vec::new(),
                    };
                    self.table.execute(&mut ctx, &argv);
                    for e in ctx.effects {
                        match e {
                            Effect::FlushAll => self.dbs.iter_mut().for_each(|d| {
                                d.clear();
                            }),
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
