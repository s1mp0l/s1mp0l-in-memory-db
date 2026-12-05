//! Thread-per-core runtime: N threads, each with a single-threaded Tokio runtime, its own
//! `Shard` and its own listening socket on the shared port (`SO_REUSEPORT`). Threads talk only
//! through `ShardHandle` messages: a closure to run on the target shard and a oneshot reply.

use super::conn;
use crate::shard::{Shard, SnapState};
use crate::txn::{self, TxId, TxKeys};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc as std_mpsc;
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};

/// Period of the shard cron tick (rehash, active expiry, eviction, AOF fsync scheduling).
const CRON_INTERVAL: Duration = Duration::from_millis(100);
/// Jobs run back to back before the shard loop flushes the AOF and releases their replies.
const MAX_BATCH: usize = 256;
/// Time given to one portion of a running snapshot walk between batches of client commands.
const SNAPSHOT_SLICE: Duration = Duration::from_micros(500);
/// Pause of the walk while the snapshot writer's queue is full.
const SNAPSHOT_BACKOFF: Duration = Duration::from_millis(1);

/// Work for a shard, run on its thread. The closure sends its own reply (see `submit`).
pub type ShardFn = Box<dyn FnOnce(&mut Shard) + Send>;

/// Sending side of a shard's queue; cloned into every thread.
#[derive(Clone)]
pub struct ShardHandle {
    tx: mpsc::UnboundedSender<ShardFn>,
    /// Jobs sent but not started yet (INFO `shard_queue_lengths`).
    queued: Arc<AtomicUsize>,
}

impl ShardHandle {
    /// Queue `f` on the shard now; its result arrives on the receiver after the shard has
    /// written its AOF buffer. An error on the receiver means the shard is shutting down.
    pub fn submit<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Shard) -> R + Send + 'static,
    ) -> oneshot::Receiver<R> {
        let (tx, rx) = oneshot::channel();
        self.queued.fetch_add(1, Ordering::Relaxed);
        let job: ShardFn = Box::new(move |s: &mut Shard| {
            let r = f(s);
            s.defer(Box::new(move || {
                let _ = tx.send(r);
            }));
        });
        if self.tx.send(job).is_err() {
            self.queued.fetch_sub(1, Ordering::Relaxed);
        }
        rx
    }

    /// Queue a raw job (it sends its own reply, if any).
    fn send_raw(&self, job: ShardFn) -> bool {
        self.queued.fetch_add(1, Ordering::Relaxed);
        if self.tx.send(job).is_err() {
            self.queued.fetch_sub(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// One hop: run `f` on the shard and wait for its result (`None`: shutting down).
    #[allow(dead_code)] // part of the documented interface; the router uses `submit`
    pub async fn run<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Shard) -> R + Send + 'static,
    ) -> Option<R> {
        self.submit(f).await.ok()
    }

    pub fn queue_len(&self) -> usize {
        self.queued.load(Ordering::Relaxed)
    }
}

/// Per-thread view of the shards: the local one (direct access) and handles to all of them.
pub struct Router {
    pub id: usize,
    pub n: usize,
    pub local: Rc<RefCell<Shard>>,
    pub shards: Arc<Vec<ShardHandle>>,
    /// Wakes the local shard loop (a fast-path command blocked with a deadline).
    pub wake_loop: Rc<Notify>,
    /// While this thread holds the global barrier: a channel to each parked shard.
    parked: Parked,
    /// Running the queued commands of a cross-shard transaction (under the barrier).
    pub in_tx: Cell<bool>,
    /// This router itself (tasks started by a command, such as the replication link, hold it).
    pub me: Weak<Router>,
}

/// The result of a hop: computed in place (local shard) or on its way from another thread.
pub enum Pending<R> {
    Ready(R),
    Wait(oneshot::Receiver<R>),
    /// The shard is shutting down.
    Gone,
}

impl<R> Pending<R> {
    /// `None`: the target shard is shutting down.
    pub async fn get(self) -> Option<R> {
        match self {
            Pending::Ready(r) => Some(r),
            Pending::Wait(rx) => rx.await.ok(),
            Pending::Gone => None,
        }
    }

    /// The result of a hop made under the global barrier (always computed already).
    pub fn now(self) -> Option<R> {
        match self {
            Pending::Ready(r) => Some(r),
            Pending::Gone => None,
            Pending::Wait(_) => panic!("hop not computed in place under the barrier"),
        }
    }
}

impl Router {
    /// Start `f` on shard `i`: in place if it is this thread's shard (no channel), else sent.
    /// Send to several shards first, then `get` the results, to run the hops in parallel.
    pub fn submit<R: Send + 'static>(
        &self,
        i: usize,
        f: impl FnOnce(&mut Shard) -> R + Send + 'static,
    ) -> Pending<R> {
        if i == self.id {
            return Pending::Ready(f(&mut self.local.borrow_mut()));
        }
        if let Some(parked) = &*self.parked.borrow() {
            // Under the barrier: the shard's thread waits for jobs on its park channel; this
            // thread waits for the result (nothing else may run here meanwhile).
            let (tx, rx) = std_mpsc::sync_channel(1);
            let job: ShardFn = Box::new(move |s| {
                let _ = tx.send(f(s));
            });
            let sent = parked[i].as_ref().is_some_and(|p| p.send(job).is_ok());
            return match rx.recv() {
                Ok(r) if sent => Pending::Ready(r),
                _ => Pending::Gone,
            };
        }
        Pending::Wait(self.shards[i].submit(f))
    }

    /// One hop to shard `i` (`None`: shutting down).
    pub async fn on<R: Send + 'static>(
        &self,
        i: usize,
        f: impl FnOnce(&mut Shard) -> R + Send + 'static,
    ) -> Option<R> {
        self.submit(i, f).get().await
    }

    /// Run `f` on every shard in parallel; results in shard order.
    pub async fn all<R: Send + 'static, F>(&self, f: F) -> Option<Vec<R>>
    where
        F: Fn(&mut Shard) -> R + Send + Sync + Clone + 'static,
    {
        let pending: Vec<Pending<R>> = (0..self.n).map(|i| self.submit(i, f.clone())).collect();
        let mut out = Vec::with_capacity(self.n);
        for p in pending {
            out.push(p.get().await?);
        }
        Some(out)
    }

    /// Whether this thread holds the global barrier.
    pub fn in_barrier(&self) -> bool {
        self.parked.borrow().is_some()
    }

    /// Take the global barrier: pause every other shard (each one's thread runs only the jobs
    /// this thread sends on its park channel) and keep this thread's shard to ourselves by
    /// not yielding until `release`. Only one thread holds the barrier at a time (a global
    /// lock taken first), so two barriers never wait for each other. Before parking it takes a
    /// global transaction on every shard (stage 11A), so no cross-shard transaction is halfway
    /// through its hops while the shards are parked. `None`: shutting down.
    ///
    /// Used only where the whole keyspace is needed at one instant: FLUSHDB / FLUSHALL, SAVE,
    /// the cut of BGSAVE / BGREWRITEAOF, and EXEC of a transaction queueing a server-wide
    /// command. Between `barrier` and `release` the caller must not wait on anything else: run the
    /// section with `run_now`, which checks that.
    pub async fn barrier(&self) -> Option<BarrierGuard> {
        assert!(!self.in_barrier(), "the barrier is not reentrant");
        let lock = BARRIER_LOCK.lock().await;
        // Stage 11A: first a global transaction on every shard, so that no transaction is in
        // the middle of its hops while the shards are parked.
        let all: BTreeMap<usize, TxKeys> = (0..self.n).map(|i| (i, Vec::new())).collect();
        let tx = self.tx_begin(all, true).await?;
        let gid = tx.id;
        let mut parked = Vec::with_capacity(self.n);
        let mut acks = Vec::with_capacity(self.n);
        let mut done = Vec::with_capacity(self.n);
        for i in 0..self.n {
            if i == self.id {
                parked.push(None);
                continue;
            }
            let (ptx, prx) = std_mpsc::channel::<ShardFn>();
            let (ack_tx, ack_rx) = oneshot::channel::<()>();
            let (done_tx, done_rx) = oneshot::channel::<()>();
            let park: ShardFn = Box::new(move |s| {
                if ack_tx.send(()).is_err() {
                    return;
                }
                s.begin_barrier();
                // Blocks this shard's thread until the holder drops the sender.
                while let Ok(job) = prx.recv() {
                    job(s);
                }
                s.end_barrier();
                s.tx_release(gid);
                s.flush();
                let _ = done_tx.send(());
            });
            if !self.shards[i].send_raw(park) {
                return None;
            }
            parked.push(Some(ptx));
            acks.push(ack_rx);
            done.push(done_rx);
        }
        // On failure `parked` is dropped here: the shards already parked resume.
        for a in acks {
            a.await.ok()?;
        }
        self.local.borrow_mut().begin_barrier();
        *self.parked.borrow_mut() = Some(parked);
        Some(BarrierGuard {
            _lock: lock,
            parked: Rc::clone(&self.parked),
            done: std::mem::take(&mut done),
            tx,
        })
    }

    /// Resume the other shards and wait until each has written its AOF buffer.
    pub async fn release(&self, mut g: BarrierGuard) -> bool {
        {
            let mut s = self.local.borrow_mut();
            s.end_barrier();
            s.tx_release(g.tx.id);
        }
        // The parked shards release the global transaction as they resume.
        g.tx.open = false;
        self.parked.borrow_mut().take();
        let mut ok = true;
        for d in std::mem::take(&mut g.done) {
            ok &= d.await.is_ok();
        }
        ok
    }

    /// Stage 11A: schedule a transaction on the shards of `keys` (with its intents there) and
    /// wait until it is active on all of them; its hops may then run (with `ClientState::tx`
    /// or `TxGuard::id`). Rejected somewhere (a conflicting transaction with a larger id is
    /// already active there): cancelled everywhere and scheduled again with a new id. `global`:
    /// conflicts with every key (the global barrier). `None`: shutting down.
    pub async fn tx_begin(&self, keys: BTreeMap<usize, TxKeys>, global: bool) -> Option<TxGuard> {
        loop {
            let id = txn::next_txid();
            let g = TxGuard {
                id,
                shards: keys.keys().copied().collect(),
                handles: Arc::clone(&self.shards),
                open: true,
            };
            let mut pending = Vec::with_capacity(keys.len());
            for (&s, ks) in &keys {
                let (ntx, nrx) = oneshot::channel();
                let ks = ks.clone();
                let p = self.submit(s, move |sh| sh.tx_schedule(id, ks, global, ntx));
                pending.push((p, nrx));
            }
            let mut active = Vec::with_capacity(pending.len());
            let mut rejected = false;
            for (p, nrx) in pending {
                match p.get().await? {
                    true => active.push(nrx),
                    false => rejected = true,
                }
            }
            if rejected {
                if !self.tx_end(g).await {
                    return None;
                }
                continue;
            }
            for a in active {
                a.await.ok()?;
            }
            return Some(g);
        }
    }

    /// The final hop of a transaction: release it on every shard (in parallel).
    pub async fn tx_end(&self, mut g: TxGuard) -> bool {
        g.open = false;
        let id = g.id;
        let pending: Vec<Pending<()>> = g
            .shards
            .iter()
            .map(|&s| self.submit(s, move |sh| sh.tx_release(id)))
            .collect();
        let mut ok = true;
        for p in pending {
            ok &= p.get().await.is_some();
        }
        ok
    }

    /// Write the local shard's AOF buffer and release its deferred replies.
    pub fn flush_local(&self) {
        self.local.borrow_mut().flush();
    }
}

/// A transaction scheduled on some shards (stage 11A). Normally ended by `Router::tx_end` or
/// by a final hop that releases it (then `release_by_hops`); if it is dropped while still open
/// (the connection went away while it waited, or a panic) every shard releases it from its
/// queue.
pub struct TxGuard {
    pub id: TxId,
    shards: Vec<usize>,
    handles: Arc<Vec<ShardHandle>>,
    open: bool,
}

impl TxGuard {
    /// Its final hops (already sent) release it on every shard.
    pub fn release_by_hops(mut self) {
        self.open = false;
    }
}

impl Drop for TxGuard {
    fn drop(&mut self) {
        if self.open {
            let id = self.id;
            for &s in &self.shards {
                drop(self.handles[s].submit(move |sh| sh.tx_release(id)));
            }
        }
    }
}

/// Held while a thread holds the global barrier.
static BARRIER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Park channels of the other shards while this thread holds the barrier.
type Parked = Rc<RefCell<Option<Vec<Option<std_mpsc::Sender<ShardFn>>>>>>;

pub struct BarrierGuard {
    _lock: tokio::sync::MutexGuard<'static, ()>,
    parked: Parked,
    done: Vec<oneshot::Receiver<()>>,
    /// The global transaction taken first.
    tx: TxGuard,
}

impl Drop for BarrierGuard {
    fn drop(&mut self) {
        // Normally `release` did this already; after a panic in the section it resumes the
        // other shards (dropping their park channels).
        self.parked.borrow_mut().take();
    }
}

/// Run a section that must complete without waiting (under the global barrier every hop is
/// computed in place). Panics if it would wait: that would let other tasks of this thread
/// touch the local shard in the middle of the section.
pub fn run_now<F: Future>(f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match f.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(r) => r,
        std::task::Poll::Pending => panic!("a barrier section waited"),
    }
}

/// Bind one listening socket per thread on `addr` (`SO_REUSEPORT`; the kernel spreads new
/// connections over them). With port 0 the first socket picks the port, the others follow.
pub fn bind_all(addr: SocketAddr, n: usize) -> io::Result<Vec<std::net::TcpListener>> {
    // SO_REUSEPORT would let us share the port with another process that also sets it (another
    // test server, say). Probe with a plain socket first so a busy port still fails.
    if addr.port() != 0 {
        drop(bind_one(addr, false)?);
    }
    let first = bind_one(addr, true)?;
    let addr = first.local_addr()?;
    let mut v = vec![first];
    for _ in 1..n {
        v.push(bind_one(addr, true)?);
    }
    Ok(v)
}

fn bind_one(addr: SocketAddr, reuse_port: bool) -> io::Result<std::net::TcpListener> {
    let sock = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        None,
    )?;
    sock.set_reuse_address(true)?;
    if reuse_port {
        sock.set_reuse_port(true)?;
    }
    sock.set_nonblocking(true)?;
    sock.bind(&addr.into())?;
    sock.listen(1024)?;
    Ok(sock.into())
}

/// Channels for `n` shards: the handles (shared by all threads) and the receivers.
pub fn channels(n: usize) -> (Vec<ShardHandle>, Vec<mpsc::UnboundedReceiver<ShardFn>>) {
    (0..n)
        .map(|_| {
            let (tx, rx) = mpsc::unbounded_channel();
            (
                ShardHandle {
                    tx,
                    queued: Arc::new(AtomicUsize::new(0)),
                },
                rx,
            )
        })
        .unzip()
}

/// Body of shard thread `shard.id`: accept connections and run the shard loop until a
/// shutdown message arrives. Dropping the shard at the end flushes and fsyncs its AOF.
pub fn run_thread(
    shard: Shard,
    rx: mpsc::UnboundedReceiver<ShardFn>,
    listener: std::net::TcpListener,
    shards: Arc<Vec<ShardHandle>>,
) -> io::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let local = tokio::task::LocalSet::new();
    let id = shard.id;
    let n = shard.n;
    local.block_on(&rt, async move {
        let listener = tokio::net::TcpListener::from_std(listener)?;
        let router = Rc::new_cyclic(|me| Router {
            id,
            n,
            local: Rc::new(RefCell::new(shard)),
            shards,
            wake_loop: Rc::new(Notify::new()),
            parked: Rc::new(RefCell::new(None)),
            in_tx: Cell::new(false),
            me: me.clone(),
        });
        tokio::task::spawn_local(accept_loop(listener, Rc::clone(&router)));
        // `--replicaof`: the link task runs on the first shard thread.
        if id == 0
            && let Some((epoch, host, port)) = crate::repl::take_initial()
        {
            tokio::task::spawn_local(crate::repl::replica::run(
                Rc::clone(&router),
                epoch,
                host,
                port,
            ));
        }
        shard_loop(&router, rx).await;
        Ok::<(), io::Error>(())
    })
}

async fn accept_loop(listener: tokio::net::TcpListener, router: Rc<Router>) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let _ = stream.set_nodelay(true);
                tokio::task::spawn_local(conn::serve(stream, Rc::clone(&router)));
            }
            Err(e) => {
                // e.g. EMFILE: back off a little.
                eprintln!("accept error: {e}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

/// Sleep until `deadline_ms` (unix ms) by the shard clock, or forever.
fn sleep_until_ms(deadline_ms: Option<u64>, now_ms: u64) -> impl Future<Output = ()> {
    let at = deadline_ms
        .map(|d| tokio::time::Instant::now() + Duration::from_millis(d.saturating_sub(now_ms)));
    async move {
        match at {
            Some(t) => tokio::time::sleep_until(t).await,
            None => std::future::pending().await,
        }
    }
}

/// The shard loop: run closures from other threads in batches (then write the AOF and send
/// the replies), the cron tick, blocked-client timeouts, and portions of a running snapshot
/// (stage 10) interleaved with all of that.
async fn shard_loop(router: &Router, mut rx: mpsc::UnboundedReceiver<ShardFn>) {
    let queued = Arc::clone(&router.shards[router.id].queued);
    let mut cron = tokio::time::interval(CRON_INTERVAL);
    cron.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let (deadline, now, snapshot) = {
            let s = router.local.borrow();
            (s.next_block_deadline(), s.now_ms(), s.snapshot_state())
        };
        tokio::select! {
            job = rx.recv() => {
                let Some(job) = job else { break };
                let mut s = router.local.borrow_mut();
                queued.fetch_sub(1, Ordering::Relaxed);
                job(&mut s);
                for _ in 1..MAX_BATCH {
                    match rx.try_recv() {
                        Ok(job) => {
                            queued.fetch_sub(1, Ordering::Relaxed);
                            job(&mut s);
                        }
                        Err(_) => break,
                    }
                }
                s.flush();
                if s.stopping {
                    break;
                }
            }
            _ = cron.tick() => router.local.borrow_mut().cron(),
            _ = sleep_until_ms(deadline, now) => {
                let mut s = router.local.borrow_mut();
                s.timeout_blocked();
            }
            _ = router.wake_loop.notified() => {}
            // A running snapshot: one portion of the walk, then let the connection tasks of
            // this thread (fast-path commands) and queued jobs run before the next one; wait a
            // little when the writer is behind.
            _ = snapshot_turn(snapshot), if snapshot != SnapState::Idle => {
                router.local.borrow_mut().snapshot_step(SNAPSHOT_SLICE);
            }
        }
    }
}

/// When the next portion of a running snapshot may run: after the other ready tasks of this
/// thread, or after a short sleep when the writer's queue is full.
async fn snapshot_turn(state: SnapState) {
    match state {
        SnapState::Waiting => tokio::time::sleep(SNAPSHOT_BACKOFF).await,
        _ => tokio::task::yield_now().await,
    }
}
