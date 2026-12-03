//! Thread-per-core runtime: N threads, each with a single-threaded Tokio runtime, its own
//! `Shard` and its own listening socket on the shared port (`SO_REUSEPORT`). Threads talk only
//! through `ShardHandle` messages: a closure to run on the target shard and a oneshot reply.

use super::conn;
use crate::shard::Shard;
use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};

/// Period of the shard cron tick (rehash, active expiry, eviction, AOF fsync scheduling).
const CRON_INTERVAL: Duration = Duration::from_millis(100);
/// Jobs run back to back before the shard loop flushes the AOF and releases their replies.
const MAX_BATCH: usize = 256;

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
}

/// The result of a hop: computed in place (local shard) or on its way from another thread.
pub enum Pending<R> {
    Ready(R),
    Wait(oneshot::Receiver<R>),
}

impl<R> Pending<R> {
    /// `None`: the target shard is shutting down.
    pub async fn get(self) -> Option<R> {
        match self {
            Pending::Ready(r) => Some(r),
            Pending::Wait(rx) => rx.await.ok(),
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
            Pending::Ready(f(&mut self.local.borrow_mut()))
        } else {
            Pending::Wait(self.shards[i].submit(f))
        }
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

    /// Write the local shard's AOF buffer and release its deferred replies.
    pub fn flush_local(&self) {
        self.local.borrow_mut().flush();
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
        let router = Rc::new(Router {
            id,
            n,
            local: Rc::new(RefCell::new(shard)),
            shards,
            wake_loop: Rc::new(Notify::new()),
        });
        tokio::task::spawn_local(accept_loop(listener, Rc::clone(&router)));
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
/// the replies), the cron tick, and blocked-client timeouts.
async fn shard_loop(router: &Router, mut rx: mpsc::UnboundedReceiver<ShardFn>) {
    let queued = Arc::clone(&router.shards[router.id].queued);
    let mut cron = tokio::time::interval(CRON_INTERVAL);
    cron.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let (deadline, now) = {
            let s = router.local.borrow();
            (s.next_block_deadline(), s.now_ms())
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
        }
    }
}
