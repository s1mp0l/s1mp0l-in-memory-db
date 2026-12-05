//! The master's side of a replication link: a client connection that sent `PSYNC` becomes the
//! stream to that replica.

use super::backlog::{self, TAG_END, TAG_SNAP};
use super::{KILL_REPLICAS, Registration, SyncKind};
use crate::net::server::{Router, run_now};
use crate::persist::job::{self, Chunk};
use crate::shard::SnapState;
use bytes::{Buf, Bytes, BytesMut};
use resp::Parser;
use std::io;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

/// Bytes queued for the socket before the stream stops pulling more (snapshot or backlog).
const OUT_HIGH: usize = 4 * 1024 * 1024;
/// Command stream held back while the snapshot is still being sent: beyond this the full sync
/// is abandoned (the replica reconnects and starts over), like Redis's
/// `client-output-buffer-limit replica` hard limit.
const HELD_LIMIT: usize = 512 * 1024 * 1024;

/// Serve a replica on `stream` after its `PSYNC <replid> <offset> [port]` (`argv`) until it
/// disconnects or is dropped. `inbuf` holds what it sent after `PSYNC` (acknowledgements).
pub async fn serve(
    stream: &mut TcpStream,
    r: &Router,
    argv: Vec<Bytes>,
    inbuf: &mut BytesMut,
) -> io::Result<()> {
    if super::is_replica() {
        stream
            .write_all(b"-ERR this server is a replica (chained replication is not supported)\r\n")
            .await?;
        return Ok(());
    }
    let replid = String::from_utf8_lossy(&argv[1]).into_owned();
    let off: Option<u64> = std::str::from_utf8(&argv[2])
        .ok()
        .and_then(|s| s.parse().ok());
    let port: u16 = argv
        .get(3)
        .and_then(|p| std::str::from_utf8(p).ok())
        .and_then(|p| p.parse().ok())
        .unwrap_or(0);
    let ip = stream
        .peer_addr()
        .map(|a| a.ip().to_string())
        .unwrap_or_default();
    let reg = Registration::new(ip, port);
    let kill = KILL_REPLICAS.notified();
    tokio::pin!(kill);
    // From now on every shard log appends to the ring (if it has a log; a full sync below
    // gives one to every shard).
    backlog::activate();
    let mine = super::replid();
    let start;
    let mut snap: Option<mpsc::Receiver<(usize, Chunk)>> = None;
    let mut sync_guard = None;
    match off {
        Some(o) if replid == mine && backlog::contains(o) => {
            stream
                .write_all(format!("+CONTINUE {mine}\r\n").as_bytes())
                .await?;
            super::count_sync(SyncKind::PartialOk);
            eprintln!("rudis: replication: partial resync from offset {o}");
            reg.set_online(o);
            start = o;
        }
        _ => {
            if replid != "?" {
                super::count_sync(SyncKind::PartialErr);
            }
            let Some((cut, rx, guard)) = start_full_sync(r).await else {
                return Ok(());
            };
            stream
                .write_all(format!("+FULLRESYNC {mine} {cut} {}\r\n", r.n).as_bytes())
                .await?;
            super::count_sync(SyncKind::Full);
            eprintln!("rudis: replication: full sync from offset {cut}");
            start = cut;
            snap = Some(rx);
            sync_guard = Some(guard);
        }
    }
    let (mut rd, mut wr) = stream.split();
    let mut out = BytesMut::new();
    let mut feed_off = start;
    // The command stream after the cut, held while the snapshot is being sent.
    let mut held: Vec<u8> = Vec::new();
    let mut finished = 0;
    let mut end_rx = backlog::subscribe();
    let mut parser = Parser::new();
    loop {
        end_rx.borrow_and_update();
        let in_sync = snap.is_some();
        if in_sync {
            let Some(v) = backlog::read(feed_off, usize::MAX) else {
                eprintln!("rudis: replication: the backlog lost data needed by a syncing replica");
                return Ok(());
            };
            feed_off += v.len() as u64;
            held.extend_from_slice(&v);
            if held.len() > HELD_LIMIT {
                eprintln!("rudis: replication: too much written during the full sync; dropping the replica");
                return Ok(());
            }
        } else if out.len() < OUT_HIGH {
            let Some(v) = backlog::read(feed_off, OUT_HIGH - out.len()) else {
                eprintln!("rudis: replication: replica too slow, its offset left the backlog");
                return Ok(());
            };
            feed_off += v.len() as u64;
            out.extend_from_slice(&v);
        }
        tokio::select! {
            biased;
            _ = &mut kill => return Ok(()),
            n = rd.read_buf(inbuf) => {
                if n? == 0 {
                    return Ok(());
                }
                while let Ok(Some(a)) = parser.parse(inbuf) {
                    if a.len() == 3
                        && a[0].eq_ignore_ascii_case(b"REPLCONF")
                        && a[1].eq_ignore_ascii_case(b"ACK")
                        && let Some(o) = std::str::from_utf8(&a[2]).ok().and_then(|s| s.parse().ok())
                    {
                        reg.ack(o);
                    }
                }
            }
            res = wr.write(&out), if !out.is_empty() => {
                let k = res?;
                out.advance(k);
                if out.is_empty() && out.capacity() > 2 * OUT_HIGH {
                    out = BytesMut::new();
                }
            }
            c = recv_opt(&mut snap), if in_sync && out.len() < OUT_HIGH => match c {
                Some((i, Chunk::Data(b))) => {
                    out.extend_from_slice(&backlog::header(TAG_SNAP, i, b.len()));
                    out.extend_from_slice(&b);
                }
                Some((_, Chunk::Finish { .. })) => {
                    finished += 1;
                    if finished == r.n {
                        out.extend_from_slice(&backlog::header(TAG_END, 0, 0));
                        out.extend_from_slice(&held);
                        held = Vec::new();
                        snap = None;
                        sync_guard.take();
                        reg.set_online(start);
                    }
                }
                // Every shard stopped before finishing (shutting down).
                None => return Ok(()),
            },
            _ = end_rx.changed(), if in_sync || out.len() < OUT_HIGH => {}
        }
    }
}

async fn recv_opt<T>(rx: &mut Option<mpsc::Receiver<T>>) -> Option<T> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

/// Clears the "replication snapshot running" mark of the job registry.
struct SyncGuard;

impl Drop for SyncGuard {
    fn drop(&mut self) {
        job::end_sync();
    }
}

/// Start the snapshot of a full sync: one at a time, and not while BGSAVE / BGREWRITEAOF runs
/// (a shard walks one snapshot at a time). Under the global barrier every shard gets a log (the
/// command stream must exist even with appendonly off), writes out what it logged before the
/// cut, and takes its cut; the offset after that is where the replica's stream starts.
/// Returns the cut offset and the records of every shard, tagged with the shard.
async fn start_full_sync(r: &Router) -> Option<(u64, mpsc::Receiver<(usize, Chunk)>, SyncGuard)> {
    while !job::try_begin_sync() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let guard = SyncGuard;
    loop {
        let (ttx, trx) = mpsc::channel::<(usize, Chunk)>(64);
        let mut txs = Vec::with_capacity(r.n);
        for i in 0..r.n {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Chunk>(job::QUEUE);
            let ttx = ttx.clone();
            std::thread::Builder::new()
                .name(format!("repl-snap-{i}"))
                .spawn(move || {
                    while let Ok(c) = rx.recv() {
                        if ttx.blocking_send((i, c)).is_err() {
                            break;
                        }
                    }
                })
                .ok()?;
            txs.push(tx);
        }
        drop(ttx);
        let g = r.barrier().await?;
        // A snapshot that was abandoned (an earlier replica went away) may still be winding
        // down on some shard.
        let idle = run_now(r.all(|s| s.snapshot_state() == SnapState::Idle))?;
        if idle.iter().all(|&b| b) {
            for (i, tx) in txs.into_iter().enumerate() {
                r.submit(i, move |s| s.start_sync(tx)).now()?;
            }
            let cut = backlog::end();
            if !r.release(g).await {
                return None;
            }
            return Some((cut, trx, guard));
        }
        if !r.release(g).await {
            return None;
        }
        drop(txs);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
