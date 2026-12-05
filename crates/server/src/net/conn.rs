//! One client connection: a task on the thread that accepted it. Reads requests, parses every
//! complete command in the buffer, runs them through the router (awaiting each command, or
//! each group of pipelined commands, before the next, so replies stay in order), writes
//! replies, and forwards pub/sub messages pushed by the thread's shard.

use super::router::Step;
use super::server::Router;
use crate::cmd::ClientState;
use crate::shard::PushTx;
use bytes::{Bytes, BytesMut};
use resp::{Parser, ProtoError, RespWrite};
use std::collections::VecDeque;
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

const READ_CHUNK: usize = 16 * 1024;
/// Replies are written once this much is buffered, even in the middle of a pipeline.
const FLUSH_AT: usize = 64 * 1024;
const SHRINK_ABOVE: usize = 1024 * 1024;
/// Commands parsed ahead from the input buffer (a pipeline) before running them.
const MAX_QUEUE: usize = 1024;

/// Client ids are unique across threads (blocking queues and WATCH lists use them).
static NEXT_ID: AtomicUsize = AtomicUsize::new(1);

/// A fresh client id (also for the replica's pseudo-clients).
pub fn next_client_id() -> usize {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

pub async fn serve(mut stream: TcpStream, r: Rc<Router>) {
    let id = next_client_id();
    let (tx, mut push_rx) = mpsc::unbounded_channel();
    let pending = Arc::new(AtomicUsize::new(0));
    r.local
        .borrow_mut()
        .register_client(id, PushTx::new(tx, Arc::clone(&pending)));
    let mut client = ClientState {
        id,
        ..Default::default()
    };
    let _ = run(&mut stream, &r, &mut client, &mut push_rx, &pending).await;
    // Disconnect: forget watches (possibly on other shards), subscriptions, the output channel.
    client.multi = None;
    let _ = r.release_watches(&mut client).await;
    r.local.borrow_mut().unregister_client(&mut client);
}

/// Write the replies gathered so far. The local shard's AOF buffer goes to disk first: a
/// fast-path command must not be acknowledged before it is logged.
async fn write_out(stream: &mut TcpStream, r: &Router, out: &mut BytesMut) -> io::Result<()> {
    r.flush_local();
    if !out.is_empty() {
        stream.write_all(out).await?;
        out.clear();
        if out.capacity() > SHRINK_ABOVE {
            *out = BytesMut::new();
        }
    }
    Ok(())
}

async fn run(
    stream: &mut TcpStream,
    r: &Router,
    client: &mut ClientState,
    push_rx: &mut mpsc::UnboundedReceiver<Bytes>,
    pending: &AtomicUsize,
) -> io::Result<()> {
    let mut inbuf = BytesMut::with_capacity(READ_CHUNK);
    let mut out = BytesMut::new();
    let mut parser = Parser::new();
    let mut eof = false;
    // Commands parsed but not run yet (a pipeline; the router may group them per shard).
    let mut queue: VecDeque<Vec<Bytes>> = VecDeque::new();
    loop {
        // Run every complete command in the buffer.
        loop {
            let mut perr = None;
            while queue.len() < MAX_QUEUE {
                match parser.parse(&mut inbuf) {
                    Ok(Some(argv)) => queue.push_back(argv),
                    Ok(None) => break,
                    Err(e) => {
                        perr = Some(e);
                        break;
                    }
                }
            }
            if queue.is_empty() && perr.is_none() {
                break;
            }
            while !queue.is_empty() {
                if queue.front().is_some_and(|a| is_psync(a)) {
                    // A replica (stage 11C): this connection becomes its stream.
                    write_out(stream, r, &mut out).await?;
                    let argv = queue.pop_front().expect("checked");
                    return crate::repl::master::serve(stream, r, argv, &mut inbuf).await;
                }
                match r.dispatch_next(client, &mut queue, &mut out).await {
                    Step::Done => {}
                    Step::Closed => return Ok(()),
                    Step::Blocked(mut rx, shard) => {
                        // Replies before the blocking command go out now; the rest of the
                        // pipeline waits until it is served, times out or the peer leaves.
                        write_out(stream, r, &mut out).await?;
                        loop {
                            inbuf.reserve(READ_CHUNK);
                            tokio::select! {
                                reply = &mut rx => {
                                    match reply {
                                        Ok(b) => out.extend_from_slice(&b),
                                        Err(_) => return Ok(()),
                                    }
                                    break;
                                }
                                n = stream.read_buf(&mut inbuf) => {
                                    if !matches!(n, Ok(m) if m > 0) {
                                        r.cancel_blocked(shard, client.id).await;
                                        return Ok(());
                                    }
                                }
                            }
                        }
                    }
                    Step::BlockedMulti(w) => {
                        write_out(stream, r, &mut out).await?;
                        let id = client.id;
                        let served = {
                            let wait = r.wait_multi(&w, client, &mut out);
                            tokio::pin!(wait);
                            loop {
                                inbuf.reserve(READ_CHUNK);
                                tokio::select! {
                                    ok = &mut wait => break Some(ok),
                                    n = stream.read_buf(&mut inbuf) => {
                                        if !matches!(n, Ok(m) if m > 0) {
                                            break None;
                                        }
                                    }
                                }
                            }
                        };
                        match served {
                            Some(true) => {}
                            Some(false) => return Ok(()),
                            None => {
                                r.cancel_multi(&w, id).await;
                                return Ok(());
                            }
                        }
                    }
                }
                if client.close {
                    write_out(stream, r, &mut out).await?;
                    return Ok(());
                }
                if out.len() >= FLUSH_AT {
                    write_out(stream, r, &mut out).await?;
                }
            }
            if let Some(e) = perr {
                match e {
                    ProtoError::Invalid(m) => out.error(&format!("ERR Protocol error: {m}")),
                    ProtoError::TooBig => out.error("ERR Protocol error: invalid bulk length"),
                }
                write_out(stream, r, &mut out).await?;
                return Ok(());
            }
        }
        write_out(stream, r, &mut out).await?;
        if eof {
            return Ok(());
        }
        if inbuf.is_empty() && inbuf.capacity() > SHRINK_ABOVE {
            inbuf = BytesMut::with_capacity(READ_CHUNK);
        }
        inbuf.reserve(READ_CHUNK);
        tokio::select! {
            n = stream.read_buf(&mut inbuf) => match n {
                Ok(0) => eof = true,
                Ok(_) => {}
                Err(_) => return Ok(()),
            },
            msg = push_rx.recv() => {
                // `None`: the shard dropped this subscriber (output limit).
                let Some(m) = msg else { return Ok(()) };
                let mut n = m.len();
                out.extend_from_slice(&m);
                while out.len() < FLUSH_AT {
                    let Ok(m) = push_rx.try_recv() else { break };
                    n += m.len();
                    out.extend_from_slice(&m);
                }
                write_out(stream, r, &mut out).await?;
                pending.fetch_sub(n, Ordering::Relaxed);
            }
        }
    }
}

/// `PSYNC replid offset [port]`: the connection belongs to a replica from now on.
fn is_psync(argv: &[Bytes]) -> bool {
    argv.len() >= 3 && argv[0].eq_ignore_ascii_case(b"PSYNC")
}
