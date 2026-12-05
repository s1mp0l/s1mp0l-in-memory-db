//! The replica's side: a task (on the thread that ran `REPLICAOF`) that keeps a link to the
//! master, loads the snapshot of a full sync and applies the command stream.

use super::backlog::{self, HEADER, TAG_END, TAG_FEED, TAG_SNAP};
use super::{LINK_RESET, Link};
use crate::cmd::ClientState;
use crate::net::router::Step;
use crate::net::server::{Pending, Router};
use crate::persist::snapshot::deserialize_entry;
use crate::shard::{KeyState, shard_of};
use bytes::{Bytes, BytesMut};
use resp::Parser;
use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::futures::Notified;

const RETRY: Duration = Duration::from_millis(100);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Acknowledge the applied offset at most this often while data flows (and on a timer).
const ACK_EVERY: Duration = Duration::from_millis(10);
const READ_CHUNK: usize = 256 * 1024;

/// What the replica keeps across links to the same master.
struct Applier {
    /// One pseudo-client per master shard: each stream has its own selected database and
    /// `MULTI` state.
    clients: Vec<ClientState>,
    master_n: usize,
    replid: String,
    /// Offset of the next frame of the stream (everything before it is applied).
    offset: u64,
    /// A full sync completed: a reconnect may continue from `offset`.
    synced: bool,
    /// Times the link came up.
    ups: u64,
}

fn master_client() -> ClientState {
    ClientState {
        id: crate::net::conn::next_client_id(),
        master: true,
        deny_blocking: true,
        ..Default::default()
    }
}

/// The link task of `REPLICAOF host port` generation `epoch`: connect, sync, apply; reconnect
/// after a failure; exit when `REPLICAOF` changes.
pub async fn run(r: Rc<Router>, epoch: u64, host: String, port: u16) {
    let mut ap = Applier {
        clients: Vec::new(),
        master_n: 0,
        replid: String::new(),
        offset: 0,
        synced: false,
        ups: 0,
    };
    // Failed attempts in a row (no link reached `Up`): the retry delay doubles up to 1.6 s.
    let mut fails: u32 = 0;
    loop {
        let ups = ap.ups;
        let reset = LINK_RESET.notified();
        tokio::pin!(reset);
        reset.as_mut().enable();
        if super::link_epoch() != epoch {
            return;
        }
        super::set_link(epoch, Link::Connecting);
        match session(&r, epoch, &host, port, &mut ap, reset.as_mut()).await {
            Ok(()) => {}
            Err(e) => {
                if super::link_epoch() == epoch {
                    eprintln!("rudis: replication: link to {host}:{port}: {e}");
                }
            }
        }
        super::set_link(epoch, Link::Down);
        if super::link_epoch() != epoch {
            return;
        }
        fails = if ap.ups > ups { 0 } else { fails + 1 };
        tokio::time::sleep(RETRY * (1 << fails.saturating_sub(1).min(4))).await;
    }
}

fn proto(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

async fn read_line(s: &mut TcpStream, buf: &mut BytesMut) -> io::Result<String> {
    loop {
        if let Some(p) = buf.windows(2).position(|w| w == b"\r\n") {
            let line = buf.split_to(p + 2);
            return Ok(String::from_utf8_lossy(&line[..p]).into_owned());
        }
        if buf.len() > 4096 {
            return Err(proto("reply line too long"));
        }
        if s.read_buf(buf).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
}

fn encode(args: &[&[u8]]) -> Vec<u8> {
    let mut v = Vec::new();
    crate::persist::aof::encode_command(&mut v, args);
    v
}

/// One connection to the master. `Ok`: the link was reset on purpose.
async fn session(
    r: &Router,
    epoch: u64,
    host: &str,
    port: u16,
    ap: &mut Applier,
    mut reset: Pin<&mut Notified<'_>>,
) -> io::Result<()> {
    let mut stream = tokio::select! {
        _ = reset.as_mut() => return Ok(()),
        s = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect((host, port))) => {
            s.map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??
        }
    };
    let _ = stream.set_nodelay(true);
    let (id, off) = if ap.synced {
        (ap.replid.clone(), ap.offset.to_string())
    } else {
        ("?".to_string(), "-1".to_string())
    };
    let me = super::port().to_string();
    stream
        .write_all(&encode(&[
            b"PSYNC",
            id.as_bytes(),
            off.as_bytes(),
            me.as_bytes(),
        ]))
        .await?;
    let mut buf = BytesMut::with_capacity(READ_CHUNK);
    let line = tokio::select! {
        _ = reset.as_mut() => return Ok(()),
        l = read_line(&mut stream, &mut buf) => l?,
    };
    let words: Vec<&str> = line.split(' ').collect();
    let mut loading = false;
    let mut loaded = 0u64;
    let started = Instant::now();
    match words.as_slice() {
        ["+FULLRESYNC", id, off, n] => {
            let (Ok(off), Ok(n)) = (off.parse::<u64>(), n.parse::<usize>()) else {
                return Err(proto(format!("bad reply {line:?}")));
            };
            super::set_link(epoch, Link::Sync);
            ap.synced = false;
            ap.replid = id.to_string();
            ap.offset = off;
            ap.master_n = n.max(1);
            ap.clients = (0..ap.master_n).map(|_| master_client()).collect();
            // The new data set replaces the old one.
            let mut c = master_client();
            let mut out = BytesMut::new();
            if let Step::Closed = r
                .dispatch(&mut c, vec![Bytes::from_static(b"FLUSHALL")], &mut out)
                .await
            {
                return Err(proto("shutting down"));
            }
            super::set_applied(epoch, &ap.replid, ap.offset);
            loading = true;
            eprintln!("rudis: replication: full sync from {host}:{port} ({n} master shards)");
        }
        ["+CONTINUE", ..] if ap.synced => {
            super::set_link(epoch, Link::Up);
            ap.ups += 1;
            eprintln!(
                "rudis: replication: partial resync from {host}:{port} at offset {}",
                ap.offset
            );
        }
        _ => return Err(proto(format!("master refused the sync: {line}"))),
    }
    super::touch_io(epoch);
    let mut acked = u64::MAX;
    let mut last_ack = Instant::now();
    let mut tick = tokio::time::interval(ACK_EVERY * 5);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        // Every complete frame in the buffer.
        while buf.len() >= HEADER {
            let (tag, shard, len) = backlog::parse_header(&buf[..HEADER]);
            if buf.len() < HEADER + len {
                buf.reserve(HEADER + len - buf.len());
                break;
            }
            let frame = buf.split_to(HEADER + len).freeze();
            let payload = frame.slice(HEADER..);
            match tag {
                TAG_SNAP if loading => loaded += load_records(r, &payload).await?,
                TAG_END if loading => {
                    loading = false;
                    ap.synced = true;
                    super::set_link(epoch, Link::Up);
                    ap.ups += 1;
                    eprintln!(
                        "rudis: replication: snapshot loaded: {loaded} keys in {:.1} ms",
                        started.elapsed().as_secs_f64() * 1000.0
                    );
                }
                TAG_FEED if !loading && shard < ap.clients.len() => {
                    let n = ap.master_n;
                    apply(r, &mut ap.clients[shard], n, shard, payload).await?;
                    ap.offset += frame.len() as u64;
                    super::set_applied(epoch, &ap.replid, ap.offset);
                }
                _ => return Err(proto(format!("unexpected frame {:?}", tag as char))),
            }
        }
        if ap.synced && acked != ap.offset && last_ack.elapsed() >= ACK_EVERY {
            ack(&mut stream, ap.offset).await?;
            acked = ap.offset;
            last_ack = Instant::now();
        }
        buf.reserve(READ_CHUNK);
        tokio::select! {
            _ = reset.as_mut() => return Ok(()),
            n = stream.read_buf(&mut buf) => {
                if n? == 0 {
                    return Err(proto("the master closed the connection"));
                }
                super::touch_io(epoch);
            }
            _ = tick.tick() => {
                if ap.synced && acked != ap.offset {
                    ack(&mut stream, ap.offset).await?;
                    acked = ap.offset;
                    last_ack = Instant::now();
                }
            }
        }
    }
}

async fn ack(stream: &mut TcpStream, offset: u64) -> io::Result<()> {
    let off = offset.to_string();
    stream
        .write_all(&encode(&[b"REPLCONF", b"ACK", off.as_bytes()]))
        .await
}

/// Records of one snapshot frame, inserted on the replica's shards by key (as `DEL` plus the
/// rewrite form in the replica's own AOF, if it has one).
async fn load_records(r: &Router, payload: &[u8]) -> io::Result<u64> {
    let mut groups: Vec<Vec<KeyState>> = (0..r.n).map(|_| Vec::new()).collect();
    let mut cur = payload;
    let mut n = 0;
    while !cur.is_empty() {
        match deserialize_entry(&mut cur)? {
            Some((db, k, e)) => {
                groups[shard_of(&k, r.n)].push((db, k, Some((e.value, e.expire_at))));
                n += 1;
            }
            None => break,
        }
    }
    let pending: Vec<Pending<()>> = groups
        .into_iter()
        .enumerate()
        .filter(|(_, g)| !g.is_empty())
        .map(|(i, g)| r.submit(i, move |s| s.write_keys(g, None)))
        .collect();
    for p in pending {
        p.get().await.ok_or_else(|| proto("shutting down"))?;
    }
    Ok(n)
}

/// Apply one frame of master shard `shard`'s stream with its pseudo-client, through the
/// normal router (commands go to the replica's shards by key; `MULTI` … `EXEC` stays atomic).
async fn apply(
    r: &Router,
    client: &mut ClientState,
    master_n: usize,
    shard: usize,
    payload: Bytes,
) -> io::Result<()> {
    let mut data = BytesMut::from(&payload[..]);
    let mut parser = Parser::new();
    let mut queue: VecDeque<Vec<Bytes>> = VecDeque::new();
    loop {
        match parser.parse(&mut data) {
            Ok(Some(argv)) => queue.push_back(scope_flush(argv, master_n, shard)),
            Ok(None) => break,
            Err(e) => return Err(proto(format!("bad command in the stream: {e:?}"))),
        }
    }
    if !data.is_empty() {
        return Err(proto("incomplete command in a stream frame"));
    }
    let mut out = BytesMut::new();
    while !queue.is_empty() {
        match r.dispatch_next(client, &mut queue, &mut out).await {
            Step::Done => {}
            Step::Closed => return Err(proto("shutting down")),
            // Not expected: the pseudo-client never blocks.
            Step::Blocked(rx, _) => {
                let _ = rx.await;
            }
            Step::BlockedMulti(_) => {}
        }
        if out.len() > 64 * 1024 {
            out.clear();
        }
    }
    r.flush_local();
    Ok(())
}

/// `FLUSHALL` / `FLUSHDB` of master shard `shard` stand only for that shard's keys on the
/// replica (`REPLFLUSH`, see `cmd::replcmd`).
fn scope_flush(argv: Vec<Bytes>, master_n: usize, shard: usize) -> Vec<Bytes> {
    let scope: &'static [u8] = if argv[0].eq_ignore_ascii_case(b"FLUSHALL") {
        b"ALL"
    } else if argv[0].eq_ignore_ascii_case(b"FLUSHDB") {
        b"DB"
    } else {
        return argv;
    };
    let mut v = vec![
        Bytes::from_static(b"REPLFLUSH"),
        Bytes::from(master_n.to_string()),
        Bytes::from(shard.to_string()),
        Bytes::from_static(scope),
    ];
    v.extend(argv.into_iter().skip(1));
    v
}
