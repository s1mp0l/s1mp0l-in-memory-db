//! Replication (stage 11C): an own protocol, not compatible with Redis `PSYNC`, but with the
//! familiar commands (`REPLICAOF`, `ROLE`, `WAIT`, `INFO replication`).
//!
//! - The replica connects and sends `PSYNC <replid> <offset> <listening-port>` (`? -1` when it
//!   has nothing). The connection that receives it on the master turns into the stream to that
//!   replica (`master::serve`).
//! - Full sync (`+FULLRESYNC <replid> <offset> <shards>`): a stage 10 snapshot of every shard,
//!   cut under the global barrier, streamed over the socket as `S` frames (no file), then `E`,
//!   then the command stream from the cut on.
//! - The command stream is what the shards log for the AOF (the same buffer, also when
//!   appendonly is off), framed per shard in one process-wide ring (`backlog`) addressed by a
//!   global offset. After a disconnect the replica asks for the rest from its offset
//!   (`+CONTINUE <replid>`); a full sync happens when the offset is no longer in the ring or the
//!   replication id changed.
//! - The replica routes snapshot records and commands by key to its own shards (its `--threads`
//!   may differ). Each master shard's stream is applied by its own pseudo-client through the
//!   normal router, so a `MULTI` … `EXEC` group of one master shard stays atomic on the replica
//!   (a cross-shard transaction there if its keys spread). A cross-shard transaction of the
//!   master arrives as one group per master shard: each atomic, not all of them together.
//! - The replica refuses writes from its clients (`READONLY`), never expires keys itself (reads
//!   hide expired ones; the master's `DEL` removes them) and does not evict.

pub mod backlog;
pub mod master;
pub mod replica;

use crate::cmd::{CmdFlags, ClientState};
use crate::net::router::Step;
use crate::net::server::Router;
use bytes::{Bytes, BytesMut};
use resp::RespWrite;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

pub const ERR_READONLY: &str = "READONLY You can't write against a read only replica.";

static IS_REPLICA: AtomicBool = AtomicBool::new(false);

/// Wakes the replica's link task: `REPLICAOF` changed, or `CLIENT KILL TYPE master`.
pub static LINK_RESET: Notify = Notify::const_new();
/// Closes the streams to replicas (`CLIENT KILL TYPE replica`, or this server became a
/// replica).
pub static KILL_REPLICAS: Notify = Notify::const_new();

/// This server is a replica: client writes are refused.
#[inline]
pub fn is_replica() -> bool {
    IS_REPLICA.load(Ordering::Relaxed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    /// Connecting, or waiting for the master's answer to `PSYNC`.
    Connecting,
    /// Receiving the snapshot of a full sync.
    Sync,
    Up,
    Down,
}

/// A replica connected to this server.
pub struct ReplicaInfo {
    pub ip: String,
    pub port: u16,
    pub online: bool,
    /// Offset the replica reported as applied (`REPLCONF ACK`).
    pub ack: u64,
    pub last_ack: Instant,
}

struct State {
    /// This server's replication id (a new one when it stops being a replica).
    replid: String,
    /// `REPLICAOF host port`.
    master: Option<(String, u16)>,
    /// Bumped by every `REPLICAOF`: a link task of an older generation exits.
    epoch: u64,
    link: Link,
    /// The master's id and the offset of the stream applied so far.
    master_replid: String,
    master_offset: u64,
    last_io: Instant,
    down_since: Instant,
    /// The link task to start once the shard threads run (`--replicaof`).
    initial: Option<(u64, String, u16)>,
    replicas: BTreeMap<u64, ReplicaInfo>,
    next_replica: u64,
    sync_full: u64,
    sync_partial_ok: u64,
    sync_partial_err: u64,
    /// This server's port (announced to the master).
    port: u16,
}

fn state() -> MutexGuard<'static, State> {
    static S: std::sync::OnceLock<Mutex<State>> = std::sync::OnceLock::new();
    S.get_or_init(|| {
        Mutex::new(State {
            replid: new_replid(),
            master: None,
            epoch: 0,
            link: Link::Down,
            master_replid: String::new(),
            master_offset: 0,
            last_io: Instant::now(),
            down_since: Instant::now(),
            initial: None,
            replicas: BTreeMap::new(),
            next_replica: 0,
            sync_full: 0,
            sync_partial_ok: 0,
            sync_partial_err: 0,
            port: 0,
        })
    })
    .lock()
    .unwrap_or_else(|e| e.into_inner())
}

/// 40 hex characters, different for every call.
fn new_replid() -> String {
    use std::sync::atomic::AtomicU64;
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seed = format!(
        "{nanos}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    );
    let h = |salt: &str| xxhash_rust::xxh3::xxh3_64(format!("{salt}{seed}").as_bytes());
    let s = format!("{:016x}{:016x}{:016x}", h("a"), h("b"), h("c"));
    s[..40].to_string()
}

pub fn replid() -> String {
    state().replid.clone()
}

/// Startup: this server's port.
pub fn set_port(port: u16) {
    state().port = port;
}

pub fn port() -> u16 {
    state().port
}

/// Startup with `--replicaof host port`: a replica from the start (the shards are created in
/// replica mode by the caller); the link task starts on shard thread 0 (`take_initial`).
pub fn init_replica(host: String, port: u16) {
    let mut st = state();
    st.epoch += 1;
    st.master = Some((host.clone(), port));
    st.link = Link::Connecting;
    st.initial = Some((st.epoch, host, port));
    IS_REPLICA.store(true, Ordering::Relaxed);
}

pub fn take_initial() -> Option<(u64, String, u16)> {
    state().initial.take()
}

/// Current `REPLICAOF` generation.
pub fn link_epoch() -> u64 {
    state().epoch
}

fn with_epoch(epoch: u64, f: impl FnOnce(&mut State)) {
    let mut st = state();
    if st.epoch == epoch {
        f(&mut st);
    }
}

pub fn set_link(epoch: u64, link: Link) {
    with_epoch(epoch, |st| {
        if link == Link::Down && st.link != Link::Down {
            st.down_since = Instant::now();
        }
        st.link = link;
    });
}

/// The replica applied the stream of master `replid` up to `offset`.
pub fn set_applied(epoch: u64, replid: &str, offset: u64) {
    with_epoch(epoch, |st| {
        if st.master_replid != replid {
            st.master_replid = replid.to_string();
        }
        st.master_offset = offset;
    });
}

pub fn touch_io(epoch: u64) {
    with_epoch(epoch, |st| st.last_io = Instant::now());
}

pub enum SyncKind {
    Full,
    PartialOk,
    PartialErr,
}

pub fn count_sync(k: SyncKind) {
    let mut st = state();
    match k {
        SyncKind::Full => st.sync_full += 1,
        SyncKind::PartialOk => st.sync_partial_ok += 1,
        SyncKind::PartialErr => st.sync_partial_err += 1,
    }
}

/// A replica connected (`master::serve`); unregistered when dropped.
pub struct Registration(u64);

impl Registration {
    pub fn new(ip: String, port: u16) -> Self {
        let mut st = state();
        let id = st.next_replica;
        st.next_replica += 1;
        st.replicas.insert(
            id,
            ReplicaInfo {
                ip,
                port,
                online: false,
                ack: 0,
                last_ack: Instant::now(),
            },
        );
        Registration(id)
    }

    /// A partial resync: the replica is in the stream and has applied it up to `ack`.
    pub fn set_online(&self, ack: u64) {
        if let Some(r) = state().replicas.get_mut(&self.0) {
            r.online = true;
            r.ack = ack;
        }
    }

    /// `REPLCONF ACK`: the replica applied the stream up to `off` (the first one after a full
    /// sync means it loaded the snapshot).
    pub fn ack(&self, off: u64) {
        if let Some(r) = state().replicas.get_mut(&self.0) {
            r.online = true;
            r.ack = off;
            r.last_ack = Instant::now();
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        state().replicas.remove(&self.0);
    }
}

/// The `# Replication` section of INFO.
pub fn info() -> String {
    let st = state();
    let mut s = String::from("# Replication\r\n");
    let (first, histlen) = backlog::span();
    let active = backlog::active();
    let offset = if active { backlog::end() } else { 0 };
    match &st.master {
        None => {
            s.push_str("role:master\r\n");
        }
        Some((host, port)) => {
            let link = if st.link == Link::Up { "up" } else { "down" };
            s.push_str(&format!(
                "role:slave\r\nmaster_host:{host}\r\nmaster_port:{port}\r\nmaster_link_status:{link}\r\nmaster_last_io_seconds_ago:{}\r\nmaster_sync_in_progress:{}\r\nslave_read_repl_offset:{}\r\nslave_repl_offset:{}\r\n",
                st.last_io.elapsed().as_secs(),
                u8::from(st.link == Link::Sync),
                st.master_offset,
                st.master_offset,
            ));
            if st.link != Link::Up {
                s.push_str(&format!(
                    "master_link_down_since_seconds:{}\r\n",
                    st.down_since.elapsed().as_secs()
                ));
            }
            s.push_str("slave_priority:100\r\nslave_read_only:1\r\nreplica_announced:1\r\n");
        }
    }
    s.push_str(&format!("connected_slaves:{}\r\n", st.replicas.len()));
    for (i, r) in st.replicas.values().enumerate() {
        s.push_str(&format!(
            "slave{i}:ip={},port={},state={},offset={},lag={}\r\n",
            r.ip,
            r.port,
            if r.online { "online" } else { "wait_bgsave" },
            r.ack,
            r.last_ack.elapsed().as_secs()
        ));
    }
    let (replid, repl_offset) = match &st.master {
        Some(_) => (st.master_replid.as_str(), st.master_offset),
        None => (st.replid.as_str(), offset),
    };
    s.push_str(&format!(
        "master_failover_state:no-failover\r\nmaster_replid:{replid}\r\nmaster_replid2:0000000000000000000000000000000000000000\r\nmaster_repl_offset:{repl_offset}\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:{}\r\nrepl_backlog_size:{}\r\nrepl_backlog_first_byte_offset:{}\r\nrepl_backlog_histlen:{histlen}\r\nsync_full:{}\r\nsync_partial_ok:{}\r\nsync_partial_err:{}\r\n\r\n",
        u8::from(active),
        backlog::size(),
        if active { first } else { 0 },
        st.sync_full,
        st.sync_partial_ok,
        st.sync_partial_err,
    ));
    s
}

/// Lower-case name of a replication command the router serves itself (not inside MULTI).
fn served_here(name: &[u8]) -> Option<&'static str> {
    const NAMES: &[&str] = &[
        "replicaof",
        "slaveof",
        "role",
        "wait",
        "replconf",
        "replflush",
        "psync",
    ];
    if !(4..=9).contains(&name.len()) {
        return None;
    }
    NAMES
        .iter()
        .find(|n| n.as_bytes().eq_ignore_ascii_case(name))
        .copied()
}

/// Commands the router answers before routing: the replication commands, and on a replica the
/// refusal of client writes. `None`: route normally.
pub async fn intercept(
    r: &Router,
    client: &mut ClientState,
    argv: &[Bytes],
    out: &mut BytesMut,
) -> Option<Step> {
    let name = argv.first()?;
    if is_replica() && !client.master {
        let spec = crate::cmd::table().lookup(name)?;
        if spec.flags.contains(CmdFlags::WRITE)
            && !(client.multi.is_some() && spec.flags.contains(CmdFlags::NO_QUEUE))
        {
            out.error(ERR_READONLY);
            if let Some(m) = &mut client.multi {
                m.dirty = true;
            }
            return Some(Step::Done);
        }
    }
    if client.multi.is_some() || client.in_pubsub() {
        return None;
    }
    if name.eq_ignore_ascii_case(b"CLIENT") && client_kill(argv).is_some() {
        out.int(1);
        return Some(Step::Done);
    }
    let cmd = served_here(name)?;
    let spec = crate::cmd::table().lookup(name)?;
    let n = argv.len() as i32;
    if (spec.arity > 0 && n != spec.arity as i32) || n < -(spec.arity as i32) {
        return None;
    }
    match cmd {
        "replicaof" | "slaveof" => Some(replicaof(r, argv, out).await),
        "role" => {
            role(out);
            Some(Step::Done)
        }
        "wait" => Some(wait(r, argv, out).await),
        "replconf" => {
            out.simple("OK");
            Some(Step::Done)
        }
        "replflush" if !client.master => {
            out.error("ERR REPLFLUSH is internal to replication");
            Some(Step::Done)
        }
        "psync" => {
            // Only the first command of a connection can be PSYNC (`net::conn`).
            out.error("ERR PSYNC must be the first command of a connection");
            Some(Step::Done)
        }
        _ => None,
    }
}

async fn replicaof(r: &Router, argv: &[Bytes], out: &mut BytesMut) -> Step {
    let no_one =
        argv[1].eq_ignore_ascii_case(b"NO") && argv[2].eq_ignore_ascii_case(b"ONE");
    if no_one {
        {
            let mut st = state();
            if st.master.is_some() {
                st.master = None;
                st.epoch += 1;
                st.link = Link::Down;
                // Replicas of the old master must not continue from our stream.
                st.replid = new_replid();
                IS_REPLICA.store(false, Ordering::Relaxed);
                eprintln!("rudis: replication: this server is a master now");
            }
        }
        LINK_RESET.notify_waiters();
        if r.all(|s| s.set_replica(false)).await.is_none() {
            return Step::Closed;
        }
        out.simple("OK");
        return Step::Done;
    }
    let Some(port) = std::str::from_utf8(&argv[2])
        .ok()
        .and_then(|p| p.parse::<u16>().ok())
        .filter(|&p| p > 0)
    else {
        out.error("ERR Invalid master port");
        return Step::Done;
    };
    let host = String::from_utf8_lossy(&argv[1]).into_owned();
    let epoch = {
        let mut st = state();
        if st.master.as_ref() == Some(&(host.clone(), port)) {
            out.simple("OK Already connected to specified master");
            return Step::Done;
        }
        st.master = Some((host.clone(), port));
        st.epoch += 1;
        st.link = Link::Connecting;
        st.down_since = Instant::now();
        st.master_replid.clear();
        st.master_offset = 0;
        IS_REPLICA.store(true, Ordering::Relaxed);
        st.epoch
    };
    LINK_RESET.notify_waiters();
    KILL_REPLICAS.notify_waiters();
    if r.all(|s| s.set_replica(true)).await.is_none() {
        return Step::Closed;
    }
    eprintln!("rudis: replication: replica of {host}:{port}");
    let Some(me) = r.me.upgrade() else {
        return Step::Closed;
    };
    tokio::task::spawn_local(replica::run(me, epoch, host, port));
    out.simple("OK");
    Step::Done
}

fn role(out: &mut BytesMut) {
    let st = state();
    match &st.master {
        None => {
            out.array_len(3);
            out.bulk(b"master");
            out.int(if backlog::active() {
                backlog::end() as i64
            } else {
                0
            });
            out.array_len(st.replicas.len());
            for r in st.replicas.values() {
                out.array_len(3);
                out.bulk(r.ip.as_bytes());
                out.bulk(r.port.to_string().as_bytes());
                out.bulk(r.ack.to_string().as_bytes());
            }
        }
        Some((host, port)) => {
            out.array_len(5);
            out.bulk(b"slave");
            out.bulk(host.as_bytes());
            out.int(*port as i64);
            out.bulk(match st.link {
                Link::Connecting => b"connecting".as_slice(),
                Link::Sync => b"sync",
                Link::Up => b"connected",
                Link::Down => b"connect",
            });
            out.int(st.master_offset as i64);
        }
    }
}

/// WAIT numreplicas timeout: until that many replicas acknowledged everything written so far
/// (the replicas acknowledge at most every few ms), or the timeout (ms; 0 = forever).
async fn wait(r: &Router, argv: &[Bytes], out: &mut BytesMut) -> Step {
    if is_replica() {
        out.error("ERR WAIT cannot be used with replica instances.");
        return Step::Done;
    }
    let (Some(want), Some(timeout)) = (
        crate::cmd::parse_i64(&argv[1]),
        crate::cmd::parse_i64(&argv[2]),
    ) else {
        out.error(crate::cmd::ERR_NOT_INT);
        return Step::Done;
    };
    if timeout < 0 {
        out.error("ERR timeout is negative");
        return Step::Done;
    }
    // This client's commands run on this thread's shard are still in its log buffer.
    r.flush_local();
    let target = if backlog::active() { backlog::end() } else { 0 };
    let deadline = (timeout > 0).then(|| Instant::now() + Duration::from_millis(timeout as u64));
    loop {
        let acked = state()
            .replicas
            .values()
            .filter(|x| x.online && x.ack >= target)
            .count();
        if acked as i64 >= want || deadline.is_some_and(|d| Instant::now() >= d) {
            out.int(acked as i64);
            return Step::Done;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// `CLIENT KILL TYPE master|replica|slave`: drop the replication links (tests use it to cut a
/// link briefly). `None`: not such a command.
pub fn client_kill(argv: &[Bytes]) -> Option<&'static str> {
    if argv.len() != 4
        || !argv[1].eq_ignore_ascii_case(b"KILL")
        || !argv[2].eq_ignore_ascii_case(b"TYPE")
    {
        return None;
    }
    if argv[3].eq_ignore_ascii_case(b"master") {
        LINK_RESET.notify_waiters();
        Some("master")
    } else if argv[3].eq_ignore_ascii_case(b"replica") || argv[3].eq_ignore_ascii_case(b"slave")
    {
        KILL_REPLICAS.notify_waiters();
        Some("replica")
    } else {
        None
    }
}
