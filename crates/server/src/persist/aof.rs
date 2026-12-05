//! Append-only file: every data-changing command is appended in RESP form; at startup the
//! file is replayed through the normal command dispatch; BGREWRITEAOF compacts it.

use super::bg::{self, Task};
use crate::clock::Clock;
use crate::cmd::{ClientState, PubSub, format_score, run_command};
use crate::db::{Db, SetRepr, Value};
use bytes::{Bytes, BytesMut};
use resp::Parser;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Elements per command when a collection is written by the rewrite.
const REWRITE_BATCH: usize = 64;
const LOAD_CHUNK: usize = 1024 * 1024;
const FSYNC_PERIOD: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncPolicy {
    Always,
    EverySec,
    No,
}

#[derive(Debug, Clone)]
pub struct AofConfig {
    pub enabled: bool,
    pub filename: String,
    pub fsync: FsyncPolicy,
    pub dir: PathBuf,
}

impl Default for AofConfig {
    fn default() -> Self {
        AofConfig {
            enabled: false,
            filename: "appendonly.aof".into(),
            fsync: FsyncPolicy::EverySec,
            dir: PathBuf::from("."),
        }
    }
}

impl AofConfig {
    pub fn path(&self) -> PathBuf {
        self.dir.join(&self.filename)
    }

    /// File of shard `i` out of `n`: the plain name with one shard (the stage 6 layout), else
    /// `<name>.<i>-of-<n>`. The shard count is part of the name because keys are assigned to
    /// shards by hash: files written with another `--threads` cannot be replayed per shard.
    pub fn shard_path(&self, i: usize, n: usize) -> PathBuf {
        if n == 1 {
            self.path()
        } else {
            self.dir.join(format!("{}.{i}-of-{n}", self.filename))
        }
    }

    /// Refuse to start when the directory holds AOF files of another shard count (resharding
    /// an AOF is not implemented). Returns whether any file of the current layout exists.
    pub fn check_layout(&self, n: usize) -> Result<bool, String> {
        let ours: Vec<PathBuf> = (0..n).map(|i| self.shard_path(i, n)).collect();
        let mut found = false;
        let entries = match std::fs::read_dir(&self.dir) {
            Ok(e) => e,
            Err(_) => return Ok(false),
        };
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            let other_layout = name == self.filename
                || name
                    .strip_prefix(&format!("{}.", self.filename))
                    .is_some_and(|rest| rest.contains("-of-") && !rest.contains(".tmp"));
            if !other_layout {
                continue;
            }
            if ours.contains(&e.path()) {
                found = true;
            } else {
                return Err(format!(
                    "{} belongs to a server started with a different --threads (this one has {n}); restart with the old value (AOF resharding is not implemented)",
                    e.path().display()
                ));
            }
        }
        Ok(found)
    }

    /// Build the config from `--appendonly`, `--appendfilename`, `--appendfsync`, `--dir`
    /// (`arg` returns the value of an option, if given).
    pub fn from_args(arg: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mut c = AofConfig::default();
        if let Some(v) = arg("appendonly") {
            c.enabled = match v.to_ascii_lowercase().as_str() {
                "yes" => true,
                "no" => false,
                _ => return Err(format!("--appendonly: expected yes or no, got '{v}'")),
            };
        }
        if let Some(v) = arg("appendfilename") {
            c.filename = v;
        }
        if let Some(v) = arg("appendfsync") {
            c.fsync = match v.to_ascii_lowercase().as_str() {
                "always" => FsyncPolicy::Always,
                "everysec" => FsyncPolicy::EverySec,
                "no" => FsyncPolicy::No,
                _ => {
                    return Err(format!(
                        "--appendfsync: expected always, everysec or no, got '{v}'"
                    ));
                }
            };
        }
        if let Some(v) = arg("dir") {
            c.dir = v.into();
        }
        Ok(c)
    }
}

/// Append one command in RESP form.
pub fn encode_command<A: AsRef<[u8]>>(buf: &mut Vec<u8>, argv: &[A]) {
    buf.push(b'*');
    buf.extend_from_slice(argv.len().to_string().as_bytes());
    buf.extend_from_slice(b"\r\n");
    for a in argv {
        let a = a.as_ref();
        buf.push(b'$');
        buf.extend_from_slice(a.len().to_string().as_bytes());
        buf.extend_from_slice(b"\r\n");
        buf.extend_from_slice(a);
        buf.extend_from_slice(b"\r\n");
    }
}

/// Append `argv` to `buf`, preceded by `SELECT` when the database changes.
fn feed_into<A: AsRef<[u8]>>(buf: &mut Vec<u8>, cur_db: &mut Option<usize>, db: usize, argv: &[A]) {
    if *cur_db != Some(db) {
        encode_command(buf, &[&b"SELECT"[..], db.to_string().as_bytes()]);
        *cur_db = Some(db);
    }
    encode_command(buf, argv);
}

/// Commands logged by a transaction on one shard while it runs (stage 11A), appended to the
/// AOF as one group when it ends (`Aof::append_group`).
#[derive(Default)]
pub struct LogBuf {
    buf: Vec<u8>,
    cur_db: Option<usize>,
    feeds: usize,
}

impl LogBuf {
    pub fn feed<A: AsRef<[u8]>>(&mut self, db: usize, argv: &[A]) {
        feed_into(&mut self.buf, &mut self.cur_db, db, argv);
        self.feeds += 1;
    }

    /// See `Aof::feed_key`.
    pub fn feed_key(&mut self, db: usize, key: &Bytes, value: Option<(&Value, Option<u64>)>) {
        self.feed(db, &[&b"DEL"[..], key]);
        if let Some((v, t)) = value {
            rewrite_entry(&mut self.buf, key, v, t);
            self.feeds += 1;
        }
    }
}

pub struct Aof {
    cfg: AofConfig,
    /// Shard this log belongs to (frames of the replication stream carry it).
    shard: usize,
    /// This shard's file (`AofConfig::shard_path`).
    path: PathBuf,
    /// `None`: appendonly is off and the log only feeds replication (stage 11C).
    file: Option<Arc<File>>,
    buf: Vec<u8>,
    /// Database last selected in the file (`None`: the next command needs a `SELECT`).
    cur_db: Option<usize>,
    unsynced: bool,
    last_sync: Instant,
    /// Commands queued so far (`begin_multi` / `end_multi` count them).
    feeds: usize,
    /// Start of a group of commands to wrap in `MULTI` / `EXEC`: buffer offset and `feeds`.
    multi_mark: Option<(usize, usize)>,
}

fn open_append(path: &Path) -> io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

/// A failed append means acknowledged writes would not be durable: do not keep running.
fn fatal(what: &str, e: &io::Error) -> ! {
    eprintln!("rudis: FATAL: AOF {what} failed: {e}");
    std::process::exit(1);
}

impl Aof {
    pub fn open(cfg: AofConfig, path: PathBuf, shard: usize) -> io::Result<Aof> {
        std::fs::create_dir_all(&cfg.dir)?;
        let file = open_append(&path)?;
        let mut a = Aof::feed_only(shard);
        a.cfg = cfg;
        a.path = path;
        a.file = Some(Arc::new(file));
        Ok(a)
    }

    /// A log without a file: appendonly is off, but replicas need the same command stream
    /// (stage 11C).
    pub fn feed_only(shard: usize) -> Aof {
        Aof {
            cfg: AofConfig::default(),
            shard,
            path: PathBuf::new(),
            file: None,
            buf: Vec::new(),
            cur_db: None,
            unsynced: false,
            last_sync: Instant::now(),
            feeds: 0,
            multi_mark: None,
        }
    }

    /// Queue one command executed in database `db`.
    pub fn feed<A: AsRef<[u8]>>(&mut self, db: usize, argv: &[A]) {
        feed_into(&mut self.buf, &mut self.cur_db, db, argv);
        self.feeds += 1;
    }

    /// Append the commands a transaction logged on this shard (stage 11A: they are buffered
    /// apart while it runs, since other commands of the shard may run between its hops), as one
    /// group: wrapped in `MULTI` / `EXEC` if there is more than one.
    pub fn append_group(&mut self, g: LogBuf) {
        if g.feeds == 0 {
            return;
        }
        let wrap = g.feeds > 1 && self.multi_mark.is_none();
        if wrap {
            encode_command(&mut self.buf, &[&b"MULTI"[..]]);
        }
        self.buf.extend_from_slice(&g.buf);
        if wrap {
            encode_command(&mut self.buf, &[&b"EXEC"[..]]);
        }
        self.cur_db = g.cur_db;
        self.feeds += g.feeds;
    }

    /// Start a group of commands that loading must apply all or nothing (this shard's part of a
    /// cross-shard transaction or command). The buffer is not flushed until `end_multi`.
    pub fn begin_multi(&mut self) {
        self.multi_mark = Some((self.buf.len(), self.feeds));
    }

    /// End the group: wrap it in `MULTI` / `EXEC` if it holds more than one command.
    pub fn end_multi(&mut self) {
        let Some((pos, feeds)) = self.multi_mark.take() else {
            return;
        };
        if self.feeds - feeds > 1 && pos <= self.buf.len() {
            let mut multi = Vec::new();
            encode_command(&mut multi, &[&b"MULTI"[..]]);
            self.buf.splice(pos..pos, multi);
            encode_command(&mut self.buf, &[&b"EXEC"[..]]);
        }
    }

    /// Queue the commands that set `key` in database `db` to `value` (or delete it): `DEL` plus
    /// the rewrite form of the value. Used when a cross-shard command writes a key back.
    pub fn feed_key(&mut self, db: usize, key: &Bytes, value: Option<(&Value, Option<u64>)>) {
        self.feed(db, &[&b"DEL"[..], key]);
        if let Some((v, t)) = value {
            rewrite_entry(&mut self.buf, key, v, t);
            self.feeds += 1;
        }
    }

    /// Write the queued commands to the file (and fsync for `always`). Called before the
    /// replies of the loop iteration are sent.
    pub fn flush(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        // Not expected inside a group; if it happens the group just loses its wrapping.
        self.multi_mark = None;
        if crate::repl::backlog::active() {
            crate::repl::backlog::append(self.shard, &self.buf);
        }
        let Some(file) = &self.file else {
            self.buf.clear();
            return;
        };
        if let Err(e) = (&**file).write_all(&self.buf) {
            fatal("write", &e);
        }
        self.buf.clear();
        if self.buf.capacity() > 4 * 1024 * 1024 {
            self.buf = Vec::new();
        }
        match self.cfg.fsync {
            FsyncPolicy::Always => {
                if let Err(e) = file.sync_data() {
                    fatal("fsync", &e);
                }
            }
            FsyncPolicy::EverySec => self.unsynced = true,
            FsyncPolicy::No => {}
        }
        self.tick();
    }

    /// The cut of a replication full sync (stage 11C, under the global barrier): everything
    /// queued so far goes out before the cut, and the stream after it starts with a `SELECT`
    /// (the replica's state for this stream starts afresh there). A group in progress keeps
    /// its start, as in `switch`.
    pub fn cut(&mut self) {
        let mark = self.multi_mark.map(|(_, f)| f);
        self.flush();
        self.cur_db = None;
        self.multi_mark = mark.map(|f| (0, f));
    }

    /// Hand a pending fsync to the background thread, at most once per second.
    pub fn tick(&mut self) {
        if self.unsynced && self.last_sync.elapsed() >= FSYNC_PERIOD {
            self.unsynced = false;
            self.last_sync = Instant::now();
            if let Some(f) = &self.file {
                bg::submit_global(Task::Fsync(Arc::clone(f)));
            }
        }
    }

    /// BGREWRITEAOF started (stage 10): write what is queued to the current file, then append
    /// to `path` from now on (an incr file the manifest already lists). The old file is fsynced
    /// in the background: it stays part of the state until the rewrite commits.
    pub fn switch(&mut self, path: PathBuf) -> io::Result<()> {
        if self.file.is_none() {
            return Err(io::Error::other("appendonly is off"));
        }
        let file = open_append(&path)?;
        // A group in progress keeps its start, now at the head of the empty buffer (the start
        // happens outside groups; see `Shard::start_snapshot`).
        let mark = self.multi_mark.map(|(_, f)| f);
        self.flush();
        if self.cfg.fsync != FsyncPolicy::No
            && let Some(f) = &self.file
        {
            bg::submit_global(Task::Fsync(Arc::clone(f)));
        }
        self.file = Some(Arc::new(file));
        self.path = path;
        self.cur_db = None;
        self.unsynced = false;
        self.multi_mark = mark.map(|f| (0, f));
        Ok(())
    }
}

impl Drop for Aof {
    /// Shutdown: write what is queued and fsync (the background worker is not joined).
    fn drop(&mut self) {
        self.flush();
        if self.cfg.fsync != FsyncPolicy::No
            && let Some(f) = &self.file
        {
            let _ = f.sync_data();
        }
    }
}

/// The commands that recreate one key (with its TTL as an absolute time).
fn rewrite_entry(out: &mut Vec<u8>, key: &Bytes, value: &Value, expire_at: Option<u64>) {
    fn batches<T>(
        out: &mut Vec<u8>,
        head: &[&[u8]],
        items: impl Iterator<Item = T>,
        mut push: impl FnMut(&mut Vec<Vec<u8>>, T),
    ) {
        let mut args: Vec<Vec<u8>> = Vec::new();
        let flush = |out: &mut Vec<u8>, args: &mut Vec<Vec<u8>>| {
            let mut argv: Vec<&[u8]> = head.to_vec();
            argv.extend(args.iter().map(|a| a.as_slice()));
            encode_command(out, &argv);
            args.clear();
        };
        let mut n = 0;
        for it in items {
            push(&mut args, it);
            n += 1;
            if n == REWRITE_BATCH {
                flush(out, &mut args);
                n = 0;
            }
        }
        if n > 0 {
            flush(out, &mut args);
        }
    }
    match value {
        Value::Str(s) => {
            let mut argv: Vec<&[u8]> = vec![b"SET", key, s];
            let when = expire_at.map(|t| t.to_string());
            if let Some(w) = &when {
                argv.push(b"PXAT");
                argv.push(w.as_bytes());
            }
            encode_command(out, &argv);
            return;
        }
        Value::List(l) => batches(out, &[b"RPUSH", key], l.iter(), |a, v| a.push(v.to_vec())),
        Value::Hash(h) => batches(out, &[b"HSET", key], h.iter(), |a, (f, v)| {
            a.push(f.to_vec());
            a.push(v.to_vec());
        }),
        Value::Set(SetRepr::Int(s)) => batches(out, &[b"SADD", key], s.iter(), |a, v| {
            a.push(v.to_string().into_bytes())
        }),
        Value::Set(SetRepr::Hash(s)) => {
            batches(out, &[b"SADD", key], s.iter(), |a, v| a.push(v.to_vec()))
        }
        Value::ZSet(z) => batches(out, &[b"ZADD", key], z.iter(), |a, (m, s)| {
            a.push(format_score(s).into_bytes());
            a.push(m.to_vec());
        }),
    }
    if let Some(t) = expire_at {
        encode_command(out, &[&b"PEXPIREAT"[..], key, t.to_string().as_bytes()]);
    }
}

#[derive(Debug, Default)]
pub struct LoadStats {
    pub commands: u64,
    /// Bytes cut off the end of the file (a write torn by a crash).
    pub truncated: u64,
}

/// Replay the AOF at `path` into `dbs` through the normal command dispatch, using a client
/// without a socket (nothing is appended to the AOF meanwhile). A torn tail is cut off; any
/// other damage is an error.
pub fn load(path: &Path, dbs: &mut [Db], clock: &dyn Clock) -> Result<LoadStats, String> {
    let mut stats = LoadStats::default();
    let mut file = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(stats),
        Err(e) => return Err(format!("cannot open {}: {e}", path.display())),
    };
    let io_err = |e: io::Error| format!("cannot read {}: {e}", path.display());
    let mut parser = Parser::new();
    let mut buf = BytesMut::new();
    // A client without a socket: never blocks, never subscribed by anyone.
    let mut client = ClientState {
        id: usize::MAX,
        deny_blocking: true,
        ..Default::default()
    };
    let mut pubsub = PubSub::default();
    // Offset of the MULTI of a transaction still open: a file cut inside MULTI ... EXEC is
    // truncated back to it so the transaction is applied entirely or not at all.
    let mut multi_start = 0u64;
    let mut out = BytesMut::new();
    let mut chunk = vec![0u8; LOAD_CHUNK];
    let mut total_read = 0u64;
    let mut valid = 0u64;
    set_now(dbs, clock);
    loop {
        let n = match file.read(&mut chunk) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io_err(e)),
        };
        if n == 0 {
            break;
        }
        total_read += n as u64;
        buf.extend_from_slice(&chunk[..n]);
        loop {
            match parser.parse(&mut buf) {
                Ok(Some(argv)) => {
                    let start = valid;
                    valid = total_read - buf.len() as u64;
                    if client.multi.is_none() && argv[0].eq_ignore_ascii_case(b"MULTI") {
                        multi_start = start;
                    }
                    stats.commands += 1;
                    if stats.commands % 4096 == 0 {
                        set_now(dbs, clock);
                    }
                    out.clear();
                    run_command(dbs, &mut pubsub, &mut client, &mut out, &argv, false, 0);
                    if out.first() == Some(&b'-') {
                        return Err(format!(
                            "{}: corrupted append-only file: command #{} ({}) ending at byte {} failed: {}. Fix or remove the file (redis-check-aof style repair is not implemented).",
                            path.display(),
                            stats.commands,
                            String::from_utf8_lossy(&argv[0]),
                            valid,
                            String::from_utf8_lossy(&out).trim_end()
                        ));
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    return Err(format!(
                        "{}: corrupted append-only file: protocol error after byte {valid} ({e:?}) in the middle of the file",
                        path.display()
                    ));
                }
            }
        }
    }
    if client.multi.is_some() {
        // The queued commands were never run: drop them together with their MULTI.
        valid = multi_start;
    }
    if valid < total_read {
        stats.truncated = total_read - valid;
        eprintln!(
            "rudis: WARNING: {} ends with an incomplete command; truncating {} trailing bytes (kept {valid})",
            path.display(),
            stats.truncated
        );
        file.set_len(valid).map_err(io_err)?;
        file.sync_all().map_err(io_err)?;
    }
    Ok(stats)
}

/// Load one shard of a multi-part AOF (`persist::manifest`): the base snapshot, then every incr
/// file in order. Returns the keys of the base and the stats of the incr files.
pub fn load_shard(
    dir: &Path,
    files: &super::manifest::ShardFiles,
    dbs: &mut [Db],
    clock: &dyn Clock,
) -> Result<(usize, LoadStats), String> {
    let mut keys = 0;
    if let Some(b) = &files.base {
        let recs = super::snapshot::read_file(&dir.join(b))?;
        keys = recs.len();
        for (i, k, e) in recs {
            dbs[i].insert(&k, e.value, e.expire_at);
        }
    }
    let mut total = LoadStats::default();
    for f in &files.incrs {
        let st = load(&dir.join(f), dbs, clock)?;
        total.commands += st.commands;
        total.truncated += st.truncated;
    }
    Ok((keys, total))
}

fn set_now(dbs: &mut [Db], clock: &dyn Clock) {
    let now = clock.now_ms();
    dbs.iter_mut().for_each(|d| d.set_now(now));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arg(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |k| {
            pairs
                .iter()
                .find(|(n, _)| *n == k)
                .map(|(_, v)| v.to_string())
        }
    }

    #[test]
    fn config_parsing() {
        let c = AofConfig::from_args(arg(&[
            ("appendonly", "yes"),
            ("appendfsync", "always"),
            ("dir", "/tmp/x"),
        ]))
        .unwrap();
        assert!(c.enabled);
        assert_eq!(c.fsync, FsyncPolicy::Always);
        assert_eq!(c.path(), PathBuf::from("/tmp/x/appendonly.aof"));
        assert!(AofConfig::from_args(arg(&[("appendfsync", "sometimes")])).is_err());
        assert!(!AofConfig::from_args(arg(&[])).unwrap().enabled);
    }

    #[test]
    fn resp_encoding() {
        let mut v = Vec::new();
        encode_command(&mut v, &[&b"SET"[..], b"k", b"v\r\n"]);
        assert_eq!(v, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3\r\nv\r\n\r\n");
    }
}
