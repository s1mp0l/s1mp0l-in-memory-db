//! Background snapshot jobs (stage 10): BGSAVE and BGREWRITEAOF.
//!
//! One job at a time for the whole process. `prepare_*` (run by the router before the shards
//! start) picks the file names and, for an AOF rewrite, creates the new incr files and lists
//! them in the manifest *before* any shard writes to them. Each shard then streams its records
//! to a writer thread (`spawn_writer`) through a bounded channel. The writer of the last shard
//! to finish commits the job: it atomically replaces the manifest and deletes the files the
//! new manifest no longer names. Until that rename the old manifest and its files stay valid.

use super::aof::AofConfig;
use super::manifest::{self, AofManifest};
use super::snapshot::{self, PartWriter};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Blocks of records queued between a shard and its writer (each block ~`CHUNK` bytes): a slow
/// disk makes the shard wait rather than buffer without limit.
pub const QUEUE: usize = 16;
pub const CHUNK: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// BGSAVE: one snapshot part per shard, named by the `dbfilename` manifest.
    Save,
    /// BGREWRITEAOF: the snapshot becomes the base of each shard's AOF.
    Rewrite,
}

/// What one shard does for the job.
#[derive(Debug, Clone)]
pub struct Target {
    /// The file the snapshot is written to.
    pub path: PathBuf,
    /// Rewrite: the AOF file appends go to from the cut on.
    pub incr: Option<PathBuf>,
}

/// Messages from a shard to its writer thread.
pub enum Chunk {
    Data(Vec<u8>),
    /// Every record was sent (`records` of them): complete the file.
    Finish {
        records: u64,
    },
}

enum Plan {
    Save {
        manifest: PathBuf,
        parts: Vec<String>,
        dbfilename: String,
    },
    Rewrite {
        manifest: AofManifest,
    },
}

struct Job {
    kind: Kind,
    started: Instant,
    remaining: usize,
    error: Option<String>,
    keys: u64,
    bytes: u64,
    files: Vec<PathBuf>,
    plan: Plan,
}

static JOB: Mutex<Option<Job>> = Mutex::new(None);

/// AOF state shared by the jobs: config and the committed manifest (`None`: appendonly off).
struct AofState {
    cfg: AofConfig,
    manifest: AofManifest,
}

static AOF: Mutex<Option<AofState>> = Mutex::new(None);

static LAST_SAVE: AtomicI64 = AtomicI64::new(0);
static BGSAVE_OK: AtomicBool = AtomicBool::new(true);
static LAST_BGSAVE_SECS: AtomicI64 = AtomicI64::new(-1);
static REWRITE_OK: AtomicBool = AtomicBool::new(true);
static LAST_REWRITE_SECS: AtomicI64 = AtomicI64::new(-1);
static LAST_GEN: AtomicU64 = AtomicU64::new(0);

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Startup: the time of the last successful save is "now" (Redis does the same).
pub fn init_lastsave() {
    LAST_SAVE.store(unix_now(), Ordering::Relaxed);
}

/// A synchronous SAVE succeeded.
pub fn saved() {
    LAST_SAVE.store(unix_now(), Ordering::Relaxed);
}

pub fn lastsave() -> i64 {
    LAST_SAVE.load(Ordering::Relaxed)
}

pub fn running() -> Option<Kind> {
    lock(&JOB).as_ref().map(|j| j.kind)
}

/// Remember the committed AOF manifest (startup, appendonly on).
pub fn set_aof(cfg: AofConfig, manifest: AofManifest) {
    *lock(&AOF) = Some(AofState { cfg, manifest });
}

/// The `# Persistence` section of INFO.
pub fn info() -> String {
    let job = running();
    let aof_on = lock(&AOF).is_some();
    let status = |ok: &AtomicBool| {
        if ok.load(Ordering::Relaxed) {
            "ok"
        } else {
            "err"
        }
    };
    format!(
        "# Persistence\r\nloading:0\r\nrdb_bgsave_in_progress:{}\r\nrdb_last_save_time:{}\r\nrdb_last_bgsave_status:{}\r\nrdb_last_bgsave_time_sec:{}\r\naof_enabled:{}\r\naof_rewrite_in_progress:{}\r\naof_rewrite_scheduled:0\r\naof_last_rewrite_time_sec:{}\r\naof_last_bgrewrite_status:{}\r\n\r\n",
        u8::from(job == Some(Kind::Save)),
        lastsave(),
        status(&BGSAVE_OK),
        LAST_BGSAVE_SECS.load(Ordering::Relaxed),
        u8::from(aof_on),
        u8::from(job == Some(Kind::Rewrite)),
        LAST_REWRITE_SECS.load(Ordering::Relaxed),
        status(&REWRITE_OK),
    )
}

fn busy(job: &Job, wanted: Kind) -> String {
    match (job.kind, wanted) {
        (Kind::Save, Kind::Save) => "ERR Background save already in progress".into(),
        (Kind::Rewrite, Kind::Rewrite) => {
            "ERR Background append only file rewriting already in progress".into()
        }
        (Kind::Save, Kind::Rewrite) => {
            "ERR Background save in progress, try BGREWRITEAOF again later".into()
        }
        (Kind::Rewrite, Kind::Save) => {
            "ERR Background append only file rewriting in progress, try BGSAVE again later".into()
        }
    }
}

/// The snapshot of a replication full sync is running (stage 11C). It uses the same per-shard
/// snapshot walk as the jobs, so it excludes them and they exclude it; set and checked under
/// the `JOB` lock.
static SYNC: AtomicBool = AtomicBool::new(false);

const ERR_SYNC_BUSY: &str =
    "ERR Replication full sync in progress (it takes a snapshot), try again later";

/// Reserve the shards' snapshot walk for a replication full sync. False: a BGSAVE /
/// BGREWRITEAOF or another sync holds it.
pub fn try_begin_sync() -> bool {
    let job = lock(&JOB);
    if job.is_some() || SYNC.load(Ordering::Relaxed) {
        return false;
    }
    SYNC.store(true, Ordering::Relaxed);
    true
}

pub fn end_sync() {
    let _job = lock(&JOB);
    SYNC.store(false, Ordering::Relaxed);
}

/// SAVE must not run concurrently with a BGSAVE (both write `dbfilename`).
pub fn check_idle_for_save() -> Result<(), String> {
    match &*lock(&JOB) {
        Some(j) if j.kind == Kind::Save => Err(busy(j, Kind::Save)),
        _ => Ok(()),
    }
}

/// A generation number larger than every one used before (part file names).
fn next_gen() -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut cur = LAST_GEN.load(Ordering::Relaxed);
    loop {
        let g = now.max(cur + 1);
        match LAST_GEN.compare_exchange(cur, g, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return g,
            Err(c) => cur = c,
        }
    }
}

/// BGSAVE: register the job and return each shard's target.
pub fn prepare_save(n: usize) -> Result<Vec<Target>, String> {
    let mut job = lock(&JOB);
    if let Some(j) = &*job {
        return Err(busy(j, Kind::Save));
    }
    if SYNC.load(Ordering::Relaxed) {
        return Err(ERR_SYNC_BUSY.into());
    }
    let cfg = snapshot::config();
    let g = next_gen();
    let parts: Vec<String> = (0..n)
        .map(|i| manifest::part_name(&cfg.dbfilename, g, i))
        .collect();
    let files: Vec<PathBuf> = parts.iter().map(|p| cfg.dir.join(p)).collect();
    let targets = files
        .iter()
        .map(|p| Target {
            path: p.clone(),
            incr: None,
        })
        .collect();
    *job = Some(Job {
        kind: Kind::Save,
        started: Instant::now(),
        remaining: n,
        error: None,
        keys: 0,
        bytes: 0,
        files,
        plan: Plan::Save {
            manifest: cfg.path(),
            parts,
            dbfilename: cfg.dbfilename.clone(),
        },
    });
    Ok(targets)
}

/// BGREWRITEAOF: create the new incr files, list them in the manifest (after the current
/// ones: loading the old base and every incr in order stays correct whatever happens next),
/// register the job and return each shard's target. `Ok(None)`: appendonly is off.
pub fn prepare_rewrite(n: usize) -> Result<Option<Vec<Target>>, String> {
    let mut job = lock(&JOB);
    if let Some(j) = &*job {
        return Err(busy(j, Kind::Rewrite));
    }
    if SYNC.load(Ordering::Relaxed) {
        return Err(ERR_SYNC_BUSY.into());
    }
    let mut aof = lock(&AOF);
    let Some(st) = aof.as_mut() else {
        return Ok(None);
    };
    let err = |e: std::io::Error| format!("ERR cannot start the AOF rewrite: {e}");
    let dir = st.cfg.dir.clone();
    let name = st.cfg.filename.clone();
    let seq = st.manifest.seq + 1;
    let mut started = st.manifest.clone();
    started.seq = seq;
    let mut targets = Vec::with_capacity(n);
    let mut files = Vec::with_capacity(n);
    for (i, sf) in started.shards.iter_mut().enumerate() {
        let incr = AofManifest::incr_name(&name, seq, i);
        std::fs::File::create(dir.join(&incr)).map_err(err)?;
        sf.incrs.push(incr.clone());
        let base = dir.join(AofManifest::base_name(&name, seq, i));
        files.push(base.clone());
        targets.push(Target {
            path: base,
            incr: Some(dir.join(incr)),
        });
    }
    started
        .store(&AofManifest::path(&dir, &name))
        .map_err(err)?;
    st.manifest = started.clone();
    // What the manifest becomes on success: the new base and the new incr only.
    let mut done = started;
    for (i, sf) in done.shards.iter_mut().enumerate() {
        sf.base = Some(AofManifest::base_name(&name, seq, i));
        sf.incrs = vec![AofManifest::incr_name(&name, seq, i)];
    }
    *job = Some(Job {
        kind: Kind::Rewrite,
        started: Instant::now(),
        remaining: n,
        error: None,
        keys: 0,
        bytes: 0,
        files,
        plan: Plan::Rewrite { manifest: done },
    });
    Ok(Some(targets))
}

/// Statistics of one shard's file.
pub struct PartStats {
    pub records: u64,
    pub bytes: u64,
}

/// A shard's file is complete (or failed). The last one commits or abandons the job.
fn part_done(res: Result<PartStats, String>) {
    let mut guard = lock(&JOB);
    let Some(job) = guard.as_mut() else {
        return;
    };
    match res {
        Ok(s) => {
            job.keys += s.records;
            job.bytes += s.bytes;
        }
        Err(e) => {
            job.error.get_or_insert(e);
        }
    }
    job.remaining -= 1;
    if job.remaining > 0 {
        return;
    }
    let job = guard.take().expect("checked");
    drop(guard);
    let secs = job.started.elapsed().as_secs() as i64;
    let res = match job.error {
        Some(e) => Err(e),
        None => commit(&job.plan),
    };
    let what = match job.kind {
        Kind::Save => "BGSAVE",
        Kind::Rewrite => "AOF rewrite",
    };
    match &res {
        Ok(()) => eprintln!(
            "rudis: {what} done: {} keys, {} bytes, {:.1} ms",
            job.keys,
            job.bytes,
            job.started.elapsed().as_secs_f64() * 1000.0
        ),
        Err(e) => {
            eprintln!("rudis: {what} failed: {e}");
            for f in &job.files {
                let _ = std::fs::remove_file(f);
            }
        }
    }
    let ok = res.is_ok();
    match job.kind {
        Kind::Save => {
            BGSAVE_OK.store(ok, Ordering::Relaxed);
            LAST_BGSAVE_SECS.store(secs, Ordering::Relaxed);
            if ok {
                LAST_SAVE.store(unix_now(), Ordering::Relaxed);
            }
        }
        Kind::Rewrite => {
            REWRITE_OK.store(ok, Ordering::Relaxed);
            LAST_REWRITE_SECS.store(secs, Ordering::Relaxed);
        }
    }
}

/// Make the new files the current state (one atomic rename), then delete what is no longer
/// named.
fn commit(plan: &Plan) -> Result<(), String> {
    match plan {
        Plan::Save {
            manifest,
            parts,
            dbfilename,
        } => {
            let text = manifest::encode_snapshot_manifest(parts);
            snapshot::atomic_write(manifest, |w| std::io::Write::write_all(w, text.as_bytes()))
                .map_err(|e| format!("cannot write {}: {e}", manifest.display()))?;
            let dir = manifest.parent().unwrap_or(Path::new("."));
            manifest::remove_unlisted(dir, parts, |n| manifest::is_part(dbfilename, n));
            Ok(())
        }
        Plan::Rewrite { manifest: m } => {
            let mut aof = lock(&AOF);
            let st = aof.as_mut().ok_or("appendonly turned off")?;
            let path = AofManifest::path(&st.cfg.dir, &st.cfg.filename);
            m.store(&path)
                .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
            let old = std::mem::replace(&mut st.manifest, m.clone());
            let keep = m.files();
            for f in old.files() {
                if !keep.contains(&f) {
                    let _ = std::fs::remove_file(st.cfg.dir.join(f));
                }
            }
            Ok(())
        }
    }
}

/// Start the writer thread of one shard: it writes the blocks it receives to `path` and, on
/// `Finish`, completes the file and reports to the job. If the shard goes away first
/// (shutdown) or writing fails, the file is deleted and the job fails.
pub fn spawn_writer(path: PathBuf, shard: usize) -> SyncSender<Chunk> {
    let (tx, rx) = sync_channel::<Chunk>(QUEUE);
    let spawned = std::thread::Builder::new()
        .name(format!("snap-{shard}"))
        .spawn(move || {
            let res = write_part(&path, rx);
            if res.is_err() {
                let _ = std::fs::remove_file(&path);
            }
            part_done(res);
        });
    if let Err(e) = spawned {
        part_done(Err(format!("cannot start the writer thread: {e}")));
    }
    tx
}

fn write_part(path: &Path, rx: Receiver<Chunk>) -> Result<PartStats, String> {
    let err = |e: std::io::Error| format!("{}: {e}", path.display());
    let mut w = PartWriter::create(path).map_err(err)?;
    loop {
        match rx.recv() {
            Ok(Chunk::Data(b)) => {
                w.write(&b).map_err(err)?;
            }
            Ok(Chunk::Finish { records }) => {
                let bytes = w.finish().map_err(err)?;
                return Ok(PartStats { records, bytes });
            }
            Err(_) => return Err("aborted (shard stopped)".into()),
        }
    }
}

/// A shard could not start its part (the job fails).
pub fn fail_part(why: String) {
    part_done(Err(why));
}

/// A synchronous SAVE replaced `dbfilename` with a single snapshot file: the parts of the
/// previous BGSAVE are not named any more.
pub fn after_save() {
    saved();
    if running() == Some(Kind::Save) {
        return;
    }
    let cfg = snapshot::config();
    manifest::remove_unlisted(&cfg.dir, &[], |n| manifest::is_part(&cfg.dbfilename, n));
}
