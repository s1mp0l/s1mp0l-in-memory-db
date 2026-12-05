mod clock;
mod cmd;
mod config;
mod db;
mod encoding;
mod evict;
mod glob;
mod mem;
mod net;
mod persist;
mod repl;
mod shard;
mod txn;

#[global_allocator]
static ALLOC: mem::CountingAlloc = mem::CountingAlloc;

use persist::aof::AofConfig;
use persist::manifest::{self, AofManifest, ShardFiles};
use shard::{Shard, shard_of};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const DEFAULT_PORT: u16 = 6380;
/// Default `--threads`: one shard. The AOF layout depends on the shard count, so the default
/// does not follow the machine's core count; pass `--threads $(nproc)` for thread-per-core.
const DEFAULT_THREADS: usize = 1;
const MAX_THREADS: usize = 256;

fn parse_port() -> u16 {
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == "--port" {
            return args
                .next()
                .and_then(|v| v.parse().ok())
                .expect("--port requires a valid port number");
        }
        if let Some(v) = a.strip_prefix("--port=") {
            return v.parse().expect("invalid --port value");
        }
    }
    DEFAULT_PORT
}

/// Value of `--name value` / `--name=value`, if given.
fn arg_value(name: &str) -> Option<String> {
    let flag = format!("--{name}");
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == flag {
            return Some(
                args.next()
                    .unwrap_or_else(|| panic!("{flag} requires a value")),
            );
        }
        if let Some(v) = a.strip_prefix(&format!("{flag}=")) {
            return Some(v.to_string());
        }
    }
    None
}

/// `--replicaof host port` (or `--replicaof "host port"` / `host:port`).
fn replicaof_arg() -> Option<(String, u16)> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let i = args.iter().position(|a| a == "--replicaof")?;
    let mut words: Vec<String> = Vec::new();
    for a in args.iter().skip(i + 1).take(2) {
        if a.starts_with("--") {
            break;
        }
        words.extend(
            a.split([' ', ':'])
                .filter(|w| !w.is_empty())
                .map(String::from),
        );
    }
    match words.as_slice() {
        [host, port, ..] => match port.parse::<u16>() {
            Ok(p) if p > 0 => Some((host.clone(), p)),
            _ => fatal(format!("--replicaof: invalid port '{port}'")),
        },
        _ => fatal("--replicaof requires a host and a port"),
    }
}

fn fatal(msg: impl std::fmt::Display) -> ! {
    eprintln!("rudis: FATAL: {msg}");
    std::process::exit(1);
}

fn snapshot_config() -> persist::snapshot::SnapshotConfig {
    let mut c = persist::snapshot::SnapshotConfig::default();
    if let Some(d) = arg_value("dir") {
        c.dir = d.into();
    }
    if let Some(f) = arg_value("dbfilename") {
        c.dbfilename = f;
    }
    c
}

fn threads() -> usize {
    match arg_value("threads") {
        None => DEFAULT_THREADS,
        Some(v) => v
            .parse()
            .ok()
            .filter(|n| (1..=MAX_THREADS).contains(n))
            .unwrap_or_else(|| fatal(format!("--threads must be 1..={MAX_THREADS}, got '{v}'"))),
    }
}

/// Replay every shard's AOF files (base, then incr files; in parallel, one loader thread per
/// shard).
fn load_aofs(shards: &mut [Shard], dir: &Path, m: &AofManifest) {
    std::thread::scope(|sc| {
        let jobs: Vec<_> = shards
            .iter_mut()
            .zip(&m.shards)
            .map(|(s, files)| sc.spawn(move || (s.id, s.load_aof(dir, files))))
            .collect();
        for j in jobs {
            match j.join().expect("AOF loader panicked") {
                (i, Ok((keys, st))) => eprintln!(
                    "rudis: AOF of shard {i} loaded: {keys} keys from the base, {} commands ({} bytes of torn tail dropped)",
                    st.commands, st.truncated
                ),
                (_, Err(e)) => fatal(e),
            }
        }
    });
}

/// Load the snapshot (`dbfilename`: one file, or a manifest of parts) into the shards; delete
/// parts no manifest names. Returns whether any key was loaded.
fn load_snapshot(
    shards: &mut [Shard],
    snap: &persist::snapshot::SnapshotConfig,
    load: bool,
) -> bool {
    let path = snap.path();
    let n = shards.len();
    let mut any = false;
    if load && let Some(recs) = persist::snapshot::read_any(&path).unwrap_or_else(|e| fatal(e)) {
        any = !recs.is_empty();
        eprintln!("rudis: loaded {} keys from {}", recs.len(), path.display());
        for (db, k, e) in recs {
            shards[shard_of(&k, n)].dbs[db].insert(&k, e.value, e.expire_at);
        }
    }
    let listed = std::fs::read_to_string(&path)
        .ok()
        .filter(|t| t.starts_with(manifest::SNAP_MAGIC))
        .and_then(|t| manifest::parse_snapshot_manifest(&path, &t).ok())
        .unwrap_or_default();
    manifest::remove_unlisted(&snap.dir, &listed, |f| {
        manifest::is_part(&snap.dbfilename, f)
    });
    any
}

/// appendonly on: find the AOF state (manifest; stage 6 single files are adopted into one; a
/// new manifest when there is no AOF yet, seeded from the snapshot), load it and open each
/// shard's current incr file. With an AOF, the snapshot is not loaded.
fn setup_aof(shards: &mut [Shard], cfg: &AofConfig, snap: &persist::snapshot::SnapshotConfig) {
    let n = shards.len();
    let dir = cfg.dir.clone();
    let mpath = AofManifest::path(&dir, &cfg.filename);
    let store = |m: &AofManifest| {
        m.store(&mpath)
            .unwrap_or_else(|e| fatal(format!("cannot write {}: {e}", mpath.display())))
    };
    let m = match AofManifest::load(&mpath).unwrap_or_else(|e| fatal(e)) {
        Some(m) => {
            if m.shards.len() != n {
                fatal(format!(
                    "{} belongs to a server started with --threads {} (this one has {n}); restart with the old value (AOF resharding is not implemented)",
                    mpath.display(),
                    m.shards.len()
                ));
            }
            load_aofs(shards, &dir, &m);
            load_snapshot(shards, snap, false);
            m
        }
        None if cfg.check_layout(n).unwrap_or_else(|e| fatal(e)) => {
            // Stage 6 layout: one file per shard becomes that shard's first incr file.
            let m = AofManifest {
                seq: 0,
                shards: (0..n)
                    .map(|i| ShardFiles {
                        base: None,
                        incrs: vec![file_name(&cfg.shard_path(i, n))],
                    })
                    .collect(),
            };
            load_aofs(shards, &dir, &m);
            load_snapshot(shards, snap, false);
            store(&m);
            m
        }
        None => {
            let seeded = load_snapshot(shards, snap, true);
            let mut m = AofManifest {
                seq: 1,
                shards: Vec::with_capacity(n),
            };
            for s in shards.iter() {
                let incr = AofManifest::incr_name(&cfg.filename, 1, s.id);
                std::fs::File::create(dir.join(&incr))
                    .unwrap_or_else(|e| fatal(format!("cannot create {incr}: {e}")));
                let base = (seeded && s.dbs.iter().any(|d| d.len() > 0)).then(|| {
                    // Seed the AOF with what the snapshot loaded.
                    let b = AofManifest::base_name(&cfg.filename, 1, s.id);
                    let dbs: Vec<&db::Db> = s.dbs.iter().collect();
                    persist::snapshot::save(&dir.join(&b), &dbs)
                        .unwrap_or_else(|e| fatal(format!("cannot write {b}: {e}")));
                    b
                });
                m.shards.push(ShardFiles {
                    base,
                    incrs: vec![incr],
                });
            }
            store(&m);
            m
        }
    };
    manifest::remove_unlisted(&dir, &m.files(), |f| AofManifest::is_ours(&cfg.filename, f));
    for (s, files) in shards.iter_mut().zip(&m.shards) {
        let incr = dir.join(files.incrs.last().expect("parse checks"));
        s.enable_aof(cfg.clone(), incr)
            .unwrap_or_else(|e| fatal(format!("cannot open the AOF: {e}")));
    }
    persist::job::set_aof(cfg.clone(), m);
}

fn file_name(p: &Path) -> String {
    p.file_name()
        .map(|f| f.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn main() -> std::io::Result<()> {
    let port = parse_port();
    let n = threads();
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listeners = net::server::bind_all(addr, n)?;
    repl::set_port(listeners[0].local_addr()?.port());
    if let Some(v) = arg_value("repl-backlog-size") {
        let size = config::parse_memory(&v)
            .unwrap_or_else(|| fatal(format!("--repl-backlog-size: invalid size '{v}'")));
        repl::backlog::set_size(size as usize);
    }
    let replicaof = replicaof_arg();
    config::from_args(arg_value).unwrap_or_else(|e| fatal(e));
    let snap = snapshot_config();
    std::fs::create_dir_all(&snap.dir)?;
    persist::snapshot::set_config(snap.clone());
    persist::job::init_lastsave();
    let mut shards: Vec<Shard> = (0..n).map(|i| Shard::new(i, n)).collect();
    if let Some((host, port)) = replicaof {
        // A replica from the start: the link task starts with the shard threads.
        shards.iter_mut().for_each(|s| s.set_replica(true));
        repl::init_replica(host, port);
    }
    let aof_cfg = AofConfig::from_args(arg_value).unwrap_or_else(|e| fatal(e));
    if aof_cfg.enabled {
        std::fs::create_dir_all(&aof_cfg.dir)?;
        setup_aof(&mut shards, &aof_cfg, &snap);
    } else {
        load_snapshot(&mut shards, &snap, true);
    }
    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&stop))?;
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&stop))?;

    let (handles, receivers) = net::server::channels(n);
    let handles = Arc::new(handles);
    let mut threads = Vec::with_capacity(n);
    for ((shard, rx), listener) in shards.into_iter().zip(receivers).zip(listeners) {
        let handles = Arc::clone(&handles);
        threads.push(
            std::thread::Builder::new()
                .name(format!("shard-{}", shard.id))
                .spawn(move || net::server::run_thread(shard, rx, listener, handles))?,
        );
    }
    eprintln!("rudis listening on {addr} with {n} thread(s)");
    while !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(50));
    }
    eprintln!("rudis: shutting down");
    for h in handles.iter() {
        drop(h.submit(|s| s.stopping = true));
    }
    for t in threads {
        match t.join() {
            Ok(Err(e)) => eprintln!("rudis: shard thread failed: {e}"),
            Err(_) => eprintln!("rudis: shard thread panicked"),
            Ok(Ok(())) => {}
        }
    }
    Ok(())
}
