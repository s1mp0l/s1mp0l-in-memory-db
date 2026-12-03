mod clock;
mod cmd;
mod config;
mod db;
mod evict;
mod glob;
mod mem;
mod net;
mod persist;
mod shard;

#[global_allocator]
static ALLOC: mem::CountingAlloc = mem::CountingAlloc;

use shard::{Shard, shard_of};
use std::net::SocketAddr;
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

/// Replay every shard's AOF file (in parallel, one loader thread per shard).
fn load_aofs(shards: &mut [Shard], cfg: &persist::aof::AofConfig) {
    let n = shards.len();
    std::thread::scope(|sc| {
        let jobs: Vec<_> = shards
            .iter_mut()
            .map(|s| {
                let path = cfg.shard_path(s.id, n);
                sc.spawn(move || (path.clone(), s.load_aof(&path)))
            })
            .collect();
        for j in jobs {
            match j.join().expect("AOF loader panicked") {
                (p, Ok(st)) => eprintln!(
                    "rudis: AOF {} loaded: {} commands ({} bytes of torn tail dropped)",
                    p.display(),
                    st.commands,
                    st.truncated
                ),
                (_, Err(e)) => fatal(e),
            }
        }
    });
}

fn main() -> std::io::Result<()> {
    let port = parse_port();
    let n = threads();
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listeners = net::server::bind_all(addr, n)?;
    config::from_args(arg_value).unwrap_or_else(|e| fatal(e));
    let snap = snapshot_config();
    std::fs::create_dir_all(&snap.dir)?;
    persist::snapshot::set_config(snap.clone());
    let mut shards: Vec<Shard> = (0..n).map(|i| Shard::new(i, n)).collect();
    let aof_cfg = persist::aof::AofConfig::from_args(arg_value).unwrap_or_else(|e| fatal(e));
    // With appendonly on, existing AOF files are the source of truth and the snapshot is ignored.
    let aof_exists = aof_cfg.enabled && aof_cfg.check_layout(n).unwrap_or_else(|e| fatal(e));
    if aof_exists {
        load_aofs(&mut shards, &aof_cfg);
    }
    let snap_path = snap.path();
    let mut from_snapshot = false;
    if !aof_exists && snap_path.exists() {
        let recs = persist::snapshot::read_file(&snap_path).unwrap_or_else(|e| fatal(e));
        from_snapshot = !recs.is_empty();
        eprintln!(
            "rudis: loaded {} keys from {}",
            recs.len(),
            snap_path.display()
        );
        for (db, k, e) in recs {
            shards[shard_of(&k, n)].dbs[db].insert(&k, e.value, e.expire_at);
        }
    }
    if aof_cfg.enabled {
        for s in &mut shards {
            s.enable_aof(aof_cfg.clone())?;
            if from_snapshot {
                // Seed new AOF files with whatever the snapshot loaded.
                s.rewrite_aof();
            }
        }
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
