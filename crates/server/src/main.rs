mod clock;
mod cmd;
mod config;
mod db;
mod evict;
mod glob;
mod mem;
mod net;
mod persist;

#[global_allocator]
static ALLOC: mem::CountingAlloc = mem::CountingAlloc;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

const DEFAULT_PORT: u16 = 6380;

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

fn main() -> std::io::Result<()> {
    let port = parse_port();
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = net::event_loop::bind(addr)?;
    config::from_args(arg_value).unwrap_or_else(|e| {
        eprintln!("rudis: FATAL: {e}");
        std::process::exit(1);
    });
    let snap = snapshot_config();
    std::fs::create_dir_all(&snap.dir)?;
    persist::snapshot::set_config(snap.clone());
    let mut ev = net::event_loop::EventLoop::new(listener)?;
    let aof_cfg = persist::aof::AofConfig::from_args(arg_value).unwrap_or_else(|e| {
        eprintln!("rudis: FATAL: {e}");
        std::process::exit(1);
    });
    // With appendonly on, an existing AOF is the source of truth and the snapshot is ignored.
    let aof_exists = aof_cfg.enabled && aof_cfg.path().exists();
    if aof_exists {
        match ev.load_aof(&aof_cfg) {
            Ok(s) => eprintln!(
                "rudis: AOF loaded: {} commands ({} bytes of torn tail dropped)",
                s.commands, s.truncated
            ),
            Err(e) => {
                eprintln!("rudis: FATAL: {e}");
                std::process::exit(1);
            }
        }
    }
    let snap_path = snap.path();
    let mut from_snapshot = false;
    if !aof_exists && snap_path.exists() {
        match persist::snapshot::load(&snap_path, ev.dbs_mut()) {
            Ok(n) => {
                from_snapshot = n > 0;
                eprintln!("rudis: loaded {n} keys from {}", snap_path.display());
            }
            Err(e) => {
                eprintln!("rudis: FATAL: {e}");
                std::process::exit(1);
            }
        }
    }
    if aof_cfg.enabled {
        ev.enable_aof(aof_cfg)?;
        if from_snapshot {
            // Seed a new AOF with whatever the snapshot loaded.
            ev.rewrite_aof();
        }
    }
    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&stop))?;
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&stop))?;
    eprintln!("rudis listening on {addr}");
    ev.run(&stop)?;
    eprintln!("rudis: shutting down");
    Ok(())
}
