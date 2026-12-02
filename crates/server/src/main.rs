mod clock;
mod cmd;
mod db;
mod glob;
mod net;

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

fn main() -> std::io::Result<()> {
    let port = parse_port();
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = net::event_loop::bind(addr)?;
    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&stop))?;
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&stop))?;
    eprintln!("rudis listening on {addr}");
    net::event_loop::EventLoop::new(listener)?.run(&stop)?;
    eprintln!("rudis: shutting down");
    Ok(())
}
