use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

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

/// Этап 0: один read == одна команда (намеренно наивно, убирается на этапе 1).
fn handle(mut stream: TcpStream) {
    let mut buf = [0u8; 4096];
    loop {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                if buf[..n].windows(4).any(|w| w.eq_ignore_ascii_case(b"PING"))
                    && stream.write_all(b"+PONG\r\n").is_err()
                {
                    return;
                }
            }
        }
    }
}

fn main() -> std::io::Result<()> {
    let port = parse_port();
    // std on Unix sets SO_REUSEADDR itself in TcpListener::bind.
    let listener = TcpListener::bind(("127.0.0.1", port))?;
    eprintln!("rudis listening on 127.0.0.1:{port}");
    for stream in listener.incoming().flatten() {
        thread::spawn(move || handle(stream));
    }
    Ok(())
}
