//! `loadgen`: a small load generator for the server (stage 9 benchmarks; redis-benchmark is not
//! available on the test VM).
//!
//! ```text
//! loadgen [--port 6379] [--clients 200] [--threads 2] [--pipeline 1] [--seconds 5]
//!         [--keys 100000] [--value 16] [--mode setget|hop] [--shards N]
//! ```
//!
//! - `setget` (default): `--clients` connections spread over `--threads` client threads. Each
//!   thread keeps every one of its connections busy: it writes `--pipeline` commands (half
//!   `SET`, half `GET` on random keys) to each connection, then reads all the replies, and
//!   repeats (like redis-benchmark's event loop with `-P`). Prints requests per second and the
//!   p50 / p99 of the round time (one round = one batch on every connection of a thread).
//! - `hop`: one connection; for each shard `s` of `--shards`, `GET` keys owned by `s` (same hash
//!   as the server), non-pipelined and with `--pipeline`. The connection's own shard answers
//!   without a channel hop (fast path); the others go through a channel to another thread.

use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

struct Args {
    port: u16,
    clients: usize,
    threads: usize,
    pipeline: usize,
    seconds: f64,
    keys: u64,
    value: usize,
    mode: String,
    shards: usize,
}

fn parse_args() -> Args {
    let mut a = Args {
        port: 6379,
        clients: 200,
        threads: 2,
        pipeline: 1,
        seconds: 5.0,
        keys: 100_000,
        value: 16,
        mode: "setget".into(),
        shards: 1,
    };
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut it = argv.iter();
    while let Some(k) = it.next() {
        let v = it.next().unwrap_or_else(|| panic!("{k} needs a value"));
        match k.as_str() {
            "--port" => a.port = v.parse().expect("port"),
            "--clients" => a.clients = v.parse().expect("clients"),
            "--threads" => a.threads = v.parse().expect("threads"),
            "--pipeline" => a.pipeline = v.parse().expect("pipeline"),
            "--seconds" => a.seconds = v.parse().expect("seconds"),
            "--keys" => a.keys = v.parse().expect("keys"),
            "--value" => a.value = v.parse().expect("value"),
            "--mode" => a.mode = v.clone(),
            "--shards" => a.shards = v.parse().expect("shards"),
            _ => panic!("unknown option {k}"),
        }
    }
    a
}

fn encode(buf: &mut Vec<u8>, args: &[&[u8]]) {
    buf.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        buf.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        buf.extend_from_slice(a);
        buf.extend_from_slice(b"\r\n");
    }
}

/// Read one reply (simple string, error, integer or bulk string); errors abort the run.
fn read_reply(r: &mut BufReader<TcpStream>, line: &mut Vec<u8>) -> io::Result<()> {
    line.clear();
    r.read_until(b'\n', line)?;
    match line.first() {
        Some(b'+') | Some(b':') => Ok(()),
        Some(b'-') => panic!("server error: {}", String::from_utf8_lossy(line)),
        Some(b'$') => {
            let n: i64 = std::str::from_utf8(&line[1..line.len() - 2])
                .unwrap()
                .parse()
                .unwrap();
            if n >= 0 {
                let mut skip = (n + 2) as usize;
                while skip > 0 {
                    let buf = r.fill_buf()?;
                    if buf.is_empty() {
                        return Err(io::ErrorKind::UnexpectedEof.into());
                    }
                    let k = buf.len().min(skip);
                    r.consume(k);
                    skip -= k;
                }
            }
            Ok(())
        }
        _ => Err(io::Error::other(format!(
            "unexpected reply {:?}",
            String::from_utf8_lossy(line)
        ))),
    }
}

fn connect(port: u16) -> (TcpStream, BufReader<TcpStream>) {
    let s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    s.set_nodelay(true).unwrap();
    let r = BufReader::with_capacity(64 * 1024, s.try_clone().unwrap());
    (s, r)
}

/// xorshift64*: cheap per-thread random keys.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
}

fn percentile(v: &mut [Duration], p: f64) -> Duration {
    if v.is_empty() {
        return Duration::ZERO;
    }
    v.sort_unstable();
    v[((v.len() as f64 - 1.0) * p) as usize]
}

fn setget(a: &Args) {
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let value = vec![b'x'; a.value];
    let threads: Vec<_> = (0..a.threads)
        .map(|t| {
            let n = a.clients / a.threads + usize::from(t < a.clients % a.threads);
            let (stop, done, value) = (Arc::clone(&stop), Arc::clone(&done), value.clone());
            let (port, pipeline, keys) = (a.port, a.pipeline, a.keys);
            std::thread::spawn(move || {
                let mut conns: Vec<_> = (0..n).map(|_| connect(port)).collect();
                let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ (t as u64 + 1));
                let mut req = Vec::new();
                let mut line = Vec::new();
                let mut rounds = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let start = Instant::now();
                    for (w, _) in conns.iter_mut() {
                        req.clear();
                        for i in 0..pipeline {
                            let key = format!("key:{:012}", rng.next() % keys);
                            if i % 2 == 0 {
                                encode(&mut req, &[b"SET", key.as_bytes(), &value]);
                            } else {
                                encode(&mut req, &[b"GET", key.as_bytes()]);
                            }
                        }
                        w.write_all(&req).expect("write");
                    }
                    for (_, r) in conns.iter_mut() {
                        for _ in 0..pipeline {
                            read_reply(r, &mut line).expect("read");
                        }
                    }
                    rounds.push(start.elapsed());
                    done.fetch_add((n * pipeline) as u64, Ordering::Relaxed);
                }
                rounds
            })
        })
        .collect();
    // Warm-up: the first 10% of the time is not counted.
    let warm = Duration::from_secs_f64(a.seconds * 0.1);
    std::thread::sleep(warm);
    let (c0, t0) = (done.load(Ordering::Relaxed), Instant::now());
    std::thread::sleep(Duration::from_secs_f64(a.seconds) - warm);
    let (c1, el) = (done.load(Ordering::Relaxed), t0.elapsed());
    stop.store(true, Ordering::Relaxed);
    let mut rounds: Vec<Duration> = threads
        .into_iter()
        .flat_map(|t| t.join().unwrap())
        .collect();
    let p50 = percentile(&mut rounds, 0.5);
    let p99 = percentile(&mut rounds, 0.99);
    println!(
        "clients={} threads={} pipeline={}: {:.0} req/s, round p50 {:.3} ms, p99 {:.3} ms",
        a.clients,
        a.threads,
        a.pipeline,
        (c1 - c0) as f64 / el.as_secs_f64(),
        p50.as_secs_f64() * 1e3,
        p99.as_secs_f64() * 1e3,
    );
}

/// Keys owned by shard `s` of `n` (the server's `shard_of`).
fn keys_of_shard(s: usize, n: usize, count: usize) -> Vec<String> {
    (0u64..)
        .map(|i| format!("hop:{i}"))
        .filter(|k| n == 1 || (xxhash_rust::xxh3::xxh3_64(k.as_bytes()) % n as u64) as usize == s)
        .take(count)
        .collect()
}

fn hop(a: &Args) {
    let (mut w, mut r) = connect(a.port);
    let mut line = Vec::new();
    let mut req = Vec::new();
    let per_mode = Duration::from_secs_f64(a.seconds / (2 * a.shards) as f64);
    for s in 0..a.shards {
        let keys = keys_of_shard(s, a.shards, 1000);
        req.clear();
        for k in &keys {
            encode(&mut req, &[b"SET", k.as_bytes(), b"v"]);
        }
        w.write_all(&req).unwrap();
        for _ in &keys {
            read_reply(&mut r, &mut line).unwrap();
        }
        for depth in [1, a.pipeline.max(1)] {
            let (start, mut n, mut i) = (Instant::now(), 0u64, 0usize);
            while start.elapsed() < per_mode {
                req.clear();
                for _ in 0..depth {
                    encode(&mut req, &[b"GET", keys[i % keys.len()].as_bytes()]);
                    i += 1;
                }
                w.write_all(&req).unwrap();
                for _ in 0..depth {
                    read_reply(&mut r, &mut line).unwrap();
                }
                n += depth as u64;
            }
            let el = start.elapsed().as_secs_f64();
            println!(
                "shard {s}, pipeline {depth}: {:.0} req/s ({:.1} us/req)",
                n as f64 / el,
                el * 1e6 / n as f64
            );
        }
    }
}

fn main() {
    let a = parse_args();
    match a.mode.as_str() {
        "setget" => setget(&a),
        "hop" => hop(&a),
        m => panic!("unknown mode {m}"),
    }
}
