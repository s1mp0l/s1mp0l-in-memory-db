//! `loadgen`: a small load generator for the server (stage 9 benchmarks; redis-benchmark is not
//! available on the test VM).
//!
//! ```text
//! loadgen [--port 6379] [--clients 200] [--threads 2] [--pipeline 1] [--seconds 5]
//!         [--keys 100000] [--value 16] [--mode setget|mset|mget|multi|hop|fill|probe] [--shards N] [--width 4]
//!         [--job BGSAVE] [--job-at 2] [--replica PORT]
//! ```
//!
//! - `setget` (default): `--clients` connections spread over `--threads` client threads. Each
//!   thread keeps every one of its connections busy: it writes `--pipeline` commands (half
//!   `SET`, half `GET` on random keys) to each connection, then reads all the replies, and
//!   repeats (like redis-benchmark's event loop with `-P`). Prints requests per second and the
//!   p50 / p99 of the round time (one round = one batch on every connection of a thread).
//! - `mset` / `mget` / `multi`: the same loop with `MSET` / `MGET` of `--width` random keys, or a
//!   transaction `MULTI`, `INCRBY` of `--width` random keys, `EXEC` (one operation each; with N
//!   shards the keys are mostly on different shards).
//! - `hop`: one connection; for each shard `s` of `--shards`, `GET` keys owned by `s` (same hash
//!   as the server), non-pipelined and with `--pipeline`. The connection's own shard answers
//!   without a channel hop (fast path); the others go through a channel to another thread.
//! - `sync` (stage 11C): `REPLICAOF` on the server at `--replica` towards `--port`; reports the time
//!   until the replica's link is up (full sync done) and the master's memory peak meanwhile.
//! - `lag`: every 10 ms `SET` a counter on the master (`--port`) and time until the replica
//!   (`--replica`) returns it; run next to a write load to see the replication lag.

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
    /// `probe`: command started on a second connection at `job_at` seconds.
    job: String,
    job_at: f64,
    /// `probe`: right after the job starts, time `SADD <touch> x` (first write to a big value).
    touch: Option<String>,
    /// `fill`: also build a set of this many members under the key `bigset`.
    bigset: u64,
    /// `mset` / `mget` / `multi`: keys per command (per transaction for `multi`).
    width: usize,
    /// `sync` / `lag`: the replica's port.
    replica: u16,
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
        job: "BGSAVE".into(),
        job_at: 2.0,
        touch: None,
        bigset: 0,
        width: 4,
        replica: 0,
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
            "--job" => a.job = v.clone(),
            "--job-at" => a.job_at = v.parse().expect("job-at"),
            "--touch" => a.touch = Some(v.clone()),
            "--bigset" => a.bigset = v.parse().expect("bigset"),
            "--width" => a.width = v.parse().expect("width"),
            "--replica" => a.replica = v.parse().expect("replica"),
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

/// Read one reply (simple string, error, integer, bulk string or array); errors abort the run.
fn read_reply(r: &mut BufReader<TcpStream>, line: &mut Vec<u8>) -> io::Result<()> {
    line.clear();
    r.read_until(b'\n', line)?;
    match line.first() {
        Some(b'+') | Some(b':') => Ok(()),
        Some(b'*') => {
            let n: i64 = std::str::from_utf8(&line[1..line.len() - 2])
                .unwrap()
                .parse()
                .unwrap();
            for _ in 0..n.max(0) {
                read_reply(r, line)?;
            }
            Ok(())
        }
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

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    SetGet,
    Mset,
    Mget,
    Multi,
}

fn setget(a: &Args) {
    let mode = match a.mode.as_str() {
        "mset" => Mode::Mset,
        "mget" => Mode::Mget,
        "multi" => Mode::Multi,
        _ => Mode::SetGet,
    };
    // Replies per operation: MULTI, QUEUED per command, EXEC.
    let replies = if mode == Mode::Multi { a.width + 2 } else { 1 };
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let value = vec![b'x'; a.value];
    let threads: Vec<_> = (0..a.threads)
        .map(|t| {
            let n = a.clients / a.threads + usize::from(t < a.clients % a.threads);
            let (stop, done, value) = (Arc::clone(&stop), Arc::clone(&done), value.clone());
            let (port, pipeline, keys, width) = (a.port, a.pipeline, a.keys, a.width);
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
                            let mut key = || format!("key:{:012}", rng.next() % keys);
                            match mode {
                                Mode::SetGet if i % 2 == 0 => {
                                    encode(&mut req, &[b"SET", key().as_bytes(), &value])
                                }
                                Mode::SetGet => encode(&mut req, &[b"GET", key().as_bytes()]),
                                Mode::Mset => {
                                    let ks: Vec<String> = (0..width).map(|_| key()).collect();
                                    let mut args: Vec<&[u8]> = vec![b"MSET"];
                                    for k in &ks {
                                        args.push(k.as_bytes());
                                        args.push(&value);
                                    }
                                    encode(&mut req, &args);
                                }
                                Mode::Mget => {
                                    let ks: Vec<String> = (0..width).map(|_| key()).collect();
                                    let mut args: Vec<&[u8]> = vec![b"MGET"];
                                    args.extend(ks.iter().map(|k| k.as_bytes()));
                                    encode(&mut req, &args);
                                }
                                Mode::Multi => {
                                    encode(&mut req, &[b"MULTI"]);
                                    for _ in 0..width {
                                        let k = format!("acct:{:012}", rng.next() % keys);
                                        encode(&mut req, &[b"INCRBY", k.as_bytes(), b"1"]);
                                    }
                                    encode(&mut req, &[b"EXEC"]);
                                }
                            }
                        }
                        w.write_all(&req).expect("write");
                    }
                    for (_, r) in conns.iter_mut() {
                        for _ in 0..pipeline * replies {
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
        "{} clients={} threads={} pipeline={}: {:.0} ops/s, round p50 {:.3} ms, p99 {:.3} ms",
        a.mode,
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
        "setget" | "mset" | "mget" | "multi" => setget(&a),
        "hop" => hop(&a),
        "fill" => fill(&a),
        "probe" => probe(&a),
        "sync" => sync(&a),
        "lag" => lag(&a),
        m => panic!("unknown mode {m}"),
    }
}

fn fill(a: &Args) {
    let (mut w, mut r) = connect(a.port);
    let mut line = Vec::new();
    let mut req = Vec::new();
    let value = vec![b'x'; a.value];
    let start = Instant::now();
    let mut i = 0u64;
    while i < a.keys {
        req.clear();
        let end = (i + 1000).min(a.keys);
        for k in i..end {
            encode(
                &mut req,
                &[b"SET", format!("key:{k:012}").as_bytes(), &value],
            );
        }
        w.write_all(&req).unwrap();
        for _ in i..end {
            read_reply(&mut r, &mut line).unwrap();
        }
        i = end;
    }
    let mut i = 0u64;
    while i < a.bigset {
        req.clear();
        let end = (i + 1000).min(a.bigset);
        let members: Vec<String> = (i..end).map(|m| format!("member:{m}")).collect();
        let mut args: Vec<&[u8]> = vec![b"SADD", b"bigset"];
        args.extend(members.iter().map(|m| m.as_bytes()));
        encode(&mut req, &args);
        w.write_all(&req).unwrap();
        read_reply(&mut r, &mut line).unwrap();
        i = end;
    }
    println!(
        "filled {} keys in {:.1} s",
        a.keys,
        start.elapsed().as_secs_f64()
    );
}

/// Send one command, return the whole reply when it is a bulk string (INFO), else the line.
fn call(w: &mut TcpStream, r: &mut BufReader<TcpStream>, args: &[&[u8]]) -> String {
    let mut req = Vec::new();
    encode(&mut req, args);
    w.write_all(&req).unwrap();
    let mut line = Vec::new();
    r.read_until(b'\n', &mut line).unwrap();
    if line.first() == Some(&b'$') {
        let n: usize = std::str::from_utf8(&line[1..line.len() - 2])
            .unwrap()
            .parse()
            .unwrap();
        let mut body = vec![0u8; n + 2];
        std::io::Read::read_exact(r, &mut body).unwrap();
        return String::from_utf8_lossy(&body[..n]).into_owned();
    }
    String::from_utf8_lossy(&line).trim_end().to_string()
}

fn info_field(text: &str, name: &str) -> Option<u64> {
    text.lines()
        .find_map(|l| l.strip_prefix(&format!("{name}:")))
        .and_then(|v| v.trim().parse().ok())
}

fn probe(a: &Args) {
    let stop = Arc::new(AtomicBool::new(false));
    let (port, keys, seconds) = (a.port, a.keys, a.seconds);
    let t0 = Instant::now();
    let prober = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let (mut w, mut r) = connect(port);
            let mut rng = Rng(0x1234_5678_9abc_def1);
            let mut line = Vec::new();
            let mut req = Vec::new();
            let mut lat: Vec<(Duration, Duration)> = Vec::new();
            while !stop.load(Ordering::Relaxed) && t0.elapsed().as_secs_f64() < seconds {
                req.clear();
                let key = format!("key:{:012}", rng.next() % keys);
                encode(&mut req, &[b"GET", key.as_bytes()]);
                let s = Instant::now();
                w.write_all(&req).unwrap();
                read_reply(&mut r, &mut line).unwrap();
                lat.push((s - t0, s.elapsed()));
            }
            lat
        })
    };
    let (mut w, mut r) = connect(port);
    let base_mem = info_field(&call(&mut w, &mut r, &[b"INFO"]), "used_memory").unwrap_or(0);
    std::thread::sleep(Duration::from_secs_f64(a.job_at));
    let job_start = t0.elapsed();
    let mut job_end = job_start;
    let mut peak = base_mem;
    if a.job != "NONE" {
        let reply = call(&mut w, &mut r, &[a.job.as_bytes()]);
        println!(
            "{} -> {reply} after {:.1} ms",
            a.job,
            (t0.elapsed() - job_start).as_secs_f64() * 1e3
        );
        if let Some(k) = &a.touch {
            for m in ["probe-member-1", "probe-member-2"] {
                let s = Instant::now();
                let res = call(&mut w, &mut r, &[b"SADD", k.as_bytes(), m.as_bytes()]);
                println!(
                    "SADD {k} {m} during the job: {res} in {:.3} ms",
                    s.elapsed().as_secs_f64() * 1e3
                );
            }
        }
        loop {
            let info = call(&mut w, &mut r, &[b"INFO"]);
            peak = peak.max(info_field(&info, "used_memory").unwrap_or(0));
            let busy = info_field(&info, "rdb_bgsave_in_progress") == Some(1)
                || info_field(&info, "aof_rewrite_in_progress") == Some(1);
            if !busy {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        job_end = t0.elapsed();
    }
    let lat = prober.join().unwrap();
    stop.store(true, Ordering::Relaxed);
    let report = |name: &str, from: Duration, to: Duration| {
        let mut v: Vec<Duration> = lat
            .iter()
            .filter(|(at, d)| *at + *d >= from && *at < to)
            .map(|(_, d)| *d)
            .collect();
        if v.is_empty() {
            return;
        }
        let n = v.len();
        let over = |ms: u64| v.iter().filter(|d| **d > Duration::from_millis(ms)).count();
        let (o10, o100) = (over(10), over(100));
        let p99 = percentile(&mut v, 0.99);
        let p999 = percentile(&mut v, 0.999);
        let max = *v.last().unwrap();
        println!(
            "{name:7} {n:8} GETs, p99 {:.3} ms, p99.9 {:.3} ms, max {:.2} ms, >10 ms: {o10}, >100 ms: {o100}",
            p99.as_secs_f64() * 1e3,
            p999.as_secs_f64() * 1e3,
            max.as_secs_f64() * 1e3,
        );
    };
    println!(
        "job {} lasted {:.0} ms; used_memory before {:.1} MB, peak during {:.1} MB (+{:.1} MB)",
        a.job,
        (job_end - job_start).as_secs_f64() * 1e3,
        base_mem as f64 / 1e6,
        peak as f64 / 1e6,
        (peak.saturating_sub(base_mem)) as f64 / 1e6
    );
    report("before", Duration::ZERO, job_start);
    report("during", job_start, job_end);
    report("after", job_end, Duration::from_secs_f64(seconds));
}

/// `sync`: start a full sync and time it.
fn sync(a: &Args) {
    let (mut mw, mut mr) = connect(a.port);
    let (mut w, mut r) = connect(a.replica);
    let base = info_field(&call(&mut mw, &mut mr, &[b"INFO"]), "used_memory").unwrap_or(0);
    let port = a.port.to_string();
    let start = Instant::now();
    let reply = call(
        &mut w,
        &mut r,
        &[b"REPLICAOF", b"127.0.0.1", port.as_bytes()],
    );
    println!("REPLICAOF -> {reply}");
    let mut peak = base;
    loop {
        let info = call(&mut w, &mut r, &[b"INFO"]);
        if info.contains("master_link_status:up") {
            break;
        }
        peak =
            peak.max(info_field(&call(&mut mw, &mut mr, &[b"INFO"]), "used_memory").unwrap_or(0));
        std::thread::sleep(Duration::from_millis(10));
    }
    let keys = call(&mut w, &mut r, &[b"DBSIZE"]);
    println!(
        "full sync done in {:.2} s (replica DBSIZE {keys}); master used_memory {:.1} MB, peak during the sync {:.1} MB",
        start.elapsed().as_secs_f64(),
        base as f64 / 1e6,
        peak as f64 / 1e6
    );
}

/// `lag`: replication lag of a marker key, sampled every 10 ms for `--seconds`.
fn lag(a: &Args) {
    let (mut mw, mut mr) = connect(a.port);
    let (mut w, mut r) = connect(a.replica);
    let t0 = Instant::now();
    let mut lat = Vec::new();
    let mut i = 0u64;
    while t0.elapsed().as_secs_f64() < a.seconds {
        i += 1;
        let v = i.to_string();
        call(&mut mw, &mut mr, &[b"SET", b"lag:probe", v.as_bytes()]);
        let s = Instant::now();
        let mut line = Vec::new();
        loop {
            let mut req = Vec::new();
            encode(&mut req, &[b"GET", b"lag:probe"]);
            w.write_all(&req).unwrap();
            line.clear();
            r.read_until(b'\n', &mut line).unwrap();
            let mut got = Vec::new();
            if line.starts_with(b"$") && !line.starts_with(b"$-1") {
                r.read_until(b'\n', &mut got).unwrap();
            }
            if got.strip_suffix(b"\r\n") == Some(v.as_bytes()) {
                break;
            }
            if s.elapsed() > Duration::from_secs(30) {
                panic!("the replica never got {v}");
            }
        }
        lat.push(s.elapsed());
        std::thread::sleep(Duration::from_millis(10));
    }
    let n = lat.len();
    let p50 = percentile(&mut lat, 0.5);
    let p99 = percentile(&mut lat, 0.99);
    let max = *lat.last().unwrap();
    println!(
        "{n} probes: lag p50 {:.3} ms, p99 {:.3} ms, max {:.2} ms",
        p50.as_secs_f64() * 1e3,
        p99.as_secs_f64() * 1e3,
        max.as_secs_f64() * 1e3
    );
}
