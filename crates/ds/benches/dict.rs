//! Throughput (criterion) and max single-insert latency (custom, printed).
//!
//! `cargo bench -p ds` runs both. `LAT_KEYS=10000000` sets the latency key count
//! (default 10M); `LAT_ONLY=1` skips criterion; `NO_LAT=1` skips latency.
use criterion::{BatchSize, Criterion, black_box};
use ds::{Dict, Mode};
use std::collections::HashMap;
use std::time::{Duration, Instant};

const N: u64 = 1_000_000;

fn keys(n: u64) -> Vec<u64> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        })
        .collect()
}

fn throughput(c: &mut Criterion) {
    let ks = keys(N);
    let mut g = c.benchmark_group("insert_1M");
    g.sample_size(10);
    g.bench_function("std_hashmap", |b| {
        b.iter(|| {
            let mut m = HashMap::new();
            for &k in &ks {
                m.insert(k, k);
            }
            black_box(m.len())
        })
    });
    for (name, mode) in [
        ("dict_incremental", Mode::Incremental),
        ("dict_all_at_once", Mode::AllAtOnce),
    ] {
        g.bench_function(name, |b| {
            b.iter(|| {
                let mut m = Dict::with_mode(mode);
                for &k in &ks {
                    m.insert(k, k);
                }
                black_box(m.len())
            })
        });
    }
    g.finish();

    let mut g = c.benchmark_group("get_1M");
    g.sample_size(10);
    let std_m: HashMap<u64, u64> = ks.iter().map(|&k| (k, k)).collect();
    g.bench_function("std_hashmap", |b| {
        b.iter_batched(
            || (),
            |_| {
                let mut s = 0;
                for k in &ks {
                    s += std_m[k];
                }
                black_box(s)
            },
            BatchSize::PerIteration,
        )
    });
    let mut d = Dict::new();
    for &k in &ks {
        d.insert(k, k);
    }
    d.rehash_for(Duration::from_secs(60));
    g.bench_function("dict", |b| {
        b.iter(|| {
            let mut s = 0;
            for k in &ks {
                s += *d.get(k).unwrap();
            }
            black_box(s)
        })
    });
    g.finish();
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    sorted[((sorted.len() - 1) as f64 * p) as usize]
}

fn latency(n: u64) {
    println!("\nsingle-insert latency, {n} sequential inserts of random u64 keys");
    let ks = keys(n);
    fn run(name: &str, ks: &[u64], mut ins: impl FnMut(u64)) {
        let mut lat = Vec::with_capacity(ks.len());
        let total = Instant::now();
        for &k in ks {
            let t = Instant::now();
            ins(k);
            lat.push(t.elapsed().as_nanos() as u64);
        }
        let total = total.elapsed();
        let (imax, max) = lat
            .iter()
            .enumerate()
            .max_by_key(|x| x.1)
            .map(|(i, m)| (i, *m))
            .unwrap();
        lat.sort_unstable();
        println!(
            "{name:<18} total {:>7.2}s  p50 {:>5}ns  p99 {:>6}ns  p99.99 {:>8}ns  max {:>12.3}ms (at insert #{imax})",
            total.as_secs_f64(),
            percentile(&lat, 0.5),
            percentile(&lat, 0.99),
            percentile(&lat, 0.9999),
            max as f64 / 1e6,
        );
    }
    {
        let mut m = HashMap::new();
        run("std_hashmap", &ks, |k| {
            m.insert(k, k);
        });
    }
    {
        let mut m = Dict::with_mode(Mode::AllAtOnce);
        run("dict_all_at_once", &ks, |k| {
            m.insert(k, k);
        });
    }
    {
        let mut m = Dict::with_mode(Mode::Incremental);
        run("dict_incremental", &ks, |k| {
            m.insert(k, k);
        });
    }
}

fn main() {
    if std::env::var_os("LAT_ONLY").is_none() {
        let mut c = Criterion::default().configure_from_args();
        throughput(&mut c);
        c.final_summary();
    }
    if std::env::var_os("NO_LAT").is_none() {
        let n = std::env::var("LAT_KEYS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10_000_000);
        latency(n);
    }
}
