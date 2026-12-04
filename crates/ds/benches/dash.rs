//! Stage 11B: `DashTable` vs `Dict` (stage 3) vs `hashbrown`.
//!
//! For each table and key count: memory per entry (live bytes and peak bytes,
//! from a counting global allocator) and single-insert latency percentiles.
//! All three use std `RandomState` (SipHash-1-3), keys and values are random `u64`.
//!
//! `cargo bench -p ds --bench dash` (default 1M and 5M keys);
//! `DASH_KEYS=1000000,5000000` sets the key counts,
//! `DASH_TABLES=dash,dict,hashbrown,splits` selects tables (`splits`: dashtable
//! insert latency split by "caused a segment split" / "doubled the directory").
use ds::{DashTable, Dict, Mode};
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::hash_map::RandomState;
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            let now = LIVE.fetch_add(l.size(), Relaxed) + l.size();
            PEAK.fetch_max(now, Relaxed);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(l) };
        if !p.is_null() {
            let now = LIVE.fetch_add(l.size(), Relaxed) + l.size();
            PEAK.fetch_max(now, Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size(), Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, new) };
        if !q.is_null() {
            if new >= l.size() {
                let now = LIVE.fetch_add(new - l.size(), Relaxed) + new - l.size();
                PEAK.fetch_max(now, Relaxed);
            } else {
                LIVE.fetch_sub(l.size() - new, Relaxed);
            }
        }
        q
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn keys(n: usize) -> Vec<u64> {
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

fn pct(sorted: &[u64], p: f64) -> u64 {
    sorted[((sorted.len() - 1) as f64 * p) as usize]
}

fn us(ns: u64) -> String {
    format!("{:.1}us", ns as f64 / 1000.0)
}

/// Inserts every key, timing each insert; `make` builds the table (inside the
/// measured memory window) and `ins` inserts into it.
fn run<T>(name: &str, ks: &[u64], make: impl FnOnce() -> T, mut ins: impl FnMut(&mut T, u64)) {
    let mut lat = Vec::with_capacity(ks.len());
    let base = LIVE.load(Relaxed);
    PEAK.store(base, Relaxed);
    let mut t = make();
    let total = Instant::now();
    for &k in ks {
        let s = Instant::now();
        ins(&mut t, k);
        lat.push(s.elapsed().as_nanos() as u64);
    }
    let total = total.elapsed();
    let live = LIVE.load(Relaxed) - base;
    let peak = PEAK.load(Relaxed) - base;
    black_box(&t);
    drop(t);
    let (imax, max) = lat
        .iter()
        .enumerate()
        .max_by_key(|x| x.1)
        .map(|(i, m)| (i, *m))
        .unwrap();
    let over_100us = lat.iter().filter(|&&x| x > 100_000).count();
    let over_1ms = lat.iter().filter(|&&x| x > 1_000_000).count();
    lat.sort_unstable();
    let n = ks.len() as f64;
    println!(
        "{name:<10} n={:<8} total {:>6.2}s  B/entry live {:>5.1} peak {:>5.1}  p50 {:>4}ns  p99 {:>7}  p99.9 {:>7}  p99.99 {:>8}  max {:>10} (#{imax})  >100us {over_100us}  >1ms {over_1ms}",
        ks.len(),
        total.as_secs_f64(),
        live as f64 / n,
        peak as f64 / n,
        pct(&lat, 0.5),
        us(pct(&lat, 0.99)),
        us(pct(&lat, 0.999)),
        us(pct(&lat, 0.9999)),
        us(max),
    );
}

/// Dashtable only: latency of inserts that split a segment (or doubled the
/// directory) vs. the rest, to tell split cost from OS noise.
fn dash_splits(ks: &[u64]) {
    let mut t = DashTable::<u64, u64>::new();
    let (mut split, mut double, mut plain) = (Vec::new(), Vec::new(), Vec::new());
    for &k in ks {
        let (segs, depth) = (t.segments(), t.global_depth());
        let s = Instant::now();
        t.insert(k, k);
        let ns = s.elapsed().as_nanos() as u64;
        if t.global_depth() != depth {
            double.push(ns);
        } else if t.segments() != segs {
            split.push(ns);
        } else {
            plain.push(ns);
        }
    }
    for v in [&mut split, &mut double, &mut plain] {
        v.sort_unstable();
    }
    println!(
        "dash splits n={}: {} segments, global depth {}, load {:.2}; split inserts {} (p50 {} p99 {} max {}); with dir doubling {} (max {}); other inserts p99.99 {} max {}",
        ks.len(),
        t.segments(),
        t.global_depth(),
        t.len() as f64 / t.capacity() as f64,
        split.len(),
        us(pct(&split, 0.5)),
        us(pct(&split, 0.99)),
        us(*split.last().unwrap()),
        double.len(),
        us(*double.last().unwrap()),
        us(pct(&plain, 0.9999)),
        us(*plain.last().unwrap()),
    );
}

fn main() {
    let ns: Vec<usize> = std::env::var("DASH_KEYS")
        .ok()
        .map(|s| s.split(',').map(|x| x.trim().parse().unwrap()).collect())
        .unwrap_or_else(|| vec![1_000_000, 5_000_000]);
    let tables =
        std::env::var("DASH_TABLES").unwrap_or_else(|_| "dash,dict,hashbrown,splits".into());
    for n in ns {
        let ks = keys(n);
        for t in tables.split(',') {
            match t.trim() {
                "dash" => run("dashtable", &ks, DashTable::<u64, u64>::new, |m, k| {
                    m.insert(k, k);
                }),
                "dict" => run(
                    "dict",
                    &ks,
                    || Dict::<u64, u64>::with_mode(Mode::Incremental),
                    |m, k| {
                        m.insert(k, k);
                    },
                ),
                "hashbrown" => run(
                    "hashbrown",
                    &ks,
                    || hashbrown::HashMap::<u64, u64, _>::with_hasher(RandomState::new()),
                    |m, k| {
                        m.insert(k, k);
                    },
                ),
                "splits" => dash_splits(&ks),
                other => panic!("unknown table {other}"),
            }
        }
    }
}
