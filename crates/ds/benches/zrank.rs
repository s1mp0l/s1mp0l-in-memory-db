//! rank(): SkipList (O(log n)) vs a BTreeSet baseline (O(n) rank by iteration).
//! `cargo bench -p ds --bench zrank`
use bytes::Bytes;
use criterion::{Criterion, black_box};
use ds::SkipList;
use std::collections::BTreeSet;
use std::time::Duration;

#[derive(PartialEq)]
struct S(f64);
impl Eq for S {}
impl Ord for S {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0)
    }
}

const N: usize = 1_000_000;
const BASE_N: usize = 100_000;

fn data(n: usize) -> Vec<(f64, Bytes)> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    (0..n)
        .map(|i| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (
                (x % 1_000_000_007) as f64,
                Bytes::from(format!("member:{i}")),
            )
        })
        .collect()
}

fn main() {
    let mut c = Criterion::default()
        .configure_from_args()
        .warm_up_time(Duration::from_millis(300))
        .measurement_time(Duration::from_secs(2))
        .sample_size(10);
    let d = data(N);
    let mut sl = SkipList::new();
    for (s, m) in &d {
        sl.insert(*s, m.clone());
    }
    let mut g = c.benchmark_group("rank");
    let mut i = 0usize;
    g.bench_function("skiplist_1M", |b| {
        b.iter(|| {
            i = (i + 7919) % N;
            let (s, m) = &d[i];
            black_box(sl.rank(*s, m))
        })
    });
    let mut bt = BTreeSet::new();
    for (s, m) in &d[..BASE_N] {
        bt.insert((S(*s), m.clone()));
    }
    let mut j = 0usize;
    g.bench_function("btreeset_on_100k", |b| {
        b.iter(|| {
            j = (j + 7919) % BASE_N;
            let (s, m) = &d[j];
            let key = (S(*s), m.clone());
            black_box(bt.iter().position(|e| *e == key))
        })
    });
    g.finish();
    c.final_summary();
}

impl PartialOrd for S {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
