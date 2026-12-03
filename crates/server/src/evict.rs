//! Eviction (Redis `evict.c`): when `used_memory` exceeds `maxmemory`, delete keys chosen by
//! the policy until it does not.
//!
//! LRU and TTL policies use approximated selection: `samples` random keys per database are
//! offered to a pool of the 16 best candidates seen so far (sorted by idle time, kept between
//! calls), and the best one still present is evicted. Random policies pick one random key,
//! visiting databases round-robin.

use crate::config::Policy;
use crate::db::{Db, Entry};
use bytes::Bytes;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub const POOL_SIZE: usize = 16;
/// Max time one `perform` call spends evicting (Redis default tenacity gives 500 us).
pub const TIME_LIMIT: Duration = Duration::from_micros(500);
/// The clock is checked once per this many evicted keys.
const CLOCK_CHECK_EVERY: u32 = 16;
/// Rounds of pool refills before `pick` gives up when every pooled key turned out stale.
const MAX_REFILLS: usize = 16;

pub const ERR_OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";

static EVICTED: AtomicU64 = AtomicU64::new(0);

/// Keys evicted since start (INFO `evicted_keys`).
pub fn evicted_keys() -> u64 {
    EVICTED.load(Ordering::Relaxed)
}

/// The current LRU clock: unix time in seconds (wraps in 2106).
pub fn lru_clock_now(now_ms: u64) -> u32 {
    (now_ms / 1000) as u32
}

struct Candidate {
    /// Larger is a better victim: idle seconds, or `u64::MAX - expire_at` for volatile-ttl.
    score: u64,
    db: usize,
    key: Bytes,
}

pub struct Evictor {
    /// Sorted by `score` ascending; the best victim is last.
    pool: Vec<Candidate>,
    /// Next database for the random policies.
    next_db: usize,
}

impl Default for Evictor {
    fn default() -> Self {
        Self::new()
    }
}

fn score(policy: Policy, clock: u32, e: &Entry) -> u64 {
    match policy {
        Policy::VolatileTtl => u64::MAX - e.expire_at.unwrap_or(u64::MAX),
        _ => clock.wrapping_sub(e.lru) as u64,
    }
}

impl Evictor {
    pub fn new() -> Self {
        Evictor {
            pool: Vec::with_capacity(POOL_SIZE),
            next_db: 0,
        }
    }

    /// Insert into the sorted pool; a candidate worse than everything in a full pool is
    /// dropped, otherwise a full pool loses its worst entry (index 0).
    fn offer(&mut self, c: Candidate) {
        let pos = self.pool.partition_point(|p| p.score < c.score);
        if self.pool.len() < POOL_SIZE {
            self.pool.insert(pos, c);
        } else if pos > 0 {
            self.pool.remove(0);
            self.pool.insert(pos - 1, c);
        }
    }

    fn populate(&mut self, idx: usize, db: &Db, policy: Policy, samples: usize) {
        let clock = db.lru_clock();
        for _ in 0..samples {
            let Some((k, e)) = db.sample(policy.volatile()) else {
                return;
            };
            let score = score(policy, clock, e);
            // Skip a key already pooled (its score is refreshed instead).
            if let Some(i) = self.pool.iter().position(|p| p.db == idx && p.key == *k) {
                self.pool.remove(i);
            }
            self.offer(Candidate {
                score,
                db: idx,
                key: k.clone(),
            });
        }
    }

    /// Choose a victim without deleting it.
    pub fn pick(&mut self, dbs: &[Db], policy: Policy, samples: usize) -> Option<(usize, Bytes)> {
        let volatile = policy.volatile();
        match policy {
            Policy::NoEviction => None,
            Policy::AllKeysRandom | Policy::VolatileRandom => {
                for step in 0..dbs.len() {
                    let i = (self.next_db + step) % dbs.len();
                    if let Some((k, _)) = dbs[i].sample(volatile) {
                        self.next_db = i + 1;
                        return Some((i, k.clone()));
                    }
                }
                None
            }
            Policy::AllKeysLru | Policy::VolatileLru | Policy::VolatileTtl => {
                for _ in 0..MAX_REFILLS {
                    let mut any = false;
                    for (i, db) in dbs.iter().enumerate() {
                        if db.candidates(volatile) > 0 {
                            any = true;
                            self.populate(i, db, policy, samples);
                        }
                    }
                    if !any {
                        return None;
                    }
                    // The best entry still present wins; stale ones are discarded.
                    while let Some(c) = self.pool.pop() {
                        if dbs[c.db].is_candidate(&c.key, volatile) {
                            return Some((c.db, c.key));
                        }
                    }
                }
                None
            }
        }
    }

    /// Pick and delete one key. False if there is nothing to evict.
    pub fn evict_one(&mut self, dbs: &mut [Db], policy: Policy, samples: usize) -> bool {
        let Some((i, key)) = self.pick(dbs, policy, samples) else {
            return false;
        };
        dbs[i].evict(&key);
        EVICTED.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Evict until `used()` is at most `limit` (0 = no limit). Returns false when the command
    /// must be refused with OOM: the policy allows no eviction, there is nothing left to
    /// evict, or `TIME_LIMIT` ran out without lowering memory at all. Running out of time
    /// after freeing something is not an error (the next command or cron tick continues).
    pub fn perform(
        &mut self,
        dbs: &mut [Db],
        limit: u64,
        policy: Policy,
        samples: usize,
        used: impl Fn() -> usize,
    ) -> bool {
        // The common case is a single comparison.
        if limit == 0 || used() as u64 <= limit {
            return true;
        }
        let start = Instant::now();
        let start_used = used();
        let mut n = 0u32;
        while used() as u64 > limit {
            if !self.evict_one(dbs, policy, samples) {
                return false;
            }
            n += 1;
            if n.is_multiple_of(CLOCK_CHECK_EVERY) && start.elapsed() >= TIME_LIMIT {
                return used() < start_used;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Value;

    fn s() -> Value {
        Value::Str(b"v".to_vec())
    }

    #[test]
    fn pool_keeps_best_sorted() {
        let mut ev = Evictor::new();
        for score in [5u64, 1, 9, 3, 7] {
            ev.offer(Candidate {
                score,
                db: 0,
                key: Bytes::from(score.to_string()),
            });
        }
        let scores: Vec<u64> = ev.pool.iter().map(|c| c.score).collect();
        assert_eq!(scores, [1, 3, 5, 7, 9]);
        for score in 10..40 {
            ev.offer(Candidate {
                score,
                db: 0,
                key: Bytes::new(),
            });
        }
        assert_eq!(ev.pool.len(), POOL_SIZE);
        assert_eq!(ev.pool[0].score, 24);
        assert_eq!(ev.pool.last().unwrap().score, 39);
        // Worse than everything in a full pool: ignored.
        ev.offer(Candidate {
            score: 0,
            db: 0,
            key: Bytes::new(),
        });
        assert_eq!(ev.pool[0].score, 24);
    }

    #[test]
    fn lru_evicts_idle_keys_first() {
        let mut db = Db::new();
        db.set_lru_clock(0);
        for i in 0..100 {
            db.set(format!("old{i}").as_bytes(), s());
        }
        db.set_lru_clock(1000);
        for i in 0..100 {
            db.set(format!("new{i}").as_bytes(), s());
        }
        let mut dbs = vec![db];
        let mut ev = Evictor::new();
        for _ in 0..50 {
            assert!(ev.evict_one(&mut dbs, Policy::AllKeysLru, 5));
        }
        // With a 16-entry pool and 5 samples per call, recently used keys survive (a new key can
        // only go when a whole round of samples and the pool hold no old key).
        let new_left = (0..100)
            .filter(|i| dbs[0].lookup_read(format!("new{i}").as_bytes()).is_some())
            .count();
        assert!(new_left >= 95, "{new_left}");
        assert_eq!(dbs[0].len(), 150);
    }

    #[test]
    fn volatile_policies_only_touch_ttl_keys() {
        let mut db = Db::new();
        db.set_now(0);
        db.set(b"keep", s());
        db.insert(b"soon", s(), Some(100));
        db.insert(b"late", s(), Some(10_000));
        let mut dbs = vec![db];
        let mut ev = Evictor::new();
        assert_eq!(
            ev.pick(&dbs, Policy::VolatileTtl, 5).map(|(_, k)| k),
            Some(Bytes::from_static(b"soon"))
        );
        assert!(ev.evict_one(&mut dbs, Policy::VolatileTtl, 5));
        assert!(ev.evict_one(&mut dbs, Policy::VolatileRandom, 5));
        assert!(!ev.evict_one(&mut dbs, Policy::VolatileLru, 5));
        assert!(!ev.evict_one(&mut dbs, Policy::VolatileRandom, 5));
        assert!(dbs[0].lookup_read(b"keep").is_some());
        assert!(ev.evict_one(&mut dbs, Policy::AllKeysRandom, 5));
        assert_eq!(dbs[0].len(), 0);
        assert!(!ev.evict_one(&mut dbs, Policy::AllKeysLru, 5));
    }

    #[test]
    fn evicted_keys_are_logged_and_noeviction_refuses() {
        let mut db = Db::new();
        db.log_deletes = true;
        db.set(b"a", s());
        let mut dbs = vec![db];
        let mut ev = Evictor::new();
        assert!(!ev.perform(&mut dbs, 1, Policy::NoEviction, 5, || 10));
        assert!(ev.perform(&mut dbs, 0, Policy::NoEviction, 5, || 10));
        assert!(ev.perform(&mut dbs, 100, Policy::AllKeysLru, 5, || 10));
        assert_eq!(dbs[0].len(), 1);
        assert!(ev.evict_one(&mut dbs, Policy::AllKeysLru, 5));
        assert_eq!(dbs[0].del_log, [Bytes::from_static(b"a")]);
    }

    #[test]
    fn perform_fails_when_nothing_left() {
        let mut dbs = vec![Db::new()];
        dbs[0].set(b"a", s());
        let mut ev = Evictor::new();
        // Memory never goes down: everything is evicted, then OOM.
        assert!(!ev.perform(&mut dbs, 1, Policy::AllKeysLru, 5, || 100));
        assert_eq!(dbs[0].len(), 0);
    }
}

/// 7.3: how close is sampled LRU to exact LRU? Zipf-distributed reads over a keyspace twice
/// the capacity; a miss inserts the key and evicts one when over capacity.
/// `cargo test --release -p server zipf_table -- --ignored --nocapture` prints the full table.
#[cfg(test)]
mod zipf_experiment {
    use super::*;
    use crate::db::Value;
    use std::collections::{BTreeMap, HashMap};

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            // xorshift64*
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }
        fn unit(&mut self) -> f64 {
            (self.next() >> 11) as f64 / (1u64 << 53) as f64
        }
    }

    /// Zipf over ranks `0..n` with exponent `s`, sampled by binary search in the CDF.
    struct Zipf(Vec<f64>);

    impl Zipf {
        fn new(n: usize, s: f64) -> Zipf {
            let mut acc = 0.0;
            let mut cdf: Vec<f64> = (1..=n)
                .map(|r| {
                    acc += 1.0 / (r as f64).powf(s);
                    acc
                })
                .collect();
            cdf.iter_mut().for_each(|c| *c /= acc);
            Zipf(cdf)
        }
        fn sample(&self, rng: &mut Rng) -> usize {
            let u = rng.unit();
            self.0.partition_point(|&c| c < u).min(self.0.len() - 1)
        }
    }

    pub struct Setup {
        pub keys: usize,
        pub requests: usize,
        pub s: f64,
        /// Requests per LRU clock tick (1 = exact order; the server ticks once per second).
        pub per_tick: usize,
    }

    #[derive(Clone, Copy)]
    pub enum Algo {
        Sampled(usize),
        Random,
        Exact,
    }

    /// Hit rate over the second half of the requests (the first half warms the cache).
    pub fn hit_rate(st: &Setup, algo: Algo) -> f64 {
        let cap = st.keys / 2;
        let zipf = Zipf::new(st.keys, st.s);
        // Same request sequence for every algorithm; ranks are scattered over key names.
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let names: Vec<Bytes> = (0..st.keys)
            .map(|i| Bytes::from(format!("key:{}", (i * 7919) % st.keys)))
            .collect();
        let mut hits = 0usize;
        let measured_from = st.requests / 2;
        match algo {
            Algo::Exact => {
                let mut stamp: HashMap<usize, usize> = HashMap::new();
                let mut order: BTreeMap<usize, usize> = BTreeMap::new();
                for t in 0..st.requests {
                    let k = zipf.sample(&mut rng);
                    if let Some(old) = stamp.insert(k, t) {
                        order.remove(&old);
                        hits += (t >= measured_from) as usize;
                    } else if stamp.len() > cap {
                        let (_, victim) = order.pop_first().expect("non-empty");
                        stamp.remove(&victim);
                    }
                    order.insert(t, k);
                }
            }
            Algo::Sampled(_) | Algo::Random => {
                let (policy, samples) = match algo {
                    Algo::Sampled(n) => (Policy::AllKeysLru, n),
                    _ => (Policy::AllKeysRandom, 1),
                };
                let mut dbs = vec![Db::new()];
                let mut ev = Evictor::new();
                for t in 0..st.requests {
                    dbs[0].set_lru_clock((t / st.per_tick) as u32);
                    let key = &names[zipf.sample(&mut rng)];
                    if dbs[0].lookup_read(key).is_some() {
                        hits += (t >= measured_from) as usize;
                    } else {
                        dbs[0].set(key, Value::Str(Vec::new()));
                        if dbs[0].len() > cap {
                            ev.evict_one(&mut dbs, policy, samples);
                        }
                    }
                }
            }
        }
        hits as f64 / (st.requests - measured_from) as f64
    }

    #[test]
    fn sampling_10_is_close_to_exact_lru() {
        let st = Setup {
            keys: 4000,
            requests: 100_000,
            s: 1.0,
            per_tick: 1,
        };
        let exact = hit_rate(&st, Algo::Exact);
        let s10 = hit_rate(&st, Algo::Sampled(10));
        let s1 = hit_rate(&st, Algo::Sampled(1));
        let random = hit_rate(&st, Algo::Random);
        assert!(
            (exact - s10).abs() < 0.02,
            "exact {exact} vs sample-10 {s10}"
        );
        assert!(random < s10 && s1 <= s10 + 0.01, "{random} {s1} {s10}");
    }

    #[test]
    #[ignore = "experiment: run in release with --nocapture"]
    fn zipf_table() {
        for (s, per_tick) in [(1.0, 1), (0.8, 1), (1.0, 1000)] {
            let st = Setup {
                keys: 200_000,
                requests: 4_000_000,
                s,
                per_tick,
            };
            let mut row = format!("s={s} keys={} per_tick={per_tick}:", st.keys);
            for (name, a) in [
                ("random", Algo::Random),
                ("sample1", Algo::Sampled(1)),
                ("sample5", Algo::Sampled(5)),
                ("sample10", Algo::Sampled(10)),
                ("exact", Algo::Exact),
            ] {
                row.push_str(&format!(" {name}={:.4}", hit_rate(&st, a)));
            }
            println!("{row}");
        }
    }
}
