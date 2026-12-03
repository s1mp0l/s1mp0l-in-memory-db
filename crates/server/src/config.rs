//! Runtime-tunable settings (command-line arguments and `CONFIG SET`). Kept in atomics: the
//! event loop reads `maxmemory` before every command, handlers change the values.

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};

/// What to do when `used_memory` exceeds `maxmemory`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    NoEviction,
    AllKeysLru,
    AllKeysRandom,
    VolatileLru,
    VolatileRandom,
    VolatileTtl,
}

const POLICIES: [(Policy, &str); 6] = [
    (Policy::NoEviction, "noeviction"),
    (Policy::AllKeysLru, "allkeys-lru"),
    (Policy::AllKeysRandom, "allkeys-random"),
    (Policy::VolatileLru, "volatile-lru"),
    (Policy::VolatileRandom, "volatile-random"),
    (Policy::VolatileTtl, "volatile-ttl"),
];

impl Policy {
    pub fn parse(s: &str) -> Option<Policy> {
        POLICIES
            .iter()
            .find(|(_, n)| n.eq_ignore_ascii_case(s))
            .map(|&(p, _)| p)
    }

    pub fn name(self) -> &'static str {
        POLICIES.iter().find(|(p, _)| *p == self).expect("listed").1
    }

    /// Only keys with a TTL are candidates.
    pub fn volatile(self) -> bool {
        matches!(
            self,
            Policy::VolatileLru | Policy::VolatileRandom | Policy::VolatileTtl
        )
    }
}

pub const DEFAULT_SAMPLES: usize = 5;

static MAXMEMORY: AtomicU64 = AtomicU64::new(0);
static POLICY: AtomicU8 = AtomicU8::new(0);
static SAMPLES: AtomicUsize = AtomicUsize::new(DEFAULT_SAMPLES);
static LAZY_USER_DEL: AtomicBool = AtomicBool::new(true);

/// Memory limit in bytes; 0 = unlimited.
pub fn maxmemory() -> u64 {
    MAXMEMORY.load(Ordering::Relaxed)
}

pub fn policy() -> Policy {
    POLICIES[POLICY.load(Ordering::Relaxed) as usize].0
}

/// Keys sampled per eviction (`maxmemory-samples`).
pub fn samples() -> usize {
    SAMPLES.load(Ordering::Relaxed)
}

/// DEL frees big values on the background thread (`lazyfree-lazy-user-del`).
pub fn lazy_user_del() -> bool {
    LAZY_USER_DEL.load(Ordering::Relaxed)
}

/// Parse a memory amount like Redis `memtoull`: `100`, `1k` (1000), `1kb` (1024), `mb`, `gb`.
pub fn parse_memory(s: &str) -> Option<u64> {
    let s = s.to_ascii_lowercase();
    let units: [(&str, u64); 6] = [
        ("kb", 1 << 10),
        ("mb", 1 << 20),
        ("gb", 1 << 30),
        ("k", 1_000),
        ("m", 1_000_000),
        ("g", 1_000_000_000),
    ];
    let (num, mul) = units
        .iter()
        .find_map(|&(u, m)| s.strip_suffix(u).map(|n| (n, m)))
        .unwrap_or((s.strip_suffix('b').unwrap_or(&s), 1));
    if num.is_empty() || !num.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    num.parse::<u64>().ok()?.checked_mul(mul)
}

fn parse_bool(v: &str) -> Option<bool> {
    match v.to_ascii_lowercase().as_str() {
        "yes" => Some(true),
        "no" => Some(false),
        _ => None,
    }
}

/// Parameters handled here, in `CONFIG GET` order.
pub const NAMES: [&str; 4] = [
    "maxmemory",
    "maxmemory-policy",
    "maxmemory-samples",
    "lazyfree-lazy-user-del",
];

/// Current value of a parameter from `NAMES`.
pub fn get(name: &str) -> Option<String> {
    Some(match name {
        "maxmemory" => maxmemory().to_string(),
        "maxmemory-policy" => policy().name().to_string(),
        "maxmemory-samples" => samples().to_string(),
        "lazyfree-lazy-user-del" => if lazy_user_del() { "yes" } else { "no" }.to_string(),
        _ => return None,
    })
}

/// Set a parameter from `NAMES`. `Ok(false)`: not a parameter handled here.
pub fn set(name: &str, value: &str) -> Result<bool, String> {
    let bad = || format!("argument couldn't be parsed into a value for '{name}'");
    match name.to_ascii_lowercase().as_str() {
        "maxmemory" => MAXMEMORY.store(parse_memory(value).ok_or_else(bad)?, Ordering::Relaxed),
        "maxmemory-policy" => {
            let p = Policy::parse(value).ok_or_else(|| format!("invalid policy '{value}'"))?;
            let idx = POLICIES.iter().position(|(q, _)| *q == p).expect("listed");
            POLICY.store(idx as u8, Ordering::Relaxed);
        }
        "maxmemory-samples" => {
            let n: usize = value.parse().map_err(|_| bad())?;
            if !(1..=64).contains(&n) {
                return Err(format!("argument must be between 1 and 64 for '{name}'"));
            }
            SAMPLES.store(n, Ordering::Relaxed);
        }
        "lazyfree-lazy-user-del" => {
            LAZY_USER_DEL.store(parse_bool(value).ok_or_else(bad)?, Ordering::Relaxed)
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Apply `--name value` command-line options for every parameter in `NAMES`.
pub fn from_args(arg: impl Fn(&str) -> Option<String>) -> Result<(), String> {
    for name in NAMES {
        if let Some(v) = arg(name) {
            set(name, &v).map_err(|e| format!("--{name}: {e}"))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_units() {
        assert_eq!(parse_memory("0"), Some(0));
        assert_eq!(parse_memory("100"), Some(100));
        assert_eq!(parse_memory("100b"), Some(100));
        assert_eq!(parse_memory("1k"), Some(1000));
        assert_eq!(parse_memory("1KB"), Some(1024));
        assert_eq!(parse_memory("100mb"), Some(100 << 20));
        assert_eq!(parse_memory("2g"), Some(2_000_000_000));
        for bad in ["", "mb", "-1", "1.5mb", "1tb", "x"] {
            assert_eq!(parse_memory(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn policy_names_round_trip() {
        for (p, n) in POLICIES {
            assert_eq!(Policy::parse(n), Some(p));
            assert_eq!(p.name(), n);
        }
        assert_eq!(Policy::parse("ALLKEYS-LRU"), Some(Policy::AllKeysLru));
        assert_eq!(Policy::parse("allkeys-lfu"), None);
    }
}
