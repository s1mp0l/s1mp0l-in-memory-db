use ds::{Dict, Mode};
use proptest::prelude::*;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

#[derive(Debug, Clone)]
enum Op {
    Insert(u16, u32),
    Remove(u16),
    Get(u16),
    GetMut(u16, u32),
    Rehash,
    Clear,
}

fn op(range: u16) -> impl Strategy<Value = Op> {
    prop_oneof![
        300 => (0..range, any::<u32>()).prop_map(|(k, v)| Op::Insert(k, v)),
        150 => (0..range).prop_map(Op::Remove),
        100 => (0..range).prop_map(Op::Get),
        50 => (0..range, any::<u32>()).prop_map(|(k, v)| Op::GetMut(k, v)),
        50 => Just(Op::Rehash),
        // rare, so that tables actually grow
        1 => Just(Op::Clear),
    ]
}

fn check_all(d: &Dict<u16, u32>, m: &HashMap<u16, u32>) {
    assert_eq!(d.len(), m.len());
    let got: HashMap<u16, u32> = d.iter().map(|(k, v)| (*k, *v)).collect();
    assert_eq!(&got, m);
    for (k, v) in m {
        assert_eq!(d.peek(k), Some(v));
    }
    match d.random_entry() {
        Some((k, v)) => assert_eq!(m.get(k), Some(v)),
        None => assert!(m.is_empty()),
    }
}

fn run(mode: Mode, ops: &[Op]) {
    let mut d = Dict::with_mode(mode);
    let mut m = HashMap::new();
    for (i, o) in ops.iter().enumerate() {
        match o {
            Op::Insert(k, v) => assert_eq!(d.insert(*k, *v), m.insert(*k, *v)),
            Op::Remove(k) => assert_eq!(d.remove(k), m.remove(k)),
            Op::Get(k) => assert_eq!(d.get(k), m.get(k)),
            Op::GetMut(k, v) => {
                let a = d.get_mut(k).map(|x| mem_swap(x, *v));
                let b = m.get_mut(k).map(|x| mem_swap(x, *v));
                assert_eq!(a, b);
            }
            Op::Rehash => d.rehash_for(Duration::from_micros(50)),
            Op::Clear => {
                d.clear();
                m.clear();
            }
        }
        if i % 97 == 0 {
            check_all(&d, &m);
        }
    }
    check_all(&d, &m);
}

fn mem_swap(x: &mut u32, v: u32) -> u32 {
    std::mem::replace(x, v)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn model_incremental(ops in prop::collection::vec(op(3000), 1..4000)) {
        run(Mode::Incremental, &ops);
    }

    #[test]
    fn model_all_at_once(ops in prop::collection::vec(op(3000), 1..4000)) {
        run(Mode::AllAtOnce, &ops);
    }

    /// Small key space + many removes: stays near shrink thresholds and
    /// spends most of the time rehashing.
    #[test]
    fn model_during_rehash(ops in prop::collection::vec(op(40), 1..2000)) {
        run(Mode::Incremental, &ops);
    }

    /// Every key present for the whole walk is returned at least once, while
    /// other keys are inserted/removed (and the table grows/shrinks) between scan calls.
    #[test]
    fn scan_guarantee(
        initial in 1usize..600,
        churn in prop::collection::vec((any::<bool>(), 1000u32..3000), 0..3000),
        per_call in 1usize..4,
    ) {
        let mut d: Dict<u32, ()> = Dict::new();
        let stable: HashSet<u32> = (0..initial as u32).collect();
        for k in &stable { d.insert(*k, ()); }
        let mut seen = HashSet::new();
        let mut cursor = 0;
        let mut churn = churn.into_iter();
        loop {
            cursor = d.scan(cursor, |k, _| { seen.insert(*k); });
            for _ in 0..per_call {
                if let Some((ins, k)) = churn.next() {
                    if ins { d.insert(k, ()); } else { d.remove(&k); }
                }
            }
            if cursor == 0 { break; }
        }
        for k in &stable {
            prop_assert!(seen.contains(k), "key {k} missed");
        }
    }
}

/// 1M random operations against std HashMap.
#[test]
fn million_ops() {
    for mode in [Mode::Incremental, Mode::AllAtOnce] {
        let mut d = Dict::with_mode(mode);
        let mut m = HashMap::new();
        let mut x = 0x1234_5678_9abc_def1u64;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for i in 0..1_000_000u64 {
            // The key range sweeps up and down so the table grows and shrinks.
            let phase = (i / 100_000) % 2;
            let range = if phase == 0 { 200_000 } else { 2_000 };
            let k = (next() % range) as u16 as u32 + (next() % (range / 65536 + 1)) as u32 * 65536;
            match next() % 10 {
                0..=4 => {
                    let ins = phase == 0 || next() % 4 == 0;
                    if ins {
                        assert_eq!(d.insert(k, i), m.insert(k, i));
                    } else {
                        assert_eq!(d.remove(&k), m.remove(&k));
                    }
                }
                5..=6 => assert_eq!(d.remove(&k), m.remove(&k)),
                _ => assert_eq!(d.get(&k), m.get(&k)),
            }
        }
        assert_eq!(d.len(), m.len());
        assert_eq!(d.iter().count(), m.len());
    }
}

#[test]
fn scan_full_walk_during_rehash() {
    let mut d = Dict::new();
    for i in 0..1025u32 {
        d.insert(i, i);
    }
    assert!(d.is_rehashing());
    let mut seen = HashSet::new();
    let mut c = 0;
    loop {
        c = d.scan(c, |k, _| {
            seen.insert(*k);
        });
        if c == 0 {
            break;
        }
    }
    assert_eq!(seen.len(), 1025);
}
