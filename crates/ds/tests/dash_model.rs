use ds::DashTable;
use proptest::prelude::*;
use std::collections::HashMap;

#[derive(Debug, Clone)]
enum Op {
    Insert(u16, u32),
    Remove(u16),
    Get(u16),
    GetMut(u16, u32),
    Clear,
}

fn op(range: u16) -> impl Strategy<Value = Op> {
    prop_oneof![
        300 => (0..range, any::<u32>()).prop_map(|(k, v)| Op::Insert(k, v)),
        100 => (0..range).prop_map(Op::Remove),
        100 => (0..range).prop_map(Op::Get),
        50 => (0..range, any::<u32>()).prop_map(|(k, v)| Op::GetMut(k, v)),
        // rare, so that segments actually split
        1 => Just(Op::Clear),
    ]
}

fn check_all(d: &DashTable<u16, u32>, m: &HashMap<u16, u32>) {
    d.check_invariants();
    assert_eq!(d.len(), m.len());
    let got: HashMap<u16, u32> = d.iter().map(|(k, v)| (*k, *v)).collect();
    assert_eq!(got.len(), d.len(), "iter yielded duplicates");
    assert_eq!(&got, m);
    for (k, v) in m {
        assert_eq!(d.get(k), Some(v));
    }
}

fn run(ops: &[Op]) {
    let mut d = DashTable::new();
    let mut m = HashMap::new();
    for (i, o) in ops.iter().enumerate() {
        match o {
            Op::Insert(k, v) => assert_eq!(d.insert(*k, *v), m.insert(*k, *v)),
            Op::Remove(k) => assert_eq!(d.remove(k), m.remove(k)),
            Op::Get(k) => {
                assert_eq!(d.get(k), m.get(k));
                assert_eq!(d.contains_key(k), m.contains_key(k));
            }
            Op::GetMut(k, v) => {
                let a = d.get_mut(k).map(|x| std::mem::replace(x, *v));
                let b = m.get_mut(k).map(|x| std::mem::replace(x, *v));
                assert_eq!(a, b);
            }
            Op::Clear => {
                d.clear();
                m.clear();
            }
        }
        if i % 251 == 0 {
            check_all(&d, &m);
        }
    }
    check_all(&d, &m);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Several thousand distinct keys: a few levels of splits and directory doublings.
    #[test]
    fn model_splits(ops in prop::collection::vec(op(6000), 1..8000)) {
        run(&ops);
    }

    /// Small key space: one segment, lots of stash churn and overflow counters.
    #[test]
    fn model_small(ops in prop::collection::vec(op(900), 1..4000)) {
        run(&ops);
    }
}

/// 1M random operations against std HashMap with the key range sweeping up and down.
#[test]
fn million_ops() {
    let mut d = DashTable::new();
    let mut m = HashMap::new();
    let mut x = 0x1234_5678_9abc_def1u64;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    for i in 0..1_000_000u64 {
        let phase = (i / 100_000) % 2;
        let range = if phase == 0 { 300_000 } else { 3_000 };
        let k = next() % range;
        match next() % 10 {
            0..=4 => {
                let v = next();
                assert_eq!(d.insert(k, v), m.insert(k, v));
            }
            5..=7 => assert_eq!(d.remove(&k), m.remove(&k)),
            _ => assert_eq!(d.get(&k), m.get(&k)),
        }
        if i % 200_000 == 0 {
            d.check_invariants();
        }
    }
    d.check_invariants();
    assert_eq!(d.len(), m.len());
    let got: HashMap<u64, u64> = d.iter().map(|(k, v)| (*k, *v)).collect();
    assert_eq!(got, m);
}
