use bytes::Bytes;
use ds::{IntSet, ScoreBound, SkipList};
use proptest::prelude::*;
use std::collections::BTreeSet;

#[derive(PartialEq, Clone, Copy, Debug)]
struct S(f64);
impl Eq for S {}
impl PartialOrd for S {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for S {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&o.0)
    }
}

#[derive(Debug, Clone)]
enum Op {
    Insert(u8, u8),
    Remove(u8, u8),
    Rank(u8, u8),
    ByRank(u8, u8),
    ByScore(u8, u8, bool, bool),
    Pop(bool),
    RemRank(u8, u8),
    RemScore(u8, u8),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (any::<u8>(), any::<u8>()).prop_map(|(a, b)| Op::Insert(a, b)),
        2 => (any::<u8>(), any::<u8>()).prop_map(|(a, b)| Op::Remove(a, b)),
        2 => (any::<u8>(), any::<u8>()).prop_map(|(a, b)| Op::Rank(a, b)),
        1 => (any::<u8>(), any::<u8>()).prop_map(|(a, b)| Op::ByRank(a, b)),
        2 => (any::<u8>(), any::<u8>(), any::<bool>(), any::<bool>())
            .prop_map(|(a, b, c, d)| Op::ByScore(a, b, c, d)),
        1 => any::<bool>().prop_map(Op::Pop),
        1 => (any::<u8>(), any::<u8>()).prop_map(|(a, b)| Op::RemRank(a, b)),
        1 => (any::<u8>(), any::<u8>()).prop_map(|(a, b)| Op::RemScore(a, b)),
    ]
}

// Scores come from a small set (including infinities and -0.0) to force ties.
fn score(x: u8) -> f64 {
    match x % 16 {
        0 => f64::NEG_INFINITY,
        1 => f64::INFINITY,
        2 => -0.0,
        k => (k as f64 - 8.0) / 2.0,
    }
}
fn member(x: u8) -> Bytes {
    Bytes::from(vec![b'a' + x % 10])
}
fn key(s: f64, m: &Bytes) -> (S, Bytes) {
    (S(s + 0.0), m.clone())
}

fn in_range(s: f64, lo: ScoreBound, hi: ScoreBound) -> bool {
    let (s, l, h) = (S(s + 0.0), S(lo.value + 0.0), S(hi.value + 0.0));
    (if lo.exclusive { s > l } else { s >= l }) && (if hi.exclusive { s < h } else { s <= h })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]
    #[test]
    fn skiplist_matches_btreeset(ops in prop::collection::vec(op(), 1..300), seed in any::<u64>()) {
        let mut sl = SkipList::with_seed(seed);
        let mut model: BTreeSet<(S, Bytes)> = BTreeSet::new();
        for op in ops {
            match op {
                Op::Insert(a, b) => {
                    let (s, m) = (score(a), member(b));
                    prop_assert_eq!(sl.insert(s, m.clone()), model.insert(key(s, &m)));
                }
                Op::Remove(a, b) => {
                    let (s, m) = (score(a), member(b));
                    prop_assert_eq!(sl.remove(s, &m), model.remove(&key(s, &m)));
                }
                Op::Rank(a, b) => {
                    let (s, m) = (score(a), member(b));
                    let k = key(s, &m);
                    prop_assert_eq!(sl.rank(s, &m), model.iter().position(|e| *e == k));
                }
                Op::ByRank(a, b) => {
                    let (st, en) = ((a % 40) as usize, (b % 40) as usize);
                    let got: Vec<_> = sl.range_by_rank(st, en).map(|(m, s)| (S(s), m.clone())).collect();
                    let exp: Vec<_> = model.iter().skip(st).take(en.saturating_sub(st)).cloned().collect();
                    prop_assert_eq!(got, exp.clone());
                    let mut rev: Vec<_> = sl.rev_range_by_rank(st, en).map(|(m, s)| (S(s), m.clone())).collect();
                    rev.reverse();
                    prop_assert_eq!(rev, exp);
                    if let Some((m, s)) = sl.get_by_rank(st) {
                        prop_assert_eq!(model.iter().nth(st).unwrap(), &(S(s), m.clone()));
                    } else {
                        prop_assert!(st >= model.len());
                    }
                }
                Op::ByScore(a, b, x, y) => {
                    let lo = ScoreBound { value: score(a), exclusive: x };
                    let hi = ScoreBound { value: score(b), exclusive: y };
                    let exp: Vec<_> = model.iter().filter(|(s, _)| in_range(s.0, lo, hi)).cloned().collect();
                    prop_assert_eq!(sl.count_in_range(lo, hi), exp.len());
                    let got: Vec<_> = sl.range_by_score(lo, hi).map(|(m, s)| (S(s), m.clone())).collect();
                    prop_assert_eq!(&got, &exp);
                    let mut rev: Vec<_> = sl.rev_range_by_score(lo, hi).map(|(m, s)| (S(s), m.clone())).collect();
                    rev.reverse();
                    prop_assert_eq!(rev, exp.clone());
                    prop_assert_eq!(sl.first_in_range(lo, hi).map(|(m, s)| (S(s), m.clone())), exp.first().cloned());
                }
                Op::Pop(min) => {
                    let exp = if min { model.pop_first() } else { model.pop_last() };
                    let got = if min { sl.pop_min() } else { sl.pop_max() };
                    prop_assert_eq!(got.map(|(m, s)| (S(s), m)), exp);
                }
                Op::RemRank(a, b) => {
                    let (st, en) = ((a % 40) as usize, (b % 40) as usize);
                    let exp: Vec<_> = model.iter().skip(st).take(en.saturating_sub(st)).cloned().collect();
                    for e in &exp { model.remove(e); }
                    let got: Vec<_> = sl.remove_range_by_rank(st, en).into_iter().map(|(m, s)| (S(s), m)).collect();
                    prop_assert_eq!(got, exp);
                }
                Op::RemScore(a, b) => {
                    let lo = ScoreBound { value: score(a), exclusive: false };
                    let hi = ScoreBound { value: score(b), exclusive: true };
                    let exp: Vec<_> = model.iter().filter(|(s, _)| in_range(s.0, lo, hi)).cloned().collect();
                    for e in &exp { model.remove(e); }
                    let got: Vec<_> = sl.remove_range_by_score(lo, hi).into_iter().map(|(m, s)| (S(s), m)).collect();
                    prop_assert_eq!(got, exp);
                }
            }
            prop_assert_eq!(sl.len(), model.len());
            let all: Vec<_> = sl.iter().map(|(m, s)| (S(s), m.clone())).collect();
            prop_assert_eq!(&all, &model.iter().cloned().collect::<Vec<_>>());
            let mut rev: Vec<_> = sl.iter_rev().map(|(m, s)| (S(s), m.clone())).collect();
            rev.reverse();
            prop_assert_eq!(rev, all);
        }
    }

    #[test]
    fn intset_matches_btreeset(ops in prop::collection::vec((0u8..3, -20i64..20), 1..200)) {
        let mut s = IntSet::new();
        let mut m = BTreeSet::new();
        for (k, v) in ops {
            match k {
                0 => prop_assert_eq!(s.insert(v), m.insert(v)),
                1 => prop_assert_eq!(s.remove(v), m.remove(&v)),
                _ => prop_assert_eq!(s.contains(v), m.contains(&v)),
            }
            prop_assert_eq!(s.len(), m.len());
            prop_assert_eq!(s.iter().collect::<Vec<_>>(), m.iter().copied().collect::<Vec<_>>());
            prop_assert_eq!(s.get(3), m.iter().nth(3).copied());
        }
    }
}
