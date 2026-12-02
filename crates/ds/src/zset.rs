//! Sorted set: `HashMap` member -> score for O(1) lookup, plus a `SkipList` for order/rank.
//!
//! Callers must reject NaN scores before calling in. `-0.0` is normalised to `0.0`.
use crate::skiplist::SkipList;
use bytes::Bytes;
use std::collections::HashMap;

#[derive(Debug, Default)]
pub struct ZSet {
    scores: HashMap<Bytes, f64>,
    order: SkipList,
}

impl Clone for ZSet {
    fn clone(&self) -> Self {
        let mut z = ZSet::new();
        for (m, s) in self.order.iter() {
            z.insert_or_update(m.clone(), s);
        }
        z
    }
}

impl PartialEq for ZSet {
    fn eq(&self, other: &Self) -> bool {
        self.scores == other.scores
    }
}

impl ZSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    /// Insert or move a member; returns the old score if it existed.
    /// Updating is remove + reinsert in the skiplist (skipped if the score is unchanged).
    pub fn insert_or_update(&mut self, member: Bytes, score: f64) -> Option<f64> {
        debug_assert!(!score.is_nan(), "NaN must be rejected by the caller");
        let score = score + 0.0; // -0.0 -> 0.0
        match self.scores.get_mut(&member) {
            Some(old) => {
                let prev = *old;
                if prev != score {
                    self.order.remove(prev, &member);
                    self.order.insert(score, member);
                    *old = score;
                }
                Some(prev)
            }
            None => {
                self.order.insert(score, member.clone());
                self.scores.insert(member, score);
                None
            }
        }
    }

    /// Remove a member, returning its score.
    pub fn remove(&mut self, member: &[u8]) -> Option<f64> {
        let (m, score) = self.scores.remove_entry(member)?;
        self.order.remove(score, &m);
        Some(score)
    }

    /// 0-based rank in ascending order.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let s = self.score(member)?;
        self.order.rank(s, member)
    }

    /// 0-based rank in descending order.
    pub fn rev_rank(&self, member: &[u8]) -> Option<usize> {
        self.rank(member).map(|r| self.len() - 1 - r)
    }

    pub fn pop_min(&mut self) -> Option<(Bytes, f64)> {
        let (m, s) = self.order.pop_min()?;
        self.scores.remove(&m);
        Some((m, s))
    }

    pub fn pop_max(&mut self) -> Option<(Bytes, f64)> {
        let (m, s) = self.order.pop_max()?;
        self.scores.remove(&m);
        Some((m, s))
    }

    /// Remove ranks `start..end` (0-based, half-open).
    pub fn remove_range_by_rank(&mut self, start: usize, end: usize) -> Vec<(Bytes, f64)> {
        let v = self.order.remove_range_by_rank(start, end);
        for (m, _) in &v {
            self.scores.remove(m);
        }
        v
    }

    pub fn remove_range_by_score(
        &mut self,
        min: crate::ScoreBound,
        max: crate::ScoreBound,
    ) -> Vec<(Bytes, f64)> {
        let v = self.order.remove_range_by_score(min, max);
        for (m, _) in &v {
            self.scores.remove(m);
        }
        v
    }

    /// Read access to the ordered structure (range queries, iteration, counts).
    pub fn order(&self) -> &SkipList {
        &self.order
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, f64)> {
        self.order.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn zadd_update_rank() {
        let mut z = ZSet::new();
        assert_eq!(z.insert_or_update(b("a"), 1.0), None);
        assert_eq!(z.insert_or_update(b("b"), 2.0), None);
        assert_eq!(z.insert_or_update(b("c"), 2.0), None);
        assert_eq!(z.insert_or_update(b("a"), 3.0), Some(1.0));
        assert_eq!(z.rank(b"b"), Some(0));
        assert_eq!(z.rank(b"a"), Some(2));
        assert_eq!(z.rev_rank(b"a"), Some(0));
        assert_eq!(z.score(b"c"), Some(2.0));
        assert_eq!(z.remove(b"b"), Some(2.0));
        assert_eq!(z.remove(b"b"), None);
        assert_eq!(z.len(), 2);
        assert_eq!(z.pop_max().unwrap().0, b("a"));
        assert_eq!(z.pop_min().unwrap().0, b("c"));
        assert!(z.is_empty() && z.pop_min().is_none());
    }

    #[test]
    fn neg_zero_equals_zero() {
        let mut z = ZSet::new();
        z.insert_or_update(b("x"), -0.0);
        z.insert_or_update(b("a"), 0.0);
        assert_eq!(z.rank(b"a"), Some(0));
        assert!(z.score(b"x").unwrap().is_sign_positive());
    }
}
