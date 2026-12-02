//! Skiplist on an arena (`Vec<Node>`, u32 links, free list) with a `span` per level,
//! giving O(log n) insert/remove/rank/get-by-rank.
//!
//! Ordering is `(score, member)`: score by `f64::total_cmp`, ties by bytewise member.
//! **NaN scores must be rejected by the caller** (they would sort after +inf but are never
//! valid in a sorted set). `-0.0` is normalised to `0.0` on every entry point, so the two
//! are the same score (as in Redis). Inserting an existing `(score, member)` pair is a
//! no-op returning `false`; to change a member's score, remove then insert.
use bytes::Bytes;
use std::cmp::Ordering;

const MAX_LEVEL: usize = 32;
const NIL: u32 = u32::MAX;
const HEAD: u32 = 0;

#[derive(Debug, Clone, Copy)]
struct Level {
    next: u32,
    span: u32,
}

#[derive(Debug)]
struct Node {
    member: Bytes,
    score: f64,
    back: u32,
    levels: Vec<Level>,
}

/// Range endpoint for score queries.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScoreBound {
    pub value: f64,
    pub exclusive: bool,
}

impl ScoreBound {
    pub fn inclusive(value: f64) -> Self {
        Self {
            value,
            exclusive: false,
        }
    }
    pub fn exclusive(value: f64) -> Self {
        Self {
            value,
            exclusive: true,
        }
    }
}

#[derive(Debug)]
pub struct SkipList {
    nodes: Vec<Node>,
    free: Vec<u32>,
    tail: u32,
    level: usize,
    len: usize,
    rng: u64,
}

impl Default for SkipList {
    fn default() -> Self {
        Self::new()
    }
}

fn norm(s: f64) -> f64 {
    s + 0.0 // -0.0 + 0.0 == 0.0
}

impl SkipList {
    pub fn new() -> Self {
        Self::with_seed(0x9E37_79B9_7F4A_7C15)
    }

    pub fn with_seed(seed: u64) -> Self {
        let head = Node {
            member: Bytes::new(),
            score: 0.0,
            back: NIL,
            levels: vec![Level { next: NIL, span: 0 }; MAX_LEVEL],
        };
        Self {
            nodes: vec![head],
            free: Vec::new(),
            tail: NIL,
            level: 1,
            len: 0,
            rng: seed | 1,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn random_level(&mut self) -> usize {
        // xorshift64; each pair of zero low bits (p = 1/4) adds a level.
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        let r = x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 16;
        (1 + (r.trailing_zeros() / 2) as usize).min(MAX_LEVEL)
    }

    #[inline]
    fn node_less(&self, idx: u32, score: f64, member: &[u8]) -> bool {
        let n = &self.nodes[idx as usize];
        match n.score.total_cmp(&score) {
            Ordering::Less => true,
            Ordering::Equal => n.member.as_ref() < member,
            Ordering::Greater => false,
        }
    }

    /// Insert; returns false (and does nothing) if the exact pair already exists.
    pub fn insert(&mut self, score: f64, member: Bytes) -> bool {
        debug_assert!(!score.is_nan(), "NaN must be rejected by the caller");
        let score = norm(score);
        let mut update = [HEAD; MAX_LEVEL];
        let mut rank = [0u32; MAX_LEVEL];
        let mut x = HEAD;
        for i in (0..self.level).rev() {
            rank[i] = if i == self.level - 1 { 0 } else { rank[i + 1] };
            loop {
                let lv = self.nodes[x as usize].levels[i];
                if lv.next != NIL && self.node_less(lv.next, score, &member) {
                    rank[i] += lv.span;
                    x = lv.next;
                } else {
                    break;
                }
            }
            update[i] = x;
        }
        let nxt = self.nodes[x as usize].levels[0].next;
        if nxt != NIL {
            let n = &self.nodes[nxt as usize];
            if n.score.total_cmp(&score) == Ordering::Equal && n.member == member {
                return false;
            }
        }
        let lvl = self.random_level();
        if lvl > self.level {
            for i in self.level..lvl {
                rank[i] = 0;
                update[i] = HEAD;
                self.nodes[HEAD as usize].levels[i].span = self.len as u32;
            }
            self.level = lvl;
        }
        let node = Node {
            member,
            score,
            back: if update[0] == HEAD { NIL } else { update[0] },
            levels: vec![Level { next: NIL, span: 0 }; lvl],
        };
        let idx = match self.free.pop() {
            Some(i) => {
                self.nodes[i as usize] = node;
                i
            }
            None => {
                self.nodes.push(node);
                (self.nodes.len() - 1) as u32
            }
        };
        for i in 0..lvl {
            let u = &mut self.nodes[update[i] as usize].levels[i];
            let (unext, uspan) = (u.next, u.span);
            u.next = idx;
            u.span = rank[0] - rank[i] + 1;
            let l = &mut self.nodes[idx as usize].levels[i];
            l.next = unext;
            l.span = uspan - (rank[0] - rank[i]);
        }
        for i in lvl..self.level {
            self.nodes[update[i] as usize].levels[i].span += 1;
        }
        let after = self.nodes[idx as usize].levels[0].next;
        if after != NIL {
            self.nodes[after as usize].back = idx;
        } else {
            self.tail = idx;
        }
        self.len += 1;
        true
    }

    /// Remove the exact `(score, member)` pair; returns whether it existed.
    pub fn remove(&mut self, score: f64, member: &[u8]) -> bool {
        self.remove_entry(score, member).is_some()
    }

    fn remove_entry(&mut self, score: f64, member: &[u8]) -> Option<Bytes> {
        let score = norm(score);
        let mut update = [HEAD; MAX_LEVEL];
        let mut x = HEAD;
        for i in (0..self.level).rev() {
            loop {
                let nx = self.nodes[x as usize].levels[i].next;
                if nx != NIL && self.node_less(nx, score, member) {
                    x = nx;
                } else {
                    break;
                }
            }
            update[i] = x;
        }
        let target = self.nodes[x as usize].levels[0].next;
        if target == NIL {
            return None;
        }
        {
            let n = &self.nodes[target as usize];
            if n.score.total_cmp(&score) != Ordering::Equal || n.member.as_ref() != member {
                return None;
            }
        }
        for i in 0..self.level {
            let tl = self.nodes[target as usize].levels.get(i).copied();
            let u = &mut self.nodes[update[i] as usize].levels[i];
            match tl {
                Some(t) if u.next == target => {
                    u.span = u.span + t.span - 1;
                    u.next = t.next;
                }
                _ => u.span -= 1,
            }
        }
        let (next0, back) = {
            let n = &self.nodes[target as usize];
            (n.levels[0].next, n.back)
        };
        if next0 != NIL {
            self.nodes[next0 as usize].back = back;
        } else {
            self.tail = back;
        }
        while self.level > 1 && self.nodes[HEAD as usize].levels[self.level - 1].next == NIL {
            self.level -= 1;
        }
        let n = &mut self.nodes[target as usize];
        n.levels = Vec::new();
        let m = std::mem::take(&mut n.member);
        self.free.push(target);
        self.len -= 1;
        Some(m)
    }

    /// 0-based rank of the pair, if present.
    pub fn rank(&self, score: f64, member: &[u8]) -> Option<usize> {
        let score = norm(score);
        let mut x = HEAD;
        let mut rank = 0usize;
        for i in (0..self.level).rev() {
            loop {
                let lv = self.nodes[x as usize].levels[i];
                if lv.next != NIL && self.node_less(lv.next, score, member) {
                    rank += lv.span as usize;
                    x = lv.next;
                } else {
                    break;
                }
            }
        }
        let nx = self.nodes[x as usize].levels[0].next;
        if nx == NIL {
            return None;
        }
        let n = &self.nodes[nx as usize];
        (n.score.total_cmp(&score) == Ordering::Equal && n.member.as_ref() == member)
            .then_some(rank)
    }

    fn node_at(&self, rank: usize) -> Option<u32> {
        if rank >= self.len {
            return None;
        }
        let target = rank + 1;
        let mut x = HEAD;
        let mut seen = 0usize;
        for i in (0..self.level).rev() {
            loop {
                let lv = self.nodes[x as usize].levels[i];
                if lv.next != NIL && seen + lv.span as usize <= target {
                    seen += lv.span as usize;
                    x = lv.next;
                } else {
                    break;
                }
            }
            if seen == target {
                return Some(x);
            }
        }
        None
    }

    /// Element at 0-based rank.
    pub fn get_by_rank(&self, rank: usize) -> Option<(&Bytes, f64)> {
        let n = &self.nodes[self.node_at(rank)? as usize];
        Some((&n.member, n.score))
    }

    /// Forward iterator starting at `rank` (empty if out of range).
    pub fn iter_from_rank(&self, rank: usize) -> Iter<'_> {
        Iter {
            list: self,
            cur: self.node_at(rank).unwrap_or(NIL),
            remaining: usize::MAX,
            forward: true,
        }
    }

    /// Reverse iterator starting at `rank` and walking toward rank 0.
    pub fn iter_rev_from_rank(&self, rank: usize) -> Iter<'_> {
        Iter {
            list: self,
            cur: self.node_at(rank).unwrap_or(NIL),
            remaining: usize::MAX,
            forward: false,
        }
    }

    pub fn iter(&self) -> Iter<'_> {
        self.iter_from_rank(0)
    }

    /// Descending iterator over everything.
    pub fn iter_rev(&self) -> Iter<'_> {
        Iter {
            list: self,
            cur: self.tail,
            remaining: usize::MAX,
            forward: false,
        }
    }

    /// Ranks `start..end` (half-open, clamped), ascending.
    pub fn range_by_rank(&self, start: usize, end: usize) -> Iter<'_> {
        let end = end.min(self.len);
        let mut it = self.iter_from_rank(start);
        it.remaining = end.saturating_sub(start);
        it
    }

    /// Ranks `start..end` (half-open, clamped), yielded in descending order (end-1 down to start).
    pub fn rev_range_by_rank(&self, start: usize, end: usize) -> Iter<'_> {
        let end = end.min(self.len);
        if start >= end {
            return Iter {
                list: self,
                cur: NIL,
                remaining: 0,
                forward: false,
            };
        }
        let mut it = self.iter_rev_from_rank(end - 1);
        it.remaining = end - start;
        it
    }

    /// Number of leading elements (in order) for which `pred(score)` holds; `pred` must be monotone.
    fn count_prefix(&self, pred: impl Fn(f64) -> bool) -> usize {
        let mut x = HEAD;
        let mut rank = 0usize;
        for i in (0..self.level).rev() {
            loop {
                let lv = self.nodes[x as usize].levels[i];
                if lv.next != NIL && pred(self.nodes[lv.next as usize].score) {
                    rank += lv.span as usize;
                    x = lv.next;
                } else {
                    break;
                }
            }
        }
        rank
    }

    /// Rank interval `[lo, hi)` of elements inside the score range.
    fn score_ranks(&self, min: ScoreBound, max: ScoreBound) -> (usize, usize) {
        let (mn, mx) = (norm(min.value), norm(max.value));
        let lo = self.count_prefix(|s| {
            let c = s.total_cmp(&mn);
            if min.exclusive {
                c != Ordering::Greater
            } else {
                c == Ordering::Less
            }
        });
        let hi = self.count_prefix(|s| {
            let c = s.total_cmp(&mx);
            if max.exclusive {
                c == Ordering::Less
            } else {
                c != Ordering::Greater
            }
        });
        (lo, hi.max(lo))
    }

    /// Ascending elements with score within `[min, max]` (bounds may be exclusive).
    pub fn range_by_score(&self, min: ScoreBound, max: ScoreBound) -> Iter<'_> {
        let (lo, hi) = self.score_ranks(min, max);
        self.range_by_rank(lo, hi)
    }

    /// Same range, descending.
    pub fn rev_range_by_score(&self, min: ScoreBound, max: ScoreBound) -> Iter<'_> {
        let (lo, hi) = self.score_ranks(min, max);
        self.rev_range_by_rank(lo, hi)
    }

    /// First element in the score range (lowest rank), if any.
    pub fn first_in_range(&self, min: ScoreBound, max: ScoreBound) -> Option<(&Bytes, f64)> {
        self.range_by_score(min, max).next()
    }

    pub fn count_in_range(&self, min: ScoreBound, max: ScoreBound) -> usize {
        let (lo, hi) = self.score_ranks(min, max);
        hi - lo
    }

    fn remove_collected(&mut self, items: Vec<(Bytes, f64)>) -> Vec<(Bytes, f64)> {
        for (m, s) in &items {
            self.remove(*s, m);
        }
        items
    }

    /// Remove ranks `start..end` (half-open, clamped); returns the removed pairs in order.
    pub fn remove_range_by_rank(&mut self, start: usize, end: usize) -> Vec<(Bytes, f64)> {
        let items: Vec<_> = self
            .range_by_rank(start, end)
            .map(|(m, s)| (m.clone(), s))
            .collect();
        self.remove_collected(items)
    }

    pub fn remove_range_by_score(&mut self, min: ScoreBound, max: ScoreBound) -> Vec<(Bytes, f64)> {
        let items: Vec<_> = self
            .range_by_score(min, max)
            .map(|(m, s)| (m.clone(), s))
            .collect();
        self.remove_collected(items)
    }

    pub fn pop_min(&mut self) -> Option<(Bytes, f64)> {
        let first = self.nodes[HEAD as usize].levels[0].next;
        if first == NIL {
            return None;
        }
        let s = self.nodes[first as usize].score;
        let m = self.remove_entry(s, &self.nodes[first as usize].member.clone())?;
        Some((m, s))
    }

    pub fn pop_max(&mut self) -> Option<(Bytes, f64)> {
        if self.tail == NIL {
            return None;
        }
        let s = self.nodes[self.tail as usize].score;
        let m = self.remove_entry(s, &self.nodes[self.tail as usize].member.clone())?;
        Some((m, s))
    }
}

/// Iterator over `(member, score)`, forward (via `next`) or backward (via `back`), bounded.
pub struct Iter<'a> {
    list: &'a SkipList,
    cur: u32,
    remaining: usize,
    forward: bool,
}

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a Bytes, f64);
    fn next(&mut self) -> Option<Self::Item> {
        if self.cur == NIL || self.remaining == 0 {
            return None;
        }
        let n = &self.list.nodes[self.cur as usize];
        self.cur = if self.forward {
            n.levels[0].next
        } else {
            n.back
        };
        self.remaining -= 1;
        Some((&n.member, n.score))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }
    fn names(it: Iter<'_>) -> Vec<String> {
        it.map(|(m, _)| String::from_utf8(m.to_vec()).unwrap())
            .collect()
    }
    fn inc(v: f64) -> ScoreBound {
        ScoreBound::inclusive(v)
    }

    #[test]
    fn equal_scores_ordered_by_member() {
        let mut l = SkipList::new();
        for m in ["c", "a", "b"] {
            assert!(l.insert(1.0, b(m)));
        }
        assert!(!l.insert(1.0, b("a")));
        assert_eq!(names(l.iter()), ["a", "b", "c"]);
        assert_eq!(names(l.iter_rev()), ["c", "b", "a"]);
        assert_eq!(l.rank(1.0, b"b"), Some(1));
        assert_eq!(l.rank(2.0, b"b"), None);
        assert!(!l.remove(2.0, b"b"));
        assert!(l.remove(1.0, b"b"));
        assert_eq!(l.len(), 2);
    }

    #[test]
    fn infinities_and_negative_zero() {
        let mut l = SkipList::new();
        l.insert(f64::INFINITY, b("hi"));
        l.insert(f64::NEG_INFINITY, b("lo"));
        l.insert(-0.0, b("z1"));
        l.insert(0.0, b("z0"));
        // -0.0 and 0.0 are one score: ordered by member.
        assert_eq!(names(l.iter()), ["lo", "z0", "z1", "hi"]);
        assert_eq!(l.rank(-0.0, b"z1"), Some(2));
        assert_eq!(
            l.count_in_range(inc(f64::NEG_INFINITY), inc(f64::INFINITY)),
            4
        );
        assert_eq!(
            l.count_in_range(ScoreBound::exclusive(f64::NEG_INFINITY), inc(0.0)),
            2
        );
        assert_eq!(l.count_in_range(inc(-0.0), inc(0.0)), 2);
        assert_eq!(
            names(l.rev_range_by_score(inc(0.0), inc(f64::INFINITY))),
            ["hi", "z1", "z0"]
        );
        assert!(l.remove(-0.0, b"z0"));
    }

    #[test]
    fn ranges_and_removal() {
        let mut l = SkipList::new();
        for i in 0..100 {
            l.insert(i as f64, b(&format!("m{i:03}")));
        }
        assert_eq!(
            l.get_by_rank(7).map(|(m, s)| (m.clone(), s)),
            Some((b("m007"), 7.0))
        );
        assert!(l.get_by_rank(100).is_none());
        assert_eq!(names(l.range_by_rank(3, 6)), ["m003", "m004", "m005"]);
        assert_eq!(names(l.rev_range_by_rank(3, 6)), ["m005", "m004", "m003"]);
        assert_eq!(
            l.count_in_range(ScoreBound::exclusive(10.0), ScoreBound::exclusive(20.0)),
            9
        );
        assert_eq!(
            l.first_in_range(ScoreBound::exclusive(10.5), inc(99.0))
                .unwrap()
                .1,
            11.0
        );
        assert!(l.first_in_range(inc(200.0), inc(300.0)).is_none());
        assert_eq!(l.count_in_range(inc(5.0), inc(1.0)), 0);
        let r = l.remove_range_by_rank(0, 10);
        assert_eq!(r.len(), 10);
        let r = l.remove_range_by_score(inc(10.0), ScoreBound::exclusive(20.0));
        assert_eq!(r.len(), 10);
        assert_eq!(l.pop_min().unwrap().1, 20.0);
        assert_eq!(l.pop_max().unwrap().1, 99.0);
        assert_eq!(l.len(), 78);
        assert_eq!(l.rank(21.0, b"m021"), Some(0));
        while l.pop_min().is_some() {}
        assert!(l.is_empty() && l.pop_max().is_none() && l.iter().next().is_none());
        assert!(l.insert(1.0, b("again")));
        assert_eq!(l.rank(1.0, b"again"), Some(0));
    }
}
