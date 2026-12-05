//! Mini dashtable: a hash table on extendible hashing (like Dragonfly `dash.h`).
//!
//! * The table is a set of fixed-size **segments**. A segment has `REGULAR` regular
//!   buckets plus `STASH` stash buckets; every bucket has `SLOTS` slots.
//! * The **directory** maps the top `global_depth` bits of the hash to a segment.
//!   A segment with local depth `d` is referenced by `2^(global_depth - d)`
//!   consecutive directory entries.
//! * Insert goes to the home bucket, then to its neighbour (`home + 1`), then to
//!   any stash bucket. When all of them are full the segment is **split**: a new
//!   segment takes the entries whose next hash bit (bit `63 - d`) is 1, both get
//!   local depth `d + 1`; the directory doubles only if `d == global_depth`.
//!   So growth costs one segment move (a few hundred entries), never a full rehash.
//! * Every slot has a 1-byte fingerprint (low byte of the hash): lookups compare
//!   keys only on a fingerprint match. A home bucket counts how many of its
//!   entries live in the stash (`overflow`), so a miss scans the stash only when
//!   that counter is non-zero.
//! * Full hashes are not stored; a split recomputes them (SipHash-1-3 with a
//!   random seed, as in `Dict`).
//! * Not implemented (see the plan): segment merging on delete, stable cursor
//!   scan, bucket versions, displacement between neighbours.

use std::borrow::Borrow;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash};
use std::mem::{self, MaybeUninit};

/// Slots per bucket (the busy mask is a `u16`).
pub const SLOTS: usize = 14;
/// Regular buckets per segment.
pub const REGULAR: usize = 56;
/// Stash buckets per segment.
pub const STASH: usize = 4;
const BUCKETS: usize = REGULAR + STASH;
const FULL: u16 = (1 << SLOTS) - 1;
/// Beyond this the hash bits used for bucket/fingerprint would be reused by the
/// directory; reaching it means pathological hash collisions.
const MAX_DEPTH: u32 = 48;

struct Bucket<K, V> {
    busy: u16,
    /// Entries whose home is this bucket but which live in a stash bucket.
    overflow: u8,
    fp: [u8; SLOTS],
    slots: [MaybeUninit<(K, V)>; SLOTS],
}

impl<K, V> Bucket<K, V> {
    fn new() -> Self {
        Bucket {
            busy: 0,
            overflow: 0,
            fp: [0; SLOTS],
            slots: [const { MaybeUninit::uninit() }; SLOTS],
        }
    }

    /// Busy slots whose fingerprint equals `fp`.
    #[inline]
    fn matches(&self, fp: u8) -> u16 {
        let mut m = 0u16;
        for (i, &f) in self.fp.iter().enumerate() {
            m |= u16::from(f == fp) << i;
        }
        m & self.busy
    }

    #[inline]
    fn find<Q>(&self, fp: u8, k: &Q) -> Option<usize>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        let mut m = self.matches(fp);
        while m != 0 {
            let i = m.trailing_zeros() as usize;
            m &= m - 1;
            if self.entry(i).0.borrow() == k {
                return Some(i);
            }
        }
        None
    }

    #[inline]
    fn free_slot(&self) -> Option<usize> {
        let free = !self.busy & FULL;
        (free != 0).then(|| free.trailing_zeros() as usize)
    }

    #[inline]
    fn entry(&self, i: usize) -> &(K, V) {
        debug_assert!(self.busy & (1 << i) != 0);
        // SAFETY: busy bit set => slot initialised.
        unsafe { self.slots[i].assume_init_ref() }
    }

    #[inline]
    fn entry_mut(&mut self, i: usize) -> &mut (K, V) {
        debug_assert!(self.busy & (1 << i) != 0);
        // SAFETY: busy bit set => slot initialised.
        unsafe { self.slots[i].assume_init_mut() }
    }

    #[inline]
    fn put(&mut self, i: usize, fp: u8, kv: (K, V)) {
        debug_assert!(self.busy & (1 << i) == 0);
        self.slots[i].write(kv);
        self.fp[i] = fp;
        self.busy |= 1 << i;
    }

    #[inline]
    fn take(&mut self, i: usize) -> (K, V) {
        debug_assert!(self.busy & (1 << i) != 0);
        self.busy &= !(1 << i);
        // SAFETY: the bit was set (initialised) and is now cleared, so the value
        // is read out exactly once.
        unsafe { self.slots[i].assume_init_read() }
    }

    fn iter(&self) -> impl Iterator<Item = &(K, V)> {
        let busy = self.busy;
        (0..SLOTS)
            .filter(move |i| busy & (1 << i) != 0)
            .map(|i| self.entry(i))
    }
}

impl<K, V> Drop for Bucket<K, V> {
    fn drop(&mut self) {
        let mut m = self.busy;
        while m != 0 {
            let i = m.trailing_zeros() as usize;
            m &= m - 1;
            // SAFETY: busy => initialised; dropped once.
            unsafe { self.slots[i].assume_init_drop() };
        }
        self.busy = 0;
    }
}

struct Segment<K, V> {
    depth: u32,
    buckets: Box<[Bucket<K, V>]>,
}

impl<K, V> Segment<K, V> {
    fn new(depth: u32) -> Self {
        Segment {
            depth,
            buckets: (0..BUCKETS).map(|_| Bucket::new()).collect(),
        }
    }

    fn find<Q>(&self, h: u64, k: &Q) -> Option<(usize, usize)>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        let (home, fp) = (home(h), fp(h));
        if let Some(s) = self.buckets[home].find(fp, k) {
            return Some((home, s));
        }
        let nb = neighbour(home);
        if let Some(s) = self.buckets[nb].find(fp, k) {
            return Some((nb, s));
        }
        if self.buckets[home].overflow > 0 {
            for b in REGULAR..BUCKETS {
                if let Some(s) = self.buckets[b].find(fp, k) {
                    return Some((b, s));
                }
            }
        }
        None
    }

    /// Free position for a new entry with hash `h`: home, neighbour, stash.
    fn free_pos(&self, h: u64) -> Option<(usize, usize)> {
        let home = home(h);
        let nb = neighbour(home);
        // Prefer the less loaded of the two candidates (keeps both usable).
        let (a, b) = if self.buckets[nb].busy.count_ones() < self.buckets[home].busy.count_ones() {
            (nb, home)
        } else {
            (home, nb)
        };
        for b in [a, b].into_iter().chain(REGULAR..BUCKETS) {
            if let Some(s) = self.buckets[b].free_slot() {
                return Some((b, s));
            }
        }
        None
    }

    /// Place an entry at a position returned by `free_pos`.
    fn put(&mut self, h: u64, (b, s): (usize, usize), kv: (K, V)) {
        self.buckets[b].put(s, fp(h), kv);
        if b >= REGULAR {
            self.buckets[home(h)].overflow += 1;
        }
    }

    fn take(&mut self, h: u64, (b, s): (usize, usize)) -> (K, V) {
        if b >= REGULAR {
            self.buckets[home(h)].overflow -= 1;
        }
        self.buckets[b].take(s)
    }

    fn len(&self) -> usize {
        self.buckets
            .iter()
            .map(|b| b.busy.count_ones() as usize)
            .sum()
    }
}

#[inline]
fn fp(h: u64) -> u8 {
    h as u8
}

#[inline]
fn home(h: u64) -> usize {
    ((h >> 8) % REGULAR as u64) as usize
}

#[inline]
fn neighbour(b: usize) -> usize {
    if b + 1 == REGULAR { 0 } else { b + 1 }
}

pub struct DashTable<K, V> {
    /// Directory: segment index per top-`global_depth`-bits prefix.
    dir: Vec<u32>,
    segs: Vec<Segment<K, V>>,
    global_depth: u32,
    len: usize,
    hasher: RandomState,
}

impl<K: Hash + Eq, V> Default for DashTable<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Hash + Eq, V> DashTable<K, V> {
    pub fn new() -> Self {
        DashTable {
            dir: vec![0],
            segs: vec![Segment::new(0)],
            global_depth: 0,
            len: 0,
            hasher: RandomState::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Total slot count over all segments.
    pub fn capacity(&self) -> usize {
        self.segs.len() * BUCKETS * SLOTS
    }

    pub fn segments(&self) -> usize {
        self.segs.len()
    }

    pub fn global_depth(&self) -> u32 {
        self.global_depth
    }

    pub fn clear(&mut self) {
        self.dir = vec![0];
        self.segs = vec![Segment::new(0)];
        self.global_depth = 0;
        self.len = 0;
    }

    #[inline]
    fn hash<Q: Hash + ?Sized>(&self, k: &Q) -> u64 {
        self.hasher.hash_one(k)
    }

    #[inline]
    fn dir_idx(&self, h: u64) -> usize {
        if self.global_depth == 0 {
            0
        } else {
            (h >> (64 - self.global_depth)) as usize
        }
    }

    #[inline]
    fn seg_of(&self, h: u64) -> usize {
        self.dir[self.dir_idx(h)] as usize
    }

    pub fn get<Q>(&self, k: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let h = self.hash(k);
        let seg = &self.segs[self.seg_of(h)];
        seg.find(h, k).map(|(b, s)| &seg.buckets[b].entry(s).1)
    }

    pub fn get_mut<Q>(&mut self, k: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let h = self.hash(k);
        let si = self.seg_of(h);
        let seg = &mut self.segs[si];
        let (b, s) = seg.find(h, k)?;
        Some(&mut seg.buckets[b].entry_mut(s).1)
    }

    pub fn contains_key<Q>(&self, k: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.get(k).is_some()
    }

    pub fn insert(&mut self, k: K, v: V) -> Option<V> {
        let h = self.hash(&k);
        let si = self.seg_of(h);
        if let Some((b, s)) = self.segs[si].find(h, &k) {
            return Some(mem::replace(
                &mut self.segs[si].buckets[b].entry_mut(s).1,
                v,
            ));
        }
        let mut si = si;
        loop {
            if let Some(pos) = self.segs[si].free_pos(h) {
                self.segs[si].put(h, pos, (k, v));
                self.len += 1;
                return None;
            }
            self.split(si, h);
            si = self.seg_of(h);
        }
    }

    pub fn remove<Q>(&mut self, k: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let h = self.hash(k);
        let si = self.seg_of(h);
        let pos = self.segs[si].find(h, k)?;
        self.len -= 1;
        Some(self.segs[si].take(h, pos).1)
    }

    /// Split segment `si` (the one hash `h` maps to).
    fn split(&mut self, si: usize, h: u64) {
        let d = self.segs[si].depth;
        assert!(d < MAX_DEPTH, "dashtable: too many hash collisions");
        if d == self.global_depth {
            // Double the directory: entry i becomes entries 2i and 2i+1.
            self.dir = self.dir.iter().flat_map(|&s| [s, s]).collect();
            self.global_depth += 1;
        }
        let g = self.global_depth;
        // Directory range of the old segment: 2^(g-d) entries; the upper half
        // (next bit = 1) moves to the new segment.
        let width = 1usize << (g - d);
        let start = self.dir_idx(h) & !(width - 1);
        let ni = self.segs.len() as u32;
        for e in &mut self.dir[start + width / 2..start + width] {
            *e = ni;
        }

        let mut new = Segment::new(d + 1);
        let hasher = &self.hasher;
        let old = &mut self.segs[si];
        old.depth = d + 1;
        let bit = 63 - d;
        for b in 0..BUCKETS {
            let mut m = old.buckets[b].busy;
            while m != 0 {
                let s = m.trailing_zeros() as usize;
                m &= m - 1;
                let kh = hasher.hash_one(&old.buckets[b].entry(s).0);
                if (kh >> bit) & 1 == 1 {
                    // Same (bucket, slot) position: it was valid in the old
                    // segment, so it is valid (and free) in the new one.
                    let kv = old.take(kh, (b, s));
                    new.put(kh, (b, s), kv);
                }
            }
        }
        self.segs.push(new);
    }

    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.segs
            .iter()
            .flat_map(|s| s.buckets.iter().flat_map(|b| b.iter()))
            .map(|(k, v)| (k, v))
    }

    /// Structural self-check for tests: directory layout, positions of entries,
    /// overflow counters and `len`.
    #[doc(hidden)]
    pub fn check_invariants(&self) {
        let g = self.global_depth;
        assert_eq!(self.dir.len(), 1 << g);
        let mut total = 0;
        for (si, seg) in self.segs.iter().enumerate() {
            assert!(seg.depth <= g);
            let refs: Vec<usize> = (0..self.dir.len())
                .filter(|&i| self.dir[i] as usize == si)
                .collect();
            assert_eq!(refs.len(), 1 << (g - seg.depth), "segment {si} refs");
            assert!(refs.windows(2).all(|w| w[1] == w[0] + 1));
            assert_eq!(refs[0] % refs.len(), 0);
            let mut overflow = [0u8; REGULAR];
            for (b, bucket) in seg.buckets.iter().enumerate() {
                for s in 0..SLOTS {
                    if bucket.busy & (1 << s) == 0 {
                        continue;
                    }
                    let h = self.hash(&bucket.entry(s).0);
                    assert_eq!(self.seg_of(h), si);
                    assert_eq!(bucket.fp[s], fp(h));
                    let hb = home(h);
                    if b >= REGULAR {
                        overflow[hb] += 1;
                    } else {
                        assert!(b == hb || b == neighbour(hb));
                    }
                }
            }
            for (b, &o) in overflow.iter().enumerate() {
                assert_eq!(seg.buckets[b].overflow, o);
            }
            for b in &seg.buckets[REGULAR..] {
                assert_eq!(b.overflow, 0);
            }
            total += seg.len();
        }
        assert_eq!(total, self.len);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grow_and_shrink() {
        let mut t = DashTable::new();
        for i in 0..100_000u64 {
            assert_eq!(t.insert(i, i * 2), None);
        }
        t.check_invariants();
        assert_eq!(t.len(), 100_000);
        assert!(t.segments() > 100);
        for i in 0..100_000u64 {
            assert_eq!(t.get(&i), Some(&(i * 2)));
        }
        for i in (0..100_000u64).step_by(2) {
            assert_eq!(t.remove(&i), Some(i * 2));
        }
        t.check_invariants();
        assert_eq!(t.len(), 50_000);
        assert_eq!(t.get(&0), None);
        assert_eq!(t.insert(1, 7), Some(2));
        assert_eq!(t.iter().count(), 50_000);
        t.clear();
        assert!(t.is_empty());
        assert_eq!(t.get(&1), None);
    }

    #[test]
    fn drops_owned_values() {
        let mut t = DashTable::new();
        for i in 0..20_000 {
            t.insert(i.to_string(), vec![i; 3]);
        }
        assert_eq!(t.get("123").map(|v| v[0]), Some(123));
        assert_eq!(t.remove("124"), Some(vec![124; 3]));
        t.check_invariants();
    }

    /// Thanks to the neighbour bucket and the stash, a segment splits only when
    /// it is nearly full (measured ~96% for the first split).
    #[test]
    fn splits_only_when_nearly_full() {
        let mut t = DashTable::new();
        let mut i = 0u64;
        while t.segments() == 1 {
            t.insert(i, ());
            i += 1;
        }
        let full = (t.len() - 1) as f64 / (BUCKETS * SLOTS) as f64;
        assert!(full > 0.85, "first split at {full}");
        t.check_invariants();
    }
}
