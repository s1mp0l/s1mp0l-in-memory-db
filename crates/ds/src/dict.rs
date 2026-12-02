//! Hash table with two tables and incremental rehash (like Redis `dict.c`).
//!
//! * Chained buckets of `Box<Node>`; table length is a power of two.
//! * Growth at load factor 1 creates `tables[1]`; every operation then moves one
//!   bucket of `tables[0]` (skipping at most 10 empty buckets per step).
//! * Shrinks when the load factor drops below 1/8.
//! * `Mode::AllAtOnce` resizes in a single operation (the "before" baseline).
//! * The hash is SipHash-1-3 with a random per-dict seed (`RandomState`).

use std::borrow::Borrow;
use std::cell::Cell;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash};
use std::mem;
use std::time::{Duration, Instant};

const MIN_SIZE: usize = 4;
const EMPTY_VISITS: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Move one bucket per operation.
    Incremental,
    /// Rehash everything inside the operation that triggered the resize.
    AllAtOnce,
}

struct Node<K, V> {
    hash: u64,
    key: K,
    val: V,
    next: Option<Box<Node<K, V>>>,
}

type Link<K, V> = Option<Box<Node<K, V>>>;

struct Table<K, V> {
    buckets: Vec<Link<K, V>>,
    used: usize,
}

impl<K, V> Table<K, V> {
    fn empty() -> Self {
        Table {
            buckets: Vec::new(),
            used: 0,
        }
    }

    fn with_size(n: usize) -> Self {
        // Zeroed allocation (calloc): the OS hands out lazily-faulted zero pages,
        // so creating a huge table does not touch all its memory up front.
        let layout = std::alloc::Layout::array::<Link<K, V>>(n).expect("table too large");
        let buckets = unsafe {
            // SAFETY: all-zero bytes are `None` for `Option<Box<_>>` (guaranteed
            // null-pointer niche); the layout matches `Vec<Link<K, V>>` of capacity n.
            let p = std::alloc::alloc_zeroed(layout) as *mut Link<K, V>;
            if p.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            Vec::from_raw_parts(p, n, n)
        };
        Table { buckets, used: 0 }
    }

    fn size(&self) -> usize {
        self.buckets.len()
    }

    fn idx(&self, hash: u64) -> usize {
        hash as usize & (self.buckets.len() - 1)
    }

    fn push(&mut self, mut node: Box<Node<K, V>>) {
        let i = self.idx(node.hash);
        node.next = self.buckets[i].take();
        self.buckets[i] = Some(node);
        self.used += 1;
    }

    fn find<Q>(&self, hash: u64, k: &Q) -> Option<&Node<K, V>>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        if self.buckets.is_empty() {
            return None;
        }
        let mut cur = self.buckets[self.idx(hash)].as_deref();
        while let Some(n) = cur {
            if n.hash == hash && n.key.borrow() == k {
                return Some(n);
            }
            cur = n.next.as_deref();
        }
        None
    }

    fn find_mut<Q>(&mut self, hash: u64, k: &Q) -> Option<&mut Node<K, V>>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        if self.buckets.is_empty() {
            return None;
        }
        let i = self.idx(hash);
        let mut cur = self.buckets[i].as_deref_mut();
        while let Some(n) = cur {
            if n.hash == hash && n.key.borrow() == k {
                return Some(n);
            }
            cur = n.next.as_deref_mut();
        }
        None
    }

    fn remove<Q>(&mut self, hash: u64, k: &Q) -> Option<(K, V)>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        if self.buckets.is_empty() {
            return None;
        }
        let i = self.idx(hash);
        let mut cur = &mut self.buckets[i];
        while cur
            .as_ref()
            .is_some_and(|n| !(n.hash == hash && n.key.borrow() == k))
        {
            cur = &mut cur.as_mut().unwrap().next;
        }
        let mut node = cur.take()?;
        *cur = node.next.take();
        self.used -= 1;
        Some((node.key, node.val))
    }
}

impl<K, V> Drop for Table<K, V> {
    /// Iterative, so a very long chain cannot overflow the stack.
    fn drop(&mut self) {
        for b in &mut self.buckets {
            let mut cur = b.take();
            while let Some(mut n) = cur {
                cur = n.next.take();
            }
        }
    }
}

pub struct Dict<K, V> {
    tables: [Table<K, V>; 2],
    rehash_idx: Option<usize>,
    hasher: RandomState,
    mode: Mode,
    rng: Cell<u64>,
}

impl<K: Hash + Eq, V> Default for Dict<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

fn next_pow2(n: usize) -> usize {
    n.max(MIN_SIZE).next_power_of_two()
}

impl<K: Hash + Eq, V> Dict<K, V> {
    pub fn new() -> Self {
        Self::with_mode(Mode::Incremental)
    }

    pub fn with_mode(mode: Mode) -> Self {
        let hasher = RandomState::new();
        let seed = hasher.hash_one(0x5eed_u64) | 1;
        Dict {
            tables: [Table::empty(), Table::empty()],
            rehash_idx: None,
            hasher,
            mode,
            rng: Cell::new(seed),
        }
    }

    pub fn len(&self) -> usize {
        self.tables[0].used + self.tables[1].used
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_rehashing(&self) -> bool {
        self.rehash_idx.is_some()
    }

    /// Total bucket count over both tables.
    pub fn capacity(&self) -> usize {
        self.tables[0].size() + self.tables[1].size()
    }

    pub fn clear(&mut self) {
        self.tables = [Table::empty(), Table::empty()];
        self.rehash_idx = None;
    }

    fn hash<Q: Hash + ?Sized>(&self, k: &Q) -> u64 {
        self.hasher.hash_one(k)
    }

    // ---- rehashing ----

    /// Move up to `n` non-empty buckets; gives up after `n * 10` empty ones.
    /// Returns true if more work remains.
    fn rehash(&mut self, n: usize) -> bool {
        let Some(mut idx) = self.rehash_idx else {
            return false;
        };
        let mut empty_visits = n * EMPTY_VISITS;
        let mut n = n;
        while n > 0 && self.tables[0].used > 0 {
            while self.tables[0].buckets[idx].is_none() {
                idx += 1;
                empty_visits -= 1;
                if empty_visits == 0 {
                    self.rehash_idx = Some(idx);
                    return true;
                }
            }
            let mut cur = self.tables[0].buckets[idx].take();
            while let Some(mut node) = cur {
                cur = node.next.take();
                self.tables[0].used -= 1;
                self.tables[1].push(node);
            }
            idx += 1;
            n -= 1;
        }
        if self.tables[0].used == 0 {
            self.tables.swap(0, 1);
            self.tables[1] = Table::empty();
            self.rehash_idx = None;
            return false;
        }
        self.rehash_idx = Some(idx);
        true
    }

    fn step(&mut self) {
        if self.rehash_idx.is_some() {
            self.rehash(1);
        }
    }

    /// Rehash in batches of 100 buckets until done or `budget` is spent.
    pub fn rehash_for(&mut self, budget: Duration) {
        let start = Instant::now();
        while self.rehash_idx.is_some() {
            self.rehash(100);
            if start.elapsed() >= budget {
                break;
            }
        }
    }

    fn start_resize(&mut self, size: usize) {
        if self.tables[0].buckets.is_empty() {
            self.tables[0] = Table::with_size(size);
            return;
        }
        self.tables[1] = Table::with_size(size);
        self.rehash_idx = Some(0);
        if self.mode == Mode::AllAtOnce {
            while self.rehash(1_000_000) {}
        }
    }

    fn expand_if_needed(&mut self) {
        if self.rehash_idx.is_some() {
            return;
        }
        let size = self.tables[0].size();
        if size == 0 {
            self.start_resize(MIN_SIZE);
        } else if self.tables[0].used >= size {
            self.start_resize(next_pow2(self.tables[0].used + 1));
        }
    }

    fn shrink_if_needed(&mut self) {
        if self.rehash_idx.is_some() {
            return;
        }
        let size = self.tables[0].size();
        let used = self.tables[0].used;
        if size > MIN_SIZE && used * 8 < size {
            self.start_resize(next_pow2(used));
        }
    }

    // ---- lookups ----

    /// Lookup without a rehash step (works through `&self`).
    pub fn peek<Q>(&self, k: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if self.is_empty() {
            return None;
        }
        let h = self.hash(k);
        self.tables[0]
            .find(h, k)
            .or_else(|| {
                if self.rehash_idx.is_some() {
                    self.tables[1].find(h, k)
                } else {
                    None
                }
            })
            .map(|n| &n.val)
    }

    pub fn get<Q>(&mut self, k: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.step();
        self.peek(k)
    }

    pub fn get_mut<Q>(&mut self, k: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.step();
        if self.is_empty() {
            return None;
        }
        let h = self.hash(k);
        let t = if self.tables[0].find(h, k).is_some() {
            0
        } else if self.rehash_idx.is_some() && self.tables[1].find(h, k).is_some() {
            1
        } else {
            return None;
        };
        self.tables[t].find_mut(h, k).map(|n| &mut n.val)
    }

    pub fn contains_key<Q>(&mut self, k: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.get(k).is_some()
    }

    pub fn insert(&mut self, k: K, v: V) -> Option<V> {
        self.step();
        let h = self.hash(&k);
        if let Some(slot) = self.find_slot(h, &k) {
            return Some(mem::replace(slot, v));
        }
        self.expand_if_needed();
        let t = usize::from(self.rehash_idx.is_some());
        self.tables[t].push(Box::new(Node {
            hash: h,
            key: k,
            val: v,
            next: None,
        }));
        None
    }

    fn find_slot<Q>(&mut self, h: u64, k: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        let t = if self.tables[0].find(h, k).is_some() {
            0
        } else if self.rehash_idx.is_some() && self.tables[1].find(h, k).is_some() {
            1
        } else {
            return None;
        };
        self.tables[t].find_mut(h, k).map(|n| &mut n.val)
    }

    pub fn remove<Q>(&mut self, k: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.step();
        if self.is_empty() {
            return None;
        }
        let h = self.hash(k);
        let mut r = self.tables[0].remove(h, k);
        if r.is_none() && self.rehash_idx.is_some() {
            r = self.tables[1].remove(h, k);
        }
        if r.is_some() {
            self.shrink_if_needed();
        }
        r.map(|(_, v)| v)
    }

    // ---- sampling / iteration ----

    fn rand(&self) -> u64 {
        let mut x = self.rng.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng.set(x);
        x
    }

    pub fn random_entry(&self) -> Option<(&K, &V)> {
        if self.is_empty() {
            return None;
        }
        let head = loop {
            let h = match self.rehash_idx {
                Some(ri) => {
                    // Buckets of tables[0] below rehash_idx are already empty.
                    let s0 = self.tables[0].size();
                    let s1 = self.tables[1].size();
                    let i = ri + self.rand() as usize % (s0 + s1 - ri);
                    if i >= s0 {
                        &self.tables[1].buckets[i - s0]
                    } else {
                        &self.tables[0].buckets[i]
                    }
                }
                None => {
                    let t = &self.tables[0];
                    &t.buckets[self.rand() as usize & (t.size() - 1)]
                }
            };
            if let Some(n) = h {
                break n;
            }
        };
        let mut len = 0;
        let mut cur = Some(&**head);
        while let Some(n) = cur {
            len += 1;
            cur = n.next.as_deref();
        }
        let mut pick = self.rand() as usize % len;
        let mut n = &**head;
        while pick > 0 {
            n = n.next.as_deref().unwrap();
            pick -= 1;
        }
        Some((&n.key, &n.val))
    }

    /// Visit every entry of the buckets selected by `cursor`; returns the next
    /// cursor (0 when the walk is complete). Reverse-binary increment of the
    /// cursor guarantees that an element present for the whole walk is
    /// reported at least once, even if the table is resized between calls.
    pub fn scan(&self, cursor: u64, mut f: impl FnMut(&K, &V)) -> u64 {
        if self.is_empty() {
            return 0;
        }
        let mut v = cursor;
        let visit = |t: &Table<K, V>, idx: usize, f: &mut dyn FnMut(&K, &V)| {
            let mut cur = t.buckets[idx].as_deref();
            while let Some(n) = cur {
                f(&n.key, &n.val);
                cur = n.next.as_deref();
            }
        };
        if self.rehash_idx.is_none() {
            let t = &self.tables[0];
            let m0 = (t.size() - 1) as u64;
            visit(t, (v & m0) as usize, &mut f);
            v |= !m0;
            v = v.reverse_bits().wrapping_add(1).reverse_bits();
        } else {
            let (small, large) = if self.tables[0].size() <= self.tables[1].size() {
                (&self.tables[0], &self.tables[1])
            } else {
                (&self.tables[1], &self.tables[0])
            };
            let m0 = (small.size() - 1) as u64;
            let m1 = (large.size() - 1) as u64;
            visit(small, (v & m0) as usize, &mut f);
            loop {
                visit(large, (v & m1) as usize, &mut f);
                v |= !m1;
                v = v.reverse_bits().wrapping_add(1).reverse_bits();
                if v & (m0 ^ m1) == 0 {
                    break;
                }
            }
        }
        v
    }

    /// Plain iteration over both tables (no mutation allowed meanwhile).
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.tables.iter().flat_map(|t| {
            t.buckets.iter().flat_map(|b| {
                std::iter::successors(b.as_deref(), |n| n.next.as_deref()).map(|n| (&n.key, &n.val))
            })
        })
    }
}
