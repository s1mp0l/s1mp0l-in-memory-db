//! Sorted `Vec<i64>` set with binary search (O(log n) lookup, O(n) insert/remove).

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IntSet {
    items: Vec<i64>,
}

impl IntSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns true if the value was newly inserted.
    pub fn insert(&mut self, v: i64) -> bool {
        match self.items.binary_search(&v) {
            Ok(_) => false,
            Err(pos) => {
                self.items.insert(pos, v);
                true
            }
        }
    }

    /// Returns true if the value was present.
    pub fn remove(&mut self, v: i64) -> bool {
        match self.items.binary_search(&v) {
            Ok(pos) => {
                self.items.remove(pos);
                true
            }
            Err(_) => false,
        }
    }

    pub fn contains(&self, v: i64) -> bool {
        self.items.binary_search(&v).is_ok()
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Element at sorted position `index`.
    pub fn get(&self, index: usize) -> Option<i64> {
        self.items.get(index).copied()
    }

    /// Random pick: the caller supplies a random number, reduced modulo `len`.
    pub fn pick(&self, rand: u64) -> Option<i64> {
        if self.items.is_empty() {
            None
        } else {
            Some(self.items[(rand % self.items.len() as u64) as usize])
        }
    }

    /// Ascending iterator.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = i64> + '_ {
        self.items.iter().copied()
    }

    pub fn as_slice(&self) -> &[i64] {
        &self.items
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic() {
        let mut s = IntSet::new();
        assert!(s.insert(5) && s.insert(-3) && s.insert(i64::MAX) && s.insert(i64::MIN));
        assert!(!s.insert(5));
        assert_eq!(s.iter().collect::<Vec<_>>(), [i64::MIN, -3, 5, i64::MAX]);
        assert_eq!(s.get(1), Some(-3));
        assert_eq!(s.pick(6), Some(5));
        assert!(s.remove(5) && !s.remove(5));
        assert!(s.contains(-3) && !s.contains(5));
        assert_eq!(s.len(), 3);
        assert_eq!(IntSet::new().pick(1), None);
    }
}
