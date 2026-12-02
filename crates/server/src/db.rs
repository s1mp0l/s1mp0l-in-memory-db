//! Keyspace: `Db` is the single access point for all commands.

use bytes::Bytes;
use std::collections::HashMap;

pub const NUM_DBS: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Str(Vec<u8>),
    /// Unit-test-only value of a non-string type, to exercise WRONGTYPE paths
    /// before stage 5 adds real types.
    #[cfg(test)]
    Other,
}

impl Value {
    pub fn as_str(&self) -> Option<&Vec<u8>> {
        match self {
            Value::Str(s) => Some(s),
            #[cfg(test)]
            Value::Other => None,
        }
    }

    pub fn as_str_mut(&mut self) -> Option<&mut Vec<u8>> {
        match self {
            Value::Str(s) => Some(s),
            #[cfg(test)]
            Value::Other => None,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            #[cfg(test)]
            Value::Other => "list",
        }
    }
}

/// Hash table behind its own API so stage 3 can replace `std::HashMap`.
#[derive(Default)]
struct Dict {
    map: HashMap<Bytes, Value>,
}

impl Dict {
    fn get(&self, key: &[u8]) -> Option<&Value> {
        self.map.get(key)
    }
    fn get_mut(&mut self, key: &[u8]) -> Option<&mut Value> {
        self.map.get_mut(key)
    }
    fn insert(&mut self, key: Bytes, v: Value) -> Option<Value> {
        self.map.insert(key, v)
    }
    fn remove(&mut self, key: &[u8]) -> Option<Value> {
        self.map.remove(key)
    }
    fn len(&self) -> usize {
        self.map.len()
    }
    fn clear(&mut self) {
        self.map.clear()
    }
    fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.map.keys()
    }
    /// Nth key in iteration order (stage 3 will sample buckets instead).
    fn nth_key(&self, n: usize) -> Option<&Bytes> {
        self.map.keys().nth(n)
    }
}

pub struct Db {
    dict: Dict,
    rng: u64,
}

impl Default for Db {
    fn default() -> Self {
        Self::new()
    }
}

impl Db {
    pub fn new() -> Self {
        Db {
            dict: Dict::default(),
            rng: 0x9E37_79B9_7F4A_7C15,
        }
    }

    // TODO(stage 4): lookups must check the TTL and lazily delete expired keys.
    pub fn lookup_read(&mut self, key: &[u8]) -> Option<&Value> {
        self.dict.get(key)
    }

    pub fn lookup_write(&mut self, key: &[u8]) -> Option<&mut Value> {
        self.dict.get_mut(key)
    }

    /// Insert or overwrite.
    // TODO(stage 4): overwriting drops any TTL (unless KEEPTTL).
    pub fn set(&mut self, key: &[u8], value: Value) {
        if let Some(slot) = self.dict.get_mut(key) {
            *slot = value;
        } else {
            self.dict.insert(Bytes::copy_from_slice(key), value);
        }
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<Value> {
        // TODO(stage 4): also drop the key from the expires table.
        self.dict.remove(key)
    }

    pub fn len(&self) -> usize {
        self.dict.len()
    }

    pub fn clear(&mut self) -> usize {
        let n = self.dict.len();
        self.dict.clear();
        n
    }

    // TODO(stage 4): skip expired keys.
    pub fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.dict.keys()
    }

    pub fn random_key(&mut self) -> Option<Bytes> {
        let n = self.dict.len();
        if n == 0 {
            return None;
        }
        // xorshift64
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.dict.nth_key(self.rng as usize % n).cloned()
    }
}
