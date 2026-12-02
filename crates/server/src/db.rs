//! Keyspace: `Db` is the single access point for all commands.

use bytes::Bytes;
use ds::Dict;
use std::time::Duration;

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

pub struct Db {
    dict: Dict<Bytes, Value>,
}

impl Default for Db {
    fn default() -> Self {
        Self::new()
    }
}

impl Db {
    pub fn new() -> Self {
        Db { dict: Dict::new() }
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

    /// One `Dict::scan` step: calls `f` for every entry in the visited buckets and
    /// returns the next cursor (0 = finished).
    // TODO(stage 4): skip expired keys.
    pub fn scan(&self, cursor: u64, mut f: impl FnMut(&Bytes, &Value)) -> u64 {
        self.dict.scan(cursor, |k, v| f(k, v))
    }

    pub fn random_key(&self) -> Option<Bytes> {
        self.dict.random_entry().map(|(k, _)| k.clone())
    }

    /// Cron work: let an idle table finish its incremental rehash.
    pub fn rehash_for(&mut self, budget: Duration) {
        self.dict.rehash_for(budget);
    }
}
