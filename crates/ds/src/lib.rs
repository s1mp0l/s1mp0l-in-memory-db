//! Data structures: `Dict` (stage 3); `IntSet`, `SkipList`, `ZSet` (stage 5).
mod dict;
pub mod intset;
pub mod skiplist;
pub mod zset;
pub use dict::{Dict, Mode};
pub use intset::IntSet;
pub use skiplist::{ScoreBound, SkipList};
pub use zset::ZSet;
