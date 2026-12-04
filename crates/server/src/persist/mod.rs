//! Persistence: snapshots (SAVE, BGSAVE), the append-only file, and the background snapshot
//! jobs of stage 10 (`job`) with their manifests.

pub mod aof;
pub mod bg;
pub mod job;
pub mod manifest;
pub mod snapshot;
