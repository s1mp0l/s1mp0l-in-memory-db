//! The replication backlog (stage 11C): one ring buffer for the whole process holding the most
//! recent frames of the command stream, addressed by a global replication offset.
//!
//! Every shard's log (`persist::aof::Aof`, the same buffer that goes to the AOF) appends what it
//! writes out as one frame tagged with the shard number. The shards' frames interleave in the
//! ring in the order they were appended; each shard's own frames stay in its order, which is all
//! the replica needs (different master shards own different keys). A replica's position in the
//! stream is one number: the offset of the next frame it wants. Frames reach the ring when a
//! shard flushes its log, i.e. before the replies of the commands they hold are sent.
//!
//! Frame: `tag u8, shard u16 LE, len u32 LE, payload`. Tags: `F` command stream (the only kind
//! stored here), `S` snapshot records and `E` end of snapshot (sent during a full sync only).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use tokio::sync::watch;

pub const HEADER: usize = 7;
pub const TAG_FEED: u8 = b'F';
pub const TAG_SNAP: u8 = b'S';
pub const TAG_END: u8 = b'E';

/// Default `--repl-backlog-size` (Redis: 1 MB; larger here so that a replica survives a short
/// disconnect under a heavy write load).
pub const DEFAULT_SIZE: usize = 16 * 1024 * 1024;

static ACTIVE: AtomicBool = AtomicBool::new(false);
static SIZE: AtomicUsize = AtomicUsize::new(DEFAULT_SIZE);

struct Ring {
    /// `cap` bytes once allocated (first replica).
    data: Vec<u8>,
    /// Index of the oldest byte.
    head: usize,
    len: usize,
    /// Replication offset just past the newest byte.
    end: u64,
}

static RING: Mutex<Ring> = Mutex::new(Ring {
    data: Vec::new(),
    head: 0,
    len: 0,
    end: 0,
});

/// Wakes the connections streaming to replicas: carries the end offset.
fn end_tx() -> &'static watch::Sender<u64> {
    static TX: OnceLock<watch::Sender<u64>> = OnceLock::new();
    TX.get_or_init(|| watch::channel(0).0)
}

fn lock() -> std::sync::MutexGuard<'static, Ring> {
    RING.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn set_size(n: usize) {
    SIZE.store(n.max(16 * 1024), Ordering::Relaxed);
}

pub fn size() -> usize {
    SIZE.load(Ordering::Relaxed)
}

/// Whether shards append their logs here (from the first replica on, like Redis, for good).
#[inline]
pub fn active() -> bool {
    ACTIVE.load(Ordering::Relaxed)
}

pub fn activate() {
    let mut r = lock();
    if r.data.is_empty() {
        r.data = vec![0; size()];
    }
    ACTIVE.store(true, Ordering::Relaxed);
}

pub fn header(tag: u8, shard: usize, len: usize) -> [u8; HEADER] {
    let mut h = [0u8; HEADER];
    h[0] = tag;
    h[1..3].copy_from_slice(&(shard as u16).to_le_bytes());
    h[3..7].copy_from_slice(&(len as u32).to_le_bytes());
    h
}

/// Parse a frame header: tag, shard, payload length.
pub fn parse_header(b: &[u8]) -> (u8, usize, usize) {
    let shard = u16::from_le_bytes([b[1], b[2]]) as usize;
    let len = u32::from_le_bytes([b[3], b[4], b[5], b[6]]) as usize;
    (b[0], shard, len)
}

impl Ring {
    fn push(&mut self, mut b: &[u8]) {
        let cap = self.data.len();
        self.end += b.len() as u64;
        if b.len() >= cap {
            b = &b[b.len() - cap..];
            self.data.copy_from_slice(b);
            self.head = 0;
            self.len = cap;
            return;
        }
        let tail = (self.head + self.len) % cap;
        let first = b.len().min(cap - tail);
        self.data[tail..tail + first].copy_from_slice(&b[..first]);
        self.data[..b.len() - first].copy_from_slice(&b[first..]);
        if self.len + b.len() > cap {
            self.head = (self.head + self.len + b.len() - cap) % cap;
            self.len = cap;
        } else {
            self.len += b.len();
        }
    }

    fn start(&self) -> u64 {
        self.end - self.len as u64
    }
}

/// Append one frame of shard `shard`'s log.
pub fn append(shard: usize, payload: &[u8]) {
    if payload.is_empty() {
        return;
    }
    let end = {
        let mut r = lock();
        if r.data.is_empty() {
            return;
        }
        r.push(&header(TAG_FEED, shard, payload.len()));
        r.push(payload);
        r.end
    };
    end_tx().send_replace(end);
}

/// Offset just past the last frame (`master_repl_offset`).
pub fn end() -> u64 {
    lock().end
}

/// `(first offset still held, bytes held)`.
pub fn span() -> (u64, usize) {
    let r = lock();
    (r.start(), r.len)
}

/// Whether a replica can continue from `off` (partial resync).
pub fn contains(off: u64) -> bool {
    let r = lock();
    !r.data.is_empty() && off >= r.start() && off <= r.end
}

/// Up to `max` bytes from `from` on. `None`: `from` is not in the ring any more (or not yet).
pub fn read(from: u64, max: usize) -> Option<Vec<u8>> {
    let r = lock();
    if from < r.start() || from > r.end {
        return None;
    }
    let n = ((r.end - from) as usize).min(max);
    let cap = r.data.len();
    if n == 0 {
        return Some(Vec::new());
    }
    let at = (r.head + (from - r.start()) as usize) % cap;
    let first = n.min(cap - at);
    let mut v = Vec::with_capacity(n);
    v.extend_from_slice(&r.data[at..at + first]);
    v.extend_from_slice(&r.data[..n - first]);
    Some(v)
}

pub fn subscribe() -> watch::Receiver<u64> {
    end_tx().subscribe()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_wraps_and_drops_old_bytes() {
        let mut r = Ring {
            data: vec![0; 10],
            head: 0,
            len: 0,
            end: 0,
        };
        r.push(b"abcdef");
        assert_eq!((r.start(), r.end), (0, 6));
        r.push(b"ghijk");
        assert_eq!((r.start(), r.end), (1, 11));
        let bytes: Vec<u8> = (0..r.len).map(|i| r.data[(r.head + i) % 10]).collect();
        assert_eq!(bytes, b"bcdefghijk");
        r.push(b"0123456789abc");
        assert_eq!((r.start(), r.end), (14, 24));
        let bytes: Vec<u8> = (0..r.len).map(|i| r.data[(r.head + i) % 10]).collect();
        assert_eq!(bytes, b"3456789abc");
    }
}
