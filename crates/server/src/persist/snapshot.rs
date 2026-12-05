//! Snapshot (SAVE): own binary format, not compatible with RDB.
//!
//! Layout (all integers little-endian, lengths are `u32`):
//!
//! ```text
//! "RUDISSNP" u32 version(=1)
//! record*   : tag u8, db u32, [expire_at u64 if tag & 0x80], key (len+bytes), value
//! 0xFF      : EOF marker
//! crc32 u32 : IEEE CRC-32 of every byte before it (header .. EOF marker)
//! ```
//!
//! Every record carries its own database index (instead of a separate "select db" marker) so
//! `serialize_entry` is stateless and stage 10 can reuse it for streamed snapshots.
//! Type tags (low 7 bits): 1 string, 2 list, 3 hash, 4 set of ints (`IntSet`), 5 set
//! (`HashSet`), 6 zset. Values: string = bytes; list/set = count + items; hash = count +
//! (field, value)*; intset = count + i64*; zset = count + (member, f64 bits u64)*.
//! "bytes" = u32 length + data. The set representation is kept so a round trip is exact.
//!
//! Writing goes through `atomic_write`: temp file, `sync_all`, `rename`, fsync of the directory.
//!
//! Stage 10: BGSAVE and BGREWRITEAOF write the same format, one file per shard, from blocks of
//! records streamed by the shards (`PartWriter`); `dbfilename` then holds a manifest naming
//! the parts (`persist::manifest`). `read_any` loads either form.

use crate::db::{Db, Entry, NUM_DBS, SetRepr, Value};
use bytes::Bytes;
use ds::{IntSet, ZSet};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

const MAGIC: &[u8; 8] = b"RUDISSNP";
const VERSION: u32 = 1;
const OP_EOF: u8 = 0xFF;
const TTL_BIT: u8 = 0x80;

const T_STR: u8 = 1;
const T_LIST: u8 = 2;
const T_HASH: u8 = 3;
const T_INTSET: u8 = 4;
const T_SET: u8 = 5;
const T_ZSET: u8 = 6;

pub const DEFAULT_DBFILENAME: &str = "rudis.snap";

/// Where SAVE writes and startup loads from.
#[derive(Debug, Clone)]
pub struct SnapshotConfig {
    pub dir: PathBuf,
    pub dbfilename: String,
}

impl SnapshotConfig {
    pub fn path(&self) -> PathBuf {
        self.dir.join(&self.dbfilename)
    }
}

impl Default for SnapshotConfig {
    fn default() -> Self {
        SnapshotConfig {
            dir: PathBuf::from("."),
            dbfilename: DEFAULT_DBFILENAME.to_string(),
        }
    }
}

static CONFIG: OnceLock<SnapshotConfig> = OnceLock::new();

/// Set once at startup (before the event loop runs).
pub fn set_config(c: SnapshotConfig) {
    let _ = CONFIG.set(c);
}

pub fn config() -> SnapshotConfig {
    CONFIG.get().cloned().unwrap_or_default()
}

// ---------------------------------------------------------------- CRC-32

fn crc_table() -> &'static [u32; 256] {
    static T: OnceLock<[u32; 256]> = OnceLock::new();
    T.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, slot) in t.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
            }
            *slot = c;
        }
        t
    })
}

/// Incremental CRC-32 (IEEE).
#[derive(Clone, Copy)]
struct Crc(u32);

impl Crc {
    fn new() -> Self {
        Crc(!0)
    }
    fn update(&mut self, data: &[u8]) {
        let t = crc_table();
        for &b in data {
            self.0 = t[((self.0 ^ b as u32) & 0xFF) as usize] ^ (self.0 >> 8);
        }
    }
    fn finish(self) -> u32 {
        !self.0
    }
}

struct CrcWriter<W> {
    inner: W,
    crc: Crc,
}

impl<W: Write> Write for CrcWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.crc.update(&buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

struct CrcReader<R> {
    inner: R,
    crc: Crc,
}

impl<R: Read> Read for CrcReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.crc.update(&buf[..n]);
        Ok(n)
    }
}

// ---------------------------------------------------------------- encoding

fn put_u32(w: &mut impl Write, v: usize) -> io::Result<()> {
    let v = u32::try_from(v)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "length exceeds u32"))?;
    w.write_all(&v.to_le_bytes())
}

fn put_bytes(w: &mut impl Write, b: &[u8]) -> io::Result<()> {
    put_u32(w, b.len())?;
    w.write_all(b)
}

pub fn write_header(w: &mut impl Write) -> io::Result<()> {
    w.write_all(MAGIC)?;
    w.write_all(&VERSION.to_le_bytes())
}

/// Write one record. Reusable for any `Write` (stage 10 streams entries through it).
pub fn serialize_entry(w: &mut impl Write, db_idx: usize, key: &[u8], e: &Entry) -> io::Result<()> {
    let tag = match &e.value {
        Value::Str(_) => T_STR,
        Value::List(_) => T_LIST,
        Value::Hash(_) => T_HASH,
        Value::Set(SetRepr::Int(_)) => T_INTSET,
        Value::Set(SetRepr::Hash(_)) => T_SET,
        Value::ZSet(_) => T_ZSET,
    };
    let tag = if e.expire_at.is_some() {
        tag | TTL_BIT
    } else {
        tag
    };
    w.write_all(&[tag])?;
    put_u32(w, db_idx)?;
    if let Some(t) = e.expire_at {
        w.write_all(&t.to_le_bytes())?;
    }
    put_bytes(w, key)?;
    match &e.value {
        Value::Str(s) => put_bytes(w, s)?,
        Value::List(l) => {
            put_u32(w, l.len())?;
            for x in l {
                put_bytes(w, x)?;
            }
        }
        Value::Hash(h) => {
            put_u32(w, h.len())?;
            for (k, v) in h {
                put_bytes(w, k)?;
                put_bytes(w, v)?;
            }
        }
        Value::Set(SetRepr::Int(s)) => {
            put_u32(w, s.len())?;
            for v in s.iter() {
                w.write_all(&v.to_le_bytes())?;
            }
        }
        Value::Set(SetRepr::Hash(s)) => {
            put_u32(w, s.len())?;
            for m in s {
                put_bytes(w, m)?;
            }
        }
        Value::ZSet(z) => {
            put_u32(w, z.len())?;
            for (m, score) in z.iter() {
                put_bytes(w, m)?;
                w.write_all(&score.to_bits().to_le_bytes())?;
            }
        }
    }
    Ok(())
}

/// Footer: EOF marker; the caller (`write_snapshot`) appends the CRC.
pub fn write_eof(w: &mut impl Write) -> io::Result<()> {
    w.write_all(&[OP_EOF])
}

/// Write a whole snapshot of the live entries of `dbs` (index in the slice = db number).
pub fn write_snapshot(w: impl Write, dbs: &[&Db]) -> io::Result<()> {
    let mut cw = CrcWriter {
        inner: w,
        crc: Crc::new(),
    };
    write_header(&mut cw)?;
    for (i, db) in dbs.iter().enumerate() {
        for (k, e) in db.live_entries() {
            serialize_entry(&mut cw, i, k, e)?;
        }
    }
    write_eof(&mut cw)?;
    let crc = cw.crc.finish();
    cw.inner.write_all(&crc.to_le_bytes())?;
    cw.inner.flush()
}

/// The records of every live entry of `dbs` (index = db number), without header or footer:
/// one shard's part of a snapshot. `write_parts` assembles the parts into a file.
pub fn serialize_dbs(dbs: &[Db]) -> Vec<u8> {
    let mut buf = Vec::new();
    for (i, db) in dbs.iter().enumerate() {
        for (k, e) in db.live_entries() {
            serialize_entry(&mut buf, i, k, e).expect("writing to a Vec cannot fail");
        }
    }
    buf
}

/// A whole snapshot from per-shard record blocks (`serialize_dbs`).
pub fn write_parts(w: impl Write, parts: &[Vec<u8>]) -> io::Result<()> {
    let mut cw = CrcWriter {
        inner: w,
        crc: Crc::new(),
    };
    write_header(&mut cw)?;
    for p in parts {
        cw.write_all(p)?;
    }
    write_eof(&mut cw)?;
    let crc = cw.crc.finish();
    cw.inner.write_all(&crc.to_le_bytes())?;
    cw.inner.flush()
}

/// Atomically replace `path`: temp file in the same directory, `sync_all`, `rename`, then
/// fsync of the directory. A reader sees either the old or the new file, never a mix.
pub fn atomic_write(
    path: &Path,
    f: impl FnOnce(&mut BufWriter<File>) -> io::Result<()>,
) -> io::Result<()> {
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    let mut tmp_name = path.file_name().unwrap_or_default().to_os_string();
    tmp_name.push(format!(".tmp-{}", std::process::id()));
    let tmp = dir.join(tmp_name);
    let res = (|| {
        let mut w = BufWriter::new(File::create(&tmp)?);
        f(&mut w)?;
        w.flush()?;
        w.get_ref().sync_all()?;
        drop(w);
        std::fs::rename(&tmp, path)?;
        File::open(dir)?.sync_all()
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

/// A snapshot file written from blocks of records as they arrive (stage 10 writer thread).
/// `finish` completes it (EOF marker, CRC, `sync_all`); the caller makes it visible (a
/// manifest names it) only after that.
pub struct PartWriter {
    w: CrcWriter<BufWriter<File>>,
    bytes: u64,
}

impl PartWriter {
    pub fn create(path: &Path) -> io::Result<PartWriter> {
        let mut w = CrcWriter {
            inner: BufWriter::with_capacity(256 * 1024, File::create(path)?),
            crc: Crc::new(),
        };
        write_header(&mut w)?;
        Ok(PartWriter { w, bytes: 12 })
    }

    /// Append serialized records (`serialize_entry` output).
    pub fn write(&mut self, records: &[u8]) -> io::Result<()> {
        self.bytes += records.len() as u64;
        self.w.write_all(records)
    }

    /// Returns the file size.
    pub fn finish(mut self) -> io::Result<u64> {
        write_eof(&mut self.w)?;
        let crc = self.w.crc.finish();
        self.w.inner.write_all(&crc.to_le_bytes())?;
        self.w.inner.flush()?;
        self.w.inner.get_ref().sync_all()?;
        Ok(self.bytes + 5)
    }
}

/// Read what `path` (the `dbfilename`) names: a snapshot file (SAVE), or a manifest listing one
/// snapshot file per shard (BGSAVE); every file is verified. `Ok(None)`: no such file.
pub fn read_any(path: &Path) -> Result<Option<Vec<Record>>, String> {
    let head = match File::open(path) {
        Ok(mut f) => {
            let mut b = Vec::new();
            (&mut f)
                .take(super::manifest::SNAP_MAGIC.len() as u64)
                .read_to_end(&mut b)
                .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            b
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("cannot open {}: {e}", path.display())),
    };
    if head != super::manifest::SNAP_MAGIC.as_bytes() {
        return read_file(path).map(Some);
    }
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let dir = path.parent().unwrap_or(Path::new("."));
    let mut all = Vec::new();
    for p in super::manifest::parse_snapshot_manifest(path, &text)? {
        all.extend(read_file(&dir.join(p))?);
    }
    Ok(Some(all))
}

/// SAVE: synchronous snapshot of `dbs` to `path` (expired keys are skipped).
pub fn save(path: &Path, dbs: &[&Db]) -> io::Result<()> {
    atomic_write(path, |w| write_snapshot(w, dbs))
}

// ---------------------------------------------------------------- decoding

fn bad(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn get_u8(r: &mut impl Read) -> io::Result<u8> {
    let mut b = [0u8; 1];
    r.read_exact(&mut b)?;
    Ok(b[0])
}

fn get_u32(r: &mut impl Read) -> io::Result<u32> {
    let mut b = [0u8; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_le_bytes(b))
}

fn get_u64(r: &mut impl Read) -> io::Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}

/// Length-prefixed bytes. Reads through `take` so a corrupt huge length cannot allocate
/// more than the file actually holds.
fn get_bytes(r: &mut impl Read) -> io::Result<Vec<u8>> {
    let len = get_u32(r)? as u64;
    let mut v = Vec::new();
    r.take(len).read_to_end(&mut v)?;
    if v.len() as u64 != len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(v)
}

fn get_bb(r: &mut impl Read) -> io::Result<Bytes> {
    get_bytes(r).map(Bytes::from)
}

pub fn read_header(r: &mut impl Read) -> io::Result<()> {
    let mut m = [0u8; 8];
    r.read_exact(&mut m)?;
    if &m != MAGIC {
        return Err(bad("not a rudis snapshot (bad magic)"));
    }
    let v = get_u32(r)?;
    if v != VERSION {
        return Err(bad(format!("unsupported snapshot version {v}")));
    }
    Ok(())
}

/// A decoded record: db index, key, entry.
pub type Record = (usize, Bytes, Entry);

/// Read one record; `Ok(None)` at the EOF marker (the CRC is not consumed).
pub fn deserialize_entry(r: &mut impl Read) -> io::Result<Option<Record>> {
    let tag = get_u8(r)?;
    if tag == OP_EOF {
        return Ok(None);
    }
    let db = get_u32(r)? as usize;
    if db >= NUM_DBS {
        return Err(bad(format!("db index {db} out of range")));
    }
    let expire_at = if tag & TTL_BIT != 0 {
        Some(get_u64(r)?)
    } else {
        None
    };
    let key = get_bb(r)?;
    let value = match tag & !TTL_BIT {
        T_STR => Value::Str(get_bytes(r)?),
        T_LIST => {
            let n = get_u32(r)?;
            let mut l = VecDeque::new();
            for _ in 0..n {
                l.push_back(get_bb(r)?);
            }
            Value::List(l)
        }
        T_HASH => {
            let n = get_u32(r)?;
            let mut h = HashMap::new();
            for _ in 0..n {
                let k = get_bb(r)?;
                h.insert(k, get_bb(r)?);
            }
            Value::Hash(h)
        }
        T_INTSET => {
            let n = get_u32(r)?;
            let mut s = IntSet::new();
            for _ in 0..n {
                s.insert(get_u64(r)? as i64);
            }
            Value::Set(SetRepr::Int(s))
        }
        T_SET => {
            let n = get_u32(r)?;
            let mut s = HashSet::new();
            for _ in 0..n {
                s.insert(get_bb(r)?);
            }
            Value::Set(SetRepr::Hash(s))
        }
        T_ZSET => {
            let n = get_u32(r)?;
            let mut z = ZSet::new();
            for _ in 0..n {
                let m = get_bb(r)?;
                z.insert_or_update(m, f64::from_bits(get_u64(r)?));
            }
            Value::ZSet(z)
        }
        t => return Err(bad(format!("unknown type tag {t}"))),
    };
    Ok(Some((
        db,
        key,
        Entry {
            value,
            expire_at,
            lru: 0,
            converted: false,
            version: 0,
        },
    )))
}

/// Read a whole snapshot, calling `f` for each record; verifies the CRC and that the file
/// ends right after it. Records already passed to `f` must be discarded on `Err`.
pub fn read_snapshot(r: impl Read, mut f: impl FnMut(Record)) -> io::Result<()> {
    let mut cr = CrcReader {
        inner: r,
        crc: Crc::new(),
    };
    read_header(&mut cr)?;
    while let Some(rec) = deserialize_entry(&mut cr)? {
        f(rec);
    }
    let expect = cr.crc.finish();
    let mut tail = [0u8; 4];
    cr.inner.read_exact(&mut tail)?;
    if u32::from_le_bytes(tail) != expect {
        return Err(bad("checksum mismatch"));
    }
    let mut extra = [0u8; 1];
    if cr.inner.read(&mut extra)? != 0 {
        return Err(bad("trailing data after checksum"));
    }
    Ok(())
}

/// Read and verify the whole file. Errors are phrased for the user.
pub fn read_file(path: &Path) -> Result<Vec<Record>, String> {
    let file = File::open(path).map_err(|e| format!("cannot open {}: {e}", path.display()))?;
    let mut recs = Vec::new();
    read_snapshot(io::BufReader::new(file), |r| recs.push(r)).map_err(|e| {
        let why = if e.kind() == io::ErrorKind::UnexpectedEof {
            "file is truncated".to_string()
        } else {
            e.to_string()
        };
        format!("snapshot {} is corrupt: {why}", path.display())
    })?;
    Ok(recs)
}

/// Load `path` into `dbs` (appended to whatever they hold). Records are buffered so a corrupt
/// file leaves `dbs` untouched. Returns the number of keys.
#[cfg(test)]
pub fn load(path: &Path, dbs: &mut [Db]) -> Result<usize, String> {
    let recs = read_file(path)?;
    let n = recs.len();
    for (i, k, e) in recs {
        dbs[i].insert(&k, e.value, e.expire_at);
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        fn bytes(&mut self) -> Vec<u8> {
            let n = self.below(20) as usize;
            (0..n).map(|_| self.next() as u8).collect()
        }
    }

    fn random_value(r: &mut Rng) -> Value {
        match r.below(6) {
            0 => Value::Str(r.bytes()),
            1 => Value::List((0..r.below(10)).map(|_| Bytes::from(r.bytes())).collect()),
            2 => Value::Hash(
                (0..r.below(10))
                    .map(|_| (Bytes::from(r.bytes()), Bytes::from(r.bytes())))
                    .collect(),
            ),
            3 => {
                let mut s = IntSet::new();
                for _ in 0..r.below(20) {
                    s.insert(r.next() as i64 >> r.below(60));
                }
                Value::Set(SetRepr::Int(s))
            }
            4 => Value::Set(SetRepr::Hash(
                (0..r.below(10)).map(|_| Bytes::from(r.bytes())).collect(),
            )),
            _ => {
                let mut z = ZSet::new();
                for _ in 0..r.below(10) {
                    let score = match r.below(5) {
                        0 => f64::INFINITY,
                        1 => f64::NEG_INFINITY,
                        _ => (r.next() as i64 as f64) / 1000.0,
                    };
                    z.insert_or_update(Bytes::from(r.bytes()), score);
                }
                Value::ZSet(z)
            }
        }
    }

    fn random_dbs(seed: u64) -> Vec<Db> {
        let mut r = Rng(seed);
        let mut dbs: Vec<Db> = (0..NUM_DBS).map(|_| Db::new()).collect();
        for _ in 0..300 {
            let db = r.below(NUM_DBS as u64) as usize;
            let key = r.bytes();
            let v = random_value(&mut r);
            let ttl = (r.below(3) == 0).then(|| r.below(1 << 40));
            dbs[db].insert(&key, v, ttl);
        }
        dbs
    }

    fn encode(dbs: &[Db]) -> Vec<u8> {
        let refs: Vec<&Db> = dbs.iter().collect();
        let mut buf = Vec::new();
        write_snapshot(&mut buf, &refs).unwrap();
        buf
    }

    fn dump(db: &Db) -> Vec<(Bytes, Value, Option<u64>)> {
        let mut v: Vec<_> = db
            .all_entries()
            .map(|(k, e)| (k.clone(), e.value.clone(), e.expire_at))
            .collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }

    fn decode(buf: &[u8]) -> io::Result<Vec<Db>> {
        let mut dbs: Vec<Db> = (0..NUM_DBS).map(|_| Db::new()).collect();
        read_snapshot(buf, |(i, k, e)| dbs[i].insert(&k, e.value, e.expire_at))?;
        Ok(dbs)
    }

    #[test]
    fn crc_known_value() {
        let mut c = Crc::new();
        c.update(b"123456789");
        assert_eq!(c.finish(), 0xCBF4_3926);
    }

    #[test]
    fn round_trip_random() {
        for seed in 1..=20u64 {
            let dbs = random_dbs(seed * 0x9E37_79B9);
            let back = decode(&encode(&dbs)).unwrap();
            for i in 0..NUM_DBS {
                assert_eq!(dump(&dbs[i]), dump(&back[i]), "seed {seed} db {i}");
                assert_eq!(dbs[i].len(), back[i].len());
            }
        }
    }

    #[test]
    fn expired_keys_are_skipped() {
        let mut db = Db::new();
        db.set_now(100);
        db.insert(b"old", Value::Str(b"x".to_vec()), Some(50));
        db.insert(b"new", Value::Str(b"y".to_vec()), Some(500));
        let back = decode(&encode(&[db])).unwrap();
        assert_eq!(back[0].len(), 1);
    }

    #[test]
    fn corrupt_checksum_and_body_rejected() {
        let buf = encode(&random_dbs(7));
        let mut c = buf.clone();
        let n = c.len();
        c[n - 1] ^= 1;
        assert!(decode(&c).is_err());
        let mut c = buf.clone();
        c[buf.len() / 2] ^= 0x40;
        assert!(decode(&c).is_err());
        let mut c = buf.clone();
        c[0] = b'X';
        assert!(decode(&c).is_err());
        let mut c = buf;
        c.push(0);
        assert!(decode(&c).is_err());
    }

    #[test]
    fn truncated_rejected() {
        let buf = encode(&random_dbs(9));
        for cut in [0, 5, 12, buf.len() / 2, buf.len() - 4, buf.len() - 1] {
            assert!(decode(&buf[..cut]).is_err(), "cut {cut}");
        }
    }

    #[test]
    fn save_and_load_file() {
        let dir = std::env::temp_dir().join(format!("rudis-snap-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.snap");
        let dbs = random_dbs(3);
        let refs: Vec<&Db> = dbs.iter().collect();
        save(&path, &refs).unwrap();
        let mut back: Vec<Db> = (0..NUM_DBS).map(|_| Db::new()).collect();
        let n = load(&path, &mut back).unwrap();
        assert_eq!(n, dbs.iter().map(Db::len).sum::<usize>());
        for i in 0..NUM_DBS {
            assert_eq!(dump(&dbs[i]), dump(&back[i]));
        }
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.truncate(bytes.len() - 2);
        std::fs::write(&path, bytes).unwrap();
        assert!(load(&path, &mut back).unwrap_err().contains("truncated"));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
