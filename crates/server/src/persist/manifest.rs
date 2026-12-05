//! Manifests: small text files that name the files making up the current state. A new set of
//! files is committed by atomically replacing the manifest (`atomic_write`), so a crash at any
//! point leaves either the old set or the new one, both complete (Redis 7 multi-part AOF works
//! the same way).
//!
//! AOF (`<appendfilename>.manifest`), one entry per shard; loading = base, then every incr file
//! in order:
//!
//! ```text
//! rudis-aof-manifest 1
//! shards 4
//! seq 7
//! base 0 appendonly.aof.7.0.base
//! incr 0 appendonly.aof.7.0.incr
//! ...
//! ```
//!
//! The base is a snapshot file (`persist::snapshot` format) of that shard; incr files are
//! RESP command logs. Snapshot (`<dbfilename>`): either a snapshot file itself (SAVE, stage 6
//! format) or a manifest listing one snapshot file per shard (BGSAVE):
//!
//! ```text
//! rudis-snapshot-manifest 1
//! part rudis.snap.1733300000000.0.part
//! ```

use super::snapshot::atomic_write;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const AOF_MAGIC: &str = "rudis-aof-manifest 1";
pub const SNAP_MAGIC: &str = "rudis-snapshot-manifest 1";

/// The files of one shard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShardFiles {
    pub base: Option<String>,
    /// Replayed in order after the base; the last one is the file being appended to.
    pub incrs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AofManifest {
    pub seq: u64,
    pub shards: Vec<ShardFiles>,
}

fn bad(path: &Path, msg: impl std::fmt::Display) -> String {
    format!("{}: bad manifest: {msg}", path.display())
}

impl AofManifest {
    pub fn path(dir: &Path, filename: &str) -> PathBuf {
        dir.join(format!("{filename}.manifest"))
    }

    pub fn parse(path: &Path, text: &str) -> Result<AofManifest, String> {
        let mut lines = text.lines();
        if lines.next() != Some(AOF_MAGIC) {
            return Err(bad(path, "unknown header"));
        }
        let mut n = None;
        let mut seq = None;
        let mut shards: Vec<ShardFiles> = Vec::new();
        for l in lines.filter(|l| !l.is_empty()) {
            let (word, rest) = l.split_once(' ').ok_or_else(|| bad(path, l))?;
            match word {
                "shards" => {
                    let v: usize = rest.parse().map_err(|_| bad(path, l))?;
                    if v == 0 || v > 1024 {
                        return Err(bad(path, l));
                    }
                    shards = vec![ShardFiles::default(); v];
                    n = Some(v);
                }
                "seq" => seq = Some(rest.parse().map_err(|_| bad(path, l))?),
                "base" | "incr" => {
                    let (i, name) = rest.split_once(' ').ok_or_else(|| bad(path, l))?;
                    let i: usize = i.parse().map_err(|_| bad(path, l))?;
                    if name.is_empty() || name.contains('/') {
                        return Err(bad(path, l));
                    }
                    let s = shards.get_mut(i).ok_or_else(|| bad(path, l))?;
                    if word == "base" {
                        s.base = Some(name.to_string());
                    } else {
                        s.incrs.push(name.to_string());
                    }
                }
                _ => return Err(bad(path, l)),
            }
        }
        let (Some(_), Some(seq)) = (n, seq) else {
            return Err(bad(path, "missing shards or seq"));
        };
        if shards.iter().any(|s| s.incrs.is_empty()) {
            return Err(bad(path, "a shard without an incr file"));
        }
        Ok(AofManifest { seq, shards })
    }

    /// `Ok(None)`: no manifest.
    pub fn load(path: &Path) -> Result<Option<AofManifest>, String> {
        match std::fs::read_to_string(path) {
            Ok(t) => Self::parse(path, &t).map(Some),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("cannot read {}: {e}", path.display())),
        }
    }

    pub fn encode(&self) -> String {
        let mut s = format!(
            "{AOF_MAGIC}\nshards {}\nseq {}\n",
            self.shards.len(),
            self.seq
        );
        for (i, f) in self.shards.iter().enumerate() {
            if let Some(b) = &f.base {
                s.push_str(&format!("base {i} {b}\n"));
            }
            for x in &f.incrs {
                s.push_str(&format!("incr {i} {x}\n"));
            }
        }
        s
    }

    /// Atomically replace the manifest at `path`.
    pub fn store(&self, path: &Path) -> io::Result<()> {
        let text = self.encode();
        atomic_write(path, |w| w.write_all(text.as_bytes()))
    }

    /// Every file named by the manifest.
    pub fn files(&self) -> Vec<String> {
        self.shards
            .iter()
            .flat_map(|s| s.base.iter().chain(s.incrs.iter()).cloned())
            .collect()
    }

    /// Names of the files of generation `seq` for shard `i`.
    pub fn base_name(filename: &str, seq: u64, i: usize) -> String {
        format!("{filename}.{seq}.{i}.base")
    }

    pub fn incr_name(filename: &str, seq: u64, i: usize) -> String {
        format!("{filename}.{seq}.{i}.incr")
    }

    /// Whether `name` looks like a file this manifest scheme creates for `filename`.
    pub fn is_ours(filename: &str, name: &str) -> bool {
        let Some(rest) = name.strip_prefix(&format!("{filename}.")) else {
            return false;
        };
        let mut parts = rest.split('.');
        matches!(
            (parts.next(), parts.next(), parts.next(), parts.next()),
            (Some(a), Some(b), Some("base" | "incr"), None)
                if a.parse::<u64>().is_ok() && b.parse::<usize>().is_ok()
        )
    }
}

/// Delete the files of `dir` that `is_ours` claims but `keep` does not list (left over by a
/// crash or a failed job). Errors are ignored.
pub fn remove_unlisted(dir: &Path, keep: &[String], is_ours: impl Fn(&str) -> bool) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if is_ours(&name) && !keep.contains(&name) {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

/// Snapshot parts written by BGSAVE: `<dbfilename>.<gen>.<i>.part`.
pub fn part_name(dbfilename: &str, gen_: u64, i: usize) -> String {
    format!("{dbfilename}.{gen_}.{i}.part")
}

pub fn is_part(dbfilename: &str, name: &str) -> bool {
    let Some(rest) = name.strip_prefix(&format!("{dbfilename}.")) else {
        return false;
    };
    let mut parts = rest.split('.');
    matches!(
        (parts.next(), parts.next(), parts.next(), parts.next()),
        (Some(a), Some(b), Some("part"), None)
            if a.parse::<u64>().is_ok() && b.parse::<usize>().is_ok()
    )
}

pub fn encode_snapshot_manifest(parts: &[String]) -> String {
    let mut s = format!("{SNAP_MAGIC}\n");
    for p in parts {
        s.push_str(&format!("part {p}\n"));
    }
    s
}

/// The part names of a snapshot manifest (`text` starts with `SNAP_MAGIC`).
pub fn parse_snapshot_manifest(path: &Path, text: &str) -> Result<Vec<String>, String> {
    let mut lines = text.lines();
    if lines.next() != Some(SNAP_MAGIC) {
        return Err(bad(path, "unknown header"));
    }
    lines
        .filter(|l| !l.is_empty())
        .map(|l| match l.split_once(' ') {
            Some(("part", name)) if !name.is_empty() && !name.contains('/') => Ok(name.to_string()),
            _ => Err(bad(path, l)),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aof_manifest_round_trip() {
        let m = AofManifest {
            seq: 3,
            shards: vec![
                ShardFiles {
                    base: Some(AofManifest::base_name("a.aof", 3, 0)),
                    incrs: vec!["a.aof.2.0.incr".into(), "a.aof.3.0.incr".into()],
                },
                ShardFiles {
                    base: None,
                    incrs: vec!["a.aof.1-of-2".into()],
                },
            ],
        };
        let p = Path::new("x");
        assert_eq!(AofManifest::parse(p, &m.encode()).unwrap(), m);
        assert!(AofManifest::parse(p, "rudis-aof-manifest 1\nshards 1\nseq 1\n").is_err());
        assert!(AofManifest::parse(p, "garbage").is_err());
        assert!(AofManifest::is_ours("a.aof", "a.aof.3.0.base"));
        assert!(AofManifest::is_ours("a.aof", "a.aof.12.3.incr"));
        assert!(!AofManifest::is_ours("a.aof", "a.aof.manifest"));
        assert!(!AofManifest::is_ours("a.aof", "a.aof.0-of-2"));
        assert!(is_part("r.snap", "r.snap.17.0.part"));
        assert!(!is_part("r.snap", "r.snap"));
        let parts = vec!["r.snap.1.0.part".to_string()];
        assert_eq!(
            parse_snapshot_manifest(p, &encode_snapshot_manifest(&parts)).unwrap(),
            parts
        );
    }
}
