//! Replay snapshots: the finished `AppStore` of a completed application,
//! serialised so a restart (or an LRU eviction) does not replay the log again.
//!
//! A snapshot is valid only for the exact log it came from and the exact
//! status configuration (retention limits change what the store holds), so
//! both are part of its key.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use ember_core::config::StatusConfig;
use ember_core::status::store::AppStore;

/// Bump when the store layout changes. A new format also re-indexes every
/// application (catalog, warehouse, statements), and old snapshots become
/// orphans that the data-directory clean-up removes.
const FORMAT: u32 = 2;

pub struct Snapshots {
    dir: PathBuf,
}

pub fn key(log_path: &str, fingerprint: &(u64, i64, Option<u64>), conf: &StatusConfig) -> String {
    let id = format!("{FORMAT}|{log_path}|{fingerprint:?}|{conf:?}|{}", env!("CARGO_PKG_VERSION"));
    format!("{:016x}", xxhash_rust::xxh3::xxh3_64(id.as_bytes()))
}

impl Snapshots {
    pub fn new(dir: impl Into<PathBuf>) -> anyhow::Result<Snapshots> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        Ok(Snapshots { dir })
    }

    fn path(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{key}.snap.zst"))
    }

    pub fn exists(&self, key: &str) -> bool {
        self.path(key).exists()
    }

    pub fn save(&self, key: &str, store: &AppStore) -> anyhow::Result<u64> {
        let tmp = self.dir.join(format!(".{key}.tmp"));
        {
            let f = std::fs::File::create(&tmp)?;
            let mut z = zstd::Encoder::new(std::io::BufWriter::new(f), 3)?;
            rmp_serde::encode::write(&mut z, store)?;
            z.finish()?.flush()?;
        }
        let dst = self.path(key);
        std::fs::rename(&tmp, &dst)?;
        Ok(std::fs::metadata(&dst)?.len())
    }

    pub fn load(&self, key: &str) -> Option<AppStore> {
        let p = self.path(key);
        let f = std::fs::File::open(&p).ok()?;
        // the modification time marks use, for the disk quota's LRU order
        let _ = f.set_modified(std::time::SystemTime::now());
        match decode(f) {
            Ok(s) => Some(s),
            Err(e) => {
                tracing::warn!("discarding unreadable snapshot {}: {e}", p.display());
                let _ = std::fs::remove_file(&p);
                None
            }
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Deletes snapshots no listed attempt uses (its log is gone, or it was
    /// written by another format or configuration) and leftovers of
    /// interrupted saves, then the least recently used ones while the
    /// directory is over `max_bytes`. Snapshots are a cache: a deleted one
    /// is rebuilt from the log when needed. Returns (files, bytes) deleted.
    pub fn gc(&self, keep: &std::collections::HashSet<String>, max_bytes: u64) -> (usize, u64) {
        let mut live: Vec<(std::time::SystemTime, u64, PathBuf)> = vec![];
        let (mut n, mut freed) = (0usize, 0u64);
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        let Ok(rd) = std::fs::read_dir(&self.dir) else { return (0, 0) };
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            let Ok(md) = e.metadata() else { continue };
            let mtime = md.modified().unwrap_or(std::time::UNIX_EPOCH);
            let wanted = name.strip_suffix(".snap.zst").is_some_and(|k| keep.contains(k));
            let stale_tmp = name.starts_with('.') && name.ends_with(".tmp") && mtime < old;
            if wanted {
                live.push((mtime, md.len(), e.path()));
            } else if (stale_tmp || name.ends_with(".snap.zst")) && std::fs::remove_file(e.path()).is_ok() {
                n += 1;
                freed += md.len();
            }
        }
        let mut total: u64 = live.iter().map(|x| x.1).sum();
        live.sort();
        for (_, len, p) in live {
            if total <= max_bytes {
                break;
            }
            if std::fs::remove_file(&p).is_ok() {
                total -= len;
                n += 1;
                freed += len;
            }
        }
        (n, freed)
    }
}

fn decode(r: impl Read) -> anyhow::Result<AppStore> {
    let z = zstd::Decoder::new(r)?;
    Ok(rmp_serde::decode::from_read(std::io::BufReader::new(z))?)
}

#[cfg(test)]
mod gc_tests {
    use super::*;

    #[test]
    fn gc_drops_orphans_then_least_recently_used() {
        let dir = std::env::temp_dir().join(format!("ember-snap-gc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let s = Snapshots::new(&dir).unwrap();
        for (k, age) in [("old", 300u64), ("new", 10), ("orphan", 5)] {
            let p = s.path(k);
            std::fs::write(&p, vec![0u8; 1000]).unwrap();
            let f = std::fs::File::options().write(true).open(&p).unwrap();
            f.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(age)).unwrap();
        }
        let keep: std::collections::HashSet<String> = ["old", "new"].iter().map(|x| x.to_string()).collect();
        // the orphan goes; both kept snapshots fit
        assert_eq!(s.gc(&keep, 10_000), (1, 1000));
        // over quota: the least recently used goes first
        assert_eq!(s.gc(&keep, 1500), (1, 1000));
        assert!(s.exists("new") && !s.exists("old"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
