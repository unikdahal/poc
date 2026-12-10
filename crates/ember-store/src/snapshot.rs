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
}

fn decode(r: impl Read) -> anyhow::Result<AppStore> {
    let z = zstd::Decoder::new(r)?;
    Ok(rmp_serde::decode::from_read(std::io::BufReader::new(z))?)
}
