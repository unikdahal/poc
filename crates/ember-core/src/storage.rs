//! Storage abstraction for event logs. Paths are relative to the log
//! directory root and use `/` separators; a rolling log directory is
//! `eventlog_v2_<id>` and its files are `eventlog_v2_<id>/events_1_<id>`.
//!
//! The local implementation lives here so `ember-core` stays dependency-light;
//! object stores (S3, GCS, Azure, HDFS) are implemented in `ember-ingest`.

use std::io::{self, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::time::UNIX_EPOCH;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// path relative to the store root, without a trailing `/`
    pub path: String,
    pub is_dir: bool,
    pub len: u64,
    pub mtime_ms: i64,
}

impl Entry {
    pub fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(&self.path)
    }
}

/// A scan may return rolling log children with the root entries when the
/// object store can enumerate an entire prefix in a single paginated pass.
#[derive(Default)]
pub struct LogListing {
    pub roots: Vec<Entry>,
    pub rolling: std::collections::HashMap<String, Vec<Entry>>,
}

pub trait LogStore: Send + Sync {
    fn list_logs(&self) -> io::Result<LogListing> {
        Ok(LogListing { roots: self.list("")?, ..Default::default() })
    }

    /// Direct children of `dir` ("" for the root).
    fn list(&self, dir: &str) -> io::Result<Vec<Entry>>;
    fn stat(&self, path: &str) -> io::Result<Entry>;
    /// Stream the object starting at byte `offset`.
    fn open_at(&self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>>;
    /// [`Self::open_at`] for an object whose size the caller knows from a
    /// listing: an object store then reads exactly up to `size`, in bounded
    /// ranges, without asking for it first.
    fn open_sized(&self, path: &str, offset: u64, size: u64) -> io::Result<Box<dyn Read + Send>> {
        let _ = size;
        self.open_at(path, offset)
    }
    /// Human readable root, as configured (for the UI).
    fn display(&self) -> String;
    /// Local file-system path, if the store is local (used for zip streaming).
    fn local_path(&self, _path: &str) -> Option<PathBuf> {
        None
    }
    /// Remove a log file, or a rolling log directory and its contents
    /// (only the event-log cleaner deletes anything).
    fn delete(&self, path: &str, _is_dir: bool) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::Unsupported, format!("cannot delete {path}: the store is read-only")))
    }
}

pub fn join(dir: &str, name: &str) -> String {
    if dir.is_empty() { name.to_string() } else { format!("{dir}/{name}") }
}

// ------------------------------------------------------------- local disk

pub struct FsStore {
    root: PathBuf,
    display: String,
}

impl FsStore {
    pub fn new(root: impl Into<PathBuf>, display: impl Into<String>) -> FsStore {
        FsStore { root: root.into(), display: display.into() }
    }

    fn abs(&self, path: &str) -> PathBuf {
        if path.is_empty() { self.root.clone() } else { self.root.join(path) }
    }
}

fn entry_from(path: String, md: &std::fs::Metadata) -> Entry {
    let mtime_ms = md
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    Entry { path, is_dir: md.is_dir(), len: if md.is_dir() { 0 } else { md.len() }, mtime_ms }
}

impl LogStore for FsStore {
    fn list(&self, dir: &str) -> io::Result<Vec<Entry>> {
        let mut out = vec![];
        for e in std::fs::read_dir(self.abs(dir))?.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            // follow symlinks like Hadoop's local FS does
            let Ok(md) = std::fs::metadata(e.path()) else { continue };
            out.push(entry_from(join(dir, &name), &md));
        }
        Ok(out)
    }

    fn stat(&self, path: &str) -> io::Result<Entry> {
        let md = std::fs::metadata(self.abs(path))?;
        Ok(entry_from(path.to_string(), &md))
    }

    fn open_at(&self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let mut f = std::fs::File::open(self.abs(path))?;
        if offset > 0 {
            f.seek(SeekFrom::Start(offset))?;
        }
        Ok(Box::new(f))
    }

    fn display(&self) -> String {
        self.display.clone()
    }

    fn local_path(&self, path: &str) -> Option<PathBuf> {
        Some(self.abs(path))
    }

    fn delete(&self, path: &str, is_dir: bool) -> io::Result<()> {
        if path.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "refusing to delete the log directory itself"));
        }
        if is_dir { std::fs::remove_dir_all(self.abs(path)) } else { std::fs::remove_file(self.abs(path)) }
    }
}
