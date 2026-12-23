//! Event log discovery and reading (port of `EventLogFileReader` and the
//! listing / replay parts of `FsHistoryProvider`), over any [`LogStore`].

pub mod codec;
pub mod parallel;
pub mod tail;

use std::io::{self, BufRead, BufReader, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::events::{self, Event};
use crate::status::listener::AppStatusListener;
use crate::status::model::{ApplicationAttemptInfo, ApplicationInfo};
use crate::status::store::AppStore;
use crate::storage::{Entry, LogStore};

// Codecs tolerate truncated Spark streams, but an exhausted S3 retry
// must never turn a partially downloaded store into a committed index.
struct CheckedRead {
    input: Box<dyn Read + Send>,
    failed: Arc<AtomicBool>,
    remaining: u64,
}

impl Read for CheckedRead {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let result = self.input.read(buf);
        match &result {
            Ok(0) if !buf.is_empty() && self.remaining > 0 => self.failed.store(true, Ordering::Relaxed),
            Ok(n) => self.remaining = self.remaining.saturating_sub(*n as u64),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => self.failed.store(true, Ordering::Relaxed),
        }
        result
    }
}

/// `String::from_utf8_lossy`, checking valid text (all of it, in practice)
/// with the faster validator first.
fn text(b: &[u8]) -> std::borrow::Cow<'_, str> {
    match std::str::from_utf8(b) {
        Ok(s) => s.into(),
        Err(_) => String::from_utf8_lossy(b),
    }
}

pub const IN_PROGRESS: &str = ".inprogress";
pub const COMPACTED: &str = ".compact";

#[derive(Debug, Clone)]
pub struct LogFile {
    pub path: String,
    pub len: u64,
    pub mtime_ms: i64,
}

impl LogFile {
    pub fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(&self.path)
    }
}

impl From<&Entry> for LogFile {
    fn from(e: &Entry) -> Self {
        LogFile { path: e.path.clone(), len: e.len, mtime_ms: e.mtime_ms }
    }
}

/// `EventLogFileWriter.codecName`, limited to the codecs Spark ships. Spark
/// takes whatever follows the last dot, so a renamed log such as
/// `app-2026.12.10-001` names a codec "10-001" and cannot be opened; here
/// any other extension means an uncompressed log.
pub fn codec_name(name: &str) -> Option<String> {
    let n = name.strip_suffix(COMPACTED).unwrap_or(name);
    let n = n.strip_suffix(IN_PROGRESS).unwrap_or(n);
    let (_, ext) = n.split_once('.')?;
    let ext = ext.rsplit('.').next()?;
    matches!(ext, "lz4" | "lzf" | "snappy" | "zstd").then(|| ext.to_string())
}

#[derive(Debug, Clone)]
pub enum LogKind {
    Single { root: LogFile },
    Rolling { root: String, event_files: Vec<LogFile>, app_status: String, all_files: Vec<String> },
}

#[derive(Clone)]
pub struct EventLogReader {
    pub store: Arc<dyn LogStore>,
    pub kind: LogKind,
}

impl std::fmt::Debug for EventLogReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.kind.fmt(f)
    }
}

fn rolling_index(name: &str) -> Option<u64> {
    name.strip_prefix("events_")?.split('_').next()?.parse().ok()
}

fn base_name(p: &str) -> &str {
    p.rsplit('/').next().unwrap_or(p)
}

impl EventLogReader {
    /// `EventLogFileReader.apply(fs, status)` for an entry already listed.
    pub fn from_entry(store: Arc<dyn LogStore>, e: &Entry) -> Option<EventLogReader> {
        let name = e.name().to_string();
        if !e.is_dir {
            if name.starts_with('.') {
                return None;
            }
            return Some(EventLogReader { store, kind: LogKind::Single { root: LogFile::from(e) } });
        }
        if !name.starts_with("eventlog_v2_") {
            return None;
        }
        let files = store.list(&e.path).ok()?;
        Self::from_rolling(store, e, &files)
    }

    pub fn from_rolling(store: Arc<dyn LogStore>, e: &Entry, files: &[Entry]) -> Option<EventLogReader> {
        let mut events = vec![];
        let mut status = None;
        let mut all = vec![];
        for c in files {
            if c.is_dir {
                continue;
            }
            let n = c.name();
            all.push(c.path.clone());
            if n.starts_with("events_") {
                events.push(LogFile::from(c));
            } else if n.starts_with("appstatus_") {
                status = Some(c.path.clone());
            }
        }
        let status = status?;
        if events.is_empty() {
            return None;
        }
        events.sort_by(|a, b| {
            let key = |f: &LogFile| {
                let n = f.name();
                let mut idx = rolling_index(n).unwrap_or(0) as f64;
                if n.ends_with(COMPACTED) {
                    idx += 0.1;
                }
                idx
            };
            key(a).partial_cmp(&key(b)).unwrap()
        });
        // drop everything before the last compacted file
        if let Some(last_compact) = events.iter().rposition(|f| f.path.ends_with(COMPACTED)) {
            events.drain(..last_compact);
        }
        all.sort();
        Some(EventLogReader {
            store,
            kind: LogKind::Rolling { root: e.path.clone(), event_files: events, app_status: status, all_files: all },
        })
    }

    pub fn open(store: Arc<dyn LogStore>, path: &str) -> Option<EventLogReader> {
        let e = store.stat(path).ok()?;
        Self::from_entry(store, &e)
    }

    pub fn root_path(&self) -> &str {
        match &self.kind {
            LogKind::Single { root } => &root.path,
            LogKind::Rolling { root, .. } => root,
        }
    }

    pub fn root_name(&self) -> String {
        base_name(self.root_path()).to_string()
    }

    pub fn completed(&self) -> bool {
        match &self.kind {
            LogKind::Single { root } => {
                let n = root.name();
                !n.strip_suffix(COMPACTED).unwrap_or(n).ends_with(IN_PROGRESS)
            }
            LogKind::Rolling { app_status, .. } => !app_status.ends_with(IN_PROGRESS),
        }
    }

    pub fn modification_time(&self) -> i64 {
        match &self.kind {
            LogKind::Single { root } => root.mtime_ms,
            LogKind::Rolling { event_files, .. } => event_files.last().map(|f| f.mtime_ms).unwrap_or(0),
        }
    }

    pub fn file_size_for_last_index(&self) -> u64 {
        match &self.kind {
            LogKind::Single { root } => root.len,
            LogKind::Rolling { event_files, .. } => event_files.last().map(|f| f.len).unwrap_or(0),
        }
    }

    pub fn last_index(&self) -> Option<u64> {
        match &self.kind {
            LogKind::Single { .. } => None,
            LogKind::Rolling { event_files, .. } => event_files.last().and_then(|f| rolling_index(f.name())),
        }
    }

    pub fn total_size(&self) -> u64 {
        match &self.kind {
            LogKind::Single { root } => root.len,
            LogKind::Rolling { event_files, .. } => event_files.iter().map(|f| f.len).sum(),
        }
    }

    pub fn event_files(&self) -> Vec<LogFile> {
        match &self.kind {
            LogKind::Single { root } => vec![root.clone()],
            LogKind::Rolling { event_files, .. } => event_files.clone(),
        }
    }

    /// Files to put into the `/logs` zip download, with their entry names.
    pub fn zip_entries(&self) -> Vec<(String, Option<String>)> {
        match &self.kind {
            LogKind::Single { root } => vec![(self.root_name(), Some(root.path.clone()))],
            LogKind::Rolling { all_files, .. } => {
                let dir = format!("{}/", self.root_name());
                let mut v = vec![(dir.clone(), None)];
                for f in all_files {
                    v.push((format!("{dir}{}", base_name(f)), Some(f.clone())));
                }
                v
            }
        }
    }

    /// Identity used to detect changes of an in-progress log.
    pub fn fingerprint(&self) -> (u64, i64, Option<u64>) {
        (self.file_size_for_last_index(), self.modification_time(), self.last_index())
    }

    pub fn open_decoded(&self, f: &LogFile) -> std::io::Result<Box<dyn Read + Send>> {
        codec::open(codec_name(f.name()).as_deref(), self.store.open_sized(&f.path, 0, f.len)?)
    }

    /// Calls `f` for every line of the (decompressed) event log files.
    /// Returning false from `f` stops early.
    pub fn for_each_line(&self, files: &[LogFile], f: impl FnMut(&str) -> bool) -> std::io::Result<()> {
        self.lines_with_budget(files, u64::MAX, f)
    }

    fn lines_with_budget(&self, files: &[LogFile], remaining: u64, mut f: impl FnMut(&str) -> bool) -> std::io::Result<()> {
        self.read_lines(files, remaining, u64::MAX, |line| line.is_none_or(&mut f))
    }

    /// For selective inspection only. An oversized record is skipped to the
    /// next newline and reported as None. Full replays never skip large records.
    pub fn bounded_lines(&self, max_bytes: u64, f: impl FnMut(Option<&str>) -> bool) -> std::io::Result<()> {
        self.read_lines(&self.event_files(), u64::MAX, max_bytes, f)
    }

    fn read_lines(&self, files: &[LogFile], mut remaining: u64, max_bytes: u64, mut f: impl FnMut(Option<&str>) -> bool) -> std::io::Result<()> {
        let mut buf = Vec::with_capacity(8192);
        for file in files {
            if remaining == 0 {
                break;
            }
            let failed = Arc::new(AtomicBool::new(false));
            let source = CheckedRead {
                input: self.store.open_sized(&file.path, 0, file.len)?,
                failed: failed.clone(), remaining: file.len,
            };
            let decoder = codec::open(codec_name(file.name()).as_deref(), Box::new(source))?;
            let mut r = BufReader::with_capacity(64 << 10, decoder.take(remaining));
            loop {
                buf.clear();
                let mut n = if max_bytes == u64::MAX {
                    r.read_until(b'\n', &mut buf)?
                } else {
                    r.by_ref().take(max_bytes + 1).read_until(b'\n', &mut buf)?
                };
                let oversized = n as u64 > max_bytes;
                if oversized && !buf.ends_with(b"\n") {
                    n += r.skip_until(b'\n')?;
                }
                if failed.load(Ordering::Relaxed) {
                    return Err(io::Error::other(format!("incomplete object read for {}", file.path)));
                }
                if n == 0 {
                    break;
                }
                remaining -= n as u64;
                if oversized {
                    if !f(None) { return Ok(()); }
                    continue;
                }
                let line = text(&buf);
                let line = line.trim_end_matches(['\n', '\r']);
                if line.is_empty() {
                    continue;
                }
                if !f(Some(line)) {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------- listing

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AttemptListing {
    pub info: ApplicationAttemptInfo,
    pub log_path: String,
    pub file_size: u64,
    pub last_index: Option<u64>,
    pub fingerprint: (u64, i64, Option<u64>),
    /// The log has its final name (no `.inprogress`), so it will not grow,
    /// whether or not it ends with `SparkListenerApplicationEnd`: a driver
    /// that was killed leaves a final log without one. Spark lists such an
    /// attempt as incomplete forever, and so does `/api/v1`; Ember treats it
    /// as finished internally (no live tail, snapshot, indexed).
    pub final_log: bool,
    /// The end time and completion come from the log's end event. `false`:
    /// the listing did not read far enough to find it (a compressed log, or
    /// a final log whose last chunk lacks it), so they are taken from the
    /// file's name and modification time until the log is replayed.
    #[serde(default = "yes")]
    pub end_known: bool,
}

fn yes() -> bool {
    true
}

impl AttemptListing {
    /// Its log will not change: completed, or ended without an end event.
    pub fn finished(&self) -> bool {
        self.info.completed || self.final_log
    }

    /// Ended without `SparkListenerApplicationEnd` (a crashed driver).
    pub fn ended_without_end_event(&self) -> bool {
        self.final_log && !self.info.completed
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AppListing {
    pub id: String,
    pub name: String,
    pub attempts: Vec<AttemptListing>,
}

impl AppListing {
    pub fn to_info(&self) -> ApplicationInfo {
        ApplicationInfo { id: self.id.clone(), name: self.name.clone(), attempts: self.attempts.iter().map(|a| a.info.clone()).collect() }
    }
    pub fn end_time(&self) -> i64 {
        self.attempts.first().map(|a| a.info.end_time).unwrap_or(-1)
    }
}

const PREFIXES: [&str; 4] = [
    "{\"Event\":\"SparkListenerApplicationStart\"",
    "{\"Event\":\"SparkListenerApplicationEnd\"",
    "{\"Event\":\"SparkListenerLogStart\"",
    "{\"Event\":\"SparkListenerEnvironmentUpdate\"",
];

struct ListingState {
    id: Option<String>,
    name: String,
    attempt_id: Option<String>,
    start: i64,
    end: i64,
    last_updated: i64,
    duration: i64,
    user: String,
    completed: bool,
    version: String,
    got_env: bool,
}

impl ListingState {
    fn apply(&mut self, line: &str, now: i64, mtime: i64) {
        if !PREFIXES.iter().any(|p| line.starts_with(p)) {
            return;
        }
        let Ok(ev) = events::parse_event(line) else { return };
        match ev {
            Event::ApplicationStart { name, id, time, user, attempt_id, .. } => {
                self.id = id;
                self.name = name;
                self.attempt_id = attempt_id;
                self.start = time;
                self.last_updated = now;
                self.user = user;
            }
            Event::ApplicationEnd { time } => {
                self.end = time;
                self.last_updated = mtime;
                self.duration = time - self.start;
                self.completed = true;
            }
            Event::LogStart { version } => self.version = version,
            Event::EnvironmentUpdate { .. } => self.got_env = true,
            _ => {}
        }
    }
}

/// `doMergeApplicationListing`: read just enough of the log to build its
/// listing entry (app start/env update from the head, app end from the tail).
/// With `lazy`, listing never reads a whole log: its head (to the environment
/// event) and, for an uncompressed final log, its last `end_chunk` bytes,
/// whatever its size. Spark also decodes the whole of a compressed log and
/// re-parses a log whose last chunk lacks the end event. A compressed final
/// log is listed as completed at its modification time (`end_known: false`)
/// until it is replayed or indexed, which fills in the end event's values.
pub fn read_listing(reader: &EventLogReader, end_chunk: u64, fast_in_progress: bool, lazy: bool) -> Option<(String, String, AttemptListing)> {
    read_listing_checked(reader, end_chunk, fast_in_progress, lazy).ok().flatten()
}

/// Keep a transient I/O failure distinct from a successfully read non-log.
/// Only the latter can be cached until its fingerprint changes.
pub fn read_listing_checked(reader: &EventLogReader, end_chunk: u64, fast_in_progress: bool, lazy: bool)
    -> io::Result<Option<(String, String, AttemptListing)>>
{
    let now = crate::util::now_ms();
    let mtime = reader.modification_time();
    let mut st = ListingState {
        id: None,
        name: String::new(),
        attempt_id: None,
        start: -1,
        end: -1,
        last_updated: -1,
        duration: 0,
        user: String::new(),
        completed: false,
        version: String::new(),
        got_env: false,
    };
    let completed_file = reader.completed();
    let files = reader.event_files();
    let should_halt = (!completed_file && fast_in_progress) || end_chunk > 0;
    // A missing EnvironmentUpdate must not turn discovery into a full
    // replay. Large individual lines are bounded by the decoded byte cap.
    let budget = if lazy && should_halt { 4 << 20 } else { u64::MAX };
    reader.lines_with_budget(&files, budget, |line| {
        st.apply(line, now, mtime);
        !(should_halt && st.id.is_some() && st.got_env)
    })?;
    let look_for_end = should_halt && (completed_file || !fast_in_progress);
    let mut end_known = true;
    if look_for_end && st.id.is_some() && !st.completed {
        let mut whole_last = false;
        let last = files.last();
        if lazy && last.is_some_and(|f| codec_name(f.name()).is_some()) {
            // a compressed log cannot be read from an offset: its end comes
            // from the file's name and modification time until it is replayed
            end_known = false;
        } else if let Some(last) = last {
            whole_last = scan_tail(reader, last, end_chunk, |line| st.apply(line, now, mtime))?;
        }
        // the end event is the log's last line: not in the last chunk means
        // the driver died without one. Spark re-parses the whole log to be
        // sure; lazily, the last chunk is taken as the answer.
        if !st.completed && end_known && !(lazy && !whole_last) {
            // end event not in the tail chunk: re-parse the log, as Spark does,
            // except a last file the tail scan already read whole (a
            // compressed one is decoded from its start anyway)
            let rest = if whole_last { &files[..files.len() - 1] } else { &files[..] };
            if !rest.is_empty() {
                reader.for_each_line(rest, |line| {
                    st.apply(line, now, mtime);
                    true
                })?;
            }
        }
    }
    let Some(id) = st.id else { return Ok(None) };
    if !end_known && completed_file && !st.completed {
        // the usual case: a final log does end with the end event
        st.completed = true;
        st.end = mtime;
        st.last_updated = mtime;
        st.duration = if st.start >= 0 { (mtime - st.start).max(0) } else { 0 };
    }
    let listing = AttemptListing {
        info: ApplicationAttemptInfo {
            attempt_id: st.attempt_id,
            start_time: st.start,
            end_time: st.end,
            last_updated: st.last_updated,
            duration: st.duration,
            spark_user: st.user,
            completed: st.completed,
            app_spark_version: st.version,
        },
        log_path: reader.root_path().to_string(),
        file_size: reader.file_size_for_last_index(),
        last_index: reader.last_index(),
        fingerprint: reader.fingerprint(),
        final_log: completed_file,
        end_known: end_known || !completed_file,
    };
    Ok(Some((id, st.name, listing)))
}

/// Read only the lines in the last `chunk` bytes. Uncompressed files are
/// read from an offset; compressed ones are streamed (cheap in Rust).
/// Applies the last `chunk` bytes of `f` (a compressed file: all of it).
/// Returns whether the whole file was applied.
fn scan_tail(reader: &EventLogReader, f: &LogFile, chunk: u64, mut apply: impl FnMut(&str)) -> io::Result<bool> {
    if codec_name(f.name()).is_some() {
        reader.for_each_line(std::slice::from_ref(f), |line| {
            apply(line);
            true
        })?;
        return Ok(true);
    }
    let target = f.len.saturating_sub(chunk);
    let file = reader.store.open_sized(&f.path, target, f.len)?;
    let mut r = BufReader::new(file);
    // A range can start in the middle of a UTF-8 code point.
    if target > 0 {
        r.skip_until(b'\n')?;
    }
    let mut line = Vec::new();
    while r.read_until(b'\n', &mut line)? > 0 {
        apply(text(&line).trim_end());
        line.clear();
    }
    Ok(target == 0)
}

// ----------------------------------------------------------------- replay

pub struct ReplayStats {
    pub events: u64,
    pub bytes: u64,
    pub millis: u128,
}

/// `FsHistoryProvider.rebuildAppStore`: replay every event through the status
/// listeners and return the resulting store.
pub fn replay(reader: &EventLogReader, conf: crate::config::StatusConfig, last_updated: i64) -> (AppStore, ReplayStats) {
    let start = std::time::Instant::now();
    let mut listener = AppStatusListener::new(conf, Some(last_updated));
    let files = reader.event_files();
    let mut n = 0u64;
    let mut bytes = 0u64;
    let _ = reader.for_each_line(&files, |line| {
        bytes += line.len() as u64 + 1;
        if let Ok(ev) = events::parse_event(line) {
            listener.on_event(&ev);
            n += 1;
        }
        true
    });
    let store = listener.finish();
    (store, ReplayStats { events: n, bytes, millis: start.elapsed().as_millis() })
}

#[cfg(test)]
mod codec_name_tests {
    use super::codec_name;

    #[test]
    fn known_codecs_only() {
        assert_eq!(codec_name("app-1.zstd").as_deref(), Some("zstd"));
        assert_eq!(codec_name("events_3_app-1.lz4.inprogress").as_deref(), Some("lz4"));
        assert_eq!(codec_name("app-1_1.snappy.compact").as_deref(), Some("snappy"));
        assert_eq!(codec_name("app-1"), None);
        assert_eq!(codec_name("app-2026.12.10-001"), None, "dots in the name are not a codec");
        assert_eq!(codec_name("app-2026.12.10-001.inprogress"), None);
    }
}

#[cfg(test)]
mod listing_tests {
    use std::io::Read;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::storage::{Entry, FsStore};

    /// Counts the bytes read through it.
    struct Counting {
        inner: FsStore,
        bytes: Arc<AtomicU64>,
        opens: Arc<AtomicU64>,
    }

    struct Count {
        r: Box<dyn Read + Send>,
        bytes: Arc<AtomicU64>,
    }

    impl Read for Count {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.r.read(buf)?;
            self.bytes.fetch_add(n as u64, Ordering::Relaxed);
            Ok(n)
        }
    }

    impl LogStore for Counting {
        fn list(&self, dir: &str) -> std::io::Result<Vec<Entry>> {
            self.inner.list(dir)
        }
        fn stat(&self, path: &str) -> std::io::Result<Entry> {
            self.inner.stat(path)
        }
        fn open_at(&self, path: &str, offset: u64) -> std::io::Result<Box<dyn Read + Send>> {
            self.opens.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(Count { r: self.inner.open_at(path, offset)?, bytes: self.bytes.clone() }))
        }
        fn display(&self) -> String {
            String::new()
        }
    }

    /// A compressed log without an end event (a killed driver) is decoded
    /// once by the tail scan, not a second time by the fallback pass.
    #[test]
    fn crashed_compressed_log_is_read_once() {
        let dir = std::env::temp_dir().join(format!("ember-listing-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let src = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures/app-fixture-skew")).unwrap();
        let cut: String = src.lines().filter(|l| !l.contains("SparkListenerApplicationEnd")).map(|l| format!("{l}\n")).collect();
        let z = zstd::stream::encode_all(cut.as_bytes(), 3).unwrap();
        std::fs::write(dir.join("app-crashed.zstd"), &z).unwrap();
        let (bytes, opens) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let store = Arc::new(Counting { inner: FsStore::new(&dir, ""), bytes: bytes.clone(), opens: opens.clone() });
        let reader = EventLogReader::open(store, "app-crashed.zstd").unwrap();
        bytes.store(0, Ordering::Relaxed);
        opens.store(0, Ordering::Relaxed);
        let (id, _, a) = read_listing(&reader, 1 << 20, true, false).unwrap();
        assert_eq!(id, "app-fixture-skew");
        assert!(!a.info.completed && a.final_log);
        // the head pass (up to the environment) and one full decode by the
        // tail scan; the fallback pass no longer decodes it again
        assert_eq!(opens.load(Ordering::Relaxed), 2);
        assert!(bytes.load(Ordering::Relaxed) <= 2 * z.len() as u64);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
