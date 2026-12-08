//! Event log discovery and reading (port of `EventLogFileReader` and the
//! listing / replay parts of `FsHistoryProvider`).

pub mod codec;

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use crate::events::{self, Event};
use crate::status::listener::AppStatusListener;
use crate::status::model::{ApplicationAttemptInfo, ApplicationInfo};
use crate::status::store::AppStore;

pub const IN_PROGRESS: &str = ".inprogress";
pub const COMPACTED: &str = ".compact";

#[derive(Debug, Clone)]
pub struct LogFile {
    pub path: PathBuf,
    pub len: u64,
    pub mtime_ms: i64,
}

fn stat(p: &Path) -> Option<LogFile> {
    let md = std::fs::metadata(p).ok()?;
    let mtime_ms = md.modified().ok()?.duration_since(UNIX_EPOCH).ok()?.as_millis() as i64;
    Some(LogFile { path: p.to_path_buf(), len: md.len(), mtime_ms })
}

/// `EventLogFileWriter.codecName`
pub fn codec_name(name: &str) -> Option<String> {
    let n = name.strip_suffix(COMPACTED).unwrap_or(name);
    let n = n.strip_suffix(IN_PROGRESS).unwrap_or(n);
    let mut parts = n.split('.');
    parts.next();
    parts.last().map(|s| s.to_string())
}

#[derive(Debug, Clone)]
pub enum EventLogReader {
    Single { root: LogFile },
    Rolling { root: PathBuf, event_files: Vec<LogFile>, app_status: PathBuf, all_files: Vec<PathBuf> },
}

fn rolling_index(name: &str) -> Option<u64> {
    name.strip_prefix("events_")?.split('_').next()?.parse().ok()
}

impl EventLogReader {
    /// `EventLogFileReader.apply(fs, status)`
    pub fn open(path: &Path) -> Option<EventLogReader> {
        let name = path.file_name()?.to_string_lossy().to_string();
        let md = std::fs::metadata(path).ok()?;
        if !md.is_dir() {
            if name.starts_with('.') {
                return None;
            }
            return Some(EventLogReader::Single { root: stat(path)? });
        }
        if !name.starts_with("eventlog_v2_") {
            return None;
        }
        let mut events = vec![];
        let mut status = None;
        let mut all = vec![];
        for e in std::fs::read_dir(path).ok()?.flatten() {
            let p = e.path();
            if !p.is_file() {
                continue;
            }
            let n = e.file_name().to_string_lossy().to_string();
            all.push(p.clone());
            if n.starts_with("events_") {
                if let Some(s) = stat(&p) {
                    events.push(s);
                }
            } else if n.starts_with("appstatus_") {
                status = Some(p);
            }
        }
        let status = status?;
        if events.is_empty() {
            return None;
        }
        events.sort_by(|a, b| {
            let key = |f: &LogFile| {
                let n = f.path.file_name().unwrap().to_string_lossy().to_string();
                let mut idx = rolling_index(&n).unwrap_or(0) as f64;
                if n.ends_with(COMPACTED) {
                    idx += 0.1;
                }
                idx
            };
            key(a).partial_cmp(&key(b)).unwrap()
        });
        // drop everything before the last compacted file
        if let Some(last_compact) = events.iter().rposition(|f| f.path.to_string_lossy().ends_with(COMPACTED)) {
            events.drain(..last_compact);
        }
        all.sort();
        Some(EventLogReader::Rolling { root: path.to_path_buf(), event_files: events, app_status: status, all_files: all })
    }

    pub fn root_path(&self) -> &Path {
        match self {
            EventLogReader::Single { root } => &root.path,
            EventLogReader::Rolling { root, .. } => root,
        }
    }

    pub fn root_name(&self) -> String {
        self.root_path().file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default()
    }

    pub fn completed(&self) -> bool {
        match self {
            EventLogReader::Single { root } => {
                let n = root.path.file_name().unwrap().to_string_lossy().to_string();
                !n.strip_suffix(COMPACTED).unwrap_or(&n).ends_with(IN_PROGRESS)
            }
            EventLogReader::Rolling { app_status, .. } => !app_status.to_string_lossy().ends_with(IN_PROGRESS),
        }
    }

    pub fn modification_time(&self) -> i64 {
        match self {
            EventLogReader::Single { root } => root.mtime_ms,
            EventLogReader::Rolling { event_files, .. } => event_files.last().map(|f| f.mtime_ms).unwrap_or(0),
        }
    }

    pub fn file_size_for_last_index(&self) -> u64 {
        match self {
            EventLogReader::Single { root } => root.len,
            EventLogReader::Rolling { event_files, .. } => event_files.last().map(|f| f.len).unwrap_or(0),
        }
    }

    pub fn last_index(&self) -> Option<u64> {
        match self {
            EventLogReader::Single { .. } => None,
            EventLogReader::Rolling { event_files, .. } => {
                event_files.last().and_then(|f| rolling_index(&f.path.file_name().unwrap().to_string_lossy()))
            }
        }
    }

    pub fn total_size(&self) -> u64 {
        match self {
            EventLogReader::Single { root } => root.len,
            EventLogReader::Rolling { event_files, .. } => event_files.iter().map(|f| f.len).sum(),
        }
    }

    pub fn event_files(&self) -> Vec<LogFile> {
        match self {
            EventLogReader::Single { root } => vec![root.clone()],
            EventLogReader::Rolling { event_files, .. } => event_files.clone(),
        }
    }

    /// Files to put into the `/logs` zip download, with their entry names.
    pub fn zip_entries(&self) -> Vec<(String, Option<PathBuf>)> {
        match self {
            EventLogReader::Single { root } => vec![(self.root_name(), Some(root.path.clone()))],
            EventLogReader::Rolling { all_files, .. } => {
                let dir = format!("{}/", self.root_name());
                let mut v = vec![(dir.clone(), None)];
                for f in all_files {
                    v.push((format!("{dir}{}", f.file_name().unwrap().to_string_lossy()), Some(f.clone())));
                }
                v
            }
        }
    }

    /// Identity used to detect changes of an in-progress log.
    pub fn fingerprint(&self) -> (u64, i64, Option<u64>) {
        (self.file_size_for_last_index(), self.modification_time(), self.last_index())
    }
}

pub fn open_decoded(f: &LogFile) -> std::io::Result<Box<dyn Read + Send>> {
    let file = File::open(&f.path)?;
    let name = f.path.file_name().unwrap().to_string_lossy().to_string();
    codec::open(codec_name(&name).as_deref(), Box::new(file))
}

/// Calls `f` for every line of the (decompressed) event log files. Returning
/// false from `f` stops early.
pub fn for_each_line(files: &[LogFile], mut f: impl FnMut(&str) -> bool) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(64 * 1024);
    for file in files {
        let mut r = BufReader::with_capacity(4 << 20, open_decoded(file)?);
        loop {
            buf.clear();
            let n = match r.read_until(b'\n', &mut buf) {
                Ok(n) => n,
                Err(_) => break, // truncated compressed tail
            };
            if n == 0 {
                break;
            }
            let line = String::from_utf8_lossy(&buf);
            let line = line.trim_end_matches(['\n', '\r']);
            if line.is_empty() {
                continue;
            }
            if !f(line) {
                return Ok(());
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- listing

#[derive(Debug, Clone)]
pub struct AttemptListing {
    pub info: ApplicationAttemptInfo,
    pub log_path: PathBuf,
    pub file_size: u64,
    pub last_index: Option<u64>,
    pub fingerprint: (u64, i64, Option<u64>),
}

#[derive(Debug, Clone)]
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
pub fn read_listing(reader: &EventLogReader, end_chunk: u64, fast_in_progress: bool) -> Option<(String, String, AttemptListing)> {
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
    let _ = for_each_line(&files, |line| {
        st.apply(line, now, mtime);
        !(should_halt && st.id.is_some() && st.got_env)
    });
    let look_for_end = should_halt && (completed_file || !fast_in_progress);
    if look_for_end && st.id.is_some() && !st.completed {
        if let Some(last) = files.last() {
            scan_tail(last, end_chunk, |line| st.apply(line, now, mtime));
        }
        if !st.completed {
            // end event not in the tail chunk: re-parse the whole log
            let _ = for_each_line(&files, |line| {
                st.apply(line, now, mtime);
                true
            });
        }
    }
    let id = st.id?;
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
        log_path: reader.root_path().to_path_buf(),
        file_size: reader.file_size_for_last_index(),
        last_index: reader.last_index(),
        fingerprint: reader.fingerprint(),
    };
    Some((id, st.name, listing))
}

/// Read only the lines in the last `chunk` bytes. Uncompressed files are
/// seeked; compressed ones are streamed (cheap in Rust) and only lines that
/// begin with an interesting prefix are parsed.
fn scan_tail(f: &LogFile, chunk: u64, mut apply: impl FnMut(&str)) {
    let name = f.path.file_name().unwrap().to_string_lossy().to_string();
    if codec_name(&name).is_none() {
        if let Ok(mut file) = File::open(&f.path) {
            let target = f.len.saturating_sub(chunk);
            if file.seek(SeekFrom::Start(target)).is_ok() {
                let mut r = BufReader::new(file);
                let mut first = target > 0;
                let mut line = String::new();
                while r.read_line(&mut line).unwrap_or(0) > 0 {
                    if !first {
                        apply(line.trim_end());
                    }
                    first = false;
                    line.clear();
                }
            }
        }
    } else {
        let _ = for_each_line(std::slice::from_ref(f), |line| {
            apply(line);
            true
        });
    }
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
    let _ = for_each_line(&files, |line| {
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
