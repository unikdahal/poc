//! Application listing and loaded-UI cache (port of `FsHistoryProvider` and
//! `ApplicationCache`), plus Ember's additions: replay snapshots, incremental
//! tailing of running applications, and background indexing.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};

use ember_core::config::{Conf, StatusConfig};
use ember_core::eventlog::{self, AppListing, AttemptListing, EventLogReader};
use ember_core::status::model::ApplicationInfo;
use ember_core::status::store::AppStore;
use ember_core::eventlog::tail::TailState;
use ember_core::storage::LogStore;

use crate::indexer::Indexer;

type Key = (String, Option<String>);

/// How a store was obtained (shown in logs and `/v2/status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Source {
    Replay,
    Snapshot,
    Tail,
}

pub struct LoadedApp {
    pub store: Arc<AppStore>,
    /// estimated heap size of `store`, for the cache's memory budget
    pub bytes: usize,
    /// the diagnosis of this store, computed on first request
    pub report: std::sync::OnceLock<serde_json::Value>,
    pub previous_run: std::sync::OnceLock<serde_json::Value>,
    pub source: Source,
    pub attempt: AttemptListing,
    pub app_id: String,
    pub app_name: String,
    pub replay_millis: u128,
    pub events: u64,
}

/// Held while an attempt's log is replayed. It remembers the last store for as
/// long as somebody uses it: a request that waited for the indexer's replay
/// of the same log takes that store instead of replaying the log again.
type LoadLock = Arc<Mutex<Option<(LogFingerprint, Weak<AppStore>)>>>;

/// A log that could not be replayed or indexed. It is tried again after 20 s,
/// 40 s, ... up to an hour, or as soon as the log changes, rather than being
/// replayed on every scan.
#[derive(Clone)]
struct Retry {
    fingerprint: LogFingerprint,
    failures: u32,
    next_ms: i64,
    error: String,
}

const MAX_RETRY_MS: i64 = 3_600_000;

/// Runs `f`; a panic becomes its message, so that one damaged log can't end
/// a background thread.
fn guarded<T>(f: impl FnOnce() -> T) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).map_err(|e| {
        e.downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| e.downcast_ref::<String>().cloned()).unwrap_or_else(|| "panic".into())
    })
}

/// (size for the last index, modification time, last rolling-file index)
type LogFingerprint = (u64, i64, Option<u64>);

#[derive(serde::Serialize, serde::Deserialize)]
struct LogEntry {
    fingerprint: LogFingerprint,
    #[serde(default)]
    finalized: Option<bool>,
    app_id: Option<String>,
    attempt_id: Option<String>,
}

/// The listing as saved in `<ember.data.dir>/listing.json`, so a restart
/// re-reads only the logs that changed (Spark: the listing database under
/// `spark.history.store.path`).
#[derive(serde::Serialize, serde::Deserialize)]
struct SavedListing {
    version: u32,
    log_dir: String,
    logs: Vec<(String, LogEntry)>,
    apps: Vec<AppListing>,
}

const LISTING_VERSION: u32 = 1;
/// a log's path, fingerprint and listing (`None`: not an application log)
type Listed = (String, LogFingerprint, Option<(String, String, AttemptListing)>);
/// logs parsed between two updates of the visible listing
const PUBLISH_EVERY: usize = 200;

pub struct HistoryProvider {
    pub conf: Conf,
    pub store: Arc<dyn LogStore>,
    status_conf: StatusConfig,
    apps: RwLock<HashMap<String, AppListing>>,
    logs: Mutex<HashMap<String, LogEntry>>,
    cache: Mutex<Vec<(Key, Arc<LoadedApp>)>>,
    /// per-key load locks so concurrent requests replay a log only once
    loading: Mutex<HashMap<Key, LoadLock>>,
    /// attempts whose indexing failed, and when to try again
    retries: Mutex<HashMap<Key, Retry>>,
    /// live listeners of running applications
    tails: Mutex<HashMap<Key, Arc<Mutex<TailState>>>>,
    tail_enabled: bool,
    max_tails: usize,
    pub index: Option<Arc<Indexer>>,
    queue: Mutex<VecDeque<(Key, Option<Weak<AppStore>>)>>,
    pub indexed_total: AtomicU64,
    known: Mutex<std::collections::HashSet<Key>>,
    last_retention: Mutex<i64>,
    /// when the event-log cleaner last ran
    last_clean: Mutex<i64>,
    pub index_failures: AtomicU64,
    pub listing_failures: AtomicU64,
    retained_apps: usize,
    replay_threads: usize,
    end_chunk: u64,
    fast_in_progress: bool,
    pub last_scan_ms: Mutex<i64>,
    /// When the running scan started (0: none running), and the error of the
    /// last scan that could not list the log directory: for /healthz, /readyz
    pub scan_started_ms: std::sync::atomic::AtomicI64,
    pub scans_done: AtomicU64,
    pub scan_error: Mutex<Option<String>>,
    /// memory budget of the UI cache (`ember.cache.maxMemoryMb`)
    cache_budget: usize,
    /// cold replays at once (`ember.replay.maxConcurrent`)
    replays: ember_core::util::Slots,
    /// running attempts: the log fingerprint of the last background refresh
    live_seen: Mutex<HashMap<Key, LogFingerprint>>,
    /// never read a whole log to list it (`ember.listing.lazy`)
    listing_lazy: bool,
    /// only logs modified within this window are listed (`ember.listing.maxAge`; 0: all)
    max_age_ms: i64,
    /// only attempts updated within this window are indexed in the background
    index_max_age_ms: i64,
    /// parallel log reads while listing (`ember.listing.threads`)
    listing_threads: usize,
    /// logs read per scan (`spark.history.fs.update.batchSize`)
    batch_size: usize,
    listing_file: Option<PathBuf>,
    listing_dirty: AtomicBool,
    last_persist: Mutex<i64>,
    /// the log directory has been listed once (or a saved listing loaded):
    /// the server is ready, applications appear as their logs are read
    pub listing_ready: AtomicBool,
    /// logs to read in the running scan, and read so far
    pub listing_total: AtomicUsize,
    pub listing_done: AtomicUsize,
    /// attempts somebody opened, and when: only those are followed live
    viewed: Mutex<HashMap<Key, i64>>,
    tail_idle_ms: i64,
    /// attempts dropped from the listing for age while their log still exists:
    /// their indexed data is kept
    aged: Mutex<HashSet<Key>>,
    /// logs left out of the listing for age (path, modification time): the
    /// cleaner still applies to them
    aged_logs: Mutex<Vec<(String, i64)>>,
    /// attempts known to be indexed at this fingerprint
    indexed_ok: Mutex<HashSet<(Key, LogFingerprint)>>,
    /// background work waits while the process uses more than this (bytes)
    high_water: Option<u64>,
}

impl HistoryProvider {
    pub fn new(conf: Conf, store: Arc<dyn LogStore>) -> Arc<Self> {
        Self::with_index(conf, store, None)
    }

    pub fn with_index(conf: Conf, store: Arc<dyn LogStore>, index: Option<Arc<Indexer>>) -> Arc<Self> {
        let end_chunk = conf
            .get("spark.history.fs.endEventReparseChunkSize")
            .and_then(ember_core::util::parse_bytes)
            .unwrap_or(1024 * 1024);
        let conf_for_budget = conf.clone();
        let mem_limit = memory_limit(&conf);
        // each cold replay already uses every parser thread, and holds one
        // application's state: in a small container, one at a time
        let default_replays = match mem_limit {
            Some(l) if l < (8 << 30) => 1,
            _ => (num_threads() / 2).max(1),
        };
        let replays = conf.get_usize("ember.replay.maxConcurrent", default_replays);
        let age = |k: &str, d: Duration| -> i64 {
            match conf.get(k).map(str::trim) {
                Some("0") | Some("") => 0,
                _ => conf.get_duration(k, d).as_millis() as i64,
            }
        };
        let max_age_ms = age("ember.listing.maxAge", Duration::from_secs(10 * 86_400));
        let index_max_age_ms = match conf.get("ember.index.maxAge") {
            Some(_) => age("ember.index.maxAge", Duration::ZERO),
            None => max_age_ms,
        };
        let data_dir = PathBuf::from(conf.get_or("ember.data.dir", "./ember-data"));
        // only where a data directory was given (the image sets one)
        let listing_file = (conf.get("ember.data.dir").is_some() && conf.get_bool("ember.listing.persist", true)).then(|| data_dir.join("listing.json"));
        let batch_size = match conf.get_usize("spark.history.fs.update.batchSize", usize::MAX) {
            0 => usize::MAX,
            n => n,
        };
        let me = Arc::new(HistoryProvider {
            status_conf: conf.status(),
            retained_apps: conf.get_usize("spark.history.retainedApplications", 50),
            replay_threads: conf.get_usize("ember.replay.threads", num_threads()),
            tail_enabled: conf.get_bool("ember.tail.enabled", true),
            max_tails: conf.get_usize("ember.tail.maxActive", usize::MAX).max(1),
            tails: Mutex::new(HashMap::new()),
            index,
            queue: Mutex::new(VecDeque::new()),
            indexed_total: AtomicU64::new(0),
            known: Mutex::new(Default::default()),
            last_retention: Mutex::new(0),
            last_clean: Mutex::new(0),
            index_failures: AtomicU64::new(0),
            listing_failures: AtomicU64::new(0),
            fast_in_progress: conf.get_bool("spark.history.fs.inProgressOptimization.enabled", true),
            end_chunk,
            conf,
            store,
            apps: RwLock::new(HashMap::new()),
            logs: Mutex::new(HashMap::new()),
            cache: Mutex::new(vec![]),
            loading: Mutex::new(HashMap::new()),
            retries: Mutex::new(HashMap::new()),
            last_scan_ms: Mutex::new(-1),
            scan_started_ms: Default::default(),
            scans_done: AtomicU64::new(0),
            scan_error: Mutex::new(None),
            cache_budget: cache_budget(&conf_for_budget),
            replays: ember_core::util::Slots::new(replays),
            live_seen: Mutex::new(HashMap::new()),
            listing_lazy: conf_for_budget.get_bool("ember.listing.lazy", true),
            max_age_ms,
            index_max_age_ms,
            listing_threads: conf_for_budget.get_usize("ember.listing.threads", 8).max(1),
            batch_size,
            listing_file,
            listing_dirty: AtomicBool::new(false),
            last_persist: Mutex::new(0),
            listing_ready: AtomicBool::new(false),
            listing_total: AtomicUsize::new(0),
            listing_done: AtomicUsize::new(0),
            viewed: Mutex::new(HashMap::new()),
            tail_idle_ms: conf_for_budget.get_duration("ember.tail.idleTimeout", Duration::from_secs(900)).as_millis() as i64,
            aged: Mutex::new(HashSet::new()),
            aged_logs: Mutex::new(vec![]),
            indexed_ok: Mutex::new(HashSet::new()),
            high_water: conf_for_budget
                .get("ember.memory.highWaterMb")
                .and_then(|v| v.trim().parse::<u64>().ok())
                .map(|mb| mb << 20)
                .or(mem_limit.map(|l| l / 10 * 6)),
        });
        me.restore();
        tracing::info!(
            "listing logs modified in the last {}; {} parser threads, {} cold replay(s) at once, UI cache {} MiB{}",
            if me.max_age_ms > 0 { ember_core::util::human_duration(me.max_age_ms) } else { "any time (ember.listing.maxAge=0)".into() },
            me.replay_threads,
            replays,
            me.cache_budget >> 20,
            me.high_water.map(|h| format!(", background work pauses above {} MiB", h >> 20)).unwrap_or_default()
        );
        me
    }

    /// Loads the listing saved by an earlier run, minus logs past the window.
    fn restore(&self) {
        let Some(path) = &self.listing_file else { return };
        let Ok(f) = std::fs::File::open(path) else { return };
        let t = std::time::Instant::now();
        let saved: SavedListing = match serde_json::from_reader(std::io::BufReader::new(f)) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!("ignoring saved listing {}: {e}", path.display());
                return;
            }
        };
        if saved.version != LISTING_VERSION || saved.log_dir != self.conf.log_directory() {
            return;
        }
        let cutoff = self.cutoff();
        let mut logs = self.logs.lock();
        let mut apps = self.apps.write();
        for (p, e) in saved.logs {
            if e.fingerprint.1 <= 0 || e.fingerprint.1 >= cutoff {
                logs.insert(p, e);
            }
        }
        for mut app in saved.apps {
            app.attempts.retain(|a| logs.contains_key(&a.log_path));
            if !app.attempts.is_empty() {
                apps.insert(app.id.clone(), app);
            }
        }
        let n = apps.len();
        drop(apps);
        drop(logs);
        if n > 0 {
            self.listing_ready.store(true, Ordering::Relaxed);
        }
        tracing::info!("restored {n} applications from {} in {} ms", path.display(), t.elapsed().as_millis());
    }

    /// Saves what changed since the last save, at shutdown.
    pub fn save_listing(&self) {
        self.persist(true);
    }

    /// Saves the listing: after the first scan, then at most once a minute.
    fn persist(&self, force: bool) {
        let Some(path) = &self.listing_file else { return };
        if !self.listing_dirty.load(Ordering::Relaxed) {
            return;
        }
        let now = ember_core::util::now_ms();
        {
            let mut last = self.last_persist.lock();
            if !force && now - *last < 60_000 {
                return;
            }
            *last = now;
        }
        self.listing_dirty.store(false, Ordering::Relaxed);
        let saved = {
            let logs = self.logs.lock();
            let apps = self.apps.read();
            SavedListing {
                version: LISTING_VERSION,
                log_dir: self.conf.log_directory(),
                logs: logs.iter().map(|(p, e)| (p.clone(), LogEntry { fingerprint: e.fingerprint, finalized: e.finalized, app_id: e.app_id.clone(), attempt_id: e.attempt_id.clone() })).collect(),
                apps: apps.values().cloned().collect(),
            }
        };
        let tmp = path.with_extension("json.tmp");
        let write = || -> std::io::Result<()> {
            if let Some(d) = path.parent() {
                std::fs::create_dir_all(d)?;
            }
            let mut w = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
            serde_json::to_writer(&mut w, &saved)?;
            std::io::Write::flush(&mut w)?;
            drop(w);
            std::fs::rename(&tmp, path)
        };
        if let Err(e) = write() {
            tracing::warn!("could not save the listing to {}: {e}", path.display());
            self.listing_dirty.store(true, Ordering::Relaxed);
        }
    }

    /// Logs modified before this are not listed.
    fn cutoff(&self) -> i64 {
        if self.max_age_ms > 0 { ember_core::util::now_ms() - self.max_age_ms } else { i64::MIN }
    }

    /// `checkForLogs`: pick up new and changed logs, drop deleted ones.
    pub fn scan(&self) {
        use std::sync::atomic::Ordering;
        self.scan_started_ms.store(ember_core::util::now_ms(), Ordering::Relaxed);
        if let Err(e) = guarded(|| {
            // before listing, so this scan already reflects what was deleted
            self.clean_logs();
            self.scan_inner();
        }) {
            tracing::error!("log scan failed: {e}");
            *self.scan_error.lock() = Some(format!("scan failed: {e}"));
        }
        self.scan_started_ms.store(0, Ordering::Relaxed);
        self.scans_done.fetch_add(1, Ordering::Relaxed);
    }

    /// `FsHistoryProvider.cleanLogs`, with `spark.history.fs.cleaner.enabled`:
    /// at most every `cleaner.interval` (1d), delete the logs of attempts not
    /// updated for `cleaner.maxAge` (7d) and of files that are not an
    /// application log and as old; then, while there are more than
    /// `cleaner.maxNum` logs, the finished attempts (completed, or whose log
    /// ended without an end event: Spark keeps those) of the applications with
    /// the oldest attempts. This is the only time Ember writes to the log
    /// directory. Indexed data (catalog, statements, warehouse) has its own
    /// retention and stays searchable.
    pub fn clean_logs(&self) {
        use std::sync::atomic::Ordering;
        if !self.conf.get_bool("spark.history.fs.cleaner.enabled", false) || self.scans_done.load(Ordering::Relaxed) == 0 {
            return;
        }
        let now = ember_core::util::now_ms();
        let interval = self.conf.get_duration("spark.history.fs.cleaner.interval", Duration::from_secs(86_400)).as_millis() as i64;
        {
            let mut last = self.last_clean.lock();
            if *last != 0 && now - *last < interval {
                return;
            }
            *last = now;
        }
        let max_time = now - self.conf.get_duration("spark.history.fs.cleaner.maxAge", Duration::from_secs(7 * 86_400)).as_millis() as i64;
        let max_num = self.conf.get_usize("spark.history.fs.cleaner.maxNum", i32::MAX as usize);
        let apps: Vec<AppListing> = self.apps.read().values().cloned().collect();
        let logs: Vec<(String, bool, i64)> = self.logs.lock().iter().map(|(p, e)| (p.clone(), e.app_id.is_some(), e.fingerprint.1)).collect();
        let mut deleted: std::collections::HashSet<String> = Default::default();
        let delete = |deleted: &mut std::collections::HashSet<String>, path: &str| -> bool {
            if deleted.contains(path) {
                return false;
            }
            let is_dir = self.store.stat(path).map(|e| e.is_dir).unwrap_or(false);
            match self.store.delete(path, is_dir) {
                Ok(()) => tracing::info!("cleaner: deleted {path}"),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    tracing::warn!("cleaner: could not delete {path}: {e}");
                    return false;
                }
            }
            deleted.insert(path.to_string());
            true
        };
        for app in &apps {
            for a in app.attempts.iter().filter(|a| a.info.last_updated < max_time) {
                delete(&mut deleted, &a.log_path);
            }
        }
        for (path, is_app, mtime) in &logs {
            if !is_app && *mtime < max_time {
                tracing::info!("cleaner: deleting {path}, which is not a readable application log");
                delete(&mut deleted, path);
            }
        }
        // logs past ember.listing.maxAge are not listed, but are still logs
        let mut aged = self.aged_logs.lock().clone();
        aged.sort_by_key(|(_, m)| *m);
        for (path, mtime) in &aged {
            if *mtime < max_time {
                delete(&mut deleted, path);
            }
        }
        let aged_left: Vec<&String> = aged.iter().map(|(p, _)| p).filter(|p| !deleted.contains(*p)).collect();
        let mut extra = aged_left.len();
        let left = (logs.len() + aged.len()).saturating_sub(deleted.len());
        if left > max_num {
            let mut count = left - max_num;
            tracing::info!("cleaner: deleting {count} old event logs to keep {max_num} in total");
            // the unlisted ones are the oldest
            for p in aged_left {
                if count == 0 {
                    break;
                }
                if delete(&mut deleted, p) {
                    count -= 1;
                    extra -= 1;
                }
            }
            let _ = extra;
            let mut by_age: Vec<&AppListing> = apps.iter().collect();
            by_age.sort_by_key(|a| a.attempts.iter().map(|t| t.info.last_updated).min().unwrap_or(i64::MAX));
            for app in by_age {
                if count == 0 {
                    break;
                }
                for a in app.attempts.iter().filter(|a| a.finished()) {
                    if delete(&mut deleted, &a.log_path) {
                        count = count.saturating_sub(1);
                    }
                }
            }
            if count > 0 {
                tracing::warn!("cleaner: could not get down to spark.history.fs.cleaner.maxNum={max_num} logs (the rest are running)");
            }
        }
    }

    fn scan_inner(&self) {
        let t0 = std::time::Instant::now();
        let listing = match self.store.list_logs() {
            Ok(e) => {
                *self.scan_error.lock() = None;
                e
            }
            Err(e) => {
                tracing::warn!("cannot list log directory {}: {e}", self.store.display());
                *self.scan_error.lock() = Some(e.to_string());
                return;
            }
        };
        let cutoff = self.cutoff();
        let entries = listing.roots;
        let listed_paths: HashSet<String> = entries.iter().map(|e| e.path.clone()).collect();
        // a plain log older than the window is skipped without any request; a
        // rolling directory needs a listing of its own to know its age
        let (entries, mut aged_logs): (Vec<_>, Vec<_>) = entries.into_iter().partition(|e| e.is_dir || e.mtime_ms <= 0 || e.mtime_ms >= cutoff);
        let mut aged_logs: Vec<(String, i64)> = aged_logs.drain(..).filter(|e| !e.name().starts_with('.')).map(|e| (e.path, e.mtime_ms)).collect();
        let dirs = entries.iter().filter(|e| e.is_dir).count();
        let readers: Vec<EventLogReader> = if !listing.rolling.is_empty() {
            entries.iter().filter_map(|e| match listing.rolling.get(&e.path) {
                Some(files) => EventLogReader::from_rolling(self.store.clone(), e, files),
                None => EventLogReader::from_entry(self.store.clone(), e),
            }).collect()
        } else if dirs == 0 {
            entries.iter().filter_map(|e| EventLogReader::from_entry(self.store.clone(), e)).collect()
        } else {
            let next = AtomicUsize::new(0);
            let out = Mutex::new(Vec::with_capacity(entries.len()));
            std::thread::scope(|s| {
                for _ in 0..self.listing_threads.min(dirs) {
                    s.spawn(|| loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some(e) = entries.get(i) else { break };
                        if let Some(r) = EventLogReader::from_entry(self.store.clone(), e) {
                            out.lock().push(r);
                        }
                    });
                }
            });
            out.into_inner()
        };
        drop(listing.rolling);
        drop(entries);
        let (mut readers, old): (Vec<EventLogReader>, Vec<EventLogReader>) = readers.into_iter().partition(|r| r.modification_time() <= 0 || r.modification_time() >= cutoff);
        aged_logs.extend(old.iter().map(|r| (r.root_path().to_string(), r.modification_time())));
        *self.aged_logs.lock() = aged_logs;
        // newest first, as Spark does: recent applications appear first
        readers.sort_by_key(|r| std::cmp::Reverse(r.modification_time()));
        let mut seen = HashSet::new();
        let mut changed = vec![];
        {
            let logs = self.logs.lock();
            for r in readers {
                let path = r.root_path().to_string();
                seen.insert(path.clone());
                match logs.get(&path) {
                    Some(e) if e.fingerprint == r.fingerprint()
                        && (r.last_index().is_none() || e.finalized == Some(r.completed())) => {}
                    _ => changed.push(r),
                }
            }
        }
        let first = !self.listing_ready.swap(true, Ordering::Relaxed);
        let deferred = changed.len().saturating_sub(self.batch_size);
        changed.truncate(self.batch_size);
        let total = changed.len();
        self.listing_total.store(total, Ordering::Relaxed);
        self.listing_done.store(0, Ordering::Relaxed);
        let loud = total >= PUBLISH_EVERY || first;
        if loud {
            tracing::info!(
                "listed {} in {} ms: {} logs in the window, {} to read{}",
                self.store.display(),
                t0.elapsed().as_millis(),
                seen.len(),
                total,
                if deferred > 0 { format!(" ({deferred} more next scan: spark.history.fs.update.batchSize)") } else { String::new() }
            );
        }
        // read in batches, publishing each so the UI fills in as it goes
        let mut last_log = std::time::Instant::now();
        let mut rest = changed.into_iter();
        while rest.len() > 0 {
            let batch = rest.by_ref().take(PUBLISH_EVERY).collect();
            let results = self.read_listings(batch);
            self.publish(results);
            let done = self.listing_done.load(Ordering::Relaxed);
            if loud && (last_log.elapsed() >= Duration::from_secs(5) || rest.len() == 0) {
                last_log = std::time::Instant::now();
                tracing::info!(
                    "listing: read {done}/{total} logs, {} applications, {:.0} s{}",
                    self.app_count(),
                    t0.elapsed().as_secs_f64(),
                    ember_core::util::rss_bytes().map(|b| format!(", rss {} MiB", b >> 20)).unwrap_or_default()
                );
            }
        }
        // logs that disappeared, or aged out of the window
        let mut logs = self.logs.lock();
        let mut apps = self.apps.write();
        let gone: Vec<String> = logs.keys().filter(|p| !seen.contains(*p)).cloned().collect();
        let mut aged = self.aged.lock();
        aged.clear();
        for p in gone {
            self.listing_dirty.store(true, Ordering::Relaxed);
            if let Some(e) = logs.remove(&p)
                && let Some(id) = e.app_id
            {
                if listed_paths.contains(&p) {
                    aged.insert((id.clone(), e.attempt_id.clone()));
                }
                if let Some(app) = apps.get_mut(&id) {
                    app.attempts.retain(|a| a.log_path != p);
                    if app.attempts.is_empty() {
                        apps.remove(&id);
                    }
                }
                self.cache.lock().retain(|(k, _)| !(k.0 == id && k.1 == e.attempt_id));
            }
        }
        drop(aged);
        drop(apps);
        drop(logs);
        *self.last_scan_ms.lock() = ember_core::util::now_ms();
        self.persist(first);
        self.after_scan();
    }

    /// `read_listing` for each log, on `ember.listing.threads` threads.
    fn read_listings(&self, batch: Vec<EventLogReader>) -> Vec<Listed> {
        let next = AtomicUsize::new(0);
        let out = Mutex::new(Vec::with_capacity(batch.len()));
        std::thread::scope(|s| {
            for _ in 0..self.listing_threads.min(batch.len()) {
                ember_core::util::deep_thread("ember-listing")
                    .spawn_scoped(s, || loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some(r) = batch.get(i) else { break };
                        let listed = guarded(|| eventlog::read_listing_checked(r, self.end_chunk, self.fast_in_progress, self.listing_lazy))
                            .unwrap_or_else(|e| {
                                tracing::error!("{} cannot be listed and is left out until it changes: {e}", r.root_path());
                                Ok(None)
                            });
                        match listed {
                            Ok(l) => out.lock().push((r.root_path().to_string(), r.fingerprint(), l)),
                            Err(e) => {
                                self.listing_failures.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!("could not list {}, retrying next scan: {e}", r.root_path());
                            }
                        }
                        self.listing_done.fetch_add(1, Ordering::Relaxed);
                    })
                    .expect("listing thread");
            }
        });
        out.into_inner()
    }

    fn publish(&self, results: Vec<Listed>) {
        let mut logs = self.logs.lock();
        let mut apps = self.apps.write();
        for (path, fp, listing) in results {
            self.listing_dirty.store(true, Ordering::Relaxed);
            match listing {
                Some((id, name, attempt)) => {
                    let attempt_id = attempt.info.attempt_id.clone();
                    let app = apps.entry(id.clone()).or_insert_with(|| AppListing { id: id.clone(), name: name.clone(), attempts: vec![] });
                    app.name = name;
                    app.attempts.retain(|a| a.info.attempt_id != attempt_id && a.log_path != path);
                    let finalized = Some(attempt.final_log);
                    app.attempts.push(attempt);
                    app.attempts.sort_by_key(|a| std::cmp::Reverse(a.info.start_time));
                    // invalidate the loaded UI for this attempt
                    self.cache.lock().retain(|(k, _)| !(k.0 == id && k.1 == attempt_id));
                    logs.insert(path, LogEntry { fingerprint: fp, finalized, app_id: Some(id.clone()), attempt_id });
                }
                None => {
                    logs.insert(path, LogEntry { fingerprint: fp, finalized: None, app_id: None, attempt_id: None });
                }
            }
        }
    }

    /// After a replay: an attempt listed without reading its end (a lazy
    /// listing) gets its real end time and completion from the replay.
    fn refine(&self, app_id: &str, attempt: &AttemptListing, store: &AppStore) -> Option<AttemptListing> {
        if attempt.end_known {
            return None;
        }
        let infos = &store.app_info.as_ref()?.attempts;
        let info = infos.iter().find(|i| i.attempt_id == attempt.info.attempt_id).or(infos.first())?;
        let mut apps = self.apps.write();
        let app = apps.get_mut(app_id)?;
        let a = app.attempts.iter_mut().find(|a| a.log_path == attempt.log_path && a.fingerprint == attempt.fingerprint)?;
        a.info.completed = info.completed;
        a.info.end_time = info.end_time;
        a.info.duration = info.duration;
        a.end_known = true;
        let refined = a.clone();
        self.listing_dirty.store(true, Ordering::Relaxed);
        Some(refined)
    }

    /// Ember: keep the running apps somebody is looking at current, and
    /// queue finished apps for indexing, newest first. Nothing here replays a
    /// log nobody asked for except the background indexer, one at a time.
    fn after_scan(&self) {
        let apps: Vec<AppListing> = self.apps.read().values().cloned().collect();
        let live: HashSet<Key> = apps.iter().flat_map(|a| a.attempts.iter().map(move |t| (a.id.clone(), t.info.attempt_id.clone()))).collect();
        let now = ember_core::util::now_ms();
        // live state is kept only for attempts opened recently
        let viewed: HashSet<Key> = {
            let mut v = self.viewed.lock();
            v.retain(|k, t| live.contains(k) && now - *t < self.tail_idle_ms);
            v.keys().cloned().collect()
        };
        {
            let mut tails = self.tails.lock();
            let before = tails.len();
            tails.retain(|k, _| viewed.contains(k));
            if tails.len() < before {
                tracing::info!("stopped following {} running application(s) nobody has opened for {}", before - tails.len(), ember_core::util::human_duration(self.tail_idle_ms));
            }
        }
        // prune per-app load locks not currently held by any active request
        self.loading.lock().retain(|_, v| Arc::strong_count(v) > 1);
        if !live.is_empty() {
            self.indexed_ok.lock().retain(|(k, _)| live.contains(k));
            self.retries.lock().retain(|k, _| live.contains(k));
        }
        self.persist(false);
        let Some(ix) = self.index.clone() else { return };
        // attempts whose logs disappeared since the last scan (an empty listing
        // is treated as a storage hiccup, not as every log being deleted);
        // attempts that only aged out of the window keep their indexed data
        if !live.is_empty() {
            let aged = self.aged.lock().clone();
            let mut known = self.known.lock();
            for k in known.difference(&live).filter(|k| !aged.contains(*k)) {
                ix.forget(&k.0, k.1.as_deref());
            }
            *known = live.clone();
        }
        // statement retention, at most once an hour
        {
            let mut last = self.last_retention.lock();
            if now - *last > 3_600_000 {
                *last = now;
                if let Err(e) = ix.queries.apply_retention(ix.query_retention_days, now) {
                    tracing::warn!("statement retention failed: {e}");
                }
                if !live.is_empty() {
                    // No attempt clones or snapshot key hashing on the
                    // snapshot-free profile, including the first scan.
                    if ix.snapshots_enabled() {
                        let listed: Vec<_> = apps.iter().flat_map(|a| a.attempts.iter().cloned()).collect();
                        ix.gc(&listed);
                    } else {
                        ix.gc(&[]);
                    }
                }
            }
        }
        // finished attempts not indexed yet, within ember.index.maxAge, newest first
        let index_cutoff = if self.index_max_age_ms > 0 { now - self.index_max_age_ms } else { i64::MIN };
        let mut todo: Vec<(i64, Key)> = vec![];
        {
            let mut ok = self.indexed_ok.lock();
            ok.retain(|(k, _)| live.contains(k));
            for app in &apps {
                for a in app.attempts.iter().filter(|a| a.finished() && a.info.last_updated >= index_cutoff) {
                    let key: Key = (app.id.clone(), a.info.attempt_id.clone());
                    if ok.contains(&(key.clone(), a.fingerprint)) {
                        continue;
                    }
                    if self.retries.lock().get(&key).is_some_and(|r| r.fingerprint == a.fingerprint && now < r.next_ms) {
                        continue;
                    }
                    if ix.is_indexed(&app.id, a) {
                        ok.insert((key, a.fingerprint));
                    } else {
                        todo.push((a.info.last_updated, key));
                    }
                }
            }
        }
        todo.sort_by_key(|(t, _)| std::cmp::Reverse(*t));
        {
            let mut q = self.queue.lock();
            // requests' hand-offs (with a still-live store) stay in front
            let queued: HashSet<Key> = q.iter().filter(|(_, h)| h.as_ref().is_some_and(|w| w.strong_count() > 0)).map(|(k, _)| k.clone()).collect();
            q.retain(|(_, h)| h.as_ref().is_some_and(|w| w.strong_count() > 0));
            q.extend(todo.into_iter().filter(|(_, k)| !queued.contains(k)).map(|(_, k)| (k, None)));
        }
        if !self.tail_enabled || viewed.is_empty() || ix.disk_pressure() {
            self.live_seen.lock().retain(|k, _| viewed.contains(k));
            return;
        }
        // running apps that somebody is looking at and whose log changed:
        // refresh the live state, index it and serve that view to requests
        self.live_seen.lock().retain(|k, _| viewed.contains(k));
        for app in &apps {
            for a in app.attempts.iter().filter(|a| !a.finished()) {
                let key: Key = (app.id.clone(), a.info.attempt_id.clone());
                if !viewed.contains(&key) || !self.tails.lock().contains_key(&key) || self.live_seen.lock().get(&key) == Some(&a.fingerprint) {
                    continue;
                }
                let lock = self.loading.lock().entry(key.clone()).or_default().clone();
                let _guard = lock.lock();
                let t = std::time::Instant::now();
                let Some((store, source, events)) = self.load_store(&app.id, a, true) else { continue };
                let store = Arc::new(store);
                if let Err(e) = ix.index(&app.id, &app.name, a, &store) {
                    tracing::warn!("live index of {} failed: {e}", app.id);
                    continue;
                }
                self.live_seen.lock().insert(key.clone(), a.fingerprint);
                self.cache_put(key, self.loaded(app, a, store, source, events, t));
            }
        }
    }

    /// Background work waits while the process is above the high-water
    /// mark, first shrinking the UI cache. Returns false if it gave up.
    fn wait_for_memory(&self) -> bool {
        let Some(high) = self.high_water else { return true };
        let mut warned = false;
        for _ in 0..600 {
            let Some(rss) = ember_core::util::rss_bytes() else { return true };
            if rss < high {
                return true;
            }
            // drop the least recently used half of the cache (and the last
            // entry too if still above high-water)
            {
                let mut cache = self.cache.lock();
                let n = (cache.len() / 2).max(1).min(cache.len());
                cache.drain(..n);
            }
            if !warned {
                tracing::info!("background indexing paused: rss {} MiB is above {} MiB", rss >> 20, high >> 20);
                warned = true;
            }
            std::thread::sleep(Duration::from_secs(1));
        }
        false
    }

    fn loaded(&self, app: &AppListing, a: &AttemptListing, store: Arc<AppStore>, source: Source, events: u64, t: std::time::Instant) -> Arc<LoadedApp> {
        Arc::new(LoadedApp {
            bytes: store.approx_bytes(),
            report: Default::default(),
            previous_run: Default::default(),
            store,
            source,
            attempt: a.clone(),
            app_id: app.id.clone(),
            app_name: app.name.clone(),
            replay_millis: t.elapsed().as_millis(),
            events,
        })
    }

    /// Evict cached UI stores if process RSS is already at or above
    /// `high_water`, freeing headroom before a cold replay or snapshot load.
    fn reclaim_if_high(&self) {
        let Some(high) = self.high_water else { return };
        let Some(rss) = ember_core::util::rss_bytes() else { return };
        if rss >= high {
            let mut cache = self.cache.lock();
            let n = cache.len();
            if n > 0 {
                cache.clear();
                tracing::info!("evicted {n} cached app(s) under memory pressure (rss {} MiB >= {} MiB)", rss >> 20, high >> 20);
            }
        }
    }

    /// Adds to the UI cache, then evicts the least recently used apps beyond
    /// `spark.history.retainedApplications` or the memory budget. An app
    /// larger than the whole budget is not pinned when RSS is already above
    /// `high_water`.
    fn cache_put(&self, key: Key, loaded: Arc<LoadedApp>) {
        let mut cache = self.cache.lock();
        cache.retain(|(k, _)| *k != key);
        let over_high = self.high_water.zip(ember_core::util::rss_bytes()).is_some_and(|(h, r)| r >= h);
        if loaded.bytes > self.cache_budget && (over_high || self.conf.get_bool("ember.cache.strict", false)) {
            cache.clear();
            return;
        }
        cache.push((key, loaded));
        let mut bytes: usize = cache.iter().map(|(_, l)| l.bytes).sum();
        while cache.len() > 1 && (cache.len() > self.retained_apps.max(1) || bytes > self.cache_budget) {
            let (_, gone) = cache.remove(0);
            bytes -= gone.bytes;
        }
    }

    /// Bytes held by the UI cache, by its estimate.
    pub fn cache_bytes(&self) -> usize {
        self.cache.lock().iter().map(|(_, l)| l.bytes).sum()
    }

    /// Index queued applications until the queue is empty.
    pub fn drain_index_queue(&self) {
        let Some(ix) = self.index.clone() else { return };
        loop {
            if ix.disk_pressure() {
                break;
            }
            let Some((key, hint)) = self.queue.lock().pop_front() else { break };
            let Some(app) = self.app_listing(&key.0) else { continue };
            let Some(a) = app.attempts.iter().find(|a| a.info.attempt_id == key.1).cloned() else { continue };
            if !a.finished() || ix.is_indexed(&app.id, &a) {
                continue;
            }
            // go through the UI cache and its per-app load lock, so a request
            // for the same app waits for this replay instead of starting another
            let store = match hint.and_then(|w| w.upgrade()) {
                Some(s) => Some(s),
                None => {
                    if !self.wait_for_memory() {
                        // still too full: try again after the next scan
                        self.queue.lock().push_back((key, None));
                        break;
                    }
                    self.load_for_index(&app, &a)
                }
            };
            let Some(store) = store else {
                self.index_failed(key, &a, "the log could not be read completely".into());
                continue;
            };
            let a = self.refine(&app.id, &a, &store).unwrap_or(a);
            match guarded(|| ix.index(&app.id, &app.name, &a, &store)).unwrap_or_else(|e| Err(anyhow::anyhow!("internal error: {e}"))) {
                Ok(_) => {
                    self.retries.lock().remove(&key);
                    self.indexed_total.fetch_add(1, Ordering::Relaxed);
                    self.indexed_ok.lock().insert((key, a.fingerprint));
                }
                Err(e) => {
                    ix.catalog.set_checkpoint(&app.id, &key.1.clone().unwrap_or_default(), &a.log_path, "FAILED", 0, 0, Some(&e.to_string()));
                    self.index_failed(key, &a, e.to_string());
                }
            }
        }
    }

    fn index_failed(&self, key: Key, a: &AttemptListing, error: String) {
        self.index_failures.fetch_add(1, Ordering::Relaxed);
        let mut retries = self.retries.lock();
        let failures = retries.get(&key).filter(|r| r.fingerprint == a.fingerprint).map_or(0, |r| r.failures) + 1;
        let wait = (10_000i64 << failures.min(20)).min(MAX_RETRY_MS);
        tracing::warn!("indexing {} failed ({failures}x), next try in {}: {error}", a.log_path, ember_core::util::human_duration(wait));
        retries.insert(key, Retry { fingerprint: a.fingerprint, failures, next_ms: ember_core::util::now_ms() + wait, error });
    }

    /// Logs that could not be indexed, most failures first: `(app, attempt,
    /// error, failures, next try)`.
    #[allow(clippy::type_complexity)]
    pub fn index_problems(&self, limit: usize) -> (usize, Vec<(String, Option<String>, String, u32, i64)>) {
        let retries = self.retries.lock();
        let mut v: Vec<_> = retries.iter().map(|((id, att), r)| (id.clone(), att.clone(), r.error.clone(), r.failures, r.next_ms)).collect();
        v.sort_by(|a, b| b.3.cmp(&a.3).then_with(|| a.0.cmp(&b.0)));
        let n = v.len();
        v.truncate(limit);
        (n, v)
    }

    pub fn queue_len(&self) -> usize {
        self.queue.lock().len()
    }

    pub fn tail_count(&self) -> usize {
        self.tails.lock().len()
    }

    pub fn start_background_scan(self: &Arc<Self>) {
        let interval = self.conf.get_duration("spark.history.fs.update.interval", Duration::from_secs(10));
        let me = self.clone();
        ember_core::util::deep_thread("ember-scan")
            .spawn(move || loop {
                std::thread::sleep(interval);
                me.scan();
            })
            .expect("scan thread");
        if self.index.is_some() {
            let me = self.clone();
            ember_core::util::deep_thread("ember-index")
                .spawn(move || loop {
                    if let Err(e) = guarded(|| me.drain_index_queue()) {
                        me.index_failures.fetch_add(1, Ordering::Relaxed);
                        tracing::error!("background indexing failed, continuing with the next log: {e}");
                    }
                    std::thread::sleep(Duration::from_millis(500));
                })
                .expect("index thread");
        }
    }

    /// `getListing`: sorted by end time descending, then id descending.
    pub fn listing(&self) -> Vec<ApplicationInfo> {
        self.listing_where(usize::MAX, |_| true)
    }

    /// The first `limit` applications of `listing()` that `keep` accepts.
    /// The others are neither sorted nor copied.
    pub fn listing_where(&self, limit: usize, mut keep: impl FnMut(&AppListing) -> bool) -> Vec<ApplicationInfo> {
        let apps = self.apps.read();
        let mut v: Vec<&AppListing> = apps.values().filter(|a| keep(a)).collect();
        let order = |a: &&AppListing, b: &&AppListing| b.end_time().cmp(&a.end_time()).then_with(|| b.id.cmp(&a.id));
        if limit < v.len() {
            v.select_nth_unstable_by(limit, order);
            v.truncate(limit);
        }
        v.sort_unstable_by(order);
        v.into_iter().map(|a| a.to_info()).collect()
    }

    /// `listing()` with each attempt's log details (`final_log`, path).
    pub fn listings(&self) -> Vec<AppListing> {
        self.recent_listings(usize::MAX)
    }

    /// Select before cloning log metadata. No listing lock is held while
    /// the API looks up the selected rows in the catalog.
    pub fn recent_listings(&self, limit: usize) -> Vec<AppListing> {
        let apps = self.apps.read();
        let mut v: Vec<_> = apps.values().filter(|a| !a.attempts.is_empty()).collect();
        let order = |a: &&AppListing, b: &&AppListing| b.end_time().cmp(&a.end_time()).then_with(|| b.id.cmp(&a.id));
        if v.len() > limit {
            v.select_nth_unstable_by(limit, order);
            v.truncate(limit);
        }
        v.sort_unstable_by(order);
        v.into_iter().cloned().collect()
    }

    /// Calendar counts need neither sorted applications nor owned listings.
    pub fn visit_listings(&self, mut visit: impl FnMut(&AppListing)) {
        for app in self.apps.read().values() {
            visit(app);
        }
    }

    pub fn app_listing(&self, id: &str) -> Option<AppListing> {
        self.apps.read().get(id).cloned()
    }

    pub fn app_info(&self, id: &str) -> Option<ApplicationInfo> {
        self.apps.read().get(id).map(|a| a.to_info())
    }

    /// Load (replaying if needed) the UI store for an application attempt.
    pub fn get_app(&self, app_id: &str, attempt_id: Option<&str>) -> Option<Arc<LoadedApp>> {
        let app = self.app_listing(app_id)?;
        let attempt = app.attempts.iter().find(|a| a.info.attempt_id.as_deref() == attempt_id)?.clone();
        let key = (app_id.to_string(), attempt_id.map(|s| s.to_string()));
        if self.tail_enabled && !attempt.finished() {
            self.viewed.lock().insert(key.clone(), ember_core::util::now_ms());
        }
        if let Some(hit) = self.cached(&key, &attempt) {
            return Some(hit);
        }
        let lock = self.loading.lock().entry(key.clone()).or_default().clone();
        let mut last = lock.lock();
        if let Some(hit) = self.cached(&key, &attempt) {
            return Some(hit);
        }
        let t = std::time::Instant::now();
        let shared = in_use(&last, &attempt);
        let (store, source, events) = match shared {
            Some(store) => (store, Source::Replay, 0),
            // a request for a running app shows its live state without handing
            // statements off: the background refresh writes them
            None => self.load_store(app_id, &attempt, false).map(|(s, source, n)| (Arc::new(s), source, n))?,
        };
        if attempt.finished() {
            *last = Some((attempt.fingerprint, Arc::downgrade(&store)));
        }
        tracing::info!("loaded {} from {:?} in {} ms", attempt.log_path, source, t.elapsed().as_millis());
        let attempt = self.refine(app_id, &attempt, &store).unwrap_or(attempt);
        if attempt.finished() && source != Source::Snapshot
            && let Some(ix) = &self.index
                && !ix.is_indexed(app_id, &attempt) {
                    let mut q = self.queue.lock();
                    q.retain(|(k, _)| *k != key);
                    q.push_front((key.clone(), Some(Arc::downgrade(&store))));
                }
        let loaded = self.loaded(&app, &attempt, store, source, events, t);
        self.cache_put(key, loaded.clone());
        Some(loaded)
    }

    /// Who an attempt's own settings let view it (`attempt_id: None`: the
    /// latest attempt): from the catalog when the attempt is indexed, else
    /// from its store, loaded as a page view would load it. `None`: no such
    /// attempt.
    pub fn app_acls(&self, app_id: &str, attempt_id: Option<&str>) -> Option<ember_core::acl::AppAcls> {
        let app = self.app_listing(app_id)?;
        let attempt = match attempt_id {
            Some(id) => app.attempts.iter().find(|a| a.info.attempt_id.as_deref() == Some(id))?,
            None => app.attempts.first()?,
        };
        self.attempt_acls(app_id, attempt)
    }

    /// Resolve an exact listed attempt, even if an unnamed attempt isn't the latest.
    pub fn attempt_acls(&self, app_id: &str, attempt: &AttemptListing) -> Option<ember_core::acl::AppAcls> {
        let att = attempt.info.attempt_id.as_deref();
        if let Some(ix) = &self.index
            && let Some(acls) = ix.catalog.app(app_id, att.unwrap_or("")).and_then(|r| r.view_acls).and_then(|j| ember_core::acl::AppAcls::from_json(&j))
        {
            return Some(acls);
        }
        let loaded = self.get_app(app_id, att)?;
        Some(ember_core::acl::AppAcls::of(&loaded.store, &attempt.info.spark_user))
    }

    /// The store of a finished attempt for the indexer: from the UI cache if
    /// it is there, else loaded under the same per-app lock as requests (so
    /// the log is replayed once) but not added to the cache, so background
    /// indexing doesn't evict the apps people are looking at.
    pub fn store_for(&self, app_id: &str, attempt_id: Option<&str>) -> Option<Arc<AppStore>> {
        let app = self.app_listing(app_id)?;
        let a = app.attempts.iter().find(|a| a.info.attempt_id.as_deref() == attempt_id)?.clone();
        self.load_for_index(&app, &a)
    }

    /// Best-effort baseline store for diffing against a previous pipeline run.
    /// Uses the UI cache if present, or loads a saved snapshot only when memory
    /// headroom allows — never triggers a cold event-log replay.
    pub fn store_for_diff(&self, app_id: &str, attempt_id: Option<&str>) -> Option<Arc<AppStore>> {
        let app = self.app_listing(app_id)?;
        let a = app.attempts.iter().find(|a| a.info.attempt_id.as_deref() == attempt_id)?.clone();
        let key: Key = (app.id.clone(), a.info.attempt_id.clone());
        if let Some(hit) = self.cached(&key, &a) {
            return Some(hit.store.clone());
        }
        if let Some(high) = self.high_water
            && let Some(rss) = ember_core::util::rss_bytes()
            && rss >= high * 4 / 5
        {
            return None;
        }
        let ix = self.index.as_ref()?;
        let _slot = self.replays.try_acquire()?;
        ix.load_snapshot(&a).map(Arc::new)
    }

    fn load_for_index(&self, app: &AppListing, a: &AttemptListing) -> Option<Arc<AppStore>> {
        let key: Key = (app.id.clone(), a.info.attempt_id.clone());
        if let Some(hit) = self.cached(&key, a) {
            return Some(hit.store.clone());
        }
        let lock = self.loading.lock().entry(key.clone()).or_default().clone();
        let mut last = lock.lock();
        if let Some(hit) = self.cached(&key, a) {
            return Some(hit.store.clone());
        }
        if let Some(store) = in_use(&last, a) {
            return Some(store);
        }
        let store = Arc::new(self.load_store(&app.id, a, true)?.0);
        *last = Some((a.fingerprint, Arc::downgrade(&store)));
        Some(store)
    }

    /// Produce the store for an attempt without touching the UI cache:
    /// a running app's live tail, a finished tail, a snapshot, or a replay.
    pub fn load_store(&self, app_id: &str, attempt: &AttemptListing, hand_off: bool) -> Option<(AppStore, Source, u64)> {
        let (mut store, source, events) = self.load_store_raw(app_id, attempt, hand_off)?;
        // HistoryAppStatusStore: the custom executor log URL applies to
        // finished apps, and to running ones unless turned off
        let applies = attempt.info.completed || self.conf.get_bool("spark.history.custom.executor.log.url.applyIncompleteApplication", true);
        store.log_url_pattern = self.conf.get("spark.history.custom.executor.log.url").filter(|_| applies).map(String::from);
        Some((store, source, events))
    }

    fn load_store_raw(&self, app_id: &str, attempt: &AttemptListing, hand_off: bool) -> Option<(AppStore, Source, u64)> {
        let key: Key = (app_id.to_string(), attempt.info.attempt_id.clone());
        // Snapshots omit the SQL handoff. A crash between snapshot save and
        // catalog commit must retry the replay so the index can be rebuilt.
        if attempt.finished() && let Some(ix) = &self.index && ix.snapshots_enabled() && ix.is_indexed(app_id, attempt) {
            // Cache hits require neither an S3 HEAD nor a rolling-prefix LIST.
            let _slot = self.replays.acquire();
            self.reclaim_if_high();
            if let Some(s) = ix.load_snapshot(attempt) {
                self.tails.lock().remove(&key);
                return Some((s, Source::Snapshot, 0));
            }
        }
        let reader = EventLogReader::open(self.store.clone(), &attempt.log_path)?;
        if self.tail_enabled {
            let existing = self.tails.lock().get(&key).cloned();
            if !attempt.finished() || existing.is_some() {
                let tail = match existing {
                    Some(t) if t.lock().compatible(&reader) => t,
                    _ if attempt.finished() => {
                        // no usable live state for a finished app: fall through
                        self.tails.lock().remove(&key);
                        return self.load_completed(app_id, &reader, attempt);
                    }
                    _ => {
                        let t = Arc::new(Mutex::new(TailState::new(self.status_conf.clone(), attempt.info.last_updated, &reader)));
                        let mut tails = self.tails.lock();
                        if tails.len() >= self.max_tails {
                            let mut viewed = self.viewed.lock();
                            if let Some(old) = tails.keys().min_by_key(|k| viewed.get(*k).copied().unwrap_or(0)).cloned() {
                                tails.remove(&old);
                                viewed.remove(&old);
                                self.live_seen.lock().remove(&old);
                            }
                        }
                        tails.insert(key.clone(), t.clone());
                        t
                    }
                };
                let mut st = tail.lock();
                // a new tail reads the whole log so far: that is a cold replay
                let _slot = if st.events == 0 {
                    self.reclaim_if_high();
                    Some(self.replays.acquire())
                } else {
                    None
                };
                if let Err(e) = st.advance(&reader) {
                    tracing::warn!("tailing {} failed (will resume from here): {e}", attempt.log_path);
                    if attempt.finished() {
                        // the final view must be complete: replay instead
                        drop(st);
                        self.tails.lock().remove(&key);
                        return self.load_completed(app_id, &reader, attempt);
                    }
                }
                if attempt.finished() {
                    let events = st.events;
                    drop(st);
                    self.tails.lock().remove(&key);
                    let store = match Arc::try_unwrap(tail) {
                        Ok(mutex) => mutex.into_inner().into_store(attempt.info.last_updated),
                        Err(tail) => tail.lock().view(attempt.info.last_updated, hand_off, true),
                    };
                    return Some((store, Source::Tail, events));
                }
                let store = st.view(attempt.info.last_updated, hand_off, false);
                let events = st.events;
                drop(st);
                return Some((store, Source::Tail, events));
            }
        }
        self.load_completed(app_id, &reader, attempt)
    }

    fn load_completed(&self, app_id: &str, reader: &EventLogReader, attempt: &AttemptListing) -> Option<(AppStore, Source, u64)> {
        let _slot = self.replays.acquire();
        self.reclaim_if_high();
        // Plan and stage reads of indexed logs do not need to rebuild the
        // independent Kyuubi statement history.
        let collect_sql = self.index.as_ref().is_none_or(|ix| !ix.is_indexed(app_id, attempt));
        let (store, stats) = guarded(|| eventlog::parallel::replay_checked(
            reader, self.status_conf.clone(), attempt.info.last_updated, self.replay_threads, collect_sql,
        )).unwrap_or_else(|e| Err(std::io::Error::other(format!("internal error: {e}"))))
            .map_err(|e| tracing::warn!("read of {} failed: {e}", attempt.log_path)).ok()?;
        tracing::info!(
            "replayed {} ({} events, {:.1} MiB) in {} ms",
            attempt.log_path,
            stats.events,
            stats.bytes as f64 / 1048576.0,
            stats.millis
        );
        Some((store, Source::Replay, stats.events))
    }

    fn cached(&self, key: &(String, Option<String>), attempt: &AttemptListing) -> Option<Arc<LoadedApp>> {
        let mut cache = self.cache.lock();
        let pos = cache.iter().position(|(k, _)| k == key)?;
        let entry = cache[pos].1.clone();
        // a running app is reloaded when its log changed, as of the last
        // scan (no storage request per page view)
        if !entry.attempt.finished() && entry.attempt.fingerprint != attempt.fingerprint {
            cache.remove(pos);
            return None;
        }
        // LRU: move to the back
        let e = cache.remove(pos);
        cache.push(e);
        Some(entry)
    }

    /// One explicitly requested scan, subject to the same memory/concurrency
    /// gate as cold UI replays. Do not populate the application cache.
    pub fn visit_log(&self, attempt: &AttemptListing, visit: impl FnMut(Option<&str>) -> bool) -> std::io::Result<()> {
        let _permit = self.replays.try_acquire().ok_or_else(|| std::io::Error::from(std::io::ErrorKind::WouldBlock))?;
        let reader = EventLogReader::open(self.store.clone(), &attempt.log_path)
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound))?;
        reader.bounded_lines(1 << 20, visit)
    }

    pub fn attempt_reader(&self, app_id: &str, attempt_id: Option<&str>) -> Vec<EventLogReader> {
        let Some(app) = self.app_listing(app_id) else { return vec![] };
        app.attempts
            .iter()
            .filter(|a| attempt_id.is_none() || a.info.attempt_id.as_deref() == attempt_id)
            .filter_map(|a| EventLogReader::open(self.store.clone(), &a.log_path))
            .collect()
    }

    pub fn log_dir_display(&self) -> String {
        self.conf.log_directory()
    }

    /// `ember.listing.maxAge` in ms (0: no limit).
    pub fn max_age_ms(&self) -> i64 {
        self.max_age_ms
    }

    pub fn app_count(&self) -> usize {
        self.apps.read().len()
    }

}

/// The store of a finished attempt that somebody still holds.
fn in_use(last: &Option<(LogFingerprint, Weak<AppStore>)>, a: &AttemptListing) -> Option<Arc<AppStore>> {
    let (fingerprint, store) = last.as_ref()?;
    (a.finished() && *fingerprint == a.fingerprint).then(|| store.upgrade())?
}

/// Parser threads: the container's CPUs (see [`ember_core::util::container_cpus`]).
pub fn num_threads() -> usize {
    ember_core::util::container_cpus()
}

/// The memory this process should stay within: `ember.memory.limitMb`, else
/// the container's limit (Kubernetes `limits.memory`).
fn memory_limit(conf: &Conf) -> Option<u64> {
    conf.memory_limit_bytes()
}

/// The UI cache's memory budget: `ember.cache.maxMemoryMb`, else 20% of the
/// memory limit (min 64 MiB), else 1 GiB. The rest is for replays in progress
/// (each holds one application's state), the SQL console, and the indexer.
fn cache_budget(conf: &Conf) -> usize {
    if let Some(mb) = conf.get("ember.cache.maxMemoryMb").and_then(|v| v.trim().parse::<usize>().ok()) {
        return mb << 20;
    }
    match memory_limit(conf) {
        Some(limit) => (limit / 5).max(64 << 20) as usize,
        None => 1 << 30,
    }
}
