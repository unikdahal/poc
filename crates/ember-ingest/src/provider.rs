//! Application listing and loaded-UI cache (port of `FsHistoryProvider` and
//! `ApplicationCache`), plus Ember's additions: replay snapshots, incremental
//! tailing of running applications, and background indexing.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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
    pub source: Source,
    pub attempt: AttemptListing,
    pub app_id: String,
    pub app_name: String,
    pub replay_millis: u128,
    pub events: u64,
}

/// (size for the last index, modification time, last rolling-file index)
type LogFingerprint = (u64, i64, Option<u64>);

struct LogEntry {
    fingerprint: LogFingerprint,
    app_id: Option<String>,
    attempt_id: Option<String>,
}

pub struct HistoryProvider {
    pub conf: Conf,
    pub store: Arc<dyn LogStore>,
    status_conf: StatusConfig,
    apps: RwLock<HashMap<String, AppListing>>,
    logs: Mutex<HashMap<String, LogEntry>>,
    cache: Mutex<Vec<(Key, Arc<LoadedApp>)>>,
    /// per-key load locks so concurrent requests replay a log only once
    loading: Mutex<HashMap<Key, Arc<Mutex<()>>>>,
    /// live listeners of running applications
    tails: Mutex<HashMap<Key, Arc<Mutex<TailState>>>>,
    tail_enabled: bool,
    pub index: Option<Arc<Indexer>>,
    queue: Mutex<VecDeque<(Key, Option<Arc<AppStore>>)>>,
    pub indexed_total: AtomicU64,
    known: Mutex<std::collections::HashSet<Key>>,
    last_retention: Mutex<i64>,
    /// when the event-log cleaner last ran
    last_clean: Mutex<i64>,
    pub index_failures: AtomicU64,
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
        // each cold replay already uses every parser thread; more than one
        // per two cores only adds memory
        let replays = conf.get_usize("ember.replay.maxConcurrent", (num_threads() / 2).max(1));
        Arc::new(HistoryProvider {
            status_conf: conf.status(),
            retained_apps: conf.get_usize("spark.history.retainedApplications", 50),
            replay_threads: conf.get_usize("ember.replay.threads", num_threads()),
            tail_enabled: conf.get_bool("ember.tail.enabled", true),
            tails: Mutex::new(HashMap::new()),
            index,
            queue: Mutex::new(VecDeque::new()),
            indexed_total: AtomicU64::new(0),
            known: Mutex::new(Default::default()),
            last_retention: Mutex::new(0),
            last_clean: Mutex::new(0),
            index_failures: AtomicU64::new(0),
            fast_in_progress: conf.get_bool("spark.history.fs.inProgressOptimization.enabled", true),
            end_chunk,
            conf,
            store,
            apps: RwLock::new(HashMap::new()),
            logs: Mutex::new(HashMap::new()),
            cache: Mutex::new(vec![]),
            loading: Mutex::new(HashMap::new()),
            last_scan_ms: Mutex::new(-1),
            scan_started_ms: Default::default(),
            scans_done: AtomicU64::new(0),
            scan_error: Mutex::new(None),
            cache_budget: cache_budget(&conf_for_budget),
            replays: ember_core::util::Slots::new(replays),
            live_seen: Mutex::new(HashMap::new()),
        })
    }

    /// `checkForLogs`: pick up new and changed logs, drop deleted ones.
    pub fn scan(&self) {
        use std::sync::atomic::Ordering;
        self.scan_started_ms.store(ember_core::util::now_ms(), Ordering::Relaxed);
        // before listing, so this scan already reflects what was deleted
        self.clean_logs();
        self.scan_inner();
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
        let left = logs.len().saturating_sub(deleted.len());
        if left > max_num {
            let mut count = left - max_num;
            tracing::info!("cleaner: deleting {count} old event logs to keep {max_num} in total");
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
        let entries = match self.store.list("") {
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
        let readers: Vec<EventLogReader> = std::thread::scope(|s| {
            // rolling directories need one more listing each: do those in parallel
            let chunks = split(entries, num_threads() * 2);
            let hs: Vec<_> = chunks
                .into_iter()
                .map(|c| s.spawn(move || c.iter().filter_map(|e| EventLogReader::from_entry(self.store.clone(), e)).collect::<Vec<_>>()))
                .collect();
            hs.into_iter().flat_map(|h| h.join().unwrap_or_default()).collect()
        });
        let mut readers = readers;
        readers.sort_by_key(|r| std::cmp::Reverse(r.modification_time()));
        let mut seen = std::collections::HashSet::new();
        let mut changed = vec![];
        {
            let logs = self.logs.lock();
            for r in readers {
                let path = r.root_path().to_string();
                seen.insert(path.clone());
                match logs.get(&path) {
                    Some(e) if e.fingerprint == r.fingerprint() => {}
                    _ => changed.push(r),
                }
            }
        }
        // parse listings in parallel
        type Listed = (String, LogFingerprint, Option<(String, String, AttemptListing)>);
        let results: Vec<Listed> = std::thread::scope(|s| {
            let chunks: Vec<Vec<EventLogReader>> = split(changed, num_threads());
            let handles: Vec<_> = chunks
                .into_iter()
                .map(|chunk| {
                    ember_core::util::deep_thread("ember-listing")
                        .spawn_scoped(s, move || {
                            chunk
                                .into_iter()
                                .map(|r| {
                                    let l = eventlog::read_listing(&r, self.end_chunk, self.fast_in_progress);
                                    (r.root_path().to_string(), r.fingerprint(), l)
                                })
                                .collect::<Vec<_>>()
                        })
                        .expect("listing thread")
                })
                .collect();
            handles.into_iter().flat_map(|h| h.join().unwrap_or_default()).collect()
        });
        let mut logs = self.logs.lock();
        let mut apps = self.apps.write();
        for (path, fp, listing) in results {
            match listing {
                Some((id, name, attempt)) => {
                    let attempt_id = attempt.info.attempt_id.clone();
                    let app = apps.entry(id.clone()).or_insert_with(|| AppListing { id: id.clone(), name: name.clone(), attempts: vec![] });
                    app.name = name;
                    app.attempts.retain(|a| a.info.attempt_id != attempt_id && a.log_path != path);
                    app.attempts.push(attempt);
                    app.attempts.sort_by_key(|a| std::cmp::Reverse(a.info.start_time));
                    // invalidate the loaded UI for this attempt
                    self.cache.lock().retain(|(k, _)| !(k.0 == id && k.1 == attempt_id));
                    logs.insert(path, LogEntry { fingerprint: fp, app_id: Some(id.clone()), attempt_id });
                }
                None => {
                    logs.insert(path, LogEntry { fingerprint: fp, app_id: None, attempt_id: None });
                }
            }
        }
        // logs that disappeared
        let gone: Vec<String> = logs.keys().filter(|p| !seen.contains(*p)).cloned().collect();
        for p in gone {
            if let Some(e) = logs.remove(&p)
                && let Some(id) = e.app_id {
                    if let Some(app) = apps.get_mut(&id) {
                        app.attempts.retain(|a| a.log_path != p);
                        if app.attempts.is_empty() {
                            apps.remove(&id);
                        }
                    }
                    self.cache.lock().retain(|(k, _)| !(k.0 == id && k.1 == e.attempt_id));
                }
        }
        drop(apps);
        drop(logs);
        *self.last_scan_ms.lock() = ember_core::util::now_ms();
        self.after_scan();
    }

    /// Ember: keep running apps' tails current and queue finished apps for
    /// indexing.
    fn after_scan(&self) {
        let apps: Vec<AppListing> = self.apps.read().values().cloned().collect();
        let live: std::collections::HashSet<Key> =
            apps.iter().flat_map(|a| a.attempts.iter().map(move |t| (a.id.clone(), t.info.attempt_id.clone()))).collect();
        self.tails.lock().retain(|k, _| live.contains(k));
        let Some(ix) = self.index.clone() else { return };
        // attempts whose logs disappeared since the last scan (an empty listing
        // is treated as a storage hiccup, not as every log being deleted)
        if !live.is_empty() {
            let mut known = self.known.lock();
            for k in known.difference(&live) {
                ix.forget(&k.0, k.1.as_deref());
            }
            *known = live.clone();
        }
        // statement retention, at most once an hour
        {
            let mut last = self.last_retention.lock();
            let now = ember_core::util::now_ms();
            if now - *last > 3_600_000 {
                *last = now;
                if let Err(e) = ix.queries.apply_retention(ix.query_retention_days, now) {
                    tracing::warn!("statement retention failed: {e}");
                }
                let listed: Vec<AttemptListing> = apps.iter().flat_map(|a| a.attempts.iter().cloned()).collect();
                if !listed.is_empty() {
                    ix.gc(&listed);
                }
            }
        }
        let mut q = self.queue.lock();
        for app in &apps {
            for a in &app.attempts {
                let key = (app.id.clone(), a.info.attempt_id.clone());
                if a.finished() && !ix.is_indexed(&app.id, a) && !q.iter().any(|(k, _)| *k == key) {
                    q.push_back((key, None));
                }
            }
        }
        drop(q);
        // running apps whose log changed: refresh the live state, index it
        // (catalog row, statements) and serve that view to requests
        self.live_seen.lock().retain(|k, _| live.contains(k));
        for app in &apps {
            for a in app.attempts.iter().filter(|a| !a.finished()) {
                let key: Key = (app.id.clone(), a.info.attempt_id.clone());
                if self.live_seen.lock().get(&key) == Some(&a.fingerprint) {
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

    fn loaded(&self, app: &AppListing, a: &AttemptListing, store: Arc<AppStore>, source: Source, events: u64, t: std::time::Instant) -> Arc<LoadedApp> {
        Arc::new(LoadedApp {
            bytes: store.approx_bytes(),
            report: Default::default(),
            store,
            source,
            attempt: a.clone(),
            app_id: app.id.clone(),
            app_name: app.name.clone(),
            replay_millis: t.elapsed().as_millis(),
            events,
        })
    }

    /// Adds to the UI cache, then evicts the least recently used apps beyond
    /// `spark.history.retainedApplications` or the memory budget (the newest
    /// always stays).
    fn cache_put(&self, key: Key, loaded: Arc<LoadedApp>) {
        let mut cache = self.cache.lock();
        cache.retain(|(k, _)| *k != key);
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
            let Some((key, hint)) = self.queue.lock().pop_front() else { break };
            let Some(app) = self.app_listing(&key.0) else { continue };
            let Some(a) = app.attempts.iter().find(|a| a.info.attempt_id == key.1).cloned() else { continue };
            if !a.finished() || ix.is_indexed(&app.id, &a) {
                continue;
            }
            // go through the UI cache and its per-app load lock, so a request
            // for the same app waits for this replay instead of starting another
            let store = match hint {
                Some(s) => Some(s),
                None => self.load_for_index(&app, &a),
            };
            let Some(store) = store else { continue };
            match ix.index(&app.id, &app.name, &a, &store) {
                Ok(_) => {
                    self.indexed_total.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => {
                    self.index_failures.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!("indexing {} failed: {e}", app.id);
                    ix.catalog.set_checkpoint(&app.id, &key.1.clone().unwrap_or_default(), &a.log_path, "FAILED", 0, 0, Some(&e.to_string()));
                }
            }
        }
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
                    me.drain_index_queue();
                    std::thread::sleep(Duration::from_millis(500));
                })
                .expect("index thread");
        }
    }

    /// `getListing`: sorted by end time descending, then id descending.
    pub fn listing(&self) -> Vec<ApplicationInfo> {
        let apps = self.apps.read();
        let mut v: Vec<&AppListing> = apps.values().collect();
        v.sort_by(|a, b| b.end_time().cmp(&a.end_time()).then_with(|| b.id.cmp(&a.id)));
        v.into_iter().map(|a| a.to_info()).collect()
    }

    /// `listing()` with each attempt's log details (`final_log`, path).
    pub fn listings(&self) -> Vec<AppListing> {
        let apps = self.apps.read();
        let mut v: Vec<AppListing> = apps.values().cloned().collect();
        v.sort_by(|a, b| b.end_time().cmp(&a.end_time()).then_with(|| b.id.cmp(&a.id)));
        v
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
        if let Some(hit) = self.cached(&key, &attempt) {
            return Some(hit);
        }
        let lock = self.loading.lock().entry(key.clone()).or_default().clone();
        let _guard = lock.lock();
        if let Some(hit) = self.cached(&key, &attempt) {
            return Some(hit);
        }
        let t = std::time::Instant::now();
        // a request for a running app shows its live state without handing
        // statements off: the background refresh writes them
        let (store, source, events) = self.load_store(app_id, &attempt, false)?;
        let store = Arc::new(store);
        tracing::info!("loaded {} from {:?} in {} ms", attempt.log_path, source, t.elapsed().as_millis());
        if attempt.finished() && source != Source::Snapshot
            && let Some(ix) = &self.index
                && !ix.is_indexed(app_id, &attempt) {
                    let mut q = self.queue.lock();
                    q.retain(|(k, _)| *k != key);
                    q.push_front((key.clone(), Some(store.clone())));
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

    fn load_for_index(&self, app: &AppListing, a: &AttemptListing) -> Option<Arc<AppStore>> {
        let key: Key = (app.id.clone(), a.info.attempt_id.clone());
        if let Some(hit) = self.cached(&key, a) {
            return Some(hit.store.clone());
        }
        let lock = self.loading.lock().entry(key.clone()).or_default().clone();
        let _guard = lock.lock();
        if let Some(hit) = self.cached(&key, a) {
            return Some(hit.store.clone());
        }
        self.load_store(&app.id, a, true).map(|(s, _, _)| Arc::new(s))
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
        let reader = EventLogReader::open(self.store.clone(), &attempt.log_path)?;
        if self.tail_enabled {
            let existing = self.tails.lock().get(&key).cloned();
            if !attempt.finished() || existing.is_some() {
                let tail = match existing {
                    Some(t) if t.lock().compatible(&reader) => t,
                    _ if attempt.finished() => {
                        // no usable live state for a finished app: fall through
                        self.tails.lock().remove(&key);
                        return self.load_completed(&reader, attempt);
                    }
                    _ => {
                        let t = Arc::new(Mutex::new(TailState::new(self.status_conf.clone(), attempt.info.last_updated, &reader)));
                        self.tails.lock().insert(key.clone(), t.clone());
                        t
                    }
                };
                let mut st = tail.lock();
                // a new tail reads the whole log so far: that is a cold replay
                let _slot = (st.events == 0).then(|| self.replays.acquire());
                if let Err(e) = st.advance(&reader) {
                    tracing::warn!("tailing {} failed (will resume from here): {e}", attempt.log_path);
                    if attempt.finished() {
                        // the final view must be complete: replay instead
                        drop(st);
                        self.tails.lock().remove(&key);
                        return self.load_completed(&reader, attempt);
                    }
                }
                let store = st.view(attempt.info.last_updated, hand_off, attempt.finished());
                let events = st.events;
                drop(st);
                if attempt.finished() {
                    self.tails.lock().remove(&key);
                }
                return Some((store, Source::Tail, events));
            }
        }
        self.load_completed(&reader, attempt)
    }

    fn load_completed(&self, reader: &EventLogReader, attempt: &AttemptListing) -> Option<(AppStore, Source, u64)> {
        if let Some(ix) = &self.index
            && let Some(s) = ix.load_snapshot(attempt) {
                return Some((s, Source::Snapshot, 0));
            }
        let _slot = self.replays.acquire();
        let (store, stats) = eventlog::parallel::replay_parallel(reader, self.status_conf.clone(), attempt.info.last_updated, self.replay_threads);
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

    pub fn app_count(&self) -> usize {
        self.apps.read().len()
    }

}

fn split<T>(v: Vec<T>, n: usize) -> Vec<Vec<T>> {
    let mut out: Vec<Vec<T>> = (0..n.max(1)).map(|_| vec![]).collect();
    let len = out.len();
    for (i, x) in v.into_iter().enumerate() {
        out[i % len].push(x);
    }
    out
}

pub fn num_threads() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
}

/// The UI cache's memory budget: `ember.cache.maxMemoryMb`, else 40% of the
/// container's memory limit (Kubernetes), else 2 GiB.
fn cache_budget(conf: &Conf) -> usize {
    if let Some(mb) = conf.get("ember.cache.maxMemoryMb").and_then(|v| v.trim().parse::<usize>().ok()) {
        return mb << 20;
    }
    match ember_core::util::container_memory_limit() {
        Some(limit) => (limit as f64 * 0.4) as usize,
        None => 2 << 30,
    }
}
