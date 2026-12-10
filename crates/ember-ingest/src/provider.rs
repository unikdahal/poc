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
    pub source: Source,
    pub attempt: AttemptListing,
    pub app_id: String,
    pub app_name: String,
    pub replay_millis: u128,
    pub events: u64,
}

struct LogEntry {
    fingerprint: (u64, i64, Option<u64>),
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
    pub index_failures: AtomicU64,
    retained_apps: usize,
    replay_threads: usize,
    end_chunk: u64,
    fast_in_progress: bool,
    pub last_scan_ms: Mutex<i64>,
}

impl HistoryProvider {
    pub fn new(conf: Conf, store: Arc<dyn LogStore>) -> Arc<Self> {
        Self::with_index(conf, store, None)
    }

    pub fn with_index(conf: Conf, store: Arc<dyn LogStore>, index: Option<Arc<Indexer>>) -> Arc<Self> {
        let end_chunk = conf
            .get("spark.history.fs.endEventReparseChunkSize")
            .and_then(parse_bytes)
            .unwrap_or(1024 * 1024);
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
        })
    }

    /// `checkForLogs`: pick up new and changed logs, drop deleted ones.
    pub fn scan(&self) {
        let entries = match self.store.list("") {
            Ok(e) => e,
            Err(e) => {
                tracing::warn!("cannot list log directory {}: {e}", self.store.display());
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
        let results: Vec<(String, (u64, i64, Option<u64>), Option<(String, String, AttemptListing)>)> = std::thread::scope(|s| {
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
                    app.attempts.sort_by(|a, b| b.info.start_time.cmp(&a.info.start_time));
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
            if let Some(e) = logs.remove(&p) {
                if let Some(id) = e.app_id {
                    if let Some(app) = apps.get_mut(&id) {
                        app.attempts.retain(|a| a.log_path != p);
                        if app.attempts.is_empty() {
                            apps.remove(&id);
                        }
                    }
                    self.cache.lock().retain(|(k, _)| !(k.0 == id && k.1 == e.attempt_id));
                }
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
            }
        }
        let mut q = self.queue.lock();
        for app in &apps {
            for a in &app.attempts {
                let key = (app.id.clone(), a.info.attempt_id.clone());
                if a.info.completed && !ix.is_indexed(&app.id, a) && !q.iter().any(|(k, _)| *k == key) {
                    q.push_back((key, None));
                }
            }
        }
        drop(q);
        // running apps: refresh their live state and catalog row
        for app in &apps {
            for a in app.attempts.iter().filter(|a| !a.info.completed) {
                if let Some(store) = self.load_store(&app.id, a).map(|x| x.0) {
                    if let Err(e) = ix.index(&app.id, &app.name, a, &store) {
                        tracing::warn!("live index of {} failed: {e}", app.id);
                    }
                }
            }
        }
    }

    /// Index queued applications until the queue is empty.
    pub fn drain_index_queue(&self) {
        let Some(ix) = self.index.clone() else { return };
        loop {
            let Some((key, hint)) = self.queue.lock().pop_front() else { break };
            let Some(app) = self.app_listing(&key.0) else { continue };
            let Some(a) = app.attempts.iter().find(|a| a.info.attempt_id == key.1).cloned() else { continue };
            if !a.info.completed || ix.is_indexed(&app.id, &a) {
                continue;
            }
            // go through the UI cache and its per-app load lock, so a request
            // for the same app waits for this replay instead of starting another
            let store = match hint {
                Some(s) => Some(s),
                None => self.get_app(&app.id, key.1.as_deref()).map(|l| l.store.clone()),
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
        let (store, source, events) = self.load_store(app_id, &attempt)?;
        let store = Arc::new(store);
        tracing::info!("loaded {} from {:?} in {} ms", attempt.log_path, source, t.elapsed().as_millis());
        if attempt.info.completed && source != Source::Snapshot {
            if let Some(ix) = &self.index {
                if !ix.is_indexed(app_id, &attempt) {
                    let mut q = self.queue.lock();
                    q.retain(|(k, _)| *k != key);
                    q.push_front((key.clone(), Some(store.clone())));
                }
            }
        }
        let loaded = Arc::new(LoadedApp {
            store,
            source,
            attempt: attempt.clone(),
            app_id: app.id.clone(),
            app_name: app.name.clone(),
            replay_millis: t.elapsed().as_millis(),
            events,
        });
        let mut cache = self.cache.lock();
        cache.retain(|(k, _)| *k != key);
        cache.push((key, loaded.clone()));
        while cache.len() > self.retained_apps.max(1) {
            cache.remove(0);
        }
        Some(loaded)
    }

    /// Produce the store for an attempt without touching the UI cache:
    /// a running app's live tail, a finished tail, a snapshot, or a replay.
    pub fn load_store(&self, app_id: &str, attempt: &AttemptListing) -> Option<(AppStore, Source, u64)> {
        let key: Key = (app_id.to_string(), attempt.info.attempt_id.clone());
        let reader = EventLogReader::open(self.store.clone(), &attempt.log_path)?;
        if self.tail_enabled {
            let existing = self.tails.lock().get(&key).cloned();
            if !attempt.info.completed || existing.is_some() {
                let tail = match existing {
                    Some(t) if t.lock().compatible(&reader) => t,
                    _ if attempt.info.completed => {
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
                if let Err(e) = st.advance(&reader) {
                    tracing::warn!("tailing {} failed: {e}", attempt.log_path);
                }
                let store = st.view(attempt.info.last_updated);
                let events = st.events;
                drop(st);
                if attempt.info.completed {
                    self.tails.lock().remove(&key);
                }
                return Some((store, Source::Tail, events));
            }
        }
        self.load_completed(&reader, attempt)
    }

    fn load_completed(&self, reader: &EventLogReader, attempt: &AttemptListing) -> Option<(AppStore, Source, u64)> {
        if let Some(ix) = &self.index {
            if let Some(s) = ix.load_snapshot(attempt) {
                return Some((s, Source::Snapshot, 0));
            }
        }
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
        // incomplete apps are reloaded when their log changed
        if !entry.attempt.info.completed {
            if let Some(r) = EventLogReader::open(self.store.clone(), &attempt.log_path) {
                if r.fingerprint() != entry.attempt.fingerprint {
                    cache.remove(pos);
                    return None;
                }
            }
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

fn parse_bytes(s: &str) -> Option<u64> {
    let s = s.trim().to_ascii_lowercase();
    let idx = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let n: u64 = s[..idx].parse().ok()?;
    let mult = match s[idx..].trim() {
        "" | "b" => 1,
        "k" | "kb" => 1 << 10,
        "m" | "mb" => 1 << 20,
        "g" | "gb" => 1 << 30,
        _ => return None,
    };
    Some(n * mult)
}
