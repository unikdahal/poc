//! Application listing and loaded-UI cache (port of `FsHistoryProvider` and
//! `ApplicationCache` for local file systems).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Mutex, RwLock};

use ember_core::config::{Conf, StatusConfig};
use ember_core::eventlog::{self, AppListing, AttemptListing, EventLogReader};
use ember_core::status::model::ApplicationInfo;
use ember_core::status::store::AppStore;
use ember_core::storage::LogStore;

pub struct LoadedApp {
    pub store: AppStore,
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
    cache: Mutex<Vec<((String, Option<String>), Arc<LoadedApp>)>>,
    /// per-key load locks so concurrent requests replay a log only once
    loading: Mutex<HashMap<(String, Option<String>), Arc<Mutex<()>>>>,
    retained_apps: usize,
    end_chunk: u64,
    fast_in_progress: bool,
    pub last_scan_ms: Mutex<i64>,
}

impl HistoryProvider {
    pub fn new(conf: Conf, store: Arc<dyn LogStore>) -> Arc<Self> {
        let end_chunk = conf
            .get("spark.history.fs.endEventReparseChunkSize")
            .and_then(parse_bytes)
            .unwrap_or(1024 * 1024);
        Arc::new(HistoryProvider {
            status_conf: conf.status(),
            retained_apps: conf.get_usize("spark.history.retainedApplications", 50),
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
                    s.spawn(move || {
                        chunk
                            .into_iter()
                            .map(|r| {
                                let l = eventlog::read_listing(&r, self.end_chunk, self.fast_in_progress);
                                (r.root_path().to_string(), r.fingerprint(), l)
                            })
                            .collect::<Vec<_>>()
                    })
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
        *self.last_scan_ms.lock() = ember_core::util::now_ms();
    }

    pub fn start_background_scan(self: &Arc<Self>) {
        let interval = self.conf.get_duration("spark.history.fs.update.interval", Duration::from_secs(10));
        let me = self.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(interval);
            me.scan();
        });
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
        let reader = EventLogReader::open(self.store.clone(), &attempt.log_path)?;
        let (store, stats) = eventlog::replay(&reader, self.status_conf.clone(), attempt.info.last_updated);
        tracing::info!(
            "replayed {} ({} events, {:.1} MiB) in {} ms",
            attempt.log_path,
            stats.events,
            stats.bytes as f64 / 1048576.0,
            stats.millis
        );
        let loaded = Arc::new(LoadedApp {
            store,
            attempt: attempt.clone(),
            app_id: app.id.clone(),
            app_name: app.name.clone(),
            replay_millis: stats.millis,
            events: stats.events,
        });
        let mut cache = self.cache.lock();
        cache.retain(|(k, _)| *k != key);
        cache.push((key, loaded.clone()));
        while cache.len() > self.retained_apps.max(1) {
            cache.remove(0);
        }
        Some(loaded)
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
