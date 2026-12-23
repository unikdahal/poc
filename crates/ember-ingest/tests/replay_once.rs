//! How often a log is replayed: once when a request meets the indexer, and
//! not over and over when it cannot be read.

use std::io::{self, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use ember_core::config::Conf;
use ember_core::storage::{Entry, FsStore, LogStore};
use ember_ingest::indexer::Indexer;
use ember_ingest::provider::HistoryProvider;

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures");

/// Counts whole-log reads; can delay them, cut them short or panic in them.
struct Store {
    inner: FsStore,
    reads: AtomicUsize,
    slow: AtomicBool,
    broken: AtomicBool,
    panics: AtomicBool,
}

impl LogStore for Store {
    fn list(&self, dir: &str) -> io::Result<Vec<Entry>> {
        self.inner.list(dir)
    }
    fn stat(&self, path: &str) -> io::Result<Entry> {
        self.inner.stat(path)
    }
    fn open_at(&self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        if offset == 0 {
            self.reads.fetch_add(1, Ordering::SeqCst);
        }
        if self.slow.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(300));
        }
        assert!(!self.panics.load(Ordering::SeqCst), "a damaged log");
        let r = self.inner.open_at(path, offset)?;
        Ok(if self.broken.load(Ordering::SeqCst) { Box::new(r.take(2000)) } else { r })
    }
    fn display(&self) -> String {
        "test".into()
    }
}

fn setup(name: &str, apps: &[&str]) -> (std::path::PathBuf, Arc<Store>, Arc<HistoryProvider>) {
    let dir = std::env::temp_dir().join(format!("ember-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("logs")).unwrap();
    for a in apps {
        std::fs::copy(format!("{FIXTURES}/{a}"), dir.join("logs").join(a)).unwrap();
    }
    let conf = Conf::load(&[
        format!("-Dspark.history.fs.logDirectory=file://{}", dir.join("logs").display()),
        format!("-Dember.data.dir={}", dir.join("data").display()),
        "-Dember.listing.maxAge=0".into(),
        "-Dember.warehouse.enabled=false".into(),
    ])
    .unwrap();
    let store = Arc::new(Store {
        inner: FsStore::new(dir.join("logs"), ""),
        reads: Default::default(),
        slow: Default::default(),
        broken: Default::default(),
        panics: Default::default(),
    });
    let ix = Arc::new(Indexer::new(&conf).unwrap());
    let p = HistoryProvider::with_index(conf, store.clone(), Some(ix));
    p.scan();
    store.reads.store(0, Ordering::SeqCst);
    (dir, store, p)
}

#[test]
fn a_page_opened_during_indexing_shares_the_replay() {
    let app = "app-fixture-skew";
    let (dir, store, p) = setup("share", &[app]);
    store.slow.store(true, Ordering::SeqCst);
    std::thread::scope(|s| {
        s.spawn(|| p.drain_index_queue());
        while store.reads.load(Ordering::SeqCst) == 0 {
            std::thread::sleep(Duration::from_millis(5));
        }
        let ui = p.get_app(app, None).expect("the page loads");
        assert!(!ui.store.tasks.is_empty());
    });
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    assert_eq!(p.indexed_total.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_unreadable_log_waits_before_the_next_try() {
    let (bad, good) = ("app-fixture-skew", "app-fixture-spill");
    let (dir, store, p) = setup("retry", &[bad]);
    for (flag, message) in [(&store.broken, "could not be read"), (&store.panics, "could not be read")] {
        flag.store(true, Ordering::SeqCst);
        let before = store.reads.load(Ordering::SeqCst);
        for _ in 0..5 {
            p.scan();
            p.drain_index_queue();
        }
        // the first failure is one read; the later scans leave the log alone
        assert!(store.reads.load(Ordering::SeqCst) - before <= 1);
        let (n, problems) = p.index_problems(10);
        assert_eq!((n, problems[0].0.as_str(), problems[0].3), (1, bad, 1));
        assert!(problems[0].2.contains(message), "{}", problems[0].2);
        flag.store(false, Ordering::SeqCst);
    }
    // other logs are indexed meanwhile, and a changed log is tried at once
    std::fs::copy(format!("{FIXTURES}/{good}"), dir.join("logs").join(good)).unwrap();
    let mut log = std::fs::read_to_string(dir.join("logs").join(bad)).unwrap();
    log.push_str("{\"Event\":\"SparkListenerLogStart\",\"Spark Version\":\"4.0.1\"}\n");
    std::fs::write(dir.join("logs").join(bad), log).unwrap();
    p.scan();
    p.drain_index_queue();
    assert_eq!(p.indexed_total.load(Ordering::SeqCst), 2);
    assert_eq!(p.index_problems(10).0, 0);
    let _ = std::fs::remove_dir_all(dir);
}
