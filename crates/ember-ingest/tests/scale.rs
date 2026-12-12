//! A virtual log directory. Generate just the head and tail of each object,
//! and fail the test if discovery attempts to download the middle.
use std::io::{self, Cursor, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ember_core::config::Conf;
use ember_core::storage::{Entry, LogStore};
use ember_ingest::indexer::Indexer;
use ember_ingest::provider::HistoryProvider;

const SIZE: u64 = 250_000_000;
const COUNT: usize = 20_000;
const START: i64 = 1_700_000_000_000;

#[derive(Default)]
struct VirtualLogs {
    reads: AtomicUsize,
    fail_at: Option<usize>,
}

impl LogStore for VirtualLogs {
    fn list(&self, dir: &str) -> io::Result<Vec<Entry>> {
        assert!(dir.is_empty());
        let count = if self.fail_at.is_some() { 1 } else { COUNT };
        Ok((0..count).map(|i| Entry {
            path: format!("app-{i}"), is_dir: false, len: SIZE, mtime_ms: START + i as i64,
        }).collect())
    }

    fn stat(&self, _: &str) -> io::Result<Entry> {
        panic!("unnecessary stat during listing")
    }

    fn open_at(&self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        if Some(self.reads.fetch_add(1, Ordering::Relaxed)) == self.fail_at {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "simulated storage timeout"));
        }
        let data = if offset == 0 {
            format!("{{\"Event\":\"SparkListenerApplicationStart\",\"App ID\":\"{path}\",\"App Name\":\"{path}\",\"Timestamp\":{START},\"User\":\"etl\"}}\n{{\"Event\":\"SparkListenerEnvironmentUpdate\",\"Spark Properties\":{{}}}}\n")
        } else {
            assert_eq!(offset, SIZE - 65536);
            format!("\n{{\"Event\":\"SparkListenerApplicationEnd\",\"Timestamp\":{}}}\n", START + 1000)
        };
        Ok(Box::new(Cursor::new(data.into_bytes())))
    }

    fn display(&self) -> String {
        "virtual".into()
    }
}

#[test]
fn discovery_and_restart_at_twenty_thousand_engines() {
    let dir = std::env::temp_dir().join(format!("ember-scale-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let conf = Conf::load(&[
        format!("-Dember.data.dir={}", dir.display()),
        "-Dember.listing.maxAge=0".into(),
        "-Dspark.history.fs.endEventReparseChunkSize=64k".into(),
        "-Dember.memory.limitMb=4768".into(),
        "-Dember.index.maxAge=24h".into(),
        "-Dember.warehouse.enabled=false".into(),
        "-Dember.snapshots.maxDiskUsage=0".into(),
    ]).unwrap();
    let store = Arc::new(VirtualLogs::default());
    for pass in 0..2 {
        let start = std::time::Instant::now();
        let ix = Arc::new(Indexer::new(&conf).unwrap());
        let p = HistoryProvider::with_index(conf.clone(), store.clone(), Some(ix));
        p.scan();
        assert_eq!(p.app_count(), COUNT);
        assert_eq!(p.recent_listings(500).len(), 500);
        assert_eq!(p.queue_len(), 0);
        assert_eq!(store.reads.load(Ordering::Relaxed), COUNT * 2);
        println!("scale pass={pass} engines={COUNT} logical_bytes={} elapsed_ms={} rss_bytes={:?} cumulative_reads={}",
            SIZE * COUNT as u64, start.elapsed().as_millis(), ember_core::util::rss_bytes(), store.reads.load(Ordering::Relaxed));
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn failed_head_or_tail_is_retried_without_a_fingerprint_change() {
    for fail_at in [0, 1] {
        let conf = Conf::load(&[
            "-Dember.listing.maxAge=0".into(),
            "-Dember.listing.persist=false".into(),
            "-Dspark.history.fs.endEventReparseChunkSize=64k".into(),
        ]).unwrap();
        let store = Arc::new(VirtualLogs { fail_at: Some(fail_at), ..Default::default() });
        let p = HistoryProvider::new(conf, store.clone());
        p.scan();
        assert_eq!(p.app_count(), 0);
        assert_eq!(p.listing_failures.load(Ordering::Relaxed), 1);
        p.scan();
        assert!(p.app_listing("app-0").unwrap().attempts[0].info.completed);
        p.scan();
        assert_eq!(store.reads.load(Ordering::Relaxed), fail_at + 3);
    }
}
