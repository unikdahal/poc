//! A driver killed before it wrote SparkListenerApplicationEnd leaves a log
//! with its final name and no end event.

use std::sync::Arc;

use ember_core::config::Conf;
use ember_core::storage::FsStore;
use ember_ingest::indexer::Indexer;
use ember_ingest::provider::HistoryProvider;

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures/app-fixture-skew");

#[test]
fn crashed_app_is_listed_as_spark_does_but_not_tailed() {
    let dir = std::env::temp_dir().join(format!("ember-crashed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("logs")).unwrap();
    let log = std::fs::read_to_string(FIXTURE).unwrap().replace("app-fixture-skew", "app-crashed");
    let cut: String = log.lines().filter(|l| !l.contains("SparkListenerApplicationEnd")).map(|l| format!("{l}\n")).collect();
    std::fs::write(dir.join("logs/app-crashed"), cut).unwrap();
    let args: Vec<String> = [
        format!("spark.history.fs.logDirectory=file://{}", dir.join("logs").display()),
        format!("ember.data.dir={}", dir.join("data").display()),
    ]
    .into_iter()
    .flat_map(|kv| ["--conf".to_string(), kv])
    .collect();
    let conf = Conf::load(&args).unwrap();
    let ix = Arc::new(Indexer::new(&conf).unwrap());
    let root = dir.join("logs");
    let p = HistoryProvider::with_index(conf, Arc::new(FsStore::new(&root, root.display().to_string())), Some(ix.clone()));
    p.scan();
    p.drain_index_queue();

    let a = p.app_listing("app-crashed").unwrap().attempts[0].clone();
    // /api/v1 says what Spark says: not completed
    assert!(!a.info.completed && a.final_log && a.finished());
    // but nothing tails it: it was replayed once, snapshotted and indexed
    assert_eq!(p.tail_count(), 0);
    assert!(ix.is_indexed("app-crashed", &a), "indexed as finished, with a snapshot");
    assert_eq!(ix.catalog.app("app-crashed", "").unwrap().status, "INCOMPLETE");
    p.scan();
    ix.snapshots.gc(&Default::default(), 0);
    assert!(ix.is_indexed("app-crashed", &a), "evicting the snapshot must not requeue the log");
    let app = p.get_app("app-crashed", None).unwrap();
    assert_eq!(p.tail_count(), 0, "a page view does not start a tail either");
    assert!(!app.store.jobs.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_without_index_commit_rebuilds_sql() {
    let dir = std::env::temp_dir().join(format!("ember-recover-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let root = dir.join("logs");
    std::fs::create_dir_all(&root).unwrap();
    let app = "app-fixture-join-smj";
    std::fs::copy(std::path::Path::new(FIXTURE).with_file_name(app), root.join(app)).unwrap();
    let conf = Conf::load(&[
        format!("-Dspark.history.fs.logDirectory=file://{}", root.display()),
        format!("-Dember.data.dir={}", dir.join("data").display()),
        "-Dember.index.maxAge=0".into(),
        "-Dember.warehouse.enabled=false".into(),
    ]).unwrap();
    let ix = Arc::new(Indexer::new(&conf).unwrap());
    let provider = || HistoryProvider::with_index(conf.clone(), Arc::new(FsStore::new(&root, root.display().to_string())), Some(ix.clone()));
    let first = provider();
    first.scan();
    first.drain_index_queue();
    let a = first.app_listing(app).unwrap().attempts[0].clone();
    assert!(ix.load_snapshot(&a).is_some());
    drop(first);
    ix.catalog.remove_app(app, "").unwrap();
    ix.queries.remove_engine(app, None).unwrap();
    assert!(!ix.is_indexed(app, &a));
    let restarted = provider();
    restarted.scan();
    restarted.drain_index_queue();
    assert!(ix.is_indexed(app, &a));
    assert!(ix.queries.get(app, None, "exec-0").unwrap().is_some());
    let _ = std::fs::remove_dir_all(&dir);
}
