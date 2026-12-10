//! The event-log cleaner (`spark.history.fs.cleaner.*`).

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use ember_core::config::Conf;
use ember_core::storage::FsStore;
use ember_ingest::provider::HistoryProvider;

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures/app-fixture-skew");

fn write_log(dir: &Path, id: &str, age_days: u64) {
    let src = std::fs::read_to_string(FIXTURE).unwrap().replace("app-fixture-skew", id);
    let p = dir.join(id);
    std::fs::write(&p, src).unwrap();
    std::fs::File::options().write(true).open(&p).unwrap().set_modified(SystemTime::now() - Duration::from_secs(age_days * 86_400)).unwrap();
}

fn provider(dir: &Path, extra: &[&str]) -> Arc<HistoryProvider> {
    let mut args = vec!["--conf".to_string(), format!("spark.history.fs.logDirectory=file://{}", dir.display()), "--conf".into(), "spark.history.fs.cleaner.enabled=true".into()];
    for kv in extra {
        args.push("--conf".into());
        args.push(kv.to_string());
    }
    let conf = Conf::load(&args).unwrap();
    HistoryProvider::new(conf, Arc::new(FsStore::new(dir, dir.display().to_string())))
}

fn names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir).unwrap().flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect();
    v.sort();
    v
}

#[test]
fn deletes_by_age_then_by_count() {
    let dir = std::env::temp_dir().join(format!("ember-cleaner-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    write_log(&dir, "app-old", 30);
    write_log(&dir, "app-mid", 3);
    write_log(&dir, "app-new", 1);
    std::fs::write(dir.join("not-a-log"), "garbage").unwrap();
    std::fs::File::options().write(true).open(dir.join("not-a-log")).unwrap().set_modified(SystemTime::now() - Duration::from_secs(20 * 86_400)).unwrap();

    let p = provider(&dir, &["spark.history.fs.cleaner.maxAge=7d"]);
    p.scan(); // the first scan only lists: nothing is known yet
    assert_eq!(names(&dir).len(), 4);
    p.scan();
    assert_eq!(names(&dir), vec!["app-mid", "app-new"]);
    assert!(p.app_listing("app-old").is_none(), "the same scan drops what was deleted");

    // count policy: oldest completed attempts first
    let p = provider(&dir, &["spark.history.fs.cleaner.maxAge=7d", "spark.history.fs.cleaner.maxNum=1"]);
    p.scan();
    p.scan();
    assert_eq!(names(&dir), vec!["app-new"]);

    // interval: not again until it has passed
    write_log(&dir, "app-ancient", 60);
    p.scan();
    assert!(names(&dir).contains(&"app-ancient".to_string()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn off_by_default() {
    let dir = std::env::temp_dir().join(format!("ember-cleaner-off-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    write_log(&dir, "app-old", 30);
    let conf = Conf::load(&["--conf".into(), format!("spark.history.fs.logDirectory=file://{}", dir.display())]).unwrap();
    let p = HistoryProvider::new(conf, Arc::new(FsStore::new(&dir, dir.display().to_string())));
    p.scan();
    p.scan();
    assert_eq!(names(&dir), vec!["app-old"]);
    let _ = std::fs::remove_dir_all(&dir);
}
