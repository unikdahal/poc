//! Milestone 3 gate: one synthetic log per rule must yield exactly that
//! finding, with its severity and a non-empty recommendation; the diff engine
//! must flag a BroadcastHashJoin -> SortMergeJoin regression.

use std::sync::Arc;

use ember_core::eventlog::{self, EventLogReader};
use ember_core::status::store::AppStore;
use ember_core::storage::FsStore;
use ember_diagnostics::{Category, CostProfile, Severity, Thresholds, analyze, diff};

fn load(name: &str) -> AppStore {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures");
    let store = Arc::new(FsStore::new(dir, dir));
    let r = EventLogReader::open(store, name).unwrap_or_else(|| panic!("fixture {name} missing; run tools/gen_fixtures.py"));
    let conf = ember_core::config::Conf::load(&[]).unwrap().status();
    eventlog::replay(&r, conf, 0).0
}

fn check(name: &str, cat: Category, sev: Severity) {
    let report = analyze(&load(name), &CostProfile::default(), &Thresholds::default());
    let cats: Vec<Category> = report.findings.iter().map(|f| f.category).collect();
    assert_eq!(cats, vec![cat], "{name}: expected only {cat:?}, got {:#?}", report.findings);
    let f = &report.findings[0];
    assert_eq!(f.severity, sev, "{name}: {}", f.title);
    assert!(!f.recommendation.trim().is_empty());
    assert!(f.evidence.is_object());
}

#[test]
fn skew() {
    check("app-fixture-skew", Category::Skew, Severity::Warn);
    let f = &analyze(&load("app-fixture-skew"), &CostProfile::default(), &Thresholds::default()).findings[0];
    assert_eq!(f.stage_id, Some(0));
    assert_eq!(f.evidence["durationMs"]["max"], 90_000);
}

#[test]
fn spill() {
    check("app-fixture-spill", Category::Spill, Severity::Warn);
}

#[test]
fn gc() {
    check("app-fixture-gc", Category::Gc, Severity::Critical);
}

#[test]
fn oom() {
    check("app-fixture-oom", Category::Oom, Severity::Critical);
}

#[test]
fn small_files() {
    check("app-fixture-small-files", Category::SmallFiles, Severity::Warn);
    let r = analyze(&load("app-fixture-small-files"), &CostProfile::default(), &Thresholds::default());
    assert_eq!(r.findings[0].evidence["table"], "spark_catalog.raw.clicks");
}

#[test]
fn idle() {
    check("app-fixture-idle", Category::Idle, Severity::Critical);
}

#[test]
fn broadcast_misfire() {
    check("app-fixture-join-smj", Category::Broadcast, Severity::Warn);
    // the same plan with broadcast enabled is fine
    let good = analyze(&load("app-fixture-join-good"), &CostProfile::default(), &Thresholds::default());
    assert!(good.findings.is_empty(), "{:#?}", good.findings);
}

#[test]
fn lineage() {
    let r = analyze(&load("app-fixture-join-smj"), &CostProfile::default(), &Thresholds::default());
    let t = &r.tables[&0];
    assert_eq!(t.read.iter().cloned().collect::<Vec<_>>(), vec!["spark_catalog.ref.countries", "spark_catalog.sales.orders"]);
    assert_eq!(t.written.iter().cloned().collect::<Vec<_>>(), vec!["spark_catalog.mart.orders_by_country"]);
}

#[test]
fn diff_flags_join_strategy_flip() {
    let d = diff::diff(&load("app-fixture-join-good"), &load("app-fixture-join-smj"), &CostProfile::default(), &Default::default());
    assert_eq!(d.plan_diff.len(), 1, "{:#?}", d.plan_diff);
    assert_eq!(d.plan_diff[0].join_strategy_changes, vec!["BroadcastHashJoin -> SortMergeJoin"]);
    assert!(d.config_diff.iter().any(|c| c.key == "spark.sql.autoBroadcastJoinThreshold" && c.target.as_deref() == Some("-1")));
    let dur = d.metric_deltas.iter().find(|m| m.metric == "duration_ms").unwrap();
    assert!(dur.delta > 0.0);
    assert_eq!(d.stage_regressions.len(), 1);
}

#[test]
fn cost_uses_executor_config() {
    let r = analyze(&load("app-fixture-idle"), &CostProfile::default(), &Thresholds::default());
    // 8g heap + max(384m, 10%) overhead = 8.8 GiB per executor
    assert!((r.cost.executors[0].memory_gb - 8.8).abs() < 0.01, "{:?}", r.cost.executors[0]);
    assert!(r.cost.total_usd > 0.0);
}

#[test]
fn streaming_backlog() {
    check("app-fixture-streaming", Category::Streaming, Severity::Warn);
    let store = load("app-fixture-streaming");
    let q = store.streaming.values().next().unwrap();
    assert_eq!((q.name.as_deref(), q.active, q.batches_seen, q.progress.len()), (Some("orders_to_lake"), false, 20, 20));
    assert_eq!(q.progress[0].input_rows_per_second, None, "NaN in the first batch");
    let f = &analyze(&store, &CostProfile::default(), &Thresholds::default()).findings[0];
    assert_eq!(f.evidence["inputRowsPerSecond"], 4000.0);
    assert_eq!(f.evidence["slowestPart"]["name"], "addBatch");
    assert!(f.recommendation.contains("addBatch"), "{}", f.recommendation);
}
