//! Ember diagnostics: deterministic bottleneck rules, the lakehouse plan
//! parser, cost estimates and run diffs, all computed from a replayed
//! [`AppStore`].

pub mod comet;
pub mod cost;
pub mod diff;
pub mod plan;
pub mod props;
pub mod rules;

use std::collections::BTreeMap;

use ember_core::status::store::AppStore;
use serde::Serialize;

pub use cost::CostProfile;
pub use rules::{Category, Finding, Severity, Thresholds};

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub findings: Vec<Finding>,
    pub cost: cost::CostEstimate,
    pub utilization: cost::Utilization,
    /// execution id -> tables read / written
    pub tables: BTreeMap<i64, plan::ExecutionTables>,
    pub totals: BTreeMap<&'static str, f64>,
    pub severity_max: Option<Severity>,
}

pub fn analyze(store: &AppStore, profile: &CostProfile, th: &Thresholds) -> Report {
    let p = props::Props::of(store);
    let views = plan::views(store);
    let mut findings = vec![];
    findings.extend(rules::skew(store, &p, th));
    findings.extend(rules::spill(store, &p, th));
    findings.extend(rules::gc(store, &p, th));
    findings.extend(rules::oom(store, &p));
    findings.extend(rules::small_files(store, &views, th));
    findings.extend(rules::idle(store, &p, th, profile));
    findings.extend(rules::broadcast(&views, &p, th));
    findings.extend(rules::streaming(store));
    findings.sort_by(|a, b| b.severity.cmp(&a.severity).then_with(|| a.id.cmp(&b.id)));
    let tables = views.iter().map(|v| (v.exec.execution_id, plan::execution_tables(v))).collect();
    let severity_max = findings.iter().map(|f| f.severity).max();
    Report {
        cost: cost::estimate(store, profile),
        utilization: cost::utilization(store),
        totals: diff::totals(store, profile),
        tables,
        severity_max,
        findings,
    }
}
