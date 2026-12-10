//! Run-over-run diff of two applications (spec 2.5.4).

use std::collections::{BTreeMap, BTreeSet};

use ember_core::redact::{REDACTED, Redactor};
use ember_core::status::store::AppStore;
use serde::Serialize;
use serde_json::json;

use crate::cost::{self, CostProfile};
use crate::plan;
use crate::props::Props;

#[derive(Debug, Clone, Serialize)]
pub struct ConfigChange {
    pub key: String,
    pub base: Option<String>,
    pub target: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricDelta {
    pub metric: String,
    pub base: f64,
    pub target: f64,
    pub delta: f64,
    pub delta_pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PlanChange {
    pub base_execution_id: i64,
    pub target_execution_id: i64,
    pub description: String,
    pub base_joins: Vec<String>,
    pub target_joins: Vec<String>,
    pub join_strategy_changes: Vec<String>,
    pub operators_added: Vec<String>,
    pub operators_removed: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StageRegression {
    pub key: String,
    pub base_stage_id: i32,
    pub target_stage_id: i32,
    pub base_duration_ms: i64,
    pub target_duration_ms: i64,
    pub duration_delta_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunDiff {
    pub config_diff: Vec<ConfigChange>,
    pub metric_deltas: Vec<MetricDelta>,
    pub plan_diff: Vec<PlanChange>,
    pub stage_regressions: Vec<StageRegression>,
    pub notes: Vec<String>,
}

/// Run-level totals used for deltas and the catalog.
pub fn totals(store: &AppStore, profile: &CostProfile) -> BTreeMap<&'static str, f64> {
    let mut m = BTreeMap::new();
    let (s, e) = cost::app_window(store);
    let mut input = 0i64;
    let mut shuffle_read = 0i64;
    let mut shuffle_write = 0i64;
    let mut spill = 0i64;
    let mut failed = 0i64;
    let mut tasks = 0i64;
    for st in store.stages.values() {
        let x = &st.info.metrics;
        input += x.input_bytes_read;
        shuffle_read += x.shuffle_remote_bytes_read + x.shuffle_local_bytes_read;
        shuffle_write += x.shuffle_bytes_written;
        spill += x.disk_bytes_spilled;
        failed += st.info.num_failed_tasks as i64;
        tasks += (st.info.num_complete_tasks + st.info.num_failed_tasks + st.info.num_killed_tasks) as i64;
    }
    m.insert("duration_ms", (e - s) as f64);
    m.insert("cost_usd", cost::estimate(store, profile).total_usd);
    m.insert("input_bytes", input as f64);
    m.insert("shuffle_read_bytes", shuffle_read as f64);
    m.insert("shuffle_write_bytes", shuffle_write as f64);
    m.insert("spill_bytes", spill as f64);
    m.insert("failed_tasks", failed as f64);
    m.insert("tasks", tasks as f64);
    m
}

fn stage_durations(store: &AppStore) -> Vec<(String, i32, i64)> {
    // match stages by name + occurrence index, since ids shift between runs
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let mut out = vec![];
    // the final attempt of each stage: a stage that failed and was retried
    // is compared by the attempt that produced its output
    let mut last: BTreeMap<i32, i32> = BTreeMap::new();
    for (id, att) in store.stages.keys() {
        let e = last.entry(*id).or_insert(*att);
        *e = (*e).max(*att);
    }
    for ((id, att), s) in &store.stages {
        if last.get(id) != Some(att) {
            continue;
        }
        let d = match (s.info.first_task_launched_time, s.info.completion_time) {
            (Some(a), Some(b)) => b - a,
            _ => continue,
        };
        let n = seen.entry(s.info.name.clone()).or_default();
        out.push((format!("{} #{}", s.info.name, n), *id, d));
        *n += 1;
    }
    out
}

/// Compares two runs. Configuration values matching `spark.redaction.regex`
/// are reported as changed without showing either value.
pub fn diff(base: &AppStore, target: &AppStore, profile: &CostProfile, redact: &Redactor) -> RunDiff {
    let mut notes = vec![];
    // 1. configuration
    let (pb, pt) = (Props::of(base), Props::of(target));
    let keys: BTreeSet<&String> = pb.0.keys().chain(pt.0.keys()).filter(|k| k.starts_with("spark.")).collect();
    const NOISY: [&str; 9] = [
        "spark.app.id",
        "spark.app.startTime",
        "spark.app.submitTime",
        "spark.driver.port",
        "spark.driver.host",
        "spark.app.initial.jar.urls",
        "spark.repl.class.uri",
        "spark.repl.class.outputDir",
        "spark.sql.warehouse.dir",
    ];
    let config_diff: Vec<ConfigChange> = keys
        .into_iter()
        .filter(|k| !NOISY.contains(&k.as_str()) && !k.starts_with("spark.driver.extraJavaOptions"))
        .filter_map(|k| {
            let (a, b) = (pb.get(k).map(String::from), pt.get(k).map(String::from));
            if a == b {
                return None;
            }
            let hide = |v: &Option<String>| v.as_deref().is_some_and(|v| redact.hides(k, v));
            if hide(&a) || hide(&b) {
                let r = |v: Option<String>| v.map(|_| REDACTED.to_string());
                return Some(ConfigChange { key: k.clone(), base: r(a), target: r(b) });
            }
            Some(ConfigChange { key: k.clone(), base: a, target: b })
        })
        .collect();

    // 2. metrics
    let (tb, tt) = (totals(base, profile), totals(target, profile));
    let metric_deltas = tb
        .iter()
        .map(|(k, a)| {
            let b = tt.get(k).copied().unwrap_or(0.0);
            MetricDelta { metric: k.to_string(), base: *a, target: b, delta: b - a, delta_pct: (*a != 0.0).then(|| (b - a) / a * 100.0) }
        })
        .collect();

    // 3. plans: pair executions by description, falling back to order
    let vb = plan::views(base);
    let vt = plan::views(target);
    let mut plan_diff = vec![];
    let mut used = BTreeSet::new();
    for (i, b) in vb.iter().enumerate() {
        let desc = b.exec.description.clone().unwrap_or_default();
        let t = vt
            .iter()
            .enumerate()
            .find(|(j, t)| !used.contains(j) && t.exec.description.clone().unwrap_or_default() == desc && !desc.is_empty())
            .or_else(|| vt.get(i).filter(|_| !used.contains(&i)).map(|t| (i, t)));
        let Some((j, t)) = t else { continue };
        used.insert(j);
        let (jb, jt) = (plan::join_strategies(b), plan::join_strategies(t));
        let ob: BTreeSet<String> = plan::operator_sequence(b).into_iter().collect();
        let ot: BTreeSet<String> = plan::operator_sequence(t).into_iter().collect();
        let mut changes = vec![];
        for k in 0..jb.len().max(jt.len()) {
            match (jb.get(k), jt.get(k)) {
                (Some(x), Some(y)) if x != y => changes.push(format!("{x} -> {y}")),
                (Some(x), None) => changes.push(format!("{x} -> (removed)")),
                (None, Some(y)) => changes.push(format!("(none) -> {y}")),
                _ => {}
            }
        }
        let added: Vec<String> = ot.difference(&ob).cloned().collect();
        let removed: Vec<String> = ob.difference(&ot).cloned().collect();
        if changes.is_empty() && added.is_empty() && removed.is_empty() {
            continue;
        }
        plan_diff.push(PlanChange {
            base_execution_id: b.exec.execution_id,
            target_execution_id: t.exec.execution_id,
            description: desc,
            base_joins: jb,
            target_joins: jt,
            join_strategy_changes: changes,
            operators_added: added,
            operators_removed: removed,
        });
    }
    if vb.len() != vt.len() {
        notes.push(format!("SQL executions: {} in base, {} in target", vb.len(), vt.len()));
    }

    // 4. stages
    let sb = stage_durations(base);
    let st: BTreeMap<String, (i32, i64)> = stage_durations(target).into_iter().map(|(k, id, d)| (k, (id, d))).collect();
    let mut regs: Vec<StageRegression> = sb
        .into_iter()
        .filter_map(|(k, id, d)| {
            let (tid, td) = st.get(&k)?;
            (*td > d).then(|| StageRegression {
                key: k.clone(),
                base_stage_id: id,
                target_stage_id: *tid,
                base_duration_ms: d,
                target_duration_ms: *td,
                duration_delta_ms: td - d,
            })
        })
        .collect();
    regs.sort_by_key(|r| std::cmp::Reverse(r.duration_delta_ms));
    regs.truncate(5);

    RunDiff { config_diff, metric_deltas, plan_diff, stage_regressions: regs, notes }
}

pub fn to_json(d: &RunDiff) -> serde_json::Value {
    json!(d)
}
