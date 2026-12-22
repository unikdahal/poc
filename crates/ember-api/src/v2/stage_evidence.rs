//! On-demand task evidence for a single execution. No cached task copies.
use super::{AppStore, R, json, nf};
use ember_core::status::model::TaskDataWrapper;
use serde_json::Value;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

const MAX_STAGES: usize = 200;
const MAX_SAMPLE: usize = 8192;

pub(super) fn report(st: &AppStore, eid: i64) -> R {
    let exec = st
        .sql_executions
        .get(&eid)
        .ok_or_else(|| nf("Unknown execution"))?;
    // Keep only the longest attempts, even on a long-lived SQL service.
    let mut stages = BinaryHeap::with_capacity(MAX_STAGES + 1);
    let mut total = 0;
    let mut missing = 0;
    for id in &exec.stages {
        let prev = total;
        for (&key, stage) in st.stages.range((*id, i32::MIN)..=(*id, i32::MAX)) {
            let s = &stage.info;
            let duration = s
                .submission_time
                .zip(s.completion_time)
                .and_then(|(a, b)| b.checked_sub(a))
                .filter(|&v| v >= 0);
            total += 1;
            stages.push((Reverse(duration), key));
            if stages.len() > MAX_STAGES {
                stages.pop();
            }
        }
        if prev == total {
            missing += 1;
        }
    }
    let stages = stages.into_sorted_vec();
    let mut durations = Vec::new();
    let mut rows = Vec::with_capacity(stages.len());
    for (Reverse(duration), key) in stages {
        let s = &st.stages[&key].info;
        let (retained, top) = sample(st, key, &mut durations, 1);
        let slowest = top.first();
        let quantile = |p| durations.get(durations.len() * p / 100).copied();
        let m = &s.metrics;
        rows.push(json!({
            "stage":key.0,"attempt":key.1,"status":s.status.as_str(),"durationMs":duration,
            "complete":s.num_complete_tasks,"failed":s.num_failed_tasks,
            "retained":retained,"sample":durations.len(),"median":quantile(50usize),"p95":quantile(95usize),
            "slowest":slowest.map(|t| json!({"task":t.task_id, "executor":t.executor_id,
                "durationMs":t.duration,"partition":if t.partition_id>=0 { t.partition_id } else { t.index }})),
            "spill":m.disk_bytes_spilled,"shuffle":m.shuffle_remote_bytes_read.saturating_add(m.shuffle_local_bytes_read),
            "gc":m.jvm_gc_time,"run":m.executor_run_time,
        }));
    }
    let mut result = json!({"total":total,"missing":missing});
    result["stages"] = Value::Array(rows);
    Ok(json(&result))
}

fn sample<'a>(
    st: &'a AppStore,
    key: (i32, i32),
    durations: &mut Vec<i64>,
    limit: usize,
) -> (usize, Vec<&'a TaskDataWrapper>) {
    let tasks = || {
        st.stage_tasks
            .get(&key)
            .into_iter()
            .flatten()
            .filter_map(|id| st.tasks.get(id))
            .filter(|t| t.status == "SUCCESS" && t.duration >= 0)
    };
    durations.clear();
    let mut top: Vec<&TaskDataWrapper> = Vec::with_capacity(limit + 1);
    let mut retained = 0usize;
    for t in tasks() {
        if retained < MAX_SAMPLE {
            durations.push(t.duration);
        }
        retained += 1;
        if top.len() < limit || t.duration > top[limit - 1].duration {
            let at = top.partition_point(|prev| prev.duration >= t.duration);
            top.insert(at, t);
            top.truncate(limit);
        }
    }
    // Above the cap take an evenly spaced sample in task-id order.
    // Always compute the maximum over every retained success.
    if retained > MAX_SAMPLE {
        durations.clear();
        for (i, t) in tasks().enumerate() {
            if i == durations.len() * retained / MAX_SAMPLE {
                durations.push(t.duration);
            }
        }
    }
    durations.sort_unstable();

    (retained, top)
}

pub(super) fn compact(st: &AppStore, key: (i32, i32)) -> R {
    let mut durations = Vec::new();
    let (retained, top) = sample(st, key, &mut durations, 5);
    let pct = |p: usize| durations.get(durations.len() * p / 100).copied();
    // At most one bar per horizontal pixel. Quantiles use the entire
    // duration sample. The five slowest tasks come from the full scan.
    let bars = durations.len().min(900);
    let plot: Vec<_> = (0..bars)
        .map(|i| durations[(i + 1) * durations.len() / bars - 1])
        .collect();
    Ok(json(&json!({
        "retained":retained, "sample":durations.len(),"durations":plot,
        "p50":pct(50),"p95":pct(95),"p99":pct(99),
        "slowest":top.into_iter().map(super::stage_task).collect::<Vec<_>>()
    })))
}
