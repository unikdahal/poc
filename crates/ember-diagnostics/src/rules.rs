//! Deterministic bottleneck rules. Every finding carries the numbers that
//! triggered it (`evidence`) and a recommendation that is phrased as what to
//! try, because a log shows symptoms, not causes.
//!
//! GC time is reported as a metric only; Ember does not recommend GC tuning.

use std::sync::LazyLock;

use ember_core::status::model::{StageStatus, TaskDataWrapper};
use ember_core::status::store::AppStore;
use regex::Regex;
use serde::Serialize;
use serde_json::json;

use crate::cost::{self, CostProfile};
use crate::plan::{self, PlanView};
use crate::props::{self, Props, fmt_bytes, fmt_ms};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Severity {
    Info,
    Warn,
    Critical,
}

impl Severity {
    pub fn as_str(&self) -> &'static str {
        match self {
            Severity::Info => "INFO",
            Severity::Warn => "WARN",
            Severity::Critical => "CRITICAL",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Category {
    Skew,
    Spill,
    Gc,
    Oom,
    SmallFiles,
    Idle,
    Broadcast,
    Streaming,
}

impl Category {
    pub fn as_str(&self) -> &'static str {
        match self {
            Category::Skew => "SKEW",
            Category::Spill => "SPILL",
            Category::Gc => "GC",
            Category::Oom => "OOM",
            Category::SmallFiles => "SMALL_FILES",
            Category::Idle => "IDLE",
            Category::Broadcast => "BROADCAST",
            Category::Streaming => "STREAMING",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Finding {
    pub id: String,
    pub category: Category,
    pub severity: Severity,
    pub stage_id: Option<i32>,
    pub stage_attempt_id: Option<i32>,
    pub sql_execution_id: Option<i64>,
    pub title: String,
    pub evidence: serde_json::Value,
    pub recommendation: String,
    pub estimated_savings_pct: Option<f64>,
}

/// Thresholds from the Ember spec (section 2.5.1).
#[derive(Debug, Clone)]
pub struct Thresholds {
    pub skew_min_tasks: usize,
    pub skew_min_p99_ms: i64,
    pub skew_ratio: f64,
    pub spill_bytes: i64,
    pub gc_fraction: f64,
    pub gc_min_run_ms: i64,
    pub small_files_min: i64,
    pub small_file_avg_bytes: i64,
    pub idle_fraction: f64,
    pub idle_min_app_ms: i64,
    pub broadcast_side_bytes: i64,
}

impl Default for Thresholds {
    fn default() -> Self {
        Thresholds {
            skew_min_tasks: 20,
            skew_min_p99_ms: 30_000,
            skew_ratio: 5.0,
            spill_bytes: 100 << 20,
            gc_fraction: 0.15,
            gc_min_run_ms: 60_000,
            small_files_min: 1000,
            small_file_avg_bytes: 8 << 20,
            idle_fraction: 0.40,
            idle_min_app_ms: 120_000,
            broadcast_side_bytes: 100 << 20,
        }
    }
}

fn fid(cat: Category, scope: &str) -> String {
    format!("{}-{:08x}", cat.as_str().to_ascii_lowercase(), xxhash_rust::xxh3::xxh3_64(scope.as_bytes()) as u32)
}

/// Spark's `taskSummary` index rule: `min((q * n).toLong, n - 1)` on sorted values.
pub fn quantile(sorted: &[i64], q: f64) -> i64 {
    if sorted.is_empty() {
        return 0;
    }
    let i = ((q * sorted.len() as f64) as usize).min(sorted.len() - 1);
    sorted[i]
}

fn successful(store: &AppStore, key: (i32, i32)) -> Vec<&TaskDataWrapper> {
    store.tasks_of_stage(key).into_iter().filter(|t| t.status == "SUCCESS").collect()
}

fn shuffle_read(t: &TaskDataWrapper) -> i64 {
    t.api_metrics().map(|m| m.shuffle_remote_bytes_read + m.shuffle_local_bytes_read).unwrap_or(0)
}

fn stage_label(store: &AppStore, key: (i32, i32)) -> String {
    let name = store.stages.get(&key).map(|s| s.info.name.clone()).unwrap_or_default();
    let short = name.split_whitespace().next().unwrap_or("").to_string();
    if key.1 > 0 { format!("stage {}.{} ({short})", key.0, key.1) } else { format!("stage {} ({short})", key.0) }
}

/// Latest attempt of every stage that ran.
fn stage_keys(store: &AppStore) -> Vec<(i32, i32)> {
    let mut latest: std::collections::BTreeMap<i32, i32> = std::collections::BTreeMap::new();
    for (s, a) in store.stages.keys() {
        let e = latest.entry(*s).or_insert(*a);
        if *a > *e {
            *e = *a;
        }
    }
    latest
        .into_iter()
        .filter(|k| store.stages.get(k).is_some_and(|s| s.info.status != StageStatus::Skipped && s.info.status != StageStatus::Pending))
        .collect()
}

/// Whether a stage's tasks are skewed: the slowest task (not the 99th
/// percentile, which in a 200-task stage is the second slowest and misses a
/// single hot-key partition) ran long and far above the median, in time or
/// in shuffle data read.
pub fn skew_signal(p50: i64, max: i64, s50: i64, smax: i64, th: &Thresholds) -> bool {
    max > th.skew_min_p99_ms && (max as f64 / p50.max(1) as f64 > th.skew_ratio || smax as f64 / s50.max(1) as f64 > th.skew_ratio)
}

pub fn skew(store: &AppStore, p: &Props, th: &Thresholds) -> Vec<Finding> {
    let mut out = vec![];
    for key in stage_keys(store) {
        let tasks = successful(store, key);
        if tasks.len() < th.skew_min_tasks {
            continue;
        }
        let mut d: Vec<i64> = tasks.iter().map(|t| t.duration).collect();
        d.sort_unstable();
        let mut sr: Vec<i64> = tasks.iter().map(|t| shuffle_read(t)).collect();
        sr.sort_unstable();
        let (p50, p99, max) = (quantile(&d, 0.5), quantile(&d, 0.99), *d.last().unwrap());
        let (s50, s99) = (quantile(&sr, 0.5), quantile(&sr, 0.99));
        let smax = sr.last().copied().unwrap_or(0);
        let dur_ratio = p99 as f64 / p50.max(1) as f64;
        let shuffle_ratio = s99 as f64 / s50.max(1) as f64;
        if !skew_signal(p50, max, s50, smax, th) {
            continue;
        }
        let mut stragglers: Vec<&&TaskDataWrapper> = tasks.iter().collect();
        stragglers.sort_by_key(|t| std::cmp::Reverse(t.duration));
        // did the slowest task read much more shuffle data than the median?
        // If not, it is a slow executor or node rather than a hot key
        let data_skew = stragglers.first().is_some_and(|t| shuffle_read(t) as f64 > th.skew_ratio * s50.max(1) as f64);
        let top: Vec<serde_json::Value> = stragglers
            .iter()
            .take(5)
            .map(|t| json!({"taskId": t.task_id, "index": t.index, "executorId": t.executor_id, "durationMs": t.duration, "shuffleReadBytes": shuffle_read(t)}))
            .collect();
        let aqe = p.bool_or("spark.sql.adaptive.enabled", true);
        let skew_join = p.bool_or("spark.sql.adaptive.skewJoin.enabled", true);
        let rec = if !data_skew {
            "The slowest task read no more shuffle data than the others, so this is a slow executor or node rather than a hot key: check that executor's GC time and host, or enable spark.speculation so Spark re-runs stragglers elsewhere.".to_string()
        } else if !aqe {
            "Enable adaptive execution: spark.sql.adaptive.enabled=true and spark.sql.adaptive.skewJoin.enabled=true, so Spark splits oversized shuffle partitions at join time.".to_string()
        } else if !skew_join {
            "Enable spark.sql.adaptive.skewJoin.enabled=true so AQE splits the oversized partitions.".to_string()
        } else {
            "AQE skew-join handling was already on, so the skew is either not in a join or below spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes. Look at the key distribution of this stage's shuffle; salting the hot key(s) is the usual fix.".to_string()
        };
        let sev = if max as f64 / p50.max(1) as f64 > 20.0 && max > 300_000 { Severity::Critical } else { Severity::Warn };
        let stage_ms = store.stages.get(&key).and_then(|s| Some(s.info.completion_time? - s.info.first_task_launched_time?)).unwrap_or(max);
        // if the slowest tasks ran at p99 instead, the stage could end this much sooner (upper bound)
        let savings = if stage_ms > 0 { Some(((max - p99.max(p50)) as f64 / stage_ms as f64 * 100.0).clamp(0.0, 100.0)) } else { None };
        out.push(Finding {
            id: fid(Category::Skew, &format!("{key:?}")),
            category: Category::Skew,
            severity: sev,
            stage_id: Some(key.0),
            stage_attempt_id: Some(key.1),
            sql_execution_id: None,
            title: format!(
                "{} in {}: slowest task {} vs median {} ({:.1}×)",
                if data_skew { "Skewed tasks" } else { "Straggler task" },
                stage_label(store, key),
                fmt_ms(max as f64),
                fmt_ms(p50 as f64),
                max as f64 / p50.max(1) as f64
            ),
            evidence: json!({
                "tasks": tasks.len(),
                "durationMs": {"p50": p50, "p99": p99, "max": max},
                "shuffleReadBytes": {"p50": s50, "p99": s99, "max": sr.last().copied().unwrap_or(0)},
                "durationRatioP99P50": dur_ratio,
                "durationRatioMaxP50": max as f64 / p50.max(1) as f64,
                "shuffleRatioP99P50": shuffle_ratio,
                "shuffleRatioMaxP50": smax as f64 / s50.max(1) as f64,
                "hotKey": data_skew,
                "stragglers": top,
                "config": {"spark.sql.adaptive.enabled": p.display("spark.sql.adaptive.enabled"), "spark.sql.adaptive.skewJoin.enabled": p.display("spark.sql.adaptive.skewJoin.enabled")},
            }),
            recommendation: rec,
            estimated_savings_pct: savings,
        });
    }
    out
}

pub fn spill(store: &AppStore, p: &Props, th: &Thresholds) -> Vec<Finding> {
    let mut out = vec![];
    for key in stage_keys(store) {
        let s = &store.stages[&key].info;
        let m = &s.metrics;
        if m.disk_bytes_spilled <= th.spill_bytes {
            continue;
        }
        let peak = successful(store, key).iter().filter_map(|t| t.api_metrics()).map(|m| m.peak_execution_memory).max().unwrap_or(0);
        let shuffle_in = m.shuffle_remote_bytes_read + m.shuffle_local_bytes_read;
        let parts = p.i64_or("spark.sql.shuffle.partitions", 200);
        let rec = if shuffle_in > 0 {
            // heuristic target of ~128 MiB of shuffle input per partition
            let target = ((shuffle_in as f64 / (128u64 << 20) as f64).ceil() as i64).max(parts * 2);
            format!(
                "This stage spills while reading {} of shuffle data in {} tasks. Try more, smaller partitions (spark.sql.shuffle.partitions {} → ~{}, a ~128 MiB-per-partition heuristic; with AQE also check spark.sql.adaptive.advisoryPartitionSizeInBytes), or more memory per task (spark.executor.memory {}).",
                fmt_bytes(shuffle_in as f64),
                s.num_tasks,
                parts,
                target,
                p.display("spark.executor.memory")
            )
        } else {
            format!(
                "Give each task more execution memory: raise spark.executor.memory ({}) or lower spark.executor.cores ({}) so fewer tasks share the heap, or split the input into more partitions.",
                p.display("spark.executor.memory"),
                p.display("spark.executor.cores")
            )
        };
        let sev = if m.disk_bytes_spilled > 10 << 30 { Severity::Critical } else { Severity::Warn };
        out.push(Finding {
            id: fid(Category::Spill, &format!("{key:?}")),
            category: Category::Spill,
            severity: sev,
            stage_id: Some(key.0),
            stage_attempt_id: Some(key.1),
            sql_execution_id: None,
            title: format!("{} spilled {} to disk", stage_label(store, key), fmt_bytes(m.disk_bytes_spilled as f64)),
            evidence: json!({
                "diskBytesSpilled": m.disk_bytes_spilled,
                "memoryBytesSpilled": m.memory_bytes_spilled,
                "peakExecutionMemoryMaxTask": peak,
                "shuffleReadBytes": shuffle_in,
                "inputBytes": m.input_bytes_read,
                "tasks": s.num_tasks,
                "config": {"spark.sql.shuffle.partitions": p.display("spark.sql.shuffle.partitions"), "spark.executor.memory": p.display("spark.executor.memory")},
            }),
            recommendation: rec,
            estimated_savings_pct: None,
        });
    }
    out
}

pub fn gc(store: &AppStore, p: &Props, th: &Thresholds) -> Vec<Finding> {
    let mut out = vec![];
    for key in stage_keys(store) {
        let m = &store.stages[&key].info.metrics;
        if m.executor_run_time < th.gc_min_run_ms {
            continue;
        }
        let frac = m.jvm_gc_time as f64 / m.executor_run_time.max(1) as f64;
        if frac <= th.gc_fraction {
            continue;
        }
        // worst executors by GC share within this stage
        let mut per: std::collections::BTreeMap<&str, (i64, i64)> = std::collections::BTreeMap::new();
        for t in successful(store, key) {
            if let Some(tm) = t.api_metrics() {
                let e = per.entry(t.executor_id.as_str()).or_default();
                e.0 += tm.jvm_gc_time;
                e.1 += tm.executor_run_time;
            }
        }
        let mut worst: Vec<(&str, f64, i64)> = per.iter().filter(|(_, v)| v.1 > 0).map(|(k, v)| (*k, v.0 as f64 / v.1 as f64, v.0)).collect();
        worst.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
        worst.truncate(5);
        out.push(Finding {
            id: fid(Category::Gc, &format!("{key:?}")),
            category: Category::Gc,
            severity: if frac > 0.30 { Severity::Critical } else { Severity::Warn },
            stage_id: Some(key.0),
            stage_attempt_id: Some(key.1),
            sql_execution_id: None,
            title: format!("{}: {:.0}% of task time in JVM GC", stage_label(store, key), frac * 100.0),
            evidence: json!({
                "gcTimeMs": m.jvm_gc_time,
                "executorRunTimeMs": m.executor_run_time,
                "gcFraction": frac,
                "worstExecutors": worst.iter().map(|(e, f, g)| json!({"executorId": e, "gcFraction": f, "gcTimeMs": g})).collect::<Vec<_>>(),
            }),
            recommendation: format!(
                "High GC time usually means too much live data per task. Reduce memory pressure per task: more partitions for this stage, fewer concurrent tasks per executor (spark.executor.cores {}), or less cached data on the heap.",
                p.display("spark.executor.cores")
            ),
            estimated_savings_pct: Some((frac - th.gc_fraction).max(0.0) * 100.0),
        });
    }
    out
}

/// Executor-loss reasons that mean the memory limit was hit: exit 137
/// (SIGKILL from the OOM killer or the cluster manager's memory check),
/// Kubernetes' OOMKilled, YARN's physical/virtual memory messages, JVM
/// OutOfMemoryError. Exit 143 is SIGTERM (scale-down, preemption, a normal
/// stop) and "Container killed on request" is YARN preemption: neither is
/// memory.
static OOM: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)exit (code|status):? ?(is )?137\b|sigkill|outofmemory|out of memory|\boom(killed)?\b|(beyond|exceeding) (the )?(physical |virtual )?memory limits?|killed by external signal").unwrap()
});

pub fn oom(store: &AppStore, p: &Props) -> Vec<Finding> {
    let lost: Vec<_> = store
        .executors
        .values()
        .filter(|e| e.remove_reason.as_deref().is_some_and(|r| OOM.is_match(r)))
        .collect();
    if lost.is_empty() {
        return vec![];
    }
    let failed_tasks = store.tasks.values().filter(|t| t.error_message.as_deref().is_some_and(|m| m.contains("ExecutorLostFailure"))).count();
    vec![Finding {
        id: fid(Category::Oom, "executors"),
        category: Category::Oom,
        severity: Severity::Critical,
        stage_id: None,
        stage_attempt_id: None,
        sql_execution_id: None,
        title: format!("{} executor(s) killed for exceeding memory", lost.len()),
        evidence: json!({
            "executors": lost.iter().take(20).map(|e| json!({"executorId": e.id, "host": e.host_port, "removeTime": e.remove_time, "reason": e.remove_reason})).collect::<Vec<_>>(),
            "tasksLostWithExecutors": failed_tasks,
            "config": {
                "spark.executor.memory": p.display("spark.executor.memory"),
                "spark.executor.memoryOverhead": p.display("spark.executor.memoryOverhead"),
                "spark.executor.cores": p.display("spark.executor.cores"),
            },
        }),
        recommendation: format!(
            "Containers were killed by the cluster manager, which usually means off-heap use (shuffle buffers, Python workers, native libraries) exceeded the overhead allowance. Raise spark.executor.memoryOverhead (now {}) or run fewer tasks per executor (spark.executor.cores {}).",
            p.display("spark.executor.memoryOverhead"),
            p.display("spark.executor.cores")
        ),
        estimated_savings_pct: None,
    }]
}

/// Structured Streaming runs whose input arrives faster than they process it
/// (median over the last 20 batches with data; at least 5 such batches).
pub fn streaming(store: &AppStore) -> Vec<Finding> {
    let mut out = vec![];
    for q in store.streaming.values() {
        let Some(b) = ember_core::status::streaming::falling_behind(q, 5, 1.2) else { continue };
        let name = q.name.clone().unwrap_or_else(|| q.id.clone());
        // where the newest batch spends its time, other than the whole trigger
        let slowest = q.progress.back().and_then(|p| p.durations_ms.iter().filter(|(k, _)| k != "triggerExecution").max_by_key(|(_, v)| *v).cloned());
        let ratio = b.input_rps / b.processed_rps.max(f64::MIN_POSITIVE);
        let mut rec = format!(
            "Rows arrive at about {:.0}/s and are processed at {:.0}/s, so the backlog grows with every batch. ",
            b.input_rps, b.processed_rps
        );
        if let Some((part, ms)) = &slowest {
            rec.push_str(&format!("Most of a batch goes to {part} ({ms} ms in the newest one); start there. "));
        }
        rec.push_str(
            "Give the query more parallelism (executors, or more partitions for its shuffles and state), or bound each batch \
             (maxOffsetsPerTrigger / maxFilesPerTrigger) so batches stay short while it catches up.",
        );
        out.push(Finding {
            id: fid(Category::Streaming, &q.run_id),
            category: Category::Streaming,
            severity: if q.active && ratio >= 2.0 { Severity::Critical } else { Severity::Warn },
            stage_id: None,
            stage_attempt_id: None,
            sql_execution_id: None,
            title: format!("Streaming query {name} falls behind its input"),
            evidence: json!({
                "queryId": q.id,
                "runId": q.run_id,
                "active": q.active,
                "batches": b.batches,
                "inputRowsPerSecond": b.input_rps,
                "processedRowsPerSecond": b.processed_rps,
                "maxOffsetsBehindLatest": b.max_offsets_behind,
                "slowestPart": slowest.map(|(k, v)| json!({"name": k, "ms": v})),
            }),
            recommendation: rec,
            estimated_savings_pct: None,
        });
    }
    out
}

pub fn small_files(store: &AppStore, views: &[PlanView], th: &Thresholds) -> Vec<Finding> {
    let mut out = vec![];
    for v in views {
        for n in v.nodes() {
            if !plan::is_scan(&n.name) {
                continue;
            }
            let files = v.metric(n, "number of files read").unwrap_or(0);
            let bytes = v.metric(n, "size of files read").unwrap_or(0);
            if files < th.small_files_min || files == 0 || bytes / files >= th.small_file_avg_bytes {
                continue;
            }
            let table = plan::scan_table(n).unwrap_or_else(|| "(unnamed scan)".into());
            let fmt = n.desc.to_ascii_lowercase();
            // the scan's description names the source; a V2 BatchScan may be
            // Iceberg, Delta, Hudi or plain files, so only what it says counts
            let rec = if fmt.contains("iceberg") {
                format!("Compact the table: CALL <catalog>.system.rewrite_data_files('{table}').")
            } else if fmt.contains("delta") {
                format!("Compact the table: OPTIMIZE {table}.")
            } else if fmt.contains("hudi") {
                format!("Compact the table with Hudi clustering: CALL run_clustering(table => '{table}').")
            } else {
                "Compact the files at the source (fewer, larger files), or fix the writer that produced them, e.g. repartition before writing.".to_string()
            };
            out.push(Finding {
                id: fid(Category::SmallFiles, &format!("{}:{}", v.exec.execution_id, n.id)),
                category: Category::SmallFiles,
                severity: if files >= 10 * th.small_files_min { Severity::Critical } else { Severity::Warn },
                stage_id: None,
                stage_attempt_id: None,
                sql_execution_id: Some(v.exec.execution_id),
                title: format!("Query {} read {} files averaging {} from {}", v.exec.execution_id, files, fmt_bytes(bytes as f64 / files as f64), table),
                evidence: json!({"table": table, "filesRead": files, "bytesRead": bytes, "avgFileBytes": bytes / files, "node": n.name, "metadataTimeMs": v.metric(n, "metadata time")}),
                recommendation: rec,
                estimated_savings_pct: None,
            });
        }
    }
    let _ = store;
    out
}

pub fn idle(store: &AppStore, p: &Props, th: &Thresholds, profile: &CostProfile) -> Vec<Finding> {
    let u = cost::utilization(store);
    if u.app_end_ms - u.app_start_ms < th.idle_min_app_ms || u.allocated_core_ms <= 0.0 || u.idle_fraction <= th.idle_fraction {
        return vec![];
    }
    let est = cost::estimate(store, profile);
    let wasted_core_h = (u.allocated_core_ms - u.busy_core_ms) / 3_600_000.0;
    let wasted_usd = est.total_usd * u.idle_fraction;
    let gap_ms: i64 = u.driver_gaps.iter().map(|(a, b)| b - a).sum();
    let dyn_alloc = p.bool_or("spark.dynamicAllocation.enabled", false);
    let rec = if gap_ms as f64 > 0.5 * (u.app_end_ms - u.app_start_ms) as f64 {
        format!(
            "Most idle time falls between jobs ({} with no job running): the driver is the bottleneck (collects, Python/driver-side work, or waiting on external systems). {}",
            fmt_ms(gap_ms as f64),
            if dyn_alloc { "" } else { "Dynamic allocation (spark.dynamicAllocation.enabled=true) would release executors during those gaps." }
        )
    } else if !dyn_alloc {
        "Executors sat idle while jobs ran. Enable dynamic allocation (spark.dynamicAllocation.enabled=true with shuffle tracking or an external shuffle service) or request fewer executors.".to_string()
    } else {
        format!(
            "Dynamic allocation is on but executors still idled; consider a shorter spark.dynamicAllocation.executorIdleTimeout ({}) or a lower maxExecutors.",
            p.display("spark.dynamicAllocation.executorIdleTimeout")
        )
    };
    vec![Finding {
        id: fid(Category::Idle, "app"),
        category: Category::Idle,
        severity: if u.idle_fraction > 0.7 && wasted_core_h > 1.0 { Severity::Critical } else { Severity::Warn },
        stage_id: None,
        stage_attempt_id: None,
        sql_execution_id: None,
        title: format!("{:.0}% of allocated core time was idle ({:.1} core-hours, ≈${:.2})", u.idle_fraction * 100.0, wasted_core_h, wasted_usd),
        evidence: json!({
            "allocatedCoreHours": u.allocated_core_ms / 3_600_000.0,
            "busyCoreHours": u.busy_core_ms / 3_600_000.0,
            "idleFraction": u.idle_fraction,
            "wastedUsdEstimate": wasted_usd,
            "longestGapsWithoutJobs": u.driver_gaps.iter().map(|(a, b)| json!({"from": a, "to": b, "ms": b - a})).collect::<Vec<_>>(),
            "config": {"spark.dynamicAllocation.enabled": p.display("spark.dynamicAllocation.enabled")},
        }),
        recommendation: rec,
        estimated_savings_pct: Some(u.idle_fraction * 100.0),
    }]
}

/// Join type of a `SortMergeJoin` from its description
/// ("SortMergeJoin [k#1], [k#2], LeftOuter").
fn join_type(desc: &str) -> &'static str {
    for t in ["LeftOuter", "RightOuter", "FullOuter", "LeftSemi", "LeftAnti", "ExistenceJoin", "Cross"] {
        if desc.contains(t) {
            return t;
        }
    }
    "Inner"
}

/// Which side Spark may broadcast for a join type (0 = left, 1 = right):
/// the preserved side of an outer join and the probe side of a semi/anti
/// join cannot be the build side.
pub fn can_broadcast(join: &str, side: usize) -> bool {
    match join {
        "Inner" | "Cross" => true,
        "LeftOuter" | "LeftSemi" | "LeftAnti" | "ExistenceJoin" => side == 1,
        "RightOuter" => side == 0,
        _ => false,
    }
}

pub fn broadcast(views: &[PlanView], p: &Props, th: &Thresholds) -> Vec<Finding> {
    let threshold = props::broadcast_threshold(p);
    let mut out = vec![];
    for v in views {
        for n in v.nodes() {
            if !n.name.starts_with("SortMergeJoin") {
                continue;
            }
            let join = join_type(&n.desc);
            // shuffled bytes of each side (left, right), -1 when not measured
            let sides: Vec<i64> = v
                .children(n.id)
                .iter()
                .map(|c| {
                    let ex = v.node(*c).filter(|x| x.name.starts_with("Exchange")).or_else(|| v.find_below(*c, |x| x.name.starts_with("Exchange")));
                    ex.and_then(|x| v.metric(x, "data size")).unwrap_or(-1)
                })
                .collect();
            if sides.len() != 2 || sides.iter().any(|s| *s < 0) {
                continue;
            }
            let Some((side, small)) = (0..2).filter(|i| can_broadcast(join, *i)).map(|i| (i, sides[i])).min_by_key(|x| x.1) else { continue };
            if small >= th.broadcast_side_bytes {
                continue;
            }
            let which = if side == 0 { "left" } else { "right" };
            let suggest = ((small as f64 * 2.0) / (1 << 20) as f64).ceil().max(10.0) as i64;
            let (title, rec) = match threshold {
                None => (
                    format!("Query {} sort-merge joined a {} side with broadcast joins disabled", v.exec.execution_id, fmt_bytes(small as f64)),
                    format!(
                        "spark.sql.autoBroadcastJoinThreshold is -1, so this {join} join shuffled and sorted both sides although its {which} side is only {} (shuffled bytes). Re-enable it (e.g. {suggest}m) or add a /*+ BROADCAST(t) */ hint on that side.",
                        fmt_bytes(small as f64)
                    ),
                ),
                Some(t) if small as u64 > t => (
                    format!("Query {} sort-merge joined a {} side, just above the broadcast threshold", v.exec.execution_id, fmt_bytes(small as f64)),
                    format!(
                        "The {which} side of this {join} join is {} (shuffled bytes), above spark.sql.autoBroadcastJoinThreshold ({}). Raising the threshold to {suggest}m, or a /*+ BROADCAST(t) */ hint on that side, lets Spark broadcast it instead of shuffling and sorting both sides, if the driver and executors have the memory to hold it.",
                        fmt_bytes(small as f64),
                        fmt_bytes(t as f64)
                    ),
                ),
                Some(t) => (
                    format!("Query {} sort-merge joined a {} side that fits the broadcast threshold", v.exec.execution_id, fmt_bytes(small as f64)),
                    format!(
                        "The {which} side of this {join} join is only {} (shuffled bytes), under spark.sql.autoBroadcastJoinThreshold ({}), yet Spark planned a sort-merge join. The planner sizes tables from their statistics before the query runs, so missing or stale statistics are the usual cause: run ANALYZE TABLE … COMPUTE STATISTICS on that table, or add a /*+ BROADCAST(t) */ hint.",
                        fmt_bytes(small as f64),
                        fmt_bytes(t as f64)
                    ),
                ),
            };
            out.push(Finding {
                id: fid(Category::Broadcast, &format!("{}:{}", v.exec.execution_id, n.id)),
                category: Category::Broadcast,
                severity: Severity::Warn,
                stage_id: None,
                stage_attempt_id: None,
                sql_execution_id: Some(v.exec.execution_id),
                title,
                evidence: json!({"join": n.desc.chars().take(300).collect::<String>(), "joinType": join, "buildSide": which, "sideShuffleBytes": sides, "spark.sql.autoBroadcastJoinThreshold": p.display("spark.sql.autoBroadcastJoinThreshold")}),
                recommendation: rec,
                estimated_savings_pct: None,
            });
        }
    }
    out
}

#[cfg(test)]
mod rule_tests {
    use super::*;

    #[test]
    fn one_hot_partition_is_skew() {
        let th = Thresholds::default();
        // 199 tasks of 5 s and one of 45 min: p99 is 5 s, the maximum is not
        assert!(skew_signal(5_000, 2_700_000, 64 << 20, 64 << 20, &th));
        // uniformly slow stage: not skew
        assert!(!skew_signal(60_000, 70_000, 64 << 20, 70 << 20, &th));
        // short stage: not worth a finding
        assert!(!skew_signal(100, 20_000, 1, 100, &th));
    }

    #[test]
    fn broadcast_build_sides() {
        assert!(can_broadcast("Inner", 0) && can_broadcast("Inner", 1));
        assert!(!can_broadcast("LeftOuter", 0) && can_broadcast("LeftOuter", 1));
        assert!(can_broadcast("RightOuter", 0) && !can_broadcast("RightOuter", 1));
        assert!(!can_broadcast("LeftAnti", 0) && can_broadcast("LeftSemi", 1));
        assert!(!can_broadcast("FullOuter", 0) && !can_broadcast("FullOuter", 1));
        assert_eq!(join_type("SortMergeJoin [a#1], [b#2], LeftOuter"), "LeftOuter");
        assert_eq!(join_type("SortMergeJoin [a#1], [b#2], Inner"), "Inner");
    }

    #[test]
    fn oom_reasons() {
        for r in ["Container killed by YARN for exceeding physical memory limits", "exited with exit code 137(SIGKILL, possible container OOM)", "Reason: OOMKilled", "java.lang.OutOfMemoryError: Java heap space"] {
            assert!(OOM.is_match(r), "{r}");
        }
        for r in ["Container killed on request. Exit code is 143", "Executor decommissioned", "Bloom filter room"] {
            assert!(!OOM.is_match(r), "{r}");
        }
    }
}
