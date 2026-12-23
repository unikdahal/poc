//! Resource cost estimate and core utilisation.
//!
//! Dollar figures are estimates from a price profile the operator configures
//! (`ember.cost.*`); Ember never knows what a cluster actually cost. Executor
//! size comes from the application's own configuration
//! (`spark.executor.memory` + overhead), not from the block-manager storage
//! memory that `ExecutorSummary.maxMemory` reports.

use ember_core::status::store::AppStore;
use serde::Serialize;

use crate::props::Props;

#[derive(Debug, Clone, Serialize)]
pub struct CostProfile {
    pub name: String,
    pub vcpu_hour_usd: f64,
    pub memory_gb_hour_usd: f64,
    pub spot_discount: f64,
}

impl Default for CostProfile {
    /// Roughly a general-purpose on-demand cloud VM split per vCPU and per GiB.
    /// Placeholder prices: configure real ones.
    fn default() -> Self {
        CostProfile { name: "default".into(), vcpu_hour_usd: 0.034, memory_gb_hour_usd: 0.0045, spot_discount: 0.0 }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ExecutorCost {
    pub executor_id: String,
    pub cores: i32,
    pub memory_gb: f64,
    pub hours: f64,
    pub usd: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CostEstimate {
    pub profile: CostProfile,
    pub total_usd: f64,
    pub core_hours: f64,
    pub memory_gb_hours: f64,
    pub executors: Vec<ExecutorCost>,
    pub assumptions: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Utilization {
    pub app_start_ms: i64,
    pub app_end_ms: i64,
    pub allocated_core_ms: f64,
    /// task wall time × spark.task.cpus, from executor totals (complete even
    /// when individual tasks were dropped by retention)
    pub busy_core_ms: f64,
    pub idle_fraction: f64,
    /// periods with no job running, longest first (driver-side time)
    pub driver_gaps: Vec<(i64, i64)>,
}

/// Executor container memory in GiB as YARN and Kubernetes size it: heap,
/// overhead (`max(384 MiB, factor × heap)` unless set), off-heap memory when
/// `spark.memory.offHeap.enabled`, and `spark.executor.pyspark.memory`.
fn executor_gb(p: &Props) -> f64 {
    let base = container_gb(p, "spark.executor.memory", "spark.executor.memoryOverhead", "spark.executor.memoryOverheadFactor");
    let off_heap = if p.bool_or("spark.memory.offHeap.enabled", false) { p.bytes_or("spark.memory.offHeap.size", 1, Some(0)).unwrap_or(0) } else { 0 };
    let pyspark = p.bytes_or("spark.executor.pyspark.memory", 1 << 20, Some(0)).unwrap_or(0);
    base + (off_heap + pyspark) as f64 / (1u64 << 30) as f64
}

/// Heap plus overhead in GiB (`max(384 MiB, factor × heap)` unless set).
fn container_gb(p: &Props, heap_key: &str, overhead_key: &str, factor_key: &str) -> f64 {
    let heap = p.bytes_or(heap_key, 1 << 20, Some(1 << 30)).unwrap_or(1 << 30) as f64;
    let factor: f64 = p.get(factor_key).and_then(|v| v.parse().ok()).unwrap_or(0.1);
    let overhead = match p.bytes_or(overhead_key, 1 << 20, None) {
        Some(o) => o as f64,
        None => (heap * factor).max(384.0 * 1048576.0),
    };
    (heap + overhead) / (1u64 << 30) as f64
}

pub fn app_window(store: &AppStore) -> (i64, i64) {
    let a = store.app_info.as_ref().and_then(|i| i.attempts.first());
    let start = a.map(|a| a.start_time).unwrap_or(0);
    let end = a.map(|a| if a.end_time > 0 { a.end_time } else { a.last_updated }).unwrap_or(start);
    (start, end.max(start))
}

pub fn estimate(store: &AppStore, profile: &CostProfile) -> CostEstimate {
    let p = Props::of(store);
    let (start, end) = app_window(store);
    let exec_gb = executor_gb(&p);
    let driver_gb = container_gb(&p, "spark.driver.memory", "spark.driver.memoryOverhead", "spark.driver.memoryOverheadFactor");
    let driver_cores = p.i64_or("spark.driver.cores", 1) as i32;
    let mut out = vec![];
    for e in store.executors.values() {
        let add = e.add_time.max(start);
        let rem = e.remove_time.unwrap_or(end).min(end.max(add));
        let hours = (rem - add).max(0) as f64 / 3_600_000.0;
        let (cores, gb) = if e.id == "driver" { (e.total_cores.max(driver_cores), driver_gb) } else { (e.total_cores, exec_gb) };
        // drivers run on on-demand capacity; the spot discount is for executors
        let discount = if e.id == "driver" { 0.0 } else { profile.spot_discount };
        let usd = hours * (cores as f64 * profile.vcpu_hour_usd + gb * profile.memory_gb_hour_usd) * (1.0 - discount);
        out.push(ExecutorCost { executor_id: e.id.clone(), cores, memory_gb: gb, hours, usd });
    }
    let total_usd = out.iter().map(|e| e.usd).sum();
    let core_hours = out.iter().map(|e| e.hours * e.cores as f64).sum();
    let memory_gb_hours = out.iter().map(|e| e.hours * e.memory_gb).sum();
    let assumptions = vec![
        format!(
            "price profile '{}': ${}/vCPU-hour, ${}/GiB-hour, spot discount {:.0}% on executors",
            profile.name,
            profile.vcpu_hour_usd,
            profile.memory_gb_hour_usd,
            profile.spot_discount * 100.0
        ),
        format!("executor container {exec_gb:.2} GiB (spark.executor.memory {} + overhead + off-heap + PySpark memory)", p.display("spark.executor.memory")),
        "executor lifetime from add/remove events; executors still alive are counted to the app's end".into(),
        "cluster-manager, storage and network charges are not included".into(),
    ];
    CostEstimate { profile: profile.clone(), total_usd, core_hours, memory_gb_hours, executors: out, assumptions }
}

pub fn utilization(store: &AppStore) -> Utilization {
    let p = Props::of(store);
    let cpus = p.i64_or("spark.task.cpus", 1).max(1) as f64;
    let (start, end) = app_window(store);
    let mut allocated = 0f64;
    let mut busy = 0f64;
    // the driver runs no tasks unless it is the only executor (local mode)
    let only_driver = store.executors.values().all(|e| e.id == "driver");
    for e in store.executors.values().filter(|e| only_driver || e.id != "driver") {
        let add = e.add_time.max(start);
        let rem = e.remove_time.unwrap_or(end).min(end.max(add));
        allocated += (rem - add).max(0) as f64 * e.total_cores as f64;
        busy += e.total_duration as f64 * cpus;
    }
    // job intervals -> gaps where no job ran
    let mut iv: Vec<(i64, i64)> = store
        .jobs
        .values()
        .filter_map(|j| j.info.submission_time.map(|s| (s, j.info.completion_time.unwrap_or(end))))
        .collect();
    iv.sort();
    let mut gaps = vec![];
    let mut cursor = start;
    for (s, e) in iv {
        if s > cursor {
            gaps.push((cursor, s));
        }
        cursor = cursor.max(e);
    }
    if end > cursor {
        gaps.push((cursor, end));
    }
    gaps.sort_by_key(|(a, b)| std::cmp::Reverse(b - a));
    gaps.truncate(5);
    let idle = if allocated > 0.0 { ((allocated - busy) / allocated).clamp(0.0, 1.0) } else { 0.0 };
    Utilization { app_start_ms: start, app_end_ms: end, allocated_core_ms: allocated, busy_core_ms: busy, idle_fraction: idle, driver_gaps: gaps }
}

#[derive(Debug, Clone, Serialize)]
pub struct UtilBucket {
    pub t: i64,
    pub allocated_cores: f64,
    pub busy_cores: f64,
}

/// Allocated vs busy cores per time bucket, from retained tasks.
pub fn utilization_series(store: &AppStore, bucket_ms: i64) -> Vec<UtilBucket> {
    let (start, end) = app_window(store);
    let bucket_ms = bucket_ms.max(1);
    let span = end.saturating_sub(start);
    let n = (span / bucket_ms).saturating_add(1).clamp(1, 20_000) as usize;
    let bucket_ms = (span / n as i64).max(bucket_ms);
    let cpus = Props::of(store).i64_or("spark.task.cpus", 1).max(1) as f64;
    let mut alloc = vec![0f64; n + 1];
    let mut busy = vec![0f64; n + 1];
    // Walks buckets, never time: a damaged log can hold any time at all, and
    // the work must not depend on how far apart two of them are.
    let add = |v: &mut Vec<f64>, a: i64, b: i64, w: f64| {
        let (a, b) = (a.max(start) as i128 - start as i128, b.min(end) as i128 - start as i128);
        if b <= a {
            return;
        }
        let width = bucket_ms as i128;
        let first = (a / width).min(v.len() as i128) as usize;
        let last = ((b - 1) / width + 1).min(v.len() as i128) as usize;
        for (i, x) in v.iter_mut().enumerate().take(last).skip(first) {
            let from = i as i128 * width;
            let part = b.min(from + width) - a.max(from);
            *x += w * part as f64 / width as f64;
        }
    };
    for e in store.executors.values() {
        add(&mut alloc, e.add_time, e.remove_time.unwrap_or(end), e.total_cores as f64);
    }
    for t in store.tasks.values() {
        if t.duration > 0 {
            add(&mut busy, t.launch_time, t.launch_time.saturating_add(t.duration), cpus);
        }
    }
    (0..n).map(|i| UtilBucket { t: start.saturating_add((i as i64).saturating_mul(bucket_ms)), allocated_cores: alloc[i], busy_cores: busy[i] }).collect()
}
