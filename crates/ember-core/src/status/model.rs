//! API data classes (`org.apache.spark.status.api.v1`) and their JSON encoding.
//! Field order, omission of absent options and map orders follow Spark's
//! Jackson output exactly.

use serde_json::{Map, Value};

use super::metrics::{ExecutorMetrics, TaskMetrics, EXECUTOR_METRIC_NAMES};
use crate::compat::javafmt::iso_gmt;
use crate::compat::scala_order::{immutable_order, ScalaHash};

/// Small builder for insertion-ordered JSON objects.
#[derive(Default, serde::Serialize, serde::Deserialize)]
pub struct Obj(pub Map<String, Value>);

impl Obj {
    pub fn new() -> Self {
        Obj(Map::new())
    }
    pub fn put(mut self, k: &str, v: impl Into<Value>) -> Self {
        self.0.insert(k.to_string(), v.into());
        self
    }
    pub fn opt(self, k: &str, v: Option<impl Into<Value>>) -> Self {
        match v {
            Some(v) => self.put(k, v),
            None => self,
        }
    }
    pub fn date(self, k: &str, ms: i64) -> Self {
        self.put(k, iso_gmt(ms))
    }
    pub fn opt_date(self, k: &str, ms: Option<i64>) -> Self {
        match ms {
            Some(ms) => self.date(k, ms),
            None => self,
        }
    }
    pub fn build(self) -> Value {
        Value::Object(self.0)
    }
}

pub fn f64v(f: f64) -> Value {
    match serde_json::Number::from_f64(f) {
        Some(n) => Value::Number(n),
        None => Value::String(crate::compat::javafmt::java_double_to_string(f)),
    }
}

/// Serialize a Scala immutable Map built by inserting `entries` in order.
pub fn scala_map<K: ScalaHash + ToString, V: Clone + Into<Value>>(entries: &[(K, V)]) -> Value {
    let keys: Vec<&K> = entries.iter().map(|(k, _)| k).collect();
    let order = immutable_order_refs(&keys);
    let mut m = Map::new();
    for i in order {
        m.insert(entries[i].0.to_string(), entries[i].1.clone().into());
    }
    Value::Object(m)
}

fn immutable_order_refs<K: ScalaHash>(keys: &[&K]) -> Vec<usize> {
    struct H(i32);
    impl ScalaHash for H {
        fn scala_hash(&self) -> i32 {
            self.0
        }
    }
    let hs: Vec<H> = keys.iter().map(|k| H(k.scala_hash())).collect();
    immutable_order(&hs)
}

/// A Scala immutable `Map` value: entries in insertion order plus the logic to
/// iterate it the way Scala does.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct SMap<K, V> {
    pub entries: Vec<(K, V)>,
}

impl<K: PartialEq + Clone + ScalaHash, V: Clone> SMap<K, V> {
    pub fn new() -> Self {
        SMap { entries: vec![] }
    }
    pub fn from_vec(entries: Vec<(K, V)>) -> Self {
        // `.toMap` keeps the last value of duplicate keys at the first position
        let mut m = SMap::new();
        for (k, v) in entries {
            m.insert(k, v);
        }
        m
    }
    pub fn insert(&mut self, k: K, v: V) {
        if let Some(e) = self.entries.iter_mut().find(|e| e.0 == k) {
            e.1 = v;
        } else {
            self.entries.push((k, v));
        }
    }
    pub fn get(&self, k: &K) -> Option<&V> {
        self.entries.iter().find(|e| &e.0 == k).map(|e| &e.1)
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    /// Entries in Scala iteration order.
    pub fn iter_scala(&self) -> Vec<&(K, V)> {
        let keys: Vec<&K> = self.entries.iter().map(|e| &e.0).collect();
        immutable_order_refs(&keys).into_iter().map(|i| &self.entries[i]).collect()
    }
}

impl<K: PartialEq + Clone + ScalaHash + ToString, V: Clone + Into<Value>> SMap<K, V> {
    pub fn to_json(&self) -> Value {
        let mut m = Map::new();
        for (k, v) in self.iter_scala() {
            m.insert(k.to_string(), v.clone().into());
        }
        Value::Object(m)
    }
}

pub fn str_pairs_json(p: &[(String, String)]) -> Value {
    Value::Array(p.iter().map(|(a, b)| Value::Array(vec![a.clone().into(), b.clone().into()])).collect())
}

pub fn executor_metrics_json(m: &ExecutorMetrics) -> Value {
    let mut o = Map::new();
    for (i, n) in EXECUTOR_METRIC_NAMES.iter().enumerate() {
        o.insert(n.to_string(), m.values[i].into());
    }
    Value::Object(o)
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ApplicationAttemptInfo {
    pub attempt_id: Option<String>,
    pub start_time: i64,
    pub end_time: i64,
    pub last_updated: i64,
    pub duration: i64,
    pub spark_user: String,
    pub completed: bool,
    pub app_spark_version: String,
}

impl ApplicationAttemptInfo {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .opt("attemptId", self.attempt_id.clone())
            .date("startTime", self.start_time)
            .date("endTime", self.end_time)
            .date("lastUpdated", self.last_updated)
            .put("duration", self.duration)
            .put("sparkUser", self.spark_user.clone())
            .put("completed", self.completed)
            .put("appSparkVersion", self.app_spark_version.clone())
            .put("endTimeEpoch", self.end_time)
            .put("lastUpdatedEpoch", self.last_updated)
            .put("startTimeEpoch", self.start_time)
            .build()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ApplicationInfo {
    pub id: String,
    pub name: String,
    pub attempts: Vec<ApplicationAttemptInfo>,
}

impl ApplicationInfo {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .put("id", self.id.clone())
            .put("name", self.name.clone())
            .put("attempts", Value::Array(self.attempts.iter().map(|a| a.to_json()).collect()))
            .build()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AccumulableInfoApi {
    pub id: i64,
    pub name: Option<String>,
    pub update: Option<String>,
    pub value: Option<String>,
}

impl AccumulableInfoApi {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .put("id", self.id)
            .opt("name", self.name.clone())
            .opt("update", self.update.clone())
            .opt("value", self.value.clone())
            .build()
    }
}

pub fn accums_json(a: &[AccumulableInfoApi]) -> Value {
    Value::Array(a.iter().map(|x| x.to_json()).collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum JobStatus {
    Running,
    Succeeded,
    Failed,
    Unknown,
}

impl JobStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobStatus::Running => "RUNNING",
            JobStatus::Succeeded => "SUCCEEDED",
            JobStatus::Failed => "FAILED",
            JobStatus::Unknown => "UNKNOWN",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_uppercase().as_str() {
            "RUNNING" => Some(JobStatus::Running),
            "SUCCEEDED" => Some(JobStatus::Succeeded),
            "FAILED" => Some(JobStatus::Failed),
            "UNKNOWN" => Some(JobStatus::Unknown),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct JobData {
    pub job_id: i32,
    pub name: String,
    pub description: Option<String>,
    pub submission_time: Option<i64>,
    pub completion_time: Option<i64>,
    pub stage_ids: Vec<i32>,
    pub job_group: Option<String>,
    pub job_tags: Vec<String>,
    pub status: JobStatus,
    pub num_tasks: i32,
    pub num_active_tasks: i32,
    pub num_completed_tasks: i32,
    pub num_skipped_tasks: i32,
    pub num_failed_tasks: i32,
    pub num_killed_tasks: i32,
    pub num_completed_indices: i32,
    pub num_active_stages: i32,
    pub num_completed_stages: i32,
    pub num_skipped_stages: i32,
    pub num_failed_stages: i32,
    pub killed_tasks_summary: SMap<String, i32>,
}

impl JobData {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .put("jobId", self.job_id)
            .put("name", self.name.clone())
            .opt("description", self.description.clone())
            .opt_date("submissionTime", self.submission_time)
            .opt_date("completionTime", self.completion_time)
            .put("stageIds", self.stage_ids.clone())
            .opt("jobGroup", self.job_group.clone())
            .put("jobTags", self.job_tags.clone())
            .put("status", self.status.as_str())
            .put("numTasks", self.num_tasks)
            .put("numActiveTasks", self.num_active_tasks)
            .put("numCompletedTasks", self.num_completed_tasks)
            .put("numSkippedTasks", self.num_skipped_tasks)
            .put("numFailedTasks", self.num_failed_tasks)
            .put("numKilledTasks", self.num_killed_tasks)
            .put("numCompletedIndices", self.num_completed_indices)
            .put("numActiveStages", self.num_active_stages)
            .put("numCompletedStages", self.num_completed_stages)
            .put("numSkippedStages", self.num_skipped_stages)
            .put("numFailedStages", self.num_failed_stages)
            .put("killedTasksSummary", self.killed_tasks_summary.to_json())
            .build()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct JobDataWrapper {
    pub info: JobData,
    pub skipped_stages: Vec<i32>,
    pub sql_execution_id: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum StageStatus {
    Active,
    Complete,
    Failed,
    Pending,
    Skipped,
}

impl StageStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            StageStatus::Active => "ACTIVE",
            StageStatus::Complete => "COMPLETE",
            StageStatus::Failed => "FAILED",
            StageStatus::Pending => "PENDING",
            StageStatus::Skipped => "SKIPPED",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_uppercase().as_str() {
            "ACTIVE" => Some(StageStatus::Active),
            "COMPLETE" => Some(StageStatus::Complete),
            "FAILED" => Some(StageStatus::Failed),
            "PENDING" => Some(StageStatus::Pending),
            "SKIPPED" => Some(StageStatus::Skipped),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StageData {
    pub status: StageStatus,
    pub stage_id: i32,
    pub attempt_id: i32,
    pub num_tasks: i32,
    pub num_active_tasks: i32,
    pub num_complete_tasks: i32,
    pub num_failed_tasks: i32,
    pub num_killed_tasks: i32,
    pub num_completed_indices: i32,
    pub submission_time: Option<i64>,
    pub first_task_launched_time: Option<i64>,
    pub completion_time: Option<i64>,
    pub failure_reason: Option<String>,
    pub metrics: TaskMetrics,
    pub name: String,
    pub description: Option<String>,
    pub details: String,
    pub scheduling_pool: String,
    pub rdd_ids: Vec<i32>,
    pub accumulator_updates: Vec<AccumulableInfoApi>,
    pub killed_tasks_summary: SMap<String, i32>,
    pub resource_profile_id: i32,
    pub peak_executor_metrics: Option<ExecutorMetrics>,
    pub is_shuffle_push_enabled: bool,
    pub shuffle_mergers_count: i32,
}

/// Extra, request-dependent parts of a stage response.
#[derive(Default, serde::Serialize, serde::Deserialize)]
pub struct StageExtras {
    pub tasks: Option<Value>,
    pub executor_summary: Option<Value>,
    pub speculation_summary: Option<Value>,
    pub task_metrics_distributions: Option<Value>,
    pub executor_metrics_distributions: Option<Value>,
}

impl StageData {
    pub fn to_json(&self, extras: StageExtras) -> Value {
        let m = &self.metrics;
        Obj::new()
            .put("status", self.status.as_str())
            .put("stageId", self.stage_id)
            .put("attemptId", self.attempt_id)
            .put("numTasks", self.num_tasks)
            .put("numActiveTasks", self.num_active_tasks)
            .put("numCompleteTasks", self.num_complete_tasks)
            .put("numFailedTasks", self.num_failed_tasks)
            .put("numKilledTasks", self.num_killed_tasks)
            .put("numCompletedIndices", self.num_completed_indices)
            .opt_date("submissionTime", self.submission_time)
            .opt_date("firstTaskLaunchedTime", self.first_task_launched_time)
            .opt_date("completionTime", self.completion_time)
            .opt("failureReason", self.failure_reason.clone())
            .put("executorDeserializeTime", m.executor_deserialize_time)
            .put("executorDeserializeCpuTime", m.executor_deserialize_cpu_time)
            .put("executorRunTime", m.executor_run_time)
            .put("executorCpuTime", m.executor_cpu_time)
            .put("resultSize", m.result_size)
            .put("jvmGcTime", m.jvm_gc_time)
            .put("resultSerializationTime", m.result_serialization_time)
            .put("memoryBytesSpilled", m.memory_bytes_spilled)
            .put("diskBytesSpilled", m.disk_bytes_spilled)
            .put("peakExecutionMemory", m.peak_execution_memory)
            .put("inputBytes", m.input_bytes_read)
            .put("inputRecords", m.input_records_read)
            .put("outputBytes", m.output_bytes_written)
            .put("outputRecords", m.output_records_written)
            .put("shuffleRemoteBlocksFetched", m.shuffle_remote_blocks_fetched)
            .put("shuffleLocalBlocksFetched", m.shuffle_local_blocks_fetched)
            .put("shuffleFetchWaitTime", m.shuffle_fetch_wait_time)
            .put("shuffleRemoteBytesRead", m.shuffle_remote_bytes_read)
            .put("shuffleRemoteBytesReadToDisk", m.shuffle_remote_bytes_read_to_disk)
            .put("shuffleLocalBytesRead", m.shuffle_local_bytes_read)
            .put("shuffleReadBytes", m.shuffle_read_bytes())
            .put("shuffleReadRecords", m.shuffle_records_read)
            .put("shuffleCorruptMergedBlockChunks", m.shuffle_corrupt_merged_block_chunks)
            .put("shuffleMergedFetchFallbackCount", m.shuffle_merged_fetch_fallback_count)
            .put("shuffleMergedRemoteBlocksFetched", m.shuffle_merged_remote_blocks_fetched)
            .put("shuffleMergedLocalBlocksFetched", m.shuffle_merged_local_blocks_fetched)
            .put("shuffleMergedRemoteChunksFetched", m.shuffle_merged_remote_chunks_fetched)
            .put("shuffleMergedLocalChunksFetched", m.shuffle_merged_local_chunks_fetched)
            .put("shuffleMergedRemoteBytesRead", m.shuffle_merged_remote_bytes_read)
            .put("shuffleMergedLocalBytesRead", m.shuffle_merged_local_bytes_read)
            .put("shuffleRemoteReqsDuration", m.shuffle_remote_reqs_duration)
            .put("shuffleMergedRemoteReqsDuration", m.shuffle_merged_remote_reqs_duration)
            .put("shuffleWriteBytes", m.shuffle_bytes_written)
            .put("shuffleWriteTime", m.shuffle_write_time)
            .put("shuffleWriteRecords", m.shuffle_records_written)
            .put("name", self.name.clone())
            .opt("description", self.description.clone())
            .put("details", self.details.clone())
            .put("schedulingPool", self.scheduling_pool.clone())
            .put("rddIds", self.rdd_ids.clone())
            .put("accumulatorUpdates", accums_json(&self.accumulator_updates))
            .opt("tasks", extras.tasks)
            .opt("executorSummary", extras.executor_summary)
            .opt("speculationSummary", extras.speculation_summary)
            .put("killedTasksSummary", self.killed_tasks_summary.to_json())
            .put("resourceProfileId", self.resource_profile_id)
            .opt("peakExecutorMetrics", self.peak_executor_metrics.as_ref().map(executor_metrics_json))
            .opt("taskMetricsDistributions", extras.task_metrics_distributions)
            .opt("executorMetricsDistributions", extras.executor_metrics_distributions)
            .put("isShufflePushEnabled", self.is_shuffle_push_enabled)
            .put("shuffleMergersCount", self.shuffle_mergers_count)
            .build()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StageDataWrapper {
    pub info: StageData,
    pub job_ids: Vec<i32>,
    pub locality: SMap<String, i64>,
}

impl StageDataWrapper {
    pub fn completion_time(&self) -> i64 {
        self.info.completion_time.unwrap_or(-1)
    }
}

/// `TaskDataWrapper`: the stored form of a task, with failed-task metrics
/// encoded as negative values (see `make_negative`).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskDataWrapper {
    pub task_id: i64,
    pub index: i32,
    pub attempt: i32,
    pub partition_id: i32,
    pub launch_time: i64,
    pub result_fetch_start: i64,
    pub duration: i64,
    pub executor_id: String,
    pub host: String,
    pub status: String,
    pub task_locality: String,
    pub speculative: bool,
    pub accumulator_updates: Vec<AccumulableInfoApi>,
    pub error_message: Option<String>,
    pub has_metrics: bool,
    pub m: TaskMetrics,
    pub stage_id: i32,
    pub stage_attempt_id: i32,
}

impl TaskDataWrapper {
    fn metric_value(&self, v: i64) -> i64 {
        if self.status != "SUCCESS" {
            (v + 1).abs()
        } else {
            v
        }
    }

    pub fn api_metrics(&self) -> Option<TaskMetrics> {
        if !self.has_metrics {
            return None;
        }
        let a = self.m.as_array();
        let mut r = [0i64; 34];
        for i in 0..34 {
            r[i] = self.metric_value(a[i]);
        }
        Some(TaskMetrics::from_array(r))
    }

    pub fn scheduler_delay_index(&self) -> i64 {
        if self.has_metrics {
            scheduler_delay(
                self.launch_time,
                self.result_fetch_start,
                self.duration,
                self.metric_value(self.m.executor_deserialize_time),
                self.metric_value(self.m.result_serialization_time),
                self.metric_value(self.m.executor_run_time),
            )
        } else {
            -1
        }
    }

    pub fn getting_result_time_index(&self) -> i64 {
        if self.has_metrics {
            getting_result_time(self.launch_time, self.result_fetch_start, self.duration)
        } else {
            -1
        }
    }

    pub fn completion_time(&self) -> i64 {
        self.launch_time + self.duration
    }
}

pub fn getting_result_time(launch: i64, fetch_start: i64, duration: i64) -> i64 {
    if fetch_start > 0 {
        if duration > 0 {
            launch + duration - fetch_start
        } else {
            crate::util::now_ms() - fetch_start
        }
    } else {
        0
    }
}

pub fn scheduler_delay(launch: i64, fetch_start: i64, duration: i64, deser: i64, ser: i64, run: i64) -> i64 {
    0.max(duration - run - deser - ser - getting_result_time(launch, fetch_start, duration))
}

pub fn task_metrics_json(m: &TaskMetrics) -> Value {
    Obj::new()
        .put("executorDeserializeTime", m.executor_deserialize_time)
        .put("executorDeserializeCpuTime", m.executor_deserialize_cpu_time)
        .put("executorRunTime", m.executor_run_time)
        .put("executorCpuTime", m.executor_cpu_time)
        .put("resultSize", m.result_size)
        .put("jvmGcTime", m.jvm_gc_time)
        .put("resultSerializationTime", m.result_serialization_time)
        .put("memoryBytesSpilled", m.memory_bytes_spilled)
        .put("diskBytesSpilled", m.disk_bytes_spilled)
        .put("peakExecutionMemory", m.peak_execution_memory)
        .put(
            "inputMetrics",
            Obj::new().put("bytesRead", m.input_bytes_read).put("recordsRead", m.input_records_read).build(),
        )
        .put(
            "outputMetrics",
            Obj::new()
                .put("bytesWritten", m.output_bytes_written)
                .put("recordsWritten", m.output_records_written)
                .build(),
        )
        .put(
            "shuffleReadMetrics",
            Obj::new()
                .put("remoteBlocksFetched", m.shuffle_remote_blocks_fetched)
                .put("localBlocksFetched", m.shuffle_local_blocks_fetched)
                .put("fetchWaitTime", m.shuffle_fetch_wait_time)
                .put("remoteBytesRead", m.shuffle_remote_bytes_read)
                .put("remoteBytesReadToDisk", m.shuffle_remote_bytes_read_to_disk)
                .put("localBytesRead", m.shuffle_local_bytes_read)
                .put("recordsRead", m.shuffle_records_read)
                .put("remoteReqsDuration", m.shuffle_remote_reqs_duration)
                .put(
                    "shufflePushReadMetrics",
                    Obj::new()
                        .put("corruptMergedBlockChunks", m.shuffle_corrupt_merged_block_chunks)
                        .put("mergedFetchFallbackCount", m.shuffle_merged_fetch_fallback_count)
                        .put("remoteMergedBlocksFetched", m.shuffle_merged_remote_blocks_fetched)
                        .put("localMergedBlocksFetched", m.shuffle_merged_local_blocks_fetched)
                        .put("remoteMergedChunksFetched", m.shuffle_merged_remote_chunks_fetched)
                        .put("localMergedChunksFetched", m.shuffle_merged_local_chunks_fetched)
                        .put("remoteMergedBytesRead", m.shuffle_merged_remote_bytes_read)
                        .put("localMergedBytesRead", m.shuffle_merged_local_bytes_read)
                        .put("remoteMergedReqsDuration", m.shuffle_merged_remote_reqs_duration)
                        .build(),
                )
                .build(),
        )
        .put(
            "shuffleWriteMetrics",
            Obj::new()
                .put("bytesWritten", m.shuffle_bytes_written)
                .put("writeTime", m.shuffle_write_time)
                .put("recordsWritten", m.shuffle_records_written)
                .build(),
        )
        .build()
}

/// `v1.TaskData` as returned by the API (after `constructTaskDataList`).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskData {
    pub task_id: i64,
    pub index: i32,
    pub attempt: i32,
    pub partition_id: i32,
    pub launch_time: i64,
    pub result_fetch_start: Option<i64>,
    pub duration: Option<i64>,
    pub executor_id: String,
    pub host: String,
    pub status: String,
    pub task_locality: String,
    pub speculative: bool,
    pub accumulator_updates: Vec<AccumulableInfoApi>,
    pub error_message: Option<String>,
    pub task_metrics: Option<TaskMetrics>,
    pub executor_logs: SMap<String, String>,
    pub scheduler_delay: i64,
    pub getting_result_time: i64,
}

impl TaskData {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .put("taskId", self.task_id)
            .put("index", self.index)
            .put("attempt", self.attempt)
            .put("partitionId", self.partition_id)
            .date("launchTime", self.launch_time)
            .opt_date("resultFetchStart", self.result_fetch_start)
            .opt("duration", self.duration)
            .put("executorId", self.executor_id.clone())
            .put("host", self.host.clone())
            .put("status", self.status.clone())
            .put("taskLocality", self.task_locality.clone())
            .put("speculative", self.speculative)
            .put("accumulatorUpdates", accums_json(&self.accumulator_updates))
            .opt("errorMessage", self.error_message.clone())
            .opt("taskMetrics", self.task_metrics.as_ref().map(task_metrics_json))
            .put("executorLogs", self.executor_logs.to_json())
            .put("schedulerDelay", self.scheduler_delay)
            .put("gettingResultTime", self.getting_result_time)
            .build()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MemoryMetrics {
    pub used_on_heap_storage_memory: i64,
    pub used_off_heap_storage_memory: i64,
    pub total_on_heap_storage_memory: i64,
    pub total_off_heap_storage_memory: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ExecutorSummary {
    pub id: String,
    pub host_port: String,
    pub is_active: bool,
    pub rdd_blocks: i32,
    pub memory_used: i64,
    pub disk_used: i64,
    pub total_cores: i32,
    pub max_tasks: i32,
    pub active_tasks: i32,
    pub failed_tasks: i32,
    pub completed_tasks: i32,
    pub total_tasks: i32,
    pub total_duration: i64,
    pub total_gc_time: i64,
    pub total_input_bytes: i64,
    pub total_shuffle_read: i64,
    pub total_shuffle_write: i64,
    pub is_excluded: bool,
    pub max_memory: i64,
    pub add_time: i64,
    pub remove_time: Option<i64>,
    pub remove_reason: Option<String>,
    pub executor_logs: SMap<String, String>,
    pub memory_metrics: Option<MemoryMetrics>,
    pub excluded_in_stages: Vec<i32>,
    pub peak_memory_metrics: Option<ExecutorMetrics>,
    pub attributes: SMap<String, String>,
    pub resources: SMap<String, Value>,
    pub resource_profile_id: i32,
}

impl ExecutorSummary {
    pub fn to_json(&self) -> Value {
        let excluded = scala_set_json(&self.excluded_in_stages, true);
        Obj::new()
            .put("id", self.id.clone())
            .put("hostPort", self.host_port.clone())
            .put("isActive", self.is_active)
            .put("rddBlocks", self.rdd_blocks)
            .put("memoryUsed", self.memory_used)
            .put("diskUsed", self.disk_used)
            .put("totalCores", self.total_cores)
            .put("maxTasks", self.max_tasks)
            .put("activeTasks", self.active_tasks)
            .put("failedTasks", self.failed_tasks)
            .put("completedTasks", self.completed_tasks)
            .put("totalTasks", self.total_tasks)
            .put("totalDuration", self.total_duration)
            .put("totalGCTime", self.total_gc_time)
            .put("totalInputBytes", self.total_input_bytes)
            .put("totalShuffleRead", self.total_shuffle_read)
            .put("totalShuffleWrite", self.total_shuffle_write)
            .put("isBlacklisted", self.is_excluded)
            .put("maxMemory", self.max_memory)
            .date("addTime", self.add_time)
            .opt_date("removeTime", self.remove_time)
            .opt("removeReason", self.remove_reason.clone())
            .put("executorLogs", self.executor_logs.to_json())
            .opt(
                "memoryMetrics",
                self.memory_metrics.as_ref().map(|m| {
                    Obj::new()
                        .put("usedOnHeapStorageMemory", m.used_on_heap_storage_memory)
                        .put("usedOffHeapStorageMemory", m.used_off_heap_storage_memory)
                        .put("totalOnHeapStorageMemory", m.total_on_heap_storage_memory)
                        .put("totalOffHeapStorageMemory", m.total_off_heap_storage_memory)
                        .build()
                }),
            )
            .put("blacklistedInStages", excluded.clone())
            .opt("peakMemoryMetrics", self.peak_memory_metrics.as_ref().map(executor_metrics_json))
            .put("attributes", self.attributes.to_json())
            .put("resources", self.resources.to_json())
            .put("resourceProfileId", self.resource_profile_id)
            .put("isExcluded", self.is_excluded)
            .put("excludedInStages", excluded)
            .build()
    }

    /// `Utils.parseHostPort(hostPort)._1`
    pub fn host(&self) -> String {
        match self.host_port.rfind(':') {
            Some(i) if !self.host_port.starts_with('[') || self.host_port[..i].ends_with(']') => self.host_port[..i].to_string(),
            _ => self.host_port.clone(),
        }
    }
}

/// `excludedInStages` is a `TreeSet` (sorted).
fn scala_set_json(v: &[i32], sorted: bool) -> Value {
    let mut v = v.to_vec();
    if sorted {
        v.sort();
    }
    Value::Array(v.into_iter().map(Value::from).collect())
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ExecutorStageSummary {
    pub task_time: i64,
    pub failed_tasks: i32,
    pub succeeded_tasks: i32,
    pub killed_tasks: i32,
    pub input_bytes: i64,
    pub input_records: i64,
    pub output_bytes: i64,
    pub output_records: i64,
    pub shuffle_read: i64,
    pub shuffle_read_records: i64,
    pub shuffle_write: i64,
    pub shuffle_write_records: i64,
    pub memory_bytes_spilled: i64,
    pub disk_bytes_spilled: i64,
    pub is_excluded: bool,
    pub peak_memory_metrics: Option<ExecutorMetrics>,
}

impl ExecutorStageSummary {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .put("taskTime", self.task_time)
            .put("failedTasks", self.failed_tasks)
            .put("succeededTasks", self.succeeded_tasks)
            .put("killedTasks", self.killed_tasks)
            .put("inputBytes", self.input_bytes)
            .put("inputRecords", self.input_records)
            .put("outputBytes", self.output_bytes)
            .put("outputRecords", self.output_records)
            .put("shuffleRead", self.shuffle_read)
            .put("shuffleReadRecords", self.shuffle_read_records)
            .put("shuffleWrite", self.shuffle_write)
            .put("shuffleWriteRecords", self.shuffle_write_records)
            .put("memoryBytesSpilled", self.memory_bytes_spilled)
            .put("diskBytesSpilled", self.disk_bytes_spilled)
            .put("isBlacklistedForStage", self.is_excluded)
            .opt("peakMemoryMetrics", self.peak_memory_metrics.as_ref().map(executor_metrics_json))
            .put("isExcludedForStage", self.is_excluded)
            .build()
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct SpeculationStageSummary {
    pub num_tasks: i32,
    pub num_active_tasks: i32,
    pub num_completed_tasks: i32,
    pub num_failed_tasks: i32,
    pub num_killed_tasks: i32,
}

impl SpeculationStageSummary {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .put("numTasks", self.num_tasks)
            .put("numActiveTasks", self.num_active_tasks)
            .put("numCompletedTasks", self.num_completed_tasks)
            .put("numFailedTasks", self.num_failed_tasks)
            .put("numKilledTasks", self.num_killed_tasks)
            .build()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RddDataDistribution {
    pub address: String,
    pub memory_used: i64,
    pub memory_remaining: i64,
    pub disk_used: i64,
    pub on_heap_memory_used: Option<i64>,
    pub off_heap_memory_used: Option<i64>,
    pub on_heap_memory_remaining: Option<i64>,
    pub off_heap_memory_remaining: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RddPartitionInfo {
    pub block_name: String,
    pub storage_level: String,
    pub memory_used: i64,
    pub disk_used: i64,
    pub executors: Vec<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RddStorageInfo {
    pub id: i32,
    pub name: String,
    pub num_partitions: i32,
    pub num_cached_partitions: i32,
    pub storage_level: String,
    pub memory_used: i64,
    pub disk_used: i64,
    pub data_distribution: Option<Vec<RddDataDistribution>>,
    pub partitions: Option<Vec<RddPartitionInfo>>,
}

impl RddStorageInfo {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .put("id", self.id)
            .put("name", self.name.clone())
            .put("numPartitions", self.num_partitions)
            .put("numCachedPartitions", self.num_cached_partitions)
            .put("storageLevel", self.storage_level.clone())
            .put("memoryUsed", self.memory_used)
            .put("diskUsed", self.disk_used)
            .opt(
                "dataDistribution",
                self.data_distribution.as_ref().map(|d| {
                    Value::Array(
                        d.iter()
                            .map(|x| {
                                Obj::new()
                                    .put("address", x.address.clone())
                                    .put("memoryUsed", x.memory_used)
                                    .put("memoryRemaining", x.memory_remaining)
                                    .put("diskUsed", x.disk_used)
                                    .opt("onHeapMemoryUsed", x.on_heap_memory_used)
                                    .opt("offHeapMemoryUsed", x.off_heap_memory_used)
                                    .opt("onHeapMemoryRemaining", x.on_heap_memory_remaining)
                                    .opt("offHeapMemoryRemaining", x.off_heap_memory_remaining)
                                    .build()
                            })
                            .collect(),
                    )
                }),
            )
            .opt(
                "partitions",
                self.partitions.as_ref().map(|p| {
                    Value::Array(
                        p.iter()
                            .map(|x| {
                                Obj::new()
                                    .put("blockName", x.block_name.clone())
                                    .put("storageLevel", x.storage_level.clone())
                                    .put("memoryUsed", x.memory_used)
                                    .put("diskUsed", x.disk_used)
                                    .put("executors", x.executors.clone())
                                    .build()
                            })
                            .collect(),
                    )
                }),
            )
            .build()
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ResourceProfileInfo {
    pub id: i32,
    pub executor_resources: Vec<(String, crate::events::ResourceRequest)>,
    pub task_resources: Vec<(String, crate::events::ResourceRequest)>,
}

impl ResourceProfileInfo {
    pub fn to_json(&self) -> Value {
        let ex: Vec<(String, Value)> = self
            .executor_resources
            .iter()
            .map(|(k, r)| {
                (
                    k.clone(),
                    Obj::new()
                        .put("resourceName", r.name.clone())
                        .put("amount", r.amount_long)
                        .put("discoveryScript", r.discovery_script.clone())
                        .put("vendor", r.vendor.clone())
                        .build(),
                )
            })
            .collect();
        let tk: Vec<(String, Value)> = self
            .task_resources
            .iter()
            .map(|(k, r)| (k.clone(), Obj::new().put("resourceName", r.name.clone()).put("amount", f64v(r.amount_double)).build()))
            .collect();
        Obj::new()
            .put("id", self.id)
            .put("executorResources", scala_map(&ex))
            .put("taskResources", scala_map(&tk))
            .build()
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct EnvironmentInfo {
    pub java_version: Option<String>,
    pub java_home: Option<String>,
    pub scala_version: Option<String>,
    pub spark_properties: Vec<(String, String)>,
    pub hadoop_properties: Vec<(String, String)>,
    pub system_properties: Vec<(String, String)>,
    pub metrics_properties: Vec<(String, String)>,
    pub classpath_entries: Vec<(String, String)>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ProcessSummary {
    pub id: String,
    pub host_port: String,
    pub is_active: bool,
    pub total_cores: i32,
    pub add_time: i64,
    pub process_logs: SMap<String, String>,
}

impl ProcessSummary {
    pub fn to_json(&self) -> Value {
        Obj::new()
            .put("id", self.id.clone())
            .put("hostPort", self.host_port.clone())
            .put("isActive", self.is_active)
            .put("totalCores", self.total_cores)
            .date("addTime", self.add_time)
            .put("processLogs", self.process_logs.to_json())
            .build()
    }
}
