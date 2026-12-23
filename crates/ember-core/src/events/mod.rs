//! Typed Spark listener events, parsed from event-log JSON lines exactly the way
//! `org.apache.spark.util.JsonProtocol` reads them (including its defaults and
//! quirks).

mod fast;

use serde::Deserialize;
use sonic_rs::{JsonContainerTrait, JsonNumberTrait, JsonValueTrait};

pub type Value = sonic_rs::Value;
use std::collections::HashMap;

use crate::status::metrics::ExecutorMetrics;

pub type Props = Option<Vec<(String, String)>>;

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct StorageLevel {
    pub use_disk: bool,
    pub use_memory: bool,
    pub use_off_heap: bool,
    pub deserialized: bool,
    pub replication: i32,
}

impl StorageLevel {
    pub fn is_valid(&self) -> bool {
        (self.use_memory || self.use_disk) && self.replication > 0
    }
    /// `StorageLevel.description`
    pub fn description(&self) -> String {
        let mut r = String::new();
        if self.use_disk {
            r.push_str("Disk ");
        }
        if self.use_memory {
            r.push_str(if self.use_off_heap { "Memory (off heap) " } else { "Memory " });
        }
        r.push_str(if self.deserialized { "Deserialized " } else { "Serialized " });
        r.push_str(&format!("{}x Replicated", self.replication));
        r
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RddInfo {
    pub id: i32,
    pub name: String,
    pub scope: Option<String>,
    pub callsite: String,
    pub parent_ids: Vec<i32>,
    pub storage_level: StorageLevel,
    pub barrier: bool,
    pub num_partitions: i32,
    pub deterministic_level: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum AccValue {
    Long(i64),
    Str(String),
    /// Anything else (e.g. block status lists); only its text form is used.
    Other(String),
}

impl AccValue {
    /// `value.toString` as used by `LiveEntityHelpers.accuValuetoString`.
    pub fn to_display(&self) -> String {
        match self {
            AccValue::Long(l) => l.to_string(),
            AccValue::Str(s) => s.clone(),
            AccValue::Other(s) => s.clone(),
        }
    }
    pub fn as_long(&self) -> Option<i64> {
        match self {
            AccValue::Long(l) => Some(*l),
            AccValue::Str(s) => s.trim().parse().ok(),
            AccValue::Other(_) => None,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AccumulableInfo {
    pub id: i64,
    pub name: Option<String>,
    pub update: Option<AccValue>,
    pub value: Option<AccValue>,
    pub internal: bool,
    pub count_failed_values: bool,
    pub metadata: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StageInfo {
    pub stage_id: i32,
    pub attempt_id: i32,
    pub name: String,
    pub num_tasks: i32,
    pub rdd_infos: Vec<RddInfo>,
    pub parent_ids: Vec<i32>,
    pub details: String,
    pub submission_time: Option<i64>,
    pub completion_time: Option<i64>,
    pub failure_reason: Option<String>,
    /// insertion-ordered; Spark keeps these in a mutable.HashMap keyed by id
    pub accumulables: Vec<AccumulableInfo>,
    pub resource_profile_id: i32,
    pub is_shuffle_push_enabled: bool,
    pub shuffle_merger_count: i32,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskInfo {
    pub task_id: i64,
    pub index: i32,
    pub attempt: i32,
    pub partition_id: i32,
    pub launch_time: i64,
    pub executor_id: String,
    pub host: String,
    pub locality: String,
    pub speculative: bool,
    pub getting_result_time: i64,
    pub finish_time: i64,
    pub failed: bool,
    pub killed: bool,
    pub accumulables: Vec<AccumulableInfo>,
}

impl TaskInfo {
    pub fn finished(&self) -> bool {
        self.finish_time != 0
    }
    pub fn successful(&self) -> bool {
        self.finished() && !self.failed && !self.killed
    }
    pub fn getting_result(&self) -> bool {
        self.getting_result_time != 0
    }
    pub fn duration(&self) -> i64 {
        self.finish_time - self.launch_time
    }
    pub fn status(&self) -> &'static str {
        if !self.finished() {
            if self.getting_result() {
                "GET RESULT"
            } else {
                "RUNNING"
            }
        } else if self.failed {
            "FAILED"
        } else if self.killed {
            "KILLED"
        } else {
            "SUCCESS"
        }
    }
}

/// Raw task metrics as reported in an event (the v1 API shape).
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct EventTaskMetrics {
    pub executor_deserialize_time: i64,
    pub executor_deserialize_cpu_time: i64,
    pub executor_run_time: i64,
    pub executor_cpu_time: i64,
    pub result_size: i64,
    pub jvm_gc_time: i64,
    pub result_serialization_time: i64,
    pub memory_bytes_spilled: i64,
    pub disk_bytes_spilled: i64,
    pub peak_execution_memory: i64,
    pub input_bytes_read: i64,
    pub input_records_read: i64,
    pub output_bytes_written: i64,
    pub output_records_written: i64,
    pub sr_remote_blocks_fetched: i64,
    pub sr_local_blocks_fetched: i64,
    pub sr_fetch_wait_time: i64,
    pub sr_remote_bytes_read: i64,
    pub sr_remote_bytes_read_to_disk: i64,
    pub sr_local_bytes_read: i64,
    pub sr_records_read: i64,
    pub sr_remote_reqs_duration: i64,
    pub sp_corrupt_merged_block_chunks: i64,
    pub sp_merged_fetch_fallback_count: i64,
    pub sp_remote_merged_blocks_fetched: i64,
    pub sp_local_merged_blocks_fetched: i64,
    pub sp_remote_merged_chunks_fetched: i64,
    pub sp_local_merged_chunks_fetched: i64,
    pub sp_remote_merged_bytes_read: i64,
    pub sp_local_merged_bytes_read: i64,
    pub sp_remote_merged_reqs_duration: i64,
    pub sw_bytes_written: i64,
    pub sw_write_time: i64,
    pub sw_records_written: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum TaskEndReason {
    Success,
    Resubmitted,
    FetchFailed {
        bm: Option<(String, String, i32)>,
        shuffle_id: i32,
        map_id: i64,
        map_index: i32,
        reduce_id: i32,
        message: String,
    },
    ExceptionFailure {
        class_name: String,
        description: Option<String>,
        stack_trace: Vec<String>,
        full_stack_trace: Option<String>,
    },
    TaskResultLost,
    TaskKilled { reason: String },
    TaskCommitDenied { job_id: i32, partition_id: i32, attempt: i32 },
    ExecutorLostFailure { exec_id: String, exit_caused_by_app: bool, reason: Option<String> },
    UnknownReason,
}

impl TaskEndReason {
    pub fn to_error_string(&self) -> Option<String> {
        Some(match self {
            TaskEndReason::Success => return None,
            TaskEndReason::Resubmitted => "Resubmitted (resubmitted due to lost executor)".into(),
            TaskEndReason::FetchFailed { bm, shuffle_id, map_id, map_index, reduce_id, message } => {
                let bm_s = match bm {
                    None => "null".to_string(),
                    Some((e, h, p)) => format!("BlockManagerId({e}, {h}, {p}, None)"),
                };
                let mi = if *map_index == i32::MIN { "Unknown".to_string() } else { map_index.to_string() };
                format!(
                    "FetchFailed({bm_s}, shuffleId={shuffle_id}, mapIndex={mi}, mapId={map_id}, reduceId={reduce_id}, message=\n{message}\n)"
                )
            }
            TaskEndReason::ExceptionFailure { class_name, description, stack_trace, full_stack_trace } => {
                match full_stack_trace {
                    Some(f) => f.clone(),
                    None => {
                        let desc = description.clone().unwrap_or_default();
                        let st = stack_trace.iter().map(|s| format!("        {s}")).collect::<Vec<_>>().join("\n");
                        format!("{class_name}: {desc}\n{st}")
                    }
                }
            }
            TaskEndReason::TaskResultLost => "TaskResultLost (result lost from block manager)".into(),
            TaskEndReason::TaskKilled { reason } => format!("TaskKilled ({reason})"),
            TaskEndReason::TaskCommitDenied { job_id, partition_id, attempt } => format!(
                "TaskCommitDenied (Driver denied task commit) for job: {job_id}, partition: {partition_id}, attemptNumber: {attempt}"
            ),
            TaskEndReason::ExecutorLostFailure { exec_id, exit_caused_by_app, reason } => {
                let b = if *exit_caused_by_app {
                    "caused by one of the running tasks"
                } else {
                    "unrelated to the running tasks"
                };
                format!(
                    "ExecutorLostFailure (executor {exec_id} exited {b}){}",
                    reason.as_ref().map(|r| format!(" Reason: {r}")).unwrap_or_default()
                )
            }
            TaskEndReason::UnknownReason => "UnknownReason".into(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct SqlPlanMetric {
    pub name: String,
    #[serde(rename = "accumulatorId")]
    pub accumulator_id: i64,
    #[serde(rename = "metricType")]
    pub metric_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct SparkPlanInfo {
    #[serde(rename = "nodeName")]
    pub node_name: String,
    #[serde(rename = "simpleString")]
    pub simple_string: String,
    #[serde(default)]
    pub children: Vec<SparkPlanInfo>,
    #[serde(default)]
    pub metrics: Vec<SqlPlanMetric>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ResourceRequest {
    pub name: String,
    pub amount_long: i64,
    pub amount_double: f64,
    pub discovery_script: String,
    pub vendor: String,
}

#[derive(Debug, Clone)]
// Parsed once per line and consumed at once; boxing the large variants
// would add an allocation per event on the replay path.
#[allow(clippy::large_enum_variant)]
pub enum Event {
    LogStart { version: String },
    ApplicationStart {
        name: String,
        id: Option<String>,
        time: i64,
        user: String,
        attempt_id: Option<String>,
        driver_logs: Option<Vec<(String, String)>>,
        driver_attributes: Option<Vec<(String, String)>>,
    },
    ApplicationEnd { time: i64 },
    EnvironmentUpdate { details: HashMap<String, Vec<(String, String)>> },
    ResourceProfileAdded { id: i32, executor: Vec<(String, ResourceRequest)>, task: Vec<(String, ResourceRequest)> },
    ExecutorAdded {
        time: i64,
        executor_id: String,
        host: String,
        total_cores: i32,
        log_urls: Vec<(String, String)>,
        attributes: Vec<(String, String)>,
        resources: Vec<(String, serde_json::Value)>,
        resource_profile_id: i32,
    },
    ExecutorRemoved { time: i64, executor_id: String, reason: String },
    BlockManagerAdded { time: i64, executor_id: String, host: String, port: i32, max_mem: i64, max_on_heap: Option<i64>, max_off_heap: Option<i64> },
    BlockManagerRemoved,
    JobStart { job_id: i32, time: i64, stage_ids: Vec<i32>, stage_infos: Vec<StageInfo>, properties: Props },
    /// `error`: the failure message of a failed job ("Job Result" → "Exception")
    JobEnd { job_id: i32, time: i64, succeeded: bool, error: Option<String> },
    StageSubmitted { info: StageInfo, properties: Props },
    StageCompleted { info: StageInfo },
    TaskStart { stage_id: i32, stage_attempt_id: i32, info: TaskInfo },
    TaskGettingResult { info: TaskInfo },
    TaskEnd {
        stage_id: i32,
        stage_attempt_id: i32,
        reason: TaskEndReason,
        info: TaskInfo,
        executor_metrics: ExecutorMetrics,
        metrics: EventTaskMetrics,
    },
    UnpersistRdd { rdd_id: i32 },
    ExecutorMetricsUpdate {
        exec_id: String,
        accum_updates: Vec<(i64, i32, i32, Vec<AccumulableInfo>)>,
        executor_updates: Vec<((i32, i32), ExecutorMetrics)>,
    },
    StageExecutorMetrics { exec_id: String, stage_id: i32, stage_attempt_id: i32, metrics: ExecutorMetrics },
    BlockUpdated {
        executor_id: String,
        host_port: String,
        block_id: String,
        storage_level: StorageLevel,
        mem_size: i64,
        disk_size: i64,
    },
    ExecutorExcluded { executor_id: String, excluded: bool },
    ExecutorExcludedForStage { executor_id: String, stage_id: i32, stage_attempt_id: i32 },
    NodeExcluded { host: String, excluded: bool },
    NodeExcludedForStage { host: String, stage_id: i32, stage_attempt_id: i32 },
    MiscProcessAdded { time: i64, process_id: String, host_port: String, cores: i32, logs: Vec<(String, String)> },
    SqlExecutionStart {
        execution_id: i64,
        root_execution_id: Option<i64>,
        description: String,
        details: String,
        physical_plan_description: String,
        plan: SparkPlanInfo,
        time: i64,
        modified_configs: Vec<(String, String)>,
    },
    SqlAdaptiveExecutionUpdate { execution_id: i64, physical_plan_description: String, plan: SparkPlanInfo },
    SqlAdaptiveSqlMetricUpdates { execution_id: i64, metrics: Vec<SqlPlanMetric> },
    SqlExecutionEnd { execution_id: i64, time: i64, error_message: Option<String> },
    DriverAccumUpdates { execution_id: i64, updates: Vec<(i64, i64)> },
    /// Events Kyuubi's Spark SQL engine posts to the listener bus
    /// (`SessionEvent`, `SparkOperationEvent`, ...), kept raw. Spark ignores them.
    Kyuubi { kind: String, fields: serde_json::Value },
    /// `StreamingQueryListener` events (Structured Streaming), kept raw
    Streaming { kind: String, fields: serde_json::Value },
    Other,
}

// ---------------------------------------------------------------------------
// JSON helpers mirroring JsonProtocol's extract* semantics

/// A `match`-able view of a sonic-rs value.
enum V<'a> {
    Null,
    Bool(bool),
    Num(sonic_rs::Number),
    Str(&'a str),
    Arr(&'a sonic_rs::Array),
    Obj(&'a sonic_rs::Object),
}

fn view(v: &Value) -> V<'_> {
    if let Some(s) = v.as_str() {
        V::Str(s)
    } else if let Some(n) = v.as_number() {
        V::Num(n)
    } else if let Some(o) = v.as_object() {
        V::Obj(o)
    } else if let Some(a) = v.as_array() {
        V::Arr(a)
    } else if let Some(b) = v.as_bool() {
        V::Bool(b)
    } else {
        V::Null
    }
}

fn opt_ref<'a>(v: &'a Value, k: &str) -> Option<&'a Value> {
    v.get(k).filter(|x| !x.is_null())
}
fn as_long(v: &Value) -> i64 {
    match view(v) {
        V::Num(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)).unwrap_or(0),
        V::Str(s) => s.parse().unwrap_or(0),
        _ => 0,
    }
}
fn get_long(v: &Value, k: &str) -> i64 {
    v.get(k).map(as_long).unwrap_or(0)
}
fn get_int(v: &Value, k: &str) -> i32 {
    get_long(v, k) as i32
}
fn opt_long(v: &Value, k: &str) -> Option<i64> {
    opt_ref(v, k).map(as_long)
}
fn opt_int(v: &Value, k: &str) -> Option<i32> {
    opt_long(v, k).map(|x| x as i32)
}
fn as_text(v: &Value) -> String {
    match view(v) {
        V::Str(s) => s.to_string(),
        V::Num(n) => {
            if let Some(i) = n.as_i64() {
                i.to_string()
            } else {
                crate::compat::javafmt::java_double_to_string(n.as_f64().unwrap_or(0.0))
            }
        }
        V::Bool(b) => b.to_string(),
        V::Null => "null".into(),
        _ => String::new(),
    }
}
fn get_str(v: &Value, k: &str) -> String {
    v.get(k).map(as_text).unwrap_or_default()
}
fn opt_str(v: &Value, k: &str) -> Option<String> {
    opt_ref(v, k).map(as_text)
}
fn get_bool(v: &Value, k: &str) -> bool {
    v.get(k).and_then(|b| b.as_bool()) == Some(true)
}
fn map_from_json(v: Option<&Value>) -> Vec<(String, String)> {
    match v {
        Some(x) => match x.as_object() {
            Some(m) => m.iter().map(|(k, v)| (k.to_string(), as_text(v))).collect(),
            None => vec![],
        },
        None => vec![],
    }
}
fn properties(v: &Value) -> Props {
    opt_ref(v, "Properties").map(|p| map_from_json(Some(p)))
}
fn arr(v: Option<&Value>) -> Option<&sonic_rs::Array> {
    v.and_then(|x| x.as_array())
}
fn int_list(v: Option<&Value>) -> Vec<i32> {
    arr(v).map(|a| a.iter().map(|x| as_long(x) as i32).collect()).unwrap_or_default()
}

fn storage_level(v: &Value) -> StorageLevel {
    StorageLevel {
        use_disk: get_bool(v, "Use Disk"),
        use_memory: get_bool(v, "Use Memory"),
        use_off_heap: get_bool(v, "Use Off Heap"),
        deserialized: get_bool(v, "Deserialized"),
        replication: get_int(v, "Replication"),
    }
}

fn rdd_info(v: &Value) -> RddInfo {
    RddInfo {
        id: get_int(v, "RDD ID"),
        name: get_str(v, "Name"),
        scope: opt_str(v, "Scope"),
        callsite: opt_str(v, "Callsite").unwrap_or_default(),
        parent_ids: int_list(v.get("Parent IDs")),
        storage_level: v.get("Storage Level").map(storage_level).unwrap_or_default(),
        barrier: get_bool(v, "Barrier"),
        num_partitions: get_int(v, "Number of Partitions"),
        deterministic_level: opt_str(v, "DeterministicLevel").unwrap_or_else(|| "DETERMINATE".into()),
    }
}

fn acc_value(name: &Option<String>, v: &Value) -> AccValue {
    if name.as_deref().is_some_and(|n| n.starts_with("internal.metrics.")) {
        match view(v) {
            V::Num(n) if n.is_i64() || n.is_u64() => AccValue::Long(as_long(v)),
            _ => AccValue::Other(block_list_to_string(v)),
        }
    } else {
        AccValue::Str(as_text(v))
    }
}

/// java.util.List.toString of (BlockId, BlockStatus) tuples, as Spark renders it.
fn block_list_to_string(v: &Value) -> String {
    let null = Value::new();
    match view(v) {
        V::Arr(items) => {
            let parts: Vec<String> = items
                .iter()
                .map(|b| {
                    let id = get_str(b, "Block ID");
                    let st = b.get("Status").unwrap_or(&null);
                    let lvl = st.get("Storage Level").map(storage_level).unwrap_or_default();
                    format!(
                        "({id},BlockStatus(StorageLevel({}),{},{}))",
                        storage_level_tostring(&lvl),
                        get_long(st, "Memory Size"),
                        get_long(st, "Disk Size")
                    )
                })
                .collect();
            format!("[{}]", parts.join(", "))
        }
        _ => as_text(v),
    }
}

fn storage_level_tostring(l: &StorageLevel) -> String {
    let mut parts = vec![];
    if l.use_disk {
        parts.push("disk");
    }
    if l.use_memory {
        parts.push("memory");
    }
    if l.use_off_heap {
        parts.push("offheap");
    }
    if l.deserialized {
        parts.push("deserialized");
    }
    format!("{}, {} replicas", parts.join(", "), l.replication)
}

pub fn accumulable(v: &Value) -> AccumulableInfo {
    let name = opt_str(v, "Name");
    let update = opt_ref(v, "Update").map(|u| acc_value(&name, u));
    let value = opt_ref(v, "Value").map(|u| acc_value(&name, u));
    AccumulableInfo {
        id: get_long(v, "ID"),
        update,
        value,
        internal: get_bool(v, "Internal"),
        count_failed_values: get_bool(v, "Count Failed Values"),
        metadata: opt_str(v, "Metadata"),
        name,
    }
}

fn accumulables(v: Option<&Value>) -> Vec<AccumulableInfo> {
    arr(v).map(|a| a.iter().map(accumulable).collect()).unwrap_or_default()
}

pub fn stage_info(v: &Value) -> StageInfo {
    StageInfo {
        stage_id: get_int(v, "Stage ID"),
        attempt_id: opt_int(v, "Stage Attempt ID").unwrap_or(0),
        name: get_str(v, "Stage Name"),
        num_tasks: get_int(v, "Number of Tasks"),
        rdd_infos: arr(v.get("RDD Info")).map(|a| a.iter().map(rdd_info).collect()).unwrap_or_default(),
        parent_ids: int_list(v.get("Parent IDs")),
        details: opt_str(v, "Details").unwrap_or_default(),
        submission_time: opt_long(v, "Submission Time"),
        completion_time: opt_long(v, "Completion Time"),
        failure_reason: opt_str(v, "Failure Reason"),
        accumulables: accumulables(opt_ref(v, "Accumulables")),
        resource_profile_id: opt_int(v, "Resource Profile Id").unwrap_or(0),
        is_shuffle_push_enabled: get_bool(v, "Shuffle Push Enabled"),
        shuffle_merger_count: opt_int(v, "Shuffle Push Mergers Count").unwrap_or(0),
    }
}

pub fn task_info(v: &Value) -> TaskInfo {
    TaskInfo {
        task_id: get_long(v, "Task ID"),
        index: get_int(v, "Index"),
        attempt: opt_int(v, "Attempt").unwrap_or(1),
        partition_id: opt_int(v, "Partition ID").unwrap_or(-1),
        launch_time: get_long(v, "Launch Time"),
        executor_id: get_str(v, "Executor ID"),
        host: get_str(v, "Host"),
        locality: get_str(v, "Locality"),
        speculative: get_bool(v, "Speculative"),
        getting_result_time: get_long(v, "Getting Result Time"),
        finish_time: get_long(v, "Finish Time"),
        failed: get_bool(v, "Failed"),
        killed: get_bool(v, "Killed"),
        accumulables: accumulables(opt_ref(v, "Accumulables")),
    }
}

fn task_metrics(v: Option<&Value>) -> EventTaskMetrics {
    let mut m = EventTaskMetrics::default();
    let Some(v) = v.filter(|v| !v.is_null()) else { return m };
    m.executor_deserialize_time = get_long(v, "Executor Deserialize Time");
    m.executor_deserialize_cpu_time = opt_long(v, "Executor Deserialize CPU Time").unwrap_or(0);
    m.executor_run_time = get_long(v, "Executor Run Time");
    m.executor_cpu_time = opt_long(v, "Executor CPU Time").unwrap_or(0);
    m.peak_execution_memory = opt_long(v, "Peak Execution Memory").unwrap_or(0);
    m.result_size = get_long(v, "Result Size");
    m.jvm_gc_time = get_long(v, "JVM GC Time");
    m.result_serialization_time = get_long(v, "Result Serialization Time");
    m.memory_bytes_spilled = get_long(v, "Memory Bytes Spilled");
    m.disk_bytes_spilled = get_long(v, "Disk Bytes Spilled");
    if let Some(r) = opt_ref(v, "Shuffle Read Metrics") {
        m.sr_remote_blocks_fetched = get_int(r, "Remote Blocks Fetched") as i64;
        m.sr_local_blocks_fetched = get_int(r, "Local Blocks Fetched") as i64;
        m.sr_remote_bytes_read = get_long(r, "Remote Bytes Read");
        m.sr_remote_bytes_read_to_disk = opt_long(r, "Remote Bytes Read To Disk").unwrap_or(0);
        m.sr_local_bytes_read = opt_long(r, "Local Bytes Read").unwrap_or(0);
        m.sr_fetch_wait_time = get_long(r, "Fetch Wait Time");
        m.sr_records_read = opt_long(r, "Total Records Read").unwrap_or(0);
        m.sr_remote_reqs_duration = opt_long(r, "Remote Requests Duration").unwrap_or(0);
        // JsonProtocol writes "Push Based Shuffle" but reads "Shuffle Push Read
        // Metrics", so push-based metrics are always zero after replay. Mirror it.
        if let Some(p) = opt_ref(r, "Shuffle Push Read Metrics") {
            m.sp_corrupt_merged_block_chunks = opt_long(p, "Corrupt Merged Block Chunks").unwrap_or(0);
            m.sp_merged_fetch_fallback_count = opt_long(p, "Merged Fallback Count").unwrap_or(0);
            m.sp_remote_merged_blocks_fetched = opt_long(p, "Merged Remote Blocks Fetched").unwrap_or(0);
            m.sp_local_merged_blocks_fetched = opt_long(p, "Merged Local Blocks Fetched").unwrap_or(0);
            m.sp_remote_merged_chunks_fetched = opt_long(p, "Merged Remote Chunks Fetched").unwrap_or(0);
            m.sp_local_merged_chunks_fetched = opt_long(p, "Merged Local Chunks Fetched").unwrap_or(0);
            m.sp_remote_merged_bytes_read = opt_long(p, "Merged Remote Bytes Read").unwrap_or(0);
            m.sp_local_merged_bytes_read = opt_long(p, "Merged Local Bytes Read").unwrap_or(0);
            m.sp_remote_merged_reqs_duration = opt_long(p, "Merged Remote Requests Duration").unwrap_or(0);
        }
    }
    if let Some(w) = opt_ref(v, "Shuffle Write Metrics") {
        m.sw_bytes_written = get_long(w, "Shuffle Bytes Written");
        m.sw_records_written = opt_long(w, "Shuffle Records Written").unwrap_or(0);
        m.sw_write_time = get_long(w, "Shuffle Write Time");
    }
    if let Some(o) = opt_ref(v, "Output Metrics") {
        m.output_bytes_written = get_long(o, "Bytes Written");
        m.output_records_written = opt_long(o, "Records Written").unwrap_or(0);
    }
    if let Some(i) = opt_ref(v, "Input Metrics") {
        m.input_bytes_read = get_long(i, "Bytes Read");
        m.input_records_read = opt_long(i, "Records Read").unwrap_or(0);
    }
    m
}

fn executor_metrics(v: Option<&Value>) -> ExecutorMetrics {
    let mut vals = [0i64; crate::status::metrics::NUM_EXECUTOR_METRICS];
    if let Some(v) = v.filter(|v| !v.is_null()) {
        for (i, name) in crate::status::metrics::EXECUTOR_METRIC_NAMES.iter().enumerate() {
            vals[i] = opt_long(v, name).unwrap_or(0);
        }
    }
    ExecutorMetrics::from_values(vals)
}

fn block_manager(v: Option<&Value>) -> Option<(String, String, i32)> {
    let v = v.filter(|v| !v.is_null())?;
    Some((get_str(v, "Executor ID"), get_str(v, "Host"), get_int(v, "Port")))
}

fn stack_trace(v: Option<&Value>) -> Vec<String> {
    match arr(v) {
        Some(a) => a
            .iter()
            .map(|l| {
                let cls = get_str(l, "Declaring Class");
                let m = get_str(l, "Method Name");
                let file = opt_str(l, "File Name");
                let line = get_int(l, "Line Number");
                // java.lang.StackTraceElement.toString (no module info)
                let loc = match (file, line) {
                    (_, -2) => "Native Method".to_string(),
                    (Some(f), l) if l >= 0 => format!("{f}:{l}"),
                    (Some(f), _) => f,
                    (None, _) => "Unknown Source".to_string(),
                };
                format!("{cls}.{m}({loc})")
            })
            .collect(),
        None => vec![],
    }
}

fn task_end_reason(v: &Value) -> TaskEndReason {
    match get_str(v, "Reason").as_str() {
        "Success" => TaskEndReason::Success,
        "Resubmitted" => TaskEndReason::Resubmitted,
        "FetchFailed" => TaskEndReason::FetchFailed {
            bm: block_manager(v.get("Block Manager Address")),
            shuffle_id: get_int(v, "Shuffle ID"),
            map_id: get_long(v, "Map ID"),
            map_index: opt_int(v, "Map Index").unwrap_or(i32::MIN),
            reduce_id: get_int(v, "Reduce ID"),
            message: opt_str(v, "Message").unwrap_or_else(|| "Unknown reason".into()),
        },
        "ExceptionFailure" => TaskEndReason::ExceptionFailure {
            class_name: get_str(v, "Class Name"),
            description: opt_str(v, "Description"),
            stack_trace: stack_trace(opt_ref(v, "Stack Trace")),
            full_stack_trace: opt_str(v, "Full Stack Trace"),
        },
        "TaskResultLost" => TaskEndReason::TaskResultLost,
        "TaskKilled" => TaskEndReason::TaskKilled {
            reason: opt_str(v, "Kill Reason").unwrap_or_else(|| "unknown reason".into()),
        },
        "TaskCommitDenied" => TaskEndReason::TaskCommitDenied {
            job_id: opt_int(v, "Job ID").unwrap_or(-1),
            partition_id: opt_int(v, "Partition ID").unwrap_or(-1),
            attempt: opt_int(v, "Attempt Number").unwrap_or(-1),
        },
        "ExecutorLostFailure" => TaskEndReason::ExecutorLostFailure {
            exec_id: opt_str(v, "Executor ID").unwrap_or_else(|| "Unknown".into()),
            exit_caused_by_app: opt_ref(v, "Exit Caused By App").map(|b| b.as_bool().unwrap_or(true)).unwrap_or(true),
            reason: opt_str(v, "Loss Reason"),
        },
        _ => TaskEndReason::UnknownReason,
    }
}

fn resource_requests(v: Option<&Value>) -> Vec<(String, ResourceRequest)> {
    let null = Value::new();
    match v.and_then(|x| x.as_object()) {
        Some(m) => m
            .iter()
            .map(|(k, r)| {
                let amount = r.get("Amount").unwrap_or(&null);
                (
                    k.to_string(),
                    ResourceRequest {
                        name: get_str(r, "Resource Name"),
                        amount_long: as_long(amount),
                        amount_double: amount.as_f64().unwrap_or(0.0),
                        discovery_script: get_str(r, "Discovery Script"),
                        vendor: get_str(r, "Vendor"),
                    },
                )
            })
            .collect(),
        None => vec![],
    }
}

/// Parse one event-log line. `Ok(None)` means the line is valid JSON but an
/// event the history server ignores.
pub fn parse_event(line: &str) -> Result<Event, sonic_rs::Error> {
    match fast::task_event(line) {
        Some(ev) => Ok(ev),
        None => parse_event_general(line),
    }
}

/// `parse_event` for every kind of event, through a JSON tree. Defines what
/// the shorter path for task events must return.
pub fn parse_event_general(line: &str) -> Result<Event, sonic_rs::Error> {
    match sonic_rs::from_str::<Value>(line) {
        Ok(v) => Ok(event_from_value(&v)),
        Err(e) if too_deep(&e) => parse_deep(line).ok_or(e),
        Err(e) => Err(e),
    }
}

/// sonic-rs reports its nesting limit as a syntax error and does not expose
/// the error code, so every syntax error gets the second parser; a malformed
/// line fails both and keeps sonic's error (rare: a running app's torn
/// last line).
fn too_deep(e: &sonic_rs::Error) -> bool {
    e.is_syntax()
}

/// A line nested deeper than sonic-rs accepts (255 levels): in practice the
/// `sparkPlanInfo` of a plan with more than about 125 operators (a wide
/// UNION, a long chain of joins). Spark's Jackson accepts 1000 levels. The
/// line is parsed with serde_json, the plan taken out, the now shallow rest
/// parsed as usual and the plan put back.
fn parse_deep(line: &str) -> Option<Event> {
    let mut j = serde_unbounded(line)?;
    let plan = j.as_object_mut()?.get_mut("sparkPlanInfo").map(std::mem::take);
    let rest: Value = sonic_rs::from_str(&serde_json::to_string(&j).ok()?).ok()?;
    let mut ev = event_from_value(&rest);
    if let Some(p) = plan {
        let info = serde_json::from_value(p).unwrap_or_else(|_| empty_plan());
        match &mut ev {
            Event::SqlExecutionStart { plan, .. } | Event::SqlAdaptiveExecutionUpdate { plan, .. } => *plan = info,
            _ => {}
        }
    }
    Some(ev)
}

/// serde_json parsing without its 128-level nesting limit. Event parsing runs
/// on threads with [`crate::util::DEEP_STACK`], so depth is bounded by the
/// stack, not by a counter.
fn serde_unbounded(text: &str) -> Option<serde_json::Value> {
    use serde::Deserialize;
    let mut de = serde_json::Deserializer::from_str(text);
    de.disable_recursion_limit();
    let v = serde_json::Value::deserialize(&mut de).ok()?;
    de.end().ok()?;
    Some(v)
}

/// Converts a sonic value into the serde_json model (plans, metrics: the
/// parts read through serde derives).
fn to_serde(v: &Value) -> serde_json::Value {
    sonic_rs::to_string(v).ok().and_then(|s| serde_unbounded(&s)).unwrap_or(serde_json::Value::Null)
}

fn empty_plan() -> SparkPlanInfo {
    SparkPlanInfo { node_name: String::new(), simple_string: String::new(), children: vec![], metrics: vec![] }
}

fn plan_info(v: Option<&Value>) -> SparkPlanInfo {
    v.and_then(read_as).unwrap_or_else(empty_plan)
}

/// A subtree read through its serde derive, without serde_json's nesting
/// limit and without building a second tree on the way.
fn read_as<T: serde::de::DeserializeOwned>(v: &Value) -> Option<T> {
    let text = sonic_rs::to_string(v).ok()?;
    let mut de = serde_json::Deserializer::from_str(&text);
    de.disable_recursion_limit();
    match T::deserialize(&mut de) {
        Ok(t) => Some(t),
        // a repeated key is an error above; in a tree the last one wins
        Err(_) => serde_json::from_value(to_serde(v)).ok(),
    }
}

pub fn event_from_value(v: &Value) -> Event {
    let null = Value::new();
    let null = &null;
    let name = get_str(v, "Event");
    let short = name.rsplit('.').next().unwrap_or(&name);
    match short {
        "SparkListenerLogStart" => Event::LogStart { version: get_str(v, "Spark Version") },
        "SparkListenerApplicationStart" => Event::ApplicationStart {
            name: get_str(v, "App Name"),
            id: opt_str(v, "App ID"),
            time: get_long(v, "Timestamp"),
            user: get_str(v, "User"),
            attempt_id: opt_str(v, "App Attempt ID"),
            driver_logs: opt_ref(v, "Driver Logs").map(|x| map_from_json(Some(x))),
            driver_attributes: opt_ref(v, "Driver Attributes").map(|x| map_from_json(Some(x))),
        },
        "SparkListenerApplicationEnd" => Event::ApplicationEnd { time: get_long(v, "Timestamp") },
        "SparkListenerEnvironmentUpdate" => {
            let mut details = HashMap::new();
            for k in ["JVM Information", "Spark Properties", "Hadoop Properties", "System Properties", "Metrics Properties", "Classpath Entries"] {
                details.insert(k.to_string(), map_from_json(opt_ref(v, k)));
            }
            Event::EnvironmentUpdate { details }
        }
        "SparkListenerResourceProfileAdded" => Event::ResourceProfileAdded {
            id: get_int(v, "Resource Profile Id"),
            executor: resource_requests(v.get("Executor Resource Requests")),
            task: resource_requests(v.get("Task Resource Requests")),
        },
        "SparkListenerExecutorAdded" => {
            let info = v.get("Executor Info").unwrap_or(null);
            Event::ExecutorAdded {
                time: get_long(v, "Timestamp"),
                executor_id: get_str(v, "Executor ID"),
                host: get_str(info, "Host"),
                total_cores: get_int(info, "Total Cores"),
                log_urls: map_from_json(info.get("Log Urls")),
                attributes: map_from_json(opt_ref(info, "Attributes")),
                resources: match opt_ref(info, "Resources").and_then(|r| r.as_object()) {
                    Some(m) => m.iter().map(|(k, v)| (k.to_string(), to_serde(v))).collect(),
                    None => vec![],
                },
                resource_profile_id: opt_int(info, "Resource Profile Id").unwrap_or(0),
            }
        }
        "SparkListenerExecutorRemoved" => Event::ExecutorRemoved {
            time: get_long(v, "Timestamp"),
            executor_id: get_str(v, "Executor ID"),
            reason: get_str(v, "Removed Reason"),
        },
        "SparkListenerBlockManagerAdded" => {
            let (e, h, p) = block_manager(v.get("Block Manager ID")).unwrap_or_default();
            Event::BlockManagerAdded {
                time: opt_long(v, "Timestamp").unwrap_or(-1),
                executor_id: e,
                host: h,
                port: p,
                max_mem: get_long(v, "Maximum Memory"),
                max_on_heap: opt_long(v, "Maximum Onheap Memory"),
                max_off_heap: opt_long(v, "Maximum Offheap Memory"),
            }
        }
        "SparkListenerBlockManagerRemoved" => Event::BlockManagerRemoved,
        "SparkListenerJobStart" => {
            let stage_ids = int_list(v.get("Stage IDs"));
            let stage_infos = match arr(opt_ref(v, "Stage Infos")) {
                Some(a) => a.iter().map(stage_info).collect(),
                None => stage_ids
                    .iter()
                    .map(|id| StageInfo {
                        stage_id: *id,
                        attempt_id: 0,
                        name: "unknown".into(),
                        num_tasks: 0,
                        rdd_infos: vec![],
                        parent_ids: vec![],
                        details: "unknown".into(),
                        submission_time: None,
                        completion_time: None,
                        failure_reason: None,
                        accumulables: vec![],
                        resource_profile_id: 0,
                        is_shuffle_push_enabled: false,
                        shuffle_merger_count: 0,
                    })
                    .collect(),
            };
            Event::JobStart {
                job_id: get_int(v, "Job ID"),
                time: opt_long(v, "Submission Time").unwrap_or(-1),
                stage_ids,
                stage_infos,
                properties: properties(v),
            }
        }
        "SparkListenerJobEnd" => Event::JobEnd {
            job_id: get_int(v, "Job ID"),
            time: opt_long(v, "Completion Time").unwrap_or(-1),
            succeeded: v.get("Job Result").map(|r| get_str(r, "Result") == "JobSucceeded").unwrap_or(false),
            error: v.get("Job Result").and_then(|r| r.get("Exception")).and_then(|e| opt_str(e, "Message")).filter(|m| !m.is_empty()),
        },
        "SparkListenerStageSubmitted" => Event::StageSubmitted {
            info: stage_info(v.get("Stage Info").unwrap_or(null)),
            properties: properties(v),
        },
        "SparkListenerStageCompleted" => Event::StageCompleted { info: stage_info(v.get("Stage Info").unwrap_or(null)) },
        "SparkListenerTaskStart" => Event::TaskStart {
            stage_id: get_int(v, "Stage ID"),
            stage_attempt_id: opt_int(v, "Stage Attempt ID").unwrap_or(0),
            info: task_info(v.get("Task Info").unwrap_or(null)),
        },
        "SparkListenerTaskGettingResult" => Event::TaskGettingResult { info: task_info(v.get("Task Info").unwrap_or(null)) },
        "SparkListenerTaskEnd" => {
            if opt_ref(v, "Task Info").is_none() {
                return Event::Other;
            }
            Event::TaskEnd {
                stage_id: get_int(v, "Stage ID"),
                stage_attempt_id: opt_int(v, "Stage Attempt ID").unwrap_or(0),
                reason: task_end_reason(v.get("Task End Reason").unwrap_or(null)),
                info: task_info(v.get("Task Info").unwrap_or(null)),
                executor_metrics: executor_metrics(v.get("Task Executor Metrics")),
                metrics: task_metrics(v.get("Task Metrics")),
            }
        }
        "SparkListenerUnpersistRDD" => Event::UnpersistRdd { rdd_id: get_int(v, "RDD ID") },
        "SparkListenerExecutorMetricsUpdate" => {
            let accum_updates = match arr(v.get("Metrics Updated")) {
                Some(a) => a
                    .iter()
                    .map(|u| {
                        (
                            get_long(u, "Task ID"),
                            get_int(u, "Stage ID"),
                            get_int(u, "Stage Attempt ID"),
                            accumulables(u.get("Accumulator Updates")),
                        )
                    })
                    .collect(),
                None => vec![],
            };
            let executor_updates = match arr(opt_ref(v, "Executor Metrics Updated")) {
                Some(a) => a
                    .iter()
                    .map(|u| ((get_int(u, "Stage ID"), get_int(u, "Stage Attempt ID")), executor_metrics(u.get("Executor Metrics"))))
                    .collect(),
                None => vec![],
            };
            Event::ExecutorMetricsUpdate { exec_id: get_str(v, "Executor ID"), accum_updates, executor_updates }
        }
        "SparkListenerStageExecutorMetrics" => Event::StageExecutorMetrics {
            exec_id: get_str(v, "Executor ID"),
            stage_id: get_int(v, "Stage ID"),
            stage_attempt_id: get_int(v, "Stage Attempt ID"),
            metrics: executor_metrics(v.get("Executor Metrics")),
        },
        "SparkListenerBlockUpdated" => {
            let i = v.get("Block Updated Info").unwrap_or(null);
            let (e, h, p) = block_manager(i.get("Block Manager ID")).unwrap_or_default();
            Event::BlockUpdated {
                executor_id: e,
                host_port: format!("{h}:{p}"),
                block_id: get_str(i, "Block ID"),
                storage_level: i.get("Storage Level").map(storage_level).unwrap_or_default(),
                mem_size: get_long(i, "Memory Size"),
                disk_size: get_long(i, "Disk Size"),
            }
        }
        "SparkListenerExecutorBlacklisted" | "SparkListenerExecutorExcluded" => {
            Event::ExecutorExcluded { executor_id: get_str(v, "executorId"), excluded: true }
        }
        "SparkListenerExecutorUnblacklisted" | "SparkListenerExecutorUnexcluded" => {
            Event::ExecutorExcluded { executor_id: get_str(v, "executorId"), excluded: false }
        }
        "SparkListenerExecutorBlacklistedForStage" | "SparkListenerExecutorExcludedForStage" => Event::ExecutorExcludedForStage {
            executor_id: get_str(v, "executorId"),
            stage_id: get_int(v, "stageId"),
            stage_attempt_id: get_int(v, "stageAttemptId"),
        },
        "SparkListenerNodeBlacklisted" | "SparkListenerNodeExcluded" => Event::NodeExcluded { host: get_str(v, "hostId"), excluded: true },
        "SparkListenerNodeUnblacklisted" | "SparkListenerNodeUnexcluded" => Event::NodeExcluded { host: get_str(v, "hostId"), excluded: false },
        "SparkListenerNodeBlacklistedForStage" | "SparkListenerNodeExcludedForStage" => Event::NodeExcludedForStage {
            host: get_str(v, "hostId"),
            stage_id: get_int(v, "stageId"),
            stage_attempt_id: get_int(v, "stageAttemptId"),
        },
        "SparkListenerMiscellaneousProcessAdded" => {
            let info = v.get("info").unwrap_or(null);
            Event::MiscProcessAdded {
                time: get_long(v, "time"),
                process_id: get_str(v, "processId"),
                host_port: get_str(info, "hostPort"),
                cores: get_int(info, "cores"),
                logs: map_from_json(info.get("logUrlInfo")),
            }
        }
        "SparkListenerSQLExecutionStart" => Event::SqlExecutionStart {
            execution_id: get_long(v, "executionId"),
            root_execution_id: opt_long(v, "rootExecutionId"),
            description: get_str(v, "description"),
            details: get_str(v, "details"),
            physical_plan_description: get_str(v, "physicalPlanDescription"),
            plan: plan_info(v.get("sparkPlanInfo")),
            time: get_long(v, "time"),
            modified_configs: map_from_json(opt_ref(v, "modifiedConfigs")),
        },
        "SparkListenerSQLAdaptiveExecutionUpdate" => Event::SqlAdaptiveExecutionUpdate {
            execution_id: get_long(v, "executionId"),
            physical_plan_description: get_str(v, "physicalPlanDescription"),
            plan: plan_info(v.get("sparkPlanInfo")),
        },
        "SparkListenerSQLAdaptiveSQLMetricUpdates" => Event::SqlAdaptiveSqlMetricUpdates {
            execution_id: get_long(v, "executionId"),
            metrics: v.get("sqlPlanMetrics").and_then(read_as).unwrap_or_default(),
        },
        "SparkListenerSQLExecutionEnd" => Event::SqlExecutionEnd {
            execution_id: get_long(v, "executionId"),
            time: get_long(v, "time"),
            error_message: opt_str(v, "errorMessage"),
        },
        "SparkListenerDriverAccumUpdates" => Event::DriverAccumUpdates {
            execution_id: get_long(v, "executionId"),
            updates: match arr(v.get("accumUpdates")) {
                Some(a) => a
                    .iter()
                    .filter_map(|p| match view(p) {
                        V::Arr(x) if x.len() == 2 => Some((as_long(&x[0]), as_long(&x[1]))),
                        V::Obj(o) => o.iter().next().map(|(k, v)| (k.parse().unwrap_or(0), as_long(v))),
                        _ => None,
                    })
                    .collect(),
                None => vec![],
            },
        },
        k if name.starts_with("org.apache.kyuubi") => Event::Kyuubi { kind: k.to_string(), fields: to_serde(v) },
        k if name.starts_with(crate::status::streaming::EVENT_PREFIX) => Event::Streaming { kind: k.to_string(), fields: to_serde(v) },
        _ => Event::Other,
    }
}
