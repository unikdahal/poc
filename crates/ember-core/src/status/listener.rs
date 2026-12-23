//! Port of `org.apache.spark.status.AppStatusListener` in replay mode
//! (`live = false`): entities are written to the store only at the points
//! Spark writes them, and everything still live is flushed when replay ends.

use std::collections::{BTreeSet, HashMap, HashSet};

use super::metrics::{ExecutorMetrics, TaskMetrics};
use super::model::*;
use super::opgraph::make_operation_graph;
use super::sql::SqlListener;
use super::store::AppStore;
use crate::config::StatusConfig;
use crate::events::*;

#[derive(Clone)]
struct LiveJob {
    job_id: i32,
    name: String,
    description: Option<String>,
    submission_time: Option<i64>,
    stage_ids: Vec<i32>,
    job_group: Option<String>,
    job_tags: Vec<String>,
    num_tasks: i32,
    sql_execution_id: Option<i64>,
    active_tasks: i32,
    completed_tasks: i32,
    failed_tasks: i32,
    completed_indices: HashSet<i64>,
    killed_tasks: i32,
    killed_summary: SMap<String, i32>,
    skipped_tasks: i32,
    skipped_stages: Vec<i32>,
    status: JobStatus,
    completion_time: Option<i64>,
    completed_stages: BTreeSet<i32>,
    active_stages: i32,
    failed_stages: i32,
    written: bool,
}

impl LiveJob {
    fn to_wrapper(&self) -> JobDataWrapper {
        JobDataWrapper {
            info: JobData {
                job_id: self.job_id,
                name: self.name.clone(),
                description: self.description.clone(),
                submission_time: self.submission_time,
                completion_time: self.completion_time,
                stage_ids: self.stage_ids.clone(),
                job_group: self.job_group.clone(),
                job_tags: self.job_tags.clone(),
                status: self.status,
                num_tasks: self.num_tasks,
                num_active_tasks: self.active_tasks,
                num_completed_tasks: self.completed_tasks,
                num_skipped_tasks: self.skipped_tasks,
                num_failed_tasks: self.failed_tasks,
                num_killed_tasks: self.killed_tasks,
                num_completed_indices: self.completed_indices.len() as i32,
                num_active_stages: self.active_stages,
                num_completed_stages: self.completed_stages.len() as i32,
                num_skipped_stages: self.skipped_stages.len() as i32,
                num_failed_stages: self.failed_stages,
                killed_tasks_summary: self.killed_summary.clone(),
            },
            skipped_stages: self.skipped_stages.clone(),
            sql_execution_id: self.sql_execution_id,
        }
    }
}

#[derive(Clone)]
struct LiveTask {
    /// without its accumulators: `accums` holds the ones that are shown
    info: TaskInfo,
    accums: Vec<AccumulableInfoApi>,
    stage_id: i32,
    stage_attempt_id: i32,
    last_update_time: Option<i64>,
    metrics: TaskMetrics,
    error_message: Option<String>,
}

/// A copy of a task's info and its displayed accumulators, without cloning
/// the SQL and internal ones only to filter them out.
fn split_accums(i: &TaskInfo) -> (TaskInfo, Vec<AccumulableInfoApi>) {
    let info = TaskInfo {
        task_id: i.task_id,
        index: i.index,
        attempt: i.attempt,
        partition_id: i.partition_id,
        launch_time: i.launch_time,
        executor_id: i.executor_id.clone(),
        host: i.host.clone(),
        locality: i.locality.clone(),
        speculative: i.speculative,
        getting_result_time: i.getting_result_time,
        finish_time: i.finish_time,
        failed: i.failed,
        killed: i.killed,
        accumulables: vec![],
    };
    (info, new_accumulator_infos(i.accumulables.iter()))
}

impl LiveTask {
    fn update_metrics(&mut self, m: &EventTaskMetrics) -> TaskMetrics {
        let old = self.metrics;
        let new = TaskMetrics::from_event(m);
        self.metrics = new;
        if old.executor_deserialize_time >= 0 {
            new.subtract(&old)
        } else {
            new
        }
    }

    fn to_wrapper(&self) -> TaskDataWrapper {
        let duration = if self.info.finished() {
            self.info.duration()
        } else {
            self.last_update_time.unwrap_or_else(crate::util::now_ms) - self.info.launch_time
        };
        let has_metrics = self.metrics.executor_deserialize_time >= 0;
        let m = if has_metrics && !self.info.successful() { self.metrics.make_negative() } else { self.metrics };
        TaskDataWrapper {
            task_id: self.info.task_id,
            index: self.info.index,
            attempt: self.info.attempt,
            partition_id: self.info.partition_id,
            launch_time: self.info.launch_time,
            result_fetch_start: if self.info.getting_result() { self.info.getting_result_time } else { -1 },
            duration,
            executor_id: self.info.executor_id.clone(),
            host: self.info.host.clone(),
            status: self.info.status().to_string(),
            task_locality: self.info.locality.clone(),
            speculative: self.info.speculative,
            accumulator_updates: self.accums.clone(),
            error_message: self.error_message.clone(),
            has_metrics,
            m,
            stage_id: self.stage_id,
            stage_attempt_id: self.stage_attempt_id,
        }
    }
}

/// `LiveEntityHelpers.newAccumulatorInfos`
pub fn new_accumulator_infos<'a>(accums: impl Iterator<Item = &'a AccumulableInfo>) -> Vec<AccumulableInfoApi> {
    accums
        .filter(|a| !a.internal && a.metadata.as_deref() != Some("sql"))
        .map(|a| AccumulableInfoApi {
            id: a.id,
            name: a.name.clone(),
            update: a.update.as_ref().map(|u| u.to_display()),
            value: a.value.as_ref().map(|u| u.to_display()),
        })
        .collect()
}

#[derive(Clone)]
struct LiveExecutor {
    executor_id: String,
    host_port: Option<String>,
    host: Option<String>,
    is_active: bool,
    total_cores: i32,
    add_time: i64,
    remove_time: Option<i64>,
    remove_reason: Option<String>,
    rdd_blocks: i32,
    memory_used: i64,
    disk_used: i64,
    max_tasks: i32,
    max_memory: i64,
    total_tasks: i32,
    active_tasks: i32,
    completed_tasks: i32,
    failed_tasks: i32,
    total_duration: i64,
    total_gc_time: i64,
    total_input_bytes: i64,
    total_shuffle_read: i64,
    total_shuffle_write: i64,
    is_excluded: bool,
    excluded_in_stages: BTreeSet<i32>,
    executor_logs: SMap<String, String>,
    attributes: SMap<String, String>,
    resources: SMap<String, serde_json::Value>,
    total_on_heap: i64,
    total_off_heap: i64,
    used_on_heap: i64,
    used_off_heap: i64,
    resource_profile_id: i32,
    peak: ExecutorMetrics,
    written: bool,
}

impl LiveExecutor {
    fn new(id: &str, add_time: i64) -> Self {
        LiveExecutor {
            executor_id: id.to_string(),
            host_port: None,
            host: None,
            is_active: true,
            total_cores: 0,
            add_time,
            remove_time: None,
            remove_reason: None,
            rdd_blocks: 0,
            memory_used: 0,
            disk_used: 0,
            max_tasks: 0,
            max_memory: 0,
            total_tasks: 0,
            active_tasks: 0,
            completed_tasks: 0,
            failed_tasks: 0,
            total_duration: 0,
            total_gc_time: 0,
            total_input_bytes: 0,
            total_shuffle_read: 0,
            total_shuffle_write: 0,
            is_excluded: false,
            excluded_in_stages: BTreeSet::new(),
            executor_logs: SMap::new(),
            attributes: SMap::new(),
            resources: SMap::new(),
            total_on_heap: -1,
            total_off_heap: 0,
            used_on_heap: 0,
            used_off_heap: 0,
            resource_profile_id: 0,
            peak: ExecutorMetrics::default(),
            written: false,
        }
    }

    fn has_memory_info(&self) -> bool {
        self.total_on_heap >= 0
    }

    fn hostname(&self) -> String {
        match &self.host {
            Some(h) => h.clone(),
            None => {
                let hp = self.host_port.clone().unwrap_or_default();
                match hp.rfind(':') {
                    Some(i) => hp[..i].to_string(),
                    None => hp,
                }
            }
        }
    }

    fn to_summary(&self) -> ExecutorSummary {
        let excluded: Vec<i32> = self.excluded_in_stages.iter().copied().collect();
        ExecutorSummary {
            id: self.executor_id.clone(),
            host_port: self.host_port.clone().or_else(|| self.host.clone()).unwrap_or_default(),
            is_active: self.is_active,
            rdd_blocks: self.rdd_blocks,
            memory_used: self.memory_used,
            disk_used: self.disk_used,
            total_cores: self.total_cores,
            max_tasks: self.max_tasks,
            active_tasks: self.active_tasks,
            failed_tasks: self.failed_tasks,
            completed_tasks: self.completed_tasks,
            total_tasks: self.total_tasks,
            total_duration: self.total_duration,
            total_gc_time: self.total_gc_time,
            total_input_bytes: self.total_input_bytes,
            total_shuffle_read: self.total_shuffle_read,
            total_shuffle_write: self.total_shuffle_write,
            is_excluded: self.is_excluded,
            max_memory: self.max_memory,
            add_time: self.add_time,
            remove_time: self.remove_time,
            remove_reason: self.remove_reason.clone(),
            executor_logs: self.executor_logs.clone(),
            memory_metrics: if self.total_on_heap >= 0 {
                Some(MemoryMetrics {
                    used_on_heap_storage_memory: self.used_on_heap,
                    used_off_heap_storage_memory: self.used_off_heap,
                    total_on_heap_storage_memory: self.total_on_heap,
                    total_off_heap_storage_memory: self.total_off_heap,
                })
            } else {
                None
            },
            excluded_in_stages: excluded,
            peak_memory_metrics: if self.peak.is_set() { Some(self.peak.clone()) } else { None },
            attributes: self.attributes.clone(),
            resources: self.resources.clone(),
            resource_profile_id: self.resource_profile_id,
        }
    }
}

#[derive(Clone)]
struct LiveExecStageSummary {
    task_time: i64,
    succeeded_tasks: i32,
    failed_tasks: i32,
    killed_tasks: i32,
    is_excluded: bool,
    metrics: TaskMetrics,
    peak: ExecutorMetrics,
}

impl LiveExecStageSummary {
    fn new() -> Self {
        LiveExecStageSummary {
            task_time: 0,
            succeeded_tasks: 0,
            failed_tasks: 0,
            killed_tasks: 0,
            is_excluded: false,
            metrics: TaskMetrics::filled(0),
            peak: ExecutorMetrics::default(),
        }
    }
    fn to_api(&self) -> ExecutorStageSummary {
        let m = &self.metrics;
        ExecutorStageSummary {
            task_time: self.task_time,
            failed_tasks: self.failed_tasks,
            succeeded_tasks: self.succeeded_tasks,
            killed_tasks: self.killed_tasks,
            input_bytes: m.input_bytes_read,
            input_records: m.input_records_read,
            output_bytes: m.output_bytes_written,
            output_records: m.output_records_written,
            shuffle_read: m.shuffle_remote_bytes_read + m.shuffle_local_bytes_read,
            shuffle_read_records: m.shuffle_records_read,
            shuffle_write: m.shuffle_bytes_written,
            shuffle_write_records: m.shuffle_records_written,
            memory_bytes_spilled: m.memory_bytes_spilled,
            disk_bytes_spilled: m.disk_bytes_spilled,
            is_excluded: self.is_excluded,
            peak_memory_metrics: if self.peak.is_set() { Some(self.peak.clone()) } else { None },
        }
    }
}

#[derive(Clone)]
struct LiveStage {
    info: StageInfo,
    jobs: Vec<usize>,
    job_ids: Vec<i32>,
    status: StageStatus,
    description: Option<String>,
    scheduling_pool: String,
    active_tasks: i32,
    completed_tasks: i32,
    failed_tasks: i32,
    completed_indices: HashSet<i32>,
    killed_tasks: i32,
    killed_summary: SMap<String, i32>,
    first_launch_time: i64,
    locality_summary: SMap<String, i64>,
    metrics: TaskMetrics,
    executor_summaries: HashMap<String, LiveExecStageSummary>,
    /// executor ids in creation order (for deterministic flush)
    exec_summary_order: Vec<String>,
    active_tasks_per_executor: HashMap<String, i32>,
    excluded_executors: Vec<String>,
    peak: ExecutorMetrics,
    speculation: Option<SpeculationStageSummary>,
    cleaning: bool,
    saved_tasks: i64,
    written: bool,
}

impl LiveStage {
    fn new(info: StageInfo) -> Self {
        LiveStage {
            info,
            jobs: vec![],
            job_ids: vec![],
            status: StageStatus::Pending,
            description: None,
            scheduling_pool: "default".into(),
            active_tasks: 0,
            completed_tasks: 0,
            failed_tasks: 0,
            completed_indices: HashSet::new(),
            killed_tasks: 0,
            killed_summary: SMap::new(),
            first_launch_time: i64::MAX,
            locality_summary: SMap::new(),
            metrics: TaskMetrics::filled(0),
            executor_summaries: HashMap::new(),
            exec_summary_order: vec![],
            active_tasks_per_executor: HashMap::new(),
            excluded_executors: vec![],
            peak: ExecutorMetrics::default(),
            speculation: None,
            cleaning: false,
            saved_tasks: 0,
            written: false,
        }
    }

    fn exec_summary(&mut self, exec: &str) -> &mut LiveExecStageSummary {
        if !self.executor_summaries.contains_key(exec) {
            self.exec_summary_order.push(exec.to_string());
        }
        self.executor_summaries.entry(exec.to_string()).or_insert_with(LiveExecStageSummary::new)
    }

    fn to_api(&self) -> StageData {
        let info = &self.info;
        // stage accumulables live in a scala mutable.HashMap keyed by id
        let ids: Vec<i64> = info.accumulables.iter().map(|a| a.id).collect();
        let order = crate::compat::scala_order::mutable_order(&ids);
        let accs: Vec<&AccumulableInfo> = order.into_iter().map(|i| &info.accumulables[i]).collect();
        StageData {
            status: self.status,
            stage_id: info.stage_id,
            attempt_id: info.attempt_id,
            num_tasks: info.num_tasks,
            num_active_tasks: self.active_tasks,
            num_complete_tasks: self.completed_tasks,
            num_failed_tasks: self.failed_tasks,
            num_killed_tasks: self.killed_tasks,
            num_completed_indices: self.completed_indices.len() as i32,
            submission_time: info.submission_time,
            first_task_launched_time: if self.first_launch_time < i64::MAX { Some(self.first_launch_time) } else { None },
            completion_time: info.completion_time,
            failure_reason: info.failure_reason.clone(),
            metrics: self.metrics,
            name: info.name.clone(),
            description: self.description.clone(),
            details: info.details.clone(),
            scheduling_pool: self.scheduling_pool.clone(),
            rdd_ids: info.rdd_infos.iter().map(|r| r.id).collect(),
            accumulator_updates: new_accumulator_infos(accs.into_iter()),
            killed_tasks_summary: self.killed_summary.clone(),
            resource_profile_id: info.resource_profile_id,
            peak_executor_metrics: if self.peak.is_set() { Some(self.peak.clone()) } else { None },
            is_shuffle_push_enabled: info.is_shuffle_push_enabled,
            shuffle_mergers_count: info.shuffle_merger_count,
        }
    }
}

#[derive(Clone)]
struct LiveRddPartition {
    block_name: String,
    executors: Vec<String>,
    memory_used: i64,
    disk_used: i64,
    storage_level: String,
}

#[derive(Clone)]
struct LiveRddDistribution {
    executor_id: String,
    memory_used: i64,
    disk_used: i64,
    on_heap_used: i64,
    off_heap_used: i64,
    last_update: Option<RddDataDistribution>,
}

#[derive(Clone)]
struct LiveRdd {
    info: RddInfo,
    memory_used: i64,
    disk_used: i64,
    level_description: String,
    partitions: Vec<LiveRddPartition>,
    distributions: Vec<LiveRddDistribution>,
}

impl LiveRdd {
    fn partition_mut(&mut self, block: &str) -> &mut LiveRddPartition {
        if let Some(i) = self.partitions.iter().position(|p| p.block_name == block) {
            return &mut self.partitions[i];
        }
        let lvl = StorageLevel { deserialized: false, ..self.info.storage_level.clone() };
        let _ = lvl;
        self.partitions.push(LiveRddPartition {
            block_name: block.to_string(),
            executors: vec![],
            memory_used: 0,
            disk_used: 0,
            storage_level: partition_level(&self.info.storage_level, 0, 0, 0),
        });
        self.partitions.last_mut().unwrap()
    }
}

/// `LiveRDDPartition.update` storage level description
fn partition_level(rdd_level: &StorageLevel, mem: i64, disk: i64, replicas: usize) -> String {
    StorageLevel {
        use_disk: disk > 0,
        use_memory: mem > 0,
        use_off_heap: rdd_level.use_off_heap,
        deserialized: if mem > 0 { rdd_level.deserialized } else { false },
        replication: replicas as i32,
    }
    .description()
}

fn add_delta(old: i64, delta: i64) -> i64 {
    0.max(old + delta)
}

fn calculate_number_to_remove(size: i64, retained: i64) -> i64 {
    if size > retained {
        (retained / 10).max(size - retained)
    } else {
        0
    }
}

#[derive(Clone)]
pub struct AppStatusListener {
    pub store: AppStore,
    pub sql: SqlListener,
    queries: crate::status::queries::QueryTracker,
    pub(crate) collect_statements: bool,
    conf: StatusConfig,
    last_update_time: Option<i64>,
    spark_version: String,
    default_cpus_per_task: i32,
    live_stages: HashMap<(i32, i32), LiveStage>,
    /// arena of all jobs ever created; `live_jobs` maps job id -> arena index
    jobs: Vec<LiveJob>,
    live_jobs: HashMap<i32, usize>,
    executors: Vec<LiveExecutor>,
    live_executors: HashMap<String, usize>,
    /// insertion order of live executors (for flush)
    live_executor_order: Vec<String>,
    dead_executors: HashMap<String, usize>,
    live_tasks: HashMap<i64, LiveTask>,
    live_rdds: HashMap<i32, LiveRdd>,
    pools: HashMap<String, Vec<i32>>,
    resource_profiles: HashMap<i32, ResourceProfileInfo>,
    active_executor_count: i64,
}

impl AppStatusListener {
    pub fn new(conf: StatusConfig, last_update_time: Option<i64>) -> Self {
        let retained_sql = conf.retained_executions;
        AppStatusListener {
            store: AppStore::default(),
            sql: SqlListener::new(retained_sql),
            queries: Default::default(),
            collect_statements: true,
            conf,
            last_update_time,
            spark_version: crate::config::SPARK_VERSION.to_string(),
            default_cpus_per_task: 1,
            live_stages: HashMap::new(),
            jobs: vec![],
            live_jobs: HashMap::new(),
            executors: vec![],
            live_executors: HashMap::new(),
            live_executor_order: vec![],
            dead_executors: HashMap::new(),
            live_tasks: HashMap::new(),
            live_rdds: HashMap::new(),
            pools: HashMap::new(),
            resource_profiles: HashMap::new(),
            active_executor_count: 0,
        }
    }

    // ---------------------------------------------------------------- writes

    fn write_job(&mut self, idx: usize, check: bool) {
        let first = !self.jobs[idx].written;
        self.jobs[idx].written = true;
        let w = self.jobs[idx].to_wrapper();
        self.store.jobs.insert(w.info.job_id, w);
        if check || first {
            self.cleanup_jobs();
        }
    }

    fn write_stage(&mut self, key: (i32, i32), check: bool) {
        let Some(stage) = self.live_stages.get_mut(&key) else { return };
        let first = !stage.written;
        stage.written = true;
        let w = StageDataWrapper { info: stage.to_api(), job_ids: stage.job_ids.clone(), locality: stage.locality_summary.clone() };
        self.store.stages.insert(key, w);
        if check || first {
            self.cleanup_stages();
        }
    }

    fn write_exec_summary(&mut self, key: (i32, i32), exec: &str) {
        let Some(stage) = self.live_stages.get(&key) else { return };
        if let Some(s) = stage.executor_summaries.get(exec) {
            self.store.exec_stage_summaries.insert((key.0, key.1, exec.to_string()), s.to_api());
        }
    }

    fn write_executor(&mut self, idx: usize, check: bool) {
        let first = !self.executors[idx].written;
        self.executors[idx].written = true;
        let s = self.executors[idx].to_summary();
        self.store.executors.insert(s.id.clone(), s);
        if check || first {
            self.cleanup_executors();
        }
    }

    fn write_task(&mut self, task: &LiveTask) {
        self.store.write_task(task.to_wrapper());
        if self.store.tasks.len() > self.conf.max_total_tasks {
            self.trim_all_tasks();
        }
    }

    fn write_pool(&mut self, name: &str) {
        if let Some(p) = self.pools.get(name) {
            self.store.pools.insert(name.to_string(), p.clone());
        }
    }

    fn write_rdd(&mut self, id: i32) {
        let Some(rdd) = self.live_rdds.get_mut(&id) else { return };
        let mut dists = vec![];
        // `distributions` is a scala mutable.HashMap keyed by executor id
        let ids: Vec<String> = rdd.distributions.iter().map(|d| d.executor_id.clone()).collect();
        let order = crate::compat::scala_order::mutable_order(&ids);
        let mut ordered: Vec<&mut LiveRddDistribution> = rdd.distributions.iter_mut().collect();
        let mut slots: Vec<Option<&mut LiveRddDistribution>> = ordered.drain(..).map(Some).collect();
        let iter_order: Vec<&mut LiveRddDistribution> = order.into_iter().filter_map(|i| slots[i].take()).collect();
        for d in iter_order {
            if d.last_update.is_none() {
                let exec = self
                    .live_executors
                    .get(&d.executor_id)
                    .map(|i| &self.executors[*i])
                    .or_else(|| self.executors.iter().rev().find(|e| e.executor_id == d.executor_id));
                if let Some(e) = exec {
                    d.last_update = Some(RddDataDistribution {
                        address: e.host_port.clone().or_else(|| e.host.clone()).unwrap_or_default(),
                        memory_used: d.memory_used,
                        memory_remaining: e.max_memory - e.memory_used,
                        disk_used: d.disk_used,
                        on_heap_memory_used: e.has_memory_info().then_some(d.on_heap_used),
                        off_heap_memory_used: e.has_memory_info().then_some(d.off_heap_used),
                        on_heap_memory_remaining: e.has_memory_info().then_some(e.total_on_heap - e.used_on_heap),
                        off_heap_memory_remaining: e.has_memory_info().then_some(e.total_off_heap - e.used_off_heap),
                    });
                }
            }
            if let Some(u) = &d.last_update {
                dists.push(u.clone());
            }
        }
        let info = RddStorageInfo {
            id: rdd.info.id,
            name: rdd.info.name.clone(),
            num_partitions: rdd.info.num_partitions,
            num_cached_partitions: rdd.partitions.len() as i32,
            storage_level: rdd.level_description.clone(),
            memory_used: rdd.memory_used,
            disk_used: rdd.disk_used,
            data_distribution: if rdd.distributions.is_empty() { None } else { Some(dists) },
            partitions: Some(
                rdd.partitions
                    .iter()
                    .map(|p| RddPartitionInfo {
                        block_name: p.block_name.clone(),
                        storage_level: p.storage_level.clone(),
                        memory_used: p.memory_used,
                        disk_used: p.disk_used,
                        executors: p.executors.clone(),
                    })
                    .collect(),
            ),
        };
        self.store.rdds.insert(id, info);
    }

    // -------------------------------------------------------------- cleanup

    fn cleanup_jobs(&mut self) {
        let count = self.store.jobs.len() as i64;
        let to_delete = calculate_number_to_remove(count, self.conf.retained_jobs as i64);
        if to_delete <= 0 {
            return;
        }
        let mut v: Vec<(i64, i32)> = self
            .store
            .jobs
            .values()
            .filter(|j| j.info.completion_time.unwrap_or(-1) >= 0)
            .map(|j| (j.info.completion_time.unwrap_or(-1), j.info.job_id))
            .collect();
        v.sort();
        let del: Vec<i32> = v
            .into_iter()
            .filter(|(_, id)| {
                let st = self.store.jobs[id].info.status;
                st != JobStatus::Running && st != JobStatus::Unknown
            })
            .take(to_delete as usize)
            .map(|x| x.1)
            .collect();
        for id in del {
            self.store.jobs.remove(&id);
        }
    }

    fn cleanup_stages(&mut self) {
        let count = self.store.stages.len() as i64;
        let to_delete = calculate_number_to_remove(count, self.conf.retained_stages as i64);
        if to_delete <= 0 {
            return;
        }
        let mut stage_count: HashMap<i32, i32> = HashMap::new();
        let mut candidates = vec![];
        for (k, s) in &self.store.stages {
            *stage_count.entry(k.0).or_default() += 1;
            if s.info.status != StageStatus::Active && s.info.status != StageStatus::Pending {
                candidates.push((s.completion_time(), *k));
            }
        }
        candidates.sort_by_key(|c| c.0); // stable, like Scala sortBy
        let mut removed = vec![];
        for (_, k) in candidates.into_iter().take(to_delete as usize) {
            self.store.stages.remove(&k);
            let c = stage_count.get_mut(&k.0).unwrap();
            *c -= 1;
            if *c == 0 {
                self.store.op_graphs.remove(&k.0);
            }
            removed.push(k);
        }
        self.store.remove_stage_data(&removed);
    }

    fn cleanup_executors(&mut self) {
        let count = self.store.executors.len() as i64;
        let threshold = self.conf.retained_dead_executors as i64;
        let dead = count - self.active_executor_count;
        if dead > threshold {
            let to_delete = calculate_number_to_remove(dead, threshold);
            let del: Vec<String> = self
                .store
                .executors
                .values()
                .filter(|e| !e.is_active)
                .take(to_delete as usize)
                .map(|e| e.id.clone())
                .collect();
            for id in del {
                self.store.executors.remove(&id);
            }
        }
    }

    /// Prefer a sample of 1,000 rows per stage. When even those samples
    /// exceed the budget, reclaim the oldest ones before touching live stages.
    fn trim_all_tasks(&mut self) {
        let target = self.conf.max_total_tasks - self.conf.max_total_tasks / 5;
        let mut keys: Vec<_> = self.store.stage_tasks.keys().copied().collect();
        keys.sort_unstable_by_key(|k| (self.live_stages.contains_key(k), *k));
        for floor in [1000, 0] {
            for &key in &keys {
                let excess = self.store.tasks.len().saturating_sub(target);
                if excess == 0 {
                    return;
                }
                let available = self.store.stage_tasks.get(&key).map_or(0, |ids| ids.len()).saturating_sub(floor);
                if available == 0 {
                    continue;
                }
                let n = self.remove_oldest_tasks(key, excess.min(available));
                self.store.trimmed_tasks += n as u64;
                if let Some(stage) = self.live_stages.get_mut(&key) {
                    stage.saved_tasks -= n as i64;
                }
            }
        }
    }

    fn remove_oldest_tasks(&mut self, key: (i32, i32), count: usize) -> usize {
        let Some(ids) = self.store.stage_tasks.get(&key) else { return 0 };
        let mut tasks: Vec<_> = ids.iter().filter_map(|id| self.store.tasks.get(id))
            .map(|t| (t.completion_time(), t.task_id)).collect();
        let n = count.min(tasks.len());
        if n < tasks.len() {
            tasks.select_nth_unstable(n);
        }
        for &(_, id) in &tasks[..n] {
            self.store.delete_task(id);
        }
        if self.store.stage_tasks.get(&key).is_some_and(|ids| ids.is_empty()) {
            self.store.stage_tasks.remove(&key);
        }
        n
    }

    fn cleanup_tasks(&mut self, key: (i32, i32)) {
        let Some(stage) = self.live_stages.get(&key) else { return };
        let saved = stage.saved_tasks;
        let to_delete = calculate_number_to_remove(saved, self.conf.retained_tasks as i64) as usize;
        if to_delete > 0 {
            let removed = self.remove_oldest_tasks(key, to_delete);
            if let Some(stage) = self.live_stages.get_mut(&key) {
                stage.saved_tasks -= removed as i64;
            }
        }
        if let Some(stage) = self.live_stages.get_mut(&key) {
            stage.cleaning = false;
        }
    }

    // ----------------------------------------------------------------- events

    pub fn on_event(&mut self, ev: &Event) {
        if self.collect_statements {
            self.queries.observe(ev);
        }
        match ev {
            Event::LogStart { version } => self.spark_version = version.clone(),
            Event::ApplicationStart { name, id, time, user, attempt_id, driver_logs, driver_attributes } => {
                let attempt = ApplicationAttemptInfo {
                    attempt_id: attempt_id.clone(),
                    start_time: *time,
                    end_time: -1,
                    last_updated: *time,
                    duration: -1,
                    spark_user: user.clone(),
                    completed: false,
                    app_spark_version: self.spark_version.clone(),
                };
                self.store.app_info =
                    Some(ApplicationInfo { id: id.clone().unwrap_or_default(), name: name.clone(), attempts: vec![attempt] });
                if let Some(logs) = driver_logs
                    && let Some(i) = self.live_executors.get("driver").copied() {
                        self.executors[i].executor_logs = SMap::from_vec(logs.clone());
                        self.executors[i].attributes = SMap::from_vec(driver_attributes.clone().unwrap_or_default());
                        self.write_executor(i, false);
                    }
            }
            Event::ResourceProfileAdded { id, executor, task } => {
                let rp = ResourceProfileInfo { id: *id, executor_resources: executor.clone(), task_resources: task.clone() };
                self.resource_profiles.insert(*id, rp.clone());
                self.store.resource_profiles.insert(*id, rp);
            }
            Event::EnvironmentUpdate { details } => {
                let jvm: HashMap<String, String> = details.get("JVM Information").cloned().unwrap_or_default().into_iter().collect();
                let env = EnvironmentInfo {
                    java_version: jvm.get("Java Version").cloned(),
                    java_home: jvm.get("Java Home").cloned(),
                    scala_version: jvm.get("Scala Version").cloned(),
                    spark_properties: details.get("Spark Properties").cloned().unwrap_or_default(),
                    hadoop_properties: details.get("Hadoop Properties").cloned().unwrap_or_default(),
                    system_properties: details.get("System Properties").cloned().unwrap_or_default(),
                    metrics_properties: details.get("Metrics Properties").cloned().unwrap_or_default(),
                    classpath_entries: details.get("Classpath Entries").cloned().unwrap_or_default(),
                };
                if let Some((_, v)) = env.spark_properties.iter().rev().find(|(k, _)| k == "spark.task.cpus")
                    && let Ok(n) = v.trim().parse() {
                        self.default_cpus_per_task = n;
                    }
                self.store.environment = Some(env);
            }
            Event::ApplicationEnd { time } => {
                if let Some(app) = self.store.app_info.as_mut() {
                    let old = app.attempts[0].clone();
                    app.attempts = vec![ApplicationAttemptInfo {
                        end_time: *time,
                        last_updated: *time,
                        duration: *time - old.start_time,
                        completed: true,
                        ..old
                    }];
                }
            }
            Event::ExecutorAdded { time, executor_id, host, total_cores, log_urls, attributes, resources, resource_profile_id } => {
                let i = self.get_or_create_executor(executor_id, *time);
                let cpus = self
                    .resource_profiles
                    .get(resource_profile_id)
                    .and_then(|rp| rp.task_resources.iter().find(|(k, _)| k == "cpus").map(|(_, r)| r.amount_double as i32))
                    .unwrap_or(self.default_cpus_per_task);
                let e = &mut self.executors[i];
                e.host = Some(host.clone());
                e.is_active = true;
                e.total_cores = *total_cores;
                e.max_tasks = if cpus != 0 { total_cores / cpus } else { 0 };
                e.executor_logs = SMap::from_vec(log_urls.clone());
                e.resources = SMap::from_vec(resources.clone());
                e.attributes = SMap::from_vec(attributes.clone());
                e.resource_profile_id = *resource_profile_id;
            }
            Event::ExecutorRemoved { time, executor_id, reason } => self.on_executor_removed(executor_id, *time, reason),
            Event::ExecutorExcluded { executor_id, excluded } => {
                if let Some(i) = self.live_executors.get(executor_id).copied() {
                    self.executors[i].is_excluded = *excluded;
                }
            }
            Event::NodeExcluded { host, excluded } => {
                let ids: Vec<usize> = self.live_executors.values().copied().collect();
                for i in ids {
                    if self.executors[i].hostname() == *host && self.executors[i].executor_id != "driver" {
                        self.executors[i].is_excluded = *excluded;
                    }
                }
            }
            Event::ExecutorExcludedForStage { executor_id, stage_id, stage_attempt_id } => {
                let key = (*stage_id, *stage_attempt_id);
                if self.live_stages.contains_key(&key) {
                    self.set_stage_excluded(key, std::slice::from_ref(executor_id));
                }
                if let Some(i) = self.live_executors.get(executor_id).copied() {
                    self.executors[i].excluded_in_stages.insert(*stage_id);
                }
            }
            Event::NodeExcludedForStage { host, stage_id, stage_attempt_id } => {
                let key = (*stage_id, *stage_attempt_id);
                let execs: Vec<usize> = self
                    .live_executors
                    .values()
                    .copied()
                    .filter(|i| self.executors[*i].executor_id != "driver")
                    .collect();
                if self.live_stages.contains_key(&key) {
                    let ids: Vec<String> = execs
                        .iter()
                        .filter(|i| self.executors[**i].host.as_deref() == Some(host.as_str()))
                        .map(|i| self.executors[*i].executor_id.clone())
                        .collect();
                    self.set_stage_excluded(key, &ids);
                }
                for i in execs {
                    if self.executors[i].hostname() == *host {
                        self.executors[i].excluded_in_stages.insert(*stage_id);
                    }
                }
            }
            Event::JobStart { job_id, time, stage_ids, stage_infos, properties } => {
                self.on_job_start(*job_id, *time, stage_ids, stage_infos, properties);
                let exec_id = prop(properties, "spark.sql.execution.id").and_then(|s| s.parse::<i64>().ok());
                let stages: Vec<(i32, i32)> = stage_infos.iter().map(|s| (s.stage_id, s.num_tasks)).collect();
                self.sql.on_job_start(&mut self.store, *job_id, stage_ids, &stages, exec_id);
            }
            Event::JobEnd { job_id, time, succeeded, .. } => {
                self.on_job_end(*job_id, *time, *succeeded);
                self.sql.on_job_end(&mut self.store, *job_id, *succeeded);
            }
            Event::StageSubmitted { info, properties } => {
                if !info.parent_ids.is_empty() {
                    self.store.stage_parents.insert(info.stage_id, info.parent_ids.clone());
                }
                self.on_stage_submitted(info, properties);
                self.sql.on_stage_submitted(info.stage_id, info.attempt_id);
            }
            Event::StageCompleted { info } => self.on_stage_completed(info),
            Event::TaskStart { stage_id, stage_attempt_id, info } => {
                self.on_task_start(*stage_id, *stage_attempt_id, info);
                self.sql.on_task_start(*stage_id, *stage_attempt_id, info.task_id, info.index);
            }
            Event::TaskGettingResult { .. } => {}
            Event::TaskEnd { stage_id, stage_attempt_id, reason, info, executor_metrics, metrics } => {
                self.on_task_end(*stage_id, *stage_attempt_id, reason, info, executor_metrics, metrics);
                self.sql.on_task_end(*stage_id, *stage_attempt_id, info.task_id, info.index, &info.accumulables, info.successful());
            }
            Event::BlockManagerAdded { time, executor_id, host, port, max_mem, max_on_heap, max_off_heap } => {
                let i = self.get_or_create_executor(executor_id, *time);
                let e = &mut self.executors[i];
                e.host_port = Some(format!("{host}:{port}"));
                if let Some(on) = max_on_heap {
                    e.total_on_heap = *on;
                    e.total_off_heap = max_off_heap.unwrap_or(0);
                    e.used_on_heap = 0;
                    e.used_off_heap = 0;
                }
                e.is_active = true;
                e.max_memory = *max_mem;
            }
            Event::BlockManagerRemoved => {}
            Event::UnpersistRdd { rdd_id } => self.on_unpersist_rdd(*rdd_id),
            Event::ExecutorMetricsUpdate { exec_id, accum_updates, executor_updates } => {
                self.on_executor_metrics_update(exec_id, accum_updates, executor_updates);
                self.sql.on_executor_metrics_update(accum_updates);
            }
            Event::StageExecutorMetrics { exec_id, stage_id, stage_attempt_id, metrics } => {
                let idx = self.live_executors.get(exec_id).or_else(|| self.dead_executors.get(exec_id)).copied();
                if let Some(i) = idx
                    && self.executors[i].peak.compare_and_update_peak_values(metrics) {
                        self.write_executor(i, false);
                    }
                self.update_stage_peak((*stage_id, *stage_attempt_id), exec_id, metrics);
            }
            Event::BlockUpdated { executor_id, host_port, block_id, storage_level, mem_size, disk_size } => {
                self.on_block_updated(executor_id, host_port, block_id, storage_level, *mem_size, *disk_size)
            }
            Event::MiscProcessAdded { time, process_id, host_port, cores, logs } => {
                self.store.processes.insert(
                    process_id.clone(),
                    ProcessSummary {
                        id: process_id.clone(),
                        host_port: host_port.clone(),
                        is_active: true,
                        total_cores: *cores,
                        add_time: *time,
                        process_logs: SMap::from_vec(logs.clone()),
                    },
                );
            }
            Event::SqlExecutionStart { execution_id, root_execution_id, description, details, physical_plan_description, plan, time, modified_configs } => {
                self.sql.on_execution_start(
                    &mut self.store,
                    *execution_id,
                    *root_execution_id,
                    description,
                    details,
                    physical_plan_description,
                    plan,
                    *time,
                    modified_configs,
                )
            }
            Event::SqlAdaptiveExecutionUpdate { execution_id, physical_plan_description, plan } => {
                self.sql.on_adaptive_update(&mut self.store, *execution_id, physical_plan_description, plan)
            }
            Event::SqlAdaptiveSqlMetricUpdates { execution_id, metrics } => {
                self.sql.on_adaptive_metrics(&mut self.store, *execution_id, metrics)
            }
            Event::SqlExecutionEnd { execution_id, time, error_message } => {
                self.sql.on_execution_end(&mut self.store, *execution_id, *time, error_message.clone())
            }
            Event::DriverAccumUpdates { execution_id, updates } => {
                self.sql.on_driver_accum_updates(&mut self.store, *execution_id, updates)
            }
            Event::Streaming { kind, fields } => crate::status::streaming::on_event(&mut self.store.streaming, kind, fields, &self.conf.streaming),
            Event::Other | Event::Kyuubi { .. } => {}
        }
    }

    fn get_or_create_executor(&mut self, id: &str, add_time: i64) -> usize {
        if let Some(i) = self.live_executors.get(id) {
            return *i;
        }
        self.active_executor_count += 1;
        self.executors.push(LiveExecutor::new(id, add_time));
        let i = self.executors.len() - 1;
        self.live_executors.insert(id.to_string(), i);
        self.live_executor_order.push(id.to_string());
        i
    }

    fn set_stage_excluded(&mut self, key: (i32, i32), ids: &[String]) {
        let Some(stage) = self.live_stages.get_mut(&key) else { return };
        for id in ids {
            stage.exec_summary(id).is_excluded = true;
        }
        for id in ids {
            if !stage.excluded_executors.contains(id) {
                stage.excluded_executors.push(id.clone());
            }
        }
    }

    fn on_executor_removed(&mut self, id: &str, time: i64, reason: &str) {
        let Some(i) = self.live_executors.remove(id) else { return };
        self.live_executor_order.retain(|x| x != id);
        self.active_executor_count = (self.active_executor_count - 1).max(0);
        self.executors[i].is_active = false;
        self.executors[i].remove_time = Some(time);
        self.executors[i].remove_reason = Some(reason.to_string());
        self.write_executor(i, true);

        let rdd_ids: Vec<i32> = self.live_rdds.keys().copied().collect();
        for rid in &rdd_ids {
            let rdd = self.live_rdds.get_mut(rid).unwrap();
            let before = rdd.distributions.len();
            rdd.distributions.retain(|d| d.executor_id != id);
            if rdd.distributions.len() != before {
                self.write_rdd(*rid);
            }
        }
        for rid in &rdd_ids {
            let rdd = self.live_rdds.get_mut(rid).unwrap();
            let level = rdd.info.storage_level.clone();
            let mut k = 0;
            while k < rdd.partitions.len() {
                if rdd.partitions[k].executors.iter().any(|e| e == id) {
                    let p = &rdd.partitions[k];
                    let n = p.executors.len() as i64;
                    if n == 1 {
                        let (m, d) = (p.memory_used, p.disk_used);
                        rdd.partitions.remove(k);
                        rdd.memory_used = add_delta(rdd.memory_used, -m);
                        rdd.disk_used = add_delta(rdd.disk_used, -d);
                        continue;
                    } else {
                        let (m, d) = (p.memory_used, p.disk_used);
                        rdd.memory_used = add_delta(rdd.memory_used, -(m / n));
                        rdd.disk_used = add_delta(rdd.disk_used, -(d / n));
                        let p = &mut rdd.partitions[k];
                        p.executors.retain(|e| e != id);
                        p.memory_used = add_delta(m, -(m / n));
                        p.disk_used = add_delta(d, -(d / n));
                        p.storage_level = partition_level(&level, p.memory_used, p.disk_used, p.executors.len());
                    }
                }
                k += 1;
            }
            self.write_rdd(*rid);
        }
        let remove_time = time;
        let active_for_live = self.live_stages.values().any(|s| s.info.submission_time.unwrap_or(0) < remove_time);
        if active_for_live {
            self.dead_executors.insert(id.to_string(), i);
        }
    }

    fn on_job_start(&mut self, job_id: i32, time: i64, stage_ids: &[i32], infos: &[StageInfo], props: &Props) {
        let num_tasks: i32 = infos.iter().filter(|s| s.completion_time.is_none()).map(|s| s.num_tasks).sum();
        let last = infos.iter().max_by_key(|s| s.stage_id);
        let name = last.map(|s| s.name.clone()).unwrap_or_default();
        let description = prop(props, "spark.job.description");
        let job_group = prop(props, "spark.jobGroup.id");
        let mut tags: Vec<String> = prop(props, "spark.job.tags")
            .map(|t| t.split(',').map(|s| s.to_string()).collect::<BTreeSet<_>>().into_iter().filter(|s| !s.is_empty()).collect())
            .unwrap_or_default();
        tags.sort();
        let sql_id = prop(props, "spark.sql.execution.id").and_then(|s| s.parse::<i64>().ok());
        self.jobs.push(LiveJob {
            job_id,
            name,
            description,
            submission_time: if time > 0 { Some(time) } else { None },
            stage_ids: stage_ids.to_vec(),
            job_group,
            job_tags: tags,
            num_tasks,
            sql_execution_id: sql_id,
            active_tasks: 0,
            completed_tasks: 0,
            failed_tasks: 0,
            completed_indices: HashSet::new(),
            killed_tasks: 0,
            killed_summary: SMap::new(),
            skipped_tasks: 0,
            skipped_stages: vec![],
            status: JobStatus::Running,
            completion_time: None,
            completed_stages: BTreeSet::new(),
            active_stages: 0,
            failed_stages: 0,
            written: false,
        });
        let idx = self.jobs.len() - 1;
        self.live_jobs.insert(job_id, idx);
        for info in infos {
            let key = (info.stage_id, info.attempt_id);
            let stage = self.live_stages.entry(key).or_insert_with(|| LiveStage::new(info.clone()));
            stage.info = info.clone();
            stage.jobs.push(idx);
            if !stage.job_ids.contains(&job_id) {
                stage.job_ids.push(job_id);
            }
        }
        for info in infos {
            let g = make_operation_graph(info, self.conf.max_graph_root_nodes);
            self.store.op_graphs.insert(info.stage_id, g);
        }
    }

    fn on_job_end(&mut self, job_id: i32, time: i64, succeeded: bool) {
        let Some(idx) = self.live_jobs.remove(&job_id) else { return };
        let stage_ids = self.jobs[idx].stage_ids.clone();
        let keys: Vec<(i32, i32)> = self.live_stages.keys().copied().filter(|k| stage_ids.contains(&k.0)).collect();
        for key in keys {
            let pending = self.live_stages.get(&key).map(|s| s.status == StageStatus::Pending).unwrap_or(false);
            if pending {
                let (sid, ntasks, pool) = {
                    let s = self.live_stages.get_mut(&key).unwrap();
                    s.status = StageStatus::Skipped;
                    (s.info.stage_id, s.info.num_tasks, s.scheduling_pool.clone())
                };
                let job = &mut self.jobs[idx];
                if !job.skipped_stages.contains(&sid) {
                    job.skipped_stages.push(sid);
                }
                job.skipped_tasks += ntasks;
                if let Some(p) = self.pools.get_mut(&pool) {
                    p.retain(|x| *x != sid);
                    self.write_pool(&pool);
                }
                self.write_stage(key, true);
                self.live_stages.remove(&key);
            }
        }
        let job = &mut self.jobs[idx];
        job.status = if succeeded { JobStatus::Succeeded } else { JobStatus::Failed };
        job.completion_time = if time > 0 { Some(time) } else { None };
        self.write_job(idx, true);
        if succeeded {
            self.store.app_summary.0 += 1;
        }
    }

    fn on_stage_submitted(&mut self, info: &StageInfo, props: &Props) {
        let key = (info.stage_id, info.attempt_id);
        let job_idxs: Vec<usize> =
            self.live_jobs.values().copied().filter(|i| self.jobs[*i].stage_ids.contains(&info.stage_id)).collect();
        let pool = prop(props, "spark.scheduler.pool").unwrap_or_else(|| "default".to_string());
        {
            let stage = self.live_stages.entry(key).or_insert_with(|| LiveStage::new(info.clone()));
            stage.info = info.clone();
            stage.status = StageStatus::Active;
            stage.scheduling_pool = pool.clone();
            stage.jobs = job_idxs.clone();
            stage.job_ids = job_idxs.iter().map(|i| self.jobs[*i].job_id).collect();
            stage.description = prop(props, "spark.job.description");
        }
        for i in &job_idxs {
            let j = &mut self.jobs[*i];
            j.completed_stages.remove(&info.stage_id);
            j.active_stages += 1;
        }
        let p = self.pools.entry(pool.clone()).or_default();
        if !p.contains(&info.stage_id) {
            p.push(info.stage_id);
        }
        self.write_pool(&pool);
        for r in &info.rdd_infos {
            if r.storage_level.is_valid() && !self.live_rdds.contains_key(&r.id) {
                self.live_rdds.insert(
                    r.id,
                    LiveRdd {
                        info: r.clone(),
                        memory_used: 0,
                        disk_used: 0,
                        level_description: r.storage_level.description(),
                        partitions: vec![],
                        distributions: vec![],
                    },
                );
            }
        }
    }

    fn on_task_start(&mut self, stage_id: i32, attempt: i32, info: &TaskInfo) {
        let (task_info, accums) = split_accums(info);
        let task = LiveTask {
            info: task_info,
            accums,
            stage_id,
            stage_attempt_id: attempt,
            last_update_time: self.last_update_time,
            metrics: TaskMetrics::filled(-1),
            error_message: None,
        };
        self.live_tasks.insert(info.task_id, task);
        let key = (stage_id, attempt);
        let mut need_cleanup = false;
        if let Some(stage) = self.live_stages.get_mut(&key) {
            if info.speculative {
                let s = stage.speculation.get_or_insert_with(SpeculationStageSummary::default);
                s.num_active_tasks += 1;
                s.num_tasks += 1;
                let s = s.clone();
                self.store.speculation.insert(key, s);
            }
            stage.active_tasks += 1;
            stage.first_launch_time = stage.first_launch_time.min(info.launch_time);
            let c = stage.locality_summary.get(&info.locality).copied().unwrap_or(0) + 1;
            stage.locality_summary.insert(info.locality.clone(), c);
            *stage.active_tasks_per_executor.entry(info.executor_id.clone()).or_default() += 1;
            for &j in &stage.jobs {
                self.jobs[j].active_tasks += 1;
            }
            stage.saved_tasks += 1;
            if stage.saved_tasks > self.conf.retained_tasks as i64 && !stage.cleaning {
                stage.cleaning = true;
                need_cleanup = true;
            }
        }
        if need_cleanup {
            self.cleanup_tasks(key);
        }
        if let Some(i) = self.live_executors.get(&info.executor_id).copied() {
            self.executors[i].active_tasks += 1;
            self.executors[i].total_tasks += 1;
        }
    }

    fn on_task_end(
        &mut self,
        stage_id: i32,
        attempt: i32,
        reason: &TaskEndReason,
        info: &TaskInfo,
        executor_metrics: &ExecutorMetrics,
        metrics: &EventTaskMetrics,
    ) {
        let mut delta: Option<TaskMetrics> = None;
        if let Some(mut task) = self.live_tasks.remove(&info.task_id) {
            (task.info, task.accums) = split_accums(info);
            task.error_message = match reason {
                TaskEndReason::Success => None,
                TaskEndReason::TaskKilled { reason } => Some(reason.clone()),
                other => other.to_error_string(),
            };
            delta = Some(task.update_metrics(metrics));
            self.write_task(&task);
        }
        let (completed_d, failed_d, killed_d, active_d) = match reason {
            TaskEndReason::Success => (1, 0, 0, 1),
            TaskEndReason::TaskKilled { .. } => (0, 0, 1, 1),
            TaskEndReason::TaskCommitDenied { .. } => (0, 0, 1, 1),
            TaskEndReason::Resubmitted => (0, 1, 0, 0),
            _ => (0, 1, 0, 1),
        };
        let killed_key: Option<String> = match reason {
            TaskEndReason::TaskKilled { reason } => Some(reason.clone()),
            TaskEndReason::TaskCommitDenied { .. } => reason.to_error_string(),
            _ => None,
        };
        let key = (stage_id, attempt);
        if self.live_stages.contains_key(&key) {
            let (remove_stage, jobs) = {
                let stage = self.live_stages.get_mut(&key).unwrap();
                if let Some(d) = &delta {
                    stage.metrics = stage.metrics.add(d);
                }
                stage.active_tasks -= active_d;
                stage.completed_tasks += completed_d;
                if completed_d > 0 {
                    stage.completed_indices.insert(info.index);
                }
                stage.failed_tasks += failed_d;
                stage.killed_tasks += killed_d;
                if killed_d > 0
                    && let Some(k) = &killed_key {
                        let c = stage.killed_summary.get(k).copied().unwrap_or(0) + 1;
                        stage.killed_summary.insert(k.clone(), c);
                    }
                *stage.active_tasks_per_executor.entry(info.executor_id.clone()).or_default() -= active_d;
                stage.peak.compare_and_update_peak_values(executor_metrics);
                stage.exec_summary(&info.executor_id).peak.compare_and_update_peak_values(executor_metrics);
                let remove = stage.active_tasks == 0 && (stage.status == StageStatus::Complete || stage.status == StageStatus::Failed);
                (remove, stage.jobs.clone())
            };
            if remove_stage {
                self.write_stage(key, true);
            }
            let task_index = ((stage_id as i64) << 32) | (info.index as i64 & 0xffff_ffff);
            for j in jobs {
                let job = &mut self.jobs[j];
                job.active_tasks -= active_d;
                job.completed_tasks += completed_d;
                if completed_d > 0 {
                    job.completed_indices.insert(task_index);
                }
                job.failed_tasks += failed_d;
                job.killed_tasks += killed_d;
                if killed_d > 0
                    && let Some(k) = &killed_key {
                        let c = job.killed_summary.get(k).copied().unwrap_or(0) + 1;
                        job.killed_summary.insert(k.clone(), c);
                    }
                if remove_stage {
                    self.write_job(j, false);
                }
            }
            let is_last = {
                let stage = self.live_stages.get_mut(&key).unwrap();
                let es = stage.exec_summary(&info.executor_id);
                es.task_time += info.duration();
                es.succeeded_tasks += completed_d;
                es.failed_tasks += failed_d;
                es.killed_tasks += killed_d;
                if let Some(d) = &delta {
                    es.metrics = es.metrics.add(d);
                }
                stage.active_tasks_per_executor.get(&info.executor_id).copied().unwrap_or(0) == 0
            };
            if is_last {
                self.write_exec_summary(key, &info.executor_id);
            }
            if info.speculative {
                let stage = self.live_stages.get_mut(&key).unwrap();
                let s = stage.speculation.get_or_insert_with(SpeculationStageSummary::default);
                s.num_active_tasks -= 1;
                s.num_completed_tasks += completed_d;
                s.num_failed_tasks += failed_d;
                s.num_killed_tasks += killed_d;
                let s = s.clone();
                self.store.speculation.insert(key, s);
            }
            let need_cleanup = {
                let stage = self.live_stages.get_mut(&key).unwrap();
                if !stage.cleaning && stage.saved_tasks > self.conf.retained_tasks as i64 {
                    stage.cleaning = true;
                    true
                } else {
                    false
                }
            };
            if need_cleanup {
                self.cleanup_tasks(key);
            }
            if remove_stage {
                self.live_stages.remove(&key);
            }
        }
        if let Some(i) = self.live_executors.get(&info.executor_id).copied() {
            let e = &mut self.executors[i];
            e.active_tasks -= active_d;
            e.completed_tasks += completed_d;
            e.failed_tasks += failed_d;
            e.total_duration += info.duration();
            e.peak.compare_and_update_peak_values(executor_metrics);
            if !matches!(reason, TaskEndReason::Resubmitted) {
                e.total_gc_time += metrics.jvm_gc_time;
                e.total_input_bytes += metrics.input_bytes_read;
                e.total_shuffle_read += metrics.sr_local_bytes_read + metrics.sr_remote_bytes_read;
                e.total_shuffle_write += metrics.sw_bytes_written;
            }
            if e.active_tasks == 0 {
                self.write_executor(i, false);
            }
        }
    }

    fn on_stage_completed(&mut self, info: &StageInfo) {
        let key = (info.stage_id, info.attempt_id);
        if self.live_stages.contains_key(&key) {
            let (status, jobs, pool, excluded, execs) = {
                let stage = self.live_stages.get_mut(&key).unwrap();
                stage.info = info.clone();
                stage.status = if info.failure_reason.is_some() {
                    StageStatus::Failed
                } else if info.submission_time.is_some() {
                    StageStatus::Complete
                } else {
                    StageStatus::Skipped
                };
                (
                    stage.status,
                    stage.jobs.clone(),
                    stage.scheduling_pool.clone(),
                    stage.excluded_executors.clone(),
                    stage.exec_summary_order.clone(),
                )
            };
            for e in &execs {
                self.write_exec_summary(key, e);
            }
            for j in jobs {
                let job = &mut self.jobs[j];
                match status {
                    StageStatus::Complete => {
                        job.completed_stages.insert(info.stage_id);
                    }
                    StageStatus::Skipped => {
                        if !job.skipped_stages.contains(&info.stage_id) {
                            job.skipped_stages.push(info.stage_id);
                        }
                        job.skipped_tasks += info.num_tasks;
                    }
                    _ => job.failed_stages += 1,
                }
                job.active_stages -= 1;
            }
            if let Some(p) = self.pools.get_mut(&pool) {
                p.retain(|x| *x != info.stage_id);
                self.write_pool(&pool);
            }
            for e in excluded {
                if let Some(i) = self.live_executors.get(&e).copied() {
                    self.executors[i].excluded_in_stages.remove(&info.stage_id);
                }
            }
            let remove = self.live_stages[&key].active_tasks == 0;
            self.write_stage(key, remove);
            if remove {
                self.live_stages.remove(&key);
            }
            if status == StageStatus::Complete {
                self.store.app_summary.1 += 1;
            }
        }
        let live_stages = &self.live_stages;
        let execs = &self.executors;
        self.dead_executors.retain(|_, i| {
            let rt = execs[*i].remove_time.unwrap_or(0);
            live_stages.values().any(|s| s.info.submission_time.unwrap_or(0) < rt)
        });
    }

    fn on_unpersist_rdd(&mut self, rdd_id: i32) {
        if let Some(rdd) = self.live_rdds.remove(&rdd_id) {
            for p in &rdd.partitions {
                for e in &p.executors {
                    if let Some(i) = self.live_executors.get(e).copied() {
                        self.executors[i].rdd_blocks -= 1;
                    }
                }
            }
            for d in &rdd.distributions {
                if let Some(i) = self.live_executors.get(&d.executor_id).copied() {
                    let e = &mut self.executors[i];
                    if e.has_memory_info() {
                        if rdd.info.storage_level.use_off_heap {
                            e.used_off_heap = add_delta(e.used_off_heap, -d.off_heap_used);
                        } else {
                            e.used_on_heap = add_delta(e.used_on_heap, -d.on_heap_used);
                        }
                    }
                    e.memory_used = add_delta(e.memory_used, -d.memory_used);
                    e.disk_used = add_delta(e.disk_used, -d.disk_used);
                }
            }
        }
        self.store.rdds.remove(&rdd_id);
    }

    fn on_executor_metrics_update(
        &mut self,
        exec_id: &str,
        accum_updates: &[(i64, i32, i32, Vec<AccumulableInfo>)],
        executor_updates: &[((i32, i32), ExecutorMetrics)],
    ) {
        for (task_id, sid, satt, accums) in accum_updates {
            if let Some(task) = self.live_tasks.get_mut(task_id) {
                let m = event_metrics_from_accums(accums);
                let delta = task.update_metrics(&m);
                if let Some(stage) = self.live_stages.get_mut(&(*sid, *satt)) {
                    stage.metrics = stage.metrics.add(&delta);
                    let es = stage.exec_summary(exec_id);
                    es.metrics = es.metrics.add(&delta);
                }
            }
        }
        for (key, peak) in executor_updates {
            if let Some(i) = self.live_executors.get(exec_id).copied()
                && self.executors[i].peak.compare_and_update_peak_values(peak) {
                    self.write_executor(i, false);
                }
            self.update_stage_peak(*key, exec_id, peak);
        }
    }

    fn update_stage_peak(&mut self, key: (i32, i32), exec_id: &str, m: &ExecutorMetrics) {
        if !self.live_stages.contains_key(&key) {
            return;
        }
        let stage_updated = self.live_stages.get_mut(&key).unwrap().peak.compare_and_update_peak_values(m);
        if stage_updated {
            self.write_stage(key, false);
        }
        let es_updated = self.live_stages.get_mut(&key).unwrap().exec_summary(exec_id).peak.compare_and_update_peak_values(m);
        if es_updated {
            self.write_exec_summary(key, exec_id);
        }
    }

    fn on_block_updated(&mut self, exec_id: &str, _host_port: &str, block_id: &str, level: &StorageLevel, mem: i64, disk: i64) {
        // only RDD and broadcast blocks affect the status store
        if let Some(rest) = block_id.strip_prefix("rdd_") {
            let rdd_id: i32 = rest.split('_').next().and_then(|x| x.parse().ok()).unwrap_or(-1);
            self.update_rdd_block(exec_id, rdd_id, block_id, level, mem, disk);
        } else if block_id.starts_with("broadcast_")
            && let Some(i) = self.live_executors.get(exec_id).copied() {
                let disk_d = disk * if level.use_disk { 1 } else { -1 };
                let mem_d = mem * if level.use_memory { 1 } else { -1 };
                update_exec_mem(&mut self.executors[i], level, mem_d, disk_d);
            }
    }

    fn update_rdd_block(&mut self, exec_id: &str, rdd_id: i32, block: &str, level: &StorageLevel, mem: i64, disk: i64) {
        let disk_d = disk * if level.use_disk { 1 } else { -1 };
        let mem_d = mem * if level.use_memory { 1 } else { -1 };
        let exec_idx = self.live_executors.get(exec_id).copied();
        if let Some(i) = exec_idx {
            update_exec_mem(&mut self.executors[i], level, mem_d, disk_d);
        }
        let mut rdd_blocks_delta = 0;
        if self.live_rdds.contains_key(&rdd_id) {
            let rdd_level = self.live_rdds[&rdd_id].info.storage_level.clone();
            {
                let rdd = self.live_rdds.get_mut(&rdd_id).unwrap();
                let part = rdd.partition_mut(block);
                let executors = if level.is_valid() {
                    if part.executors.iter().any(|e| e == exec_id) {
                        part.executors.clone()
                    } else {
                        rdd_blocks_delta = 1;
                        let mut v = part.executors.clone();
                        v.push(exec_id.to_string());
                        v
                    }
                } else {
                    rdd_blocks_delta = -1;
                    part.executors.iter().filter(|e| *e != exec_id).cloned().collect()
                };
                if !executors.is_empty() {
                    part.memory_used = add_delta(part.memory_used, mem_d);
                    part.disk_used = add_delta(part.disk_used, disk_d);
                    part.storage_level = partition_level(&rdd_level, part.memory_used, part.disk_used, executors.len());
                    part.executors = executors;
                } else {
                    rdd.partitions.retain(|p| p.block_name != block);
                }
            }
            if let Some(i) = exec_idx {
                let exec_has_mem = self.executors[i].has_memory_info();
                let rdd_blocks = self.executors[i].rdd_blocks;
                let rdd = self.live_rdds.get_mut(&rdd_id).unwrap();
                if rdd_blocks + rdd_blocks_delta > 0 {
                    let d = match rdd.distributions.iter().position(|d| d.executor_id == exec_id) {
                        Some(p) => &mut rdd.distributions[p],
                        None => {
                            rdd.distributions.push(LiveRddDistribution {
                                executor_id: exec_id.to_string(),
                                memory_used: 0,
                                disk_used: 0,
                                on_heap_used: 0,
                                off_heap_used: 0,
                                last_update: None,
                            });
                            rdd.distributions.last_mut().unwrap()
                        }
                    };
                    d.memory_used = add_delta(d.memory_used, mem_d);
                    d.disk_used = add_delta(d.disk_used, disk_d);
                    if exec_has_mem {
                        if level.use_off_heap {
                            d.off_heap_used = add_delta(d.off_heap_used, mem_d);
                        } else {
                            d.on_heap_used = add_delta(d.on_heap_used, mem_d);
                        }
                    }
                    d.last_update = None;
                } else {
                    rdd.distributions.retain(|d| d.executor_id != exec_id);
                }
                let others: Vec<i32> = self.live_rdds.keys().copied().filter(|k| *k != rdd_id).collect();
                for o in others {
                    let has = {
                        let r = self.live_rdds.get_mut(&o).unwrap();
                        match r.distributions.iter_mut().find(|d| d.executor_id == exec_id) {
                            Some(d) => {
                                d.last_update = None;
                                true
                            }
                            None => false,
                        }
                    };
                    if has {
                        self.write_rdd(o);
                    }
                }
            }
            {
                let rdd = self.live_rdds.get_mut(&rdd_id).unwrap();
                rdd.memory_used = add_delta(rdd.memory_used, mem_d);
                rdd.disk_used = add_delta(rdd.disk_used, disk_d);
            }
            self.write_rdd(rdd_id);
        }
        if let Some(i) = exec_idx {
            self.executors[i].rdd_blocks += rdd_blocks_delta;
        }
    }

    /// End of replay: `ElementTrackingStore.close()` runs the flush triggers.
    /// Re-time a listener for a new view of an in-progress log: what a fresh
    /// replay with `lastUpdated = t` would have used.
    pub fn set_last_update_time(&mut self, t: i64) {
        self.last_update_time = Some(t);
        for task in self.live_tasks.values_mut() {
            task.last_update_time = Some(t);
        }
    }

    /// Hands off statements that ended a while ago (see
    /// `QueryTracker::take_closed`), for a running application.
    pub fn take_closed_statements(&mut self, quiet_ms: i64, min_batch: usize, max_wait_ms: i64) -> Vec<crate::status::queries::Statement> {
        self.queries.take_closed(quiet_ms, min_batch, max_wait_ms)
    }

    /// Clones the listener to build a live snapshot; when `include_queries` is
    /// false (HTTP reads that never hand off statements), skips cloning
    /// `QueryTracker` to avoid duplicating thousands of SQL statements in RAM.
    pub fn clone_for_view(&mut self, include_queries: bool) -> Self {
        if include_queries {
            return self.clone();
        }
        let saved = std::mem::take(&mut self.queries);
        let cloned = self.clone();
        self.queries = saved;
        cloned
    }

    pub fn finish(mut self) -> AppStore {
        let mut keys: Vec<(i32, i32)> = self.live_stages.keys().copied().collect();
        keys.sort();
        for key in keys {
            self.write_stage(key, false);
            let execs = self.live_stages[&key].exec_summary_order.clone();
            for e in execs {
                self.write_exec_summary(key, &e);
            }
        }
        let mut jobs: Vec<usize> = self.live_jobs.values().copied().collect();
        jobs.sort();
        for j in jobs {
            self.write_job(j, false);
        }
        for id in self.live_executor_order.clone() {
            if let Some(i) = self.live_executors.get(&id).copied() {
                self.write_executor(i, false);
            }
        }
        for t in std::mem::take(&mut self.live_tasks).into_values() {
            self.write_task(&t);
        }
        let rdds: Vec<i32> = self.live_rdds.keys().copied().collect();
        for r in rdds {
            self.write_rdd(r);
        }
        let pools: Vec<String> = self.pools.keys().cloned().collect();
        for p in pools {
            self.write_pool(&p);
        }
        let mut sql = std::mem::take(&mut self.sql);
        sql.flush(&mut self.store);
        if self.collect_statements {
            self.store.statements = crate::status::store::StatementSet::new(crate::status::store::Statements::Full(self.queries.into_statements()));
        }
        self.store.shrink_to_fit();
        self.store
    }
}

fn update_exec_mem(exec: &mut LiveExecutor, level: &StorageLevel, mem_d: i64, disk_d: i64) {
    if exec.has_memory_info() {
        if level.use_off_heap {
            exec.used_off_heap = add_delta(exec.used_off_heap, mem_d);
        } else {
            exec.used_on_heap = add_delta(exec.used_on_heap, mem_d);
        }
    }
    exec.memory_used = add_delta(exec.memory_used, mem_d);
    exec.disk_used = add_delta(exec.disk_used, disk_d);
}

fn prop(p: &Props, key: &str) -> Option<String> {
    p.as_ref().and_then(|v| v.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v.clone()))
}

/// `TaskMetrics.fromAccumulatorInfos`
fn event_metrics_from_accums(accums: &[AccumulableInfo]) -> EventTaskMetrics {
    let mut m = EventTaskMetrics::default();
    for a in accums {
        let Some(name) = a.name.as_deref() else { continue };
        let Some(v) = a.update.as_ref().and_then(|u| u.as_long()) else { continue };
        match name {
            "internal.metrics.executorDeserializeTime" => m.executor_deserialize_time = v,
            "internal.metrics.executorDeserializeCpuTime" => m.executor_deserialize_cpu_time = v,
            "internal.metrics.executorRunTime" => m.executor_run_time = v,
            "internal.metrics.executorCpuTime" => m.executor_cpu_time = v,
            "internal.metrics.resultSize" => m.result_size = v,
            "internal.metrics.jvmGCTime" => m.jvm_gc_time = v,
            "internal.metrics.resultSerializationTime" => m.result_serialization_time = v,
            "internal.metrics.memoryBytesSpilled" => m.memory_bytes_spilled = v,
            "internal.metrics.diskBytesSpilled" => m.disk_bytes_spilled = v,
            "internal.metrics.peakExecutionMemory" => m.peak_execution_memory = v,
            "internal.metrics.input.bytesRead" => m.input_bytes_read = v,
            "internal.metrics.input.recordsRead" => m.input_records_read = v,
            "internal.metrics.output.bytesWritten" => m.output_bytes_written = v,
            "internal.metrics.output.recordsWritten" => m.output_records_written = v,
            "internal.metrics.shuffle.read.remoteBlocksFetched" => m.sr_remote_blocks_fetched = v,
            "internal.metrics.shuffle.read.localBlocksFetched" => m.sr_local_blocks_fetched = v,
            "internal.metrics.shuffle.read.remoteBytesRead" => m.sr_remote_bytes_read = v,
            "internal.metrics.shuffle.read.remoteBytesReadToDisk" => m.sr_remote_bytes_read_to_disk = v,
            "internal.metrics.shuffle.read.localBytesRead" => m.sr_local_bytes_read = v,
            "internal.metrics.shuffle.read.fetchWaitTime" => m.sr_fetch_wait_time = v,
            "internal.metrics.shuffle.read.recordsRead" => m.sr_records_read = v,
            "internal.metrics.shuffle.read.remoteReqsDuration" => m.sr_remote_reqs_duration = v,
            "internal.metrics.shuffle.push.read.corruptMergedBlockChunks" => m.sp_corrupt_merged_block_chunks = v,
            "internal.metrics.shuffle.push.read.mergedFetchFallbackCount" => m.sp_merged_fetch_fallback_count = v,
            "internal.metrics.shuffle.push.read.remoteMergedBlocksFetched" => m.sp_remote_merged_blocks_fetched = v,
            "internal.metrics.shuffle.push.read.localMergedBlocksFetched" => m.sp_local_merged_blocks_fetched = v,
            "internal.metrics.shuffle.push.read.remoteMergedChunksFetched" => m.sp_remote_merged_chunks_fetched = v,
            "internal.metrics.shuffle.push.read.localMergedChunksFetched" => m.sp_local_merged_chunks_fetched = v,
            "internal.metrics.shuffle.push.read.remoteMergedBytesRead" => m.sp_remote_merged_bytes_read = v,
            "internal.metrics.shuffle.push.read.localMergedBytesRead" => m.sp_local_merged_bytes_read = v,
            "internal.metrics.shuffle.push.read.remoteMergedReqsDuration" => m.sp_remote_merged_reqs_duration = v,
            "internal.metrics.shuffle.write.bytesWritten" => m.sw_bytes_written = v,
            "internal.metrics.shuffle.write.recordsWritten" => m.sw_records_written = v,
            "internal.metrics.shuffle.write.writeTime" => m.sw_write_time = v,
            _ => {}
        }
    }
    m
}

#[cfg(test)]
mod retention_tests {
    use super::*;

    #[test]
    fn total_task_budget_applies_to_small_stages_and_final_flush() {
        let conf = StatusConfig { max_total_tasks: 50, ..Default::default() };
        let mut listener = AppStatusListener::new(conf, Some(1000));
        for id in 0..200 {
            let event = format!(r#"{{"Event":"SparkListenerTaskStart","Stage ID":{},"Task Info":{{"Task ID":{id},"Launch Time":1}}}}"#, id / 10);
            listener.on_event(&crate::events::parse_event(&event).unwrap());
        }
        let store = listener.finish();
        assert!(store.tasks.len() <= 50);
        assert_eq!(store.tasks.len() as u64 + store.trimmed_tasks, 200);
        assert_eq!(store.stage_tasks.values().map(|ids| ids.len()).sum::<usize>(), store.tasks.len());
    }
}
