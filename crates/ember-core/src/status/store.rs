//! The written application state: the Rust counterpart of the KVStore an
//! `AppStatusListener` writes into during replay.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::model::*;
use super::sql::{SparkPlanGraph, SqlExecutionUiData};
use super::opgraph::RddOperationGraph;

#[derive(Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct AppStore {
    pub app_info: Option<ApplicationInfo>,
    pub app_summary: (i32, i32),
    pub environment: Option<EnvironmentInfo>,
    pub resource_profiles: BTreeMap<i32, ResourceProfileInfo>,
    pub jobs: BTreeMap<i32, JobDataWrapper>,
    pub stages: BTreeMap<(i32, i32), StageDataWrapper>,
    pub tasks: HashMap<i64, TaskDataWrapper>,
    /// index "stage": stage key -> task ids
    pub stage_tasks: HashMap<(i32, i32), BTreeSet<i64>>,
    pub executors: BTreeMap<String, ExecutorSummary>,
    pub exec_stage_summaries: BTreeMap<(i32, i32, String), ExecutorStageSummary>,
    pub speculation: BTreeMap<(i32, i32), SpeculationStageSummary>,
    pub rdds: BTreeMap<i32, RddStorageInfo>,
    pub op_graphs: BTreeMap<i32, RddOperationGraph>,
    pub pools: BTreeMap<String, Vec<i32>>,
    pub processes: BTreeMap<String, ProcessSummary>,
    pub sql_executions: BTreeMap<i64, SqlExecutionUiData>,
    pub sql_graphs: BTreeMap<i64, SparkPlanGraph>,
    /// Ember: the SQL statements this replay produced, independent of
    /// Spark's retention, for the indexer to write once. Not part of
    /// snapshots, and taken rather than cloned, so cached stores don't hold
    /// them.
    #[serde(skip)]
    pub statements: StatementSet,
    /// `spark.history.custom.executor.log.url` when it applies to this
    /// attempt (set by the history provider; not part of a snapshot)
    #[serde(skip)]
    pub log_url_pattern: Option<String>,
    /// stage id -> parent stage ids (from StageInfo), for the warehouse DAG
    #[serde(default)]
    pub stage_parents: BTreeMap<i32, Vec<i32>>,
    /// Structured Streaming runs by run id
    #[serde(default)]
    pub streaming: BTreeMap<String, crate::status::streaming::StreamingQuery>,
    /// Ember: task rows dropped to stay within `ember.ui.maxTotalTasks`
    /// (stage and job totals are unaffected; only per-task rows and the
    /// task-metric quantiles of the oldest stages are)
    #[serde(default)]
    pub trimmed_tasks: u64,
}

impl AppStore {
    pub fn write_task(&mut self, t: TaskDataWrapper) {
        self.stage_tasks.entry((t.stage_id, t.stage_attempt_id)).or_default().insert(t.task_id);
        self.tasks.insert(t.task_id, t);
    }

    pub fn delete_task(&mut self, id: i64) {
        if let Some(t) = self.tasks.remove(&id)
            && let Some(s) = self.stage_tasks.get_mut(&(t.stage_id, t.stage_attempt_id)) {
                s.remove(&id);
            }
    }

    pub fn tasks_of_stage(&self, key: (i32, i32)) -> Vec<&TaskDataWrapper> {
        match self.stage_tasks.get(&key) {
            Some(ids) => ids.iter().filter_map(|id| self.tasks.get(id)).collect(),
            None => vec![],
        }
    }

    pub fn remove_stage_data(&mut self, keys: &[(i32, i32)]) {
        for k in keys {
            self.exec_stage_summaries.retain(|(s, a, _), _| !(*s == k.0 && *a == k.1));
            if let Some(ids) = self.stage_tasks.remove(k) {
                for id in ids {
                    self.tasks.remove(&id);
                }
            }
        }
    }

    pub fn exec_summaries_for_stage(&self, stage: i32, attempt: i32) -> Vec<(&String, &ExecutorStageSummary)> {
        self.exec_stage_summaries
            .range((stage, attempt, String::new())..)
            .take_while(|((s, a, _), _)| *s == stage && *a == attempt)
            .map(|((_, _, e), v)| (e, v))
            .collect()
    }
}

/// What a replay found out about SQL statements, handed to the indexer once.
#[derive(Debug, Clone)]
pub enum Statements {
    /// every statement of the application (a full replay): replaces what is stored
    Full(Vec<crate::status::queries::Statement>),
    /// a running application: statements that ended since the last refresh,
    /// to append, and those still open, to replace the previous open set
    Live { closed: Vec<crate::status::queries::Statement>, open: Vec<crate::status::queries::Statement> },
}

#[derive(Default)]
pub struct StatementSet(std::sync::Mutex<Option<Statements>>);

impl StatementSet {
    pub fn new(s: Statements) -> StatementSet {
        StatementSet(std::sync::Mutex::new(Some(s)))
    }

    pub fn take(&self) -> Option<Statements> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    pub fn put(&self, s: Statements) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(s);
    }

    /// For tests and tools: the statements without taking them.
    pub fn peek(&self) -> Option<Statements> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl Clone for StatementSet {
    fn clone(&self) -> StatementSet {
        StatementSet(std::sync::Mutex::new(self.peek()))
    }
}

impl AppStore {
    /// Rough heap size, for the UI cache's memory budget. Tasks dominate:
    /// a store holding 192,000 tasks measured about 210 MB, ~1.1 KB a task.
    pub fn approx_bytes(&self) -> usize {
        64 * 1024
            + self.tasks.len() * 1100
            + self.stages.len() * 2000
            + self.jobs.len() * 500
            + self.executors.len() * 2000
            + self.sql_executions.len() * 1000
            + self.sql_graphs.values().map(|g| g.nodes.len() * 600 + g.edges.len() * 16).sum::<usize>()
    }
}
