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
    /// Ember: every SQL statement of the run, independent of Spark's retention
    #[serde(default)]
    pub statements: Vec<crate::status::queries::Statement>,
}

impl AppStore {
    pub fn write_task(&mut self, t: TaskDataWrapper) {
        self.stage_tasks.entry((t.stage_id, t.stage_attempt_id)).or_default().insert(t.task_id);
        self.tasks.insert(t.task_id, t);
    }

    pub fn delete_task(&mut self, id: i64) {
        if let Some(t) = self.tasks.remove(&id) {
            if let Some(s) = self.stage_tasks.get_mut(&(t.stage_id, t.stage_attempt_id)) {
                s.remove(&id);
            }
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
