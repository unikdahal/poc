//! Port of `SQLAppStatusListener`, `SparkPlanGraph` and `MetricUtils`.

use std::collections::{BTreeSet, HashMap};

use serde_json::Value;

use super::model::{JobStatus, Obj, SMap};
use super::store::AppStore;
use crate::compat::javafmt::{bytes_to_string, group_thousands, ms_duration_to_string, number_format_decimal};
use crate::events::{AccumulableInfo, SparkPlanInfo, SqlPlanMetric};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PlanNode {
    pub id: i64,
    pub name: String,
    pub desc: String,
    pub metrics: Vec<SqlPlanMetric>,
    /// Some(children) when this is a WholeStageCodegen cluster
    pub cluster: Option<Vec<PlanNode>>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct SparkPlanGraph {
    pub nodes: Vec<PlanNode>,
    pub edges: Vec<(i64, i64)>,
}

impl SparkPlanGraph {
    pub fn build(plan: &SparkPlanInfo) -> SparkPlanGraph {
        let mut g = Builder { next_id: 0, nodes: vec![], edges: vec![], exchanges: vec![] };
        g.build(plan, None, None);
        SparkPlanGraph { nodes: g.nodes, edges: g.edges }
    }

    /// `allNodes`: clusters are listed after their children.
    pub fn all_nodes(&self) -> impl Iterator<Item = &PlanNode> {
        self.nodes.iter().flat_map(|n| n.cluster.iter().flatten().chain(std::iter::once(n)))
    }

    /// `SparkPlanGraph.makeDotFile`
    pub fn make_dot_file(&self, metrics: &HashMap<i64, String>) -> String {
        let mut dot = String::from("digraph G {\n");
        for n in &self.nodes {
            dot.push_str(&dot_node(n, metrics));
            dot.push('\n');
        }
        for (f, t) in &self.edges {
            dot.push_str(&format!("  {f}->{t};\n\n"));
        }
        dot.push('}');
        dot
    }
}

fn dot_node(n: &PlanNode, metrics: &HashMap<i64, String>) -> String {
    use crate::status::opgraph::escape_java;
    match &n.cluster {
        None => {
            let values: Vec<String> = n
                .metrics
                .iter()
                .filter_map(|m| {
                    metrics.get(&m.accumulator_id).map(|v| {
                        if v.contains(':') {
                            format!("{} {}", m.name, v)
                        } else {
                            format!("{}: {}", m.name, v)
                        }
                    })
                })
                .collect();
            let label = if !values.is_empty() {
                let b = format!("<b>{}</b><br><br>{}", n.name, values.join("<br>"));
                escape_java(&b.replace('\n', "<br>"))
            } else {
                format!("<br><b>{}</b><br><br>", escape_java(&n.name))
            };
            format!("  {} [id=\"node{}\" labelType=\"html\" label=\"{}\" tooltip=\"{}\"];", n.id, n.id, label, escape_java(&n.desc))
        }
        Some(children) => {
            let duration: Vec<&SqlPlanMetric> = n.metrics.iter().filter(|m| m.name.starts_with("duration")).collect();
            let label = match duration.first() {
                Some(d) => match metrics.get(&d.accumulator_id) {
                    Some(v) => format!("{}\n \n{}: {}", n.name, d.name, v),
                    None => n.name.clone(),
                },
                None => n.name.clone(),
            };
            let inner: Vec<String> = children.iter().map(|c| dot_node(c, metrics)).collect();
            format!(
                "\n  subgraph cluster{id} {{\n    isCluster=\"true\";\n    id=\"cluster{id}\";\n    label=\"{}\";\n    tooltip=\"{}\";\n    {}\n  }}\n     ",
                escape_java(&label),
                escape_java(&n.desc),
                inner.join("    \n"),
                id = n.id
            )
        }
    }
}

struct Builder<'a> {
    next_id: i64,
    nodes: Vec<PlanNode>,
    edges: Vec<(i64, i64)>,
    // Borrow the original subtrees. Serializing each nested exchange into
    // a string key duplicates every descendant for every ancestor.
    exchanges: Vec<(&'a SparkPlanInfo, i64)>,
}

impl<'a> Builder<'a> {
    fn exchange(&self, p: &SparkPlanInfo) -> Option<i64> {
        self.exchanges.iter().find(|(plan, _)| *plan == p).map(|x| x.1)
    }

    /// `subgraph` is the index in `self.nodes` of the WholeStageCodegen cluster.
    fn build(&mut self, p: &'a SparkPlanInfo, parent: Option<i64>, subgraph: Option<usize>) {
        let name = p.node_name.as_str();
        if name.starts_with("WholeStageCodegen") {
            let id = self.next_id;
            self.next_id += 1;
            self.nodes.push(PlanNode {
                id,
                name: p.node_name.clone(),
                desc: p.simple_string.clone(),
                metrics: p.metrics.clone(),
                cluster: Some(vec![]),
            });
            let idx = self.nodes.len() - 1;
            if let Some(c) = p.children.first() {
                self.build(c, parent, Some(idx));
            }
            return;
        }
        match name {
            "InputAdapter" => {
                if let Some(c) = p.children.first() {
                    self.build(c, parent, None);
                }
                return;
            }
            "BroadcastQueryStage" | "ShuffleQueryStage" => {
                if let Some(c) = p.children.first() {
                    if let Some(node) = self.exchange(c) {
                        if let Some(par) = parent {
                            self.edges.push((node, par));
                        }
                    } else {
                        self.build(c, parent, None);
                    }
                }
                return;
            }
            "TableCacheQueryStage" | "ResultQueryStage" => {
                if let Some(c) = p.children.first() {
                    self.build(c, parent, None);
                }
                return;
            }
            "Subquery" if subgraph.is_some() => {
                self.build(p, parent, None);
                return;
            }
            "Subquery" if self.exchange(p).is_some() => {
                let node = self.exchange(p).unwrap();
                if let Some(par) = parent {
                    self.edges.push((node, par));
                }
                return;
            }
            "ReusedSubquery" => {
                if let Some(c) = p.children.first() {
                    self.build(c, parent, subgraph);
                }
                return;
            }
            "ReusedExchange" if p.children.first().is_some_and(|c| self.exchange(c).is_some()) => {
                let node = self.exchange(&p.children[0]).unwrap();
                if let Some(par) = parent {
                    self.edges.push((node, par));
                }
                return;
            }
            _ => {}
        }
        let id = self.next_id;
        self.next_id += 1;
        let node = PlanNode {
            id,
            name: p.node_name.clone(),
            desc: p.simple_string.clone(),
            metrics: p.metrics.clone(),
            cluster: None,
        };
        match subgraph {
            None => self.nodes.push(node),
            Some(i) => self.nodes[i].cluster.as_mut().unwrap().push(node),
        }
        if name.contains("Exchange") || name == "Subquery" {
            self.exchanges.push((p, id));
        }
        if let Some(par) = parent {
            self.edges.push((id, par));
        }
        for c in &p.children {
            self.build(c, Some(id), subgraph);
        }
    }
}

// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SqlExecutionUiData {
    pub execution_id: i64,
    pub root_execution_id: i64,
    pub description: Option<String>,
    pub details: Option<String>,
    pub physical_plan_description: Option<String>,
    pub modified_configs: Vec<(String, String)>,
    pub metrics: Vec<SqlPlanMetric>,
    pub submission_time: i64,
    pub completion_time: Option<i64>,
    pub error_message: Option<String>,
    pub jobs: SMap<i32, JobStatus>,
    pub stages: Vec<i32>,
    pub metric_values: Option<HashMap<i64, String>>,
    /// Ember: numeric total per accumulator (sum of non-negative task and
    /// driver values), for diagnostics and the warehouse. Not part of the API.
    #[serde(default)]
    pub metric_totals: Option<HashMap<i64, i64>>,
}

impl SqlExecutionUiData {
    pub fn execution_status(&self) -> &'static str {
        match &self.error_message {
            Some(e) if e.is_empty() => "COMPLETED",
            Some(_) => "FAILED",
            None if self.completion_time.is_none() => "RUNNING",
            None => {
                if self.jobs.entries.iter().any(|(_, s)| *s == JobStatus::Failed) {
                    "FAILED"
                } else {
                    "COMPLETED"
                }
            }
        }
    }

    pub fn completion_time_index(&self) -> i64 {
        self.completion_time.unwrap_or(-1)
    }
}

type SharedTypes = std::sync::Arc<std::sync::Mutex<HashMap<i64, String>>>;

#[derive(Clone)]
struct LiveExecution {
    execution_id: i64,
    root_execution_id: i64,
    description: Option<String>,
    details: Option<String>,
    physical_plan_description: Option<String>,
    modified_configs: Vec<(String, String)>,
    metrics: Vec<SqlPlanMetric>,
    metric_types: SharedTypes,
    submission_time: i64,
    completion_time: Option<i64>,
    error_message: Option<String>,
    jobs: SMap<i32, JobStatus>,
    stages: BTreeSet<i32>,
    stage_order: Vec<i32>,
    driver_accum_updates: Vec<(i64, i64)>,
    metrics_values: Option<HashMap<i64, String>>,
    metric_totals: Option<HashMap<i64, i64>>,
    end_events: usize,
}

impl LiveExecution {
    fn new(id: i64) -> Self {
        LiveExecution {
            execution_id: id,
            root_execution_id: 0,
            description: None,
            details: None,
            physical_plan_description: None,
            modified_configs: vec![],
            metrics: vec![],
            metric_types: SharedTypes::default(),
            submission_time: -1,
            completion_time: None,
            error_message: None,
            jobs: SMap::new(),
            stages: BTreeSet::new(),
            stage_order: vec![],
            driver_accum_updates: vec![],
            metrics_values: None,
            metric_totals: None,
            end_events: 0,
        }
    }

    fn add_metrics(&mut self, m: &[SqlPlanMetric]) {
        for x in m {
            self.metrics.push(x.clone());
            self.metric_types.lock().unwrap().insert(x.accumulator_id, x.metric_type.clone());
        }
    }

    fn to_data(&self) -> SqlExecutionUiData {
        SqlExecutionUiData {
            execution_id: self.execution_id,
            root_execution_id: self.root_execution_id,
            description: self.description.clone(),
            details: self.details.clone(),
            physical_plan_description: self.physical_plan_description.clone(),
            modified_configs: self.modified_configs.clone(),
            metrics: self.metrics.clone(),
            submission_time: self.submission_time,
            completion_time: self.completion_time,
            error_message: self.error_message.clone(),
            jobs: self.jobs.clone(),
            stages: self.stage_order.clone(),
            metric_values: self.metrics_values.clone(),
            metric_totals: self.metric_totals.clone(),
        }
    }
}

#[derive(Clone)]
struct LiveStageMetrics {
    stage_id: i32,
    attempt_id: i32,
    num_tasks: i32,
    accum_types: SharedTypes,
    task_indices: HashMap<i64, i32>,
    // One current contributor per partition. The first success freezes
    // that slot, so a speculative loser cannot change its value or owner.
    contributors: HashMap<i32, TaskSample>,
    updates: u64,
    /// accum id -> values per task index (insertion order of ids kept)
    task_metrics: Vec<(i64, Vec<i64>)>,
    task_metrics_idx: HashMap<i64, usize>,
}

#[derive(Clone, Copy)]
struct TaskSample {
    task_id: i64,
    successful: bool,
    /// Position among this stage's updates: Spark names the task that
    /// reached the maximum first when several tie.
    seq: u64,
}

impl LiveStageMetrics {
    fn new(stage_id: i32, attempt_id: i32, num_tasks: i32, accum_types: SharedTypes) -> Self {
        LiveStageMetrics {
            stage_id,
            attempt_id,
            num_tasks,
            accum_types,
            task_indices: HashMap::new(),
            contributors: HashMap::new(),
            updates: 0,
            task_metrics: vec![],
            task_metrics_idx: HashMap::new(),
        }
    }

    fn update(&mut self, task_id: i64, event_idx: i32, finished: bool, accums: &[AccumulableInfo]) {
        let task_idx = if event_idx == -1 {
            match self.task_indices.get(&task_id) {
                Some(i) => *i,
                None => return,
            }
        } else {
            // TaskEnd already carries its index. Only live tasks need
            // reverse lookups for subsequent heartbeat updates.
            self.task_indices.remove(&task_id);
            event_idx
        };
        if task_idx < 0 || task_idx >= self.num_tasks { return; }
        if let Some(prev) = self.contributors.get(&task_idx) {
            if prev.successful { return; }
            if prev.task_id != task_id {
                // A replacement may omit some of the failed attempt's
                // accumulators. Never carry them into its final totals.
                for (_, values) in &mut self.task_metrics {
                    values[task_idx as usize] = 0;
                }
            }
        }
        self.updates += 1;
        self.contributors.insert(task_idx, TaskSample { task_id, successful: finished, seq: self.updates });
        let types = self.accum_types.lock().unwrap();
        for acc in accums {
            let Some(update) = &acc.update else { continue };
            if !types.contains_key(&acc.id) { continue; }
            let value = update.as_long().unwrap_or(0);
            let slot = match self.task_metrics_idx.get(&acc.id) {
                Some(i) => *i,
                None => {
                    self.task_metrics.push((acc.id, vec![0; self.num_tasks.max(0) as usize]));
                    self.task_metrics_idx.insert(acc.id, self.task_metrics.len() - 1);
                    self.task_metrics.len() - 1
                }
            };
            self.task_metrics[slot].1[task_idx as usize] = value;
        }
    }
}

/// `MetricUtils.stringValue`
pub fn metric_string_value(metric_type: &str, values: &[i64], max_metrics: &[i64]) -> String {
    format_metric(metric_type, values.iter().copied(), max_metrics)
}

fn format_metric(metric_type: &str, values: impl Iterator<Item = i64>, max_metrics: &[i64]) -> String {
    if metric_type == "sum" {
        return group_thousands(values.fold(0i64, i64::wrapping_add));
    }
    let task_info = if max_metrics.is_empty() {
        "(driver)".to_string()
    } else {
        format!("(stage {}.{}: task {})", max_metrics[1], max_metrics[2], max_metrics[3])
    };
    const SUFFIX: &str = "(min, med, max (stageId: taskId))";
    if metric_type == "average" {
        let mut valid: Vec<i64> = values.filter(|v| *v > 0).collect();
        let f = |v: i64| number_format_decimal(v as f64 / 10.0);
        if valid.len() <= 1 {
            return f(valid.first().copied().unwrap_or(0));
        }
        valid.sort_unstable();
        return format!(
            "{SUFFIX}:\n({}, {}, {} {task_info})",
            f(valid[0]),
            f(valid[valid.len() / 2]),
            f(valid[valid.len() - 1])
        );
    }
    let fmt: Box<dyn Fn(i64) -> String> = match metric_type {
        "size" => Box::new(bytes_to_string),
        "timing" => Box::new(ms_duration_to_string),
        "nsTiming" => Box::new(|d: i64| ms_duration_to_string(d / 1_000_000)),
        _ => return "N/A".to_string(),
    };
    let mut valid: Vec<i64> = values.filter(|v| *v >= 0).collect();
    if valid.len() <= 1 {
        return fmt(valid.first().copied().unwrap_or(0));
    }
    valid.sort_unstable();
    let sum = valid.iter().fold(0i64, |a, b| a.wrapping_add(*b));
    format!(
        "total {SUFFIX}\n{} ({}, {}, {} {task_info})",
        fmt(sum),
        fmt(valid[0]),
        fmt(valid[valid.len() / 2]),
        fmt(valid[valid.len() - 1])
    )
}

#[derive(Default, Clone)]
pub struct SqlListener {
    live: HashMap<i64, LiveExecution>,
    stage_metrics: HashMap<i32, LiveStageMetrics>,
    retained_executions: usize,
}

impl SqlListener {
    pub fn new(retained_executions: usize) -> Self {
        SqlListener { retained_executions, ..Default::default() }
    }

    fn get_or_create(&mut self, id: i64) -> &mut LiveExecution {
        self.live.entry(id).or_insert_with(|| LiveExecution::new(id))
    }

    fn write(&mut self, store: &mut AppStore, id: i64) {
        let Some(e) = self.live.get(&id) else { return };
        let is_new = !store.sql_executions.contains_key(&id);
        store.sql_executions.insert(id, e.to_data());
        if is_new {
            self.check_triggers(store);
        }
    }

    fn check_triggers(&mut self, store: &mut AppStore) {
        let count = store.sql_executions.len();
        if count > self.retained_executions {
            let to_delete = count - self.retained_executions;
            let mut v: Vec<(i64, i64)> = store
                .sql_executions
                .values()
                .filter(|e| e.completion_time_index() >= 0)
                .map(|e| (e.completion_time_index(), e.execution_id))
                .collect();
            v.sort();
            for (_, id) in v.into_iter().take(to_delete) {
                store.sql_executions.remove(&id);
                store.sql_graphs.remove(&id);
            }
        }
    }

    fn update(&mut self, store: &mut AppStore, id: i64, force: bool) {
        let Some(e) = self.live.get(&id) else { return };
        if e.end_events > e.jobs.len() {
            self.write(store, id);
            self.remove_stale_metrics(id);
            self.live.remove(&id);
        } else if force {
            self.write(store, id);
        }
    }

    fn remove_stale_metrics(&mut self, id: i64) {
        let active: BTreeSet<i32> =
            self.live.iter().filter(|(k, _)| **k != id).flat_map(|(_, e)| e.stages.iter().copied()).collect();
        self.stage_metrics.retain(|s, _| active.contains(s));
    }

    fn is_sql_stage(&self, stage_id: i32) -> bool {
        self.live.values().any(|e| e.stages.contains(&stage_id))
    }

    pub fn on_job_start(&mut self, store: &mut AppStore, job_id: i32, stage_ids: &[i32], stages: &[(i32, i32)], exec_id: Option<i64>) {
        let Some(exec_id) = exec_id else { return };
        if !self.live.contains_key(&exec_id)
            && let Some(d) = store.sql_executions.get(&exec_id) {
                let mut e = LiveExecution::new(exec_id);
                e.root_execution_id = d.root_execution_id;
                e.description = d.description.clone();
                e.details = d.details.clone();
                e.physical_plan_description = d.physical_plan_description.clone();
                e.modified_configs = d.modified_configs.clone();
                e.add_metrics(&d.metrics);
                e.submission_time = d.submission_time;
                e.completion_time = d.completion_time;
                e.jobs = d.jobs.clone();
                e.stages = d.stages.iter().copied().collect();
                e.stage_order = d.stages.clone();
                e.metrics_values = d.metric_values.clone();
                e.metric_totals = d.metric_totals.clone();
                e.end_events = d.jobs.len() + 1;
                self.live.insert(exec_id, e);
            }
        let exec = self.get_or_create(exec_id);
        let types = exec.metric_types.clone();
        let has_types = !types.lock().unwrap().is_empty();
        exec.jobs.insert(job_id, JobStatus::Running);
        for s in stage_ids {
            if exec.stages.insert(*s) {
                exec.stage_order.push(*s);
            }
        }
        if has_types {
            for (sid, ntasks) in stages {
                // A second job can list an already completed shuffle. A new
                // attempt is identified by StageSubmitted, not by JobStart.
                self.stage_metrics.entry(*sid).or_insert_with(|| LiveStageMetrics::new(*sid, 0, *ntasks, types.clone()));
            }
        }
        self.update(store, exec_id, true);
    }

    pub fn on_stage_submitted(&mut self, stage_id: i32, attempt: i32) {
        if !self.is_sql_stage(stage_id) {
            return;
        }
        if let Some(sm) = self.stage_metrics.get(&stage_id)
            && sm.attempt_id != attempt {
                let n = LiveStageMetrics::new(stage_id, attempt, sm.num_tasks, sm.accum_types.clone());
                self.stage_metrics.insert(stage_id, n);
            }
    }

    pub fn on_job_end(&mut self, store: &mut AppStore, job_id: i32, succeeded: bool) {
        let ids: Vec<i64> = self.live.iter().filter(|(_, e)| e.jobs.get(&job_id).is_some()).map(|(k, _)| *k).collect();
        for id in ids {
            let e = self.live.get_mut(&id).unwrap();
            e.jobs.insert(job_id, if succeeded { JobStatus::Succeeded } else { JobStatus::Failed });
            e.end_events += 1;
            self.update(store, id, false);
        }
    }

    pub fn on_task_start(&mut self, stage_id: i32, attempt: i32, task_id: i64, index: i32) {
        if let Some(sm) = self.stage_metrics.get_mut(&stage_id)
            && sm.attempt_id == attempt {
                sm.task_indices.insert(task_id, index);
            }
    }

    pub fn on_task_end(&mut self, stage_id: i32, attempt: i32, task_id: i64, index: i32, accums: &[AccumulableInfo], successful: bool) {
        if !self.is_sql_stage(stage_id) {
            return;
        }
        if let Some(sm) = self.stage_metrics.get_mut(&stage_id)
            && sm.attempt_id == attempt {
                sm.update(task_id, index, successful, accums);
            }
    }

    pub fn on_executor_metrics_update(&mut self, updates: &[(i64, i32, i32, Vec<AccumulableInfo>)]) {
        for (task_id, stage_id, attempt, accums) in updates {
            if let Some(sm) = self.stage_metrics.get_mut(stage_id)
                && sm.attempt_id == *attempt {
                    sm.update(*task_id, -1, false, accums);
                }
        }
    }

    // the fields of SparkListenerSQLExecutionStart, as Spark's listener takes them
    #[allow(clippy::too_many_arguments)]
    pub fn on_execution_start(
        &mut self,
        store: &mut AppStore,
        id: i64,
        root: Option<i64>,
        description: &str,
        details: &str,
        plan_desc: &str,
        plan: &SparkPlanInfo,
        time: i64,
        modified_configs: &[(String, String)],
    ) {
        let graph = SparkPlanGraph::build(plan);
        let metrics = plan_metrics(&graph);
        store.sql_graphs.insert(id, graph);
        let e = self.get_or_create(id);
        e.root_execution_id = root.unwrap_or(id);
        e.description = Some(description.to_string());
        e.details = Some(details.to_string());
        e.physical_plan_description = Some(plan_desc.to_string());
        e.modified_configs = modified_configs.to_vec();
        e.add_metrics(&metrics);
        e.submission_time = time;
        self.update(store, id, false);
    }

    pub fn on_adaptive_update(&mut self, store: &mut AppStore, id: i64, plan_desc: &str, plan: &SparkPlanInfo) {
        let graph = SparkPlanGraph::build(plan);
        let metrics = plan_metrics(&graph);
        store.sql_graphs.insert(id, graph);
        let e = self.get_or_create(id);
        e.physical_plan_description = Some(plan_desc.to_string());
        e.add_metrics(&metrics);
        self.update(store, id, false);
    }

    pub fn on_adaptive_metrics(&mut self, store: &mut AppStore, id: i64, metrics: &[SqlPlanMetric]) {
        let e = self.get_or_create(id);
        e.add_metrics(metrics);
        self.update(store, id, false);
    }

    pub fn on_execution_end(&mut self, store: &mut AppStore, id: i64, time: i64, error: Option<String>) {
        if !self.live.contains_key(&id) {
            return;
        }
        {
            let e = self.live.get_mut(&id).unwrap();
            e.completion_time = Some(time);
            e.error_message = error;
        }
        self.update(store, id, false);
        // doAsync runs synchronously during replay (async tracking disabled)
        if self.live.contains_key(&id) {
            let (values, totals) = self.aggregate_metrics(id);
            let e = self.live.get_mut(&id).unwrap();
            e.metrics_values = Some(values);
            e.metric_totals = Some(totals);
            self.remove_stale_metrics(id);
            self.live.get_mut(&id).unwrap().end_events += 1;
            self.update(store, id, true);
        }
    }

    pub fn on_driver_accum_updates(&mut self, store: &mut AppStore, id: i64, updates: &[(i64, i64)]) {
        if let Some(e) = self.live.get_mut(&id) {
            e.driver_accum_updates.extend_from_slice(updates);
            self.update(store, id, false);
        }
    }

    fn aggregate_metrics(&self, id: i64) -> (HashMap<i64, String>, HashMap<i64, i64>) {
        let e = &self.live[&id];
        if let Some(v) = &e.metrics_values {
            return (v.clone(), e.metric_totals.clone().unwrap_or_default());
        }
        // The last definition of each accumulator wins, including AQE updates.
        let agg_type: HashMap<_, _> = e.metrics.iter().map(|m| (m.accumulator_id, m.metric_type.as_str())).collect();
        // exec.stages is a Scala immutable Set: iterate in its order
        let order = crate::compat::scala_order::immutable_order(&e.stage_order);
        let live_stages: Vec<&LiveStageMetrics> =
            order.into_iter().filter_map(|i| self.stage_metrics.get(&e.stage_order[i])).collect();
        let mut all: HashMap<i64, Vec<&[i64]>> = HashMap::new();
        let mut maxes: HashMap<i64, [i64; 4]> = HashMap::new();
        for sm in &live_stages {
            for (aid, vals) in &sm.task_metrics {
                let Some(&kind) = agg_type.get(aid) else { continue };
                all.entry(*aid).or_default().push(vals);
                if kind == "sum" { continue; }
                // Choose the peak from the same final slots as the totals.
                // A larger transient value may have belonged to a failed task.
                let earlier = maxes.get(aid).map_or(i64::MIN, |m| m[0]);
                let mut peak: Option<(i64, TaskSample)> = None;
                for (idx, &value) in vals.iter().enumerate() {
                    if value <= earlier || peak.is_some_and(|(p, _)| value < p) { continue; }
                    let Some(&sample) = sm.contributors.get(&(idx as i32)) else { continue };
                    if peak.is_none_or(|(p, first)| value > p || sample.seq < first.seq) {
                        peak = Some((value, sample));
                    }
                }
                if let Some((value, sample)) = peak {
                    maxes.insert(*aid, [value, sm.stage_id as i64, sm.attempt_id as i64, sample.task_id]);
                }
            }
        }
        for (aid, value) in &e.driver_accum_updates {
            if !agg_type.contains_key(aid) {
                continue;
            }
            if maxes.get(aid).is_some_and(|m| *value > m[0]) {
                maxes.remove(aid);
            }
            all.entry(*aid).or_default().push(std::slice::from_ref(value));
        }
        let mut out = HashMap::new();
        let mut totals = HashMap::new();
        // Stream sums directly from the stage arrays. Only one distribution
        // at a time needs scratch space for median selection.
        for (aid, chunks) in all {
            let values = chunks.iter().flat_map(|chunk| chunk.iter().copied());
            totals.insert(aid, values.clone().filter(|v| *v >= 0).fold(0i64, i64::wrapping_add));
            let t = agg_type[&aid];
            let max = maxes.get(&aid).map_or(&[][..], |m| m.as_slice());
            let s = if t.starts_with("v2Custom_") { "N/A".to_string() } else { format_metric(t, values, max) };
            out.insert(aid, s);
        }
        (out, totals)
    }

    /// Called when the store is closed after replay (`kvstore.onFlush`).
    pub fn flush(&mut self, store: &mut AppStore) {
        let ids: Vec<i64> = self.live.keys().copied().collect();
        for id in ids {
            let (values, totals) = self.aggregate_metrics(id);
            let e = self.live.get_mut(&id).unwrap();
            e.metrics_values = Some(values);
            e.metric_totals = Some(totals);
            self.write(store, id);
        }
    }
}

fn plan_metrics(g: &SparkPlanGraph) -> Vec<SqlPlanMetric> {
    // `.toMap.values.toList`: dedupe by accumulator id keeping the last definition
    let mut seen: Vec<(i64, SqlPlanMetric)> = vec![];
    for n in g.all_nodes() {
        for m in &n.metrics {
            if let Some(e) = seen.iter_mut().find(|e| e.0 == m.accumulator_id) {
                e.1 = m.clone();
            } else {
                seen.push((m.accumulator_id, m.clone()));
            }
        }
    }
    seen.into_iter().map(|x| x.1).collect()
}

// ---------------------------------------------------------------------------
// REST representation (`status.api.v1.sql.ExecutionData`)

pub fn execution_json(e: &SqlExecutionUiData, graph: Option<&SparkPlanGraph>, details: bool, plan_description: bool, now: i64) -> Value {
    let mut running = vec![];
    let mut completed = vec![];
    let mut failed = vec![];
    for (id, st) in e.jobs.iter_scala() {
        match st {
            JobStatus::Running => running.push(*id),
            JobStatus::Succeeded => completed.push(*id),
            JobStatus::Failed => failed.push(*id),
            _ => {}
        }
    }
    let duration = e.completion_time.unwrap_or(now) - e.submission_time;
    let plan = if plan_description { e.physical_plan_description.clone().unwrap_or_default() } else { String::new() };
    let empty = HashMap::new();
    let metric_values = e.metric_values.as_ref().unwrap_or(&empty);
    let (nodes, edges) = match (details, graph) {
        (true, Some(g)) => (printable_nodes(g, metric_values), g.edges.clone()),
        _ => (vec![], vec![]),
    };
    Obj::new()
        .put("id", e.execution_id)
        .put("status", e.execution_status())
        .opt("description", e.description.clone())
        .put("planDescription", plan)
        .date("submissionTime", e.submission_time)
        .put("duration", duration)
        .put("runningJobIds", running)
        .put("successJobIds", completed)
        .put("failedJobIds", failed)
        .put("nodes", Value::Array(nodes))
        .put(
            "edges",
            Value::Array(edges.iter().map(|(f, t)| Obj::new().put("fromId", *f).put("toId", *t).build()).collect()),
        )
        .build()
}

fn printable_nodes(g: &SparkPlanGraph, values: &HashMap<i64, String>) -> Vec<Value> {
    let mut wscg: HashMap<i64, Option<i64>> = HashMap::new();
    for n in &g.nodes {
        if n.name.trim().starts_with("WholeStageCodegen")
            && let Some(children) = &n.cluster {
                let name = n.name.trim();
                let prefix = "WholeStageCodegen (".len();
                let id = if name.len() > prefix { name[prefix..name.len() - 1].parse::<i64>().ok() } else { None };
                for c in children {
                    wscg.insert(c.id, id);
                }
            }
    }
    let mut nodes: Vec<(i64, Value)> = g.all_nodes()
        .map(|n| {
            let metrics: Vec<Value> = n
                .metrics
                .iter()
                .filter_map(|m| {
                    values.get(&m.accumulator_id).map(|v| {
                        let v = v.strip_prefix('\n').unwrap_or(v);
                        Obj::new().put("name", m.name.trim()).put("value", v).build()
                    })
                })
                .collect();
            (
                n.id,
                Obj::new()
                    .put("nodeId", n.id)
                    .put("nodeName", n.name.trim())
                    .opt("wholeStageCodegenId", wscg.get(&n.id).copied().flatten())
                    .put("metrics", Value::Array(metrics))
                    .build(),
            )
        })
        .collect();
    // sortBy(_.nodeId).reverse (stable sort, then reverse)
    nodes.sort_by_key(|x| x.0);
    nodes.reverse();
    nodes.into_iter().map(|x| x.1).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::AccValue;

    #[test]
    fn reused_exchange_stays_shared_without_merging_distinct_accumulators() {
        let node = |name: &str, children| SparkPlanInfo {
            node_name: name.into(), simple_string: name.into(), children, metrics: vec![],
        };
        let mut exchange = node("Exchange", vec![node("Scan", vec![])]);
        exchange.metrics.push(SqlPlanMetric { accumulator_id: 10, name: "duration".into(), metric_type: "timing".into() });
        let mut other = exchange.clone();
        other.metrics[0].accumulator_id = 11;
        let plan = node("Union", vec![
            exchange.clone(), node("ReusedExchange", vec![exchange]), node("ShuffleQueryStage", vec![other]),
        ]);
        let graph = SparkPlanGraph::build(&plan);
        assert_eq!(graph.edges.iter().filter(|&&e| e == (1, 0)).count(), 2);
        assert_eq!(graph.nodes.iter().filter(|n| n.name == "Exchange").count(), 2);
    }

    #[test]
    fn a_shared_stage_keeps_its_metrics_until_resubmission() {
        let mut listener = SqlListener::new(100);
        let mut store = AppStore::default();
        let plan = SparkPlanInfo {
            node_name: "Sort".into(), simple_string: "sort".into(), children: vec![],
            metrics: vec![SqlPlanMetric { accumulator_id: 10, name: "duration".into(), metric_type: "timing".into() }],
        };
        listener.on_execution_start(&mut store, 1, None, "", "", "", &plan, 0, &[]);
        let update = |v| AccumulableInfo {
            id: 10, name: None, update: Some(AccValue::Long(v)), value: None,
            internal: true, count_failed_values: false, metadata: None,
        };
        listener.on_job_start(&mut store, 10, &[8], &[(8,2)], Some(1));
        listener.on_task_end(8, 0, 89, 0, &[update(1100)], false);
        listener.on_task_end(8, 0, 90, 0, &[update(120)], true);
        listener.on_task_end(8, 0, 95, 0, &[update(900)], false);
        listener.on_task_end(8, 0, 91, 1, &[update(70)], true);
        listener.on_job_start(&mut store, 11, &[8], &[(8,2)], Some(1));
        let (strings, totals) = listener.aggregate_metrics(1);
        assert_eq!(totals[&10], 190);
        assert!(strings[&10].contains("stage 8.0: task 90"));
        listener.on_stage_submitted(8, 1);
        listener.on_task_end(8, 0, 92, 1, &[update(999)], true);
        listener.on_task_end(8, 1, 93, 1, &[update(28)], true);
        let (strings, totals) = listener.aggregate_metrics(1);
        assert_eq!(totals[&10], 28);
        assert!(strings[&10].contains("stage 8.1: task 93"));
    }
}
