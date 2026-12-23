//! Ember: one record per SQL statement, built while events are replayed.
//!
//! A Kyuubi engine (or any long-lived Spark SQL server) runs many statements,
//! each as a Spark job group whose description is the SQL text. Spark's status
//! store forgets old jobs and executions (`spark.ui.retainedJobs`,
//! `spark.sql.ui.retainedExecutions`), so statements are tracked here
//! independently of retention, from the raw events.
//!
//! A statement is keyed by, in order of preference: Kyuubi's statement id
//! (`kyuubi.statement.id`, or the id in a `SparkOperationEvent`), the Spark
//! job group, the root SQL execution id. Jobs that belong to none of these
//! (plain RDD actions) are not statements, and neither is a job group that
//! ran no SQL.
//!
//! Kyuubi engines also write their own `SparkOperationEvent`s into the event
//! log (`kyuubi.engine.event.loggers` defaults to `SPARK`): one when an
//! operation is created and one per state change. Those carry the statement
//! text, the session user and the error, and they are the only trace of a
//! statement that failed before Spark ran anything (an unknown column or
//! table fails during analysis, which posts no job and no SQL execution).

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::events::{Event, SparkPlanInfo, TaskEndReason};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Statement {
    pub key: String,
    /// Kyuubi statement id when known
    pub statement_id: Option<String>,
    pub session_id: Option<String>,
    /// end user (Kyuubi session user); None = only the Spark user is known
    pub user: Option<String>,
    pub sql: String,
    pub submitted: i64,
    pub finished: Option<i64>,
    /// RUNNING | FINISHED | FAILED | CANCELED | INCOMPLETE
    pub state: String,
    pub error: Option<String>,
    pub execution_ids: Vec<i64>,
    pub job_ids: Vec<i32>,
    pub tasks: i64,
    pub failed_tasks: i64,
    pub run_time_ms: i64,
    pub cpu_time_ns: i64,
    pub input_bytes: i64,
    pub input_records: i64,
    pub output_bytes: i64,
    pub shuffle_read_bytes: i64,
    pub shuffle_write_bytes: i64,
    pub spill_bytes: i64,
    pub tables_read: BTreeSet<String>,
    pub tables_written: BTreeSet<String>,
    pub joins: Vec<String>,
    /// where the text and user came from: kyuubi-event | job-group | execution
    pub source: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueryTracker {
    statements: BTreeMap<String, Statement>,
    job_key: HashMap<i32, String>,
    stage_key: HashMap<i32, String>,
    exec_key: HashMap<i64, String>,
    /// execution id -> root execution id
    exec_root: HashMap<i64, i64>,
    sessions: HashMap<String, String>,
    app_ended: bool,
    /// jobs and SQL executions of each statement that have not ended
    open_jobs: HashMap<String, u32>,
    open_execs: HashMap<String, u32>,
    /// stages each statement ran, to forget them when it is handed off
    key_stages: HashMap<String, Vec<i32>>,
    /// statements handed off by `take_closed` (key -> event time), so late
    /// events for them (Kyuubi's CLOSED, a speculative task) are ignored
    done: HashMap<String, i64>,
    done_order: VecDeque<(i64, String)>,
    /// the latest event time seen
    last_time: i64,
}

fn dec(m: &mut HashMap<String, u32>, k: &str) -> u32 {
    match m.get_mut(k) {
        Some(n) if *n > 1 => {
            *n -= 1;
            *n
        }
        Some(_) => {
            m.remove(k);
            0
        }
        None => 0,
    }
}

fn prop<'a>(props: &'a Option<Vec<(String, String)>>, k: &str) -> Option<&'a str> {
    props.as_ref()?.iter().rev().find(|(a, _)| a == k).map(|(_, v)| v.as_str()).filter(|v| !v.is_empty())
}

fn jstr(v: &serde_json::Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| v.get(*k).and_then(|x| x.as_str()).filter(|s| !s.is_empty()).map(String::from))
}

fn jlong(v: &serde_json::Value, keys: &[&str]) -> Option<i64> {
    keys.iter().find_map(|k| v.get(*k).and_then(|x| x.as_i64()).filter(|t| *t > 0))
}

impl QueryTracker {
    fn entry(&mut self, key: &str, time: i64) -> &mut Statement {
        self.statements.entry(key.to_string()).or_insert_with(|| Statement {
            key: key.to_string(),
            submitted: time,
            state: "RUNNING".into(),
            ..Default::default()
        })
    }

    fn root(&self, exec: i64) -> i64 {
        self.exec_root.get(&exec).copied().unwrap_or(exec)
    }

    /// The statement a job or stage belongs to, from its properties: Kyuubi's
    /// statement id, else the job group, else the root SQL execution.
    fn key_of(&self, properties: &Option<Vec<(String, String)>>) -> Option<String> {
        let exec: Option<i64> = prop(properties, "spark.sql.execution.id").and_then(|s| s.parse().ok());
        match (prop(properties, "kyuubi.statement.id"), prop(properties, "spark.jobGroup.id"), exec) {
            (Some(s), _, _) => Some(s.to_string()),
            (None, Some(g), _) => Some(g.to_string()),
            (None, None, Some(e)) => Some(self.exec_key.get(&self.root(e)).cloned().unwrap_or_else(|| format!("exec-{}", self.root(e)))),
            _ => None,
        }
    }

    /// A stage's tasks count for one statement. A job lists the stages it
    /// needs, including ones another statement already ran (reused shuffles),
    /// so jobs only claim unclaimed stages; the submitting job's properties
    /// (`overwrite`) are authoritative.
    fn claim_stage(&mut self, stage: i32, key: &str, overwrite: bool) {
        if overwrite || !self.stage_key.contains_key(&stage) {
            self.stage_key.insert(stage, key.to_string());
            self.key_stages.entry(key.to_string()).or_default().push(stage);
        }
    }

    fn idle(&self, key: &str) -> bool {
        self.open_jobs.get(key).copied().unwrap_or(0) == 0 && self.open_execs.get(key).copied().unwrap_or(0) == 0
    }

    /// Statements that have ended and seen no event for `quiet_ms` of event
    /// time, removed from the tracker together with their job, stage and
    /// execution mappings, for the caller to write out. A long-running
    /// engine (Kyuubi) thus keeps only its recent statements in memory.
    /// Nothing is handed off until `min_batch` statements are ready or the
    /// oldest has waited `max_wait_ms`, so writes come in batches.
    pub fn take_closed(&mut self, quiet_ms: i64, min_batch: usize, max_wait_ms: i64) -> Vec<Statement> {
        let now = self.last_time;
        let ready: Vec<(String, i64)> = self
            .statements
            .iter()
            .filter(|(k, s)| matches!(s.state.as_str(), "FINISHED" | "FAILED" | "CANCELED") && self.idle(k))
            .filter_map(|(k, s)| s.finished.filter(|f| *f <= now - quiet_ms).map(|f| (k.clone(), f)))
            .collect();
        let oldest = ready.iter().map(|x| x.1).min();
        if ready.is_empty() || (ready.len() < min_batch && oldest.is_some_and(|o| o > now - max_wait_ms)) {
            return vec![];
        }
        let mut out = Vec::with_capacity(ready.len());
        for (k, _) in ready {
            let Some(s) = self.statements.remove(&k) else { continue };
            for j in &s.job_ids {
                self.job_key.remove(j);
            }
            for e in &s.execution_ids {
                let r = self.root(*e);
                if self.exec_key.get(&r) == Some(&k) {
                    self.exec_key.remove(&r);
                }
                self.exec_root.remove(e);
            }
            for st in self.key_stages.remove(&k).unwrap_or_default() {
                if self.stage_key.get(&st) == Some(&k) {
                    self.stage_key.remove(&st);
                }
            }
            self.open_jobs.remove(&k);
            self.open_execs.remove(&k);
            self.done.insert(k.clone(), now);
            self.done_order.push_back((now, k));
            out.push(s);
        }
        // forget handed-off keys after an hour of event time
        while self.done_order.front().is_some_and(|(t, _)| *t < now - 3_600_000) {
            if let Some((_, k)) = self.done_order.pop_front() {
                self.done.remove(&k);
            }
        }
        finalize(out, false)
    }

    /// Statements in the tracker now (not yet handed off).
    pub fn len(&self) -> usize {
        self.statements.len()
    }

    pub fn is_empty(&self) -> bool {
        self.statements.is_empty()
    }

    pub fn observe(&mut self, ev: &Event) {
        match ev {
            Event::JobStart { job_id, time, stage_ids, properties, .. } => {
                let exec: Option<i64> = prop(properties, "spark.sql.execution.id").and_then(|s| s.parse().ok());
                let stmt_id = prop(properties, "kyuubi.statement.id").map(String::from);
                let group = prop(properties, "spark.jobGroup.id");
                self.last_time = self.last_time.max(*time);
                // a plain RDD job is not a statement
                let Some(key) = self.key_of(properties) else { return };
                if self.done.contains_key(&key) {
                    return;
                }
                *self.open_jobs.entry(key.clone()).or_default() += 1;
                let desc = prop(properties, "spark.job.description").map(String::from);
                let user = prop(properties, "kyuubi.session.user").map(String::from);
                let session = prop(properties, "kyuubi.session.id").map(String::from);
                if let Some(e) = exec {
                    let r = self.root(e);
                    self.exec_key.insert(r, key.clone());
                    // an execution first seen without a job group is folded in
                    let stale = format!("exec-{r}");
                    if stale != key
                        && let Some(old) = self.statements.remove(&stale)
                    {
                        if let Some(n) = self.open_execs.remove(&stale) {
                            *self.open_execs.entry(key.clone()).or_default() += n;
                        }
                        if let Some(st) = self.key_stages.remove(&stale) {
                            self.key_stages.entry(key.clone()).or_default().extend(st);
                        }
                        let s = self.entry(&key, old.submitted);
                        s.submitted = s.submitted.min(old.submitted);
                        for x in old.execution_ids {
                            if !s.execution_ids.contains(&x) {
                                s.execution_ids.push(x);
                            }
                        }
                        s.tables_read.extend(old.tables_read);
                        s.tables_written.extend(old.tables_written);
                        s.joins.extend(old.joins);
                        if s.sql.is_empty() {
                            s.sql = old.sql;
                            s.source = old.source;
                        }
                        if s.error.is_none() {
                            s.error = old.error;
                        }
                    }
                }
                let s = self.entry(&key, *time);
                s.submitted = s.submitted.min(*time);
                s.job_ids.push(*job_id);
                if s.statement_id.is_none() {
                    s.statement_id = stmt_id.clone();
                }
                if s.user.is_none() {
                    s.user = user;
                }
                if s.session_id.is_none() {
                    s.session_id = session;
                }
                if s.source != "kyuubi-event" {
                    if let Some(d) = desc {
                        if s.sql.is_empty() || s.source.is_empty() || s.source == "execution" {
                            s.sql = d;
                            s.source = if group.is_some() || stmt_id.is_some() { "job-group".into() } else { "execution".into() };
                        }
                    } else if s.source.is_empty() {
                        s.source = "execution".into();
                    }
                }
                s.state = "RUNNING".into();
                s.finished = None;
                self.job_key.insert(*job_id, key.clone());
                for st in stage_ids {
                    self.claim_stage(*st, &key, false);
                }
            }
            Event::JobEnd { job_id, time, succeeded, error } => {
                let Some(key) = self.job_key.get(job_id).cloned() else { return };
                self.last_time = self.last_time.max(*time);
                dec(&mut self.open_jobs, &key);
                // a statement can run several jobs, one after another or at once
                let idle = self.idle(&key);
                let s = self.entry(&key, *time);
                s.finished = Some(s.finished.unwrap_or(*time).max(*time));
                if *succeeded {
                    if s.state == "RUNNING" && idle {
                        s.state = "FINISHED".into();
                    }
                } else if s.source != "kyuubi-event" || s.state == "RUNNING" {
                    // Spark reports a cancelled job as a failure whose message
                    // says so ("Job 3 cancelled part of cancelled job group …")
                    let cancelled = error.as_deref().is_some_and(is_cancel_message);
                    if s.state != "FAILED" {
                        s.state = if cancelled { "CANCELED" } else { "FAILED" }.into();
                    }
                    if s.error.is_none() {
                        s.error = error.clone();
                    }
                }
            }
            Event::StageSubmitted { info, properties } => {
                // the submitting job's properties say whose tasks these are
                if let Some(k) = self.key_of(properties).filter(|k| self.statements.contains_key(k)) {
                    self.claim_stage(info.stage_id, &k, true);
                }
            }
            Event::TaskEnd { stage_id, reason, metrics: m, .. } => {
                let Some(key) = self.stage_key.get(stage_id).cloned() else { return };
                let s = self.entry(&key, 0);
                s.tasks += 1;
                // as Spark counts them: killed tasks (a speculative copy that
                // lost, a cancelled job) and denied commits are not failures
                if !matches!(reason, TaskEndReason::Success | TaskEndReason::TaskKilled { .. } | TaskEndReason::TaskCommitDenied { .. }) {
                    s.failed_tasks += 1;
                }
                s.run_time_ms += m.executor_run_time.max(0);
                s.cpu_time_ns += m.executor_cpu_time.max(0);
                s.input_bytes += m.input_bytes_read.max(0);
                s.input_records += m.input_records_read.max(0);
                s.output_bytes += m.output_bytes_written.max(0);
                s.shuffle_read_bytes += (m.sr_remote_bytes_read + m.sr_local_bytes_read).max(0);
                s.shuffle_write_bytes += m.sw_bytes_written.max(0);
                s.spill_bytes += m.disk_bytes_spilled.max(0);
            }
            Event::SqlExecutionStart { execution_id, root_execution_id, description, plan, time, .. } => {
                let root = root_execution_id.filter(|r| *r >= 0).unwrap_or(*execution_id);
                self.exec_root.insert(*execution_id, root);
                let key = self.exec_key.get(&root).cloned().unwrap_or_else(|| format!("exec-{root}"));
                self.exec_key.insert(root, key.clone());
                self.last_time = self.last_time.max(*time);
                *self.open_execs.entry(key.clone()).or_default() += 1;
                let s = self.entry(&key, *time);
                s.submitted = s.submitted.min(*time);
                if !s.execution_ids.contains(execution_id) {
                    s.execution_ids.push(*execution_id);
                }
                if s.sql.is_empty() {
                    s.sql = description.clone();
                    s.source = "execution".into();
                }
                add_plan(s, plan);
            }
            Event::SqlAdaptiveExecutionUpdate { execution_id, plan, .. } => {
                let root = self.root(*execution_id);
                if let Some(key) = self.exec_key.get(&root).cloned() {
                    let s = self.entry(&key, 0);
                    s.joins.clear();
                    add_plan(s, plan);
                }
            }
            Event::SqlExecutionEnd { execution_id, time, error_message } => {
                let root = self.root(*execution_id);
                let Some(key) = self.exec_key.get(&root).cloned() else { return };
                self.last_time = self.last_time.max(*time);
                dec(&mut self.open_execs, &key);
                let idle = self.idle(&key);
                let s = self.entry(&key, *time);
                s.finished = Some(s.finished.unwrap_or(*time).max(*time));
                if let Some(e) = error_message.as_ref().filter(|e| !e.is_empty()) {
                    s.error = Some(e.clone());
                    s.state = "FAILED".into();
                } else if s.state == "RUNNING" && *execution_id == root && idle {
                    s.state = "FINISHED".into();
                }
            }
            Event::Kyuubi { kind, fields } => self.kyuubi(kind, fields),
            Event::ApplicationEnd { .. } => self.app_ended = true,
            _ => {}
        }
    }

    /// Kyuubi's own events. Field names follow Kyuubi's `SparkOperationEvent`
    /// and `SessionEvent`; unknown or missing fields are ignored.
    fn kyuubi(&mut self, kind: &str, v: &serde_json::Value) {
        match kind {
            "SessionEvent" => {
                if let (Some(id), Some(user)) = (jstr(v, &["sessionId"]), jstr(v, &["username", "user", "sessionUser"])) {
                    self.sessions.insert(id, user);
                }
            }
            "SparkOperationEvent" => {
                let Some(id) = jstr(v, &["statementId"]) else { return };
                if self.done.contains_key(&id) {
                    return;
                }
                if let Some(t) = jlong(v, &["eventTime"]) {
                    self.last_time = self.last_time.max(t);
                }
                let created = jlong(v, &["createTime", "eventTime", "startTime"]).unwrap_or(0);
                let session = jstr(v, &["sessionId"]);
                let user = jstr(v, &["sessionUser"]).or_else(|| session.as_ref().and_then(|s| self.sessions.get(s).cloned()));
                let exec = v.get("executionId").and_then(|x| x.as_i64());
                if let Some(e) = exec {
                    let r = self.root(e);
                    self.exec_key.insert(r, id.clone());
                }
                let s = self.entry(&id, created);
                if created > 0 {
                    s.submitted = s.submitted.min(created);
                }
                s.statement_id = Some(id.clone());
                if let Some(sql) = jstr(v, &["statement"]) {
                    s.sql = sql;
                }
                s.source = "kyuubi-event".into();
                if user.is_some() {
                    s.user = user;
                }
                if session.is_some() {
                    s.session_id = session;
                }
                // Kyuubi's OperationState names (older releases add "_STATE")
                let state = jstr(v, &["state"]).unwrap_or_default().to_ascii_uppercase();
                match state.trim_end_matches("_STATE") {
                    "FINISHED" => {
                        if s.state != "FAILED" {
                            s.state = "FINISHED".into();
                        }
                    }
                    "ERROR" => s.state = "FAILED".into(),
                    "CANCELED" | "TIMEOUT" | "TIMEDOUT" => s.state = "CANCELED".into(),
                    // CLOSED follows the real outcome; closing a statement that
                    // is still running cancels it
                    "CLOSED" if s.state == "RUNNING" => s.state = "CANCELED".into(),
                    _ => {}
                }
                if let Some(t) = jlong(v, &["completeTime"]) {
                    s.finished = Some(t);
                }
                if let Some(ex) = v.get("exception").filter(|x| !x.is_null()) {
                    let msg = ex.as_str().map(String::from).or_else(|| jstr(ex, &["message", "Message"])).unwrap_or_else(|| ex.to_string());
                    if !msg.is_empty() && msg != "null" {
                        s.error = Some(msg);
                    }
                }
            }
            _ => {}
        }
    }

    /// Statements in submission order. `ended` marks statements that never
    /// finished in a log that did (the engine died with them in flight).
    pub(super) fn into_statements(self) -> Vec<Statement> {
        finalize(self.statements.into_values().collect(), self.app_ended)
    }

    pub fn statements(&self) -> Vec<Statement> {
        finalize(self.statements.values().cloned().collect(), self.app_ended)
    }
}

/// Statements as they are stored: job groups that ran no SQL dropped,
/// result executions folded in, still-running ones of an ended app marked
/// INCOMPLETE, sorted by submission time.
fn finalize(v: Vec<Statement>, ended: bool) -> Vec<Statement> {
    // a job group that ran no SQL (RDD work, a cancelled warm-up) is not a
    // statement unless Kyuubi says it is one
    let mut v: Vec<Statement> = v.into_iter().filter(|s| !s.execution_ids.is_empty() || s.statement_id.is_some()).collect();
    fold_result_executions(&mut v);
    for s in &mut v {
        if ended && s.state == "RUNNING" {
            s.state = "INCOMPLETE".into();
        }
        if s.sql.trim().len() != s.sql.len() {
            s.sql = s.sql.trim().to_string();
        }
        s.execution_ids.sort_unstable();
    }
    v.sort_unstable_by(|a, b| a.submitted.cmp(&b.submitted).then_with(|| a.key.cmp(&b.key)));
    v
}

/// Spark runs some statements as more than one SQL execution: an INSERT or a
/// CTAS runs its command, then collecting the command's (empty) result runs
/// a second execution that starts no job. With no job, that execution never
/// meets the statement's job group and would show up as a statement of its
/// own, with the same text and no user. It is folded into the statement with
/// the same text that ran around the same time, or, for a command that ran
/// no job at all, into the command's own execution.
///
/// A command has one result, and a failed one has none. Without that limit
/// a client repeating the same short or failing query every few seconds had
/// all its runs folded into one long statement.
fn fold_result_executions(v: &mut Vec<Statement>) {
    const SLACK_MS: i64 = 5_000;
    let is_orphan = |s: &Statement| s.source == "execution" && s.job_ids.is_empty() && s.statement_id.is_none() && s.user.is_none();
    let failed: Vec<bool> = v.iter().map(|s| s.state == "FAILED").collect();
    let mut has_result = vec![false; v.len()];
    let mut owners: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, s) in v.iter().enumerate() {
        if !is_orphan(s) && !s.sql.trim().is_empty() {
            owners.entry(s.sql.trim().to_string()).or_default().push(i);
        }
    }
    let mut drop = vec![false; v.len()];
    for g in 0..v.len() {
        if !is_orphan(&v[g]) || failed[g] {
            continue;
        }
        let t = v[g].submitted;
        let Some(cands) = owners.get(v[g].sql.trim()) else { continue };
        let near = cands
            .iter()
            .copied()
            .filter(|&c| !failed[c] && !has_result[c] && t >= v[c].submitted - SLACK_MS && t <= v[c].finished.unwrap_or(i64::MAX).saturating_add(SLACK_MS))
            .min_by_key(|&c| (t - v[c].finished.unwrap_or(v[c].submitted)).abs());
        if let Some(c) = near {
            has_result[c] = true;
            let (ids, read, written, fin) = (v[g].execution_ids.clone(), v[g].tables_read.clone(), v[g].tables_written.clone(), v[g].finished);
            let o = &mut v[c];
            for e in ids {
                if !o.execution_ids.contains(&e) {
                    o.execution_ids.push(e);
                }
            }
            o.tables_read.extend(read);
            o.tables_written.extend(written);
            if let (Some(a), Some(b)) = (o.finished, fin) {
                o.finished = Some(a.max(b));
            }
            drop[g] = true;
        }
    }
    // A command that starts no job at all (CREATE DATABASE, SET) leaves two
    // such executions, the command and its result: the second joins the first.
    let mut orphans: Vec<usize> = (0..v.len()).filter(|&i| !drop[i] && is_orphan(&v[i])).collect();
    orphans.sort_by_key(|&i| v[i].submitted);
    let mut last: HashMap<String, usize> = HashMap::new();
    for g in orphans {
        let text = v[g].sql.trim().to_string();
        match last.get(&text).copied() {
            Some(c) if !failed[g] && !failed[c] && !has_result[c] && v[g].submitted <= v[c].finished.unwrap_or(v[c].submitted).saturating_add(SLACK_MS) => {
                let (ids, fin) = (v[g].execution_ids.clone(), v[g].finished);
                has_result[c] = true;
                let o = &mut v[c];
                o.execution_ids.extend(ids);
                if let (Some(a), Some(b)) = (o.finished, fin) {
                    o.finished = Some(a.max(b));
                }
                drop[g] = true;
            }
            _ => {
                last.insert(text, g);
            }
        }
    }
    let mut i = 0;
    v.retain(|_| {
        i += 1;
        !drop[i - 1]
    });
}

fn is_cancel_message(m: &str) -> bool {
    let m = m.to_ascii_lowercase();
    m.contains(" cancelled") || m.contains(" canceled")
}

fn add_plan(s: &mut Statement, p: &SparkPlanInfo) {
    let mut stack = vec![p];
    while let Some(n) = stack.pop() {
        let name = n.node_name.as_str();
        if crate::status::plantables::is_scan(name)
            && let Some(t) = crate::status::plantables::scan_table(name, &n.simple_string)
        {
            s.tables_read.insert(t);
        }
        if let Some(t) = crate::status::plantables::write_table(name, &n.simple_string) {
            s.tables_written.insert(t);
        }
        if name.ends_with("Join") || name.contains("Join ") {
            s.joins.push(name.split_whitespace().next().unwrap_or(name).to_string());
        }
        stack.extend(n.children.iter());
    }
}

/// Normalised statement text: literals, numbers, IN lists and whitespace
/// collapsed, lower case. Two runs of "the same query" share a fingerprint.
pub fn normalize(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let b: Vec<char> = sql.chars().collect();
    let mut i = 0;
    let mut last_space = false;
    while i < b.len() {
        let c = b[i];
        if c == '\'' || c == '"' {
            let q = c;
            i += 1;
            while i < b.len() && b[i] != q {
                if b[i] == '\\' {
                    i += 1;
                }
                i += 1;
            }
            i += 1;
            out.push('?');
            last_space = false;
            continue;
        }
        if c.is_ascii_digit() && !out.chars().last().is_some_and(|p| p.is_alphanumeric() || p == '_') {
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == '.') {
                i += 1;
            }
            out.push('?');
            last_space = false;
            continue;
        }
        if c.is_whitespace() {
            if !last_space && !out.is_empty() {
                out.push(' ');
            }
            last_space = true;
            i += 1;
            continue;
        }
        out.extend(c.to_lowercase());
        last_space = false;
        i += 1;
    }
    // IN (?, ?, ?) -> IN (?)
    collapse(&collapse(out.trim(), ", ?"), ",?")
}

/// `?` followed by any number of `sep` becomes one `?`, in one pass: a
/// generated IN list can hold 100,000 literals.
fn collapse(s: &str, sep: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(p) = rest.find('?') {
        out.push_str(&rest[..=p]);
        rest = &rest[p + 1..];
        while let Some(r) = rest.strip_prefix(sep) {
            rest = r;
        }
    }
    out.push_str(rest);
    out
}

pub fn fingerprint(sql: &str) -> String {
    format!("{:016x}", xxhash_rust::xxh3::xxh3_64(normalize(sql).as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::parse_event;

    fn feed(lines: &[String]) -> Vec<Statement> {
        let mut t = QueryTracker::default();
        for l in lines {
            t.observe(&parse_event(l).expect(l));
        }
        t.statements()
    }

    /// A `SparkOperationEvent` as Kyuubi's Spark engine writes it to the event
    /// log (field names from Kyuubi's `SparkOperationEvent` case class; the
    /// exception as its `ExceptionSerializer` writes it).
    fn op(id: &str, sql: &str, state: &str, t: i64, done: i64, err: Option<&str>, exec: Option<i64>) -> String {
        let exception = match err {
            Some(m) => format!(r#"{{"Message":{},"Stack Trace":[]}}"#, serde_json::to_string(m).unwrap()),
            None => "null".into(),
        };
        format!(
            r#"{{"Event":"org.apache.kyuubi.engine.spark.events.SparkOperationEvent","statementId":"{id}","statement":{},"shouldRunAsync":true,"state":"{state}","eventTime":{t},"createTime":1000,"startTime":1001,"completeTime":{done},"exception":{exception},"sessionId":"sess-1","sessionUser":"asha","executionId":{},"operationRunTime":null,"operationCpuTime":null}}"#,
            serde_json::to_string(sql).unwrap(),
            exec.map(|e| e.to_string()).unwrap_or_else(|| "null".into())
        )
    }

    fn props(group: &str, desc: &str, extra: &str) -> String {
        format!(r#"{{"spark.jobGroup.id":"{group}","spark.job.description":{}{extra}}}"#, serde_json::to_string(desc).unwrap())
    }

    fn exec_start(id: i64, t: i64, sql: &str) -> String {
        format!(r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":{id},"description":"{sql}","details":"","physicalPlanDescription":"","sparkPlanInfo":{{"nodeName":"Scan","simpleString":"Scan","children":[],"metadata":{{}},"metrics":[]}},"time":{t}}}"#)
    }
    fn exec_end(id: i64, t: i64) -> String {
        format!(r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":{id},"time":{t}}}"#)
    }
    fn job_start(job: i32, t: i64, stage: i32, p: &str) -> String {
        format!(r#"{{"Event":"SparkListenerJobStart","Job ID":{job},"Submission Time":{t},"Stage Infos":[],"Stage IDs":[{stage}],"Properties":{p}}}"#)
    }
    fn job_end(job: i32, t: i64) -> String {
        format!(r#"{{"Event":"SparkListenerJobEnd","Job ID":{job},"Completion Time":{t},"Job Result":{{"Result":"JobSucceeded"}}}}"#)
    }
    fn obs(t: &mut QueryTracker, lines: &[String]) {
        for l in lines {
            t.observe(&parse_event(l).expect(l));
        }
    }

    #[test]
    fn statement_finishes_when_its_last_job_ends() {
        let p = props("g", "SELECT 1", r#","spark.sql.execution.id":"0""#);
        let mut t = QueryTracker::default();
        obs(&mut t, &[exec_start(0, 10, "SELECT 1"), job_start(0, 11, 0, &p), job_start(1, 12, 1, &p), job_end(0, 20)]);
        assert_eq!(t.statements()[0].state, "RUNNING", "job 1 still runs");
        obs(&mut t, &[job_end(1, 30), exec_end(0, 31)]);
        assert_eq!(t.statements()[0].state, "FINISHED");
    }

    #[test]
    fn finished_statements_are_handed_off_and_forgotten() {
        let pg = props("g", "SELECT 1", r#","spark.sql.execution.id":"0""#);
        let ph = props("h", "SELECT 2", r#","spark.sql.execution.id":"1""#);
        let mut t = QueryTracker::default();
        obs(&mut t, &[exec_start(0, 10, "SELECT 1"), job_start(0, 11, 0, &pg), job_end(0, 20), exec_end(0, 21)]);
        // not quiet long enough yet
        assert!(t.take_closed(60_000, 1, 0).is_empty());
        obs(&mut t, &[exec_start(1, 100_000, "SELECT 2"), job_start(1, 100_001, 1, &ph)]);
        let closed = t.take_closed(60_000, 1, 0);
        assert_eq!(closed.iter().map(|s| s.key.as_str()).collect::<Vec<_>>(), vec!["g"]);
        assert_eq!(t.len(), 1);
        // its mappings are gone, and late events for it are ignored
        assert!(!t.job_key.contains_key(&0) && !t.stage_key.contains_key(&0));
        obs(&mut t, &[job_start(2, 100_010, 2, &pg)]);
        assert_eq!(t.len(), 1);
        // batching: one ready statement waits for more, or for max_wait
        obs(&mut t, &[job_end(1, 100_020), exec_end(1, 100_021), exec_start(9, 200_000, "SELECT 9")]);
        assert!(t.take_closed(60_000, 10, 1_000_000).is_empty());
        assert_eq!(t.take_closed(60_000, 10, 50_000).len(), 1);
    }

    #[test]
    fn analysis_error_known_only_from_kyuubi_events() {
        let sql = "SELECT missing_column FROM sales.orders";
        let lines = vec![
            op("st-1", sql, "INITIALIZED", 1000, 0, None, None),
            op("st-1", sql, "RUNNING", 1001, 0, None, None),
            op("st-1", sql, "ERROR", 1050, 1050, Some("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column ... `missing_column` cannot be resolved."), None),
            op("st-1", sql, "CLOSED", 1060, 1050, Some("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column ... `missing_column` cannot be resolved."), None),
        ];
        let v = feed(&lines);
        assert_eq!(v.len(), 1);
        let s = &v[0];
        assert_eq!((s.state.as_str(), s.user.as_deref(), s.sql.as_str(), s.source.as_str()), ("FAILED", Some("asha"), sql, "kyuubi-event"));
        assert!(s.error.as_deref().unwrap().contains("UNRESOLVED_COLUMN"));
        assert_eq!((s.submitted, s.finished), (1000, Some(1050)));
    }

    #[test]
    fn kyuubi_statement_merges_events_jobs_and_sql() {
        let sql = "SELECT country_id, SUM(amount) FROM sales.orders GROUP BY 1";
        let p = props("st-2", sql, r#","kyuubi.statement.id":"st-2","kyuubi.session.user":"asha","spark.sql.execution.id":"7""#);
        let lines = vec![
            op("st-2", sql, "RUNNING", 1001, 0, None, None),
            format!(r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":7,"description":{},"details":"","physicalPlanDescription":"","sparkPlanInfo":{{"nodeName":"HashAggregate","simpleString":"HashAggregate","children":[],"metadata":{{}},"metrics":[]}},"time":1002}}"#, serde_json::to_string(sql).unwrap()),
            format!(r#"{{"Event":"SparkListenerJobStart","Job ID":3,"Submission Time":1003,"Stage Infos":[],"Stage IDs":[5],"Properties":{p}}}"#),
            r#"{"Event":"SparkListenerJobEnd","Job ID":3,"Completion Time":1400,"Job Result":{"Result":"JobSucceeded"}}"#.to_string(),
            r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":7,"time":1401}"#.to_string(),
            op("st-2", sql, "FINISHED", 1402, 1402, None, Some(7)),
            op("st-2", sql, "CLOSED", 1500, 1402, None, Some(7)),
        ];
        let v = feed(&lines);
        assert_eq!(v.len(), 1, "{v:#?}");
        let s = &v[0];
        assert_eq!(s.key, "st-2");
        assert_eq!((s.state.as_str(), s.user.as_deref(), s.source.as_str()), ("FINISHED", Some("asha"), "kyuubi-event"));
        assert_eq!((s.execution_ids.clone(), s.job_ids.clone()), (vec![7], vec![3]));
        assert_eq!(s.finished, Some(1402));
    }

    #[test]
    fn insert_result_execution_folds_into_its_statement() {
        let sql = "INSERT INTO t SELECT id FROM range(10)";
        let exec = |id: i64, t: i64| {
            format!(r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":{id},"description":"{sql}","details":"","physicalPlanDescription":"","sparkPlanInfo":{{"nodeName":"Execute","simpleString":"Execute InsertIntoHadoopFsRelationCommand t","children":[],"metadata":{{}},"metrics":[]}},"time":{t}}}"#)
        };
        let end = |id: i64, t: i64| format!(r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":{id},"time":{t}}}"#);
        let lines = vec![
            exec(4, 100),
            format!(r#"{{"Event":"SparkListenerJobStart","Job ID":2,"Submission Time":101,"Stage Infos":[],"Stage IDs":[2],"Properties":{}}}"#, props("st-9", sql, r#","kyuubi.statement.id":"st-9","kyuubi.session.user":"etl_bot","spark.sql.execution.id":"4""#)),
            r#"{"Event":"SparkListenerJobEnd","Job ID":2,"Completion Time":300,"Job Result":{"Result":"JobSucceeded"}}"#.to_string(),
            end(4, 301),
            // collecting the command's result: same text, no job
            exec(5, 302),
            end(5, 303),
            // the same text much later is a different run: a command that
            // starts no job, so its result execution joins it
            exec(6, 60_000),
            end(6, 60_001),
            exec(7, 60_002),
            end(7, 60_003),
        ];
        let v = feed(&lines);
        assert_eq!(v.len(), 2, "{v:#?}");
        assert_eq!((v[0].key.as_str(), v[0].execution_ids.clone(), v[0].user.as_deref()), ("st-9", vec![4, 5], Some("etl_bot")));
        assert_eq!(v[1].execution_ids, vec![6, 7]);
    }

    /// The same text run again and again, a second apart, is as many
    /// statements: commands pair up with their results, failures stay single.
    #[test]
    fn repeated_statements_are_not_chained_into_one() {
        let failed = |id: i64, t: i64| format!(r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":{id},"time":{t},"errorMessage":"[TABLE_OR_VIEW_NOT_FOUND]"}}"#);
        let mut lines = vec![];
        for i in 0..6 {
            lines.push(exec_start(i, 1000 * i, "SELECT * FROM missing"));
            lines.push(failed(i, 1000 * i + 5));
        }
        for i in 10..16 {
            lines.push(exec_start(i, 100_000 + 1000 * i, "SET x = 1"));
            lines.push(exec_end(i, 100_005 + 1000 * i));
        }
        let v = feed(&lines);
        assert_eq!(v.iter().filter(|s| s.sql.contains("missing")).count(), 6);
        let set: Vec<_> = v.iter().filter(|s| s.sql.starts_with("SET")).map(|s| s.execution_ids.clone()).collect();
        assert_eq!(set, vec![vec![10, 11], vec![12, 13], vec![14, 15]]);
    }

    #[test]
    fn cancelled_and_non_sql_job_groups() {
        let sql = "SELECT * FROM big";
        let lines = vec![
            // a SQL statement whose job group is cancelled
            format!(r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":0,"description":"{sql}","details":"","physicalPlanDescription":"","sparkPlanInfo":{{"nodeName":"Scan","simpleString":"Scan","children":[],"metadata":{{}},"metrics":[]}},"time":10}}"#),
            format!(r#"{{"Event":"SparkListenerJobStart","Job ID":0,"Submission Time":11,"Stage Infos":[],"Stage IDs":[0],"Properties":{}}}"#, props("g1", sql, r#","spark.sql.execution.id":"0""#)),
            r#"{"Event":"SparkListenerJobEnd","Job ID":0,"Completion Time":20,"Job Result":{"Result":"JobFailed","Exception":{"Message":"Job 0 cancelled part of cancelled job group g1","Stack Trace":[]}}}"#.to_string(),
            r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":0,"time":21}"#.to_string(),
            // RDD work in a job group: no SQL, not a statement
            format!(r#"{{"Event":"SparkListenerJobStart","Job ID":1,"Submission Time":30,"Stage Infos":[],"Stage IDs":[1],"Properties":{}}}"#, props("warmup", "RDD warm-up jobs", "")),
            r#"{"Event":"SparkListenerJobEnd","Job ID":1,"Completion Time":40,"Job Result":{"Result":"JobFailed","Exception":{"Message":"boom","Stack Trace":[]}}}"#.to_string(),
        ];
        let v = feed(&lines);
        assert_eq!(v.len(), 1, "{v:#?}");
        assert_eq!((v[0].key.as_str(), v[0].state.as_str(), v[0].source.as_str()), ("g1", "CANCELED", "job-group"));
        assert!(v[0].error.as_deref().unwrap().contains("cancelled"));
    }

    #[test]
    fn fingerprints_ignore_literals() {
        assert_eq!(
            fingerprint("SELECT * FROM t WHERE id = 42 AND name = 'x'"),
            fingerprint("select *  from t\nwhere id = 7 and name = 'yy'")
        );
        assert_eq!(normalize("a IN (1, 2, 3)"), "a in (?)");
        assert_eq!(normalize("a IN (1,2, 3,4)  AND b IN (5 , 6)"), "a in (?) and b in (? , ?)");
        // a generated list: linear, not one shift of the text per literal
        let list = (0..200_000).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
        let t = std::time::Instant::now();
        assert_eq!(normalize(&format!("SELECT 1 WHERE id IN ({list})")), "select ? where id in (?)");
        assert!(t.elapsed().as_secs() < 5);
        assert_ne!(fingerprint("select a from t1"), fingerprint("select a from t2"));
        assert_eq!(normalize("select col1 from t"), "select col1 from t");
    }
}
