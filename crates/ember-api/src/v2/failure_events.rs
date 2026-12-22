//! Read one selected Spark attempt, in event order. The SQL dashboard never
//! calls this automatically. Keep counters and bounded examples, no AppStore.
use super::{Query, R, Scope, V2Error, bad, json, nf, q_first, q_text, search_window};
use axum::http::StatusCode;
use ember_core::events::{Event, Props, TaskEndReason, parse_event};
use ember_core::redact::Redactor;
use ember_ingest::provider::HistoryProvider;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

const MAX_LINKS: usize = 4096;
const PARTITIONS: usize = 128;
const EXECUTORS: usize = 128;
const INCIDENTS: usize = 64;

#[derive(Default, Clone, Copy, Serialize)]
struct Owner {
    job: Option<i32>,
    execution: Option<i64>,
    #[serde(skip)]
    matches: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Incident {
    #[serde(flatten)]
    owner: Owner,
    stage: Option<i32>,
    stage_attempt: Option<i32>,
    at: i64,
    message: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Attempt {
    task: i64,
    attempt: i32,
    stage_attempt: i32,
    executor: String,
    at: i64,
    duration_ms: Option<i64>,
    shuffle_source: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Partition {
    #[serde(flatten)]
    owner: Owner,
    stage: i32,
    partition: i32,
    first: i64,
    failures: usize,
    last: Attempt,
    recovered: Option<Attempt>,
    host: String,
    message: String,
    // At most three earlier failures plus the latest, even for hot partitions.
    prior: Vec<Attempt>,
}

#[derive(Serialize, Default)]
#[serde(rename_all = "camelCase")]
struct Executor {
    failures: usize,
    fetches: usize,
    removed: Option<i64>,
    reason: Option<String>,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Report {
    failed_tasks: usize,
    failed_stages: usize,
    failed_jobs: usize,
    shuffle_fetches: usize,
    // Keyed by the block manager that served the shuffle file, separately
    // from the executor running the task that reported the fetch failure.
    executors: BTreeMap<String, Executor>,
    incidents: Vec<Incident>,
    partitions: Vec<Partition>,
    skipped_lines: usize,
    limited: bool,
}

struct Scan {
    from: i64,
    to: i64,
    statement: Option<String>,
    executions: BTreeSet<i64>,
    redactor: Redactor,
    jobs: BTreeMap<i32, Owner>,
    stages: BTreeMap<i32, Owner>,
    partitions: BTreeMap<(i32, i32), usize>,
    report: Report,
}

fn property<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    props
        .as_ref()?
        .iter()
        .rev()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

fn clip(s: &str, limit: usize) -> String {
    if s.len() <= limit {
        s.to_owned()
    } else {
        format!("{}…", &s[..s.floor_char_boundary(limit)])
    }
}

impl Scan {
    fn owner(&self, job: Option<i32>, props: &Props) -> Owner {
        let execution = property(props, "spark.sql.execution.id").and_then(|s| s.parse().ok());
        let key =
            property(props, "kyuubi.statement.id").or_else(|| property(props, "spark.jobGroup.id"));
        let matches = self.statement.as_deref().is_none_or(|s| Some(s) == key)
            || execution.is_some_and(|id| self.executions.contains(&id));
        Owner {
            job,
            execution,
            matches,
        }
    }

    fn in_range(&self, t: i64) -> bool {
        t >= self.from && t < self.to
    }

    fn message(&self, message: &str) -> String {
        clip(self.redactor.value("error", message), 768)
    }

    fn executor(&mut self, id: &str) -> Option<&mut Executor> {
        if id.is_empty()
            || id.len() > 128
            || (self.report.executors.len() >= EXECUTORS && !self.report.executors.contains_key(id))
        {
            self.report.limited = true;
            return None;
        }
        Some(self.report.executors.entry(id.into()).or_default())
    }

    fn incident(&mut self, owner: Owner, stage: Option<(i32, i32)>, at: i64, message: &str) {
        if self.report.incidents.len() >= INCIDENTS {
            self.report.limited = true;
            return;
        }
        self.report.incidents.push(Incident {
            owner,
            stage: stage.map(|s| s.0),
            stage_attempt: stage.map(|s| s.1),
            at,
            message: self.message(message),
        });
    }

    fn observe(&mut self, event: Event) {
        match event {
            Event::JobStart {
                job_id,
                stage_ids,
                properties,
                ..
            } => {
                let owner = self.owner(Some(job_id), &properties);
                if self.jobs.len() >= MAX_LINKS {
                    self.jobs.pop_first();
                    self.report.limited = true;
                }
                self.jobs.insert(job_id, owner);
                for id in stage_ids {
                    if self.stages.len() >= MAX_LINKS && !self.stages.contains_key(&id) {
                        self.stages.pop_first();
                        self.report.limited = true;
                    }
                    // Shared shuffle stages can appear in several job starts.
                    let existing = self.stages.entry(id).or_insert(owner);
                    if existing.job.is_some_and(|j| !self.jobs.contains_key(&j)) {
                        *existing = owner;
                    }
                }
            }
            Event::StageSubmitted { info, properties } => {
                let current = self.owner(None, &properties);
                if let Some(owner) = self.stages.get_mut(&info.stage_id) {
                    let has_key = property(&properties, "kyuubi.statement.id").is_some()
                        || property(&properties, "spark.jobGroup.id").is_some();
                    // Stage properties are authoritative when a shuffle stage is shared.
                    if (current.execution.is_some()
                        && owner.execution.is_some()
                        && current.execution != owner.execution)
                        || (has_key && current.matches != owner.matches)
                    {
                        *owner = current;
                    } else {
                        owner.execution = current.execution.or(owner.execution);
                        if has_key || current.matches {
                            owner.matches = current.matches;
                        }
                    }
                } else if self.stages.len() < MAX_LINKS {
                    self.stages.insert(info.stage_id, current);
                } else {
                    self.report.limited = true;
                }
            }
            Event::JobEnd {
                job_id,
                time,
                succeeded,
                error,
            } => {
                let owner = self.jobs.remove(&job_id).unwrap_or(Owner {
                    job: Some(job_id),
                    ..Default::default()
                });
                if !succeeded && self.in_range(time) && (self.statement.is_none() || owner.matches)
                {
                    self.report.failed_jobs += 1;
                    self.incident(
                        owner,
                        None,
                        time,
                        error.as_deref().unwrap_or("No job exception recorded"),
                    );
                }
            }
            Event::StageCompleted { info } => {
                // A failed stage can be resubmitted without a new job start.
                let owner = if info.failure_reason.is_some() {
                    self.stages.get(&info.stage_id).copied()
                } else {
                    self.stages.remove(&info.stage_id)
                }
                .unwrap_or_default();
                if let (Some(at), Some(message)) = (info.completion_time, info.failure_reason)
                    && self.in_range(at)
                    && (self.statement.is_none() || owner.matches)
                {
                    self.report.failed_stages += 1;
                    self.incident(owner, Some((info.stage_id, info.attempt_id)), at, &message);
                }
            }
            Event::ExecutorRemoved {
                executor_id,
                time,
                reason,
            } if self.in_range(time) => {
                let text = self.message(&reason);
                if let Some(ex) = self.executor(&executor_id) {
                    ex.removed = Some(time);
                    ex.reason = Some(text);
                }
            }
            Event::TaskEnd {
                stage_id,
                stage_attempt_id,
                info,
                reason,
                ..
            } if self.in_range(info.finish_time) => {
                let owner = self.stages.get(&stage_id).copied().unwrap_or_default();
                if self.statement.is_some() && !owner.matches {
                    return;
                }
                let partition = if info.partition_id >= 0 {
                    info.partition_id
                } else {
                    info.index
                };
                let key = (stage_id, partition);
                let attempt = |shuffle_source| Attempt {
                    task: info.task_id,
                    attempt: info.attempt,
                    stage_attempt: stage_attempt_id,
                    executor: clip(&info.executor_id, 128),
                    at: info.finish_time,
                    duration_ms: (info.launch_time > 0 && info.finish_time >= info.launch_time)
                        .then(|| info.duration()),
                    shuffle_source,
                };
                if info.killed {
                    return;
                }
                if matches!(reason, TaskEndReason::Success) {
                    if let Some(&index) = self.partitions.get(&key) {
                        let p = &mut self.report.partitions[index];
                        // A concurrent speculative winner is not a confirmed retry.
                        if !info.speculative
                            && info.launch_time >= p.last.at
                            && info.finish_time >= info.launch_time
                            && (stage_attempt_id, info.attempt)
                                > (p.last.stage_attempt, p.last.attempt)
                            && p.recovered.is_none()
                        {
                            p.recovered = Some(attempt(None));
                        }
                    }
                    return;
                }
                if matches!(
                    reason,
                    TaskEndReason::TaskKilled { .. } | TaskEndReason::TaskCommitDenied { .. }
                ) {
                    return;
                }
                self.report.failed_tasks += 1;
                if let Some(ex) = self.executor(&info.executor_id) {
                    ex.failures += 1;
                }
                let mut source = None;
                if let TaskEndReason::FetchFailed { bm, .. } = &reason {
                    self.report.shuffle_fetches += 1;
                    if let Some((id, _, _)) = bm {
                        if let Some(ex) = self.executor(id) {
                            ex.fetches += 1;
                        }
                        source = Some(clip(id, 128));
                    }
                }
                if self.partitions.len() >= PARTITIONS && !self.partitions.contains_key(&key) {
                    self.report.limited = true;
                    return;
                }
                let message = self.message(&reason.to_error_string().unwrap_or_default());
                let mut sample = Partition {
                    owner,
                    stage: stage_id,
                    partition,
                    first: info.finish_time,
                    failures: 1,
                    last: attempt(source),
                    recovered: None,
                    host: clip(&info.host, 128),
                    message,
                    prior: Vec::new(),
                };
                if let Some(&index) = self.partitions.get(&key) {
                    let prev = &mut self.report.partitions[index];
                    sample.first = prev.first;
                    sample.failures += prev.failures;
                    let previous = std::mem::replace(prev, sample);
                    prev.prior = previous.prior;
                    if prev.prior.len() == 3 {
                        prev.prior.remove(0);
                    }
                    prev.prior.push(previous.last);
                } else {
                    self.partitions.insert(key, self.report.partitions.len());
                    self.report.partitions.push(sample);
                }
            }
            _ => {}
        }
    }

    fn line(&mut self, line: Option<&str>) -> bool {
        let Some(line) = line else {
            self.report.skipped_lines += 1;
            return true;
        };
        // Avoid deserializing plans, heartbeats, accumulators and task starts.
        const KINDS: [&str; 6] = [
            "SparkListenerTaskEnd",
            "SparkListenerStageCompleted",
            "SparkListenerStageSubmitted",
            "SparkListenerJobStart",
            "SparkListenerJobEnd",
            "SparkListenerExecutorRemoved",
        ];
        // Spark normally writes the event type first. Do not search a long
        // physical plan or SQL string for class names when we know the type.
        let kind = line
            .strip_prefix(r#"{"Event":""#)
            .and_then(|s| s.split_once('"'));
        if kind.map_or_else(
            || KINDS.iter().any(|name| line.contains(name)),
            |(name, _)| KINDS.contains(&name),
        ) {
            match parse_event(line) {
                Ok(event) => self.observe(event),
                Err(_) => self.report.skipped_lines += 1,
            }
        }
        true
    }
}

pub(super) fn scan(p: &HistoryProvider, q: &Query, scope: &Scope) -> R {
    let (from, to) = search_window(q)?;
    let id = q_text(q, "app").ok_or_else(|| bad("Choose an engine."))?;
    let attempt = q_first(q, "attempt").filter(|s| !s.is_empty());
    let missing = || nf("This event log is no longer listed. Indexed SQL may still be available.");
    let app = p.app_listing(&id).ok_or_else(missing)?;
    let target = app
        .attempts
        .iter()
        .find(|a| a.info.attempt_id.as_deref() == attempt)
        .ok_or_else(missing)?;
    if !scope.is_admin()
        && !p
            .attempt_acls(&id, target)
            .is_some_and(|acl| scope.can_view_data(&id, attempt, Some(&acl)))
    {
        return Err(V2Error(
            StatusCode::FORBIDDEN,
            "You cannot view this engine attempt.".into(),
        ));
    }
    let mut scan = Scan {
        from,
        to,
        statement: q_text(q, "statement"),
        executions: q_first(q, "executions")
            .unwrap_or("")
            .split(',')
            .take(32)
            .filter_map(|s| s.parse().ok())
            .collect(),
        redactor: p.conf.redactor(),
        jobs: Default::default(),
        stages: Default::default(),
        partitions: Default::default(),
        report: Default::default(),
    };
    p.visit_log(target, |line| scan.line(line))
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::WouldBlock => V2Error(
                StatusCode::SERVICE_UNAVAILABLE,
                "All replay slots are busy. Retry shortly.".into(),
            ),
            std::io::ErrorKind::NotFound => missing(),
            _ => V2Error(
                StatusCode::BAD_GATEWAY,
                "Could not read the complete event log. Check storage and retry.".into(),
            ),
        })?;
    if scan.statement.is_some() {
        scan.report
            .executors
            .retain(|_, ex| ex.failures > 0 || ex.fetches > 0);
    }
    Ok(json(&scan.report))
}
