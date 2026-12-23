//! `/api/v1` REST endpoints, with Spark's routing rules, parameter parsing and
//! error responses.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, HeaderValue, Response, StatusCode};
use serde_json::Value;

use crate::compat::jackson;
use crate::compat::scala_order::immutable_order;
use crate::provider::{HistoryProvider, LoadedApp};
use crate::status::model::*;
use crate::status::sql::execution_json;
use crate::status::store::AppStore;

pub type Query = Vec<(String, String)>;

pub fn q_first<'a>(q: &'a Query, k: &str) -> Option<&'a str> {
    q.iter().find(|(a, _)| a == k).map(|(_, b)| b.as_str())
}
fn q_all<'a>(q: &'a Query, k: &str) -> Vec<&'a str> {
    q.iter().filter(|(a, _)| a == k).map(|(_, b)| b.as_str()).collect()
}

pub enum ApiError {
    /// Spark `NotFoundException` etc: plain-text body
    Status(StatusCode, String),
    /// Jersey could not match/convert: Jetty HTML error page
    JerseyNotFound,
}

pub type ApiResult = Result<Response<Body>, ApiError>;

pub fn json_response(v: &Value) -> Response<Body> {
    let body = jackson::to_string_pretty(v);
    Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .body(Body::from(body))
        .unwrap()
}

pub fn error_response(e: ApiError, uri_path: &str) -> Response<Body> {
    match e {
        ApiError::Status(code, msg) => Response::builder()
            .status(code)
            .header(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"))
            .body(Body::from(msg))
            .unwrap(),
        ApiError::JerseyNotFound => {
            let html = format!(
                "<html>\n<head>\n<meta http-equiv=\"Content-Type\" content=\"text/html;charset=ISO-8859-1\"/>\n<title>Error 404 Not Found</title>\n</head>\n<body><h2>HTTP ERROR 404 Not Found</h2>\n<table>\n<tr><th>URI:</th><td>{}</td></tr>\n<tr><th>STATUS:</th><td>404</td></tr>\n<tr><th>MESSAGE:</th><td>Not Found</td></tr>\n<tr><th>SERVLET:</th><td>org.glassfish.jersey.servlet.ServletContainer-0</td></tr>\n</table>\n\n</body>\n</html>\n",
                html_escape(uri_path)
            );
            Response::builder()
                .status(404)
                .header(header::CONTENT_TYPE, HeaderValue::from_static("text/html;charset=iso-8859-1"))
                .body(Body::from(html))
                .unwrap()
        }
    }
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

fn not_found(msg: impl Into<String>) -> ApiError {
    ApiError::Status(StatusCode::NOT_FOUND, msg.into())
}

fn bad_param(param: &str, exp: &str, actual: &str) -> ApiError {
    ApiError::Status(StatusCode::BAD_REQUEST, format!("Bad value for parameter \"{param}\".  Expected a {exp}, got \"{actual}\""))
}

// ------------------------------------------------------------- param parsing

fn p_bool(q: &Query, k: &str, default: bool) -> bool {
    match q_first(q, k) {
        Some(v) => v.trim().eq_ignore_ascii_case("true"),
        None => default,
    }
}

fn p_int(q: &Query, k: &str, default: i32) -> Result<i32, ApiError> {
    match q_first(q, k) {
        Some(v) => v.trim().parse::<i32>().map_err(|_| ApiError::JerseyNotFound),
        None => Ok(default),
    }
}

fn p_quantiles(q: &Query, default: &str) -> Result<Vec<f64>, ApiError> {
    let s = q_first(q, "quantiles").unwrap_or(default);
    s.split(',').map(|x| x.trim().parse::<f64>().map_err(|_| bad_param("quantiles", "double", x))).collect()
}

fn sorted(mut v: Vec<f64>) -> Vec<f64> {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    v
}

fn p_enum_list<T>(q: &Query, k: &str, parse: fn(&str) -> Option<T>) -> Result<Vec<T>, ApiError> {
    q_all(q, k).into_iter().map(|v| parse(v.trim()).ok_or(ApiError::JerseyNotFound)).collect()
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum TaskStatus {
    Running,
    Killed,
    Failed,
    Success,
    Unknown,
}

fn parse_task_status(s: &str) -> Option<TaskStatus> {
    match s.to_ascii_uppercase().as_str() {
        "RUNNING" => Some(TaskStatus::Running),
        "KILLED" => Some(TaskStatus::Killed),
        "FAILED" => Some(TaskStatus::Failed),
        "SUCCESS" => Some(TaskStatus::Success),
        "UNKNOWN" => Some(TaskStatus::Unknown),
        _ => None,
    }
}

impl TaskStatus {
    fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Running => "RUNNING",
            TaskStatus::Killed => "KILLED",
            TaskStatus::Failed => "FAILED",
            TaskStatus::Success => "SUCCESS",
            TaskStatus::Unknown => "UNKNOWN",
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum TaskSorting {
    Id,
    IncreasingRuntime,
    DecreasingRuntime,
}

fn parse_task_sorting(s: &str) -> Option<TaskSorting> {
    match s.to_ascii_lowercase().as_str() {
        "runtime" | "increasing_runtime" => Some(TaskSorting::IncreasingRuntime),
        "-runtime" | "decreasing_runtime" => Some(TaskSorting::DecreasingRuntime),
        "id" => Some(TaskSorting::Id),
        _ => None,
    }
}

/// `SimpleDateParam`
fn p_date(q: &Query, k: &str, default: &str) -> Result<i64, ApiError> {
    let v = q_first(q, k).unwrap_or(default);
    parse_simple_date(v).ok_or_else(|| ApiError::Status(StatusCode::BAD_REQUEST, format!("Couldn't parse date: {v}")))
}

pub fn parse_simple_date(v: &str) -> Option<i64> {
    // yyyy-MM-dd'T'HH:mm:ss.SSSz  (z: GMT, UTC, PST, +0800 ...)
    if v.len() > 23 && v.is_char_boundary(23) {
        let (dt, zone) = v.split_at(23);
        if let Ok(nd) = chrono::NaiveDateTime::parse_from_str(dt, "%Y-%m-%dT%H:%M:%S%.3f") {
            let off = match zone {
                "GMT" | "UTC" | "Z" => Some(0),
                z if z.starts_with("GMT") => parse_offset(&z[3..]),
                z => parse_offset(z).or(match z {
                    "PST" => Some(-8 * 3600),
                    "PDT" => Some(-7 * 3600),
                    "EST" => Some(-5 * 3600),
                    "EDT" => Some(-4 * 3600),
                    "CST" => Some(-6 * 3600),
                    "IST" => Some(19800),
                    _ => None,
                }),
            };
            if let Some(off) = off {
                return Some(nd.and_utc().timestamp_millis() - off as i64 * 1000);
            }
        }
    }
    chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").ok().map(|d| d.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_millis())
}

fn parse_offset(z: &str) -> Option<i32> {
    let (sign, rest) = match z.chars().next()? {
        '+' => (1, &z[1..]),
        '-' => (-1, &z[1..]),
        _ => return None,
    };
    let rest = rest.replace(':', "");
    if rest.len() != 4 || !rest.is_ascii() {
        return None;
    }
    let h: i32 = rest[..2].parse().ok()?;
    let m: i32 = rest[2..].parse().ok()?;
    Some(sign * (h * 3600 + m * 60))
}

// --------------------------------------------------------------- dispatch

pub fn handle(provider: &Arc<HistoryProvider>, path: &str, q: &Query) -> ApiResult {
    let segs: Vec<&str> = path.trim_matches('/').split('/').filter(|s| !s.is_empty()).collect();
    match segs.as_slice() {
        ["version"] => Ok(json_response(&Obj::new().put("spark", crate::config::SPARK_VERSION).build())),
        ["applications"] => app_list(provider, q),
        ["applications", app_id] => match provider.app_info(app_id) {
            Some(a) => Ok(json_response(&a.to_json())),
            None => Err(not_found(format!("unknown app: {app_id}"))),
        },
        ["applications", app_id, rest @ ..] => {
            let app_id = *app_id;
            if is_app_resource(rest[0]) {
                app_resource(provider, app_id, None, rest, q)
            } else {
                let attempt = rest[0];
                if rest.len() == 1 {
                    let info = provider.app_info(app_id).and_then(|a| a.attempts.into_iter().find(|t| t.attempt_id.as_deref() == Some(attempt)));
                    return match info {
                        Some(a) => Ok(json_response(&a.to_json())),
                        None => Err(not_found(format!("unknown app {app_id}, attempt {attempt}"))),
                    };
                }
                if is_app_resource(rest[1]) {
                    app_resource(provider, app_id, Some(attempt), &rest[1..], q)
                } else {
                    Err(not_found(format!("/api/v1/applications/{app_id}/{attempt}/{}", rest[1..].join("/"))))
                }
            }
        }
        _ => Err(ApiError::JerseyNotFound),
    }
}

fn is_app_resource(s: &str) -> bool {
    matches!(s, "jobs" | "executors" | "threads" | "allexecutors" | "allmiscellaneousprocess" | "stages" | "storage" | "environment" | "logs" | "sql")
}

fn app_list(provider: &Arc<HistoryProvider>, q: &Query) -> ApiResult {
    let statuses: Vec<String> = q_all(q, "status")
        .into_iter()
        .map(|s| match s.to_ascii_uppercase().as_str() {
            "COMPLETED" => Ok("COMPLETED".to_string()),
            "RUNNING" => Ok("RUNNING".to_string()),
            _ => Err(ApiError::JerseyNotFound),
        })
        .collect::<Result<_, _>>()?;
    let min_date = p_date(q, "minDate", "2010-01-01")?;
    let max_date = p_date(q, "maxDate", "3000-01-01")?;
    let min_end = p_date(q, "minEndDate", "2010-01-01")?;
    let max_end = p_date(q, "maxEndDate", "3000-01-01")?;
    let limit = match q_first(q, "limit") {
        Some(l) => l.trim().parse::<i32>().map_err(|_| ApiError::JerseyNotFound)?.max(0) as usize,
        None => usize::MAX,
    };
    let include_completed = statuses.is_empty() || statuses.iter().any(|s| s == "COMPLETED");
    let include_running = statuses.is_empty() || statuses.iter().any(|s| s == "RUNNING");
    let now = crate::util::now_ms();
    let apps: Vec<Value> = provider
        .listing_where(limit, |app| {
            let any_running = app.attempts.first().is_none_or(|a| !a.info.completed);
            ((!any_running && include_completed) || (any_running && include_running))
                && app.attempts.iter().map(|a| &a.info).any(|a| {
                    let start_ok = a.start_time >= min_date && a.start_time <= max_date;
                    let end_running = any_running && max_end > now;
                    let end_completed = !any_running && a.end_time >= min_end && a.end_time <= max_end;
                    start_ok && (end_running || end_completed)
                })
        })
        .iter()
        .map(|a| a.to_json())
        .collect();
    Ok(json_response(&Value::Array(apps)))
}

fn with_ui(provider: &Arc<HistoryProvider>, app_id: &str, attempt: Option<&str>) -> Result<Arc<LoadedApp>, ApiError> {
    provider.get_app(app_id, attempt).ok_or_else(|| {
        let key = match attempt {
            Some(a) => format!("{app_id}/{a}"),
            None => app_id.to_string(),
        };
        not_found(format!("no such app: {key}"))
    })
}

fn app_resource(provider: &Arc<HistoryProvider>, app_id: &str, attempt: Option<&str>, rest: &[&str], q: &Query) -> ApiResult {
    match rest {
        ["logs"] => return crate::server::event_logs_zip(provider, app_id, attempt),
        ["threads"] | ["executors", _, "threads"] => {
            let ui = with_ui(provider, app_id, attempt)?;
            let _ = ui;
            return Err(ApiError::Status(StatusCode::SERVICE_UNAVAILABLE, "Thread dumps not available through the history server.".into()));
        }
        _ => {}
    }
    // validate the route shape before loading the app (Jersey matches first)
    let valid = matches!(
        rest,
        ["jobs"]
            | ["executors"]
            | ["allexecutors"]
            | ["allmiscellaneousprocess"]
            | ["environment"]
            | ["storage", "rdd"]
            | ["stages"]
            | ["sql"]
    ) || match rest {
        ["jobs", id] | ["storage", "rdd", id] | ["sql", id] | ["stages", id] => is_digits(id),
        ["stages", s, a] => is_digits(s) && is_digits(a),
        ["stages", s, a, "taskSummary" | "taskList" | "taskTable"] => is_digits(s) && is_digits(a),
        _ => false,
    };
    if !valid {
        return Err(ApiError::JerseyNotFound);
    }
    let ui = with_ui(provider, app_id, attempt)?;
    let st = &ui.store;
    let v: Value = match rest {
        ["jobs"] => {
            let statuses = p_enum_list(q, "status", JobStatus::parse)?;
            Value::Array(
                st.jobs
                    .values()
                    .rev()
                    .filter(|j| statuses.is_empty() || statuses.contains(&j.info.status))
                    .map(|j| j.info.to_json())
                    .collect(),
            )
        }
        ["jobs", id] => {
            let id: i32 = id.parse().map_err(|_| ApiError::JerseyNotFound)?;
            match st.jobs.get(&id) {
                Some(j) => j.info.to_json(),
                None => return Err(not_found(format!("unknown job: {id}"))),
            }
        }
        ["executors"] => executor_list(st, true),
        ["allexecutors"] => executor_list(st, false),
        ["allmiscellaneousprocess"] => Value::Array(st.processes.values().map(|p| p.to_json()).collect()),
        ["environment"] => environment(provider, st)?,
        ["storage", "rdd"] => Value::Array(st.rdds.values().filter(|r| r.num_cached_partitions > 0).map(|r| r.to_json()).collect()),
        ["storage", "rdd", id] => {
            let id: i32 = id.parse().map_err(|_| ApiError::JerseyNotFound)?;
            match st.rdds.get(&id) {
                Some(r) => r.to_json(),
                None => return Err(not_found(format!("no rdd found w/ id {id}"))),
            }
        }
        ["stages"] => stage_list(st, q)?,
        ["stages", sid] => {
            let sid: i32 = sid.parse().map_err(|_| ApiError::JerseyNotFound)?;
            let details = p_bool(q, "details", true);
            let task_status = p_enum_list(q, "taskStatus", parse_task_status)?;
            let with_summaries = p_bool(q, "withSummaries", false);
            let quantiles = p_quantiles(q, "0.0,0.25,0.5,0.75,1.0")?;
            let stages: Vec<Value> = st
                .stages
                .range((sid, i32::MIN)..=(sid, i32::MAX))
                .map(|(_, s)| new_stage_data(st, &s.info, details, &task_status, with_summaries, &quantiles))
                .collect();
            if stages.is_empty() {
                return Err(not_found(format!("unknown stage: {sid}")));
            }
            Value::Array(stages)
        }
        ["stages", sid, aid] => {
            let (sid, aid) = parse_stage_key(sid, aid)?;
            let details = p_bool(q, "details", true);
            let task_status = p_enum_list(q, "taskStatus", parse_task_status)?;
            let with_summaries = p_bool(q, "withSummaries", false);
            let quantiles = p_quantiles(q, "0.0,0.25,0.5,0.75,1.0")?;
            match st.stages.get(&(sid, aid)) {
                Some(s) => new_stage_data(st, &s.info, details, &task_status, with_summaries, &quantiles),
                None => return Err(unknown_attempt(st, sid)),
            }
        }
        ["stages", sid, aid, "taskSummary"] => {
            let (sid, aid) = parse_stage_key(sid, aid)?;
            let quantiles = p_quantiles(q, "0.05,0.25,0.5,0.75,0.95")?;
            match task_summary(st, sid, aid, &quantiles) {
                Some(v) => v,
                None => return Err(not_found(format!("No tasks reported metrics for {sid} / {aid} yet."))),
            }
        }
        ["stages", sid, aid, "taskList"] => {
            let (sid, aid) = parse_stage_key(sid, aid)?;
            let offset = p_int(q, "offset", 0)?;
            let length = p_int(q, "length", 20)?;
            let sort = match q_first(q, "sortBy") {
                Some(s) => parse_task_sorting(s.trim()).ok_or(ApiError::JerseyNotFound)?,
                None => TaskSorting::Id,
            };
            let statuses = p_enum_list(q, "status", parse_task_status)?;
            let (index, asc) = match sort {
                TaskSorting::Id => (None, true),
                TaskSorting::IncreasingRuntime => (Some("ert"), true),
                TaskSorting::DecreasingRuntime => (Some("ert"), false),
            };
            Value::Array(task_list(st, (sid, aid), offset, length, index, asc, &statuses).iter().map(|t| t.to_json()).collect())
        }
        ["stages", sid, aid, "taskTable"] => {
            let (sid, aid) = parse_stage_key(sid, aid)?;
            task_table(st, (sid, aid), q)?
        }
        ["sql"] => {
            let details = p_bool(q, "details", true);
            let plan = p_bool(q, "planDescription", true);
            let offset = p_int(q, "offset", 0)?.max(0) as usize;
            let length = p_int(q, "length", 20)?.max(0) as usize;
            let now = crate::util::now_ms();
            Value::Array(
                st.sql_executions
                    .values()
                    .skip(offset)
                    .take(length)
                    .map(|e| execution_json(e, st.sql_graphs.get(&e.execution_id), details, plan, now))
                    .collect(),
            )
        }
        ["sql", id] => {
            let id: i64 = id.parse().map_err(|_| ApiError::JerseyNotFound)?;
            let details = p_bool(q, "details", true);
            let plan = p_bool(q, "planDescription", true);
            match st.sql_executions.get(&id) {
                Some(e) => execution_json(e, st.sql_graphs.get(&id), details, plan, crate::util::now_ms()),
                None => return Err(not_found(format!("unknown query execution id: {id}"))),
            }
        }
        _ => return Err(ApiError::JerseyNotFound),
    };
    Ok(json_response(&v))
}

fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn parse_stage_key(s: &str, a: &str) -> Result<(i32, i32), ApiError> {
    Ok((s.parse().map_err(|_| ApiError::JerseyNotFound)?, a.parse().map_err(|_| ApiError::JerseyNotFound)?))
}

fn unknown_attempt(st: &AppStore, sid: i32) -> ApiError {
    let ids: Vec<String> = st.stages.range((sid, i32::MIN)..=(sid, i32::MAX)).map(|(k, _)| k.1.to_string()).collect();
    if ids.is_empty() {
        not_found(format!("unknown stage: {sid}"))
    } else {
        not_found(format!("unknown attempt for stage {sid}.  Found attempts: [{}]", ids.join(",")))
    }
}

/// `AppStatusStore.executorList` (+ driver GC/duration replacement)
pub fn executor_list(st: &AppStore, active_only: bool) -> Value {
    let mut execs: Vec<&ExecutorSummary> = st.executors.values().collect();
    if active_only {
        // index("active").reverse().first(true).last(true): natural key descending
        execs.retain(|e| e.is_active);
        execs.reverse();
    }
    Value::Array(execs.into_iter().filter(|e| e.id != "fallback").map(|e| replace_exec(st, e).to_json()).collect())
}

/// `AppStatusStore.replaceExec` (driver), then `HistoryAppStatusStore.replaceLogUrls`.
pub fn replace_exec(st: &AppStore, e: &ExecutorSummary) -> ExecutorSummary {
    let mut e = replace_driver(st, e);
    if let Some(pattern) = &st.log_url_pattern {
        e.executor_logs = crate::status::logurl::apply_pattern(&e.executor_logs, &e.attributes, pattern);
    }
    e
}

fn replace_driver(st: &AppStore, e: &ExecutorSummary) -> ExecutorSummary {
    if e.id != "driver" {
        return e.clone();
    }
    let mut e = e.clone();
    if let Some(p) = &e.peak_memory_metrics {
        e.total_gc_time = p.get("TotalGCTime");
    }
    if let Some(app) = &st.app_info {
        let a = &app.attempts[0];
        let (start, end) = (a.start_time, a.end_time);
        if end != 0 {
            e.total_duration = if end < 0 { crate::util::now_ms() - start } else { end - start };
        }
    }
    e
}

fn environment(provider: &Arc<HistoryProvider>, st: &AppStore) -> Result<Value, ApiError> {
    let env = st.environment.clone().ok_or_else(|| not_found("no environment"))?;
    let redactor = provider.conf.redactor();
    let redact = |kvs: &[(String, String)]| -> Vec<(String, String)> {
        let mut v: Vec<(String, String)> = redactor.pairs(kvs);
        v.sort_by(|a, b| java_str_cmp(&a.0, &b.0));
        v
    };
    let mut cp = env.classpath_entries.clone();
    cp.sort_by(|a, b| java_str_cmp(&a.0, &b.0));
    Ok(Obj::new()
        .put(
            "runtime",
            Obj::new()
                .opt("javaVersion", env.java_version.clone())
                .opt("javaHome", env.java_home.clone())
                .opt("scalaVersion", env.scala_version.clone())
                .build(),
        )
        .put("sparkProperties", str_pairs_json(&redact(&env.spark_properties)))
        .put("hadoopProperties", str_pairs_json(&redact(&env.hadoop_properties)))
        .put("systemProperties", str_pairs_json(&redact(&env.system_properties)))
        .put("metricsProperties", str_pairs_json(&redact(&env.metrics_properties)))
        .put("classpathEntries", str_pairs_json(&cp))
        .put("resourceProfiles", Value::Array(st.resource_profiles.values().map(|r| r.to_json()).collect()))
        .build())
}

/// Java `String.compareTo` (UTF-16 code unit order).
pub fn java_str_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

fn stage_list(st: &AppStore, q: &Query) -> Result<Value, ApiError> {
    let statuses = p_enum_list(q, "status", StageStatus::parse)?;
    let details = p_bool(q, "details", false);
    let with_summaries = p_bool(q, "withSummaries", false);
    let quantiles = sorted(p_quantiles(q, "0.0,0.25,0.5,0.75,1.0")?);
    let task_status = p_enum_list(q, "taskStatus", parse_task_status)?;
    let mut out = vec![];
    for s in st.stages.values().rev() {
        let s = &s.info;
        if !statuses.is_empty() && !statuses.contains(&s.status) {
            continue;
        }
        if details && !task_status.is_empty() {
            let keep = task_status.iter().any(|t| match t {
                TaskStatus::Failed => s.num_failed_tasks > 0,
                TaskStatus::Killed => s.num_killed_tasks > 0,
                TaskStatus::Running => s.num_active_tasks > 0,
                TaskStatus::Success => s.num_complete_tasks > 0,
                TaskStatus::Unknown => {
                    s.num_tasks - s.num_failed_tasks - s.num_killed_tasks - s.num_active_tasks - s.num_complete_tasks > 0
                }
            });
            if !keep {
                continue;
            }
        }
        out.push(new_stage_data(st, s, details, &task_status, with_summaries, &quantiles));
    }
    Ok(Value::Array(out))
}

fn new_stage_data(st: &AppStore, s: &StageData, details: bool, task_status: &[TaskStatus], with_summaries: bool, unsorted_q: &[f64]) -> Value {
    if !details && !with_summaries {
        return s.to_json(StageExtras::default());
    }
    let quantiles = sorted(unsorted_q.to_vec());
    let key = (s.stage_id, s.attempt_id);
    let mut extras = StageExtras::default();
    if details {
        let tasks = task_list(st, key, 0, i32::MAX, None, false, task_status);
        let ids: Vec<i64> = tasks.iter().map(|t| t.task_id).collect();
        let mut m = serde_json::Map::new();
        for i in immutable_order(&ids) {
            m.insert(tasks[i].task_id.to_string(), tasks[i].to_json());
        }
        extras.tasks = Some(Value::Object(m));
        let summaries = st.exec_summaries_for_stage(key.0, key.1);
        let keys: Vec<String> = summaries.iter().map(|(e, _)| (*e).clone()).collect();
        let mut m = serde_json::Map::new();
        for i in immutable_order(&keys) {
            m.insert(keys[i].clone(), summaries[i].1.to_json());
        }
        extras.executor_summary = Some(Value::Object(m));
        extras.speculation_summary = st.speculation.get(&key).map(|s| s.to_json());
    }
    if with_summaries {
        extras.task_metrics_distributions = task_summary(st, key.0, key.1, &quantiles);
        extras.executor_metrics_distributions = executor_metrics_distributions(st, key, &quantiles);
    }
    s.to_json(extras)
}

/// `AppStatusStore.taskList(stageId, attemptId, offset, length, sortBy, ascending, statuses)`
fn task_list(
    st: &AppStore,
    key: (i32, i32),
    offset: i32,
    length: i32,
    index: Option<&str>,
    ascending: bool,
    statuses: &[TaskStatus],
) -> Vec<TaskData> {
    let mut tasks = st.tasks_of_stage(key);
    match index {
        None => tasks.sort_by_key(|t| t.task_id),
        Some(idx) if index_str_value(tasks.first().copied(), idx).is_some() => tasks.sort_by(|a, b| {
            index_str_value(Some(a), idx).cmp(&index_str_value(Some(b), idx)).then(a.task_id.cmp(&b.task_id))
        }),
        Some(idx) => tasks.sort_by(|a, b| index_value(a, idx).cmp(&index_value(b, idx)).then(a.task_id.cmp(&b.task_id))),
    }
    if !ascending {
        tasks.reverse();
    }
    let offset = offset.max(0) as usize;
    let selected: Vec<&TaskDataWrapper> = if !statuses.is_empty() {
        let until = (offset as i64 + length as i64).min(i32::MAX as i64).max(0) as usize;
        let filtered: Vec<&TaskDataWrapper> =
            tasks.into_iter().filter(|t| statuses.iter().any(|s| s.as_str() == t.status)).collect();
        filtered.into_iter().skip(offset).take(until.saturating_sub(offset)).collect()
    } else {
        tasks.into_iter().skip(offset).take(length.max(0) as usize).collect()
    };
    construct_task_data(st, &selected)
}

pub fn construct_task_data(st: &AppStore, tasks: &[&TaskDataWrapper]) -> Vec<TaskData> {
    let mut logs_cache: HashMap<String, SMap<String, String>> = HashMap::new();
    tasks
        .iter()
        .map(|t| {
            let logs = logs_cache
                .entry(t.executor_id.clone())
                // executorSummary(id).executorLogs: with the custom log URL applied
                .or_insert_with(|| st.executors.get(&t.executor_id).map(|e| replace_exec(st, e).executor_logs).unwrap_or_default())
                .clone();
            let metrics = t.api_metrics();
            let duration = if t.duration > 0 { Some(t.duration) } else { None };
            let fetch = if t.result_fetch_start > 0 { Some(t.result_fetch_start) } else { None };
            let finished = matches!(t.status.as_str(), "FAILED" | "KILLED" | "SUCCESS");
            let fetch_start = fetch.unwrap_or(-1);
            let scheduler_delay = match (&metrics, duration) {
                (Some(m), Some(d)) if finished => scheduler_delay(
                    t.launch_time,
                    fetch_start,
                    d,
                    m.executor_deserialize_time,
                    m.result_serialization_time,
                    m.executor_run_time,
                ),
                _ => 0,
            };
            TaskData {
                task_id: t.task_id,
                index: t.index,
                attempt: t.attempt,
                partition_id: t.partition_id,
                launch_time: t.launch_time,
                result_fetch_start: fetch,
                duration,
                executor_id: t.executor_id.clone(),
                host: t.host.clone(),
                status: t.status.clone(),
                task_locality: t.task_locality.clone(),
                speculative: t.speculative,
                accumulator_updates: t.accumulator_updates.clone(),
                error_message: t.error_message.clone(),
                task_metrics: metrics,
                executor_logs: logs,
                scheduler_delay,
                getting_result_time: getting_result_time(t.launch_time, fetch_start, duration.unwrap_or(-1)),
            }
        })
        .collect()
}

/// String-valued KVStore indices on `TaskDataWrapper`.
fn index_str_value(t: Option<&TaskDataWrapper>, idx: &str) -> Option<String> {
    let t = t?;
    Some(match idx {
        "sta" => t.status.clone(),
        "loc" => t.task_locality.clone(),
        "exe" => t.executor_id.clone(),
        "hst" => t.host.clone(),
        "err" => t.error_message.clone().unwrap_or_default(),
        "acc" => t.accumulator_updates.first().map(|a| format!("{}:{}", a.name.clone().unwrap_or_else(|| "None".into()), a.value.clone().unwrap_or_default())).unwrap_or_default(),
        _ => return None,
    })
}

/// Value of a KVStore index on `TaskDataWrapper`.
pub fn index_value(t: &TaskDataWrapper, idx: &str) -> i64 {
    let m = &t.m;
    match idx {
        "dur" => t.duration,
        "des" => m.executor_deserialize_time,
        "dct" => m.executor_deserialize_cpu_time,
        "ert" => m.executor_run_time,
        "ect" => m.executor_cpu_time,
        "rs" => m.result_size,
        "gc" => m.jvm_gc_time,
        "rst" => m.result_serialization_time,
        "grt" => t.getting_result_time_index(),
        "dly" => t.scheduler_delay_index(),
        "pem" => m.peak_execution_memory,
        "mbs" => m.memory_bytes_spilled,
        "dbs" => m.disk_bytes_spilled,
        "is" => m.input_bytes_read,
        "ir" => m.input_records_read,
        "os" => m.output_bytes_written,
        "or" => m.output_records_written,
        "stby" => {
            if t.has_metrics {
                m.shuffle_local_bytes_read + m.shuffle_remote_bytes_read
            } else {
                -1
            }
        }
        "srr" => m.shuffle_records_read,
        "srbl" => m.shuffle_remote_blocks_fetched,
        "slbl" => m.shuffle_local_blocks_fetched,
        "srt" => m.shuffle_fetch_wait_time,
        "srby" => m.shuffle_remote_bytes_read,
        "srbd" => m.shuffle_remote_bytes_read_to_disk,
        "stbl" => {
            if t.has_metrics {
                m.shuffle_local_blocks_fetched + m.shuffle_remote_blocks_fetched
            } else {
                -1
            }
        }
        "srrd" => m.shuffle_remote_reqs_duration,
        "spcmbc" => m.shuffle_corrupt_merged_block_chunks,
        "spmffc" => m.shuffle_merged_fetch_fallback_count,
        "spmrb" => m.shuffle_merged_remote_blocks_fetched,
        "spmlb" => m.shuffle_merged_local_blocks_fetched,
        "spmrc" => m.shuffle_merged_remote_chunks_fetched,
        "spmlc" => m.shuffle_merged_local_chunks_fetched,
        "spmrr" => m.shuffle_merged_remote_bytes_read,
        "spmlr" => m.shuffle_merged_local_bytes_read,
        "spmrrd" => m.shuffle_merged_remote_reqs_duration,
        "sws" => m.shuffle_bytes_written,
        "swr" => m.shuffle_records_written,
        "swt" => m.shuffle_write_time,
        "lt" => t.launch_time,
        "idx" => t.index as i64,
        "att" => t.attempt as i64,
        "partid" => t.partition_id as i64,
        "ct" => t.completion_time(),
        _ => t.task_id,
    }
}

/// `AppStatusStore.taskSummary`
pub fn task_summary(st: &AppStore, sid: i32, aid: i32, unsorted_q: &[f64]) -> Option<Value> {
    let quantiles = sorted(unsorted_q.to_vec());
    let tasks = st.tasks_of_stage((sid, aid));
    let count = tasks.iter().filter(|t| index_value(t, "ert") >= 0).count() as i64;
    if count <= 0 {
        return None;
    }
    let indices: Vec<i64> = quantiles.iter().map(|q| ((q * count as f64) as i64).min(count - 1)).collect();
    let scan = |idx: &str, f: &dyn Fn(&TaskDataWrapper) -> i64| -> Value {
        let mut v: Vec<(i64, i64, &TaskDataWrapper)> =
            tasks.iter().map(|t| (index_value(t, idx), t.task_id, *t)).filter(|x| x.0 >= 0).collect();
        v.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        Value::Array(
            indices
                .iter()
                .map(|i| match v.get(*i as usize) {
                    Some(x) => f64v(f(x.2) as f64),
                    None => f64v(f64::NAN),
                })
                .collect(),
        )
    };
    let qv = Value::Array(quantiles.iter().map(|q| f64v(*q)).collect());
    Some(
        Obj::new()
            .put("quantiles", qv)
            .put("duration", scan("dur", &|t| t.duration))
            .put("executorDeserializeTime", scan("des", &|t| t.m.executor_deserialize_time))
            .put("executorDeserializeCpuTime", scan("dct", &|t| t.m.executor_deserialize_cpu_time))
            .put("executorRunTime", scan("ert", &|t| t.m.executor_run_time))
            .put("executorCpuTime", scan("ect", &|t| t.m.executor_cpu_time))
            .put("resultSize", scan("rs", &|t| t.m.result_size))
            .put("jvmGcTime", scan("gc", &|t| t.m.jvm_gc_time))
            .put("resultSerializationTime", scan("rst", &|t| t.m.result_serialization_time))
            .put("gettingResultTime", scan("grt", &|t| t.getting_result_time_index()))
            .put("schedulerDelay", scan("dly", &|t| t.scheduler_delay_index()))
            .put("peakExecutionMemory", scan("pem", &|t| t.m.peak_execution_memory))
            .put("memoryBytesSpilled", scan("mbs", &|t| t.m.memory_bytes_spilled))
            .put("diskBytesSpilled", scan("dbs", &|t| t.m.disk_bytes_spilled))
            .put(
                "inputMetrics",
                Obj::new()
                    .put("bytesRead", scan("is", &|t| t.m.input_bytes_read))
                    .put("recordsRead", scan("ir", &|t| t.m.input_records_read))
                    .build(),
            )
            .put(
                "outputMetrics",
                Obj::new()
                    .put("bytesWritten", scan("os", &|t| t.m.output_bytes_written))
                    .put("recordsWritten", scan("or", &|t| t.m.output_records_written))
                    .build(),
            )
            .put(
                "shuffleReadMetrics",
                Obj::new()
                    .put("readBytes", scan("stby", &|t| t.m.shuffle_local_bytes_read + t.m.shuffle_remote_bytes_read))
                    .put("readRecords", scan("srr", &|t| t.m.shuffle_records_read))
                    .put("remoteBlocksFetched", scan("srbl", &|t| t.m.shuffle_remote_blocks_fetched))
                    .put("localBlocksFetched", scan("slbl", &|t| t.m.shuffle_local_blocks_fetched))
                    .put("fetchWaitTime", scan("srt", &|t| t.m.shuffle_fetch_wait_time))
                    .put("remoteBytesRead", scan("srby", &|t| t.m.shuffle_remote_bytes_read))
                    .put("remoteBytesReadToDisk", scan("srbd", &|t| t.m.shuffle_remote_bytes_read_to_disk))
                    .put("totalBlocksFetched", scan("stbl", &|t| t.m.shuffle_local_blocks_fetched + t.m.shuffle_remote_blocks_fetched))
                    .put("remoteReqsDuration", scan("srrd", &|t| t.m.shuffle_remote_reqs_duration))
                    .put(
                        "shufflePushReadMetricsDist",
                        Obj::new()
                            .put("corruptMergedBlockChunks", scan("spcmbc", &|t| t.m.shuffle_corrupt_merged_block_chunks))
                            .put("mergedFetchFallbackCount", scan("spmffc", &|t| t.m.shuffle_merged_fetch_fallback_count))
                            .put("remoteMergedBlocksFetched", scan("spmrb", &|t| t.m.shuffle_merged_remote_blocks_fetched))
                            .put("localMergedBlocksFetched", scan("spmlb", &|t| t.m.shuffle_merged_local_blocks_fetched))
                            .put("remoteMergedChunksFetched", scan("spmrc", &|t| t.m.shuffle_merged_remote_chunks_fetched))
                            .put("localMergedChunksFetched", scan("spmlc", &|t| t.m.shuffle_merged_local_chunks_fetched))
                            .put("remoteMergedBytesRead", scan("spmrr", &|t| t.m.shuffle_merged_remote_bytes_read))
                            .put("localMergedBytesRead", scan("spmlr", &|t| t.m.shuffle_merged_local_bytes_read))
                            .put("remoteMergedReqsDuration", scan("spmrrd", &|t| t.m.shuffle_merged_remote_reqs_duration))
                            .build(),
                    )
                    .build(),
            )
            .put(
                "shuffleWriteMetrics",
                Obj::new()
                    .put("writeBytes", scan("sws", &|t| t.m.shuffle_bytes_written))
                    .put("writeRecords", scan("swr", &|t| t.m.shuffle_records_written))
                    .put("writeTime", scan("swt", &|t| t.m.shuffle_write_time))
                    .build(),
            )
            .build(),
    )
}

/// `AppStatusUtils.getQuantilesValue`
fn quantiles_of(mut values: Vec<f64>, quantiles: &[f64]) -> Value {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = values.len() as i64;
    Value::Array(
        quantiles
            .iter()
            .map(|q| if n > 0 { f64v(values[((q * n as f64) as i64).min(n - 1) as usize]) } else { f64v(0.0) })
            .collect(),
    )
}

fn executor_metrics_distributions(st: &AppStore, key: (i32, i32), quantiles: &[f64]) -> Option<Value> {
    let summaries = st.exec_summaries_for_stage(key.0, key.1);
    if summaries.is_empty() {
        return None;
    }
    let vals: Vec<&ExecutorStageSummary> = summaries.iter().map(|x| x.1).collect();
    let q = |f: &dyn Fn(&ExecutorStageSummary) -> i64| quantiles_of(vals.iter().map(|v| f(v) as f64).collect(), quantiles);
    let peaks: Vec<&crate::status::metrics::ExecutorMetrics> = vals.iter().filter_map(|v| v.peak_memory_metrics.as_ref()).collect();
    let mut peak_obj = serde_json::Map::new();
    for (i, name) in crate::status::metrics::EXECUTOR_METRIC_NAMES.iter().enumerate() {
        peak_obj.insert(name.to_string(), quantiles_of(peaks.iter().map(|p| p.values[i] as f64).collect(), quantiles));
    }
    Some(
        Obj::new()
            .put("quantiles", Value::Array(quantiles.iter().map(|x| f64v(*x)).collect()))
            .put("taskTime", q(&|s| s.task_time))
            .put("failedTasks", q(&|s| s.failed_tasks as i64))
            .put("succeededTasks", q(&|s| s.succeeded_tasks as i64))
            .put("killedTasks", q(&|s| s.killed_tasks as i64))
            .put("inputBytes", q(&|s| s.input_bytes))
            .put("inputRecords", q(&|s| s.input_records))
            .put("outputBytes", q(&|s| s.output_bytes))
            .put("outputRecords", q(&|s| s.output_records))
            .put("shuffleRead", q(&|s| s.shuffle_read))
            .put("shuffleReadRecords", q(&|s| s.shuffle_read_records))
            .put("shuffleWrite", q(&|s| s.shuffle_write))
            .put("shuffleWriteRecords", q(&|s| s.shuffle_write_records))
            .put("memoryBytesSpilled", q(&|s| s.memory_bytes_spilled))
            .put("diskBytesSpilled", q(&|s| s.disk_bytes_spilled))
            .put("peakMemoryMetrics", Value::Object(peak_obj))
            .build(),
    )
}

/// `StagesResource.taskTable` (used by the stage page's DataTables).
fn task_table(st: &AppStore, key: (i32, i32), q: &Query) -> Result<Value, ApiError> {
    let total: i64 = q_first(q, "numTasks").and_then(|v| v.parse().ok()).unwrap_or(0);
    let search = q_first(q, "search[value]").filter(|s| !s.is_empty());
    let mut col = q_first(q, "columnNameToSort").unwrap_or("Index").to_string();
    if col.eq_ignore_ascii_case("Logs") {
        col = "Index".into();
    }
    let asc = q_first(q, "order[0][dir]").map(|d| d.eq_ignore_ascii_case("asc")).unwrap_or(true);
    let start: i32 = q_first(q, "start").and_then(|v| v.parse().ok()).unwrap_or(0);
    let len: i32 = q_first(q, "length").and_then(|v| v.parse().ok()).unwrap_or(20);
    let index = ui_column_index(&col);
    let (page_start, page_len) = if search.is_some() { (0, total as i32) } else { (start, len) };
    let tasks = task_list(st, key, page_start, page_len, index, asc, &[]);
    let mut filtered = total.to_string();
    let data: Vec<Value> = match search {
        Some(s) => {
            let s = s.to_lowercase();
            let hits: Vec<&TaskData> = tasks.iter().filter(|t| task_matches(t, &s)).collect();
            filtered = hits.len().to_string();
            hits.into_iter().skip(start.max(0) as usize).take(len.max(0) as usize).map(|t| t.to_json()).collect()
        }
        None => tasks.iter().map(|t| t.to_json()).collect(),
    };
    Ok(Obj::new()
        .put("aaData", Value::Array(data))
        .put("recordsTotal", total.to_string())
        .put("recordsFiltered", filtered)
        .build())
}

fn task_matches(t: &TaskData, s: &str) -> bool {
    use crate::compat::javafmt::{bytes_to_string as b, ui_format_date, ui_format_duration as d};
    let c = |x: String| x.to_lowercase().contains(s);
    if c(t.task_id.to_string())
        || c(t.index.to_string())
        || c(t.attempt.to_string())
        || c(ui_format_date(t.launch_time))
        || c(t.executor_id.clone())
        || c(t.host.clone())
        || c(t.status.clone())
        || c(t.task_locality.clone())
        || c(t.speculative.to_string())
        || c(t.error_message.clone().unwrap_or_else(|| "d".into()))
        || c(d(t.scheduler_delay))
        || c(d(t.getting_result_time))
    {
        return true;
    }
    match &t.task_metrics {
        None => false,
        Some(m) => {
            c(d(m.executor_deserialize_time))
                || c(d(m.executor_run_time))
                || c(d(m.jvm_gc_time))
                || c(d(m.result_serialization_time))
                || c(b(m.memory_bytes_spilled))
                || c(b(m.disk_bytes_spilled))
                || c(b(m.peak_execution_memory))
                || c(b(m.input_bytes_read))
                || c(m.input_records_read.to_string())
                || c(b(m.output_bytes_written))
                || c(m.output_records_written.to_string())
                || c(d(m.shuffle_fetch_wait_time))
                || c(b(m.shuffle_remote_bytes_read))
                || c(b(m.shuffle_local_bytes_read + m.shuffle_remote_bytes_read))
                || c(m.shuffle_records_read.to_string())
                || c(b(m.shuffle_bytes_written))
                || c(m.shuffle_records_written.to_string())
                || c(d(m.shuffle_write_time / 1_000_000))
        }
    }
}

/// `ApiHelper.indexName`: stage page column title -> task index.
fn ui_column_index(col: &str) -> Option<&'static str> {
    Some(match col {
        "Index" => "idx",
        "ID" => return None,
        "Attempt" => "att",
        "Status" => "sta",
        "Locality Level" => "loc",
        "Executor ID" => "exe",
        "Host" => "hst",
        "Launch Time" => "lt",
        "Duration" => "dur",
        "Scheduler Delay" => "dly",
        "Task Deserialization Time" => "des",
        "GC Time" => "gc",
        "Result Serialization Time" => "rst",
        "Getting Result Time" => "grt",
        "Peak Execution Memory" => "pem",
        "Accumulators" => "acc",
        "Input Size / Records" => "is",
        "Output Size / Records" => "os",
        "Shuffle Read Fetch Wait Time" => "srt",
        "Shuffle Read Size / Records" => "stby",
        "Shuffle Remote Reads" => "srby",
        "Shuffle Write Time" => "swt",
        "Shuffle Write Size / Records" => "sws",
        "Spill (Memory)" => "mbs",
        "Spill (Disk)" => "dbs",
        "Errors" => "err",
        "Partition ID" => "partid",
        _ => return None,
    })
}
