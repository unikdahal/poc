//! `/v2`: Ember's own API (diagnostics, cost, timelines, lakehouse lineage,
//! run diffs). Unlike `/api/v1` it has no Spark compatibility constraints,
//! so it returns compact JSON and a packed binary format for task timelines.

mod failure_events;
mod stage_evidence;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock};

use axum::body::Body;
use axum::http::{HeaderValue, Response, StatusCode, header};
use ember_core::status::store::AppStore;
use ember_diagnostics::{comet, cost, diff, plan};
use ember_ingest::provider::{HistoryProvider, LoadedApp};

use crate::access::Scope;
use regex::Regex;
use serde_json::{Value, json};

use crate::api::{Query, q_first};

pub struct V2Error(pub StatusCode, pub String);
type R = Result<Response<Body>, V2Error>;

fn nf(m: impl Into<String>) -> V2Error {
    V2Error(StatusCode::NOT_FOUND, m.into())
}
fn bad(m: impl Into<String>) -> V2Error {
    V2Error(StatusCode::BAD_REQUEST, m.into())
}

pub fn json(v: &impl serde::Serialize) -> Response<Body> {
    Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .body(Body::from(serde_json::to_vec(v).unwrap_or_default()))
        .unwrap()
}

pub fn error(e: V2Error) -> Response<Body> {
    Response::builder()
        .status(e.0)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .body(Body::from(json!({"error": e.1}).to_string()))
        .unwrap()
}

const APP_RESOURCES: [&str; 9] = ["summary", "diagnostics", "timeline", "utilization", "sql", "stages", "report", "streaming", "comet"];

/// `scope` has already let the request through (`Scope::gate`); here it
/// trims lists to the attempts the viewer may see.
pub fn handle(p: &Arc<HistoryProvider>, path: &str, q: &Query, scope: &Scope) -> Response<Body> {
    let segs: Vec<&str> = path.trim_matches('/').split('/').filter(|s| !s.is_empty()).collect();
    let r = match segs.as_slice() {
        ["status"] => status(p, scope),
        ["apps"] => apps(p, q, scope),
        ["app-days"] => app_days(p, q, scope),
        ["apps", id, rest @ ..] => {
            let (attempt, rest) = match rest.first() {
                Some(a) if !APP_RESOURCES.contains(a) => (Some(*a), &rest[1..]),
                _ => (None, rest),
            };
            app(p, id, attempt, rest, q, scope)
        }
        ["tables"] => tables(p),
        ["tables", name, "runs"] => table_runs(p, &decode(name), scope),
        ["pipelines"] => pipelines(p),
        ["pipelines", fp, "trends"] => trends(p, &decode(fp), q, scope),
        ["diff"] => run_diff(p, q),
        ["cost-profiles"] => cost_profiles(p),
        ["queries"] => queries_search(p, q, scope),
        ["failure-events"] => failure_events::scan(p, q, scope),
        ["queries", app, attempt, key] => query_detail(p, &decode(app), &decode(attempt), &decode(key), q, scope),
        ["query-runs", fp] => query_runs(p, &decode(fp), q, scope),
        _ => Err(nf(format!("no such resource: /v2{path}"))),
    };
    r.unwrap_or_else(error)
}

fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().to_string()
}

fn index(p: &HistoryProvider) -> Result<&Arc<ember_ingest::indexer::Indexer>, V2Error> {
    p.index.as_ref().ok_or_else(|| V2Error(StatusCode::SERVICE_UNAVAILABLE, "indexing is disabled (ember.index.enabled=false)".into()))
}

fn status(p: &Arc<HistoryProvider>, scope: &Scope) -> R {
    // errors can quote paths and data: for those who may see every engine
    let (failing, problems) = p.index_problems(if scope.is_admin() { 20 } else { 0 });
    let (apps, findings) = p.index.as_ref().map(|i| i.catalog.counts()).unwrap_or((0, 0));
    Ok(json(&json!({
        "version": env!("CARGO_PKG_VERSION"),
        "sparkCompat": ember_core::config::SPARK_VERSION,
        "logDirectory": p.log_dir_display(),
        "applications": p.app_count(),
        "indexedApplications": apps,
        "findings": findings,
        "indexQueue": p.queue_len(),
        "indexedThisRun": p.indexed_total.load(std::sync::atomic::Ordering::Relaxed),
        "indexFailures": p.index_failures.load(std::sync::atomic::Ordering::Relaxed),
        "indexProblemCount": failing,
        "indexProblems": problems.into_iter().map(|(app, attempt, error, failures, next)| json!({
            "appId": app, "attemptId": attempt, "error": error, "failures": failures, "nextTry": next,
        })).collect::<Vec<_>>(),
        "scanError": p.scan_error.lock().clone().filter(|_| scope.is_admin()),
        "liveTails": p.tail_count(),
        "lastScan": *p.last_scan_ms.lock(),
        "scansDone": p.scans_done.load(std::sync::atomic::Ordering::Relaxed),
        "listingFailures": p.listing_failures.load(std::sync::atomic::Ordering::Relaxed),
        "listingToRead": p.listing_total.load(std::sync::atomic::Ordering::Relaxed),
        "listingRead": p.listing_done.load(std::sync::atomic::Ordering::Relaxed),
        "listingMaxAgeMs": p.max_age_ms(),
        "rssBytes": ember_core::util::rss_bytes(),
        "indexing": p.index.is_some(),
        "warehouseEnabled": p.index.as_ref().is_some_and(|ix| ix.warehouse_enabled),
        "diskPressure": p.index.as_ref().is_some_and(|ix| ix.disk_pressure()),
        "availableBytes": p.index.as_ref().and_then(|ix| ix.available_bytes()),
        "queryIndexBytes": p.index.as_ref().map(|ix| ix.queries.disk_usage().0),
        "queryEvictions": p.index.as_ref().map(|ix| ix.queries.disk_usage().1),
        "queryCacheBytes": p.index.as_ref().map(|ix| ix.queries.cached_bytes()),
        "appCacheBytes": p.cache_bytes(),
        "dataDir": p.index.as_ref().map(|i| i.data_dir.display().to_string()),
    })))
}

/// Prometheus text exposition for `/metrics`.
pub fn metrics(p: &Arc<HistoryProvider>) -> Response<Body> {
    let (apps, findings) = p.index.as_ref().map(|i| i.catalog.counts()).unwrap_or((0, 0));
    let o = std::sync::atomic::Ordering::Relaxed;
    let (query_bytes, evicted) = p.index.as_ref().map(|ix| ix.queries.disk_usage()).unwrap_or_default();
    let disk_pressure = u8::from(p.index.as_ref().is_some_and(|ix| ix.disk_pressure()));
    let body = format!(
        "# TYPE ember_data_disk_pressure gauge\nember_data_disk_pressure {disk_pressure}\n\
# TYPE ember_query_index_bytes gauge\nember_query_index_bytes {query_bytes}\n\
# TYPE ember_query_evictions_total counter\nember_query_evictions_total {evicted}\n\
# HELP ember_applications Applications found in the log directory.\n# TYPE ember_applications gauge\nember_applications {}\n\
# HELP ember_indexed_applications Application attempts in the catalog.\n# TYPE ember_indexed_applications gauge\nember_indexed_applications {apps}\n\
# HELP ember_findings Diagnostic findings in the catalog.\n# TYPE ember_findings gauge\nember_findings {findings}\n\
# HELP ember_index_queue Attempts waiting to be indexed.\n# TYPE ember_index_queue gauge\nember_index_queue {}\n\
# HELP ember_indexed_total Attempts indexed since start.\n# TYPE ember_indexed_total counter\nember_indexed_total {}\n\
# HELP ember_listing_failures_total Log reads deferred to the next scan after I/O failure.\n# TYPE ember_listing_failures_total counter\nember_listing_failures_total {}\n\
# HELP ember_index_failures_total Indexing failures since start.\n# TYPE ember_index_failures_total counter\nember_index_failures_total {}\n\
# HELP ember_live_tails Running applications followed incrementally.\n# TYPE ember_live_tails gauge\nember_live_tails {}\n",
        p.app_count(),
        p.queue_len(),
        p.indexed_total.load(o),
        p.listing_failures.load(o),
        p.index_failures.load(o),
        p.tail_count()
    );
    Response::builder().status(200).header(header::CONTENT_TYPE, "text/plain; version=0.0.4").body(Body::from(body)).unwrap()
}

fn apps(p: &Arc<HistoryProvider>, q: &Query, scope: &Scope) -> R {
    let query = q_first(q, "q").filter(|s| !s.trim().is_empty());
    let severity = q_first(q, "severity").filter(|s| !s.is_empty());
    let limit: i64 = q_first(q, "limit").and_then(|v| v.parse().ok()).unwrap_or(500);
    // ran during [from, to) (epoch ms): started before `to`, ended (or still
    // running) at or after `from`
    let from: Option<i64> = q_first(q, "from").and_then(|v| v.parse().ok());
    let to: Option<i64> = q_first(q, "to").and_then(|v| v.parse().ok());
    let now = ember_core::util::now_ms();
    let limit = limit.max(0) as usize;
    let filtered = query.is_some() || severity.is_some();
    let mut rows = HashMap::new();
    if filtered && let Some(ix) = &p.index {
        for r in ix.catalog.search_apps(query, severity, 100_000).unwrap_or_default() {
            rows.insert((r.app_id.clone(), r.attempt_id.clone()), r);
        }
    }
    let ql = query.map(|s| s.to_ascii_lowercase());
    let mut out = vec![];
    // Never truncate before applying filters or viewer permissions.
    let listings = if !filtered && from.is_none() && to.is_none() && scope.is_admin() {
        p.recent_listings(limit)
    } else {
        p.listings()
    };
    'apps: for app in listings {
        for t in &app.attempts {
            if out.len() >= limit {
                break 'apps;
            }
            let a = &t.info;
            // the log is final but has no end event (the driver was killed):
            // known from the listing, before the indexer has seen it
            let incomplete = t.ended_without_end_event();
            let ended = if a.completed && a.end_time > 0 { a.end_time } else if incomplete { a.last_updated } else { now };
            if to.is_some_and(|to| a.start_time >= to) || from.is_some_and(|from| ended < from) {
                continue;
            }
            let attempt = a.attempt_id.as_deref().unwrap_or_default();
            let entry = if filtered {
                rows.remove(&(app.id.clone(), attempt.to_owned()))
            } else {
                p.index.as_ref().and_then(|ix| ix.catalog.app(&app.id, attempt))
            };
            let row = entry.as_ref();
            if !scope.can_view_listed(&app.id, attempt, row.and_then(|r| r.view_acls.as_deref()), &a.spark_user) {
                continue;
            }
            let matches_text = ql.as_ref().is_none_or(|s| {
                app.name.to_ascii_lowercase().contains(s) || app.id.to_ascii_lowercase().contains(s) || a.spark_user.to_ascii_lowercase().contains(s)
            });
            if filtered && row.is_none() && !(severity.is_none() && matches_text) {
                continue;
            }
            out.push(json!({
                "id": app.id,
                "attemptId": a.attempt_id,
                "name": app.name,
                "user": a.spark_user,
                "startTime": a.start_time,
                "endTime": a.end_time,
                "lastUpdated": a.last_updated,
                // a running app's duration grows with the clock; one that
                // ended abruptly stopped at its last update
                "duration": if a.completed {
                    a.duration
                } else if incomplete {
                    (a.last_updated - a.start_time).max(0)
                } else {
                    now - a.start_time
                },
                "completed": a.completed,
                "incomplete": incomplete,
                "sparkVersion": a.app_spark_version,
                "indexed": row.is_some(),
                "status": row.map(|r| r.status.clone()).unwrap_or_else(|| {
                    if a.completed {
                        "COMPLETED".into()
                    } else if incomplete {
                        "INCOMPLETE".into()
                    } else {
                        "RUNNING".into()
                    }
                }),
                "costUsd": row.map(|r| r.estimated_cost_usd),
                "coreHours": row.map(|r| r.core_hours),
                "idleFraction": row.map(|r| r.idle_fraction),
                "severity": row.map(|r| r.severity_max.clone()),
                "findings": row.map(|r| r.findings_count),
                "tasks": row.map(|r| r.total_tasks),
                "failedTasks": row.map(|r| r.failed_tasks),
                "inputBytes": row.map(|r| r.total_input_bytes),
                "shuffleBytes": row.map(|r| r.total_shuffle_bytes),
                "spillBytes": row.map(|r| r.total_spill_bytes),
                "fingerprint": row.map(|r| r.fingerprint.clone()),
                "tags": row.and_then(|r| serde_json::from_str::<Value>(&r.tags_json).ok()),
            }));
        }
    }
    Ok(json(&Value::Array(out)))
}

/// Days on which listed attempts the viewer may see started, for the runs
/// page's calendar: local midnights (by `tzOffsetMin`, as JavaScript's
/// `getTimezoneOffset`) in epoch ms, with counts.
fn app_days(p: &Arc<HistoryProvider>, q: &Query, scope: &Scope) -> R {
    let offset_ms: i64 = q_first(q, "tzOffsetMin").and_then(|v| v.parse::<i64>().ok()).unwrap_or(0) * 60_000;
    let acls = if scope.is_admin() {
        None
    } else {
        Some(p.index.as_ref().and_then(|ix| ix.catalog.view_acls().ok()).unwrap_or_default())
    };
    let mut days: BTreeMap<i64, u64> = Default::default();
    p.visit_listings(|app| {
        for t in &app.attempts {
            let a = &t.info;
            if a.start_time <= 0 {
                continue;
            }
            if let Some(acls) = &acls {
                let att = a.attempt_id.clone().unwrap_or_default();
                let acl = acls.get(&(app.id.clone(), att.clone())).map(String::as_str);
                if !scope.can_view_listed(&app.id, &att, acl, &a.spark_user) {
                    continue;
                }
            }
            let local = a.start_time - offset_ms;
            let day = local - local.rem_euclid(86_400_000) + offset_ms;
            *days.entry(day).or_default() += 1;
        }
    });
    Ok(json(&Value::Array(days.into_iter().map(|(day, runs)| json!({"day": day, "runs": runs})).collect())))
}

fn load(p: &Arc<HistoryProvider>, id: &str, attempt: Option<&str>) -> Result<Arc<LoadedApp>, V2Error> {
    let info = p.app_info(id).ok_or_else(|| nf(format!("no such app: {id}")))?;
    let att = match attempt {
        Some(a) => Some(a.to_string()),
        None => info.attempts.first().and_then(|a| a.attempt_id.clone()),
    };
    p.get_app(id, att.as_deref()).ok_or_else(|| nf(format!("unknown app {id}, attempt {}", att.unwrap_or_default())))
}

fn app(p: &Arc<HistoryProvider>, id: &str, attempt: Option<&str>, rest: &[&str], q: &Query, scope: &Scope) -> R {
    let ui = load(p, id, attempt)?;
    let st: &AppStore = &ui.store;
    let completed = ui.attempt.info.completed;
    let mut resp = match rest {
        ["summary"] | [] => summary(p, &ui),
        ["diagnostics"] | ["report"] => diagnostics(p, &ui, scope, q_first(q, "previous") != Some("false")),
        // Structured Streaming runs, newest first, with their retained progress
        ["streaming"] => {
            let mut runs: Vec<&ember_core::status::streaming::StreamingQuery> = st.streaming.values().collect();
            runs.sort_by_key(|q| std::cmp::Reverse(q.start_ms));
            Ok(json(&json!({"queries": runs})))
        }
        ["comet"] => Ok(json(&serde_json::to_value(comet::analyze(st)).unwrap_or(Value::Null))),
        ["timeline", "tasks"] => Ok(timeline(st, q)),
        ["utilization"] => {
            let bucket = match q_first(q, "bucket").unwrap_or("auto") {
                "1s" => 1_000,
                "5s" => 5_000,
                "30s" => 30_000,
                "1m" => 60_000,
                _ => {
                    let (s, e) = cost::app_window(st);
                    ((e - s) / 600).max(1_000)
                }
            };
            Ok(json(&json!({
                "bucketMs": bucket,
                "summary": cost::utilization(st),
                "series": cost::utilization_series(st, bucket),
            })))
        }
        ["sql"] => app_sql_slot(st, q),
        ["sql", eid, "stages"] => stage_evidence::report(st, eid.parse().map_err(|_| bad("execution id must be a number"))?),
        ["sql", eid, "graph"] => sql_graph(st, eid.parse().map_err(|_| bad("execution id must be a number"))?),
        ["stages", sid, att, "skew"] => {
            let key = (sid.parse().map_err(|_| bad("stage id"))?, att.parse().map_err(|_| bad("attempt"))?);
            if q_first(q, "compact") == Some("1") { return stage_evidence::compact(st, key); }
            Ok(json(&stage_distribution(st, key)))
        }
        _ => Err(nf("no such app resource")),
    }?;
    if completed {
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("private, max-age=300"));
    }
    Ok(resp)
}

fn summary(p: &Arc<HistoryProvider>, ui: &LoadedApp) -> R {
    let st = &ui.store;
    let row = p.index.as_ref().and_then(|i| i.catalog.app(&ui.app_id, &ui.attempt.info.attempt_id.clone().unwrap_or_default()));
    let (s, e) = cost::app_window(st);
    Ok(json(&json!({
        "id": ui.app_id,
        "name": ui.app_name,
        "attempt": ui.attempt.info,
        "incomplete": ui.attempt.ended_without_end_event(),
        "source": ui.source,
        "loadMillis": ui.replay_millis,
        "window": {"start": s, "end": e},
        "counts": {
            "jobs": st.jobs.len(),
            "stages": st.stages.len(),
            "tasksRetained": st.tasks.len(),
            "executors": st.executors.len(),
            "streamingQueries": st.streaming.len(),
            "sqlExecutions": st.sql_executions.len(),
        },
        "catalog": row,
        "sparkProperties": st.environment.as_ref().map(|e| e.spark_properties.len()),
        "comet": comet::is_comet_app(st),
    })))
}

/// The diagnosis is computed once per loaded store (a running app's store is
/// replaced when its log changes) and kept with it.
fn diagnostics(p: &Arc<HistoryProvider>, ui: &LoadedApp, scope: &Scope, previous: bool) -> R {
    let ix = index(p)?;
    let report = ui.report.get_or_init(|| diagnose(ix, ui));
    if !previous {
        return Ok(json(report));
    }
    // Legacy clients can request a second application replay. Keep its
    // result separate and apply the previous run's ACL per viewer.
    let mut v = report.clone();
    v["previousRun"] = ui.previous_run.get_or_init(|| previous_run(p, ix, ui)).clone();
    if let Some(prev) = v.get_mut("previousRun").and_then(Value::as_object_mut) {
        let acls = prev.remove("_acls").and_then(|a| a.as_str().and_then(ember_core::acl::AppAcls::from_json));
        let id = prev.get("appId").and_then(Value::as_str).unwrap_or_default().to_string();
        let attempt = prev.get("attemptId").and_then(Value::as_str).filter(|a| !a.is_empty()).map(String::from);
        if !scope.can_view_data(&id, attempt.as_deref(), acls.as_ref()) {
            v["previousRun"] = Value::Null;
        }
    }
    Ok(json(&v))
}

fn previous_run(p: &Arc<HistoryProvider>, ix: &ember_ingest::indexer::Indexer, ui: &LoadedApp) -> Value {
    // config changes against the previous run of the same pipeline, if indexed
    let mut previous = Value::Null;
    let fp = ember_store::catalog::pipeline_fingerprint(&ui.app_name);
    if let Ok(runs) = ix.catalog.pipeline_runs(&fp, 0)
        && let Some(prev) = runs.iter().rev().find(|r| r.start_time_ms < ui.attempt.info.start_time) {
            let att = (!prev.attempt_id.is_empty()).then_some(prev.attempt_id.as_str());
            // loaded without entering the UI cache: viewing one run must not
            // evict others
            if let Some(base) = p.store_for_diff(&prev.app_id, att) {
                let d = diff::diff(&base, &ui.store, &ix.profile_for(&ember_ingest::indexer::tags_of(&ui.store)), &p.conf.redactor());
                // `_acls`: who may see that run, from its catalog row, kept
                // with the cached report and removed before it is served
                previous = json!({"appId": prev.app_id, "attemptId": prev.attempt_id, "configChanges": d.config_diff, "metricDeltas": d.metric_deltas,
                                  "_acls": prev.view_acls});
            }
        }
    previous
}

fn diagnose(ix: &ember_ingest::indexer::Indexer, ui: &LoadedApp) -> Value {
    let report = ix.analyze(&ui.store);
    json!({
        "appId": ui.app_id,
        "attemptId": ui.attempt.info.attempt_id,
        "findings": report.findings,
        "cost": report.cost,
        "utilization": report.utilization,
        "totals": report.totals,
        "tables": report.tables.iter().map(|(k, v)| json!({"executionId": k, "read": v.read, "written": v.written})).collect::<Vec<_>>(),
        "previousRun": null,
        "notes": [
            "Recommendations are starting points derived from the event log; the log shows symptoms, not their cause.",
            "GC time is reported as a measurement only.",
        ],
    })
}

/// Packed task timeline for the WebGL renderer.
///
/// Layout (little-endian): `"EMB2"`, u32 header length H, H bytes of JSON
/// header (space-padded to a multiple of 8), then N × f64 task id, N × f64
/// start (ms after `t0`), N × f32 duration (ms), N × i32 executor lane,
/// N × i32 stage index, N × i32 status index. Starts are f64 because an
/// engine that runs for days needs more than f32's 24 bits (16.7 M ms,
/// 4.6 hours) to place tasks to the millisecond.
fn timeline(st: &AppStore, q: &Query) -> Response<Body> {
    let stage: Option<i32> = q_first(q, "stage").and_then(|s| s.parse().ok());
    let attempt: Option<i32> = q_first(q, "attempt").and_then(|s| s.parse().ok());
    let mut tasks: Vec<_> = match (stage, attempt) {
        (Some(s), Some(a)) => st.tasks_of_stage((s, a)),
        _ => st.tasks.values()
            .filter(|t| stage.is_none_or(|s| s == t.stage_id) && attempt.is_none_or(|a| a == t.stage_attempt_id))
            .collect(),
    };
    tasks.sort_unstable_by_key(|t| (t.launch_time, t.task_id));
    let (start, end) = cost::app_window(st);
    let t0 = tasks.first().map(|t| t.launch_time.min(start)).unwrap_or(start);
    let mut execs: Vec<String> = st.executors.keys().cloned().collect();
    execs.sort_by(|a, b| match (a.parse::<i64>(), b.parse::<i64>()) {
        (Ok(x), Ok(y)) => x.cmp(&y),
        _ => a.cmp(b),
    });
    let lane: HashMap<&str, i32> = execs.iter().enumerate().map(|(i, e)| (e.as_str(), i as i32)).collect();
    let stages: Vec<(i32, i32)> = st.stages.keys().copied().collect();
    let stage_idx: HashMap<(i32, i32), i32> = stages.iter().enumerate().map(|(i, k)| (*k, i as i32)).collect();
    let statuses = ["SUCCESS", "FAILED", "KILLED", "RUNNING"];
    let n = tasks.len();
    let header = json!({
        "n": n,
        "t0": t0,
        "appStart": start,
        "appEnd": end,
        "executors": execs.iter().map(|e| json!({"id": e, "cores": st.executors.get(e).map(|x| x.total_cores), "host": st.executors.get(e).map(|x| x.host_port.clone())})).collect::<Vec<_>>(),
        "stages": stages.iter().map(|k| json!({"stageId": k.0, "attemptId": k.1, "name": st.stages.get(k).map(|s| s.info.name.clone())})).collect::<Vec<_>>(),
        "statuses": statuses,
        "columns": ["taskId:f64", "start:f64", "duration:f32", "lane:i32", "stage:i32", "status:i32"],
    })
    .to_string();
    let mut h = header.into_bytes();
    while !(8 + h.len()).is_multiple_of(8) {
        h.push(b' ');
    }
    // Write the six columns directly into the final 32-byte-per-task
    // payload. No second copy of the timeline or growth on the last column.
    let offset = 8 + h.len();
    let mut out = Vec::with_capacity(offset + n * 32);
    out.extend_from_slice(b"EMB2");
    out.extend_from_slice(&(h.len() as u32).to_le_bytes());
    out.extend_from_slice(&h);
    out.resize(offset + n * 32, 0);
    let data = &mut out[offset..];
    for (i, t) in tasks.into_iter().enumerate() {
        let d = if t.status == "RUNNING" { end.max(start) - t.launch_time } else { t.duration };
        let executor = lane.get(t.executor_id.as_str()).copied().unwrap_or(-1);
        let stage = stage_idx.get(&(t.stage_id, t.stage_attempt_id)).copied().unwrap_or(-1);
        let status = statuses.iter().position(|s| *s == t.status).unwrap_or(3) as i32;
        data[8 * i..][..8].copy_from_slice(&(t.task_id as f64).to_le_bytes());
        data[8 * n + 8 * i..][..8].copy_from_slice(&((t.launch_time - t0) as f64).to_le_bytes());
        data[16 * n + 4 * i..][..4].copy_from_slice(&(d.max(0) as f32).to_le_bytes());
        data[20 * n + 4 * i..][..4].copy_from_slice(&executor.to_le_bytes());
        data[24 * n + 4 * i..][..4].copy_from_slice(&stage.to_le_bytes());
        data[28 * n + 4 * i..][..4].copy_from_slice(&status.to_le_bytes());
    }
    Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, "application/vnd.ember.timeline")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(out))
        .unwrap()
}

static STAGE_REF: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"stage (\d+)\.(\d+)").unwrap());

/// Plan graph with per-node heat (time, spill, shuffle, rows) for the DAG heatmap.
/// `GET /v2/apps/{id}[/{attempt}]/sql?from=&to=&status=&q=&sort=&limit=`
///
/// Time-slot-bounded SQL execution list for long-running engines (strictly <= 24h
/// between `from` and `to`) returning compact metadata without `planDescription`
/// so live polling stays tiny even on engines with tens of thousands of queries.
fn app_sql_slot(st: &AppStore, q: &Query) -> R {
    let now = ember_core::util::now_ms();
    let max_sub = st.sql_executions.values().map(|e| e.submission_time).max().unwrap_or(0);
    let is_running = st.app_info.as_ref().and_then(|i| i.attempts.first()).map(|a| !a.completed).unwrap_or(false);
    let anchor = if is_running { now } else if max_sub > 0 { max_sub + 1000 } else { now };

    let to = q_i64(q, "to")?.unwrap_or(anchor);
    let from = q_i64(q, "from")?.unwrap_or(to - 6 * 3_600_000);
    if to <= from {
        return Err(bad("'to' must be after 'from'"));
    }
    if to - from > ember_search::MAX_RANGE_MS {
        return Err(bad("Time slot cannot exceed 24 hours."));
    }

    let status_filter = q_first(q, "status").unwrap_or("all");
    let needle = q_text(q, "q").map(|s| s.to_ascii_lowercase());
    let sort = q_first(q, "sort").unwrap_or("live");
    let limit = q_first(q, "limit")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(500)
        .clamp(1, 2000);

    let mut in_slot = 0usize;
    let mut running_count = 0usize;
    let mut failed_count = 0usize;
    let mut slow_count = 0usize;
    let mut slot_durs: Vec<i64> = Vec::new();
    // Sort lightweight keys, materializing descriptions and JSON
    // only for the requested rows.
    let mut rows = Vec::new();
    let mut matched = 0;
    let compare = |a: &(bool, i64, i64, usize), b: &(bool, i64, i64, usize)| match sort {
        "duration" => b.2.cmp(&a.2).then_with(|| b.1.cmp(&a.1)),
        "oldest" => a.1.cmp(&b.1),
        _ => b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)),
    };

    for e in st.sql_executions.values() {
        let status = e.execution_status();
        let is_run = status == "RUNNING";
        if !is_run && e.submission_time > 0 && (e.submission_time < from || e.submission_time > to) {
            continue;
        }
        in_slot += 1;

        let end = e.completion_time.unwrap_or(if is_run { now } else { e.submission_time });
        let dur = (end - e.submission_time).max(0);
        let failed_jobs = e.jobs.entries.iter().filter(|(_, s)| matches!(s, ember_core::status::model::JobStatus::Failed)).count();
        let is_fail = status == "FAILED" || failed_jobs > 0;

        if is_run {
            running_count += 1;
        }
        if is_fail {
            failed_count += 1;
        }
        if dur >= 10_000 {
            slow_count += 1;
        }
        slot_durs.push(dur);

        match status_filter {
            "running" if !is_run => continue,
            "failed" if !is_fail => continue,
            "slow" if dur < 10_000 => continue,
            _ => {}
        }

        let desc_raw = e.description.as_deref().unwrap_or("");
        if let Some(ref n) = needle {
            let id_match = e.execution_id.to_string().contains(n);
            let desc_match = desc_raw.to_ascii_lowercase().contains(n);
            if !id_match && !desc_match {
                continue;
            }
        }

        matched += 1;
        rows.push((is_run, e.execution_id, dur, failed_jobs));
        if rows.len() == 2 * limit {
            rows.select_nth_unstable_by(limit, compare);
            rows.truncate(limit);
        }
    }

    let n = slot_durs.len();
    let p50 = (n > 0).then(|| *slot_durs.select_nth_unstable(n / 2).1);
    let p95 = (n > 0).then(|| *slot_durs.select_nth_unstable(n * 95 / 100).1);
    rows.sort_unstable_by(compare);
    let truncated = matched > limit;
    let items: Vec<Value> = rows.into_iter().take(limit).map(|(_, id, dur, failed_jobs)| {
        let e = &st.sql_executions[&id];
        let desc = e.description.as_deref().unwrap_or_default();
        let desc = if desc.len() > 512 {
            format!("{}…", &desc[..desc.floor_char_boundary(512)])
        } else {
            desc.to_owned()
        };
        let running_jobs = e.jobs.entries.iter().filter(|(_, s)| matches!(s, ember_core::status::model::JobStatus::Running)).count();
        json!({
            "id": id,
            "status": e.execution_status(),
            "description": desc,
            "submissionTime": e.submission_time,
            "duration": dur,
            "runningJobs": running_jobs,
            "failedJobs": failed_jobs,
            "totalJobs": e.jobs.entries.len(),
        })
    }).collect();

    Ok(json(&json!({
        "from": from,
        "to": to,
        "anchorMs": anchor,
        "totalExecutions": st.sql_executions.len(),
        "inSlot": in_slot,
        "matched": matched,
        "truncated": truncated,
        "counts": {
            "running": running_count,
            "failed": failed_count,
            "slow": slow_count,
        },
        "p50Ms": p50,
        "p95Ms": p95,
        "rows": items,
    })))
}

fn sql_graph(st: &AppStore, eid: i64) -> R {
    Ok(json(&sql_graph_value(st, eid)?))
}

fn sql_graph_value(st: &AppStore, eid: i64) -> Result<Value, V2Error> {
    let exec = st.sql_executions.get(&eid).ok_or_else(|| nf(format!("unknown sql execution {eid}")))?;
    let g = st.sql_graphs.get(&eid).ok_or_else(|| nf("no plan graph for this execution"))?;
    let v = plan::PlanView::new(exec, g);
    let strings = exec.metric_values.as_ref();
    let totals = exec.metric_totals.as_ref();
    let node_json = |n: &ember_core::status::sql::PlanNode, cluster: Option<i64>| {
        let mut time_ms = None;
        let mut spill = None;
        let mut shuffle = None;
        let mut rows = None;
        let mut stages: Vec<String> = vec![];
        let mut seen = std::collections::HashSet::new();
        let metrics: Vec<Value> = n.metrics.iter().filter(|m| seen.insert(m.accumulator_id))
            .map(|m| {
                let total = totals.and_then(|values| values.get(&m.accumulator_id)).copied();
                if let Some(t) = total.filter(|v| *v >= 0) {
                    let name = m.name.trim().to_ascii_lowercase();
                    match m.metric_type.as_str() {
                        "timing" => *time_ms.get_or_insert(0f64) += t as f64,
                        "nsTiming" => *time_ms.get_or_insert(0f64) += t as f64 / 1e6,
                        // Exchange "data size" is logical size and can also be a
                        // broadcast. Only actual writes constitute shuffle traffic.
                        "size" | "sum" if name == "shuffle bytes written" => shuffle = Some(t),
                        "size" | "sum" if matches!(name.as_str(), "spill size" | "disk bytes spilled" | "spill bytes" | "bytes spilled") => spill = Some(t),
                        "sum" if name == "number of output rows" => rows = Some(t),
                        _ => {}
                    }
                }
                if let Some(s) = strings.and_then(|values| values.get(&m.accumulator_id)) {
                    for c in STAGE_REF.captures_iter(s) {
                        let k = format!("{}.{}", &c[1], &c[2]);
                        if !stages.contains(&k) {
                            stages.push(k);
                        }
                    }
                }
                json!({"id": m.accumulator_id, "name": m.name, "type": m.metric_type, "value": strings.and_then(|values| values.get(&m.accumulator_id)), "total": total})
            })
            .collect();
        let tables = if plan::is_scan(&n.name) { plan::scan_table(n) } else { plan::write_table(n) };
        json!({
            "id": n.id,
            "name": n.name,
            "desc": n.desc,
            "cluster": cluster,
            "isCluster": n.cluster.is_some(),
            "metrics": metrics,
            "heat": {"timeMs": time_ms.unwrap_or_default(), "spillBytes": spill.unwrap_or_default(),
                "shuffleBytes": shuffle.unwrap_or_default(), "rows": rows.unwrap_or_default()},
            "measured": {"timeMs": time_ms.is_some(), "spillBytes": spill.is_some(),
                "shuffleBytes": shuffle.is_some(), "rows": rows.is_some()},
            "stages": stages,
            "table": tables,
        })
    };
    let mut nodes = vec![];
    for n in &g.nodes {
        nodes.push(node_json(n, None));
        if let Some(children) = &n.cluster {
            for c in children {
                nodes.push(node_json(c, Some(n.id)));
            }
        }
    }
    let tables = plan::execution_tables(&v);
    let mut result = json!({
        "executionId": eid,
        "description": exec.description,
        "submissionTime": exec.submission_time,
        "completionTime": exec.completion_time,
        "jobs": exec.jobs.entries.iter().map(|(j, _)| j).collect::<Vec<_>>(),
        "edges": g.edges.iter().map(|(f, t)| json!({"from": f, "to": t})).collect::<Vec<_>>(),
        "tablesRead": tables.read,
        "tablesWritten": tables.written,
        "joins": plan::join_strategies(&v),
    });
    result["nodes"] = Value::Array(nodes);
    Ok(result)
}

/// Per-task distribution of one stage (duration, shuffle read) for the skew view.
fn stage_distribution(st: &AppStore, key: (i32, i32)) -> Value {
    let mut v = json!({"stageId": key.0, "attemptId": key.1});
    v["tasks"] = Value::Array(st.stage_tasks.get(&key).into_iter().flatten()
        .filter_map(|id| st.tasks.get(id)).filter(|t| t.status == "SUCCESS").map(stage_task).collect());
    v
}

fn stage_task(t: &ember_core::status::model::TaskDataWrapper) -> Value {
    let m = t.api_metrics();
    json!({
        "taskId": t.task_id, "index": t.index, "executorId": t.executor_id, "durationMs": t.duration,
        "shuffleReadBytes": m.map(|m| m.shuffle_remote_bytes_read.saturating_add(m.shuffle_local_bytes_read)),
        "inputBytes": m.map(|m| m.input_bytes_read),
        "spillBytes": m.map(|m| m.disk_bytes_spilled),
        "gcMs": m.map(|m| m.jvm_gc_time),
    })
}

fn tables(p: &Arc<HistoryProvider>) -> R {
    let ix = index(p)?;
    let t = ix.catalog.tables().map_err(|e| V2Error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(json(&Value::Array(t.into_iter().map(|(n, r, w)| json!({"table": n, "readRuns": r, "writeRuns": w})).collect())))
}

fn table_runs(p: &Arc<HistoryProvider>, name: &str, scope: &Scope) -> R {
    let ix = index(p)?;
    let runs = ix.catalog.table_runs(name).map_err(|e| V2Error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let mut by_app: BTreeMap<(i64, String, String), (Value, Vec<Value>)> = BTreeMap::new();
    for (row, mode, exec) in runs {
        if !scope.can_view_row(&row.app_id, &row.attempt_id, row.view_acls.as_deref()) {
            continue;
        }
        let k = (-row.start_time_ms, row.app_id.clone(), row.attempt_id.clone());
        let e = by_app.entry(k).or_insert_with(|| {
            (
                json!({"appId": row.app_id, "attemptId": row.attempt_id, "name": row.app_name, "startTime": row.start_time_ms,
                       "durationMs": row.duration_ms, "status": row.status, "costUsd": row.estimated_cost_usd, "severity": row.severity_max}),
                vec![],
            )
        });
        e.1.push(json!({"mode": mode, "executionId": exec}));
    }
    let out: Vec<Value> = by_app
        .into_values()
        .map(|(mut a, uses)| {
            a["uses"] = Value::Array(uses);
            a
        })
        .collect();
    Ok(json(&json!({"table": name, "runs": out})))
}

fn pipelines(p: &Arc<HistoryProvider>) -> R {
    let ix = index(p)?;
    let rows = ix.catalog.pipelines().map_err(|e| V2Error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(json(&Value::Array(
        rows.into_iter().map(|(fp, n, cost, last)| json!({"fingerprint": fp, "runs": n, "totalCostUsd": cost, "lastRun": last})).collect(),
    )))
}

fn trends(p: &Arc<HistoryProvider>, fp: &str, q: &Query, scope: &Scope) -> R {
    let ix = index(p)?;
    let days: i64 = q_first(q, "days").and_then(|d| d.parse().ok()).unwrap_or(30);
    let since = if days <= 0 { 0 } else { ember_core::util::now_ms() - days * 86_400_000 };
    let mut runs = ix.catalog.pipeline_runs(fp, since).map_err(|e| V2Error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    runs.retain(|r| scope.can_view_row(&r.app_id, &r.attempt_id, r.view_acls.as_deref()));
    Ok(json(&json!({
        "fingerprint": fp,
        "days": days,
        "runs": runs.iter().map(|r| json!({
            "appId": r.app_id, "attemptId": r.attempt_id, "name": r.app_name, "startTime": r.start_time_ms,
            "durationMs": r.duration_ms, "costUsd": r.estimated_cost_usd, "inputBytes": r.total_input_bytes,
            "shuffleBytes": r.total_shuffle_bytes, "spillBytes": r.total_spill_bytes, "failedTasks": r.failed_tasks,
            "severity": r.severity_max, "status": r.status,
        })).collect::<Vec<_>>(),
    })))
}

fn parse_ref(s: &str) -> (String, Option<String>) {
    match s.split_once('/') {
        Some((a, b)) if !b.is_empty() => (a.to_string(), Some(b.to_string())),
        _ => (s.to_string(), None),
    }
}

fn run_diff(p: &Arc<HistoryProvider>, q: &Query) -> R {
    let (b, t) = (q_first(q, "base").ok_or_else(|| bad("base is required"))?, q_first(q, "target").ok_or_else(|| bad("target is required"))?);
    let (bid, batt) = parse_ref(b);
    let (tid, tatt) = parse_ref(t);
    let base = load(p, &bid, batt.as_deref())?;
    let target = load(p, &tid, tatt.as_deref())?;
    let profile = p.index.as_ref().map(|i| i.profile_for(&serde_json::Map::new())).unwrap_or_default();
    let d = diff::diff(&base.store, &target.store, &profile, &p.conf.redactor());
    Ok(json(&json!({
        "base": {"appId": base.app_id, "attemptId": base.attempt.info.attempt_id, "name": base.app_name, "startTime": base.attempt.info.start_time},
        "target": {"appId": target.app_id, "attemptId": target.attempt.info.attempt_id, "name": target.app_name, "startTime": target.attempt.info.start_time},
        "diff": d,
    })))
}

fn cost_profiles(p: &Arc<HistoryProvider>) -> R {
    let ix = index(p)?;
    let rows = ix.catalog.cost_profiles().map_err(|e| V2Error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(json(&json!({"default": ix.profile_for(&serde_json::Map::new()), "profiles": rows})))
}

// ------------------------------------------------------------- statements

fn q_i64(q: &Query, k: &str) -> Result<Option<i64>, V2Error> {
    match q_first(q, k).filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(v) => v.parse().map(Some).map_err(|_| bad(format!("{k} must be a number (milliseconds)"))),
    }
}

fn q_text(q: &Query, k: &str) -> Option<String> {
    q_first(q, k).map(str::trim).filter(|s| !s.is_empty()).map(String::from)
}

fn search_window(q: &Query) -> Result<(i64, i64), V2Error> {
    let now = ember_core::util::now_ms();
    let to = q_i64(q, "to")?.unwrap_or(now);
    let from = q_i64(q, "from")?.unwrap_or(to.saturating_sub(ember_search::MAX_RANGE_MS));
    if to <= from {
        return Err(bad("'to' must be after 'from'"));
    }
    if to.saturating_sub(from) > ember_search::MAX_RANGE_MS {
        return Err(bad("A search covers at most 24 hours. Pick one day, or a window inside it."));
    }
    Ok((from, to))
}

/// `GET /v2/queries?from=&to=&q=&user=&state=&app=&minDurationMs=&fp=&sort=&limit=&binMs=`
///
/// SQL statements submitted in `[from, to)` (epoch milliseconds, at most
/// 24 hours apart). Without `from`/`to`, the last 24 hours.
/// `failures=1` returns grouped failures instead of hits. `reason` (exact group)
/// and `error` (substring) also work on the regular history for drill-down.
fn queries_search(p: &Arc<HistoryProvider>, q: &Query, scope: &Scope) -> R {
    let ix = index(p)?;
    let (from, to) = search_window(q)?;
    let recovered = q_first(q, "recovered") == Some("1");
    if recovered && (q_first(q, "failures") == Some("1") || q_text(q, "error").is_some() || q_text(q, "reason").is_some()) {
        return Err(bad("Recovered statements cannot be combined with failure filters."));
    }
    let limit = match q_first(q, "limit").filter(|s| !s.is_empty()) {
        None => None,
        Some(v) => Some(v.parse::<usize>().map_err(|_| bad("limit must be a whole number"))?),
    };
    let search = ember_search::Search {
        from,
        to,
        text: q_text(q, "q"),
        user: q_text(q, "user"),
        state: q_text(q, "state"),
        failures: q_first(q, "failures") == Some("1"),
        recovered,
        reason: q_text(q, "reason"),
        error: q_text(q, "error"),
        app: q_text(q, "app"),
        min_duration_ms: q_i64(q, "minDurationMs")?.filter(|v| *v > 0),
        fingerprint: q_text(q, "fp"),
        sort: q_text(q, "sort"),
        limit,
        bin_ms: q_i64(q, "binMs")?,
    };
    let r = ix.queries.search_visible(&search, &|app, attempt, acls| scope.can_view_data(app, attempt, acls)).map_err(|e| V2Error(StatusCode::INTERNAL_SERVER_ERROR, format!("search failed: {e}")))?;
    Ok(json(&r))
}

/// `GET /v2/queries/{app}/{attempt|_}/{key}[?plan=false]`: one statement
/// with its full SQL and, when the engine's log is still there, the plan of
/// its longest SQL execution (skipped with `plan=false`: loading a plan can
/// mean replaying the engine's log).
fn query_detail(p: &Arc<HistoryProvider>, app: &str, attempt: &str, key: &str, q: &Query, scope: &Scope) -> R {
    let mode = q_first(q, "plan");
    let selected = q_first(q, "execution").map(|s| s.parse::<i64>().map_err(|_| bad("Invalid SQL execution ID"))).transpose()?;
    let ix = index(p)?;
    let attempt = (attempt != "_").then_some(attempt);
    let (row, sql) = ix
        .queries
        .get(app, attempt, key)
        .map_err(|e| V2Error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .ok_or_else(|| nf(format!("no statement {key} on engine {app}")))?;
    // decided on the statement found, with the ACLs stored beside it: its
    // engine's log may be gone, and then nothing else knows who may see it
    if !scope.can_view_data(&row.app_id, row.attempt_id.as_deref(), row.acls.as_deref()) {
        return Err(V2Error(StatusCode::FORBIDDEN, format!("user \"{}\" is not authorized", scope.viewer.user.as_deref().unwrap_or(""))));
    }
    let mut v = serde_json::to_value(&row).unwrap_or(Value::Null);
    v["sql"] = Value::String(sql);
    let (mut plan, mut note) = (Value::Null, Value::Null);
    let with_plan = mode != Some("false");
    if selected.is_none() && mode == Some("summary") && let Some(profile) = row.profile.as_deref()
        && let Ok(summary) = serde_json::from_str::<Value>(profile) {
        v["comet"] = summary;
        v["plan"] = Value::Null;
        v["planNote"] = Value::Null;
        return Ok(json(&v));
    }
    match with_plan.then(|| p.get_app(app, attempt)).flatten() {
        Some(ui) => {
            let st = &ui.store;
            let available: Vec<_> = row.execution_ids.iter().copied()
                .filter(|id| st.sql_graphs.contains_key(id) && st.sql_executions.contains_key(id)).collect();
            if selected.is_some_and(|id| !available.contains(&id)) {
                return Err(nf("That execution has no retained plan for this statement."));
            }
            v["planIds"] = json!(available);
            if let Some(eid) = selected.or_else(|| comet::profiled_execution(st, &available)) {
                v["comet"] = comet::statement_summary(st, eid);
                // Comparison needs operator aggregates, never the full DAG.
                if mode != Some("summary") {
                    plan = sql_graph_value(st, eid)?;
                }
            } else {
                note = json!("No query plan was recorded for this statement.");
            }
        }
        None if with_plan => note = json!("The engine's event log is no longer in the log directory, so its plan is not available. The statement itself is kept for the query-history retention period."),
        None => {}
    }
    v["plan"] = plan;
    v["planNote"] = note;
    Ok(json(&v))
}

/// `GET /v2/query-runs/{fingerprint}?around=&limit=`: runs of the same query
/// nearest in time to `around`, oldest first.
fn query_runs(p: &Arc<HistoryProvider>, fp: &str, q: &Query, scope: &Scope) -> R {
    let ix = index(p)?;
    let around = q_i64(q, "around")?.unwrap_or_else(ember_core::util::now_ms);
    let limit = q_first(q, "limit").and_then(|s| s.parse().ok()).unwrap_or(60usize).clamp(1, 500);
    let runs = ix.queries.runs_visible(fp, around, limit, &|app, attempt, acl| scope.can_view_data(app, attempt, acl))
        .map_err(|e| V2Error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(json(&json!({ "fingerprint": fp, "runs": runs })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ember_core::status::listener::AppStatusListener;

    fn replay_fixture(name: &str) -> AppStore {
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures");
        let mut listener = AppStatusListener::new(Default::default(), Some(0));
        for line in std::fs::read_to_string(format!("{root}/{name}")).unwrap().lines() {
            listener.on_event(&ember_core::events::parse_event(line).unwrap());
        }
        listener.finish()
    }

    #[tokio::test]
    async fn timeline_columns_match_ordered_stage_tasks() {
        let store = replay_fixture("app-fixture-skew");
        let params = vec![("stage".into(), "0".into()), ("attempt".into(), "0".into())];
        let buf = axum::body::to_bytes(timeline(&store, &params).into_body(), usize::MAX).await.unwrap();
        assert_eq!(&buf[..4], b"EMB2");
        let offset = 8 + u32::from_le_bytes(buf[4..8].try_into().unwrap()) as usize;
        assert_eq!(offset % 8, 0);
        let header: Value = serde_json::from_slice(&buf[8..offset]).unwrap();
        let mut tasks = store.tasks_of_stage((0, 0));
        tasks.sort_by_key(|t| (t.launch_time, t.task_id));
        let n = tasks.len();
        assert!(n > 1);
        assert_eq!(header["n"], n);
        assert_eq!(buf.len(), offset + 32 * n);
        let data = &buf[offset..];
        let f64_at = |i: usize| f64::from_le_bytes(data[i..i + 8].try_into().unwrap());
        let i32_at = |i: usize| i32::from_le_bytes(data[i..i + 4].try_into().unwrap());
        for (i, task) in tasks.iter().enumerate() {
            assert_eq!(f64_at(i * 8), task.task_id as f64);
            assert_eq!(f64_at(n * 8 + i * 8) as i64 + header["t0"].as_i64().unwrap(), task.launch_time);
            assert_eq!(f32::from_bits(i32_at(n * 16 + i * 4) as u32), task.duration as f32);
            assert_eq!(header["executors"][i32_at(n * 20 + i * 4) as usize]["id"], task.executor_id);
            assert_eq!(header["stages"][i32_at(n * 24 + i * 4) as usize]["stageId"], task.stage_id);
            assert_eq!(header["statuses"][i32_at(n * 28 + i * 4) as usize], task.status);
        }
    }

    /// Whatever numbers a damaged log holds, every view of it answers, and
    /// soon. `EMBER_FUZZ_ROUNDS` runs more.
    #[test]
    fn damaged_logs_cannot_hang_or_crash_a_view() {
        let rounds: u64 = std::env::var("EMBER_FUZZ_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(40);
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures");
        let number = Regex::new(r#"":(-?\d+)"#).unwrap();
        // a debug build traps the overflows that Spark's Long, and a release
        // build, let wrap: keep its numbers below them
        let (low, high) = if cfg!(debug_assertions) { ("-1000000000000000", "1000000000000000") } else { ("-9223372036854775808", "9223372036854775807") };
        let odd = ["-1", "0", "1", "2147483647", low, high, "4102444800000", "null", "1.5e3"];
        let mut seed = 7u64;
        let mut rnd = move |n: usize| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed % n as u64) as usize };
        for name in ["app-fixture-skew", "app-fixture-join-smj", "app-fixture-streaming", "app-fixture-oom", "app-fixture-small-files"] {
            let lines: Vec<String> = std::fs::read_to_string(format!("{root}/{name}")).unwrap().lines().map(String::from).collect();
            for _ in 0..rounds {
                let mut listener = AppStatusListener::new(Default::default(), Some(0));
                for l in &lines {
                    if rnd(30) == 0 {
                        continue;
                    }
                    let mut l = l.clone();
                    // tasks counts size arrays, in Spark too: not varied
                    while rnd(3) == 0 && !l.contains("Number of Tasks") {
                        let all: Vec<_> = number.captures_iter(&l).map(|c| c.get(1).unwrap().range()).collect();
                        if all.is_empty() { break }
                        l.replace_range(all[rnd(all.len())].clone(), odd[rnd(odd.len())]);
                    }
                    if let Ok(e) = ember_core::events::parse_event(&l) {
                        for _ in 0..1 + usize::from(rnd(30) == 0) {
                            listener.on_event(&e);
                        }
                    }
                }
                let st = listener.finish();
                let t = std::time::Instant::now();
                ember_diagnostics::analyze(&st, &Default::default(), &Default::default());
                for bucket in [1_000, 60_000] { cost::utilization_series(&st, bucket); }
                comet::analyze(&st);
                timeline(&st, &vec![]);
                let _ = app_sql_slot(&st, &vec![]);
                for key in st.stages.keys() { let _ = stage_evidence::compact(&st, *key); }
                for id in st.sql_executions.keys() {
                    let _ = sql_graph(&st, *id);
                    let _ = stage_evidence::report(&st, *id);
                }
                assert!(t.elapsed().as_secs() < 5);
            }
        }
    }

    #[test]
    fn graph_heat_respects_units_missing_values_and_repeated_accumulators() {
        let mut store = replay_fixture("app-fixture-join-smj");
        let node = &mut store.sql_graphs.get_mut(&0).unwrap().nodes[0];
        node.metrics = [(1,"data size","size"),(2,"shuffle bytes written","size"),(3,"spill count","sum"),
            (4,"spill time","nsTiming"),(4,"spill time","nsTiming"),(5,"number of output rows","sum")]
            .into_iter().map(|(accumulator_id,name,kind)| ember_core::events::SqlPlanMetric {
                name:name.into(), accumulator_id, metric_type:kind.into(),
            }).collect();
        let exec = store.sql_executions.get_mut(&0).unwrap();
        exec.metric_totals = Some(HashMap::from([(1,9999),(2,700),(3,7),(4,500_000),(5,0)]));
        let mut other = exec.clone();
        other.completion_time = Some(i64::MAX);
        other.execution_id = 1;
        store.sql_executions.insert(1, other);
        assert_eq!(comet::profiled_execution(&store, &[0,1]), Some(0));
        let data = sql_graph_value(&store, 0).ok().unwrap();
        let n = &data["nodes"][0];
        assert_eq!(n["heat"]["shuffleBytes"], 700);
        assert_eq!(n["heat"]["timeMs"], 0.5);
        assert_eq!(n["measured"]["spillBytes"], false);
        assert_eq!(n["measured"]["rows"], true);
    }

    #[tokio::test]
    async fn compact_stage_caps_bars_and_keeps_the_true_tail() {
        let mut store = replay_fixture("app-fixture-skew");
        let template = store.tasks_of_stage((0,0))[0].clone();
        for id in 1000..11000 {
            let mut t = template.clone();
            t.task_id = id;
            t.duration = id;
            t.status = if id == 10999 { "FAILED".into() } else { "SUCCESS".into() };
            store.tasks.insert(id,t);
            store.stage_tasks.entry((9,0)).or_default().insert(id);
        }
        let response = stage_evidence::compact(&store, (9,0)).ok().unwrap();
        let buf = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let data: Value = serde_json::from_slice(&buf).unwrap();
        assert_eq!(data["sample"],8192);
        assert_eq!(data["retained"],9999);
        assert_eq!(data["durations"].as_array().unwrap().len(),900);
        assert_eq!(data["slowest"][0]["taskId"],10998);
        assert_eq!(data["slowest"][4]["taskId"],10994);
    }

    #[tokio::test]
    async fn stage_evidence_caps_attempts_without_losing_counts() {
        let mut store = replay_fixture("app-fixture-join-smj");
        store.sql_executions.get_mut(&0).unwrap().stages = vec![4, 999];
        let template = store.stages.values().next().unwrap().clone();
        store.stages.clear();
        for attempt in 0..250 {
            let mut stage = template.clone();
            stage.info.submission_time = Some(0);
            stage.info.completion_time = Some(i64::from(attempt));
            store.stages.insert((4, attempt), stage);
        }
        let response = stage_evidence::report(&store, 0).ok().unwrap();
        let buf = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let data: Value = serde_json::from_slice(&buf).unwrap();
        assert_eq!(data["total"], 250);
        assert_eq!(data["missing"], 1);
        assert_eq!(data["stages"].as_array().unwrap().len(), 200);
        assert_eq!(data["stages"][0]["attempt"], 249);
        assert_eq!(data["stages"][199]["attempt"], 50);
    }

    #[tokio::test]
    async fn stage_evidence_uses_retained_successes() {
        let mut store = replay_fixture("app-fixture-skew");
        let mut exec = replay_fixture("app-fixture-join-smj").sql_executions.remove(&0).unwrap();
        exec.stages = vec![0, 999];
        store.sql_executions.insert(0, exec);
        let mut tasks: Vec<_> = store.tasks_of_stage((0,0)).into_iter().filter(|t|t.status=="SUCCESS").map(|t|t.duration).collect();
        tasks.sort_unstable();
        let response = stage_evidence::report(&store, 0).ok().unwrap();
        let buf = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let data: Value = serde_json::from_slice(&buf).unwrap();
        assert_eq!(data["missing"], 1);
        assert_eq!(data["stages"][0]["median"], tasks[tasks.len()/2]);
        assert_eq!(data["stages"][0]["slowest"]["durationMs"], *tasks.last().unwrap());
    }

    #[test]
    fn statement_coverage_uses_one_execution_and_excludes_transitions() {
        let mut store = replay_fixture("app-fixture-join-smj");
        let exec = store.sql_executions.get_mut(&0).unwrap();
        exec.physical_plan_description = Some("Project\n+- COMET: Unsupported expression example_udf".into());
        let mut other = exec.clone();
        other.execution_id = 1;
        store.sql_executions.insert(1, other);
        let graph = store.sql_graphs.get_mut(&0).unwrap();
        graph.nodes.truncate(3);
        for (node, name) in graph.nodes.iter_mut().zip(["CometScan", "ColumnarToRow", "Project"]) {
            node.name = name.into();
        }
        let report = comet::analyze_execution(&store, 0);
        assert_eq!(report.summary.total_executions, 1);
        assert_eq!(report.summary.native_op_pct, 50.0);
        assert_eq!(report.summary.transition_ops, 1);
        assert_eq!(report.jvm_operators[0].operator, "Project");
        assert_eq!(report.reasons[0].occurrences, 1);
        assert!(report.summary.native_time_pct.is_none());
        assert!(report.configs.is_empty());
    }

    #[tokio::test]
    async fn engine_top_k_preserves_counts_quantiles_and_ties() {
        let mut store = replay_fixture("app-fixture-join-smj");
        let base = store.sql_executions.values().next().unwrap().clone();
        for id in 0..101 {
            let mut row = base.clone();
            row.execution_id = id;
            row.completion_time = Some(row.submission_time + id / 2);
            store.sql_executions.insert(id, row);
        }
        for (sort, expected) in [("duration", [100, 99, 98]), ("oldest", [0, 1, 2])] {
            let params = vec![("limit".into(), "3".into()), ("sort".into(), sort.into())];
            let response = app_sql_slot(&store, &params).ok().unwrap();
            let buf = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let result: Value = serde_json::from_slice(&buf).unwrap();
            assert_eq!(result["matched"], 101);
            assert_eq!(result["p50Ms"], 25);
            assert_eq!(result["p95Ms"], 47);
            let ids: Vec<_> = result["rows"].as_array().unwrap().iter().map(|r| r["id"].as_i64().unwrap()).collect();
            assert_eq!(ids, expected);
        }
    }
}
