//! Page renderers (ports of Spark's `*Page.scala` classes).

use std::sync::Arc;

use super::{esc, has_sql};
use crate::api::{executor_list, q_first, Query};
use crate::compat::javafmt::{bytes_to_string, ui_format_date, ui_format_duration};
use crate::provider::{HistoryProvider, LoadedApp};
use crate::status::model::*;
use crate::status::opgraph::RddOperationGraph;
use crate::util::now_ms;

pub struct Ctx<'a> {
    pub app: &'a Arc<LoadedApp>,
    pub base: &'a str,
    pub provider: &'a Arc<HistoryProvider>,
}

#[derive(PartialEq, Clone, Copy)]
pub enum Tab {
    Jobs,
    Stages,
    Storage,
    Environment,
    Executors,
    Sql,
}

const COMMON_HEAD: &str = r###"<meta http-equiv="Content-type" content="text/html; charset=utf-8"/><meta name="viewport" content="width=device-width, initial-scale=1"/><link rel="stylesheet" href="/static/bootstrap.min.css" type="text/css"/><link rel="stylesheet" href="/static/vis-timeline-graph2d.min.css" type="text/css"/><link rel="stylesheet" href="/static/webui.css" type="text/css"/><link rel="stylesheet" href="/static/timeline-view.css" type="text/css"/><script src="/static/sorttable.js"></script><script src="/static/jquery-3.5.1.min.js"></script><script src="/static/vis-timeline-graph2d.min.js"></script><script src="/static/bootstrap.bundle.min.js"></script><script src="/static/initialize-tooltips.js"></script><script src="/static/table.js"></script><script src="/static/timeline-view.js"></script><script src="/static/log-view.js"></script><script src="/static/webui.js"></script><script>setUIRoot('')</script>"###;

const VIZ_HEAD: &str = r###"<link rel="stylesheet" href="/static/spark-dag-viz.css" type="text/css"/><script src="/static/d3.min.js"></script><script src="/static/dagre-d3.min.js"></script><script src="/static/graphlib-dot.min.js"></script><script src="/static/spark-dag-viz.js"></script>"###;

const DATATABLES_HEAD: &str = r###"<link rel="stylesheet" href="/static/dataTables.bootstrap4.min.css" type="text/css"/><link rel="stylesheet" href="/static/jquery.dataTables.min.css" type="text/css"/><link rel="stylesheet" href="/static/webui-dataTables.css" type="text/css"/><script src="/static/jquery.dataTables.min.js"></script><script src="/static/jquery.cookies.2.2.0.min.js"></script><script src="/static/jquery.blockUI.min.js"></script><script src="/static/dataTables.bootstrap4.min.js"></script><script src="/static/jquery.mustache.js"></script>"###;

fn tz_offset_minutes() -> i32 {
    chrono::Local::now().offset().local_minus_utc() / 60
}

pub fn header_page(ctx: &Ctx, title: &str, content: &str, active: Tab, show_viz: bool, datatables: bool) -> String {
    let app_name = &ctx.app.app_name;
    let short = if app_name.chars().count() < 36 { app_name.clone() } else { app_name.chars().take(32).collect::<String>() + "..." };
    let mut tabs = vec![
        (Tab::Jobs, "Jobs", "jobs"),
        (Tab::Stages, "Stages", "stages"),
        (Tab::Storage, "Storage", "storage"),
        (Tab::Environment, "Environment", "environment"),
        (Tab::Executors, "Executors", "executors"),
    ];
    if has_sql(ctx.app) {
        tabs.push((Tab::Sql, "SQL / DataFrame", "SQL"));
    }
    let nav: String = tabs
        .iter()
        .map(|(t, name, prefix)| {
            format!(
                "<li class=\"{}\"><a class=\"nav-link\" href=\"{}/{prefix}/\">{name}</a></li>",
                if *t == active { "nav-item active" } else { "nav-item" },
                ctx.base
            )
        })
        .collect();
    let version = &ctx.app.attempt.info.app_spark_version;
    format!(
        r###"<html><head>{COMMON_HEAD}<script>setAppBasePath('{base}')</script>{viz}{dt}<link rel="shortcut icon" href="/static/spark-logo-77x50px-hd.png"/><title>{app} - {title}</title></head><body><nav class="navbar navbar-expand-md navbar-light bg-light mb-4"><div class="navbar-header"><div class="navbar-brand"><a href="/"><img src="/static/spark-logo-77x50px-hd.png"/><span class="version">{version}</span></a></div></div><button class="navbar-toggler" type="button" data-toggle="collapse" data-target="#navbarCollapse" aria-controls="navbarCollapse" aria-expanded="false" aria-label="Toggle navigation"><span class="navbar-toggler-icon"></span></button><div class="collapse navbar-collapse" id="navbarCollapse"><ul class="navbar-nav mr-auto">{nav}</ul><span class="navbar-text navbar-right d-none d-md-block"><strong title="{app}" class="text-nowrap">{short}</strong> <span class="text-nowrap">application UI</span></span></div></nav><div class="container-fluid"><div class="row"><div class="col-12"><h3 style="vertical-align: bottom; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;">{title}</h3></div></div><div class="row"><div class="col-12">{content}</div></div></div></body></html>"###,
        base = ctx.base,
        viz = if show_viz { VIZ_HEAD } else { "" },
        dt = if datatables { DATATABLES_HEAD } else { "" },
        app = esc(app_name),
        title = esc(title),
        short = esc(&short),
    )
}

fn basic_page(title: &str, content: &str, datatables: bool) -> String {
    format!(
        r###"<html><head>{COMMON_HEAD}{dt}<link rel="shortcut icon" href="/static/spark-logo-77x50px-hd.png"/><title>{t}</title></head><body><div class="container-fluid"><div class="row"><div class="col-12"><h3 style="vertical-align: middle; display: inline-block;"><a style="text-decoration: none" href="/"><img src="/static/spark-logo-77x50px-hd.png"/><span class="version" style="margin-right: 15px;">{v}</span></a>{t}</h3></div></div><div class="row"><div class="col-12">{content}</div></div></div></body></html>"###,
        dt = if datatables { DATATABLES_HEAD } else { "" },
        t = esc(title),
        v = crate::config::SPARK_VERSION,
    )
}

// ------------------------------------------------------------- history page

pub fn history_page(p: &Arc<HistoryProvider>, incomplete: bool) -> String {
    let apps = p.listing();
    let display = apps.iter().any(|a| (!a.attempts.is_empty() && a.attempts[0].completed) != incomplete);
    let last = *p.last_scan_ms.lock();
    let max_apps = p.conf.get_usize("spark.history.ui.maxApplications", i32::MAX as usize);
    let summary = format!(
        r###"<div class="container-fluid"><ul class="list-unstyled"><li><strong>Event log directory:</strong> {}</li></ul>{}<p>Client local time zone: <span id="time-zone"></span></p></div>"###,
        esc(&p.log_dir_display()),
        if last > 0 { format!(r###"<p>Last updated: <span id="last-updated">{last}</span></p>"###) } else { String::new() }
    );
    let list = if display {
        format!(
            r###"<div class="container-fluid"><script src="/static/dataTables.rowsGroup.js"></script><script type="module" src="/static/historypage.js"></script><script type="module">import {{setAppLimit}} from "/static/historypage.js";

setAppLimit({max_apps});
</script><div id="history-summary"></div></div>"###
        )
    } else if incomplete {
        "<div class=\"container-fluid\"><h4>No incomplete applications found!</h4></div>".to_string()
    } else {
        r###"<div class="container-fluid"><h4>No completed applications found!</h4><p>Did you specify the correct logging directory? Please verify your setting of <span style="font-style:italic">spark.history.fs.logDirectory</span> listed above and whether you have the permissions to access it.<br/>It is also possible that your application did not run to completion or did not stop the SparkContext.</p></div>"###.to_string()
    };
    let link = format!(
        r###"<div class="container-fluid"><a href="/?showIncomplete={}">{}</a></div>"###,
        !incomplete,
        if incomplete { "Back to completed applications" } else { "Show incomplete applications" }
    );
    let content = format!(
        r###"<script type="module" src="/static/historypage-common.js"></script><script type="module" src="/static/utils.js"></script>{summary}{list}{link}"###
    );
    basic_page("History Server", &content, true)
}

// ------------------------------------------------------------------ helpers

fn progress_bar(started: i32, completed: i32, failed: i32, skipped: i32, killed: &SMap<String, i32>, total: i32) -> String {
    let ratio = if total == 0 { 100.0 } else { completed as f64 / total as f64 * 100.0 };
    let bounded = started.min(total - completed);
    let start_ratio = if total == 0 { 0.0 } else { bounded as f64 / total as f64 * 100.0 };
    let mut kills: Vec<&(String, i32)> = killed.entries.iter().collect();
    kills.sort_by(|a, b| b.1.cmp(&a.1));
    let kill_text: String = kills.iter().map(|(r, c)| format!(" ({c} killed: {r})")).collect();
    let mut title = format!("{completed}/{total}");
    if started > 0 {
        title += &format!(" ({started} running)");
    }
    if failed > 0 {
        title += &format!(" ({failed} failed)");
    }
    if skipped > 0 {
        title += &format!(" ({skipped} skipped)");
    }
    title += &kill_text;
    let mut label = format!("{completed}/{total}");
    if failed == 0 && skipped == 0 && started > 0 {
        label += &format!(" ({started} running)");
    }
    if failed > 0 {
        label += &format!(" ({failed} failed)");
    }
    if skipped > 0 {
        label += &format!(" ({skipped} skipped)");
    }
    label += &kill_text;
    format!(
        r###"<div class="progress"><span style="text-align:center; position:absolute; width:100%;" title="{}">{}</span><div class="progress-bar progress-completed" style="width: {}%"></div><div class="progress-bar progress-started" style="width: {}%"></div></div>"###,
        esc(&title),
        esc(&label),
        ratio,
        start_ratio
    )
}

fn collapsible(id: &str, key: &str, title: &str, table: &str) -> String {
    format!(
        r###"<span id="{id}" class="collapse-aggregated-{key} collapse-table" onClick="collapseTable('collapse-aggregated-{key}','aggregated-{key}')"><h4><span class="collapse-table-arrow arrow-open"></span><a>{title}</a></h4></span><div class="aggregated-{key} collapsible-table">{table}</div>"###
    )
}

fn table(headers: &[&str], rows: &[String], id: &str) -> String {
    let th: String = headers.iter().map(|h| format!("<th>{h}</th>")).collect();
    format!(
        r###"<table class="table table-bordered table-sm table-striped table-head-clickable table-cell-width-limited sortable" id="{id}"><thead><tr>{th}</tr></thead><tbody>{}</tbody></table>"###,
        rows.join("")
    )
}

fn last_stage_name_desc(st: &crate::status::store::AppStore, job: &JobData) -> (String, String) {
    match job.stage_ids.iter().max().and_then(|m| st.stages.range((*m, i32::MIN)..=(*m, i32::MAX)).next_back()) {
        Some((_, s)) => (s.info.name.clone(), s.info.description.clone().unwrap_or_else(|| s.info.name.clone())),
        None => (String::new(), String::new()),
    }
}

fn job_table(ctx: &Ctx, jobs: &[&JobData], id: &str) -> String {
    let st = &ctx.app.store;
    let now = now_ms();
    let rows: Vec<String> = jobs
        .iter()
        .map(|j| {
            let (name, desc) = last_stage_name_desc(st, j);
            let desc = j.description.clone().unwrap_or(desc);
            let duration = j.submission_time.map(|s| j.completion_time.unwrap_or(now) - s);
            let id_col = match &j.job_group {
                Some(g) => format!("{} ({})", j.job_id, esc(g)),
                None => j.job_id.to_string(),
            };
            format!(
                r###"<tr id="job-{id}"><td sorttable_customkey="{jid}">{id_col}</td><td><span class="description-input">{desc}</span> <a href="{base}/jobs/job/?id={jid}" class="name-link">{name}</a></td><td sorttable_customkey="{sub_key}">{sub}</td><td sorttable_customkey="{dur_key}">{dur}</td><td class="stage-progress-cell">{sp}</td><td class="progress-cell">{tp}</td></tr>"###,
                id = j.job_id,
                jid = j.job_id,
                desc = esc(&desc),
                base = ctx.base,
                name = esc(&name),
                sub_key = j.submission_time.unwrap_or(-1),
                sub = j.submission_time.map(ui_format_date).unwrap_or_else(|| "Unknown".into()),
                dur_key = duration.unwrap_or(-1),
                dur = duration.map(ui_format_duration).unwrap_or_else(|| "Unknown".into()),
                sp = format!(
                    "{}/{}{}{}",
                    j.num_completed_stages,
                    j.stage_ids.len() as i32 - j.num_skipped_stages,
                    if j.num_failed_stages > 0 { format!(" ({} failed)", j.num_failed_stages) } else { String::new() },
                    if j.num_skipped_stages > 0 { format!(" ({} skipped)", j.num_skipped_stages) } else { String::new() }
                ),
                tp = progress_bar(
                    j.num_active_tasks,
                    j.num_completed_indices,
                    j.num_failed_tasks,
                    j.num_skipped_tasks,
                    &j.killed_tasks_summary,
                    j.num_tasks - j.num_skipped_tasks
                ),
            )
        })
        .collect();
    table(
        &["Job Id", "Description", "Submitted", "Duration", "Stages: Succeeded/Total", "Tasks (for all stages): Succeeded/Total"],
        &rows,
        id,
    )
}

fn timeline_js_escape(s: &str) -> String {
    // StringEscapeUtils.escapeEcmaScript
    let mut o = String::new();
    for c in s.chars() {
        match c {
            '\'' => o.push_str("\\'"),
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '/' => o.push_str("\\/"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (c as u32) < 32 || (c as u32) > 0x7f => o.push_str(&format!("\\u{:04X}", c as u32)),
            c => o.push(c),
        }
    }
    o
}

fn app_timeline(ctx: &Ctx, jobs: &[&JobData], start: i64) -> String {
    let now = now_ms();
    let st = &ctx.app.store;
    let mut js: Vec<&&JobData> = jobs.iter().filter(|j| j.status != JobStatus::Unknown && j.submission_time.is_some()).collect();
    js.sort_by_key(|j| (j.completion_time.unwrap_or(now), j.submission_time.unwrap()));
    let js = &js[js.len().saturating_sub(1000)..];
    let mut events: Vec<String> = js
        .iter()
        .map(|j| {
            let (_, last_desc) = last_stage_name_desc(st, j);
            let desc = esc(&j.description.clone().unwrap_or(last_desc));
            let sub = j.submission_time.unwrap();
            let comp = j.completion_time.unwrap_or(now);
            let class = match j.status {
                JobStatus::Succeeded => "succeeded",
                JobStatus::Failed => "failed",
                JobStatus::Running => "running",
                JobStatus::Unknown => "unknown",
            };
            let completed = if j.status != JobStatus::Running { format!("<br>Completed: {}", ui_format_date(comp)) } else { String::new() };
            format!(
                "{{'className': 'job application-timeline-object {class}','group': 'jobs','start': new Date({sub}),'end': new Date({comp}),'content': '<div class=\"application-timeline-content\"' + 'data-html=\"true\" data-placement=\"top\" data-toggle=\"tooltip\"' + 'data-title=\"{tip} (Job {id})<br>' + 'Status: {status}<br>' + 'Submitted: {subf}' + '{completed}\">' + '{label} (Job {id})</div>'}}",
                tip = timeline_js_escape(&esc(&desc)),
                label = timeline_js_escape(&desc),
                id = j.job_id,
                status = j.status.as_str(),
                subf = ui_format_date(sub),
            )
        })
        .collect();
    let mut execs: Vec<&ExecutorSummary> = st.executors.values().collect();
    execs.sort_by_key(|e| e.remove_time.unwrap_or(e.add_time));
    for e in &execs[execs.len().saturating_sub(250)..] {
        events.push(format!(
            "{{'className': 'executor added','group': 'executors','start': new Date({t}),'content': '<div class=\"executor-event-content\"' + 'data-toggle=\"tooltip\" data-placement=\"top\"' + 'data-title=\"Executor {id}<br>' + 'Added at {tf}\"' + 'data-html=\"true\">Executor {id} added</div>'}}",
            t = e.add_time,
            id = esc(&e.id),
            tf = ui_format_date(e.add_time)
        ));
        if let Some(rt) = e.remove_time {
            let reason = e
                .remove_reason
                .as_ref()
                .map(|r| format!("<br>Reason: {}", timeline_js_escape(&r.replace('\n', " "))))
                .unwrap_or_default();
            events.push(format!(
                "{{'className': 'executor removed','group': 'executors','start': new Date({rt}),'content': '<div class=\"executor-event-content\"' + 'data-toggle=\"tooltip\" data-placement=\"top\"' + 'data-title=\"Executor {id}<br>' + 'Removed at {tf}' + '{reason}\"' + 'data-html=\"true\">Executor {id} removed</div>'}}",
                id = esc(&e.id),
                tf = ui_format_date(rt)
            ));
        }
    }
    let groups = "[{'id': 'executors','content': '<div>Executors</div><div class=\"legend-area\"><svg width=\"150px\" height=\"55px\"><rect class=\"executor-added-legend\" x=\"5px\" y=\"5px\" width=\"20px\" height=\"15px\" rx=\"2px\" ry=\"2px\"></rect><text x=\"35px\" y=\"17px\">Added</text><rect class=\"executor-removed-legend\" x=\"5px\" y=\"30px\" width=\"20px\" height=\"15px\" rx=\"2px\" ry=\"2px\"></rect><text x=\"35px\" y=\"42px\">Removed</text></svg></div>',},{'id': 'jobs','content': '<div>Jobs</div><div class=\"legend-area\"><svg width=\"150px\" height=\"85px\"><rect class=\"succeeded-job-legend\" x=\"5px\" y=\"5px\" width=\"20px\" height=\"15px\" rx=\"2px\" ry=\"2px\"></rect><text x=\"35px\" y=\"17px\">Succeeded</text><rect class=\"failed-job-legend\" x=\"5px\" y=\"30px\" width=\"20px\" height=\"15px\" rx=\"2px\" ry=\"2px\"></rect><text x=\"35px\" y=\"42px\">Failed</text><rect class=\"running-job-legend\" x=\"5px\" y=\"55px\" width=\"20px\" height=\"15px\" rx=\"2px\" ry=\"2px\"></rect><text x=\"35px\" y=\"67px\">Running</text></svg></div>',}]";
    format!(
        r###"<span class="expand-application-timeline"><span class="expand-application-timeline-arrow arrow-closed"></span><a data-toggle="tooltip" title="Shows when jobs started and ended and when executors joined or left. Drag to scroll. Click Enable Zooming and use mouse wheel to zoom in/out." data-placement="top">Event Timeline</a></span><div id="application-timeline" class="collapsed"><div class="control-panel"><div id="application-timeline-zoom-lock"><input type="checkbox"></input><span>Enable zooming</span></div></div></div><script type="text/javascript">drawApplicationTimeline({groups},[{}], {start}, {});</script>"###,
        events.join(","),
        tz_offset_minutes()
    )
}

// ---------------------------------------------------------------- jobs tab

pub fn all_jobs(ctx: &Ctx) -> String {
    let st = &ctx.app.store;
    let jobs: Vec<&JobData> = st.jobs.values().rev().map(|j| &j.info).collect();
    let active: Vec<&JobData> = jobs.iter().copied().filter(|j| j.status == JobStatus::Running).collect();
    let completed: Vec<&JobData> = jobs.iter().copied().filter(|j| j.status == JobStatus::Succeeded).collect();
    let failed: Vec<&JobData> = jobs.iter().copied().filter(|j| j.status == JobStatus::Failed).collect();
    let app = st.app_info.as_ref().map(|a| a.attempts[0].clone()).unwrap_or_else(|| ctx.app.attempt.info.clone());
    let uptime = if app.end_time > 0 { app.end_time - app.start_time } else { now_ms() - app.start_time };
    let mode = scheduling_mode(st);
    let (done_jobs, _) = st.app_summary;
    let mut summary = format!(
        r###"<div><ul class="list-unstyled"><li><strong>User:</strong> {}</li><li><strong>Started At:</strong> {}</li><li><strong>Total Uptime:</strong> {}</li><li><strong>Scheduling Mode: </strong>{}</li>"###,
        esc(&app.spark_user),
        ui_format_date(app.start_time),
        ui_format_duration(uptime),
        mode
    );
    if !active.is_empty() {
        summary += &format!(r##"<li id="active-summary"><a href="#active"><strong>Active Jobs:</strong></a> {}</li>"##, active.len());
    }
    if !completed.is_empty() {
        summary += &format!(
            r##"<li id="completed-summary"><a href="#completed"><strong>Completed Jobs:</strong></a> {}</li>"##,
            if done_jobs as usize == completed.len() { completed.len().to_string() } else { format!("{}, only showing {}", done_jobs, completed.len()) }
        );
    }
    if !failed.is_empty() {
        summary += &format!(r##"<li id="failed-summary"><a href="#failed"><strong>Failed Jobs:</strong></a> {}</li>"##, failed.len());
    }
    summary += "</ul></div>";
    let mut content = summary;
    content += &app_timeline(ctx, &jobs, app.start_time);
    if !active.is_empty() {
        content += &collapsible("active", "activeJobs", &format!("Active Jobs ({})", active.len()), &job_table(ctx, &active, "activeJob-table"));
    }
    if !completed.is_empty() {
        content += &collapsible("completed", "completedJobs", &format!("Completed Jobs ({})", completed.len()), &job_table(ctx, &completed, "completedJob-table"));
    }
    if !failed.is_empty() {
        content += &collapsible("failed", "failedJobs", &format!("Failed Jobs ({})", failed.len()), &job_table(ctx, &failed, "failedJob-table"));
    }
    header_page(ctx, "Spark Jobs", &content, Tab::Jobs, false, false)
}

fn scheduling_mode(st: &crate::status::store::AppStore) -> String {
    st.environment
        .as_ref()
        .and_then(|e| e.spark_properties.iter().find(|(k, _)| k == "spark.scheduler.mode").map(|(_, v)| v.to_uppercase()))
        .unwrap_or_else(|| "FIFO".into())
}

fn dag_viz(graphs: &[RddOperationGraph], for_job: bool) -> String {
    let meta: String = graphs
        .iter()
        .map(|g| {
            let sid = g.clusters[0].id.replace("stage_", "");
            let skipped = g.root_name().contains("skipped");
            let mut s = format!(
                r###"<div class="stage-metadata" stage-id="{sid}" skipped="{skipped}"><div class="dot-file">{}</div>"###,
                esc(&g.make_dot_file())
            );
            for (f, t) in &g.incoming {
                s += &format!(r###"<div class="incoming-edge">{f},{t}</div>"###);
            }
            for (f, t) in &g.outgoing {
                s += &format!(r###"<div class="outgoing-edge">{f},{t}</div>"###);
            }
            for n in g.cached_node_ids() {
                s += &format!(r###"<div class="cached-rdd">{n}</div>"###);
            }
            for n in g.indeterminate_node_ids() {
                s += &format!(r###"<div class="indeterminate-rdd">{n}</div>"###);
            }
            s + "</div>"
        })
        .collect();
    format!(
        r###"<div><span id="{}" class="expand-dag-viz" onclick="toggleDagViz({for_job});"><span class="expand-dag-viz-arrow arrow-closed"></span><a data-toggle="tooltip" title="{}" data-placement="top">DAG Visualization</a></span><div id="dag-viz-graph"></div><div id="dag-viz-metadata" style="display:none">{meta}</div></div>"###,
        if for_job { "job-dag-viz" } else { "stage-dag-viz" },
        if for_job {
            "Shows a graph of stages executed for this job, each of which can contain multiple RDD operations (e.g. map() and filter()), and of RDDs inside each operation (shown as dots)."
        } else {
            "Shows a graph of RDD operations in this stage, and RDDs inside each one. A stage can run multiple operations (e.g. two map() functions) if there is no shuffle between them."
        }
    )
}

pub fn job_page(ctx: &Ctx, q: &Query) -> String {
    let st = &ctx.app.store;
    let Some(id) = q_first(q, "id").and_then(|v| v.parse::<i32>().ok()) else {
        return header_page(ctx, "Details for Job", "<div id=\"no-info\"><p>Missing id parameter</p></div>", Tab::Jobs, false, false);
    };
    let Some(job) = st.jobs.get(&id) else {
        let c = format!("<div id=\"no-info\"><p>No information to display for job {id}</p></div>");
        return header_page(ctx, &format!("Details for Job {id}"), &c, Tab::Jobs, false, false);
    };
    let j = &job.info;
    let mut summary = format!(
        r###"<div><ul class="list-unstyled"><li><Strong>Status:</Strong> {}</li><li><Strong>Submitted:</Strong> {}</li><li><Strong>Duration:</Strong> {}</li>"###,
        j.status.as_str(),
        j.submission_time.map(ui_format_date).unwrap_or_else(|| "Unknown".into()),
        j.submission_time.map(|s| ui_format_duration(j.completion_time.unwrap_or_else(now_ms) - s)).unwrap_or_else(|| "Unknown".into())
    );
    if let Some(sql) = job.sql_execution_id {
        summary += &format!(r###"<li><strong>Associated SQL Query: </strong><a href="{}/SQL/execution/?id={sql}">{sql}</a></li>"###, ctx.base);
    }
    if let Some(g) = &j.job_group {
        summary += &format!("<li><strong>Job Group:</strong> {}</li>", esc(g));
    }
    let stages: Vec<&StageData> = j
        .stage_ids
        .iter()
        .flat_map(|sid| st.stages.range((*sid, i32::MIN)..=(*sid, i32::MAX)).map(|(_, s)| &s.info))
        .collect();
    let mut by_status = |s: StageStatus| -> Vec<&StageData> {
        let mut v: Vec<&StageData> = stages.iter().copied().filter(|x| x.status == s).collect();
        v.sort_by(|a, b| (b.stage_id, b.attempt_id).cmp(&(a.stage_id, a.attempt_id)));
        v
    };
    let active = by_status(StageStatus::Active);
    let pending = by_status(StageStatus::Pending);
    let completed = by_status(StageStatus::Complete);
    let failed = by_status(StageStatus::Failed);
    // stages of the job that never ran are listed as skipped
    let mut skipped = by_status(StageStatus::Skipped);
    skipped.extend(stages.iter().copied().filter(|s| s.status == StageStatus::Pending && j.status != JobStatus::Running));
    for (n, label, anchor) in [
        (active.len(), "Active Stages", "active"),
        (pending.len(), "Pending Stages", "pending"),
        (completed.len(), "Completed Stages", "completed"),
        (skipped.len(), "Skipped Stages", "skipped"),
        (failed.len(), "Failed Stages", "failed"),
    ] {
        if n > 0 {
            summary += &format!(r##"<li><a href="#{anchor}"><strong>{label}:</strong></a> {n}</li>"##);
        }
    }
    summary += "</ul></div>";
    let graphs: Vec<RddOperationGraph> = {
        let mut ids = j.stage_ids.clone();
        ids.sort();
        ids.iter()
            .filter_map(|sid| {
                st.op_graphs.get(sid).map(|g| {
                    let mut g = g.clone();
                    if job.skipped_stages.contains(sid) && !g.clusters[0].name.contains("skipped") {
                        g.clusters[0].name += " (skipped)";
                    }
                    g
                })
            })
            .collect()
    };
    let mut content = summary;
    content += &dag_viz(&graphs, true);
    let fair = scheduling_mode(st) == "FAIR";
    for (list, title, key, failed_tbl) in [
        (&active, "Active Stages", "activeStages", false),
        (&pending, "Pending Stages", "pendingStages", false),
        (&completed, "Completed Stages", "completedStages", false),
        (&skipped, "Skipped Stages", "skippedStages", false),
        (&failed, "Failed Stages", "failedStages", true),
    ] {
        if !list.is_empty() {
            let anchor = key.trim_end_matches("Stages");
            content += &collapsible(anchor, key, &format!("{title} ({})", list.len()), &stage_table(ctx, list, key, fair, failed_tbl));
        }
    }
    header_page(ctx, &format!("Details for Job {id}"), &content, Tab::Jobs, true, false)
}

// -------------------------------------------------------------- stages tab

fn stage_table(ctx: &Ctx, stages: &[&StageData], id: &str, fair: bool, failed: bool) -> String {
    let now = now_ms();
    let mut headers = vec!["Stage Id"];
    if fair {
        headers.push("Pool Name");
    }
    headers.extend(["Description", "Submitted", "Duration", "Tasks: Succeeded/Total", "Input", "Output", "Shuffle Read", "Shuffle Write"]);
    if failed {
        headers.push("Failure Reason");
    }
    let size = |v: i64| if v > 0 { bytes_to_string(v) } else { String::new() };
    let rows: Vec<String> = stages
        .iter()
        .map(|s| {
            let duration = s.submission_time.map(|sub| s.completion_time.unwrap_or(now) - sub);
            let id_col = if s.attempt_id > 0 { format!("{} (retry {})", s.stage_id, s.attempt_id) } else { s.stage_id.to_string() };
            let pool = if fair {
                format!(r###"<td><a href="{}/stages/pool/?poolname={}">{}</a></td>"###, ctx.base, esc(&s.scheduling_pool), esc(&s.scheduling_pool))
            } else {
                String::new()
            };
            let desc = s.description.as_ref().map(|d| format!(r###"<span class="description-input">{}</span> "###, esc(d))).unwrap_or_default();
            let details = format!(
                r###"<span onclick="this.parentNode.querySelector('.stage-details').classList.toggle('collapsed')" class="expand-details">+details</span><div class="stage-details collapsed"><pre>{}</pre></div>"###,
                esc(&s.details)
            );
            let failure = if failed {
                let r = s.failure_reason.clone().unwrap_or_default();
                let first = r.lines().next().unwrap_or("").to_string();
                format!(
                    r###"<td valign="middle">{}{}</td>"###,
                    esc(&first),
                    if r.contains('\n') {
                        format!(
                            r###"<span onclick="this.parentNode.querySelector('.stacktrace-details').classList.toggle('collapsed')" class="expand-details">+details</span><div class="stacktrace-details collapsed"><pre>{}</pre></div>"###,
                            esc(&r)
                        )
                    } else {
                        String::new()
                    }
                )
            } else {
                String::new()
            };
            format!(
                r###"<tr id="stage-{sid}-{aid}"><td sorttable_customkey="{sid}">{id_col}</td>{pool}<td>{desc}<a href="{base}/stages/stage/?id={sid}&attempt={aid}" class="name-link">{name}</a>{details}</td><td sorttable_customkey="{subk}">{sub}</td><td sorttable_customkey="{durk}">{dur}</td><td class="progress-cell">{prog}</td><td sorttable_customkey="{ib}">{i}</td><td sorttable_customkey="{ob}">{o}</td><td sorttable_customkey="{rb}">{r}</td><td sorttable_customkey="{wb}">{w}</td>{failure}</tr>"###,
                sid = s.stage_id,
                aid = s.attempt_id,
                base = ctx.base,
                name = esc(&s.name),
                subk = s.submission_time.unwrap_or(-1),
                sub = s.submission_time.map(ui_format_date).unwrap_or_else(|| "Unknown".into()),
                durk = duration.unwrap_or(-1),
                dur = duration.map(ui_format_duration).unwrap_or_else(|| "Unknown".into()),
                prog = progress_bar(s.num_active_tasks, s.num_completed_indices, s.num_failed_tasks, 0, &s.killed_tasks_summary, s.num_tasks),
                ib = s.metrics.input_bytes_read,
                i = size(s.metrics.input_bytes_read),
                ob = s.metrics.output_bytes_written,
                o = size(s.metrics.output_bytes_written),
                rb = s.metrics.shuffle_read_bytes(),
                r = size(s.metrics.shuffle_read_bytes()),
                wb = s.metrics.shuffle_bytes_written,
                w = size(s.metrics.shuffle_bytes_written),
            )
        })
        .collect();
    table(&headers, &rows, &format!("{id}-table"))
}

pub fn all_stages(ctx: &Ctx) -> String {
    let st = &ctx.app.store;
    let all: Vec<&StageData> = st.stages.values().rev().map(|s| &s.info).collect();
    let fair = scheduling_mode(st) == "FAIR";
    let by = |s: StageStatus| -> Vec<&StageData> { all.iter().copied().filter(|x| x.status == s).collect() };
    let groups = [
        (by(StageStatus::Active), "Active Stages", "activeStages", "active", false),
        (by(StageStatus::Pending), "Pending Stages", "pendingStages", "pending", false),
        (by(StageStatus::Complete), "Completed Stages", "completedStages", "completed", false),
        (by(StageStatus::Skipped), "Skipped Stages", "skippedStages", "skipped", false),
        (by(StageStatus::Failed), "Failed Stages", "failedStages", "failed", true),
    ];
    let mut summary = String::from(r###"<div><ul class="list-unstyled">"###);
    for (list, title, _, anchor, _) in &groups {
        if !list.is_empty() {
            let extra = if *anchor == "completed" && st.app_summary.1 as usize != list.len() {
                format!("{}, only showing {}", st.app_summary.1, list.len())
            } else {
                list.len().to_string()
            };
            summary += &format!(r##"<li id="{anchor}-summary"><a href="#{anchor}"><strong>{title}:</strong></a> {extra}</li>"##);
        }
    }
    summary += "</ul></div>";
    let mut content = summary;
    if fair && !st.pools.is_empty() {
        let rows: Vec<String> = st
            .pools
            .iter()
            .map(|(name, ids)| {
                format!(
                    r###"<tr><td><a href="{}/stages/pool/?poolname={}">{}</a></td><td>{}</td></tr>"###,
                    ctx.base,
                    esc(name),
                    esc(name),
                    ids.len()
                )
            })
            .collect();
        content += &collapsible("pools", "pools", &format!("Fair Scheduler Pools ({})", st.pools.len()), &table(&["Pool Name", "Active Stages"], &rows, "pool-table"));
    }
    for (list, title, key, anchor, failed) in &groups {
        if !list.is_empty() {
            content += &collapsible(anchor, key, &format!("{title} ({})", list.len()), &stage_table(ctx, list, key, fair, *failed));
        }
    }
    header_page(ctx, "Stages for All Jobs", &content, Tab::Stages, false, false)
}

pub fn pool_page(ctx: &Ctx, q: &Query) -> String {
    let st = &ctx.app.store;
    let name = q_first(q, "poolname").unwrap_or("default").to_string();
    let ids = st.pools.get(&name).cloned().unwrap_or_default();
    let stages: Vec<&StageData> = st.stages.values().rev().map(|s| &s.info).filter(|s| ids.contains(&s.stage_id) && s.status == StageStatus::Active).collect();
    let content = collapsible("active", "activeStages", &format!("Active Stages ({})", stages.len()), &stage_table(ctx, &stages, "activeStages", true, false));
    header_page(ctx, &format!("Fair Scheduler Pool: {name}"), &content, Tab::Stages, false, false)
}

fn locality_summary(loc: &SMap<String, i64>) -> String {
    let order = ["PROCESS_LOCAL", "NODE_LOCAL", "RACK_LOCAL", "ANY", "NO_PREF"];
    let names = ["Process local", "Node local", "Rack local", "Any", "No preference"];
    let mut parts = vec![];
    for (k, label) in order.iter().zip(names.iter()) {
        if let Some(v) = loc.get(&k.to_string()) {
            parts.push(format!("{label}: {v}"));
        }
    }
    parts.join("; ")
}

pub fn stage_page(ctx: &Ctx, q: &Query) -> String {
    let st = &ctx.app.store;
    let id = q_first(q, "id").and_then(|v| v.parse::<i32>().ok()).unwrap_or(-1);
    let attempt = q_first(q, "attempt").and_then(|v| v.parse::<i32>().ok()).unwrap_or(0);
    let header = format!("Details for Stage {id} (Attempt {attempt})");
    let Some(w) = st.stages.get(&(id, attempt)) else {
        let c = format!(r###"<div id="no-info"><p>No information to display for Stage {id} (Attempt {attempt})</p></div>"###);
        return header_page(ctx, &header, &c, Tab::Stages, false, false);
    };
    let s = &w.info;
    let total = s.num_active_tasks + s.num_complete_tasks + s.num_failed_tasks + s.num_killed_tasks;
    if total == 0 {
        return header_page(ctx, &header, "<div><h4>Summary Metrics</h4> No tasks have started yet<h4>Tasks</h4> No tasks have started yet</div>", Tab::Stages, false, false);
    }
    let m = &s.metrics;
    let mut summary = format!(
        r###"<div><ul class="list-unstyled"><li><strong>Resource Profile Id: </strong>{}</li><li><strong>Total Time Across All Tasks: </strong>{}</li><li><strong>Locality Level Summary: </strong>{}</li>"###,
        s.resource_profile_id,
        ui_format_duration(m.executor_run_time),
        locality_summary(&w.locality)
    );
    if m.input_bytes_read > 0 || m.input_records_read > 0 {
        summary += &format!("<li><strong>Input Size / Records: </strong>{} / {}</li>", bytes_to_string(m.input_bytes_read), m.input_records_read);
    }
    if m.output_bytes_written > 0 || m.output_records_written > 0 {
        summary += &format!("<li><strong>Output Size / Records: </strong>{} / {}</li>", bytes_to_string(m.output_bytes_written), m.output_records_written);
    }
    if m.shuffle_read_bytes() > 0 || m.shuffle_records_read > 0 {
        summary += &format!("<li><strong>Shuffle Read Size / Records: </strong>{} / {}</li>", bytes_to_string(m.shuffle_read_bytes()), m.shuffle_records_read);
    }
    if m.shuffle_bytes_written > 0 || m.shuffle_records_written > 0 {
        summary += &format!("<li><strong>Shuffle Write Size / Records: </strong>{} / {}</li>", bytes_to_string(m.shuffle_bytes_written), m.shuffle_records_written);
    }
    if m.memory_bytes_spilled > 0 || m.disk_bytes_spilled > 0 {
        summary += &format!(
            "<li><strong>Spill (Memory): </strong>{}</li><li><strong>Spill (Disk): </strong>{}</li>",
            bytes_to_string(m.memory_bytes_spilled),
            bytes_to_string(m.disk_bytes_spilled)
        );
    }
    if !w.job_ids.is_empty() {
        let mut ids = w.job_ids.clone();
        ids.sort();
        summary += "<li><strong>Associated Job Ids: </strong>";
        for j in ids {
            summary += &format!(r###"<a href="{}/jobs/job/?id={j}">{j}</a><span>&nbsp;</span>"###, ctx.base);
        }
        summary += "</li>";
    }
    summary += "</ul></div>";
    let graphs: Vec<RddOperationGraph> = st.op_graphs.get(&id).cloned().into_iter().collect();
    let content = format!(
        r###"{summary}{dag}<div id="showAdditionalMetrics"></div>{timeline}<div id="parent-container"><script type="module" src="/static/utils.js"></script><script type="module" src="/static/stagepage.js"></script><script type="module">import {{setTaskThreadDumpEnabled}} from "/static/stagepage.js";

setTaskThreadDumpEnabled(false);
</script></div>"###,
        dag = dag_viz(&graphs, false),
        timeline = task_timeline(ctx, (id, attempt)),
    );
    header_page(ctx, &header, &content, Tab::Stages, true, true)
}

fn task_timeline(ctx: &Ctx, key: (i32, i32)) -> String {
    let st = &ctx.app.store;
    let mut tasks = st.tasks_of_stage(key);
    tasks.sort_by_key(|t| t.index);
    let tasks: Vec<&TaskDataWrapper> = tasks.into_iter().take(1000).collect();
    if tasks.is_empty() {
        return String::new();
    }
    let api = crate::api::construct_task_data(st, &tasks);
    let now = now_ms();
    let mut min_launch = i64::MAX;
    let mut max_finish = i64::MIN;
    let mut execs: Vec<String> = vec![];
    let events: Vec<String> = api
        .iter()
        .map(|t| {
            let launch = t.launch_time;
            let finish = t.duration.map(|d| launch + d).unwrap_or(now);
            min_launch = min_launch.min(launch);
            max_finish = max_finish.max(finish);
            if !execs.contains(&t.executor_id) {
                execs.push(t.executor_id.clone());
            }
            let total = (finish - launch).max(1) as f64;
            let m = t.task_metrics.clone().unwrap_or_default();
            let deser = m.executor_deserialize_time as f64;
            let ser = m.result_serialization_time as f64;
            let shuffle_read = m.shuffle_fetch_wait_time as f64;
            let shuffle_write = (m.shuffle_write_time / 1_000_000) as f64;
            let getting = t.getting_result_time as f64;
            let delay = t.scheduler_delay as f64;
            let compute = (total - deser - ser - shuffle_read - shuffle_write - getting - delay).max(0.0);
            let p = |v: f64| v / total * 100.0;
            let class = match t.status.as_str() {
                "SUCCESS" => "succeeded",
                "FAILED" => "failed",
                "KILLED" => "killed",
                "RUNNING" => "running",
                _ => "",
            };
            format!(
                "{{'className': 'task task-assignment-timeline-object','group': '{exec}','content': '<div class=\"task-assignment-timeline-content\" data-toggle=\"tooltip\" data-placement=\"top\" data-html=\"true\" data-container=\"body\" data-title=\"Task {idx} (attempt {att})<br>Status: {status}<br>Launch Time: {lt}{ft}<br>Scheduler Delay: {sd} ms<br>Task Deserialization Time: {dt}<br>Shuffle Read Time: {srt}<br>Executor Computing Time: {ct}<br>Shuffle Write Time: {swt}<br>Result Serialization Time: {rst}<br>Getting Result Time: {grt}\"><svg class=\"task-assignment-timeline-duration-bar\"><rect class=\"scheduler-delay-proportion\" x=\"0%\" y=\"0px\" height=\"26px\" width=\"{p1}%\"></rect><rect class=\"deserialization-time-proportion\" x=\"{p1}%\" y=\"0px\" height=\"26px\" width=\"{p2}%\"></rect><rect class=\"shuffle-read-time-proportion\" x=\"{x3}%\" y=\"0px\" height=\"26px\" width=\"{p3}%\"></rect><rect class=\"executor-runtime-proportion\" x=\"{x4}%\" y=\"0px\" height=\"26px\" width=\"{p4}%\"></rect><rect class=\"shuffle-write-time-proportion\" x=\"{x5}%\" y=\"0px\" height=\"26px\" width=\"{p5}%\"></rect><rect class=\"serialization-time-proportion\" x=\"{x6}%\" y=\"0px\" height=\"26px\" width=\"{p6}%\"></rect><rect class=\"getting-result-time-proportion\" x=\"{x7}%\" y=\"0px\" height=\"26px\" width=\"{p7}%\"></rect></svg></div>','start': new Date({launch}),'end': new Date({finish}), 'classes': '{class}'}}",
                exec = esc(&t.executor_id),
                idx = t.index,
                att = t.attempt,
                status = t.status,
                lt = ui_format_date(launch),
                ft = if t.duration.is_some() { format!("<br>Finish Time: {}", ui_format_date(finish)) } else { String::new() },
                sd = t.scheduler_delay,
                dt = ui_format_duration(m.executor_deserialize_time),
                srt = ui_format_duration(shuffle_read as i64),
                ct = ui_format_duration(compute as i64),
                swt = ui_format_duration(shuffle_write as i64),
                rst = ui_format_duration(m.result_serialization_time),
                grt = ui_format_duration(t.getting_result_time),
                p1 = p(delay),
                p2 = p(deser),
                x3 = p(delay + deser),
                p3 = p(shuffle_read),
                x4 = p(delay + deser + shuffle_read),
                p4 = p(compute),
                x5 = p(delay + deser + shuffle_read + compute),
                p5 = p(shuffle_write),
                x6 = p(delay + deser + shuffle_read + compute + shuffle_write),
                p6 = p(ser),
                x7 = p(delay + deser + shuffle_read + compute + shuffle_write + ser),
                p7 = p(getting),
            )
        })
        .collect();
    let groups: Vec<String> = execs
        .iter()
        .map(|e| {
            let host = st.executors.get(e).map(|x| x.host()).unwrap_or_default();
            format!("{{'id': '{0}', 'content': '{0} / {1}'}}", esc(e), esc(&host))
        })
        .collect();
    format!(
        r###"<span class="expand-task-assignment-timeline"><span class="expand-task-assignment-timeline-arrow arrow-closed"></span><a data-toggle="tooltip" title="Shows when tasks started and ended on each executor, broken down by the time spent in each phase." data-placement="top">Event Timeline</a></span><div id="task-assignment-timeline" class="collapsed"><div class="control-panel"><div id="task-assignment-timeline-zoom-lock"><input type="checkbox"></input><span>Enable zooming</span></div><div><input type="checkbox" class="toggle-scheduler-delay" checked="checked"></input><span class="legend-scheduler-delay">Scheduler Delay</span></div><div><input type="checkbox" class="toggle-deserialization-time" checked="checked"></input><span class="legend-deserialization-time">Task Deserialization Time</span></div><div><input type="checkbox" class="toggle-shuffle-read-time" checked="checked"></input><span class="legend-shuffle-read-time">Shuffle Read Time</span></div><div><input type="checkbox" class="toggle-executor-runtime" checked="checked"></input><span class="legend-executor-runtime">Executor Computing Time</span></div><div><input type="checkbox" class="toggle-shuffle-write-time" checked="checked"></input><span class="legend-shuffle-write-time">Shuffle Write Time</span></div><div><input type="checkbox" class="toggle-serialization-time" checked="checked"></input><span class="legend-serialization-time">Result Serialization Time</span></div><div><input type="checkbox" class="toggle-getting-result-time" checked="checked"></input><span class="legend-getting-result-time">Getting Result Time</span></div></div></div><script type="text/javascript">drawTaskAssignmentTimeline([{}], [{}], {min_launch}, {max_finish}, {});</script>"###,
        groups.join(","),
        events.join(","),
        tz_offset_minutes()
    )
}

// ------------------------------------------------------- storage/env/execs

pub fn storage_page(ctx: &Ctx) -> String {
    let st = &ctx.app.store;
    let rdds: Vec<&RddStorageInfo> = st.rdds.values().filter(|r| r.num_cached_partitions > 0).collect();
    let content = if rdds.is_empty() {
        String::new()
    } else {
        let rows: Vec<String> = rdds
            .iter()
            .map(|r| {
                format!(
                    r###"<tr><td>{id}</td><td><a href="{base}/storage/rdd/?id={id}">{name}</a></td><td>{lvl}</td><td>{cp}</td><td>{frac}%</td><td sorttable_customkey="{m}">{ms}</td><td sorttable_customkey="{d}">{ds}</td></tr>"###,
                    id = r.id,
                    base = ctx.base,
                    name = esc(&r.name),
                    lvl = esc(&r.storage_level),
                    cp = r.num_cached_partitions,
                    frac = (r.num_cached_partitions as f64 * 100.0 / r.num_partitions.max(1) as f64).floor() as i64,
                    m = r.memory_used,
                    ms = bytes_to_string(r.memory_used),
                    d = r.disk_used,
                    ds = bytes_to_string(r.disk_used),
                )
            })
            .collect();
        collapsible(
            "rdds",
            "rdds",
            "RDDs",
            &table(&["ID", "RDD Name", "Storage Level", "Cached Partitions", "Fraction Cached", "Size in Memory", "Size on Disk"], &rows, "storage-by-rdd-table"),
        )
    };
    header_page(ctx, "Storage", &content, Tab::Storage, false, false)
}

pub fn rdd_page(ctx: &Ctx, q: &Query) -> String {
    let st = &ctx.app.store;
    let id = q_first(q, "id").and_then(|v| v.parse::<i32>().ok()).unwrap_or(-1);
    let Some(r) = st.rdds.get(&id) else {
        return header_page(ctx, &format!("RDD Storage Info for {id}"), "<div><p>No information to display</p></div>", Tab::Storage, false, false);
    };
    let summary = format!(
        r###"<div><ul class="list-unstyled"><li><strong>Storage Level:</strong> {}</li><li><strong>Cached Partitions:</strong> {}</li><li><strong>Total Partitions:</strong> {}</li><li><strong>Memory Size:</strong> {}</li><li><strong>Disk Size:</strong> {}</li></ul></div>"###,
        esc(&r.storage_level),
        r.num_cached_partitions,
        r.num_partitions,
        bytes_to_string(r.memory_used),
        bytes_to_string(r.disk_used)
    );
    let dist_rows: Vec<String> = r
        .data_distribution
        .clone()
        .unwrap_or_default()
        .iter()
        .map(|d| {
            format!(
                "<tr><td>{}</td><td>{} ({} Remaining)</td><td>{}</td></tr>",
                esc(&d.address),
                bytes_to_string(d.memory_used),
                bytes_to_string(d.memory_remaining),
                bytes_to_string(d.disk_used)
            )
        })
        .collect();
    let part_rows: Vec<String> = r
        .partitions
        .clone()
        .unwrap_or_default()
        .iter()
        .map(|p| {
            format!(
                "<tr><td>{}</td><td>{}</td><td sorttable_customkey=\"{}\">{}</td><td sorttable_customkey=\"{}\">{}</td><td>{}</td></tr>",
                esc(&p.block_name),
                esc(&p.storage_level),
                p.memory_used,
                bytes_to_string(p.memory_used),
                p.disk_used,
                bytes_to_string(p.disk_used),
                esc(&p.executors.join(" "))
            )
        })
        .collect();
    let content = format!(
        "{summary}<div><h4>Data Distribution on {} Executors</h4>{}</div><div><h4>{} Partitions</h4>{}</div>",
        dist_rows.len(),
        table(&["Host", "On Heap Memory Usage", "Disk Usage"], &dist_rows, "rdd-storage-by-worker-table"),
        part_rows.len(),
        table(&["Block Name", "Storage Level", "Size in Memory", "Size on Disk", "Executors"], &part_rows, "rdd-storage-by-block-table")
    );
    header_page(ctx, &format!("RDD Storage Info for {}", r.name), &content, Tab::Storage, false, false)
}

pub fn environment_page(ctx: &Ctx) -> String {
    let st = &ctx.app.store;
    let env = st.environment.clone().unwrap_or_default();
    let re = ctx.provider.conf.redaction_regex();
    let redact = |kvs: &[(String, String)]| -> Vec<(String, String)> {
        let mut v: Vec<(String, String)> = kvs
            .iter()
            .map(|(k, val)| match &re {
                Some(r) if r.is_match(k) || r.is_match(val) => (k.clone(), "*********(redacted)".into()),
                _ => (k.clone(), val.clone()),
            })
            .collect();
        v.sort_by(|a, b| crate::api::java_str_cmp(&a.0, &b.0));
        v
    };
    let kv_table = |h: &[&str], rows: &[(String, String)], id: &str| -> String {
        let r: Vec<String> = rows.iter().map(|(k, v)| format!("<tr><td>{}</td><td>{}</td></tr>", esc(k), esc(v))).collect();
        table(h, &r, id)
    };
    let runtime = vec![
        ("Java Version".to_string(), env.java_version.clone().unwrap_or_default()),
        ("Java Home".to_string(), env.java_home.clone().unwrap_or_default()),
        ("Scala Version".to_string(), env.scala_version.clone().unwrap_or_default()),
    ];
    let mut cp = env.classpath_entries.clone();
    cp.sort_by(|a, b| crate::api::java_str_cmp(&a.0, &b.0));
    let rp_rows: Vec<String> = st
        .resource_profiles
        .values()
        .map(|rp| {
            let ex: Vec<String> = rp
                .executor_resources
                .iter()
                .map(|(k, r)| format!("{k}: [name: {}, amount: {}, script: {}, vendor: {}]", r.name, r.amount_long, r.discovery_script, r.vendor))
                .collect();
            let tk: Vec<String> =
                rp.task_resources.iter().map(|(k, r)| format!("{k}: [name: {}, amount: {}]", r.name, crate::compat::javafmt::java_double_to_string(r.amount_double))).collect();
            format!("<tr><td>{}</td><td>{}</td><td>{}</td></tr>", rp.id, esc(&ex.join(", ")), esc(&tk.join(", ")))
        })
        .collect();
    let sections = [
        ("runtime", "Runtime Information", kv_table(&["Name", "Value"], &runtime, "runtime-table")),
        ("sparkProperties", "Spark Properties", kv_table(&["Name", "Value"], &redact(&env.spark_properties), "spark-properties-table")),
        (
            "resourceProfiles",
            "Resource Profiles",
            table(&["Resource Profile Id", "Resource Profile Contents"], &rp_rows, "resource-profiles-table"),
        ),
        ("hadoopProperties", "Hadoop Properties", kv_table(&["Name", "Value"], &redact(&env.hadoop_properties), "hadoop-properties-table")),
        ("systemProperties", "System Properties", kv_table(&["Name", "Value"], &redact(&env.system_properties), "system-properties-table")),
        ("metricsProperties", "Metrics Properties", kv_table(&["Name", "Value"], &redact(&env.metrics_properties), "metrics-properties-table")),
        ("classpathEntries", "Classpath Entries", kv_table(&["Resource", "Source"], &cp, "classpath-entries-table")),
    ];
    let mut content = String::new();
    for (key, title, tbl) in sections {
        content += &collapsible(key, key, title, &tbl);
    }
    header_page(ctx, "Environment", &content, Tab::Environment, false, false)
}

pub fn executors_page(ctx: &Ctx) -> String {
    let _ = executor_list(&ctx.app.store, false);
    let content = r###"<div id="active-executors"></div><script type="module" src="/static/utils.js"></script><script type="module" src="/static/executorspage.js"></script><script type="module">import {setThreadDumpEnabled, setHeapHistogramEnabled} from "/static/executorspage.js";

setThreadDumpEnabled(false);
setHeapHistogramEnabled(false)
</script>"###;
    header_page(ctx, "Executors", content, Tab::Executors, false, true)
}

// --------------------------------------------------------------------- SQL

pub fn sql_list(ctx: &Ctx) -> String {
    let st = &ctx.app.store;
    let now = now_ms();
    let mut running = vec![];
    let mut completed = vec![];
    let mut failed = vec![];
    for e in st.sql_executions.values().rev() {
        match e.execution_status() {
            "RUNNING" => running.push(e),
            "FAILED" => failed.push(e),
            _ => completed.push(e),
        }
    }
    let row = |e: &crate::status::sql::SqlExecutionUiData| -> String {
        let duration = e.completion_time.unwrap_or(now) - e.submission_time;
        let jobs = |s: JobStatus| -> String {
            let mut ids: Vec<i32> = e.jobs.entries.iter().filter(|(_, x)| *x == s).map(|(i, _)| *i).collect();
            ids.sort();
            ids.iter().map(|i| format!(r###"<a href="{}/jobs/job/?id={i}">[{i}]</a>"###, ctx.base)).collect::<Vec<_>>().join(" ")
        };
        let desc = e.description.clone().unwrap_or_default();
        format!(
            r###"<tr><td sorttable_customkey="{id}">{id}</td><td>{root}</td><td><span class="description-input">{desc}</span> <a href="{base}/SQL/execution/?id={id}" class="name-link">{desc}</a></td><td sorttable_customkey="{sub}">{subf}</td><td sorttable_customkey="{duration}">{durf}</td><td>{jr}{js}{jf}</td></tr>"###,
            id = e.execution_id,
            root = e.root_execution_id,
            desc = esc(&desc),
            base = ctx.base,
            sub = e.submission_time,
            subf = ui_format_date(e.submission_time),
            durf = ui_format_duration(duration),
            jr = jobs(JobStatus::Running),
            js = jobs(JobStatus::Succeeded),
            jf = jobs(JobStatus::Failed),
        )
    };
    let mut content = String::from(r###"<div><ul class="list-unstyled">"###);
    for (n, label, anchor) in [(running.len(), "Running Queries", "running"), (completed.len(), "Completed Queries", "completed"), (failed.len(), "Failed Queries", "failed")] {
        if n > 0 {
            content += &format!(r##"<li id="{anchor}-execution-summary"><a href="#{anchor}-execution-table"><strong>{label}:</strong></a> {n}</li>"##);
        }
    }
    content += "</ul></div>";
    let headers = ["ID", "Query ID", "Description", "Submitted", "Duration", "Job IDs"];
    for (list, title, key) in [(&running, "Running Queries", "runningExecutions"), (&completed, "Completed Queries", "completedExecutions"), (&failed, "Failed Queries", "failedExecutions")] {
        if !list.is_empty() {
            let rows: Vec<String> = list.iter().map(|e| row(e)).collect();
            content += &collapsible(&format!("{}-execution-table", key.trim_end_matches("Executions")), key, &format!("{title} ({})", list.len()), &table(&headers, &rows, &format!("{key}-table")));
        }
    }
    header_page(ctx, "SQL / DataFrame", &content, Tab::Sql, false, false)
}

pub fn sql_execution(ctx: &Ctx, q: &Query) -> String {
    let st = &ctx.app.store;
    let id = q_first(q, "id").and_then(|v| v.parse::<i64>().ok()).unwrap_or(-1);
    let Some(e) = st.sql_executions.get(&id) else {
        return header_page(ctx, &format!("Details for Query {id}"), &format!("<div id=\"no-info\">No information to display for query {id}</div>"), Tab::Sql, false, false);
    };
    let now = now_ms();
    let jobs = |s: JobStatus, label: &str| -> String {
        let mut ids: Vec<i32> = e.jobs.entries.iter().filter(|(_, x)| *x == s).map(|(i, _)| *i).collect();
        ids.sort();
        if ids.is_empty() {
            return String::new();
        }
        format!(
            "<li><strong>{label} Jobs:</strong> {}</li>",
            ids.iter().map(|i| format!(r###"<a href="{}/jobs/job/?id={i}">{i}</a>"###, ctx.base)).collect::<Vec<_>>().join(" ")
        )
    };
    let summary = format!(
        r###"<div><ul class="list-unstyled"><li><strong>Submitted Time: </strong>{}</li><li><strong>Duration: </strong>{}</li>{}{}{}</ul></div>"###,
        ui_format_date(e.submission_time),
        ui_format_duration(e.completion_time.unwrap_or(now) - e.submission_time),
        jobs(JobStatus::Running, "Running"),
        jobs(JobStatus::Succeeded, "Succeeded"),
        jobs(JobStatus::Failed, "Failed")
    );
    let empty = std::collections::HashMap::new();
    let metrics = e.metric_values.as_ref().unwrap_or(&empty);
    let dot = st.sql_graphs.get(&id).map(|g| g.make_dot_file(metrics)).unwrap_or_default();
    let plan = format!(
        r###"<div><div><span style="cursor: pointer;" onclick="clickPhysicalPlanDetails();"><span id="physical-plan-details-arrow" class="arrow-closed"></span><a>Details</a></span></div><div id="physical-plan-details" style="display: none;"><pre>{}</pre></div></div><script>function clickPhysicalPlanDetails() {{ $('#physical-plan-details').toggle(); $('#physical-plan-details-arrow').toggleClass('arrow-open').toggleClass('arrow-closed'); }}</script>"###,
        esc(e.physical_plan_description.as_deref().unwrap_or(""))
    );
    let configs = if e.modified_configs.is_empty() {
        String::new()
    } else {
        let rows: Vec<String> = e.modified_configs.iter().map(|(k, v)| format!("<tr><td>{}</td><td>{}</td></tr>", esc(k), esc(v))).collect();
        collapsible("sql-properties", "sqlProperties", "SQL / DataFrame Properties", &table(&["Name", "Value"], &rows, "sql-properties-table"))
    };
    let content = format!(
        r###"{summary}<div><div><span style="cursor: pointer;" onclick="togglePlanViz();"><span id="plan-viz-graph-arrow" class="arrow-open"></span><a>Plan Visualization</a></span></div><div id="plan-viz-graph"><div><input type="checkbox" id="stageId-and-taskId-checkbox"></input><span>Show the Stage ID and Task ID that corresponds to the max metric</span></div></div><div id="plan-viz-metadata" style="display:none"><div class="dot-file">{}</div></div><link rel="stylesheet" href="/static/sql/spark-sql-viz.css" type="text/css"/><script src="/static/d3.min.js"></script><script src="/static/dagre-d3.min.js"></script><script src="/static/graphlib-dot.min.js"></script><script src="/static/sql/spark-sql-viz.js"></script><script>$(function() {{ if (shouldRenderPlanViz()) {{ renderPlanViz(); }} }})</script></div>{plan}{configs}"###,
        esc(&dot)
    );
    header_page(ctx, &format!("Details for Query {id}"), &content, Tab::Sql, false, false)
}
