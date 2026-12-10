//! Web UI: the history listing page and per-application pages, rendered with
//! the same markup, CSS and JavaScript as Spark's own UI.

pub mod assets;
mod pages;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, HeaderValue, Response};

use crate::api::{q_first, Query};
use crate::provider::{HistoryProvider, LoadedApp};

pub fn esc(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => o.push_str("&amp;"),
            '<' => o.push_str("&lt;"),
            '>' => o.push_str("&gt;"),
            '"' => o.push_str("&quot;"),
            '\'' => o.push_str("&#39;"),
            c => o.push(c),
        }
    }
    o
}

pub fn html(body: String) -> Response<Body> {
    Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("text/html;charset=utf-8"))
        .body(Body::from(format!("<!DOCTYPE html>{body}")))
        .unwrap()
}

fn redirect(to: &str) -> Response<Body> {
    Response::builder().status(302).header(header::LOCATION, to).body(Body::empty()).unwrap()
}

fn not_found(msg: &str) -> Response<Body> {
    Response::builder()
        .status(404)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("text/html;charset=utf-8"))
        .body(Body::from(format!(
            "<!DOCTYPE html><html><head><title>Not Found</title><link rel=\"stylesheet\" href=\"/static/bootstrap.min.css\"></head><body><div class=\"container-fluid\"><div class=\"row-fluid\"><h3>{}</h3></div></div></body></html>",
            esc(msg)
        )))
        .unwrap()
}

pub fn route(p: &Arc<HistoryProvider>, path: &str, q: &Query) -> Response<Body> {
    if let Some(rest) = path.strip_prefix("/static/") {
        return match assets::get(rest) {
            Some((bytes, mime)) => Response::builder()
                .status(200)
                .header(header::CONTENT_TYPE, mime)
                .header(header::CACHE_CONTROL, "max-age=3600")
                .body(Body::from(bytes))
                .unwrap(),
            None => not_found("Resource not found"),
        };
    }
    if path == "/" || path.is_empty() {
        let incomplete = q_first(q, "showIncomplete").map(|v| v.eq_ignore_ascii_case("true")).unwrap_or(false);
        return html(pages::history_page(p, incomplete));
    }
    if path == "/history" || path == "/history/" {
        return redirect("/");
    }
    let Some(rest) = path.strip_prefix("/history/") else {
        return not_found("Not Found");
    };
    let segs: Vec<&str> = rest.split('/').collect();
    let app_id = segs[0];
    let Some(listing) = p.app_listing(app_id) else {
        return not_found(&format!("Application {app_id} not found."));
    };
    // optional attempt id segment
    let (attempt, tail): (Option<&str>, Vec<&str>) = match segs.get(1) {
        Some(s) if listing.attempts.iter().any(|a| a.info.attempt_id.as_deref() == Some(*s)) => (Some(*s), segs[2..].to_vec()),
        _ => (None, segs[1..].to_vec()),
    };
    if attempt.is_none() && listing.attempts.iter().all(|a| a.info.attempt_id.is_some()) {
        // apps with attempt ids are reached through /history/{app}/{attempt}
        if let Some(a) = listing.attempts.first().and_then(|a| a.info.attempt_id.clone()) {
            return redirect(&format!("/history/{app_id}/{a}/jobs/"));
        }
    }
    let base = match attempt {
        Some(a) => format!("/history/{app_id}/{a}"),
        None => format!("/history/{app_id}"),
    };
    let tail: Vec<&str> = tail.into_iter().filter(|s| !s.is_empty()).collect();
    if tail.is_empty() {
        return redirect(&format!("{base}/jobs/"));
    }
    let Some(app) = p.get_app(app_id, attempt) else {
        return not_found(&format!("Application {app_id} not found."));
    };
    let ctx = pages::Ctx { app: &app, base: &base, provider: p };
    match tail.as_slice() {
        ["jobs"] => html(pages::all_jobs(&ctx)),
        ["jobs", "job"] => html(pages::job_page(&ctx, q)),
        ["stages"] => html(pages::all_stages(&ctx)),
        ["stages", "stage"] => html(pages::stage_page(&ctx, q)),
        ["stages", "pool"] => html(pages::pool_page(&ctx, q)),
        ["storage"] => html(pages::storage_page(&ctx)),
        ["storage", "rdd"] => html(pages::rdd_page(&ctx, q)),
        ["environment"] => html(pages::environment_page(&ctx)),
        ["executors"] => html(pages::executors_page(&ctx)),
        ["SQL"] if has_sql(&app) => html(pages::sql_list(&ctx)),
        ["SQL", "execution"] if has_sql(&app) => html(pages::sql_execution(&ctx, q)),
        _ => not_found("Not Found"),
    }
}

pub fn has_sql(app: &LoadedApp) -> bool {
    !app.store.sql_executions.is_empty()
}
