//! HTTP server: routes `/api/v1` (Spark-compatible), `/v2`, `/metrics`,
//! `/healthz` and `/readyz`, the new web UI and the classic Spark UI (under
//! `/classic`).
//!
//! Behind a reverse proxy that serves Ember under a path prefix, set
//! `spark.ui.proxyBase` (or `APPLICATION_WEB_PROXY_BASE`, or send
//! `X-Forwarded-Context`, as for Spark): every link, redirect and asset URL
//! the server emits gets the prefix, and requests are accepted with or
//! without it, so the proxy may strip it or pass it through.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, Response, StatusCode, header};

use crate::access::{Access, Scope};
use crate::api::{self, ApiError, ApiResult, Query};
use crate::provider::HistoryProvider;

/// What every request shares.
pub struct Server {
    pub p: Arc<HistoryProvider>,
    access: Access,
    /// configured path prefix, without a trailing slash ("" for none)
    base: String,
    /// how long a scan may run before /healthz reports the server stuck
    scan_stall: Duration,
    expensive: Arc<tokio::sync::Semaphore>,
    searches: Arc<tokio::sync::Semaphore>,
}

/// A usable path prefix: absolute, no trailing slash, plain characters only
/// (it is written into HTML and JavaScript).
fn clean_base(s: &str) -> Option<String> {
    let s = s.trim().trim_end_matches('/');
    if s.is_empty() {
        return Some(String::new());
    }
    let ok = s.starts_with('/') && !s.contains("//") && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"/-_.~".contains(&b));
    ok.then(|| s.to_string())
}

impl Server {
    pub fn new(p: Arc<HistoryProvider>) -> Server {
        let configured = p.conf.get("spark.ui.proxyBase").map(String::from).or_else(|| std::env::var("APPLICATION_WEB_PROXY_BASE").ok()).unwrap_or_default();
        let base = clean_base(&configured).unwrap_or_else(|| {
            tracing::warn!("ignoring spark.ui.proxyBase {configured:?}: expected a path such as /spark-history");
            String::new()
        });
        let scan_stall = p.conf.get_duration("ember.health.scanStallTimeout", Duration::from_secs(1800));
        let slots = |key, default| Arc::new(tokio::sync::Semaphore::new(p.conf.get_usize(key, default).clamp(1, 1024)));
        Server {
            expensive: slots("ember.api.maxConcurrent", 16),
            searches: slots("ember.queries.maxConcurrent", 4),
            access: Access::from_conf(&p.conf), base, scan_stall, p,
        }
    }

    /// The prefix for one request: configured, else a Knox-style
    /// `X-Forwarded-Context` header (Spark's `UIUtils.uiRoot`).
    fn base_for(&self, h: &axum::http::HeaderMap) -> String {
        if !self.base.is_empty() {
            return self.base.clone();
        }
        h.get("x-forwarded-context").and_then(|v| v.to_str().ok()).and_then(clean_base).unwrap_or_default()
    }
}

fn strip_base<'a>(path: &'a str, base: &str) -> &'a str {
    if base.is_empty() {
        return path;
    }
    match path.strip_prefix(base) {
        Some("") => "/",
        Some(rest) if rest.starts_with('/') => rest,
        _ => path,
    }
}

/// Puts the prefix on a redirect the router produced.
fn rebase_location(mut r: Response<Body>, base: &str) -> Response<Body> {
    if base.is_empty() {
        return r;
    }
    if let Some(loc) = r.headers().get(header::LOCATION).and_then(|v| v.to_str().ok())
        && loc.starts_with('/')
        && !loc.starts_with(&format!("{base}/"))
        && let Ok(v) = HeaderValue::from_str(&format!("{base}{loc}"))
    {
        r.headers_mut().insert(header::LOCATION, v);
    }
    r
}

static QUERY: OnceLock<Option<ember_query::QueryEngine>> = OnceLock::new();

pub fn parse_query(raw: Option<&str>) -> Query {
    match raw {
        None => vec![],
        Some(q) => form_urlencoded::parse(q.as_bytes()).map(|(k, v)| (k.into_owned(), v.into_owned())).collect(),
    }
}

async fn dispatch(State(s): State<Arc<Server>>, req: Request) -> Response<Body> {
    let base = s.base_for(req.headers());
    let path = strip_base(req.uri().path(), &base).to_string();
    let query = parse_query(req.uri().query());
    match path.as_str() {
        "/healthz" => return healthz(&s),
        "/readyz" => return readyz(&s),
        _ => {}
    }
    let viewer = s.access.viewer(req.headers());
    if s.access.missing_identity(&viewer, &path) {
        return crate::access::unauthenticated();
    }
    if path == "/v2/sql" || path == "/v2/sql/schema" {
        // the console reads every application's data: admins only, a check
        // that never loads anything, so it can run here
        let denied = Scope::new(&s.p, &s.access.policy, viewer).gate(&path, &query);
        if let Some(r) = denied {
            return r;
        }
        return sql(&s.p, &path, req).await;
    }
    // The web UI's own files need no application data: they never wait behind
    // replays. (An engine's page does for viewers whose access to that engine
    // has to be checked first.)
    let scope_free = !path.starts_with("/history/") || s.access.policy.is_admin(&viewer);
    if crate::webui::enabled() && is_ui_path(&path) && scope_free {
        return crate::webui::serve(&path, &base, req.headers());
    }
    // Queue asynchronously before allocating blocking threads. A disconnected
    // caller must not release a permit while its replay is still running.
    let pool = if path == "/v2/queries" || path.starts_with("/v2/query-runs/") {
        Some(&s.searches)
    } else if path.starts_with("/api/") || path.starts_with("/history/") || path.starts_with("/classic/")
        || (path.starts_with("/v2/") && path != "/v2/status") {
        Some(&s.expensive)
    } else {
        None
    };
    let permit = if let Some(pool) = pool {
        match tokio::time::timeout(Duration::from_secs(15), pool.clone().acquire_owned()).await {
            Ok(Ok(permit)) => Some(permit),
            _ => return crate::v2::error(crate::v2::V2Error(StatusCode::SERVICE_UNAVAILABLE, "Server busy. Retry shortly.".into())),
        }
    } else {
        None
    };
    let s2 = s.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let scope = Scope::new(&s2.p, &s2.access.policy, viewer);
        let r = match scope.gate(&path, &query) {
            Some(denied) => denied,
            None => route(&s2.p, &path, &query, &scope, &base),
        };
        rebase_location(r, &base)
    })
    .await
    .unwrap_or_else(|_| Response::builder().status(500).body(Body::from("internal error")).unwrap())
}

/// A path the new web UI serves, not an API, the classic UI or its assets.
fn is_ui_path(path: &str) -> bool {
    !["/api/v1", "/v2", "/metrics", "/classic", "/static"].iter().any(|p| path.strip_prefix(p).is_some_and(|r| r.is_empty() || r.starts_with('/')))
}

/// Liveness: the process answers, and no scan has been stuck (a hung
/// storage call) for longer than `ember.health.scanStallTimeout`.
fn healthz(s: &Server) -> Response<Body> {
    let started = s.p.scan_started_ms.load(std::sync::atomic::Ordering::Relaxed);
    let running_ms = if started > 0 { ember_core::util::now_ms() - started } else { 0 };
    if running_ms > s.scan_stall.as_millis() as i64 {
        return plain(StatusCode::SERVICE_UNAVAILABLE, format!("log directory scan running for {} s\n", running_ms / 1000));
    }
    plain(StatusCode::OK, "ok\n".into())
}

/// Readiness: the first scan of the log directory has finished, so the
/// application list is complete. A scan that could not list the directory
/// still counts (the UI then says why the list is empty) but is reported.
fn readyz(s: &Server) -> Response<Body> {
    // as Spark's history server: ready once the log directory is listed;
    // applications appear as their logs are read
    if !s.p.listing_ready.load(std::sync::atomic::Ordering::Relaxed) {
        return plain(StatusCode::SERVICE_UNAVAILABLE, "the log directory has not been listed yet\n".into());
    }
    match s.p.scan_error.lock().clone() {
        Some(e) => plain(StatusCode::OK, format!("ready; last scan could not list the log directory: {e}\n")),
        None => plain(StatusCode::OK, format!("ready; {} applications\n", s.p.app_count())),
    }
}

fn plain(status: StatusCode, body: String) -> Response<Body> {
    Response::builder().status(status).header(header::CONTENT_TYPE, "text/plain").header(header::CACHE_CONTROL, "no-store").body(Body::from(body)).unwrap()
}

pub fn route(p: &Arc<HistoryProvider>, path: &str, query: &Query, scope: &Scope, base: &str) -> Response<Body> {
    if let Some(rest) = path.strip_prefix("/api/v1")
        && (rest.is_empty() || rest.starts_with('/')) {
            return match api::handle(p, rest, query) {
                Ok(r) => r,
                Err(e) => api::error_response(e, path),
            };
        }
    if let Some(rest) = path.strip_prefix("/v2")
        && (rest.is_empty() || rest.starts_with('/')) {
            return crate::v2::handle(p, rest, query, scope);
        }
    if path == "/metrics" {
        return crate::v2::metrics(p);
    }
    if let Some(rest) = path.strip_prefix("/classic") {
        let rest = if rest.is_empty() { "/" } else { rest };
        return classic(p, rest, query, scope, base);
    }
    // /static/* belongs to the classic UI (its pages use absolute /static paths)
    if path.starts_with("/static/") {
        return crate::ui::route(p, path, query);
    }
    if crate::webui::enabled() {
        return crate::webui::serve(path, base, &Default::default());
    }
    // no new UI built in: the classic UI is the root
    let r = crate::ui::route(p, path, query);
    if base.is_empty() { r } else { rebase_html(r, base) }
}

/// The classic Spark UI, mounted under `/classic`: its root-relative links,
/// redirects and the JS `uiRoot` get the prefix, and its API calls are
/// served from `/classic/api/v1`.
fn classic(p: &Arc<HistoryProvider>, rest: &str, query: &Query, scope: &Scope, base: &str) -> Response<Body> {
    if rest.starts_with("/api/v1") {
        return route(p, rest, query, scope, base);
    }
    let resp = crate::ui::route(p, rest, query);
    let (mut parts, body) = resp.into_parts();
    if let Some(loc) = parts.headers.get(header::LOCATION).and_then(|v| v.to_str().ok())
        && loc.starts_with('/') && !loc.starts_with("/classic/")
            && let Ok(v) = HeaderValue::from_str(&format!("/classic{loc}")) {
                parts.headers.insert(header::LOCATION, v);
            }
    rebase_html(Response::from_parts(parts, body), &format!("{base}/classic"))
}

/// Root-relative links, asset URLs and the JS roots of a classic UI page
/// rewritten under `prefix`.
fn rebase_html(resp: Response<Body>, prefix: &str) -> Response<Body> {
    let (mut parts, body) = resp.into_parts();
    let html = parts.headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).is_some_and(|c| c.starts_with("text/html"));
    if !html {
        return Response::from_parts(parts, body);
    }
    let bytes = tokio::runtime::Handle::current().block_on(axum::body::to_bytes(body, usize::MAX)).unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes)
        .replace("href=\"/", &format!("href=\"{prefix}/"))
        .replace("src=\"/", &format!("src=\"{prefix}/"))
        .replace("from \"/static/", &format!("from \"{prefix}/static/"))
        .replace("setUIRoot('')", &format!("setUIRoot('{prefix}')"))
        .replace("setAppBasePath('/", &format!("setAppBasePath('{prefix}/"))
        .replace(&format!("{prefix}{prefix}/"), &format!("{prefix}/"));
    parts.headers.remove(header::CONTENT_LENGTH);
    Response::from_parts(parts, Body::from(text))
}

/// `path`: the request path without the proxy prefix.
async fn sql(p: &Arc<HistoryProvider>, path: &str, req: Request) -> Response<Body> {
    if p.index.as_ref().is_some_and(|ix| !ix.warehouse_enabled) {
        return crate::v2::error(crate::v2::V2Error(StatusCode::SERVICE_UNAVAILABLE, "SQL console disabled by ember.warehouse.enabled. Query history and SQL compare remain available.".into()));
    }
    let engine = QUERY.get_or_init(|| {
        p.index.as_ref().map(|ix| {
            let default_mb = p.conf.memory_limit_bytes().map(|l| ((l >> 20) as usize * 20 / 100).clamp(128, 1024)).unwrap_or(1024);
            let mb = p.conf.get_usize("ember.query.maxMemoryMb", default_mb);
            ember_query::QueryEngine::new(ix.warehouse.root().to_path_buf(), mb)
        })
    });
    let Some(engine) = engine else {
        return crate::v2::error(crate::v2::V2Error(StatusCode::SERVICE_UNAVAILABLE, "indexing is disabled".into()));
    };
    if path == "/v2/sql/schema" {
        let generation = p.index.as_ref().map(|ix| ix.warehouse.generation()).unwrap_or(0);
        return match engine.schema(generation).await {
            Ok(s) => crate::v2::json(&serde_json::json!(
                s.into_iter().map(|(t, cols)| serde_json::json!({"table": t, "columns": cols.into_iter().map(|(n, ty)| serde_json::json!({"name": n, "type": ty})).collect::<Vec<_>>()})).collect::<Vec<_>>()
            )),
            Err(e) => crate::v2::error(crate::v2::V2Error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
        };
    }
    if req.method() != Method::POST {
        return crate::v2::error(crate::v2::V2Error(StatusCode::METHOD_NOT_ALLOWED, "POST {\"sql\": \"...\"}".into()));
    }
    let max_rows = p.conf.get_usize("ember.query.maxRows", 10_000);
    let timeout = p.conf.get_duration("ember.query.timeout", Duration::from_secs(30));
    let body = match axum::body::to_bytes(req.into_body(), 1 << 20).await {
        Ok(b) => b,
        Err(_) => return crate::v2::error(crate::v2::V2Error(StatusCode::PAYLOAD_TOO_LARGE, "request body over 1 MiB".into())),
    };
    let v: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return crate::v2::error(crate::v2::V2Error(StatusCode::BAD_REQUEST, format!("expected JSON {{\"sql\": ...}}: {e}"))),
    };
    let Some(sql) = v.get("sql").and_then(|s| s.as_str()) else {
        return crate::v2::error(crate::v2::V2Error(StatusCode::BAD_REQUEST, "missing \"sql\"".into()));
    };
    let limit = v.get("limit").and_then(|l| l.as_u64()).map(|l| (l as usize).min(max_rows)).unwrap_or(max_rows.min(1000));
    let generation = p.index.as_ref().map(|ix| ix.warehouse.generation()).unwrap_or(0);
    match engine.query(sql, limit, timeout, generation).await {
        Ok(r) => crate::v2::json(&serde_json::json!({
            "columns": r.columns.iter().map(|(n, t)| serde_json::json!({"name": n, "type": t})).collect::<Vec<_>>(),
            "rows": r.rows,
            "rowCount": r.row_count,
            "truncated": r.truncated,
            "elapsedMs": r.elapsed_ms,
        })),
        Err(e) => crate::v2::error(crate::v2::V2Error(StatusCode::BAD_REQUEST, e.to_string())),
    }
}

pub fn app(p: Arc<HistoryProvider>) -> Router {
    // as Spark's own pages: not to be framed by other sites, types not guessed
    async fn headers(req: Request, next: axum::middleware::Next) -> Response<Body> {
        let mut r = next.run(req).await;
        for (k, v) in [(header::X_CONTENT_TYPE_OPTIONS, "nosniff"), (header::X_FRAME_OPTIONS, "SAMEORIGIN"), (header::REFERRER_POLICY, "same-origin")] {
            r.headers_mut().entry(k).or_insert(HeaderValue::from_static(v));
        }
        r
    }
    Router::new()
        .fallback(dispatch)
        .layer(axum::middleware::from_fn(headers))
        .layer(tower_http::compression::CompressionLayer::new())
        .with_state(Arc::new(Server::new(p)))
}

/// `/api/v1/applications/{id}[/{attempt}]/logs`: zip of the raw event logs.
pub fn event_logs_zip(p: &Arc<HistoryProvider>, app_id: &str, attempt: Option<&str>) -> ApiResult {
    if p.app_info(app_id).is_none() {
        return Err(ApiError::Status(StatusCode::NOT_FOUND, format!("no such app: {app_id}")));
    }
    let readers = p.attempt_reader(app_id, attempt);
    if readers.is_empty() {
        return Err(ApiError::Status(StatusCode::SERVICE_UNAVAILABLE, format!("Event logs are not available for app: {app_id}.")));
    }
    // Written on a thread into a bounded channel and streamed as it is
    // produced, so a multi-GB log never sits in memory. Entries use data
    // descriptors, as Java's ZipOutputStream writes them. A storage error
    // half way ends the download early.
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Vec<u8>>>(8);
    std::thread::Builder::new()
        .name("ember-logs-zip".into())
        .spawn(move || {
            let err_tx = tx.clone();
            let w = ChanWriter { tx, buf: Vec::with_capacity(CHUNK) };
            let r = (|| -> std::io::Result<()> {
                let mut zip = zip::ZipWriter::new_stream(w);
                let opts = zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
                for r in readers {
                    for (name, file) in r.zip_entries() {
                        match file {
                            None => {
                                zip.add_directory(name.trim_end_matches('/'), opts).map_err(std::io::Error::other)?;
                            }
                            Some(f) => {
                                zip.start_file(name, opts).map_err(std::io::Error::other)?;
                                let mut src = r.store.open_at(&f, 0)?;
                                std::io::copy(&mut src, &mut zip)?;
                            }
                        }
                    }
                }
                let mut w = zip.finish().map_err(std::io::Error::other)?.into_inner();
                std::io::Write::flush(&mut w)
            })();
            if let Err(e) = r {
                tracing::warn!("event log download failed: {e}");
                let _ = err_tx.blocking_send(Err(e));
            }
        })
        .map_err(|e| ApiError::Status(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    let name = match attempt {
        Some(a) => format!("eventLogs-{app_id}-{a}.zip"),
        None => format!("eventLogs-{app_id}.zip"),
    };
    Ok(Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"))
        // ids come from the log: keep them from breaking the header
        .header(header::CONTENT_DISPOSITION, format!("attachment; filename={}", name.replace(|c: char| !(c.is_ascii_graphic()) || matches!(c, '"' | ';' | '\\' | '/'), "_")))
        .body(Body::from_stream(ChanStream(rx)))
        .unwrap())
}

const CHUNK: usize = 256 << 10;

/// A writer that sends what is written, in chunks, to a channel.
struct ChanWriter {
    tx: tokio::sync::mpsc::Sender<std::io::Result<Vec<u8>>>,
    buf: Vec<u8>,
}

impl std::io::Write for ChanWriter {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(b);
        if self.buf.len() >= CHUNK {
            self.flush()?;
        }
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if !self.buf.is_empty() {
            let chunk = std::mem::replace(&mut self.buf, Vec::with_capacity(CHUNK));
            // the client went away: stop writing
            self.tx.blocking_send(Ok(chunk)).map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))?;
        }
        Ok(())
    }
}

struct ChanStream(tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>);

impl futures_core::Stream for ChanStream {
    type Item = std::io::Result<Vec<u8>>;

    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}
