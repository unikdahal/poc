//! HTTP server: routes `/api/v1` (Spark-compatible), `/v2`, `/metrics`, the
//! new web UI and the classic Spark UI (under `/classic`).

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, Response, StatusCode, header};

use crate::api::{self, ApiError, ApiResult, Query};
use crate::provider::HistoryProvider;

static QUERY: OnceLock<Option<ember_query::QueryEngine>> = OnceLock::new();

pub fn parse_query(raw: Option<&str>) -> Query {
    match raw {
        None => vec![],
        Some(q) => form_urlencoded::parse(q.as_bytes()).map(|(k, v)| (k.into_owned(), v.into_owned())).collect(),
    }
}

async fn dispatch(State(p): State<Arc<HistoryProvider>>, req: Request) -> Response<Body> {
    let path = req.uri().path().to_string();
    let query = parse_query(req.uri().query());
    if path == "/v2/sql" || path == "/v2/sql/schema" {
        return sql(&p, req).await;
    }
    let p2 = p.clone();
    tokio::task::spawn_blocking(move || route(&p2, &path, &query))
        .await
        .unwrap_or_else(|_| Response::builder().status(500).body(Body::from("internal error")).unwrap())
}

pub fn route(p: &Arc<HistoryProvider>, path: &str, query: &Query) -> Response<Body> {
    if let Some(rest) = path.strip_prefix("/api/v1") {
        if rest.is_empty() || rest.starts_with('/') {
            return match api::handle(p, rest, query) {
                Ok(r) => r,
                Err(e) => api::error_response(e, path),
            };
        }
    }
    if let Some(rest) = path.strip_prefix("/v2") {
        if rest.is_empty() || rest.starts_with('/') {
            return crate::v2::handle(p, rest, query);
        }
    }
    if path == "/metrics" {
        return crate::v2::metrics(p);
    }
    if let Some(rest) = path.strip_prefix("/classic") {
        let rest = if rest.is_empty() { "/" } else { rest };
        return classic(p, rest, query);
    }
    // /static/* belongs to the classic UI (its pages use absolute /static paths)
    if path.starts_with("/static/") {
        return crate::ui::route(p, path, query);
    }
    if crate::webui::enabled() {
        return crate::webui::serve(path);
    }
    crate::ui::route(p, path, query)
}

/// The classic Spark UI, mounted under `/classic`: its root-relative links,
/// redirects and the JS `uiRoot` get the prefix, and its API calls are
/// served from `/classic/api/v1`.
fn classic(p: &Arc<HistoryProvider>, rest: &str, query: &Query) -> Response<Body> {
    if rest.starts_with("/api/v1") {
        return route(p, rest, query);
    }
    let resp = crate::ui::route(p, rest, query);
    let (mut parts, body) = resp.into_parts();
    if let Some(loc) = parts.headers.get(header::LOCATION).and_then(|v| v.to_str().ok()) {
        if loc.starts_with('/') && !loc.starts_with("/classic/") {
            if let Ok(v) = HeaderValue::from_str(&format!("/classic{loc}")) {
                parts.headers.insert(header::LOCATION, v);
            }
        }
    }
    let html = parts.headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).is_some_and(|c| c.starts_with("text/html"));
    if !html {
        return Response::from_parts(parts, body);
    }
    let bytes = tokio::runtime::Handle::current().block_on(axum::body::to_bytes(body, usize::MAX)).unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes)
        .replace("href=\"/", "href=\"/classic/")
        .replace("src=\"/", "src=\"/classic/")
        .replace("from \"/static/", "from \"/classic/static/")
        .replace("setUIRoot('')", "setUIRoot('/classic')")
        .replace("setAppBasePath('/", "setAppBasePath('/classic/")
        .replace("/classic/classic/", "/classic/");
    parts.headers.remove(header::CONTENT_LENGTH);
    Response::from_parts(parts, Body::from(text))
}

async fn sql(p: &Arc<HistoryProvider>, req: Request) -> Response<Body> {
    let engine = QUERY.get_or_init(|| {
        p.index.as_ref().map(|ix| {
            let mb = p.conf.get_usize("ember.query.maxMemoryMb", 1024);
            ember_query::QueryEngine::new(ix.warehouse.root().to_path_buf(), mb)
        })
    });
    let Some(engine) = engine else {
        return crate::v2::error(crate::v2::V2Error(StatusCode::SERVICE_UNAVAILABLE, "indexing is disabled".into()));
    };
    if req.uri().path() == "/v2/sql/schema" {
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
    Router::new()
        .fallback(dispatch)
        .layer(tower_http::compression::CompressionLayer::new())
        .with_state(p)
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
        .header(header::CONTENT_DISPOSITION, format!("attachment; filename={name}"))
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
