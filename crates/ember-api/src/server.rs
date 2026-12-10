//! HTTP server: routes `/api/v1`, the web UI and static assets.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderValue, Response, StatusCode};
use axum::Router;

use crate::api::{self, ApiError, ApiResult, Query};
use crate::provider::HistoryProvider;

pub fn parse_query(raw: Option<&str>) -> Query {
    match raw {
        None => vec![],
        Some(q) => form_urlencoded::parse(q.as_bytes()).map(|(k, v)| (k.into_owned(), v.into_owned())).collect(),
    }
}

async fn dispatch(State(p): State<Arc<HistoryProvider>>, req: Request) -> Response<Body> {
    let path = req.uri().path().to_string();
    let query = parse_query(req.uri().query());
    let p2 = p.clone();
    tokio::task::spawn_blocking(move || route(&p2, &path, &query)).await.unwrap_or_else(|_| {
        Response::builder().status(500).body(Body::from("internal error")).unwrap()
    })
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
    crate::ui::route(p, path, query)
}

pub fn app(p: Arc<HistoryProvider>) -> Router {
    Router::new().fallback(dispatch).with_state(p)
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
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = zip::ZipWriter::new(&mut buf);
        let opts = zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
        for r in readers {
            for (name, file) in r.zip_entries() {
                match file {
                    None => {
                        let _ = zip.add_directory(name.trim_end_matches('/'), opts);
                    }
                    Some(f) => {
                        let unavailable = |e: std::io::Error| ApiError::Status(StatusCode::SERVICE_UNAVAILABLE, e.to_string());
                        zip.start_file(name, opts).map_err(|e| ApiError::Status(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
                        let mut src = r.store.open_at(&f, 0).map_err(unavailable)?;
                        std::io::copy(&mut src, &mut zip).map_err(unavailable)?;
                    }
                }
            }
        }
        zip.finish().map_err(|e| ApiError::Status(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    }
    let name = match attempt {
        Some(a) => format!("eventLogs-{app_id}-{a}.zip"),
        None => format!("eventLogs-{app_id}.zip"),
    };
    Ok(Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"))
        .header(header::CONTENT_DISPOSITION, format!("attachment; filename={name}"))
        .body(Body::from(buf.into_inner()))
        .unwrap())
}
