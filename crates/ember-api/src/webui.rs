//! The new web UI: a single-page app built from `ui/` (Vite + React) and
//! embedded at compile time. Any non-file path returns `index.html` so links
//! such as `/history/<app>/jobs/` open the matching view.

use axum::body::Body;
use axum::http::{Response, header};

#[derive(rust_embed::RustEmbed)]
#[folder = "../../ui/dist"]
#[allow_missing = true]
struct Dist;

pub fn enabled() -> bool {
    Dist::get("index.html").is_some()
}

pub fn serve(path: &str) -> Response<Body> {
    let p = path.trim_start_matches('/');
    let (file, name) = match Dist::get(p) {
        Some(f) if !p.is_empty() => (f, p.to_string()),
        _ => (Dist::get("index.html").expect("index.html"), "index.html".to_string()),
    };
    let mime = mime_guess::from_path(&name).first_or_octet_stream();
    let cache = if name.starts_with("assets/") { "public, max-age=31536000, immutable" } else { "no-cache" };
    Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, mime.as_ref())
        .header(header::CACHE_CONTROL, cache)
        .body(Body::from(file.data.into_owned()))
        .unwrap()
}
