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

/// `base`: the proxy prefix (already checked to be a plain path). The app
/// reads it from `window.__EMBER_BASE__`; its own asset URLs get it here.
pub fn serve(path: &str, base: &str) -> Response<Body> {
    let p = path.trim_start_matches('/');
    let (file, name) = match Dist::get(p) {
        Some(f) if !p.is_empty() => (f, p.to_string()),
        _ => (Dist::get("index.html").expect("index.html"), "index.html".to_string()),
    };
    let mime = mime_guess::from_path(&name).first_or_octet_stream();
    let cache = if name.starts_with("assets/") { "public, max-age=31536000, immutable" } else { "no-cache" };
    let body = if name == "index.html" {
        let html = String::from_utf8_lossy(&file.data)
            .replace("\"/assets/", &format!("\"{base}/assets/"))
            .replacen("</head>", &format!("<script>window.__EMBER_BASE__={};</script></head>", serde_json::Value::String(base.to_string())), 1);
        Body::from(html)
    } else {
        Body::from(file.data.into_owned())
    };
    Response::builder().status(200).header(header::CONTENT_TYPE, mime.as_ref()).header(header::CACHE_CONTROL, cache).body(body).unwrap()
}
