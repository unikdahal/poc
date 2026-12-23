//! The new web UI: a single-page app built from `ui/` (Vite + React) and
//! embedded at compile time. Any path that is not a file returns
//! `index.html`, so links such as `/history/<app>/jobs/` open the matching
//! view.
//!
//! The build also writes `.br` and `.gz` copies of the larger files, so they
//! are compressed once, at the highest level, and not for every visitor.

use std::fmt::Write;

use axum::body::Body;
use axum::http::{HeaderMap, Response, StatusCode, header};

#[derive(rust_embed::RustEmbed)]
#[folder = "../../ui/dist"]
#[allow_missing = true]
struct Dist;

pub fn enabled() -> bool {
    Dist::get("index.html").is_some()
}

fn etag(hash: [u8; 32], variant: &str) -> String {
    let mut s = String::from("\"");
    for b in &hash[..12] {
        let _ = write!(s, "{b:02x}");
    }
    let _ = write!(s, "{variant}\"");
    s
}

fn accepts(h: &HeaderMap, coding: &str) -> bool {
    h.get_all(header::ACCEPT_ENCODING).iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(',')).any(|c| {
        let mut parts = c.split(';').map(str::trim);
        parts.next().is_some_and(|n| n.eq_ignore_ascii_case(coding))
            && !parts.any(|p| p.strip_prefix("q=").and_then(|q| q.parse::<f32>().ok()) == Some(0.0))
    })
}

/// `base`: the proxy prefix (already checked to be a plain path). The app
/// reads it from `window.__EMBER_BASE__`; its own asset URLs get it here.
pub fn serve(path: &str, base: &str, req: &HeaderMap) -> Response<Body> {
    let p = path.trim_start_matches('/');
    let (file, name) = match Dist::get(p) {
        Some(f) if p != "index.html" => (f, p),
        // An asset of another version. Answering with the page instead would
        // make the browser run HTML as a script; a 404 tells the app that it
        // was upgraded, and it reloads.
        None if p.starts_with("assets/") => {
            return Response::builder().status(StatusCode::NOT_FOUND).header(header::CONTENT_TYPE, "text/plain").header(header::CACHE_CONTROL, "no-store").body(Body::from("no such asset\n")).unwrap();
        }
        _ => (Dist::get("index.html").expect("index.html"), "index.html"),
    };
    let mime = mime_guess::from_path(name).first_or_octet_stream();
    let mut r = Response::builder().header(header::CONTENT_TYPE, mime.as_ref());
    let hash = file.metadata.sha256_hash();
    let (tag, body) = if name == "index.html" {
        let html = String::from_utf8_lossy(&file.data)
            .replace("\"/assets/", &format!("\"{base}/assets/"))
            .replacen("</head>", &format!("<script>window.__EMBER_BASE__={};</script></head>", serde_json::Value::String(base.to_string())), 1);
        r = r.header(header::CACHE_CONTROL, "no-cache");
        (etag(hash, &format!("-{}", base.replace('/', "."))), Body::from(html))
    } else {
        r = r.header(header::CACHE_CONTROL, if name.starts_with("assets/") { "public, max-age=31536000, immutable" } else { "no-cache" });
        let packed = [("br", "br"), ("gzip", "gz")].into_iter().find_map(|(coding, ext)| Some((coding, accepts(req, coding).then(|| Dist::get(&format!("{name}.{ext}")))??)));
        match packed {
            Some((coding, f)) => {
                r = r.header(header::CONTENT_ENCODING, coding).header(header::VARY, "accept-encoding");
                (etag(hash, coding), body_of(f.data))
            }
            None => (etag(hash, ""), body_of(file.data)),
        }
    };
    let known = req.get(header::IF_NONE_MATCH).and_then(|v| v.to_str().ok()).is_some_and(|v| v.split(',').any(|t| t.trim().trim_start_matches("W/") == tag));
    r = r.header(header::ETAG, tag);
    if known {
        return r.status(StatusCode::NOT_MODIFIED).body(Body::empty()).unwrap();
    }
    r.body(body).unwrap()
}

/// Embedded data is served in place, without a copy per request.
fn body_of(data: std::borrow::Cow<'static, [u8]>) -> Body {
    match data {
        std::borrow::Cow::Borrowed(b) => Body::from(b),
        std::borrow::Cow::Owned(b) => Body::from(b),
    }
}
