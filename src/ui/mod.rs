use std::sync::Arc;
use axum::body::Body;
use axum::http::Response;
use crate::api::Query;
use crate::provider::HistoryProvider;

pub fn route(_p: &Arc<HistoryProvider>, _path: &str, _q: &Query) -> Response<Body> {
    Response::builder().status(404).body(Body::from("not found")).unwrap()
}
