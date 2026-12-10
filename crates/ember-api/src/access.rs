//! Access control for one request.
//!
//! Ember does not authenticate anyone. Like Spark's history server (where a
//! servlet filter sets the remote user), it expects an authenticating proxy
//! in front of it (oauth2-proxy, an ingress with external auth, ...) that
//! puts the user, and optionally their groups, in request headers named by
//! `ember.auth.userHeader` / `ember.auth.groupsHeader`. Those headers are
//! only trustworthy if nothing else can reach Ember: see docs/kubernetes.md.
//!
//! With `spark.history.ui.acls.enable=true`:
//! - `/api/v1/applications` and the classic history listing stay unfiltered,
//!   as in Spark; every resource under one application is checked, with
//!   Spark's 403 messages;
//! - Ember's own lists (runs, statement search, table and pipeline runs) only
//!   show attempts the viewer may see;
//! - views over every application (the SQL console, table and pipeline
//!   catalogues, cost profiles) are for history admins only.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Response, StatusCode, header};
use ember_core::acl::{AppAcls, Policy, Viewer, split_list};

use crate::api::{Query, q_first};
use crate::provider::HistoryProvider;

pub struct Access {
    pub policy: Policy,
    user_header: Option<HeaderName>,
    groups_header: Option<HeaderName>,
}

impl Access {
    pub fn from_conf(conf: &ember_core::config::Conf) -> Access {
        let header = |k: &str| conf.get(k).map(str::trim).filter(|s| !s.is_empty()).and_then(|s| HeaderName::try_from(s).ok());
        let a = Access { policy: Policy::from_conf(conf), user_header: header("ember.auth.userHeader"), groups_header: header("ember.auth.groupsHeader") };
        if a.policy.enabled && a.user_header.is_none() {
            tracing::warn!(
                "spark.history.ui.acls.enable is on but ember.auth.userHeader is not set: no request carries a user, so (as in Spark) none is restricted"
            );
        }
        a
    }

    pub fn viewer(&self, headers: &HeaderMap) -> Viewer {
        let text = |h: &Option<HeaderName>| h.as_ref().and_then(|h| headers.get(h)).and_then(|v| v.to_str().ok()).map(str::trim).filter(|s| !s.is_empty());
        Viewer {
            user: text(&self.user_header).map(String::from),
            groups: text(&self.groups_header).map(|g| split_list(g).collect()).unwrap_or_default(),
        }
    }

    /// With ACLs on and a user header configured, a request without one did
    /// not come through the proxy (or the proxy let it through anonymously).
    pub fn missing_identity(&self, v: &Viewer, path: &str) -> bool {
        self.policy.enabled && self.user_header.is_some() && v.user.is_none() && !matches!(path, "/healthz" | "/readyz" | "/metrics")
    }
}

/// (app id, attempt id)
type Attempt = (String, Option<String>);

/// What one viewer may see, with per-request memo of attempt decisions
/// (`None`: the attempt is not listed).
pub struct Scope {
    p: Arc<HistoryProvider>,
    policy: Policy,
    pub viewer: Viewer,
    admin: bool,
    memo: RefCell<HashMap<Attempt, Option<bool>>>,
}

impl Scope {
    pub fn new(p: &Arc<HistoryProvider>, policy: &Policy, viewer: Viewer) -> Scope {
        let admin = policy.is_admin(&viewer);
        Scope { p: p.clone(), policy: policy.clone(), viewer, admin, memo: RefCell::default() }
    }

    /// Everything visible (internal callers, tests).
    pub fn unrestricted(p: &Arc<HistoryProvider>) -> Scope {
        Scope::new(p, &Policy::default(), Viewer::default())
    }

    pub fn is_admin(&self) -> bool {
        self.admin
    }

    fn user(&self) -> &str {
        self.viewer.user.as_deref().unwrap_or("")
    }

    /// The decision for a listed attempt (`attempt: None`: its latest);
    /// `None` when the app is not listed, so its ACLs are unknown.
    fn listed_decision(&self, app_id: &str, attempt: Option<&str>) -> Option<bool> {
        let key = (app_id.to_string(), attempt.map(String::from));
        if let Some(v) = self.memo.borrow().get(&key) {
            return *v;
        }
        let v = self.p.app_acls(app_id, attempt).map(|acls| self.policy.can_view(&self.viewer, &acls));
        self.memo.borrow_mut().insert(key, v);
        v
    }

    /// For a request the router resolves through the application listing:
    /// an app that is not listed is let through, and its handler answers
    /// 404 (as Spark does), having nothing to show.
    pub fn can_view(&self, app_id: &str, attempt: Option<&str>) -> bool {
        self.admin || self.listed_decision(app_id, attempt).unwrap_or(true)
    }

    /// For data that outlives the listing (statements, catalog rows): the
    /// ACLs stored with the data decide; without them, the attempt's
    /// current ACLs if it is still listed; otherwise no (fail closed).
    pub fn can_view_data(&self, app_id: &str, attempt: Option<&str>, stored: Option<&AppAcls>) -> bool {
        if self.admin {
            return true;
        }
        match stored {
            Some(acls) => self.policy.can_view(&self.viewer, acls),
            None => self.listed_decision(app_id, attempt).unwrap_or(false),
        }
    }

    /// `can_view_data` for a catalog row (`view_acls` is JSON).
    pub fn can_view_row(&self, app_id: &str, attempt_id: &str, view_acls: Option<&str>) -> bool {
        let acls = view_acls.and_then(AppAcls::from_json);
        self.can_view_data(app_id, (!attempt_id.is_empty()).then_some(attempt_id), acls.as_ref())
    }

    /// For lists of every application: an attempt not yet indexed is shown
    /// to its owner only, so listing never replays logs just to read ACLs.
    pub fn can_view_listed(&self, app_id: &str, attempt_id: &str, view_acls: Option<&str>, owner: &str) -> bool {
        if self.admin {
            return true;
        }
        match view_acls.and_then(AppAcls::from_json) {
            Some(acls) => self.policy.can_view(&self.viewer, &acls),
            None => {
                let key = (app_id.to_string(), (!attempt_id.is_empty()).then(|| attempt_id.to_string()));
                self.memo.borrow().get(&key).copied().flatten().unwrap_or_else(|| self.user() == owner)
            }
        }
    }

    /// The check on one request, before it is routed: `Some` is the refusal.
    pub fn gate(&self, path: &str, q: &Query) -> Option<Response<Body>> {
        if self.admin {
            return None;
        }
        let path = path.strip_prefix("/classic").filter(|r| r.is_empty() || r.starts_with('/')).unwrap_or(path);
        // decoded as the handlers decode them, so the id checked here is the
        // id served (`app%2D1` is `app-1`)
        let decoded: Vec<String> =
            path.split('/').filter(|s| !s.is_empty()).map(|s| percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()).collect();
        let segs: Vec<&str> = decoded.iter().map(String::as_str).collect();
        let attempt_of = |id: &str, next: Option<&&str>| -> Option<String> {
            let next = next?;
            self.p.app_listing(id)?.attempts.iter().find_map(|a| a.info.attempt_id.clone().filter(|x| x == next))
        };
        let deny_api = || {
            Some(text(StatusCode::FORBIDDEN, "text/plain", format!("user \"{}\" is not authorized", self.user())))
        };
        match segs.as_slice() {
            // `/applications/{id}` itself is listing data, unchecked in Spark
            ["api", "v1", "applications", id, next, ..] => (!self.can_view(id, attempt_of(id, Some(next)).as_deref())).then(deny_api).flatten(),
            ["history", id, rest @ ..] => (!self.can_view(id, attempt_of(id, rest.first()).as_deref())).then(|| {
                text(StatusCode::FORBIDDEN, "text/html;charset=utf-8", format!("User {} is not authorized to access this page.", crate::ui::esc(self.user())))
            }),
            ["v2", "apps", id, rest @ ..] => (!self.can_view(id, attempt_of(id, rest.first()).as_deref())).then(|| self.deny_v2()),
            ["v2", "queries", app, attempt, _] => {
                let attempt = (*attempt != "_").then_some(*attempt);
                (!self.can_view(app, attempt)).then(|| self.deny_v2())
            }
            ["v2", "diff"] => {
                let refs = [q_first(q, "base"), q_first(q, "target")];
                refs.into_iter()
                    .flatten()
                    .any(|r| {
                        let (id, att) = r.split_once('/').map(|(a, b)| (a, Some(b).filter(|b| !b.is_empty()))).unwrap_or((r, None));
                        !self.can_view(id, att)
                    })
                    .then(|| self.deny_v2())
            }
            ["v2", "sql", ..] | ["v2", "tables"] | ["v2", "pipelines"] | ["v2", "cost-profiles"] => Some(crate::v2::error(crate::v2::V2Error(
                StatusCode::FORBIDDEN,
                "This view covers every application, so it is for history admins (spark.history.ui.admin.acls).".into(),
            ))),
            _ => None,
        }
    }

    fn deny_v2(&self) -> Response<Body> {
        crate::v2::error(crate::v2::V2Error(StatusCode::FORBIDDEN, format!("user \"{}\" is not authorized", self.user())))
    }
}

fn text(status: StatusCode, ctype: &'static str, body: String) -> Response<Body> {
    Response::builder().status(status).header(header::CONTENT_TYPE, HeaderValue::from_static(ctype)).body(Body::from(body)).unwrap()
}

pub fn unauthenticated() -> Response<Body> {
    text(StatusCode::UNAUTHORIZED, "text/plain", "No user identity on this request: Ember expects an authenticating proxy in front of it.".into())
}
