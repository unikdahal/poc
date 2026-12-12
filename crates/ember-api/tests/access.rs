//! ACLs, identity headers and the proxy prefix, through the real router.

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use ember_core::config::Conf;
use ember_core::storage::FsStore;
use ember_ingest::provider::HistoryProvider;
use tower::ServiceExt;

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures");

/// Two apps owned by `etl`: one opened to `bob` and the `analysts` group,
/// one private.
fn logs(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("ember-access-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("logs")).unwrap();
    let src = std::fs::read_to_string(format!("{FIXTURES}/app-fixture-skew")).unwrap();
    let shared = src.replace(
        "\"Spark Properties\":{",
        "\"Spark Properties\":{\"spark.ui.view.acls\":\"bob\",\"spark.ui.view.acls.groups\":\"analysts\",",
    );
    assert_ne!(shared, src, "fixture has no Spark Properties");
    std::fs::write(dir.join("logs/app-shared"), shared.replace("app-fixture-skew", "app-shared")).unwrap();
    std::fs::write(dir.join("logs/app-private"), src.replace("app-fixture-skew", "app-private")).unwrap();
    dir
}

fn provider(dir: &std::path::Path, extra: &[(&str, &str)], indexed: bool) -> Arc<HistoryProvider> {
    let mut args = vec![];
    let logdir = format!("spark.history.fs.logDirectory=file://{}", dir.join("logs").display());
    let data = format!("ember.data.dir={}", dir.join("data").display());
    for kv in [logdir.as_str(), data.as_str(), "spark.history.ui.acls.enable=true", "spark.history.ui.admin.acls=root", "ember.auth.userHeader=X-Forwarded-User", "ember.auth.groupsHeader=X-Forwarded-Groups"] {
        args.push("--conf".to_string());
        args.push(kv.to_string());
    }
    for (k, v) in extra {
        args.push("--conf".into());
        args.push(format!("{k}={v}"));
    }
    let conf = Conf::load(&args).unwrap();
    let root = dir.join("logs");
    let store = Arc::new(FsStore::new(&root, root.display().to_string()));
    let index = indexed.then(|| Arc::new(ember_ingest::indexer::Indexer::new(&conf).unwrap()));
    let p = HistoryProvider::with_index(conf, store, index);
    p.scan();
    if indexed {
        p.drain_index_queue();
    }
    p
}

async fn get(p: &Arc<HistoryProvider>, path: &str, user: Option<&str>, groups: Option<&str>) -> (StatusCode, String, Option<String>) {
    let mut req = Request::builder().uri(path);
    if let Some(u) = user {
        req = req.header("X-Forwarded-User", u);
    }
    if let Some(g) = groups {
        req = req.header("X-Forwarded-Groups", g);
    }
    let r = ember_api::server::app(p.clone()).oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
    let status = r.status();
    let loc = r.headers().get("location").and_then(|v| v.to_str().ok()).map(String::from);
    let body = axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8_lossy(&body).into_owned(), loc)
}

#[tokio::test(flavor = "multi_thread")]
async fn acls_follow_spark() {
    let dir = logs("acl");
    let p = provider(&dir, &[], false);

    // no identity on a request: the proxy was bypassed
    assert_eq!(get(&p, "/api/v1/applications", None, None).await.0, StatusCode::UNAUTHORIZED);
    // health stays open for the kubelet
    assert_eq!(get(&p, "/healthz", None, None).await.0, StatusCode::OK);
    assert_eq!(get(&p, "/readyz", None, None).await.0, StatusCode::OK);

    // the v1 listing is not filtered, as in Spark
    let (s, body, _) = get(&p, "/api/v1/applications", Some("mallory"), None).await;
    assert_eq!(s, StatusCode::OK);
    assert!(body.contains("app-private") && body.contains("app-shared"));

    // per-app resources are checked, with Spark's message
    let (s, body, _) = get(&p, "/api/v1/applications/app-private/jobs", Some("mallory"), None).await;
    assert_eq!((s, body.as_str()), (StatusCode::FORBIDDEN, "user \"mallory\" is not authorized"));
    assert_eq!(get(&p, "/api/v1/applications/app-private/jobs", Some("etl"), None).await.0, StatusCode::OK, "owner");
    assert_eq!(get(&p, "/api/v1/applications/app-private/jobs", Some("root"), None).await.0, StatusCode::OK, "history admin");
    assert_eq!(get(&p, "/api/v1/applications/app-shared/jobs", Some("bob"), None).await.0, StatusCode::OK, "view acl");
    assert_eq!(get(&p, "/api/v1/applications/app-shared/jobs", Some("erin"), Some("guests, analysts")).await.0, StatusCode::OK, "view group");
    assert_eq!(get(&p, "/api/v1/applications/app-shared/jobs", Some("erin"), Some("guests")).await.0, StatusCode::FORBIDDEN);

    // the UIs and /v2 too
    assert_eq!(get(&p, "/history/app-private/jobs/", Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(get(&p, "/classic/history/app-private/jobs/", Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(get(&p, "/v2/apps/app-private/summary", Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(get(&p, "/v2/apps/app-shared/summary", Some("bob"), None).await.0, StatusCode::OK);
    assert_eq!(get(&p, "/v2/diff?base=app-shared&target=app-private", Some("bob"), None).await.0, StatusCode::FORBIDDEN);

    // views over every application are for admins
    assert_eq!(get(&p, "/v2/tables", Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(get(&p, "/v2/sql/schema", Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_only_show_viewable_runs() {
    let dir = logs("list");
    let p = provider(&dir, &[], true);
    // ACLs come from the catalog once indexed
    let acls = p.app_acls("app-shared", None).unwrap();
    assert_eq!(acls.users, vec!["bob".to_string(), "etl".to_string()]);
    let row = p.index.as_ref().unwrap().catalog.app("app-shared", "").unwrap();
    assert!(row.view_acls.unwrap().contains("analysts"));

    let (_, bob, _) = get(&p, "/v2/apps", Some("bob"), None).await;
    assert!(bob.contains("app-shared") && !bob.contains("app-private"), "{bob}");
    let (_, etl, _) = get(&p, "/v2/apps", Some("etl"), None).await;
    assert!(etl.contains("app-shared") && etl.contains("app-private"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn proxy_base_prefixes_what_the_server_emits() {
    let dir = logs("base");
    let p = provider(&dir, &[("spark.ui.proxyBase", "/spark-history/"), ("spark.history.ui.acls.enable", "false")], false);
    // requests work with the prefix kept or stripped by the proxy
    for path in ["/spark-history/api/v1/applications", "/api/v1/applications"] {
        assert_eq!(get(&p, path, None, None).await.0, StatusCode::OK, "{path}");
    }
    // the SQL console's schema is a GET under the prefix too (was a 405);
    // indexing is off here, so the answer is "unavailable"
    assert_eq!(get(&p, "/spark-history/v2/sql/schema", None, None).await.0, StatusCode::SERVICE_UNAVAILABLE);
    // redirects carry it
    let (s, _, loc) = get(&p, "/spark-history/classic/history/app-shared", None, None).await;
    assert_eq!(s, StatusCode::FOUND);
    assert_eq!(loc.as_deref(), Some("/spark-history/classic/history/app-shared/jobs/"));
    // classic pages: links, assets and the JS roots
    let (_, html, _) = get(&p, "/spark-history/classic/history/app-shared/jobs/", None, None).await;
    assert!(html.contains("setUIRoot('/spark-history/classic')"), "uiRoot");
    assert!(html.contains("href=\"/spark-history/classic/static/bootstrap.min.css\""));
    assert!(!html.contains("href=\"/static/"));
    if ember_api::webui::enabled() {
        let (_, index, _) = get(&p, "/spark-history/history/app-shared/", None, None).await;
        assert!(index.contains("window.__EMBER_BASE__=\"/spark-history\""));
        assert!(index.contains("\"/spark-history/assets/"));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Statements are authorized on the ACLs stored with them: an encoded id
/// reaches the same check, and deleting the engine's log keeps them private.
#[tokio::test(flavor = "multi_thread")]
async fn statements_stay_private() {
    let dir = std::env::temp_dir().join(format!("ember-access-sql-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("logs")).unwrap();
    let src = std::fs::read_to_string(format!("{FIXTURES}/app-fixture-join-smj")).unwrap();
    std::fs::write(dir.join("logs/app-sqlpriv"), src.replace("app-fixture-join-smj", "app-sqlpriv")).unwrap();
    let p = provider(&dir, &[
        ("ember.queries.persistComet", "true"),
        ("ember.snapshots.maxDiskUsage", "0"),
        ("ember.warehouse.enabled", "false"),
    ], true);

    let (_, body, _) = get(&p, "/v2/queries?from=1796390000000&to=1796476400000", Some("etl"), None).await;
    let hits: serde_json::Value = serde_json::from_str(&body).unwrap();
    let key = hits["hits"][0]["key"].as_str().expect("the fixture has a statement").to_string();
    let detail = |app: &str| format!("/v2/queries/{app}/_/{key}");
    let search = "/v2/queries?from=1796390000000&to=1796476400000";
    let matched = |body: &str| serde_json::from_str::<serde_json::Value>(body).unwrap()["matched"].as_u64().unwrap();

    assert_eq!(get(&p, &detail("app-sqlpriv"), Some("etl"), None).await.0, StatusCode::OK, "owner");
    assert_eq!(get(&p, &detail("app-sqlpriv"), Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(get(&p, &detail("app%2Dsqlpriv"), Some("bob"), None).await.0, StatusCode::FORBIDDEN, "percent-encoded id");
    assert_eq!(matched(&get(&p, search, Some("bob"), None).await.1), 0);

    let summary = format!("{}?plan=summary", detail("app-sqlpriv"));
    assert_eq!(get(&p, &summary, Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    let (_, result, _) = get(&p, &summary, Some("etl"), None).await;
    let result: serde_json::Value = serde_json::from_str(&result).unwrap();
    assert!(result["plan"].is_null());
    assert_eq!(result["comet"]["summary"]["totalExecutions"], 1);
    assert!(result["comet"].get("configs").is_none());
    // the cleaner (or anyone) deletes the log: the statements stay searchable
    // for their retention, and stay private
    std::fs::remove_file(dir.join("logs/app-sqlpriv")).unwrap();
    p.scan();
    assert!(p.app_listing("app-sqlpriv").is_none());
    assert_eq!(get(&p, &summary, Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    let (code, saved, _) = get(&p, &summary, Some("etl"), None).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(serde_json::from_str::<serde_json::Value>(&saved).unwrap()["comet"], result["comet"]);
    assert_eq!(get(&p, &detail("app-sqlpriv"), Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(get(&p, &detail("app%2Dsqlpriv"), Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(matched(&get(&p, search, Some("bob"), None).await.1), 0);
    let fp = hits["hits"][0]["fingerprint"].as_str().unwrap();
    let (_, runs, _) = get(&p, &format!("/v2/query-runs/{fp}?around=1796400000000"), Some("bob"), None).await;
    assert!(!runs.contains("app-sqlpriv"), "{runs}");
    // its owner and the admins still see them
    assert_eq!(get(&p, &detail("app-sqlpriv"), Some("etl"), None).await.0, StatusCode::OK);
    assert_eq!(get(&p, &detail("app-sqlpriv"), Some("root"), None).await.0, StatusCode::OK);
    assert!(matched(&get(&p, search, Some("etl"), None).await.1) > 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The comparison with the previous run follows that run's ACLs, which are
/// kept with the cached report: its owner still sees it after its log is
/// deleted, and someone who may see only the newer run never does.
#[tokio::test(flavor = "multi_thread")]
async fn previous_run_follows_its_own_acls() {
    let dir = std::env::temp_dir().join(format!("ember-access-prev-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("logs")).unwrap();
    let good = std::fs::read_to_string(format!("{FIXTURES}/app-fixture-join-good")).unwrap();
    let smj = std::fs::read_to_string(format!("{FIXTURES}/app-fixture-join-smj")).unwrap();
    std::fs::write(dir.join("logs/app-good"), good.replace("app-fixture-join-good", "app-good")).unwrap();
    let shared = smj.replace("app-fixture-join-smj", "app-smj").replace("\"Spark Properties\":{", "\"Spark Properties\":{\"spark.ui.view.acls\":\"bob\",");
    std::fs::write(dir.join("logs/app-smj"), shared).unwrap();
    let p = provider(&dir, &[], true);
    let prev = |body: &str| serde_json::from_str::<serde_json::Value>(body).unwrap()["previousRun"].clone();

    let (_, lean, _) = get(&p, "/v2/apps/app-smj/diagnostics?previous=false", Some("etl"), None).await;
    assert!(prev(&lean).is_null());
    let (s, body, _) = get(&p, "/v2/apps/app-smj/diagnostics", Some("etl"), None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(prev(&body)["appId"], "app-good");
    assert!(!body.contains("_acls"), "the stored ACLs are not served");
    let (s, body, _) = get(&p, "/v2/apps/app-smj/diagnostics", Some("bob"), None).await;
    assert_eq!((s, prev(&body)), (StatusCode::OK, serde_json::Value::Null));

    std::fs::remove_file(dir.join("logs/app-good")).unwrap();
    p.scan();
    assert_eq!(prev(&get(&p, "/v2/apps/app-smj/diagnostics", Some("etl"), None).await.1)["appId"], "app-good", "owner keeps the comparison");
    assert_eq!(prev(&get(&p, "/v2/apps/app-smj/diagnostics", Some("bob"), None).await.1), serde_json::Value::Null);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A driver killed days ago: its duration stops at the last update, and it
/// is shown as incomplete before the indexer has seen it.
#[tokio::test(flavor = "multi_thread")]
async fn crashed_app_in_runs_list() {
    let dir = std::env::temp_dir().join(format!("ember-access-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("logs")).unwrap();
    let src = std::fs::read_to_string(format!("{FIXTURES}/app-fixture-skew")).unwrap().replace("app-fixture-skew", "app-dead");
    let cut: String = src.lines().filter(|l| !l.contains("SparkListenerApplicationEnd")).map(|l| format!("{l}\n")).collect();
    std::fs::write(dir.join("logs/app-dead"), cut).unwrap();
    let p = provider(&dir, &[("spark.history.ui.acls.enable", "false")], false);
    let (_, body, _) = get(&p, "/v2/apps", None, None).await;
    let runs: serde_json::Value = serde_json::from_str(&body).unwrap();
    let r = &runs[0];
    assert_eq!((r["completed"].as_bool(), r["incomplete"].as_bool(), r["status"].as_str()), (Some(false), Some(true), Some("INCOMPLETE")));
    let a = &p.app_listing("app-dead").unwrap().attempts[0].info;
    assert_eq!(r["duration"].as_i64(), Some(a.last_updated - a.start_time), "not now - start");
    let _ = std::fs::remove_dir_all(&dir);
}
