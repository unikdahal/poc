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

#[tokio::test(flavor = "multi_thread")]
async fn grouped_failures_use_the_same_window_and_visibility_as_history() {
    let dir = logs("failures");
    let p = provider(&dir, &[("ember.warehouse.enabled", "false")], true);
    let index = &p.index.as_ref().unwrap().queries;
    for id in ["app-shared", "app-private"] {
        let engine = ember_search::Engine {
            app_id: id.into(), attempt_id: None, name: "engine".into(), spark_user: "etl".into(),
            usd_per_core_ms: 0.0, acls: p.app_acls(id, None).unwrap(),
        };
        index.write_engine(&engine, &[ember_core::status::queries::Statement {
            sql: format!("SELECT '{id}'"), submitted: 1000, key: id.into(), state: "FAILED".into(),
            error: Some(format!("AccessDeniedException on {id}")), ..Default::default()
        }]).unwrap();
    }
    let path = "/v2/queries?failures=1&from=0&to=86400000&limit=0";
    let (status, body, _) = get(&p, path, Some("bob"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!body.contains("app-private"));
    let result: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(result["failures"]["groups"]["Access denied"]["count"], 1);
    assert_eq!(result["failures"]["engines"], 1);
    assert_eq!(result["blocksScanned"], 0);
    let (_, body, _) = get(&p, path, Some("etl"), None).await;
    assert_eq!(serde_json::from_str::<serde_json::Value>(&body).unwrap()["matched"], 2);
    let (_, body, _) = get(&p, "/v2/queries?from=0&to=86400000&reason=Access+denied&error=DENIED", Some("bob"), None).await;
    assert_eq!(serde_json::from_str::<serde_json::Value>(&body).unwrap()["hits"][0]["key"], "app-shared");
    for range in ["from=0&to=86400001", "from=1&to=1", "from=-9223372036854775808&to=9223372036854775807"] {
        assert_eq!(get(&p, &format!("/v2/queries?failures=1&{range}"), Some("bob"), None).await.0, StatusCode::BAD_REQUEST);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn spark_evidence_links_attempts_and_respects_scope_and_limits() {
    let dir = logs("events");
    let file = dir.join("logs/app-shared");
    let mut lines = std::fs::read_to_string(&file).unwrap();
    lines.push('\n');
    lines.push_str(&"x".repeat(1_048_600));
    lines.push_str(r#"
{"Event":"SparkListenerJobStart","Job ID":34,"Submission Time":100,"Stage IDs":[88],"Properties":{"spark.jobGroup.id":"q1","spark.sql.execution.id":"13"}}
{"Event":"SparkListenerJobStart","Job ID":35,"Submission Time":100,"Stage IDs":[89],"Properties":{"spark.jobGroup.id":"q2"}}
{"Event":"SparkListenerExecutorRemoved","Timestamp":103,"Executor ID":"3","Removed Reason":"Container killed, exit code 137"}
{"Event":"SparkListenerTaskEnd","Stage ID":88,"Task Info":{"Task ID":1,"Index":7,"Attempt":0,"Executor ID":"2","Finish Time":110},"Task End Reason":{"Reason":"FetchFailed","Block Manager Address":{"Executor ID":"3"}}}
{"Event":"SparkListenerTaskEnd","Stage ID":88,"Task Info":{"Task ID":2,"Index":7,"Attempt":1,"Executor ID":"2","Finish Time":112},"Task End Reason":{"Reason":"ExceptionFailure","Description":"password=do-not-leak"}}
{"Event":"SparkListenerTaskEnd","Stage ID":88,"Task Info":{"Task ID":3,"Index":7,"Attempt":2,"Executor ID":"5","Launch Time":113,"Finish Time":114,"Speculative":true},"Task End Reason":{"Reason":"Success"}}
{"Event":"SparkListenerTaskEnd","Stage ID":88,"Task Info":{"Task ID":4,"Index":8,"Executor ID":"2","Finish Time":115},"Task End Reason":{"Reason":"TaskKilled"}}
{"Event":"SparkListenerStageCompleted","Stage Info":{"Stage ID":88,"Completion Time":119,"Failure Reason":"failed"}}
{"Event":"SparkListenerTaskEnd","Stage ID":88,"Stage Attempt ID":1,"Task Info":{"Task ID":5,"Index":7,"Attempt":0,"Executor ID":"4","Launch Time":120,"Finish Time":125},"Task End Reason":{"Reason":"Success"}}
{"Event":"SparkListenerJobEnd","Job ID":34,"Completion Time":129,"Job Result":{"Result":"JobFailed","Exception":{"Message":"job aborted"}}}
{"Event":"SparkListenerTaskEnd","Stage ID":89,"Task Info":{"Task ID":6,"Index":9,"Executor ID":"6","Finish Time":130},"Task End Reason":{"Reason":"TaskResultLost"}}
{"Event":"SparkListenerTaskEnd","Stage ID":89,"Task Info":{"Task ID":7,"Index":9,"Executor ID":"6","Finish Time":140},"Task End Reason":{"Reason":"TaskResultLost"}}
"#);
    std::fs::write(file, lines).unwrap();
    let p = provider(&dir, &[], false);
    let url = "/v2/failure-events?app=app-shared&from=110&to=140";
    assert_eq!(get(&p, &url.replace("shared","private"), Some("bob"), None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(get(&p, &format!("{url}&attempt=bad"), Some("bob"), None).await.0, StatusCode::NOT_FOUND);
    assert_eq!(get(&p, &url.replace("to=140","to=86400111"), Some("bob"), None).await.0, StatusCode::BAD_REQUEST);
    let (_, body, _) = get(&p, url, Some("bob"), None).await;
    let parsed = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
    let all = parsed(&body);
    assert_eq!(all["failedTasks"], 3);
    assert!(all["executors"]["3"]["removed"].is_null());
    assert!(!body.contains("do-not-leak"));
    let (_, body, _) = get(&p, "/v2/failure-events?app=app-shared&from=103&to=140&statement=q1", Some("bob"), None).await;
    let r = parsed(&body);
    assert_eq!(r["skippedLines"], 1);
    assert_eq!(r["failedTasks"], 2);
    assert_eq!(r["failedJobs"], 1);
    assert_eq!(r["failedStages"], 1);
    assert_eq!(r["partitions"][0]["job"], 34);
    assert_eq!(r["partitions"][0]["execution"], 13);
    assert_eq!(r["partitions"][0]["failures"], 2);
    assert_eq!(r["partitions"][0]["prior"][0]["task"], 1);
    assert_eq!(r["partitions"][0]["prior"][0]["shuffleSource"], "3");
    assert_eq!(r["partitions"][0]["recovered"]["durationMs"], 5);
    assert_eq!(r["partitions"][0]["recovered"]["task"], 5);
    assert_eq!(r["executors"]["2"]["failures"], 2);
    assert_eq!(r["executors"]["3"]["fetches"], 1);
    assert_eq!(r["executors"]["3"]["removed"], 103);
    let (_, body, _) = get(&p, "/v2/failure-events?app=app-shared&from=110&to=125&statement=exec-13&executions=13", Some("bob"), None).await;
    assert!(parsed(&body)["partitions"][0]["recovered"].is_null());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn failure_scan_caps_details_and_keeps_counting() {
    use std::io::Write;
    let dir = logs("event-caps");
    let mut log = std::fs::OpenOptions::new().append(true).open(dir.join("logs/app-shared")).unwrap();
    writeln!(log).unwrap();
    for i in 0..200 {
        writeln!(log, r#"{{"Event":"SparkListenerTaskEnd","Stage ID":1,"Task Info":{{"Task ID":{i},"Index":{i},"Executor ID":"{i}","Finish Time":101}},"Task End Reason":{{"Reason":"TaskResultLost"}}}}"#).unwrap();
        writeln!(log, r#"{{"Event":"SparkListenerJobEnd","Job ID":{i},"Completion Time":101,"Job Result":{{"Result":"JobFailed"}}}}"#).unwrap();
    }
    for i in 200..207 {
        writeln!(log, r#"{{"Event":"SparkListenerTaskEnd","Stage ID":1,"Task Info":{{"Task ID":{i},"Index":0,"Executor ID":"0","Finish Time":102}},"Task End Reason":{{"Reason":"TaskResultLost"}}}}"#).unwrap();
    }
    drop(log);
    let p = provider(&dir, &[], false);
    let (status, body, _) = get(&p, "/v2/failure-events?app=app-shared&from=101&to=103", Some("root"), None).await;
    assert_eq!(status, StatusCode::OK);
    let report: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(report["limited"], true);
    assert_eq!(report["failedTasks"], 207);
    assert_eq!(report["failedJobs"], 200);
    assert_eq!(report["incidents"].as_array().unwrap().len(), 64);
    assert_eq!(report["executors"].as_object().unwrap().len(), 128);
    assert_eq!(report["partitions"].as_array().unwrap().len(), 128);
    assert_eq!(report["partitions"][0]["failures"], 8);
    assert_eq!(report["partitions"][0]["prior"][0]["task"], 203);
    assert_eq!(report["partitions"][0]["last"]["task"], 206);
    assert_eq!(p.cache_bytes(), 0);
    std::fs::remove_dir_all(dir).unwrap();
}
