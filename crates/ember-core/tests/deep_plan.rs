//! A plan that nests hundreds of operators deep (a wide UNION, a long chain
//! of joins) must replay like any other: the JSON parser, the plan conversion
//! and the graph builder all recurse once per level.

use std::sync::Arc;

use ember_core::eventlog::EventLogReader;
use ember_core::eventlog::parallel::replay_parallel;
use ember_core::storage::FsStore;
use ember_core::util::deep_thread;

const DEPTH: usize = 400;

fn deep_plan_json(depth: usize) -> String {
    // built without recursion: open every level, then close them all
    let mut s = String::new();
    for i in 0..depth {
        s.push_str(&format!(
            r#"{{"nodeName":"Project","simpleString":"Project [c{i}]","metadata":{{}},"metrics":[{{"name":"number of output rows","accumulatorId":{},"metricType":"sum"}}],"children":["#,
            1000 + i
        ));
    }
    for _ in 0..depth {
        s.push_str("]}");
    }
    s
}

#[test]
fn replays_a_plan_400_operators_deep() {
    let dir = std::env::temp_dir().join(format!("ember-deep-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let lines = [
        r#"{"Event":"SparkListenerLogStart","Spark Version":"3.5.8"}"#.to_string(),
        r#"{"Event":"SparkListenerApplicationStart","App Name":"deep","App ID":"local-1","Timestamp":1000,"User":"u"}"#.to_string(),
        format!(
            r#"{{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart","executionId":0,"description":"deep","details":"","physicalPlanDescription":"","sparkPlanInfo":{},"time":2000,"modifiedConfigs":{{}},"jobTags":[]}}"#,
            deep_plan_json(DEPTH)
        ),
        r#"{"Event":"org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd","executionId":0,"time":3000}"#.to_string(),
        r#"{"Event":"SparkListenerApplicationEnd","Timestamp":4000}"#.to_string(),
    ];
    std::fs::write(dir.join("local-1"), lines.join("\n") + "\n").unwrap();
    let root = dir.to_string_lossy().to_string();
    let store = Arc::new(FsStore::new(&root, root.clone()));
    let reader = EventLogReader::open(store, "local-1").expect("log");
    let conf = ember_core::config::Conf::load(&[]).unwrap().status();
    // the listener runs on the calling thread, as on Ember's index and request threads
    let nodes = deep_thread("test-replay")
        .spawn(move || {
            let (st, _) = replay_parallel(&reader, conf, 0, 4);
            st.sql_graphs.get(&0).map(|g| g.nodes.len()).unwrap_or(0)
        })
        .unwrap()
        .join()
        .expect("replay must not overflow the stack");
    assert_eq!(nodes, DEPTH);
    let _ = std::fs::remove_dir_all(&dir);
}
