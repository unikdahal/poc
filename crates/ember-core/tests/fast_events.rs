//! The short path for task events returns what the general reader would, as
//! far as anything downstream can tell: the same store, byte for byte.

use ember_core::events::{Event, parse_event, parse_event_general};
use ember_core::status::listener::AppStatusListener;

fn store_of(lines: &[String], parse: impl Fn(&str) -> Option<Event>) -> serde_json::Value {
    let mut l = AppStatusListener::new(Default::default(), Some(0));
    for line in lines {
        if let Some(e) = parse(line) {
            l.on_event(&e);
        }
    }
    let store = l.finish();
    let statements = format!("{:?}", store.statements.peek());
    // maps in a stable order
    let bytes = rmp_serde::to_vec_named(&store).unwrap();
    let mut v: serde_json::Value = serde_json::to_value(rmp_serde::from_slice::<ember_core::status::store::AppStore>(&bytes).map(|s| {
        let mut tasks: Vec<_> = s.tasks.values().map(|t| format!("{t:?}")).collect();
        tasks.sort();
        let mut sql: Vec<String> = vec![];
        for e in s.sql_executions.values() {
            let mut m: Vec<_> = e.metric_values.iter().flatten().map(|(k, v)| format!("{k}={v}")).collect();
            m.sort();
            sql.push(format!("{}:{m:?}", e.execution_id));
        }
        (
            tasks,
            sql,
            s.stages.values().map(|x| format!("{x:?}")).collect::<Vec<_>>(),
            s.jobs.values().map(|x| format!("{x:?}")).collect::<Vec<_>>(),
            s.executors.values().map(|x| format!("{x:?}")).collect::<Vec<_>>(),
            s.exec_stage_summaries.values().map(|x| format!("{x:?}")).collect::<Vec<_>>(),
        )
    }).unwrap()).unwrap();
    v.as_array_mut().unwrap().push(statements.into());
    v
}

fn same(lines: &[String]) {
    let a = store_of(lines, |l| parse_event(l).ok());
    let b = store_of(lines, |l| parse_event_general(l).ok());
    for (x, y) in a.as_array().unwrap().iter().zip(b.as_array().unwrap()) {
        assert_eq!(x, y);
    }
}

fn fixtures() -> Vec<(String, Vec<String>)> {
    let mut dirs = vec![concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/fixtures").to_string()];
    // more logs to check, e.g. an unpacked testdata/eventlogs.tar.xz
    dirs.extend(std::env::var("EMBER_TEST_LOGS").ok());
    dirs.iter()
        .flat_map(|d| std::fs::read_dir(d).unwrap().flatten())
        .filter(|f| f.path().is_file())
        .filter_map(|f| Some((f.file_name().to_string_lossy().into_owned(), std::fs::read_to_string(f.path()).ok()?.lines().map(String::from).collect())))
        .collect()
}

#[test]
fn recorded_logs_give_the_same_store() {
    let all = fixtures();
    assert!(all.len() >= 9);
    for (name, lines) in all {
        println!("{name}");
        same(&lines);
    }
}

/// Values of every type in every place, missing fields and repeated keys.
#[test]
fn unusual_task_events_keep_the_general_meaning() {
    let (_, lines) = fixtures().into_iter().find(|(n, _)| n == "app-fixture-skew").unwrap();
    let end = lines.iter().position(|l| l.contains("SparkListenerTaskEnd")).unwrap();
    let accs = r#"[{"ID":1,"Name":"my \"count\"","Update":"3","Value":4,"Internal":false,"Count Failed Values":false},
        {"ID":2,"Name":"x","Update":1.5,"Value":true,"Internal":false},{"ID":3,"Update":18446744073709551615},
        {"ID":4,"Name":"internal.metrics.updatedBlockStatuses","Update":[{"Block ID":"rdd_1_2"}],"Internal":true},
        {"ID":5,"Name":"internal.metrics.x","Update":7,"Internal":false},
        {"ID":6,"Name":"sql","Update":"12","Value":"9","Internal":true,"Metadata":"sql"},{"ID":7,"Name":"t","Update":{"a":1}}]"#.replace('\n', "");
    let mut variants = vec![];
    for (from, to) in [
        ("\"Accumulables\":[]", format!("\"Accumulables\":{accs}")),
        ("\"Accumulables\":[]", "\"Accumulables\":null".into()),
        ("\"Launch Time\":", "\"Launch Time\":1,\"Launch Time\":".into()),
        ("\"Index\":", "\"Index\":\"5\",\"Was\":".into()),
        ("\"Attempt\":", "\"Attempt\":null,\"Was\":".into()),
        ("\"Host\":", "\"Host\":null,\"Was\":".into()),
        ("\"Host\":", "\"Host\":\"h\\u00e9\\n1\",\"Was\":".into()),
        ("\"Host\":", "\"Host\":12,\"Was\":".into()),
        ("\"Executor Run Time\":", "\"Executor Run Time\":12.7,\"Was\":".into()),
        ("\"Reason\":\"Success\"", "\"Reason\":\"TaskKilled\",\"Kill Reason\":\"no\"".into()),
        ("\"Speculative\":false", "\"Speculative\":\"true\"".into()),
        ("\"Task Metrics\":", "\"Task Metrics\":null,\"Was\":".into()),
        ("\"Stage Attempt ID\":0,", String::new()),
    ] {
        let line = lines[end].replacen(from, &to, 1);
        let mut l = lines.clone();
        l[end] = line;
        variants.push(l);
    }
    let changed = variants.iter().filter(|v| v[end] != lines[end]).count();
    assert!(changed >= 10, "only {changed} variants differ");
    for v in variants {
        same(&v);
    }
    let _ = parse_event("{\"Event\":\"SparkListenerTaskEnd\"");
    assert!(matches!(parse_event("{\"Event\":\"SparkListenerTaskEnd\"}"), Ok(Event::Other)));
}
