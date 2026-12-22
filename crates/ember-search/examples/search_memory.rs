//! Run "write" once in a fresh directory, then run each workload in a
//! separate process so Linux peak RSS excludes fixture generation.
use ember_core::status::queries::Statement;
use ember_search::{Engine, MAX_RANGE_MS, QueryStore, Search};

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let dir = args.next().expect("pass an empty benchmark directory");
    let mode = args.next().expect("write, history, text, failures or long");
    let t = 1_796_860_800_000i64;
    if mode == "write" {
        std::fs::create_dir(&dir)?;
    }
    let qs = QueryStore::new(dir)?.with_cache_bytes(8 << 20);
    if mode == "write" {
        for e in 0..=200 {
            let engine = Engine {
                app_id: format!("app-{e}"),
                attempt_id: None,
                name: "sample".into(),
                spark_user: "etl".into(),
                usd_per_core_ms: 0.0,
                acls: Default::default(),
            };
            let rows = if e == 200 {
                vec![Statement {
                    key: "long".into(),
                    sql: format!("SELECT {}needle FROM events", "a".repeat(8 << 20)),
                    submitted: t + MAX_RANGE_MS,
                    ..Default::default()
                }]
            } else {
                (0..500)
                    .map(|i| {
                        let idx = e * 500 + i;
                        Statement {
                            key: format!("id-{idx}"),
                            sql: format!("SELECT COUNT(*) FROM db.orders WHERE id={idx}"),
                            submitted: t + idx * 864,
                            finished: Some(t + idx * 864 + 1000),
                            user: Some(format!("user{}", idx % 256)),
                            state: "FAILED".into(),
                            error: Some(format!(
                                "{}: task {idx} on engine {e}",
                                [
                                    "OutOfMemoryError",
                                    "AccessDeniedException",
                                    "Job aborted",
                                    "java.lang.Exception",
                                    "[TABLE_OR_VIEW_NOT_FOUND]",
                                    "FetchFailedException",
                                    "ExecutorLostFailure",
                                    "[UNRESOLVED_COLUMN]",
                                    "ArithmeticException",
                                    "ParseException"
                                ][idx as usize % 10]
                            )),
                            ..Default::default()
                        }
                    })
                    .collect()
            };
            qs.write_engine(&engine, &rows)?;
        }
        return Ok(());
    }
    let mut q = Search {
        from: t,
        to: t + MAX_RANGE_MS,
        limit: Some(5000),
        ..Default::default()
    };
    match mode.as_str() {
        "history" => (),
        "text" => q.text = Some("from db.ORDERS".into()),
        "failures" => q.failures = true,
        "long" => {
            q.from += MAX_RANGE_MS;
            q.to += MAX_RANGE_MS;
            q.text = Some("needle".into());
        }
        _ => anyhow::bail!("unknown workload"),
    }
    for _ in 0..3 {
        let r = qs.search(&q)?;
        assert_eq!(r.matched, if mode == "long" { 1 } else { 100000 });
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        println!(
            "{mode}: {} matches, {} hits, {:.1} ms, {}",
            r.matched,
            r.hits.len(),
            r.elapsed_ms,
            status
                .lines()
                .find(|s| s.starts_with("VmHWM:"))
                .unwrap_or("RSS unavailable")
        );
    }
    Ok(())
}
