//! Statement-search benchmark: N synthetic statements in one day across E
//! engines, then timed searches (best of three, warm page cache).
//! `cargo run --release -p ember-search --example search_bench -- <dir> <N> <E>`
//!
//! With `<dir> <N> <E> once` an existing store is reused and each search runs
//! once; drop the page cache before each run to time a cold read
//! (`sync; echo 3 > /proc/sys/vm/drop_caches`). `<case>` picks one search.
use std::time::Instant;

use ember_core::status::queries::Statement;
use ember_search::{Engine, QueryStore, Search};

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let dir = &a[1];
    let n: usize = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(1_000_000);
    let engines: usize = a.get(3).and_then(|s| s.parse().ok()).unwrap_or(200);
    let once = a.get(4).is_some_and(|s| s == "once");
    let only: Option<usize> = a.get(5).and_then(|s| s.parse().ok());
    let qs = QueryStore::new(dir).unwrap();
    let reuse = once && qs.stats().map(|(_, parts, _)| parts > 0).unwrap_or(false);
    let tables = ["sales.orders", "sales.order_items", "ref.countries", "mart.daily_revenue", "raw.clicks", "crm.customers", "fin.ledger_entries", "ops.shipments", "hr.payroll", "web.sessions"];
    let cols = ["customer_id", "order_id", "amount", "event_ts", "country_code", "status", "region", "sku"];
    let users = ["asha", "vikram", "meera", "rohan", "etl_bot", "dbt", "airflow", "analyst_7"];
    let mut seed: u64 = 42;
    let mut rnd = move || { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed };
    let day0 = 1_796_860_800_000i64; // 2026-12-09 00:00 UTC
    let t = Instant::now();
    let mut total_sql = 0usize;
    let per = n / engines;
    for e in 0..if reuse { 0 } else { engines } {
        let mut ss = Vec::with_capacity(per);
        for i in 0..per {
            let k = e * per + i;
            let (t1, t2) = (tables[(rnd() % 10) as usize], tables[(rnd() % 10) as usize]);
            let mut sql = format!(
                "SELECT {c1}, {c2},\n       SUM({c3}) AS total, COUNT(*) AS cnt\nFROM {t1} a\nJOIN {t2} b ON a.{c4} = b.{c4}\nWHERE a.event_ts >= '2026-12-{d:02}' AND a.{c5} IN (",
                c1 = cols[(rnd() % 8) as usize], c2 = cols[(rnd() % 8) as usize], c3 = cols[(rnd() % 8) as usize], c4 = cols[(rnd() % 8) as usize], c5 = cols[(rnd() % 8) as usize], d = 1 + rnd() % 28
            );
            for j in 0..(10 + rnd() % 80) { sql.push_str(&format!("{}{}, ", rnd() % 100000, j)); }
            sql.push_str(&format!("0)\nGROUP BY 1, 2\nORDER BY total DESC\nLIMIT {} -- job {k}", rnd() % 1000));
            total_sql += sql.len();
            let sub = day0 + (k as i64 * 86_400_000 / n as i64);
            ss.push(Statement {
                key: format!("st-{k}"),
                user: Some(users[(rnd() % 8) as usize].into()),
                sql,
                submitted: sub,
                finished: Some(sub + (rnd() % 600_000) as i64),
                state: if rnd() % 50 == 0 { "FAILED".into() } else { "FINISHED".into() },
                source: "job-group".into(),
                tasks: (rnd() % 400) as i64,
                input_bytes: (rnd() % (10u64 << 30)) as i64,
                ..Default::default()
            });
        }
        qs.write_engine(&Engine { app_id: format!("spark-{e:032x}"), attempt_id: None, name: "org.apache.kyuubi.engine.spark.SparkSQLEngine".into(), spark_user: "livy".into(), usd_per_core_ms: 1e-8, acls: Default::default() }, &ss).unwrap();
    }
    let (_, parts, bytes) = qs.stats().unwrap();
    println!("wrote {n} statements ({:.0} MiB of SQL) to {parts} parts, {:.0} MiB on disk, in {:.1} s", total_sql as f64 / 1048576.0, bytes as f64 / 1048576.0, t.elapsed().as_secs_f64());
    let full = Search { from: day0, to: day0 + 86_400_000, ..Default::default() };
    let cases: Vec<(&str, Search)> = vec![
        ("whole day, no text, newest 200", full.clone()),
        ("whole day, user filter", Search { user: Some("meera".into()), ..full.clone() }),
        ("whole day, common fragment", Search { text: Some("from fin.ledger_entries a".into()), ..full.clone() }),
        ("whole day, rare fragment", Search { text: Some("-- job 777777".into()), ..full.clone() }),
        ("whole day, absent text", Search { text: Some("drop table prod".into()), ..full.clone() }),
        ("one hour, common fragment", Search { text: Some("join ops.shipments b".into()), to: day0 + 3_600_000, ..full.clone() }),
        ("whole day, fragment + user + slow", Search { text: Some("sales.orders".into()), user: Some("asha".into()), min_duration_ms: Some(300_000), ..full.clone() }),
    ];
    for (i, (name, q)) in cases.into_iter().enumerate() {
        if only.is_some_and(|o| o != i) {
            continue;
        }
        let mut best = f64::MAX;
        let mut r = None;
        for _ in 0..if once { 1 } else { 3 } { let x = qs.search(&q).unwrap(); best = best.min(x.elapsed_ms); r = Some(x); }
        let r = r.unwrap();
        println!("{name:40} {:>8.1} ms  matched {:>7}  blocks scanned {:>4} skipped {:>4}  ({:.0} MiB read)", best, r.matched, r.blocks_scanned, r.blocks_skipped, r.bytes_scanned as f64 / 1048576.0);
    }
}
