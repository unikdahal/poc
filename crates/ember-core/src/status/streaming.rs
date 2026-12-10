//! Structured Streaming queries, from the `StreamingQueryListener` events
//! Spark writes to the event log (`QueryStartedEvent`, `QueryProgressEvent`,
//! `QueryIdleEvent`, `QueryTerminatedEvent`), kept as Spark's
//! `StreamingQueryStatusListener` keeps them: the last
//! `spark.sql.streaming.ui.retainedProgressUpdates` progress updates per run
//! and at most `spark.sql.streaming.ui.retainedQueries` finished runs.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamingQuery {
    pub id: String,
    pub run_id: String,
    pub name: Option<String>,
    pub start_ms: i64,
    pub end_ms: Option<i64>,
    pub exception: Option<String>,
    pub active: bool,
    /// progress updates seen (older ones are dropped beyond the retention)
    pub batches_seen: u64,
    pub progress: VecDeque<StreamingProgress>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamingProgress {
    pub batch_id: i64,
    pub timestamp_ms: i64,
    pub batch_duration_ms: i64,
    pub num_input_rows: i64,
    /// NaN in Spark when there is nothing to divide by: None here
    pub input_rows_per_second: Option<f64>,
    pub processed_rows_per_second: Option<f64>,
    /// durationMs: addBatch, getBatch, latestOffset, queryPlanning, walCommit, triggerExecution, ...
    pub durations_ms: Vec<(String, i64)>,
    pub watermark: Option<String>,
    pub state_rows_total: i64,
    pub state_rows_updated: i64,
    pub state_memory_bytes: i64,
    pub sources: Vec<SourceProgress>,
    pub sink: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceProgress {
    pub description: String,
    pub num_input_rows: i64,
    pub input_rows_per_second: Option<f64>,
    pub processed_rows_per_second: Option<f64>,
    /// Kafka sources report how far the query is behind the latest offsets
    pub max_offsets_behind_latest: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct StreamingConf {
    pub retained_queries: usize,
    pub retained_progress: usize,
}

impl Default for StreamingConf {
    fn default() -> Self {
        StreamingConf { retained_queries: 100, retained_progress: 100 }
    }
}

pub const EVENT_PREFIX: &str = "org.apache.spark.sql.streaming.StreamingQueryListener$";

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        Value::String(s) => s.parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

fn long(v: &Value) -> i64 {
    num(v).map(|f| f as i64).unwrap_or(0)
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

/// `2026-12-03T10:15:30.123Z`
fn iso_ms(v: &Value) -> Option<i64> {
    v.as_str().and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok()).map(|t| t.timestamp_millis())
}

pub fn on_event(queries: &mut BTreeMap<String, StreamingQuery>, kind: &str, v: &Value, conf: &StreamingConf) {
    // the parser passes the class name after its package: `StreamingQueryListener$QueryStartedEvent`
    let kind = kind.rsplit('$').next().unwrap_or(kind);
    match kind {
        "QueryStartedEvent" => {
            let Some(run_id) = text(&v["runId"]) else { return };
            let q = queries.entry(run_id.clone()).or_default();
            q.id = text(&v["id"]).unwrap_or_default();
            q.run_id = run_id;
            q.name = text(&v["name"]);
            q.start_ms = iso_ms(&v["timestamp"]).unwrap_or(q.start_ms);
            q.active = true;
        }
        "QueryProgressEvent" => {
            let p = &v["progress"];
            let Some(run_id) = text(&p["runId"]) else { return };
            let q = queries.entry(run_id.clone()).or_insert_with(|| StreamingQuery {
                // started before the log began (or its start event was lost)
                id: text(&p["id"]).unwrap_or_default(),
                run_id,
                name: text(&p["name"]),
                start_ms: iso_ms(&p["timestamp"]).unwrap_or(0),
                active: true,
                ..Default::default()
            });
            q.batches_seen += 1;
            let state = p["stateOperators"].as_array().map(Vec::as_slice).unwrap_or(&[]);
            q.progress.push_back(StreamingProgress {
                batch_id: long(&p["batchId"]),
                timestamp_ms: iso_ms(&p["timestamp"]).unwrap_or(0),
                batch_duration_ms: long(&p["batchDuration"]),
                num_input_rows: long(&p["numInputRows"]),
                input_rows_per_second: num(&p["inputRowsPerSecond"]),
                processed_rows_per_second: num(&p["processedRowsPerSecond"]),
                durations_ms: p["durationMs"].as_object().map(|m| m.iter().map(|(k, v)| (k.clone(), long(v))).collect()).unwrap_or_default(),
                watermark: text(&p["eventTime"]["watermark"]),
                state_rows_total: state.iter().map(|s| long(&s["numRowsTotal"])).sum(),
                state_rows_updated: state.iter().map(|s| long(&s["numRowsUpdated"])).sum(),
                state_memory_bytes: state.iter().map(|s| long(&s["memoryUsedBytes"])).sum(),
                sources: p["sources"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .map(|s| SourceProgress {
                                description: text(&s["description"]).unwrap_or_default(),
                                num_input_rows: long(&s["numInputRows"]),
                                input_rows_per_second: num(&s["inputRowsPerSecond"]),
                                processed_rows_per_second: num(&s["processedRowsPerSecond"]),
                                max_offsets_behind_latest: num(&s["metrics"]["maxOffsetsBehindLatest"]),
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
                sink: text(&p["sink"]["description"]),
            });
            while q.progress.len() > conf.retained_progress {
                q.progress.pop_front();
            }
        }
        "QueryTerminatedEvent" => {
            let Some(run_id) = text(&v["runId"]) else { return };
            if let Some(q) = queries.get_mut(&run_id) {
                q.active = false;
                q.exception = text(&v["exception"]);
                // the event has no time of its own; Spark uses the clock
                q.end_ms = q.progress.back().map(|p| p.timestamp_ms + p.batch_duration_ms).or(Some(q.start_ms));
            }
            // Spark keeps the newest `retainedQueries` finished runs
            let mut done: Vec<(i64, String)> = queries.values().filter(|q| !q.active).map(|q| (q.end_ms.unwrap_or(0), q.run_id.clone())).collect();
            if done.len() > conf.retained_queries {
                done.sort();
                for (_, r) in &done[..done.len() - conf.retained_queries] {
                    queries.remove(r);
                }
            }
        }
        // QueryIdleEvent: nothing to keep
        _ => {}
    }
}

/// A run whose input outpaces what it processes: median input rate over the
/// last batches above the median processing rate by more than `ratio`.
pub struct Behind {
    pub batches: usize,
    pub input_rps: f64,
    pub processed_rps: f64,
    pub max_offsets_behind: Option<f64>,
}

pub fn falling_behind(q: &StreamingQuery, min_batches: usize, ratio: f64) -> Option<Behind> {
    let recent: Vec<&StreamingProgress> = q.progress.iter().rev().take(20).collect();
    let pairs: Vec<(f64, f64)> =
        recent.iter().filter_map(|p| Some((p.input_rows_per_second?, p.processed_rows_per_second?))).filter(|(i, _)| *i > 0.0).collect();
    if pairs.len() < min_batches {
        return None;
    }
    let median = |mut v: Vec<f64>| {
        v.sort_by(f64::total_cmp);
        v[v.len() / 2]
    };
    let input = median(pairs.iter().map(|p| p.0).collect());
    let processed = median(pairs.iter().map(|p| p.1).collect());
    (input > processed * ratio).then(|| Behind {
        batches: pairs.len(),
        input_rps: input,
        processed_rps: processed,
        max_offsets_behind: recent.first().and_then(|p| p.sources.iter().filter_map(|s| s.max_offsets_behind_latest).reduce(f64::max)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn progress(run: &str, hour: u32, batch: i64, input: f64, processed: f64) -> Value {
        json!({"progress": {"id": "q", "runId": run, "name": "orders", "timestamp": format!("2026-12-03T{hour}:00:{:02}.000Z", batch % 60), "batchId": batch,
            "batchDuration": 900, "numInputRows": 100, "inputRowsPerSecond": input, "processedRowsPerSecond": processed,
            "durationMs": {"addBatch": 700, "triggerExecution": 900},
            "eventTime": {"watermark": "2026-12-03T09:59:00.000Z"},
            "stateOperators": [{"numRowsTotal": 10 * batch, "numRowsUpdated": 5, "memoryUsedBytes": 1024}],
            "sources": [{"description": "KafkaV2[Subscribe[orders]]", "numInputRows": 100, "inputRowsPerSecond": input, "processedRowsPerSecond": processed,
                         "metrics": {"maxOffsetsBehindLatest": "5000"}}],
            "sink": {"description": "DeltaSink[s3://x]"}}})
    }

    #[test]
    fn lifecycle_retention_and_lag() {
        let conf = StreamingConf { retained_queries: 1, retained_progress: 5 };
        let mut qs = BTreeMap::new();
        on_event(&mut qs, "org.apache.spark.sql.streaming.StreamingQueryListener$QueryStartedEvent", &json!({"id": "q", "runId": "r1", "name": "orders", "timestamp": "2026-12-03T10:00:00.000Z"}), &conf);
        for b in 0..12 {
            on_event(&mut qs, "QueryProgressEvent", &progress("r1", 10, b, 2000.0, 1000.0), &conf);
        }
        // NaN rates (an empty batch) are not numbers
        on_event(&mut qs, "QueryProgressEvent", &json!({"progress": {"runId": "r1", "batchId": 12, "inputRowsPerSecond": "NaN"}}), &conf);
        let q = &qs["r1"];
        assert_eq!((q.batches_seen, q.progress.len()), (13, 5));
        assert_eq!(q.progress.back().unwrap().input_rows_per_second, None);
        assert_eq!(q.progress[0].state_rows_total, 80);
        let b = falling_behind(q, 3, 1.1).expect("input at twice the processing rate");
        assert_eq!((b.input_rps, b.processed_rps), (2000.0, 1000.0));
        assert_eq!(b.max_offsets_behind, None, "the newest batch carries no source metrics");

        on_event(&mut qs, "QueryTerminatedEvent", &json!({"id": "q", "runId": "r1", "exception": "boom"}), &conf);
        on_event(&mut qs, "QueryStartedEvent", &json!({"id": "q", "runId": "r2", "timestamp": "2026-12-03T11:00:00.000Z"}), &conf);
        on_event(&mut qs, "QueryProgressEvent", &progress("r2", 11, 0, 10.0, 1000.0), &conf);
        on_event(&mut qs, "QueryTerminatedEvent", &json!({"id": "q", "runId": "r2"}), &conf);
        assert_eq!(qs.keys().collect::<Vec<_>>(), vec!["r2"], "only the newest finished run is retained");
        assert!(falling_behind(&qs["r2"], 1, 1.1).is_none());
    }
}
