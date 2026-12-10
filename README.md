# spark-history-rs (v1: drop-in)

A Rust port of the Apache Spark 4.0.1 History Server. Point it at the same
event-log directory and the same `spark-defaults.conf`, and it serves the same
`/api/v1` REST API and the same web UI on the same port.

The goal of this branch is **exact compatibility**, not new features. The
upgraded version with diagnostics and a new UI lives on the `shs-rs-v2` branch.

## Run

```bash
cargo build --release
# same configuration sources as Spark: spark-defaults.conf, SPARK_HISTORY_OPTS, --conf
SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:///tmp/spark-events" \
  ./target/release/spark-history-rs
# or
./target/release/spark-history-rs --properties-file /etc/spark/spark-defaults.conf
```

Then open http://localhost:18080.

Supported settings include `spark.history.fs.logDirectory`,
`spark.history.ui.port`/`host`, `spark.history.fs.update.interval`,
`spark.history.retainedApplications`, `spark.ui.retained*`,
`spark.sql.ui.retainedExecutions`, `spark.ui.dagGraph.retainedRootRDDs`,
and `spark.redaction.regex`.

## How compatibility is checked

`tools/capture_golden.py` crawls every `/api/v1` endpoint of a real Spark
4.0.1 History Server, recording roughly 6,600 responses. Those include
error cases, query parameters and every app, job, stage, task page and SQL
execution. `tools/compare.py` replays the same requests against this server
and diffs status codes and bodies **byte for byte**.

```bash
./tools/run_compat_tests.sh
```

The event logs come from real Spark runs (`tools/gen_workloads.py`,
`tools/gen_cluster.py`) and cover:

- local mode and local-cluster mode
- plain, zstd, lz4 and snappy codecs, plus rolling `eventlog_v2_*` directories
- an in-progress log and a multi-attempt application
- SQL with AQE, caching and block updates
- fetch failures, task retries, executor exclusion and executor loss
- job cancellation, and a log with 365 executor removals

Two cases could not be triggered in a real run, speculative tasks and a
killed attempt. `tools/synth.py` injects them into a log, and real Spark
still produced the expected answers. A third suite runs with small retention
limits, so the cleanup paths are exercised.

| Suite | Responses | Byte-identical | Notes |
|---|---|---|---|
| golden (codecs, rolling, in-progress) | 3,005 | 2,992 | the other 13 differ only in clock-derived fields of the running app (`duration`, `lastUpdated`) |
| golden2 (cluster, failures, attempts) | 2,666 | 2,666 | |
| golden3 (golden2 with tiny retention limits) | 980 | 980 | |
| 410 MB log, 71,229 tasks (sampled crawl, not in repo) | 627 | 627 | |

Getting to byte-identical meant reproducing Spark's quirks, not just its
schema. These include:

- Jackson's pretty-printer spacing and Java's `Double.toString`
- Java `Formatter` rounding, which widens a `Float` to `double` before formatting
- the iteration order of Scala immutable and mutable hash maps
- the KVStore index ordering behind `/executors` and task lists
- `TaskMetrics` stored as negative values for failed tasks
- a read/write key mismatch in Spark's JsonProtocol that leaves push-shuffle metrics at zero

Unit tests in `src/compat` pin each of these.

The UI uses Spark's own static assets (jQuery, DataTables, vis-timeline,
dagre-d3), embedded in the binary. The server-rendered pages are ported from
Spark's Scala page classes. A headless Chrome pass over every page reported no
JavaScript errors.

## Performance

These numbers are from **one run each** on a 2-vCPU Xeon @ 2.3 GHz with 7 GB
RAM, comparing Spark's History Server on JDK 21 (2 GB daemon memory) with
this server. The input is one 410 MB uncompressed event log: 71,229 tasks
and 18 SQL jobs.

| | Spark SHS | spark-history-rs |
|---|---|---|
| Startup until the app list is served | 19.08 s | 0.51 s |
| First load of the application (full replay) | 7.74 s | 5.03 s |
| Warm request (`/jobs`) | 0.145 s | 0.002 s |
| Peak RSS | 578 MB | 105 MB |

Treat these as indicative, not as a benchmark: one machine, one log, no
repetitions. Spark's startup figure includes JVM startup and its first
listing scan. Replay is single-threaded in v1.

## Known limitations

- Local filesystem only (`file:` paths). HDFS, S3, GCS and ADLS are on the v2 branch.
- No ACLs, Kerberos/SPNEGO or authentication filters.
- No event-log cleaner (`spark.history.fs.cleaner.*`), and no disk-backed
  store (`spark.history.store.path`). Apps are replayed into memory with an
  LRU cache.
- The task table in the UI sorts client-side; the server does not page through
  `taskTable` like Spark's DataTables backend does for very large stages.
- The DStreams Streaming tab and Structured Streaming tab are not ported.
- Executor thread dumps return 503, the same as Spark for a completed app.
- Only Spark 4.0.x event logs have been verified. Older 3.x logs should
  parse, but they are not covered by the suite.

## Layout

```
src/compat     Java/Scala/Jackson behaviours (formatting, hash-map ordering)
src/events.rs  SparkListenerEvent parsing (JsonProtocol port)
src/status     AppStatusListener, SQLAppStatusListener, store, API models
src/eventlog   codecs, single-file and rolling logs, listing and replay
src/provider   FsHistoryProvider: scanning, attempts, LRU app cache
src/api.rs     /api/v1 routes, parameters and error responses
src/ui         Spark's HTML pages and embedded static assets
tools/         golden capture, differential compare, workload generators
testdata/      event logs and recorded Spark responses for the suite
```

## License

Apache License 2.0. This is a port of Apache Spark code, which is also
Apache-2.0. The bundled UI assets keep their own licenses: see
`assets/licenses/`.
