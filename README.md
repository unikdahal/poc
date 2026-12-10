# Ember

Ember is a Spark History Server written in Rust. It is a drop-in replacement
for Spark's: it reads the same event logs, honours the same
`spark-defaults.conf`, and serves the same `/api/v1`, byte for byte. On top
of that it adds:

- a searchable history of every SQL statement across all engines, Kyuubi
  engines included, by day and by SQL text;
- automatic diagnosis of each run (skew, spill, GC time, lost executors,
  small files, idle cores, missed broadcast joins);
- cost estimates;
- run-to-run comparison;
- table lineage for lakehouse queries;
- read-only SQL over all runs;
- a new web UI.

![Diagnosis of a skewed run](docs/diagnosis.png)

This is the `shs-rs-v2` branch. The plain drop-in port, without the
additions, is the `shs-rs-v1` branch.

```
crates/
  ember-core         event-log parsing and the status engine (byte-compatible with Spark 4.0.1)
  ember-ingest       local + object storage (OpenDAL), parallel replay, live tailing, indexing
  ember-store        snapshots, SQLite catalog, Parquet warehouse
  ember-diagnostics  bottleneck rules, plan parser (tables read/written), cost, run diff
  ember-query        read-only SQL over the warehouse (Apache DataFusion)
  ember-search       the statement store behind Query history: day partitions, text search
  ember-api          /api/v1, /v2, /metrics, the new UI, and the classic Spark UI under /classic
  ember-cli          the `ember` binary
ui/                  Vite + React 19 + TypeScript + Tailwind, embedded in the binary
tools/               compatibility suite, live-tail test, UI smoke test, fixture generator
testdata/            recorded Spark responses, real event logs, diagnostic fixtures
```

## Build and run

```bash
(cd ui && npm ci && npm run build)       # the UI is embedded at compile time
cargo build --release
./target/release/ember --properties-file /etc/spark/spark-defaults.conf
```

Without `ui/dist` the binary still builds and serves the classic Spark UI.

Configuration comes from these sources, later ones winning:

1. `spark-defaults.conf`
2. `ember.toml` (`--config`)
3. `SPARK_HISTORY_OPTS`
4. `EMBER_LOG_DIR`, `EMBER_PORT`, `EMBER_DATA_DIR`
5. `--conf k=v` or `-Dk=v`

Spark's names are the canonical ones; `ember.toml` also accepts the short
aliases `ingest.log_directory`, `server.port` and `store.data_dir`.

| Setting | Default | |
|---|---|---|
| `spark.history.fs.logDirectory` | `file:/tmp/spark-events` | `file:`, `s3a://`, `gs://`, `abfss://`, `wasbs://`, `hdfs://` (feature `hdfs`) |
| `spark.history.fs.update.interval` | `10s` | scan interval |
| `ember.data.dir` | `./ember-data` | catalog, snapshots, warehouse |
| `ember.index.enabled` | `true` | background indexing, diagnostics, `/v2` |
| `ember.tail.enabled` | `true` | incremental replay of running apps |
| `ember.replay.threads` | CPU count | JSON parser threads per replay |
| `ember.queries.retentionDays` | `30` | how long SQL statements stay searchable, independent of the event logs |
| `ember.queries.cacheMb` | `256` | memory for cached statement metadata (least recently used days are dropped) |
| `ember.cost.vcpuHourUsd` / `memoryGbHourUsd` / `spotDiscount` | 0.034 / 0.0045 / 0 | placeholder prices: set your own |
| `ember.query.maxRows` / `timeout` / `maxMemoryMb` | 10000 / 30s / 1024 | limits for `POST /v2/sql` |
| `ember.storage.<key>` | | passed to OpenDAL as-is |

For object stores, the Hadoop settings already in `spark-defaults.conf` are
mapped to OpenDAL. These include `spark.hadoop.fs.s3a.endpoint`,
`spark.hadoop.fs.s3a.access.key` and `secret.key`, and
`spark.hadoop.fs.azure.account.key.<host>`. Otherwise the usual
environment credential chains apply.

## What is verified, and how

Every number below was measured on one machine: 2 vCPUs (Xeon @ 2.3 GHz) and
7 GB RAM, one run each unless stated otherwise.

**Drop-in compatibility.** `tools/run_compat_tests.sh` replays about 6,650
recorded responses from the real Spark 4.0.1 History Server and diffs them
byte for byte:

| Suite | Responses | First load (replay) | After restart (from snapshots) |
|---|---|---|---|
| codecs, rolling logs, in-progress | 3,005 | 2,992 identical | 2,992 identical |
| cluster, failures, attempts | 2,666 | all identical | all identical |
| same logs, tiny retention limits | 980 | all identical | all identical |

In the first suite, the other 13 responses differ only in values Spark
computes from the wall clock for a running app. On a 410 MB log with 71,229
tasks, a sampled crawl of 627 responses was identical too.

**Object storage.** The same suites were run against S3 (moto) and Azure
Blob (Azurite) emulators. Every response was identical except `lastUpdated`,
which is the object's upload time, as it would be in Spark. GCS and HDFS are
wired up but **not tested**.

**Speed and memory.** On a 1.1 GB uncompressed log (192,000 tasks, 48 SQL
queries), comparing Spark 4.0.1's History Server (JDK 21, 4 GB daemon heap)
with Ember:

| | Spark SHS | Ember, first load | Ember, after restart |
|---|---|---|---|
| Startup until the app list is served | 4.26 s | 0.43 s | 0.41 s |
| First request for the app | 14.0 s | 3.7 s (replay) | 0.44 s (snapshot) |
| Warm request (`/jobs`) | 0.162 s | 0.001 s | 0.001 s |
| Peak RSS | 1,378 MB | 380 MB | 268 MB |

Spark's column and Ember's startup row are single runs. Ember's other
figures are medians of five runs on 2026-12-10, with peak RSS read after
background indexing finished. An earlier version of this table gave 3.19 s,
323 MB and 212 MB for Ember; the previous commit, rebuilt and measured the
same way on the same day, gives the same figures as the current one, so the
difference is in the measurement, not in the code.

A replay parses each line's JSON in parallel with `sonic-rs`, then applies
events in log order. On its own, it handles the 1.1 GB log in 4.0 to 4.3 s
with two threads; the 410 MB log takes 1.25 s, against 5.0 s in v1.
Indexing the 1.1 GB run (diagnosis, snapshot, Parquet) takes another 1.1 s
in the background and writes a 6.6 MB snapshot and 3.9 MB of Parquet.

**Running applications.** `tools/live_tail_test.py` appends the 410 MB log to
an `.inprogress` file over about 40 s, cutting lines anywhere. A second
server replays the whole log on every change, as Spark does, and serves as
the reference. The result:

- the app was listed as running after 1.0 s;
- at three pauses mid-stream, jobs, stages, executors and SQL matched the
  full replay (ignoring wall-clock fields);
- after the rename to the final name, all 43 endpoints were byte-identical,
  including the task lists of every stage (71,234 tasks). No task was
  duplicated or lost.

**Diagnostics.** `cargo test -p ember-diagnostics` runs one synthetic log per
rule (`tools/gen_fixtures.py`). Each log must produce exactly its finding,
with the expected severity and a recommendation. The diff engine must also
report `BroadcastHashJoin -> SortMergeJoin` together with the config change
that caused it. All 10 tests pass.

**Query history.** Tested on real Spark 3.5.8 logs written by
`tools/gen_kyuubi.py`: three long-lived engines running statements from
five users the way Kyuubi's Spark engine runs them (a job group per
statement, `kyuubi.session.user` and `kyuubi.statement.id` as job
properties), including runtime failures. Ember found 457 statements; in the
first engine that is each of its 116 job groups plus the 2 commands that
ran no job. 451 have their user; the other 6 are `CREATE DATABASE`
commands, which start no job, so the Spark events never name their user.
All 18 failures have Spark's error. The extra SQL execution Spark runs to
collect a command's result is folded into the command's statement. Kyuubi's own
`SparkOperationEvent` and `SessionEvent` (written to the event log by
default) need Kyuubi's classes, so their handling is covered by unit tests
built from Kyuubi's source, not by a real engine. A statement that fails
during analysis (an unknown column or table) posts no Spark event at all:
without Kyuubi's events it cannot be seen.

`cargo run --release -p ember-search --example search_bench` writes one day
of synthetic statements and times searches over it. Search times in
milliseconds; "cold" means the page cache was dropped first:

| One day of | 100,000 statements (30 MiB) | | 1,000,000 statements (299 MiB) | |
|---|---|---|---|---|
| | warm | cold | warm | cold |
| No text, newest 200 | 13 | 252 | 1,693 | 2,139 |
| A user's statements | 8 | | 1,637 | |
| Text in 10% of statements | 121 | 307 | 2,668 | 3,325 |
| Text in one statement | 24 | | 1,566 | |
| Text in none | 8 | | 1,404 | |
| One hour, text in 10% | 7 | | 1,347 | 2,218 |

At 1,000,000 statements a day the day's metadata no longer fits the default
256 MB cache, so each search decodes it again; `ember.queries.cacheMb`
trades memory for speed there.

**Deep plans.** Spark accepts plans nested up to 1,000 JSON levels.
`sonic-rs` stops at 255 and `serde_json` at 128, and both failures used to
drop the event silently: a plan more than about 64 operators deep lost its
graph. Lines too deep for `sonic-rs` are now parsed by `serde_json` with
no depth limit, and every thread that parses or walks plans has a 64 MiB
stack (reserved address space; only touched pages use memory).
`crates/ember-core/tests/deep_plan.rs` replays a plan 400 operators deep.

**UI.** `tools/ui_smoke.py` opens every view in headless Chrome against the
embedded binary and fails on console errors or missing content. The task
timeline is drawn with WebGL2 instanced quads, falling back to Canvas 2D.
Its frame rate on a real GPU is **not verified**: this machine has none.
With software rendering (llvmpipe), 500,000 synthetic tasks
(`/dev/timeline?n=500000`) redraw at about 6 fps.

## The UI

The home page is **Query history**: every SQL statement across all engines,
one day at a time. Type part of the SQL (case and spacing don't matter),
filter by user, status and duration, and drag across the day's chart to
narrow the time window. A search never covers more than 24 hours, which
keeps every search to at most two days of data. Each statement opens a
profile: its SQL, totals, the operators that took the time, the plan, and
earlier runs of the same query (same text apart from literals).

![Query history](docs/query-history.png)

**Engines** lists runs with severity, cost and findings. Search matches
names, users, tags and the tables a run touched.

Each run's page opens on its diagnosis, under a strip that shows busy cores
(coloured) against allocated cores (grey) over the run's lifetime. Its tabs
are:

- **Timeline:** every task, coloured by how much slower it ran than its
  stage's median.
- **Queries:** each SQL plan, coloured by time, spill, shuffle or rows.
- **Stages:** each stage with its task-duration distribution.
- **Executors**
- **Cost**

Other pages cover pipelines (trends across runs), tables (lineage), run
comparison and the SQL console. Spark's original UI stays available at
`/classic`. Spark UI links such as `/history/<app>/jobs/` open the matching
view.

![Task timeline](docs/timeline.png)
![Run comparison](docs/compare.png)

## /v2 API

| Endpoint | |
|---|---|
| `GET /v2/status` | counts, index queue, live tails |
| `GET /v2/apps?q=&severity=` | runs with cost, severity, totals; `q` matches name, id, user, tags and tables |
| `GET /v2/apps/{id}[/{attempt}]/diagnostics` | findings with evidence, cost estimate, utilisation, tables, changes since the previous run |
| `GET /v2/apps/{id}/timeline/tasks` | packed binary task timeline (`EMB1` header + typed columns) |
| `GET /v2/apps/{id}/utilization?bucket=1s\|5s\|30s` | allocated vs busy cores over time |
| `GET /v2/apps/{id}/sql/{exec}/graph` | plan graph with per-operator time, spill, shuffle and rows |
| `GET /v2/apps/{id}/stages/{s}/{a}/skew` | per-task distribution of one stage |
| `GET /v2/tables`, `/v2/tables/{name}/runs` | lineage: which runs read or wrote a table |
| `GET /v2/pipelines`, `/v2/pipelines/{fp}/trends?days=30` | runs grouped by normalised app name |
| `GET /v2/diff?base=&target=` | config, totals, join-strategy and stage-time changes |
| `POST /v2/sql` `{"sql": "..."}` | read-only SQL; tables `jobs`, `stages`, `tasks`, `executors`, `sql_executions`, `sql_plan_nodes`, `environment`, each with `date`, `app_id`, `attempt` columns |
| `GET /v2/queries?from=&to=&q=&user=&state=&app=&minDurationMs=&fp=&sort=&limit=` | SQL statements submitted in `[from, to)` (epoch ms, at most 24 hours), with text snippets, facets and a histogram of matches |
| `GET /v2/queries/{app}/{attempt\|_}/{key}[?plan=false]` | one statement with its full SQL and the plan of its longest SQL execution |
| `GET /v2/query-runs/{fingerprint}?around=&limit=` | runs of the same query nearest in time |
| `GET /metrics` | Prometheus |

## How Query history works

While a log is replayed, every SQL statement becomes one record, keyed by
Kyuubi's statement id, else the Spark job group, else the root SQL
execution. It holds the text, the user, the state and error, and totals
from its tasks: run and CPU time, bytes read, shuffled and spilled, and
the tables read and written. Statements are tracked from the raw events,
so Spark's `retainedJobs` and `retainedExecutions` limits don't drop them.
A job group that ran no SQL is not a statement.

The indexer writes each engine's statements to one file per UTC day:
`<data>/queries/<YYYY-MM-DD>/<app>__<attempt>.emq`. The file holds the
statements' metadata, then their SQL in zstd blocks of about 2 MiB, each
with a Bloom filter of the trigrams in its lower-cased,
whitespace-collapsed text. A search reads the metadata of at most two days,
filters on it, and decompresses a text block only when its Bloom filter
holds every trigram of the search text. Cost per statement is its task
time priced at the engine's average cost per allocated core, so an
engine's idle time is not charged to whoever ran queries on it.

Statements are kept for `ember.queries.retentionDays`, even after Spark's
cleaner deletes the engine's log; the profile then says the plan is no
longer available.

## Diagnosis rules

The thresholds follow the design spec. Each finding carries the numbers that
triggered it. Recommendations are phrased as what to try: an event log shows
symptoms, not their cause.

| Rule | Fires when |
|---|---|
| Skew | at least 20 tasks, p99 > 30 s, and p99/median > 5 in duration or in shuffle read |
| Spill | a stage spilled more than 100 MiB to disk |
| GC time | GC took more than 15% of task run time (stage over 60 s). It is reported as a measurement only; Ember gives no GC-tuning advice |
| Lost executors | the removal reason says the container was killed for memory (exit 137, OOM, memory limits) |
| Small files | a scan read at least 1,000 files averaging under 8 MiB |
| Idle cores | over 40% of allocated core time idle, in apps over 2 minutes |
| Missed broadcast | a sort-merge join with one side under 100 MiB while `autoBroadcastJoinThreshold` is -1 |

Cost is an estimate:

    executor lifetime × (cores × $/vCPU-hour + container GiB × $/GiB-hour) × (1 − spot discount)

Container memory comes from the app's own `spark.executor.memory` plus
overhead. Profiles can match on tags (`spark.ember.tag.*`, Kubernetes driver
labels, YARN tags).

## Deviations from the design spec, and why

- **`/api/v1` is served from the replayed status store, not from Parquet
  through DataFusion.** Matching Spark byte for byte depends on its listener
  semantics: retention, write points, Scala collection ordering and negative
  metrics for failed tasks. A flattened table cannot reproduce these. The
  warehouse and DataFusion power `/v2/sql` instead.
- **`/api/v1/version` stays `4.0.1`**, because clients compare versions.
- **Warehouse layout is `<table>/date=/app_id=/attempt=/data.parquet`.** The
  partition directories have to be innermost for hive-style discovery.
- **Not built yet:** HA mode (Postgres catalog, multiple ingest workers),
  OIDC, SPNEGO and ACLs, the zero-fork JVM push plugin, the event-log
  cleaner, and serving the warehouse from object storage. The SQL console
  uses CodeMirror rather than Monaco.

## License

Apache License 2.0. The engine is a port of Apache Spark code (Apache-2.0).
The classic UI's bundled assets keep their own licenses: see
`crates/ember-api/assets/licenses/`.
