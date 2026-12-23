# Ember

Ember is a Spark History Server written in Rust. It is a drop-in replacement
for Spark's: it reads the same event logs, honours the same
`spark-defaults.conf`, and serves the same `/api/v1`, byte for byte. On top
of that it adds:

- a searchable history of every SQL statement across all engines, Kyuubi
  engines included, by day and by SQL text;
- a failure dashboard with trends, grouped errors and links to affected queries
- automatic diagnosis of each run (skew, spill, GC time, lost executors,
  small files, idle cores, missed broadcast joins, streaming backlog);
- Structured Streaming runs: rates, batch durations, state and sources;
- cost estimates;
- SQL comparison across engines, including Comet native coverage and fallback reasons;
- table lineage for lakehouse queries;
- read-only SQL over all runs;
- a new web UI;
- a container image and Helm chart for Kubernetes (see
  [docs/kubernetes.md](docs/kubernetes.md)).

For **20,000 engines on S3 with 5 GB of RAM and a 15 GB PVC**, see the
[deployment guide](docs/kubernetes.md#s3-profile-for-20000-engines-on-5-gb-ram-and-a-15-gb-pvc)
and the [Helm override](deploy/helm/ember/values-s3-5gb.yaml). It keeps the
engine listing, recent SQL history and compact Comet summaries on the PVC.
It disables the warehouse SQL console and full snapshots.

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

To run it on your machine (Docker or from source), develop it, or run the
tests, see [docs/local.md](docs/local.md).

On Kubernetes, use the image (`docker build .`) and the Helm chart in
`deploy/helm/ember`. [docs/kubernetes.md](docs/kubernetes.md) covers
storage identity, proxies, access control and sizing.

Configuration comes from these sources, later ones winning:

1. `spark-defaults.conf`. `--properties-file` may be repeated, and later files win, so a Secret can add to a ConfigMap.
2. `ember.toml` (`--config`)
3. `SPARK_HISTORY_OPTS`
4. `EMBER_LOG_DIR`, `EMBER_PORT`, `EMBER_DATA_DIR`
5. `--conf k=v` or `-Dk=v`

As in Spark, `${env:NAME}` in a value is replaced by that environment
variable.

Spark's names are the canonical ones; `ember.toml` also accepts the short
aliases `ingest.log_directory`, `server.port` and `store.data_dir`.

| Setting | Default | |
|---|---|---|
| `spark.history.fs.logDirectory` | `file:/tmp/spark-events` | `file:`, `s3a://`, `gs://`, `abfss://`, `wasbs://`, `hdfs://` (feature `hdfs`) |
| `spark.history.fs.update.interval` | `10s` | scan interval |
| `ember.data.dir` | `./ember-data` | catalog, snapshots, warehouse |
| `ember.index.enabled` | `true` | background indexing, diagnostics, `/v2` |
| `ember.tail.enabled` | `true` | incremental replay of running apps |
| `ember.listing.maxAge` | `10d` | only logs modified within this window are listed (decided from the storage listing, no read); `0` lists all. The cleaner still applies to older logs. |
| `ember.listing.lazy` | `true` | list a log from its head and, uncompressed, its last `spark.history.fs.endEventReparseChunkSize`; never decode a whole compressed log or re-parse a whole log to list it |
| `ember.listing.threads` | `8` | parallel log reads while listing |
| `ember.listing.persist` | `true` | save the listing in `ember.data.dir` so a restart re-reads only changed logs |
| `ember.index.maxAge` | `ember.listing.maxAge` | background indexing covers attempts updated within this window, newest first; others are indexed when opened |
| `ember.tail.maxActive` | unlimited | maximum retained live engine listeners, with the least recently viewed dropped first |
| `ember.tail.idleTimeout` | `15min` | a running application is followed live only while it was opened within this time |
| `ember.replay.threads` | the container's CPU quota, else up to 8 | JSON parser threads per replay (`EMBER_CPUS` overrides the CPU count) |
| `ember.replay.maxConcurrent` | 1 under 8 GiB of memory, else half the CPUs | cold replays that may run at once |
| `ember.memory.limitMb` | the container's memory limit | the memory the defaults below are sized from |
| `ember.memory.highWaterMb` | 60% of the limit | background indexing pauses (and the UI cache shrinks) while the process uses more |
| `ember.cache.strict` | `false` | skip caching even a single application if it exceeds the estimated UI cache budget |
| `ember.cache.maxMemoryMb` | 20% of the memory limit (at least 64 MiB), else 1 GiB | memory for loaded applications. `spark.history.retainedApplications` also caps their number. |
| `ember.ui.maxTotalTasks` | 15% of the memory limit / 1.1 KB, minimum 10,000, unlimited without a memory limit | cap on stored task rows per application. Eviction prefers keeping 1,000 per stage, then drops older samples if needed. Stage and job totals remain intact. Task quantiles reflect retained rows. |
| `ember.io.recursiveListing` | `false` | group rolling Spark logs from one paginated S3 listing of a dedicated prefix |
| `ember.io.firstRange` / `ember.io.maxRange` | `256k` / `2m` | initial and largest contiguous object reads, clamped to 4 KiB through 32 MiB |
| `ember.io.connectTimeout` / `timeout` / `ioTimeout` / `retries` / `proxy` | 10s / 60s / 60s / 4 / none | object-store requests; S3A's `fs.s3a.connection.*`, `attempts.maximum` and `proxy.*` are honoured |
| `ember.snapshots.maxDiskUsage` | `spark.history.store.maxDiskUsage`, else `10g` | disk for application snapshots. Zero disables snapshots, and garbage collection removes old copies |
| `ember.data.minFree` | `0` | pause new indexing work below this much free space on the data volume |
| `ember.warehouse.enabled` | `true` | write Parquet data for the SQL console and serve warehouse queries |
| `ember.queries.persistComet` | `false` | save up to 32 KiB of Comet diagnostics per profiled statement during full indexing |
| `ember.queries.maxDiskUsage` | unlimited | limit compressed statement files, dropping older days and then older writes first |
| `ember.queries.maxConcurrent` / `ember.api.maxConcurrent` | 4 / 16 | separate limits for query searches and other expensive routes. Requests waiting over 15 seconds receive HTTP 503 |
| `ember.queries.retentionDays` | `30` | how long SQL statements stay searchable, independent of the event logs |
| `ember.queries.cacheMb` | 8% of the memory limit, 32–256 MiB, else 256 MiB | memory for cached statement metadata (least recently used files are dropped) |
| `ember.cost.vcpuHourUsd` / `memoryGbHourUsd` / `spotDiscount` | 0.034 / 0.0045 / 0 | placeholder prices: set your own |
| `ember.query.maxRows` / `timeout` / `maxMemoryMb` | 10000 / 30s / 20% of the memory limit, 128–1024 MiB, else 1024 MiB | limits for `POST /v2/sql` |
| `ember.storage.<key>` | | passed to OpenDAL as-is |
| `ember.auth.userHeader` / `groupsHeader` | | headers an authenticating proxy sets: who is asking, for the ACLs |
| `ember.health.scanStallTimeout` | `30min` | `/healthz` fails while a log scan runs longer than this |
| `EMBER_LOG_FORMAT` (env) | text | `json` for one JSON object per log line |

These Spark history server settings behave as in Spark:

| Setting | |
|---|---|
| `spark.ui.proxyBase` | path prefix behind a proxy. `APPLICATION_WEB_PROXY_BASE` and `X-Forwarded-Context` also work. |
| `spark.history.ui.acls.enable`, `spark.history.ui.admin.acls[.groups]` | access control (see below) |
| `spark.history.custom.executor.log.url` [`.applyIncompleteApplication`] | executor log links built from `{{ATTRIBUTE}}` placeholders, `{{FILE_NAME}}` included |
| `spark.history.fs.cleaner.enabled` / `interval` / `maxAge` / `maxNum` | deletes old event logs. This is the only time Ember writes to the log directory. |
| `spark.history.retainedApplications`, `spark.ui.retained*`, `spark.sql.ui.retainedExecutions` | as in Spark |
| `spark.sql.streaming.ui.retainedQueries` / `retainedProgressUpdates` | Structured Streaming retention |
| `spark.redaction.regex` | values hidden in the environment, the warehouse and run diffs |

For object stores, the Hadoop settings already in `spark-defaults.conf` are
mapped to OpenDAL:

- S3A: endpoint, region, keys, path-style access, assumed roles, anonymous access and per-bucket overrides.
- ABFS: SharedKey, OAuth client credentials and SAS. `abfss://` uses the Data Lake Gen2 API on the dfs endpoint.

Otherwise each cloud's default credential chain applies. That chain includes
EKS IRSA and Pod Identity, AKS workload identity and GKE workload identity.

### Access control

With `spark.history.ui.acls.enable=true`, an attempt is visible to:

- its owner;
- the users and groups in its own `spark.admin.acls[.groups]` and `spark.ui.view.acls[.groups]`;
- the history admins.

This matches Spark. Ember does not authenticate anyone. Like Spark behind
a servlet filter, it takes the user, and optionally the groups, from headers
set by an authenticating proxy (`ember.auth.userHeader`, `groupsHeader`).
Only that proxy must be able to reach Ember.

What changes for a non-admin:

- `/api/v1/applications` stays unfiltered, as in Spark.
- Everything under one application answers 403, with Spark's message.
- Ember's own lists and statement search show only visible runs.
- Each engine's ACLs are stored with its statements, so the statements stay private after the engine's log is deleted. Without stored ACLs, a statement is shown only to admins. Statement files written before this change have none, until the engine is indexed again.
- The SQL console and the table and pipeline catalogues are for admins, since they span every application.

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

The suite turns off lazy listing: with it, a compressed log shows its
modification time as its end until it is indexed. In the first suite, the other 13 responses differ only in values Spark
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

Task events, most of a log, are read straight into their typed form. On
2026-12-24 that cut a replay of 336 MiB (54,000 tasks) from about 1.1 s to
0.4 to 0.5 s, and of a 40 MiB Kyuubi log from 308 to 108 ms. The table above
predates it.

A page opened while its log is being indexed waits for that replay instead
of starting its own. A log that cannot be indexed is tried again after 20 s,
then at doubling intervals up to an hour, or at once when it changes; other
logs carry on. `/v2/status` and the sidebar count such logs, and name them for
admins.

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
that caused it. A Structured Streaming log, whose input runs at twice its
processing rate, must produce exactly the backlog finding. All 11 tests pass.

**Access control, proxies, cleaner.** Each of these is tested through the
real router, with requests built as the proxy would send them:

- `crates/ember-api/tests/access.rs` covers:
  - owner, view-ACL, group and admin access;
  - Spark's 403 message;
  - the 401 for a request without identity;
  - list filtering from the index;
  - admin-only views;
  - links, redirects and assets under `spark.ui.proxyBase`.
- `tools/ui_smoke.py` loads every page twice, at the root and behind `/spark-history`, in Chrome.
- `crates/ember-ingest/tests/cleaner.rs` covers the age, count and interval policies, and that the cleaner is off by default.

**Kubernetes packaging.** These checks ran on the release binary, as uid
65532, with a configuration rendered from the chart:

- the probes;
- identity headers and `${env:}` references;
- a second properties file;
- the prefix;
- a clean exit on SIGTERM.

CI (`.github/workflows/ci.yml`) also:

- lints the chart;
- renders it with default and all-features values through `kubeconform`;
- builds the image natively for amd64 and arm64;
- runs each image as a cluster would before publishing it.

Each push to `shs-rs-v2` that passes publishes the image to Docker Hub as
`unikdahal/ember` (see [docs/kubernetes.md](docs/kubernetes.md#publishing)).

**Parallel replay.** The reader recycles two more batches than the number
of parser threads. Each holds at most 1,024 lines and targets 512 KiB of
decoded data. A long record can cross that target, since JSON records stay
intact. Results are applied in input order. The task cap controls stored
rows independently of in-flight tasks, SQL plans, and statement metadata.
It is not a process RSS limit.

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

| One day of | 100,000 statements (33 MiB) | 1,000,000 statements (335 MiB) | | the same, before `EMQ5` | |
|---|---|---|---|---|---|
| | warm | warm | cold | warm | cold |
| No text, newest 200 | 6 | 14 | 258 | 1,367 | 1,568 |
| A user's statements | 5 | 15 | | 1,371 | |
| Text in 10% of statements | 59 | 554 | 831 | 1,971 | 2,179 |
| Text in one statement | 6 | 57 | | 1,449 | |
| Text in none | 1 | 7 | | 1,389 | |
| One hour, text in 10% | 6 | 27 | 275 | 1,402 | 1,577 |

Measured on 2026-12-24, both versions on the same data and machine. A day's
metadata takes about 80 bytes a statement in memory, so 1,000,000
statements a day now fit the default 256 MB cache. A common text is bound by
decompressing the SQL it has to read.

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

**Query history** opens on the last six hours. Queries and engines refresh manually.
Remote text search waits 1.2 seconds after typing stops. Enter submits immediately. Drag on
the chart to zoom, or pick a fixed window of up to 24 hours. The chart
counts all matching statements. The latency percentiles and CSV export
cover the loaded rows, from 200 to 5,000. **Export CSV** sits beside the
row limit in the results footer and includes SQL previews. The inspector
can copy the full SQL.

Search workers share one result limit per request. They scan long SQL in
overlapping windows and only keep full result rows for the current leaders.
The `ember-search` example `search_memory` measures Linux peak RSS. Run
`cargo run -p ember-search --example search_memory -- /tmp/ember-bench write`
with a new directory, then repeat with `history`, `text`, `failures` or `long`
in place of `write` to measure each workload in a fresh process.

If nothing ran in the window, **Go to the latest activity** opens the day of
the newest engine.

Press `/` to search, `j` or `k` to inspect adjacent queries, `Enter` to open
a profile and `Esc` to close the inspector. `j`, `k` and `Enter` also work
in the engine list. Use `Ctrl+K` or `Cmd+K` to find any engine by name, ID,
user, tag or table, the last day's SQL, and pages, and `?` for the shortcut
guide.

**An engine** opens on what needs attention: failed queries, then findings by
severity, each linked to the stage or query it is about, beside the slowest
queries. Below, every job is drawn on one timeline; select one to open it.
A **query profile** shows its error first, then what stands out, such as
skew, spill, failed tasks or waiting, before the plan.

**Failures** (`g f`) groups all visible indexed SQL statements marked
`FAILED` by submission time, up to 24 hours. Canceled and incomplete
statements and individual task retries are excluded. Search by error text
or SQL, filter by user or engine, and select a chart bar to zoom.
Select a reason for its latest error, SQL preview and suggested checks.
**View matching queries** keeps the same time window and filters.
**Compare with last success** looks up one earlier successful submission
of the same SQL template across visible engines in the preceding 24 hours.
Copied links pin the exact interval. Review filters for sensitive search
terms before sharing a link or summary.

Each statement contributes to one category. Classification checks the
innermost recorded cause first, using the first 2,000 characters retained
by Query history. Unrecognized and missing errors have their own groups.
Failed query time sums known durations, including overlapping runs.
Grouping uses the existing index and access controls, with one example and
at most 96 time buckets per category per worker. SQL blocks are only
decompressed for SQL text searches. The warehouse can stay disabled.

**Recovered queries** lists successful statements with at least one failed
task attempt. Sort by failed attempts, duration or submission time. A
successful statement does not prove that every failed partition retried.

**Spark events** reads the selected engine attempt on demand, even for
non-SQL jobs. Open it from a failure, a query profile or an engine. The
24-hour window applies to event completion or removal times. Each scan
streams the attempt's log, so a short window on a long-running engine
can still take time. It uses the shared replay limit and builds no
application store. If access checks are enabled and the attempt has no
indexed ACLs, Ember's permission check can require a normal replay.

A statement trace uses the statement ID, job group or up to 32 SQL
execution IDs. If Spark omitted that linkage, try **Whole engine**.
A retry counts as recovered only when a later attempt of the same stage
and partition launches after the failure and succeeds without speculation.
Shuffle sources and executors running failed tasks are counted separately.
Exit code 137 alone cannot establish an out-of-memory error. Ember has
Spark event evidence only. Driver and executor console output is external.

The scan counts matching events while keeping details for up to 128
partitions (four most recent failures each), 128 executors and 64 job or
stage incidents. It tracks up to 4,096 jobs and 4,096 stage links. Messages
use Spark redaction settings and are shortened for display. A warning flags
detail limits, skipped records over 1 MiB and parse errors. Missing events
or links can make counts incomplete. Review copied evidence before sharing.

**Engines** lists runs with severity, cost and findings. Search matches
names, users, tags and the tables a run touched.

Each engine opens on **Overview**. Use **Health** for diagnostics, and **Jobs** for the task timeline.
**Stages** shows task-duration distributions. **Comet** and **Streaming**
appear when the log includes those workloads. The other tabs cover
executors, cost, and the Spark environment.

**Execution plan** opens the longest SQL execution with a retained plan.
Use the execution selector to switch both the graph and Comet diagnostics.
Copy the URL to reopen that execution. The operator table supports filtering
by name, description, table and stage. Plans over 250 nodes or 500 edges
open in this table, with 40 operators per page. The graph layout loads on demand.

Select a finding to see the underlying operator. Join expansion compares
output rows with the larger of two measured inputs. **Heaviest path** sums
one metric along a connected route from input to output. Missing readings
contribute zero to that sum. Timers can overlap across tasks and operators,
so use the stage durations to investigate elapsed time. A missing edge
endpoint or cycle disables graph analysis.

**Stage attempts** lists up to 200 attempts, longest first. Open a stage to
inspect the five slowest retained successful tasks. Percentiles use the
sorted duration at zero-based index `floor(p × count)`, with p between 0
and 1 exclusive. Above 8,192 successes, Ember samples 8,192 evenly spaced
tasks in task ID order for percentiles and the chart. The chart shows up to
900 bars. The slowest tasks still come from all retained successes. Stage
totals include retries.

**SQL compare** uses the first checked statement as a baseline and the
second as a candidate. Selections survive filter changes. From a profile,
**Find matching runs** looks up the nearest visible statements with the
same normalized SQL across engines. Comparisons use the longest execution with a retained plan
for Comet diagnostics and statement totals for workload metrics.
Native coverage counts Comet operators divided by native plus JVM operators.
Transitions appear separately. Timers can overlap, and a JVM operator
does not establish a fallback cause. Enable `spark.comet.explainFallback.enabled`
when collecting logs for explicit reasons.

Other pages cover table lineage and the SQL console. Spark's original UI stays available at
`/classic`. Spark UI links such as `/history/<app>/jobs/` open the matching
view.

![Task timeline](docs/timeline.png)

## /v2 API

| Endpoint | |
|---|---|
| `GET /v2/status` | counts, index queue, live tails, logs that could not be indexed (`indexProblemCount`; `indexProblems` for admins), last scan error |
| `GET /v2/apps?q=&severity=` | runs with cost, severity, totals; `q` matches name, id, user, tags and tables |
| `GET /v2/apps/{id}[/{attempt}]/diagnostics` | findings with evidence, cost estimate, utilisation, tables, changes since the previous run |
| `GET /v2/apps/{id}/timeline/tasks` | packed binary task timeline (`EMB2` header + typed columns; task starts are f64) |
| `GET /v2/apps/{id}/streaming` | Structured Streaming runs with their retained progress |
| `GET /v2/apps/{id}/utilization?bucket=1s\|5s\|30s` | allocated vs busy cores over time |
| `GET /v2/apps/{id}/sql?from=&to=&status=&q=&sort=&limit=` | executions, status counts and duration percentiles for an engine |
| `GET /v2/apps/{id}/comet` | Comet acceleration and fallback reasons |
| `GET /v2/apps/{id}/sql/{exec}/graph` | plan graph with per-operator time, spill, shuffle and rows |
| `GET /v2/apps/{id}/stages/{s}/{a}/skew` | per-task distribution of one stage. Use `?compact=1` for bounded plot data, percentiles and five slowest tasks |
| `GET /v2/apps/{id}/sql/{exec}/stages` | stage attempts and retained task statistics for an execution |
| `GET /v2/tables`, `/v2/tables/{name}/runs` | lineage: which runs read or wrote a table |
| `GET /v2/pipelines`, `/v2/pipelines/{fp}/trends?days=30` | runs grouped by normalised app name |
| `GET /v2/diff?base=&target=` | config, totals, join-strategy and stage-time changes |
| `POST /v2/sql` `{"sql": "..."}` | read-only SQL; tables `jobs`, `stages`, `tasks`, `executors`, `sql_executions`, `sql_plan_nodes`, `environment`, each with `date`, `app_id`, `attempt` columns |
| `GET /v2/queries?from=&to=&q=&user=&state=&app=&minDurationMs=&fp=&sort=&limit=` | SQL statements submitted in `[from, to)` (epoch ms, at most 24 hours), with text snippets, facets and a histogram of matches |
| `GET /v2/queries?failures=1&from=&to=&error=&q=` | failure summary with counts, trends, latest examples and affected user and engine counts. Use `reason` (exact group) and `error` (case-insensitive substring) on ordinary query searches to retrieve the matching statements |
| `GET /v2/queries?recovered=1&from=&to=&sort=failedTasks` | successful statements with failed tasks and summary counts across the entire match |
| `GET /v2/failure-events?app=&attempt=&from=&to=&statement=&executions=` | event evidence for one listed engine attempt. Optional statement and comma-separated execution IDs narrow the scan |
| `GET /v2/queries/{app}/{attempt\|_}/{key}[?plan=false]` | one statement with its SQL and the longest retained SQL plan. Use `execution={id}` to select a retained execution listed in `planIds`. Use `plan=summary` for compact Comet diagnostics or `plan=false` to skip both |
| `GET /v2/query-runs/{fingerprint}?around=&limit=` | runs of the same query nearest in time |
| `GET /metrics` | Prometheus |
| `GET /healthz`, `/readyz` | liveness; readiness (after the first scan of the log directory) |

## How Query history works

While a log is replayed, every SQL statement becomes one record, keyed by
Kyuubi's statement id, else the Spark job group, else the root SQL
execution. It holds the text, the user, the state and error, and totals
from its tasks: run and CPU time, bytes read, shuffled and spilled, and
the tables read and written. Statements are tracked from the raw events,
so Spark's `retainedJobs` and `retainedExecutions` limits don't drop them.
A job group that ran no SQL is not a statement.

The indexer groups statements by engine and UTC day under
`<data>/queries/<YYYY-MM-DD>/`. A full replay writes
`<app>__<attempt>.emq` or numbered `+p` parts, splitting at 4,096 rows
or 16 MiB of SQL while keeping individual statements intact. Each file holds the
columns a search filters, sorts and counts on, the full rows in blocks of
64 that are read only for the results shown, then the SQL in zstd blocks of about 2 MiB, each
with a Bloom filter of the trigrams in its lower-cased,
whitespace-collapsed text. A search reads the metadata of at most two days,
passes each visible part to a worker without holding all parts in memory,
and decompresses a text block only when its Bloom filter
holds every trigram of the search text. Cost per statement is its task
time priced at the engine's average cost per allocated core, so an
engine's idle time is not charged to whoever ran queries on it.

This is format `EMQ5`. Ember still reads `EMQ3` and `EMQ4` files, but an
older Ember cannot read `EMQ5`: before rolling back, delete
`<data>/queries` and let the older version index the logs again (statements
whose logs are gone are lost).

Statements stay searchable after Spark deletes the source log until
`ember.queries.retentionDays` or the disk budget evicts them. Saved Comet
summaries retain the engine's access controls. Full plans require the
engine log or a cached copy.

## Diagnosis rules

The thresholds follow the design spec. Each finding carries the numbers that
triggered it. Recommendations are phrased as what to try: an event log shows
symptoms, not their cause.

| Rule | Fires when |
|---|---|
| Skew | at least 20 tasks, the slowest over 30 s, and slowest/median > 5 in duration or in shuffle read. If shuffle read is even, it is reported as a straggler. |
| Spill | a stage spilled more than 100 MiB to disk |
| GC time | GC took more than 15% of task run time (stage over 60 s). It is reported as a measurement only; Ember gives no GC-tuning advice |
| Lost executors | the removal reason says the container was killed for memory (exit 137, SIGKILL, OOM, memory limits) |
| Small files | a scan read at least 1,000 files averaging under 8 MiB. The fix is named for the format the scan shows: Iceberg, Delta or Hudi. |
| Idle cores | over 40% of allocated core time idle, in apps over 2 minutes |
| Missed broadcast | a sort-merge join with a side under 100 MiB that its join type could broadcast. The message depends on the cause: broadcasts disabled, the side just above the threshold, or under it with stale statistics. |
| Streaming backlog | over a run's last 20 batches with data (at least 5), the median input rate exceeds the median processing rate by over 20% |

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
- **Only Spark's codec extensions mark a compressed log.** These are `.lz4`, `.lzf`, `.snappy` and `.zstd`. Spark takes whatever follows the last dot, so a renamed log such as `app-2026.12.10-001` cannot be opened there. Ember reads it as uncompressed.
- **A log with its final name but no application end event is finished.** This happens when the driver is killed. `/api/v1` still reports it as incomplete, as Spark does. Internally Ember replays it once, snapshots and indexes it, and keeps no live state. The UI says it ended abruptly, and its duration ends at its last update. The cleaner's `maxNum` policy may delete it, while Spark keeps it.
- **Warehouse layout is `<table>/date=/app_id=/attempt=/data.parquet`.** The
  partition directories have to be innermost for hive-style discovery.
- **Not built yet:**
  - HA mode (Postgres catalog, multiple ingest workers). Ember runs as one replica.
  - Built-in authentication (OIDC, SPNEGO). Identity comes from a proxy.
  - The zero-fork JVM push plugin.
  - Serving the warehouse from object storage.
  - The Structured Streaming page of the classic UI. Streaming runs are in the new UI and `/v2`.
  - The SQL console uses CodeMirror rather than Monaco.

## Known limits

- **The warehouse is not compacted.** Each attempt writes its own small
  Parquet files per table, so the SQL console's file listing grows with the
  number of runs kept. Tables are registered with the schemas the warehouse
  writes, so building a session opens no Parquet file.
- **Statements that fail before running need Kyuubi's events.** A
  statement that fails analysis never starts a SQL execution, so Spark logs
  nothing for it. Only Kyuubi's operation events record it. Statements that
  fail while running show their state and error either way.
- **First read of a huge running engine.** The first time Ember reads a
  long-running engine's log, it holds that engine's statements in memory until
  they are handed to the index. Later reads only add what is new.

## License

Apache License 2.0. The engine is a port of Apache Spark code (Apache-2.0).
The classic UI's bundled assets keep their own licenses: see
`crates/ember-api/assets/licenses/`.
