# Working with Ember locally

This guide gets you from nothing to a running Ember on your own machine, and
then to changing it. Pick the part you need:

1. [Run it without building anything](#1-run-it-without-building-anything), with Docker
2. [Get some event logs](#2-get-some-event-logs)
3. [Build from source](#3-build-from-source)
4. [The development loop](#4-the-development-loop)
5. [Tests](#5-tests)
6. [Try the Kubernetes setup locally](#6-try-the-kubernetes-setup-locally)
7. [Troubleshooting](#7-troubleshooting)

Ember serves on <http://localhost:18080> unless you change
`spark.history.ui.port`.

## 1. Run it without building anything

You need Docker and a directory of Spark event logs. The published image
`unikdahal/ember` runs on amd64 and arm64, so Apple Silicon works too.

```bash
docker run --rm -p 18080:18080 \
  -v /tmp/spark-events:/logs:ro \
  -v ember-data:/data \
  unikdahal/ember:latest \
  serve --conf spark.history.fs.logDirectory=file:///logs
```

- `/tmp/spark-events` is your log directory. It must be readable by
  everyone, because the container runs as uid 65532.
- `ember-data` is a named volume for the index, so a restart does not
  re-index. Leave it out to start fresh each time.
- Open <http://localhost:18080>. The classic Spark UI is at
  <http://localhost:18080/classic/>.

To read logs in S3 instead, hand the container short-lived credentials from
your AWS profile and point at the bucket:

```bash
eval "$(aws configure export-credentials --profile dev --format env)"
docker run --rm -p 18080:18080 \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_REGION=eu-west-1 \
  unikdahal/ember:latest serve --conf spark.history.fs.logDirectory=s3a://my-bucket/spark-events
```

Mounting `~/.aws` does not work: the files there are private to your user,
and the container runs as another one.

## 2. Get some event logs

Three ways, from smallest to most realistic:

- **The test fixtures** in `testdata/fixtures`: nine small applications,
  each built to show one diagnosis (skew, spill, OOM, a streaming backlog
  and so on). They are enough to see every page.
- **Recorded real logs**: `testdata/eventlogs.tar.xz` holds the logs the
  compatibility suite replays, recorded from Spark 4.0.1.
  `mkdir -p /tmp/sample && tar xJf testdata/eventlogs.tar.xz -C /tmp/sample`
- **Your own Spark:** any local Spark job writes a log with:

  ```bash
  mkdir -p /tmp/spark-events
  spark-submit --conf spark.eventLog.enabled=true \
               --conf spark.eventLog.dir=file:/tmp/spark-events  your_job.py
  ```

  The same two settings work in `pyspark` or `spark-shell`. A job that is
  still running shows up as running, and Ember follows it as it writes.

## 3. Build from source

Prerequisites:

| Tool | Version | Install |
|---|---|---|
| Rust | 1.97 or newer | <https://rustup.rs> |
| Node.js | 22 | <https://nodejs.org> or `nvm install 22` |
| A C compiler | any | Xcode command-line tools on macOS; `build-essential` on Debian/Ubuntu |

```bash
git clone https://github.com/unikdahal/poc.git ember && cd ember
git checkout shs-rs-v2

(cd ui && npm ci && npm run build)    # the UI is compiled into the binary
cargo build --release
./target/release/ember serve --conf spark.history.fs.logDirectory=file:///tmp/spark-events
```

The Docker image is built with `--profile dist`: the same code with link-time
optimisation, a smaller binary and a faster replay, but a much longer build.

Without `ui/dist`, the binary still builds and serves only the classic UI.

**Configuration** comes from, in order (later wins):

1. `--properties-file` (repeatable)
2. `SPARK_HISTORY_OPTS`
3. `EMBER_LOG_DIR`, `EMBER_PORT`, `EMBER_DATA_DIR`
4. `--conf key=value`

It uses the same keys as Spark's history server; the README lists the rest.

The index lives in `./ember-data` unless you set `ember.data.dir`. Delete
that directory to re-index everything from scratch.

## 4. The development loop

**Backend.** Run the server from source in debug mode. It starts faster to
build but replays more slowly:

```bash
RUST_LOG=info,ember_ingest=debug cargo run -p ember-cli -- serve \
  --conf spark.history.fs.logDirectory=file://$PWD/testdata/fixtures
```

Stop it and run the command again after a change. Use `--release` when you
care about replay speed, for example with big logs.

**UI with hot reload.** Keep the backend running on 18080. In a second
terminal:

```bash
cd ui && npm run dev
```

Open the address Vite prints (usually <http://localhost:5173>). Edits to
`ui/src` show up as you save, and the dev server forwards `/api`, `/v2` and
`/classic` to the backend on 18080. Run `npm run typecheck` before you
commit, and `npm run build` again when you want the binary to embed the new
UI.

**Where things are:**

| Crate | What it does |
|---|---|
| `ember-core` | event parsing, replay, the Spark-compatible status store, live tailing, ACL and config logic |
| `ember-ingest` | scanning the log directory, the cache of loaded apps, indexing, storage backends (S3, GCS, Azure, HDFS) |
| `ember-store` | SQLite catalog, snapshots, the Parquet warehouse |
| `ember-search` | statement history and search (Query History) |
| `ember-diagnostics` | diagnosis rules, cost estimates, run comparison |
| `ember-query` | the SQL console (DataFusion over the warehouse) |
| `ember-api` | HTTP: `/api/v1` (Spark-compatible), `/v2`, classic UI pages, access control |
| `ember-cli` | the `ember` binary |
| `ui/` | the React web UI |
| `deploy/helm/ember` | the Helm chart |

## 5. Tests

| What | Command | Needs |
|---|---|---|
| Unit and integration tests | `cargo test --workspace` | nothing more |
| Lints, as CI runs them | `cargo clippy --workspace --all-targets -- -D warnings` | nothing more |
| UI type check | `cd ui && npm run typecheck` | nothing more |
| Spark compatibility | `./tools/run_compat_tests.sh` | `python3`, `curl`, `xz` |
| Live tail matches a replay | `python3 tools/live_tail_test.py target/release/ember <a completed log>` | `python3` |
| Every UI page in a browser | `CHROME=/path/to/chrome python3 tools/ui_smoke.py target/release/ember` | `pip install playwright`, Chrome or Chromium |

**What each suite checks:**

- **Compatibility:** replays every response recorded from Spark 4.0.1's
  history server and diffs them byte for byte. Expect
  `0 real mismatches`; a handful of differences in the wall-clock fields of
  running apps are normal.
- **UI smoke:** opens every page twice, once at the root and once behind a
  `/spark-history` prefix. It fails on console errors and on missing
  content.
- **Fixtures:** to change one, edit `tools/gen_fixtures.py` and run
  `python3 tools/gen_fixtures.py testdata/fixtures`. The other fixtures must
  come out byte-identical.

CI (`.github/workflows/ci.yml`) runs the same checks on every push, then
builds and tests the Docker image and publishes it from `shs-rs-v2`.

## 6. Try the Kubernetes setup locally

With [kind](https://kind.sigs.k8s.io) and Helm you can run the real chart
against your local logs. kind needs your log directory mounted into its node:

```yaml
# kind.yaml
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    extraMounts:
      - hostPath: /tmp/spark-events
        containerPath: /spark-events
```

```yaml
# values-local.yaml
sparkConf:
  spark.history.fs.logDirectory: file:///logs
extraVolumes:
  - name: logs
    hostPath: {path: /spark-events}
extraVolumeMounts:
  - name: logs
    mountPath: /logs
    readOnly: true
resources:
  requests: {cpu: "500m", memory: 1Gi}
  limits: {memory: 1Gi}
persistence:
  size: 2Gi
```

```bash
kind create cluster --config kind.yaml
helm upgrade --install ember deploy/helm/ember -f values-local.yaml
kubectl rollout status deploy/ember
kubectl port-forward svc/ember 18080:18080
```

To test a change to the server before it is published, build an image and
load it into kind:

```bash
docker build -t ember:dev .
kind load docker-image ember:dev
helm upgrade --install ember deploy/helm/ember -f values-local.yaml \
  --set image.repository=ember --set image.tag=dev --set image.pullPolicy=Never
```

[docs/kubernetes.md](kubernetes.md) covers the real deployment: storage
identity, proxies, access control and sizing.

## 7. Troubleshooting

| Symptom | Likely cause |
|---|---|
| The application list is empty | Check the log directory URI, which must be `file:///absolute/path` with three slashes. Check that the files are readable: the container runs as uid 65532. `/readyz` shows whether the first scan finished and any listing error. |
| `Address already in use` | Something else uses 18080, often a Spark history server. Use `--conf spark.history.ui.port=18081`. |
| A page shows old data after you changed Ember | Snapshots from an older build are dropped automatically when their format changes. To start clean, delete `ember-data` (or the Docker volume). |
| The first open of a big log is slow | It is replayed once and then snapshotted. Later opens are fast. Build with `--release`. |
| `cargo build` fills the disk | Incremental-compilation caches grow large. Use `CARGO_INCREMENTAL=0`, or delete `target/debug/incremental`. |
| The UI dev server shows network errors | The backend is not running on 18080, or it is still in its first scan. |
| Statement search finds nothing | Search covers indexed runs, and indexing runs in the background after a scan. `/v2/status` shows `indexQueue`, which is 0 when indexing is done. |

Useful URLs on a running server:

- `/healthz` and `/readyz`
- `/v2/status` (scan and indexing progress)
- `/metrics` (Prometheus)
- `/api/v1/applications` (the Spark REST API)
