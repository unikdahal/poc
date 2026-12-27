# Spark batch driver high availability

A replacement **Spark 3.5.8** driver can reuse completed shuffle ranges after the original Spark application disappears. Submit a deterministic SQL query and a run ID. PostgreSQL selects the owner, records each accepted range and publishes the winning result. Kubernetes can start a replacement driver. The same SQL execution rules support interactive Arrow results, Parquet output and a single Iceberg append. Streaming and arbitrary driver code are outside the recovery contract.

[Design](DESIGN.md) · [Architecture and diagrams](docs/architecture.md) · [Kubernetes deployment](docs/kubernetes.md) · [Iceberg and Polaris](docs/iceberg.md) · [S3 checkpoints and output](docs/s3.md) · [Embedding, Kyuubi and Flight SQL](docs/sql.md) · [Operations](docs/operations.md) · [Failure tests](bin/integration-test)

**Deployment status** — The [qualification report](docs/qualification.md) records the tested failure boundaries, performance evidence and outstanding release gates. For any PostgreSQL deployment, [install the journal migrations](docs/postgresql.md) before the first driver. Keep authenticated shared engines on archive or hybrid. Protect only work worth recovering.

## Submit a query

Use `sql=` or set `sqlFile=/absolute/path/query.sql` for multiline queries. The runner discovers eligible hash, range and single-partition exchanges from the physical plan. Once the run succeeds, use [`status`](docs/kubernetes.md#inspect-or-intervene) to read the exact `HA OUTPUT result` pointer. One file can also describe a sequence of named queries for jobs that publish intermediate results.

```properties
sql=SELECT account_id, SUM(amount) AS total FROM sales GROUP BY account_id
input.sales=hdfs://warehouse/snapshots/2026-12-12/sales
output=hdfs://warehouse/results
checkpointRoot=s3a://batch-ha/checkpoints
requireProtection=true
shuffleStorage=archive
spark.master=k8s://https://kubernetes.default.svc:443
spark.celeborn.master.endpoints=celeborn-master.internal:9097
spark.celeborn.auth.enabled=true
```

The example assumes mounted credentials, an S3A provider and network access. Start with the [Kubernetes Job](deploy/kubernetes/job.yaml) and its [configuration](deploy/kubernetes/job.properties). For an Iceberg input, use a configured three-part reference such as `polaris.analytics.sales` directly in the query. Each run pins its table UUID and snapshot. Use `icebergOutput=polaris.analytics.daily_totals` and an explicit `checkpointRoot` for a [recoverable append](docs/iceberg.md#recovering-an-append). Interactive engines can use [SqlOperations](docs/sql.md) to fetch committed Arrow pages without materializing a Parquet table.

```mermaid
flowchart LR
  J["Kubernetes Job"] --> D["Driver Pod"]
  D <--> P[("PostgreSQL<br/>lease and decisions")]
  D --> X["Spark SQL + Comet"]
  X --> C["Celeborn workers"]
  C -->|retained locations| P
  C -->|archive or hybrid| F[("S3A / HDFS / POSIX")]
  J --> R["Replacement driver"]
  P --> R
  F --> R
  C --> R
  R --> O["Parquet pointer, Iceberg snapshot or Arrow pages"]
```

| `shuffleStorage` | What is persisted | Failure coverage |
| --- | --- | --- |
| `archive` (default) | Verified encrypted packs indexed in PostgreSQL | Sealed data can survive loss of the entire Celeborn cluster. [Direct archives](docs/architecture.md#direct-archive-for-small-native-aggregations) can omit worker pushes for bounded native results. |
| `hybrid` | Full worker descriptors and verified encrypted packs | Live reads or optional verified receipts on the producing attempt, durable reads on task retry and driver replacement. |
| `celeborn` | Accepted attempts, exact worker locations and reducer proofs in PostgreSQL. Zero archive jobs. | Survives driver and executor replacement while those files remain available. A cluster timeout or lost worker data can require repair. |

Distributed Spark engines require authenticated Celeborn with archive or hybrid. Each term uses a fresh application identity. Only local Spark fixtures can use retained-only recovery. Direct retained-only takeover has a different security boundary. For retained mode, set `celebornRetentionSeconds` to the **actual master application timeout** in seconds. Budget for Pod scheduling, image pulls and restart backoff. The runner cannot extend a master timeout while all drivers are absent. Retained-only recovery cannot transfer authenticated credentials in the pinned server and is unsuitable for a shared production deployment. The [recovery protocol](docs/architecture.md#cross-application-celeborn-reads) describes the failure boundary and replay policy.

On supported Comet plans the HA exchange runs the fork's native shuffle writer, protects opaque Arrow IPC frames and decodes them with the native schema validator. There is no per-row JVM shuffle conversion on this path. The writer encrypts a borrowed IPC buffer into pooled direct memory and hands it to Celeborn. Small single-range native exchanges may also return up to 512 KiB of ciphertext in winning map receipts so the driver can verify and archive them without another Spark job. See the [limits and opt-out](docs/architecture.md#latency-controls). Other protected plans use Spark row frames. The plan can contain ordinary Spark operators and a final row conversion for Parquet output. Check `format=comet-ipc` or `format=spark-row` on `HA PRODUCE` and `HA HIT`.

## Build the pinned forks

Use Linux, JDK 17, Maven 3, Git, Bash, Rust with Cargo, a C/C++ toolchain, protoc, OpenSSL development libraries, unzip and Python 3.9+. [The build script](bin/build-forks) checks out these two revisions and installs distinct local Maven coordinates. Both Spark bindings target 3.5.8 and Scala 2.12.18.

| Component | Fork branch | Pinned revision |
| --- | --- | --- |
| DataFusion Comet 1.2.0 | [release-1.2.0-celeborn-zero-copy](https://github.com/unikdahal/datafusion-comet/tree/release-1.2.0-celeborn-zero-copy) | [c0ed423f](https://github.com/unikdahal/datafusion-comet/commit/c0ed423ffd07b9965703b1af94740c71b31dab10) |
| Celeborn 0.7.0 client, master and worker | [release-0.7.0-zero-copy](https://github.com/unikdahal/celeborn/tree/release-0.7.0-zero-copy) | [1d79f64d](https://github.com/unikdahal/celeborn/commit/1d79f64de4ca4aa78b6e590f370ba6b5a710f9dc) |

```bash
export JAVA_HOME=/path/to/jdk-17
export PATH="$JAVA_HOME/bin:$PATH"
export HA_FORK_DIR="$HOME/.cache/batch-ha/forks"
export CARGO_BUILD_JOBS=4
bin/build-forks
export CELEBORN_HOME="$HA_FORK_DIR/dist"
export PG_BIN=/path/to/postgresql/bin
bin/verify-release
```

Use the default release profile for deployment. `HA_COMET_PROFILE=debug` shortens native builds for tests. Use separate Maven caches for different profiles. The release and image builds run `bin/ha check-native` to verify that the target JVM can load the fork's native library and call its JNI methods. Distribute the exact same build to all replicas. Changing the SQL, snapshots, protocol, key fingerprint or classpath can prevent recovery. Finish existing runs with their original release.

`bin/verify-release` requires a non-root user. It builds and extracts `target/batch-ha-0.1.0.tar.gz`, starts a private PostgreSQL instance and the fork's master and worker, and runs driver crash drills. `--keep` retains sensitive fixtures under `target/crash-*/`. `mvn -B package` runs the local tests alone. [S3 verification](docs/s3.md) uses a separate loopback endpoint.

| Forced failure | Required result |
| --- | --- |
| Kill the entire application, corrupt input pages, retain Celeborn | Reuse all eight maps as native IPC in a new application with zero checkpoint bytes. |
| Kill after two of eight maps seal | Produce only six remaining maps. |
| Lose the entire application, Celeborn and source data after sealing | Read four archived ranges with no source maps. |
| Kill after the final exchange of a join | Skip both scans and the join. |
| Corrupt one pack | Block publication. Approved replay replaces only that range. |
| Stop and restart the PostgreSQL test primary during a lease | Retry the monitor and finish in the same driver term. |
| Freeze a driver | Revoke the term and publish one result. |

[CheckOutput](src/test/scala/org/apache/spark/sql/ha/CheckOutput.scala) checks counts and sums by reading Parquet independently. The [CI workflow](.github/workflows/recovery.yml) uses real local processes. Validate cluster scheduling, replicated storage, catalog credentials and network failure behavior in staging.

## Verification

Run `mvn -B -Pgateways package` to include the Kyuubi and Flight SQL adapters. Their APIs come from the embedding server. CI packages the gateway JAR, delivery helper and SQL guide separately as `batch-ha-gateways-<commit>-<attempt>`. Verify its SHA256SUMS and the matching batch release before installation. The gateway JAR includes the core classes. Use it in place of the base JAR on gateway-enabled processes. Run `bin/benchmark --postgres --concurrent` after packaging for the stock, retained, archive and hybrid timings plus two simultaneous hybrid queries. Use `bin/benchmark --planner-only` to validate skewed joins and dynamic partition pruning across recovery. The [architecture guide](docs/architecture.md#cost-model) explains what the benchmark measures. The [Kubernetes drill](docs/kubernetes.md#two-worker-failure-drill) kills a real driver and tests executor cleanup.

## Local example

After packaging, start the pinned Celeborn master at `127.0.0.1:9097` and a worker. On an isolated development machine, run a dedicated H2 server in a separate terminal so the local launcher and driver can share the run store. Stop it after the test. Keep the key and database unchanged between attempts.

```bash
umask 077
mkdir -p "$PWD/target/local"
java -cp "$(cat target/runtime.cp)" org.h2.tools.Server -tcp -tcpPort 9123 \
  -baseDir "$PWD/target/local" -ifNotExists
```

In the job terminal, run the query and read its published output pointer.

```bash
umask 077
mkdir -p "$PWD/target/local"
export HA_KEY_FILE="$PWD/target/local/frame.key"
test -e "$HA_KEY_FILE" || head -c 32 /dev/urandom > "$HA_KEY_FILE"
export HA_JDBC_URL="jdbc:h2:tcp://127.0.0.1:9123/./runs"
bin/ha run local-001 examples/query.properties
bin/ha status local-001 examples/query.properties
```

H2 is limited to local testing. Use [Kubernetes and PostgreSQL](docs/kubernetes.md) for deployment. The [multi-step example](examples/rollup.properties) and [interactive recovery example](docs/recovery.html) show partial map reuse. Open the HTML file locally to compare the three storage policies and simulate an unreadable range.
