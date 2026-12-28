# Spark batch driver high availability

A replacement **Spark 3.5.8** driver can reuse completed shuffle ranges after the original Spark application disappears. Submit a deterministic SQL query and a run ID. PostgreSQL selects the owner, records each accepted range and publishes the winning result. Kubernetes can start a replacement driver. The same SQL execution rules support interactive Arrow results, Parquet output and a single Iceberg append. Streaming and arbitrary driver code are outside the recovery contract.

[Design](DESIGN.md) · [Architecture and diagrams](docs/architecture.md) · [Kubernetes deployment](docs/kubernetes.md) · [Iceberg and Polaris](docs/iceberg.md) · [S3 output and Arrow results](docs/s3.md) · [Embedding, Kyuubi and Flight SQL](docs/sql.md) · [Operations](docs/operations.md) · [Failure tests](bin/integration-test)

**One shuffle recovery path.** All protected exchanges reuse encrypted data held by Celeborn. PostgreSQL stores the map winners, producer identity, worker locations and integrity proofs. There is no second shuffle write to S3 or HDFS. Losing all replicas or exceeding the master timeout can require recomputation. [Qualification](docs/qualification.md) describes the tested boundaries. [Migrate the journal](docs/postgresql.md) before starting any driver.

## Submit a query

Use `sql=` or set `sqlFile=/absolute/path/query.sql` for multiline queries. The runner discovers eligible hash, range and single-partition exchanges from the physical plan. Once the run succeeds, use [`status`](docs/kubernetes.md#inspect-or-intervene) to read the exact `HA OUTPUT result` pointer. One file can also describe a sequence of named queries for jobs that publish intermediate results.

```properties
sql=SELECT account_id, SUM(amount) AS total FROM sales GROUP BY account_id
input.sales=hdfs://warehouse/snapshots/2026-12-12/sales
output=hdfs://warehouse/results
requireProtection=true
celebornRetentionSeconds=1800
spark.master=k8s://https://kubernetes.default.svc:443
spark.celeborn.master.endpoints=celeborn-master.internal:9097
spark.celeborn.auth.enabled=true
```

The example assumes mounted credentials and network access. Start with the [Kubernetes Job](deploy/kubernetes/job.yaml) and its [configuration](deploy/kubernetes/job.properties). For an Iceberg input, use a configured three-part reference such as `polaris.analytics.sales` directly in the query. Each run pins its table UUID and snapshot. Use `icebergOutput=polaris.analytics.daily_totals` for a [recoverable append](docs/iceberg.md#recovering-an-append). Interactive engines can use [SqlOperations](docs/sql.md) to fetch committed Arrow pages without materializing a Parquet table.

```mermaid
flowchart LR
  J["Kubernetes Job"] --> D["Driver Pod"]
  D <--> P[("PostgreSQL<br/>lease and decisions")]
  D --> X["Spark SQL + Comet"]
  X --> C["Celeborn workers"]
  D -->|seal metadata| P
  J --> R["Replacement driver"]
  P --> R
  C --> R
  R --> O["Parquet pointer, Iceberg snapshot or Arrow pages"]
```

### What survives a driver crash

With eight maps and two maps per range, killing the driver just after the first seal leaves six maps to run. Killing the replacement after it seals those six leaves **zero source maps** for the next driver. A reducer can read several producers' files in the same task. Unsealed work and downstream computation can repeat.

Use the pinned client, master and workers together. Set `spark.celeborn.auth.enabled=true` and provision a separate 32-byte `CELEBORN_RETAINED_KEY_FILE` on trusted drivers and masters only. Mount the independent `HA_KEY_FILE` on drivers and executors. Match `celebornRetentionSeconds` to the master application timeout. [Configure the service and size the failover window](docs/architecture.md#cross-application-celeborn-reads).

On supported Comet plans the HA exchange runs the fork's native shuffle writer, protects opaque Arrow IPC frames and decodes them with the native schema validator. There is no per-row JVM shuffle conversion on this path. The writer encrypts a borrowed IPC buffer into pooled direct memory and hands it to Celeborn. See the [limits and opt-out](docs/architecture.md#latency-controls). Other protected plans use Spark row frames. The plan can contain ordinary Spark operators and a final row conversion for Parquet output. Check `format=comet-ipc` or `format=spark-row` on `HA PRODUCE` and `HA HIT`.

## Build the pinned forks

Use Linux, JDK 17, Maven 3, Git, Bash, Rust with Cargo, a C/C++ toolchain, protoc, OpenSSL development libraries, unzip and Python 3.9+. [The build script](bin/build-forks) checks out these two revisions and installs distinct local Maven coordinates. Both Spark bindings target 3.5.8 and Scala 2.12.18.

| Component | Fork branch | Pinned revision |
| --- | --- | --- |
| DataFusion Comet 1.2.0 | [release-1.2.0-celeborn-zero-copy](https://github.com/unikdahal/datafusion-comet/tree/release-1.2.0-celeborn-zero-copy) | [c0ed423f](https://github.com/unikdahal/datafusion-comet/commit/c0ed423ffd07b9965703b1af94740c71b31dab10) |
| Celeborn 0.7.0 client, master and worker | [feat/retained-shuffle-0.7.0-zero-copy](https://github.com/unikdahal/celeborn/tree/feat/retained-shuffle-0.7.0-zero-copy) | [f39003c8](https://github.com/unikdahal/celeborn/commit/f39003c8d07c6837cf92ba6d51a382a0db95fd51) |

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
| Kill another driver after sealing the remaining maps | Read all four ranges from the first two producer identities with the source data pages unavailable. |
| Kill after the final exchange of a join | Skip both scans and the join. |
| Corrupt a committed worker file | Block publication. Approved replay replaces only that range. |
| Stop and restart the PostgreSQL test primary during a lease | Retry the monitor and finish in the same driver term. |
| Freeze a driver | Revoke the term and publish one result. |

[CheckOutput](src/test/scala/org/apache/spark/sql/ha/CheckOutput.scala) checks counts and sums by reading Parquet independently. The [CI workflow](.github/workflows/recovery.yml) uses real local processes. Validate cluster scheduling, replicated storage, catalog credentials and network failure behavior in staging.

## Verification

Run `mvn -B -Pgateways package` to include the Kyuubi and Flight SQL adapters. Their APIs come from the embedding server. CI packages the gateway JAR, delivery helper and SQL guide separately as `batch-ha-gateways-<commit>-<attempt>`. Verify its SHA256SUMS and the matching batch release before installation. The gateway JAR includes the core classes. Use it in place of the base JAR on gateway-enabled processes. Run `bin/benchmark --postgres --concurrent` after packaging for a comparison against HA-off plus two simultaneous protected queries. Use `bin/benchmark --planner-only` to validate skewed joins and dynamic partition pruning across recovery. The [architecture guide](docs/architecture.md#cost-model) explains what the benchmark measures. The [Kubernetes drill](docs/kubernetes.md#two-worker-failure-drill) kills a real driver and tests executor cleanup.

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

H2 is limited to local testing. Use [Kubernetes and PostgreSQL](docs/kubernetes.md) for deployment. The [multi-step example](examples/rollup.properties) and [interactive recovery example](docs/recovery.html) show partial map reuse. Open the HTML file locally to vary the point of failure and simulate an unreadable range.
