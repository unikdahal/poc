# Spark batch driver high availability

A supervised SQL runner for **Spark 3.5.8, DataFusion Comet 1.2.0 and Celeborn 0.7.0**. When a driver disappears, a replacement Spark application reuses published steps and verified shuffle ranges. An accepted range survives loss of every original executor, the driver, both supervisors and the Celeborn files, provided the database, shared files and key remain available.

[Architecture and nine diagrams](docs/architecture.md) · [Deployment and operations](docs/operations.md) · [Interactive recovery example](docs/recovery.html) · [Failure tests](bin/integration-test) · [Original design study](DESIGN.md)

## What changes for a job

Submit deterministic named SQL steps, backed by immutable Parquet inputs. The runner publishes Parquet pointers in PostgreSQL. Existing Spark programs must adopt this interface. The unit of takeover is a new Spark application. Driver-local state, cached RDDs, incomplete ranges and unfinished output writes can be lost. Streaming and general external sink transactions are outside this release.

```mermaid
flowchart LR
  S["Two supervisors"] --> P[("PostgreSQL<br/>ownership and decisions")]
  S --> D["Spark driver"]
  D --> X["Comet operators"]
  X --> C["Celeborn shuffle"]
  C --> V["Verify and archive"]
  V --> F[("Encrypted shared files")]
  V --> P
  F --> R["Replacement Spark application"]
  P --> R
  R --> O["Publish Parquet pointer"]
```

Comet accelerates supported operators and Parquet scans. The protected exchange uses Spark partitioning and a dedicated encrypted row format. The runner disables Comet native shuffle, speculative execution and adaptive features that split individual reducers. It uses stock Celeborn. The extra distributed checkpoint job and storage bandwidth are the cost of recovery after Celeborn has expired or deleted a shuffle.

## Build and validate

Use Linux, Bash, Maven 3, JDK 17 and Python 3.9 or newer. To reproduce the full suite, install the unpacked Apache Celeborn 0.7.0 binary release and PostgreSQL server tools. Run as a non-root user. The suite creates temporary clusters and destroys only its own test processes and fixtures.

```bash
export JAVA_HOME=/path/to/jdk-17
export PATH="$JAVA_HOME/bin:$PATH"
export CELEBORN_HOME=/path/to/apache-celeborn-0.7.0-bin
export PG_BIN=/path/to/postgresql/bin
bin/verify-release
```

The verification command builds the distribution, extracts it into an isolated directory and uses its launcher for the PostgreSQL suite. It leaves `target/batch-ha-0.1.0.tar.gz` and a SHA-256 file. Add `--keep` to retain test logs and temporary database files under `target/crash-*/`. Protect that directory and remove it after diagnosis. `mvn -B package` runs the unit tests alone. `bin/integration-test` without `--postgres` runs the local H2 variant after packaging.

| Forced failure | Passing assertion |
| --- | --- |
| Kill the driver after the first 2 of 8 maps seal | The replacement skips the seed and produces only the remaining 6 maps. |
| Kill the supervisor, driver and executor, remove the Celeborn master, worker and disk, and destroy all source file contents after sealing | A third term reuses 4 archived ranges without launching a source map. |
| Kill the driver after a 2-million-row join and aggregation have sealed | Only the final exchange is needed. The join disappears from the new plan. |
| Damage one archive pack | Strict mode blocks publication. Approved replay rebuilds 4 maps and preserves the other 4. |
| Freeze the driver with two supervisors observing the run | The heartbeat deadline revokes the old term. Both supervisors see the same published result. |

[CheckOutput](src/test/scala/org/apache/spark/sql/ha/CheckOutput.scala) reads Parquet independently of Spark and checks every key, count and integer sum. [The CI workflow](.github/workflows/recovery.yml) repeats this verification on Linux. These tests use real processes on a single host. They do not certify the throughput, storage behavior or failure domains of a production installation.

## Local example

After `mvn package`, start a Celeborn master at `127.0.0.1:9097` and a worker. The [local job](examples/rollup.properties) generates data and aggregates it. Keep the key and database unchanged between attempts.

```bash
umask 077
mkdir -p "$PWD/target/local"
export HA_KEY_FILE="$PWD/target/local/frame.key"
test -e "$HA_KEY_FILE" || head -c 32 /dev/urandom > "$HA_KEY_FILE"
export HA_JDBC_URL="jdbc:h2:$PWD/target/local/runs;AUTO_SERVER=TRUE;LOCK_TIMEOUT=15000"
bin/ha run local-001 examples/rollup.properties
bin/ha status local-001 examples/rollup.properties
```

H2 is limited to local testing. For independent hosts use PostgreSQL, shared storage, dedicated keys and the [two-host installation procedure](docs/operations.md). Read the exact `HA OUTPUT` path for a published step. Globbing the parent directory can include abandoned attempts.

## Code map

| Component | Responsibility |
| --- | --- |
| [Supervisor](src/main/scala/org/apache/spark/sql/ha/Supervisor.scala) | Child launch, progress watchdog, takeover, commands and metrics |
| [RunStore](src/main/scala/org/apache/spark/sql/ha/RunStore.scala) | Claims, fencing, immutable records, attempt history, quarantine and publication |
| [Batch](src/main/scala/org/apache/spark/sql/ha/Batch.scala) | Job admission, pinned inputs, Spark configuration and SQL step execution |
| [ProtectedExchange](src/main/scala/org/apache/spark/sql/ha/ProtectedExchange.scala) | Exchange identity, range scheduling, AQE and subtree replacement |
| [CelebornIO](src/main/scala/org/apache/spark/sql/ha/CelebornIO.scala) | Partitioning, map receipts, winner checks and verified reads |
| [Archive](src/main/scala/org/apache/spark/sql/ha/Archive.scala) | Frame encryption, compression, pack writing and bounded reducer slices |
| [Storage](src/main/scala/org/apache/spark/sql/ha/Storage.scala) | Input and output manifests, write adoption and checkpoint reclamation |
