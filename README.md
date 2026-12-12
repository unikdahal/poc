# Spark driver recovery for batch SQL

A proof of concept for **Spark 3.5.8, DataFusion Comet 1.2.0 and Celeborn 0.7.0** on Scala 2.12.18 and JDK 17. A supervisor launches a new Spark application if the driver dies. Completed SQL steps remain published. Inside an unfinished step, a replacement can read completed shuffles directly from Celeborn, even with entirely new executors.

The entry point is a runner for named, deterministic SQL queries over immutable Parquet inputs. Existing jobs need to adopt that contract. A driver can still lose progress within an unfinished shuffle range, a narrow stage, or the final write. Streaming, arbitrary driver code, external side effects and live executor takeover are outside this implementation.

[Run the failure tests](#run-the-failure-tests) · [Submit a batch](#submit-a-batch) · [Recovery protocol](#recovery-protocol) · [Limits](#operating-limits) · [Longer-term design and source analysis](DESIGN.md)

## Run the failure tests

Use a Linux machine with Bash, JDK 17, Maven, Python 3.9+ and the unpacked **binary** release of Celeborn 0.7.0. Allow several GiB of free memory. The test creates isolated data directories, a temporary H2 database and real Celeborn master and worker processes. The first drill also launches Spark standalone executors in separate JVMs. No existing cluster or database is used.

```bash
export JAVA_HOME=/path/to/jdk-17
export PATH="$JAVA_HOME/bin:$PATH"
export CELEBORN_HOME=/path/to/apache-celeborn-0.7.0-bin
mvn -B clean package
bin/integration-test --keep
```

The [integration test](bin/integration-test) kills only processes it starts and modifies only its own test fixtures. Remove `--keep` to delete the temporary directory on success. Failures leave logs in `target/crash-*/`. Maven runs the unit tests separately.

| Failure injected | Required evidence |
| --- | --- |
| Kill the driver after 2 of 8 maps seal | The next driver skips the seed query, reuses maps 0–1 and runs 2–7. |
| After the last range seals, kill the supervisor, driver and executors and replace all seed Parquet files with empty files | A new supervisor claims the expired lease. The third driver reads all four ranges, with zero producer tasks. Repeating the submission starts no driver. |
| Kill the driver after a join and downstream aggregate have produced three shuffles, then remove the source data | Only the downstream shuffle is needed. The replacement skips the join. |
| Overwrite one Celeborn file with zeros | Strict mode blocks publication. Explicit replay regenerates the affected four maps and reuses the other four. |

[CheckOutput](src/test/scala/org/apache/spark/sql/ha/CheckOutput.scala) reads the resulting Parquet files without Spark and checks all seven keys, counts and integer sums against the 200,000 input IDs. The test also requires Comet native scan and aggregation operators in the plan.

## Submit a batch

Use the [example](examples/rollup.properties) with a reachable Celeborn master and worker. Its defaults target `local[2]`, `127.0.0.1:9097` and local output. For a shared deployment, set `spark.master`, `spark.celeborn.master.endpoints` and `output` to match the cluster. Use an isolated, trusted network. This implementation requires unauthenticated Celeborn and unencrypted shuffle.

Use a dedicated PostgreSQL database with a schema the runner can create tables in. Supply credentials through the environment. Keep the same database, run ID, job properties, binaries and immutable inputs on every supervisor.

```bash
export HA_JDBC_URL='jdbc:postgresql://db.internal:5432/spark_ha'
export HA_DB_USER='spark_ha'
# Supply HA_DB_PASSWORD through the process environment.
bin/ha run daily-2026-12-13 examples/rollup.properties
bin/ha status daily-2026-12-13 examples/rollup.properties
```

`bin/ha` runs in client mode and starts a child driver JVM. On a remote Spark standalone cluster, provision the same Spark distribution and put the built `target/batch-ha-0.1.0.jar`, Comet Spark 3.5 jar and shaded Celeborn Spark 3 client from [pom.xml](pom.xml) on every executor classpath. Ensure executors can reach the supervisor's Celeborn lifecycle manager, driver and shuffle workers. Use shared storage for all input and output paths. The local-cluster test builds its executor classpath from `target/runtime.cp`.

For an existing Parquet snapshot, a job file can be as small as the following.

```properties
steps=rollup
input.events=hdfs:///warehouse/events/snapshot-20261213
sql.rollup=SELECT customer_id, SUM(amount) AS spend FROM events GROUP BY customer_id
output=hdfs:///warehouse/ha-runs
spark.master=spark://spark-master:7077
spark.celeborn.master.endpoints=celeborn-master:9097
spark.sql.shuffle.partitions=200
rangeMaps=128
strict=true
```

Use distinct lowercase step and input names. Each step can select from registered snapshots, the built-in `range` table function, and earlier steps. Steps run in order. A completed step becomes an immutable Parquet input for the rest of the run. Keep output paths outside the input directories.

- Start the same `run` command on a second host to wait for takeover. A single supervisor automatically replaces failed child drivers. If the supervisor itself disappears, another invocation must be running or started by the deployment platform.
- `status` prints the run state, term and published `HA OUTPUT` records. Consumers must use the published path, never glob the run directory. Failed attempts can leave unpublished files there.
- `cancel` fences future writes to the run store. The active supervisor terminates its child on its next renewal. Published steps stay published.
- `allow-replay` resumes a run in `REPLAY_BLOCKED` with the same properties and remaining attempt budget. Use a new run ID for a new request or a terminal failed run.

| Property | Default | Effect |
| --- | --- | --- |
| `rangeMaps` | `0` | One physical shuffle per exchange. A positive value enables smaller sequential groups when input partitions have stable file identities. |
| `leaseSeconds` | `30` | Ownership lifetime measured by the database clock. The supervisor renews every quarter lease. |
| `maxAttempts` | `3` | Total driver terms, including initial launch and takeovers. |
| `attemptTimeoutSeconds` | `86400` | Hard wall-clock limit per driver, including healthy computation. Set this above the expected runtime. |
| `strict` | `true` | Pin initial protected roots and block after a verified read failure. With `false`, automatically retry after invalidating the failed range. |
| `spark.driver.memory` | `1g` | Child driver heap. Tune for the number of map and reducer receipts. |

## Recovery protocol

1. [RunStore](src/main/scala/org/apache/spark/sql/ha/RunStore.scala) binds each run ID to a request digest and a unique Celeborn application ID. A row lock grants one increasing term and random owner token. Every durable write checks the term, token and lease. A stale driver can waste work, but cannot publish or overwrite a winner.
2. [Supervisor and Driver](src/main/scala/org/apache/spark/sql/ha/Batch.scala) separate the Celeborn lifecycle manager from Spark. The supervisor keeps the application heartbeat alive while replacing drivers. Each new shuffle generation receives a never-reused physical ID. The runner inventories input paths, file lengths and modification times and records schemas before use.
3. [ProtectedExchange](src/main/scala/org/apache/spark/sql/ha/ProtectedExchange.scala) substitutes eligible hash and single-partition exchanges via Spark SQL extension rules. Keys include the step, canonical physical operators and expressions, schema, input roots and nested exchange keys. Spark plan numbers and JVM UUIDs are excluded. A full hit replaces the producer subtree with a leaf and a parentless RDD. A partial hit checks the exact split manifest before launching missing maps.
4. [CelebornIO](src/main/scala/org/apache/spark/sql/ha/CelebornIO.scala) computes Spark partition IDs, batches UnsafeRows, pushes the frames, and checks Spark's successful attempts against Celeborn's committed file groups. Each seal stores winners, partition locations and per-reducer integrity totals. Readers verify each frame's SHA-256 before exposing rows, then verify byte counts, row counts and a commutative 128-bit digest at end of stream. An empty or missing read for a nonempty partition fails.
5. The driver writes each step under a unique term path. A database transaction publishes the path and schema. For the last step the same transaction marks the run successful. Losing the reply after that transaction is safe. An interrupted Parquet write may leave an orphan and must be repeated.

### Comet execution

The runner requires Spark 3.5.8 and checks the version reported by the Comet plugin at startup. It enables Comet execution and installs [Comet's Celeborn shuffle manager][manager]. Protected exchanges use a dedicated row format with `spark.comet.shuffle.enabled=false`. This preserves Comet execution for supported scans and operators, with a conversion cost at the boundary. The runner does not consume native Comet shuffle frames or bypass Comet's native push compatibility checks.

For partial recovery the code hashes Spark file splits or the per-partition scan payloads that [Comet serializes][scan] and passes to [CometExecPartition][partition]. Other inputs use a single recovery unit. The runner supports full and coalesced reducer reads. It disables speculative execution, adaptive local shuffle reads, skew splitting and dynamic partition pruning.

## Operating limits

- **Retention is time bounded.** The design proposes master-enforced holds. This implementation uses unmodified Celeborn 0.7.0. It disables explicit application unregister in the supervisor and relies on heartbeats. After a supervisor failure, restart before [the master expires the application][timeout] (default 300 seconds). A new manager can use persisted locations and map attempts via [the Celeborn reader][reader] while the files still exist. Worker loss, cleanup or a longer outage can force replay. Configure replication and capacity independently.
- **HA depends on the shared systems.** Use a durable PostgreSQL service with consistent failover and durable shared Parquet storage. H2 is for testing. The runner does not deploy supervisors, replicate the database or fence arbitrary external writers. Clean up abandoned term directories after the run is terminal and all writers have stopped. Keep published outputs for as long as consumers need them.
- **Use trusted, repeatable SQL.** Pin dates, time zones, input versions and parameters. The runner rejects volatile expressions it can identify, subqueries and unregistered relations. File metadata alone cannot detect every in-place mutation. Avoid mutable directories, nondeterministic ordering, side-effecting functions and order-sensitive aggregates. Reusing a run across binary or configuration changes is unsupported.
- **Check coverage before relying on recovery.** `HA COVERAGE` reports the outermost protected exchanges. A query with zero protected exchanges can repeat the whole unfinished step. A changed adaptive plan can also reduce reuse. Strict mode checks the initial root keys and recognized shuffle read failures. It cannot prevent all repeated work.
- **Measure the cost.** Each range incurs a Spark job and Celeborn commit. Smaller ranges save more partial progress but can lower throughput. Map receipts cost O(maps per range × reducers) on the driver. All retained file locations must fit in metadata and Spark task broadcasts. Protected rows must fit in a 16 MiB frame including framing and checksum. Size client and worker buffers accordingly. Throughput and large-cluster scaling have not been benchmarked.

[manager]: https://github.com/apache/datafusion-comet/blob/ab46419fcc99bcd34aa4d89f7b545d5d51694a88/spark/src/main/scala/org/apache/spark/sql/comet/execution/shuffle/CometCelebornShuffleManager.scala#L609-L635
[scan]: https://github.com/apache/datafusion-comet/blob/ab46419fcc99bcd34aa4d89f7b545d5d51694a88/spark/src/main/scala/org/apache/spark/sql/comet/CometNativeScanExec.scala#L214-L238
[partition]: https://github.com/apache/datafusion-comet/blob/ab46419fcc99bcd34aa4d89f7b545d5d51694a88/spark/src/main/scala/org/apache/spark/sql/comet/CometExecRDD.scala#L98-L106
[timeout]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/common/src/main/scala/org/apache/celeborn/common/CelebornConf.scala#L2519-L2526
[reader]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/java/org/apache/celeborn/client/ShuffleClientImpl.java#L2036-L2075
