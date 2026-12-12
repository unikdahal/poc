# Operating a recoverable batch

Use the [architecture guide](architecture.md) to understand what the runner can protect. This procedure targets Spark standalone in client mode on Linux. It uses two independent supervisor hosts and a shared writable PostgreSQL endpoint. The included service unit manages the supervisor and driver. The Spark standalone master still manages executors.

## Prerequisites

- Match Spark 3.5.8, Scala 2.12.18, Comet 1.2.0 and Celeborn 0.7.0. Use one JDK 17 runtime release on both supervisors. Validate Comet native library loading on each worker architecture.
- Use a highly available PostgreSQL database with one authoritative writer, durable acknowledgments and failover that preserves committed rows. Point all clients at the writer endpoint. Provision a dedicated role and schema. The runner creates four tables on first use and needs DDL rights in this schema. No other service should have write access. The connection pool permits five connections per supervisor or driver process. Leave headroom for failover, status queries and metrics.
- Use immutable input snapshots, stable HDFS names and separate writable output and checkpoint trees visible to all drivers and executors. Storage must provide atomic rename, complete directory listing and read-after-close visibility. POSIX requires the explicit `sharedFileSystem=true` assertion in production. Verify the same actual mount is present across nodes. Object-store URLs, non-atomic committers and eventually consistent directory listings are unsupported.
- The hosts must be able to reach the Spark standalone endpoint, Celeborn master and workers, PostgreSQL and the filesystem. Executors must reach the active driver and its Celeborn lifecycle manager. Verify routes, name resolution and firewall rules from both standby and active hosts. Use host-specific Spark and Celeborn advertised hostnames in the environment.
- Use dedicated trusted service identities. Supply one Spark standalone authentication secret shared with Spark's own daemons, a separate PostgreSQL password and a separate random 32-byte **binary** frame key. Provide the same frame key file at the same absolute path on supervisors and executors. Restrict access to the relevant service accounts. Do not put passwords or key material in job properties, artifacts or command lines.
- The frame layer protects custom shuffle content. Configure Celeborn authentication and transport security, network isolation, storage encryption, Hadoop delegation and ticket renewal according to the cluster. The suite uses a local Celeborn master and worker. It does not exercise Kerberos, remote TLS or enterprise identity providers. Test these before admitting real data.

## Build once and deploy

1. Run `bin/verify-release` as an ordinary user with `JAVA_HOME`, `CELEBORN_HOME` and `PG_BIN` configured as described in the [README](../README.md). Build from a reviewed commit. Store the archive and checksum in a trusted release repository. The archive includes the launcher, driver jars in classpath order, executor jar links, examples, service unit and documentation. The checksum detects accidental changes. It is not a release signature.
2. Copy the same archive to both supervisors and executor hosts. Verify the detached checksum against the trusted build output. Install it read-only. The examples below assume `/opt/batch-ha` points to the extracted directory. Keep the full distribution on executor hosts because the executor jar links are relative.
3. Configure the Spark cluster for the same Spark and Scala versions. Put `/opt/batch-ha/executor/*` on the executor classpath as in [the example](../deploy/job.properties). Remove duplicate Comet and Celeborn versions. Use an executable temporary filesystem with space for native extraction, Spark scratch and spills. Run the supervisor as the dedicated `spark-ha` account, with storage permissions shared with the relevant executor identity.
4. Create `/etc/batch-ha/environment` from [environment.example](../deploy/environment.example) on each host. Replace the two hostnames separately. Provide `/etc/batch-ha/secrets/postgres`, `/etc/batch-ha/secrets/spark` and `/etc/batch-ha/frame.key` through your secret manager. The [service unit](../deploy/batch-ha@.service) uses systemd credentials for the first two and passes their local file paths to the launcher. Store the database CA at the configured path.
5. Install the same immutable properties file on both hosts as `/etc/batch-ha/jobs/<run-id>.properties`. Run IDs allow 1–100 letters, digits, underscores or hyphens. Do not change a running job's settings or swap its binary release. A new input snapshot or different SQL needs a fresh run ID. Keep old releases and credential versions for older runs that could still need recovery or inspection.

For example, from the directory containing the build's `target` directory, a deployment administrator can install a fresh version under a version-specific prefix. Replace the release ID with the reviewed commit ID.

```bash
sha256sum --check target/batch-ha-0.1.0.tar.gz.sha256
release=/opt/releases/batch-ha-RELEASE_ID
install -d "$release"
tar -xzf target/batch-ha-0.1.0.tar.gz -C "$release" --strip-components=1
(cd "$release" && sha256sum --check --quiet SHA256SUMS)
ln -s "$release" /opt/batch-ha
install -m 0644 /opt/batch-ha/deploy/batch-ha@.service /etc/systemd/system/
systemd-analyze verify /etc/systemd/system/batch-ha@.service
systemctl daemon-reload
```

Run the last three commands on the supervisor hosts only. Use host service management to run the following on both supervisors after installing the example job as `daily_20261213.properties`.

```bash
systemctl enable --now batch-ha@daily_20261213.service
journalctl -fu batch-ha@daily_20261213.service
```

Both start the same run. One wins the claim. The other waits until release, expiry or a terminal decision. The service restarts transient launcher failures. Exit code 20 represents a durable unsuccessful or blocked run and prevents a restart loop. A cleanly finished unit stops. An orchestrator must submit a new run ID for each later batch.

### Job properties

The [production example](../deploy/job.properties) assumes an HDFS logical nameservice. Provide Hadoop client settings on every participant. For a nameservice, supply the resolved configuration with `spark.hadoop.*` properties such as `spark.hadoop.dfs.nameservices`, `spark.hadoop.dfs.ha.namenodes.<ns>`, `spark.hadoop.dfs.namenode.rpc-address.<ns>.<id>` and `spark.hadoop.dfs.client.failover.proxy.provider.<ns>`. Ensure the service has working credentials for the entire execution and retention period.

| Setting | Default | Operator guidance |
| --- | --- | --- |
| `mode` | `production` | Requires PostgreSQL, a mounted Spark secret, authenticated encrypted Spark networking, and HDFS or an explicitly shared filesystem. `local` is for development. |
| `steps`, `sql.<step>` | required | Ordered comma-separated identifiers and one query each. Use lowercase names starting with a letter, up to 64 characters. |
| `input.<alias>` | optional | Absolute immutable Parquet snapshot. Earlier steps are registered automatically. No globs. |
| `output` | required | Shared tree for immutable Parquet writer directories, outside inputs. |
| `checkpointRoot` | `<output>/_checkpoints` | Prefer a separate directory with its own storage policy, replication and monitoring. |
| `requireProtection` | empty | Comma-separated steps whose initial plan must have a protected exchange on every source path. Use this on expensive steps. |
| `strict` | `true` | Check protected root identity and pause on recognized archive read failure. Conservative operator intervention is the default. |
| `rangeMaps` | `256` | Maximum maps per stable file range. Set 0 to disable splitting. Other exchanges form one generation. |
| `checkpointPackMiB` | `128` | Target plaintext size per pack, between 1 and 4096 MiB. A reducer is never split across packs. |
| `maxAttempts` | `3` | Total driver terms, including launch failures and takeovers. Use 1–100. Resume commands need remaining budget. |
| `leaseSeconds` | `30` | Production minimum 20 seconds. Allow for database latency and GC pauses. The supervisor polls its child every quarter lease. |
| `launchTimeoutSeconds` | `180` | Deadline for the first healthy driver pulse. Includes JVM and Spark startup. |
| `heartbeatTimeoutSeconds` | `60` | Deadline since a healthy driver pulse. The driver reports at most every 5 seconds. |
| `progressTimeoutSeconds` | `1800` | Maximum interval without listener progress. Include the longest legitimate task, planning, metadata and commit delays. |
| `attemptTimeoutSeconds` | `86400` | Hard wall-clock limit, even when the application is healthy. |
| `retentionSeconds` | `86400` | Minimum age after the last attempt ends before explicit checkpoint garbage collection. Production minimum 3600 seconds. |
| `spark.driver.memory` | `1g` | Child JVM heap. `HA_SUPERVISOR_MEMORY` controls the separate launcher heap, default 512 MiB. |
| `spark.master`, `spark.celeborn.master.endpoints` | required | Use Spark standalone client mode with a reachable Celeborn cluster. |

The runner forces the Comet plugin, HA and Comet session extensions, Comet's Celeborn shuffle manager, Spark hash-compatible row boundaries, encrypted checkpoint envelopes, correct file commit settings, missing/corrupt file errors and compatible AQE settings. It disables Celeborn client compression because archive frames are already compressed. Leave Celeborn client shuffle integrity checks disabled for this custom reader. The application validates its own producer evidence. Unprotected shuffles retain the behavior of the installed manager.

## Monitoring and intervention

Use the same account, job properties, release and key as the service. For a shell outside systemd, supply `HA_DB_PASSWORD_FILE` and `HA_SPARK_SECRET_FILE` using paths readable by the operator. Avoid echoing secret values. Use one run ID per logical invocation.

```bash
run=daily_20261213
job=/etc/batch-ha/jobs/$run.properties
/opt/batch-ha/bin/ha status "$run" "$job"
/opt/batch-ha/bin/ha metrics "$run" "$job"
```

`status` prints `HA RUN`, JSON attempt records and JSON output pointers. `metrics` emits Prometheus text to standard output. Collect it with a textfile collector using a temporary file and atomic rename. Keep logs on standard error separate. No HTTP management port is required.

| Signal | Use |
| --- | --- |
| `spark_ha_run_state` | Alert on `FAILED` or `REPLAY_BLOCKED`. Investigate cancellations without a corresponding change request. |
| `spark_ha_last_heartbeat_seconds` | For a running initialized driver, compare with the heartbeat timeout. Zero means no first pulse yet. |
| `spark_ha_last_progress_seconds` | Compare with the configured progress deadline, accounting for long tasks. |
| `spark_ha_attempts_total` | Rising terms indicate a crash loop or ownership instability. |
| `spark_ha_maps_sealed_total` and `spark_ha_maps_reused_total` | Cumulative counts across attempts. A map may be reused more than once. |
| `spark_ha_checkpoint_bytes_total` | Sum of accepted encrypted pack lengths. Orphans, replication and storage overhead are additional. |

Use `HA COVERAGE` and `HA OPERATORS` to check the actual plan, `HA PRODUCE` and `HA SEALED` for physical generations, and `HA HIT` for planned reuse. A hit alone is not proof the read completed. Require a valid published output. `HA CHECKPOINT` records pack count, bytes and job duration. Watch checkpoint storage headroom, executor spills, Comet native extraction space, task result limits and database latency independently.


### Failure playbook

| Observation | Response |
| --- | --- |
| Driver process exits | Leave the active supervisor running. Check the next term, its reused ranges and the exit code recorded for the prior attempt. |
| Host dies | The waiting supervisor claims the run after the lease expires. If both are down, start the same unit with the original release and job. |
| Stale heartbeat or no progress | Inspect database connectivity, scheduler telemetry, long task durations, JVM pauses and storage latency. The supervisor revokes the attempt before terminating it. |
| `REPLAY_BLOCKED` | Identify the failed seal from `HA INVALIDATE`. In strict mode this is quarantine. Check mounted key versions, storage access, file length and checksum failures. Preserve evidence before approving deletion. |
| Input, split or plan mismatch | Investigate changed metadata or deployment drift. Restore the original environment or submit a new run. Never edit a stored key or change the SQL under the same run ID. |
| Database unavailable | Restore a single authoritative writable primary. Both supervisors can restart through systemd. Reconcile any rollback or lost acknowledged transaction before enabling writers. |
| Attempt budget exhausted | `FAILED` is terminal. Diagnose first. A new run gets a new namespace and cannot automatically reuse this run's archives. |
| Comet cannot load the native library | Check supported OS/CPU, the executable temporary mount and free space on every node. A supervisor removes a child's private scratch directory after exit. A killed supervisor or external executor can still leave temporary files. |

Choose the command matching the authorized operational decision.

```bash
# Storage access was repaired. Preserve the quarantined seal and try it again.
/opt/batch-ha/bin/ha retry-read "$run" "$job"

# The archive is irrecoverable. Invalidate only the quarantined digest and permit recomputation.
/opt/batch-ha/bin/ha allow-replay "$run" "$job"

# Fence all subsequent commits. Prior step pointers stay published.
/opt/batch-ha/bin/ha cancel "$run" "$job"

# After terminal state, writer drain and the configured retention period.
/opt/batch-ha/bin/ha gc "$run" "$job"
```

Run one of the two resume commands, never both. Each command acts as an active supervisor until completion. Start the same service on another host for standby coverage while it runs. A blocked run cannot be cleaned. Cancel through the database before stopping services when the intent is permanent cancellation. Stopping only one supervisor can trigger takeover.

The `gc` command checks terminal state, attempt end times and the stable random namespace. It only removes `<checkpointRoot>/<run namespace>`, including abandoned packs. It does not remove metadata, Parquet results or abandoned private Parquet writes. After ensuring all writers have stopped, use the authoritative output pointers to exclude every published path before applying a separate retention policy to orphans. Never delete a term directory just because a newer term succeeded. An older writer can be the published winner.

## Measured local run

These measurements come from one execution of the extracted distribution on a single Linux machine with JDK 17, PostgreSQL 16.8, Spark 3.5.8, Comet 1.2.0, Celeborn 0.7.0 and local files. The join ran with two local Spark threads, eight input partitions per side, eight reducers and a 1 MiB plaintext pack target. Input IDs ranged from 0 through 1,999,999. Their compressed size and the small number of aggregate groups make this an inexpensive workload.

| Checkpoint from the join drill | Encrypted bytes | Pack files | Verification and archive job |
| --- | ---: | ---: | ---: |
| Input generation 1 | 2,253,268 | 8 | 1,761 ms |
| Input generation 2 | 4,370,615 | 8 | 802 ms |
| Downstream aggregate | 1,563 | 1 | 70 ms |

Spark can produce the two join inputs concurrently. Allocation order can change. These durations include job scheduling, reading committed data, validation and file writes. They exclude producer time, database acceptance, restart and final output. Do not sum overlapping durations or use these numbers as a throughput or availability target. In this run the replacement consumed only the downstream archive, and the independent reader verified seven keys, counts and sums.

## Rollout checks

1. Provision a staging copy of the real topology. Use the same authentication, HDFS permissions, executor artifacts, PostgreSQL failover policy and Celeborn replication settings as the intended deployment. Validate the two services independently.
2. Run a fixed immutable snapshot both through the existing batch path and through the runner. Compare schemas, null semantics, row multiplicities, key-level aggregates and output paths. Cover skew, wide rows, empty reducers, mixed native and Spark execution and a job with no eligible exchanges.
3. Replay the failure cases in [the integration suite](../bin/integration-test). In staging, also partition the active host from the database, fail over the PostgreSQL primary, and interrupt storage during a pack write. Verify one published pointer, no unsealed reads and no stale commits. Use a controlled test fixture for destructive failures.
4. Benchmark representative workloads with and without recovery and sweep `rangeMaps` and `checkpointPackMiB`. Record wall time, CPU, archive bytes, file counts, p95 and p99 latency, driver heap, missed heartbeats, number of recomputed maps and time to first useful read after failover. Set workload-specific SLOs and watchdog thresholds before rollout.
5. Validate restoration of keys, configuration, artifacts and snapshots. Test checkpoint cleanup on an expendable terminal run. Roll out a low-risk job first and monitor multiple full cycles. For rollback, stop new submissions, allow in-flight runs to drain or explicitly cancel them, preserve all published outputs and resume the prior batch path with fresh IDs.
