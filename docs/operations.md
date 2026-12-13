# Operating a recoverable batch

Deploy the [Kubernetes Job](kubernetes.md) with the same run ID, immutable query, release and mounted key on each attempt. Review the [architecture](architecture.md) to choose a failure boundary. Use one immutable request per run ID. Run IDs allow 1–100 letters, digits, underscores or hyphens.

## Prerequisites

- Use Spark 3.5.8, Scala 2.12.18 and the [two pinned forks](../README.md#build-the-pinned-forks). Use the same JDK 17 runtime release on all drivers. Validate Comet native library loading on each worker architecture.
- Use a highly available PostgreSQL database with one authoritative writer, durable acknowledgments and failover that preserves committed rows. Point all clients at the writer endpoint. Provision a dedicated role and schema. The runner creates four tables on first use and needs DDL rights in this schema. No other service should have write access. The connection pool permits five connections per supervisor or driver process. Leave headroom for failover, status queries and metrics.
- Use immutable input snapshots, stable HDFS names and separate writable output and checkpoint trees visible to all drivers and executors. Storage must provide atomic rename, complete directory listing and read-after-close visibility. POSIX requires the explicit `sharedFileSystem=true` assertion in production. Verify the same actual mount is present across nodes. An explicit [S3A checkpoint prefix](s3.md) is supported for archives. Output still requires atomic commit semantics.
- The driver must be able to reach the Kubernetes API, Celeborn master and workers, PostgreSQL and the filesystem. Executors must reach the active driver and its Celeborn lifecycle manager. Verify routes, name resolution and firewall rules from both standby and active hosts. Use the Pod IP or host-specific Spark and Celeborn advertised hostnames.
- Use dedicated trusted service identities. Supply one Spark authentication secret, a separate PostgreSQL password and a separate random 32-byte **binary** frame key. Provide the same frame key file at the same absolute path on drivers and executors. Restrict access to the relevant service accounts. Do not put passwords or key material in job properties, artifacts or command lines.
- The frame layer protects custom shuffle content. For retained mode use a private Celeborn deployment with client authentication disabled. Verify transport security, network isolation, storage encryption, Hadoop delegation and ticket renewal according to the cluster. The suite uses a local Celeborn master and worker. It does not exercise Kerberos, remote TLS or enterprise identity providers. Test these before admitting real data.

## Job properties

The [Kubernetes example](../deploy/kubernetes/job.properties) uses HDFS. Provide Hadoop client settings on every participant. For a nameservice, supply the resolved configuration with `spark.hadoop.*` properties such as `spark.hadoop.dfs.nameservices`, `spark.hadoop.dfs.ha.namenodes.<ns>`, `spark.hadoop.dfs.namenode.rpc-address.<ns>.<id>` and `spark.hadoop.dfs.client.failover.proxy.provider.<ns>`. Ensure the service has working credentials for the entire execution and retention period.

| Setting | Default | Operator guidance |
| --- | --- | --- |
| `mode` | `production` | Requires PostgreSQL, a mounted Spark secret, authenticated encrypted Spark networking, and HDFS or an explicitly shared filesystem. `local` is for development. |
| `sql`, `sqlFile` | one query | Supply SQL text or an absolute UTF-8 file on every driver. The published output is `result`. |
| `steps`, `sql.<step>` | optional | Ordered comma-separated identifiers and one query each. Use lowercase names starting with a letter, up to 64 characters. |
| `input.<alias>` | optional | Absolute immutable Parquet snapshot. Earlier steps are registered automatically. No globs. |
| `output` | required | Shared tree for immutable Parquet writer directories, outside inputs. |
| `shuffleStorage` | `archive` | Use `celeborn` to skip durable pack writes and rely on retained worker files. See [retention](architecture.md#cross-application-celeborn-reads). |
| `celebornRetentionSeconds` | required for production retained mode | Actual master application timeout. Budget for the entire gap between driver heartbeats. |
| `checkpointRoot` | `<output>/_checkpoints` | Prefer a separate directory with its own storage policy, replication and monitoring. |
| `requireProtection` | empty | Set true for a single query or list comma-separated steps whose initial plan must have a protected exchange on every source path. Use this on expensive steps. |
| `strict` | `true` | Check protected root identity and pause on recognized retained or archive read failure. Conservative operator intervention is the default. |
| `rangeMaps` | `256` | Maximum maps per stable file range. Set 0 to disable splitting. Other exchanges form one generation. |
| `checkpointPackMiB` | `128` | Target plaintext size per pack, between 1 and 4096 MiB. A reducer is never split across packs. |
| `maxAttempts` | `3` | Total driver terms, including launch failures and takeovers. Use 1–100. Resume commands need remaining budget. |
| `leaseSeconds` | `30` | Production minimum 20 seconds. Allow for database latency and GC pauses. The Pod monitor checks at one quarter of the lease interval, capped at five seconds. |
| `launchTimeoutSeconds` | `180` | Deadline for the first healthy driver pulse. Includes JVM and Spark startup. |
| `heartbeatTimeoutSeconds` | `60` | Deadline since a healthy driver pulse. The driver reports at most every 5 seconds. |
| `progressTimeoutSeconds` | `1800` | Maximum interval without listener progress. Include the longest legitimate task, planning, metadata and commit delays. |
| `attemptTimeoutSeconds` | `86400` | Hard wall-clock limit, even when the application is healthy. |
| `retentionSeconds` | `86400` | Minimum age after the last attempt ends before explicit checkpoint garbage collection. Production minimum 3600 seconds. |
| `HA_DRIVER_MEMORY` | `4g` | Kubernetes driver JVM heap. Match the Job memory limits and `spark.driver.memory`. |
| `spark.driver.memory` | `1g` | Standalone child JVM heap. `HA_SUPERVISOR_MEMORY` controls the separate launcher heap, default 512 MiB. |
| `spark.master`, `spark.celeborn.master.endpoints` | required | Use `k8s://https://kubernetes.default.svc:443` and a reachable Celeborn cluster. |

The runner forces the Comet plugin, HA and Comet session extensions, Comet's Celeborn shuffle manager, protected native or row exchanges, encrypted checkpoint envelopes, correct file commit settings, missing/corrupt file errors and compatible AQE settings. It disables Celeborn client compression because archive frames are already compressed. Leave Celeborn client shuffle integrity checks disabled for this custom reader. The application validates its own producer evidence. Unprotected shuffles retain the behavior of the installed manager.

## Monitoring and intervention

Use the same account, job properties, release and key as the service. Run these commands from an [administrative Pod](kubernetes.md#inspect-or-intervene) with the same mounted credentials. Avoid echoing secret values. Use one run ID per logical invocation.

```bash
run=rollup-001
job=/etc/batch-ha/job.properties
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
| Driver process exits | Inspect the Job and the failed Pod. Check the next term, its reused ranges and the exit code recorded for the prior attempt. |
| Host dies | The replacement waits for lease expiry. Check Pod scheduling, image pulls, storage mounts and Job retry limits. |
| Stale heartbeat or no progress | Inspect database connectivity, scheduler telemetry, long task durations, JVM pauses and storage latency. The monitor revokes the attempt before terminating it. |
| `REPLAY_BLOCKED` | Identify the failed seal from `HA INVALIDATE`. In strict mode this is quarantine. Check mounted key versions, storage access, file length and checksum failures. Preserve evidence before approving deletion. |
| Input, split or plan mismatch | Investigate changed metadata or deployment drift. Restore the original environment or submit a new run. Never edit a stored key or change the SQL under the same run ID. |
| Database unavailable | Restore a single authoritative writable primary. Check database failover before restarting a terminated Job. Reconcile any rollback or lost acknowledged transaction before enabling writers. |
| Attempt budget exhausted | `FAILED` is terminal. Diagnose first. A new run gets a new namespace and cannot automatically reuse this run's archives. |
| Comet cannot load the native library | Run `bin/ha check-native` in the deployment image. Check the build and runtime glibc versions, CPU architecture and free executable temporary space for native extraction and spills on each node. |

Choose the command matching the authorized operational decision.

```bash
# Storage access was repaired. Preserve the quarantined seal and try it again.
/opt/batch-ha/bin/ha retry-read "$run" "$job"

# The saved range is irrecoverable. Invalidate only the quarantined digest and permit recomputation.
/opt/batch-ha/bin/ha allow-replay "$run" "$job"

# Fence all subsequent commits. Prior step pointers stay published.
/opt/batch-ha/bin/ha cancel "$run" "$job"

# After terminal state, writer drain and the configured retention period.
/opt/batch-ha/bin/ha gc "$run" "$job"
```

Run one of the two resume commands, never both. On Kubernetes each command updates only the database. [Start a new Job for the same run](kubernetes.md) after the command succeeds. A blocked run cannot be cleaned. Cancel through the database before removing the Job when the intent is permanent cancellation. Stopping only the current driver can trigger takeover.

The `gc` command checks terminal state, attempt end times and the stable random namespace. It only removes `<checkpointRoot>/<run namespace>`, including abandoned packs. It does not remove metadata, Parquet results or abandoned private Parquet writes. After ensuring all writers have stopped, use the authoritative output pointers to exclude every published path before applying a separate retention policy to orphans. Never delete a term directory just because a newer term succeeded. An older writer can be the published winner.

## Rollout checks

1. Provision a staging copy of the real topology. Use the same authentication, HDFS permissions, executor artifacts, PostgreSQL failover policy and Celeborn replication settings as the intended deployment. Validate the controller and each backing service independently.
2. Run a fixed immutable snapshot both through the existing batch path and through the runner. Compare schemas, null semantics, row multiplicities, key-level aggregates and output paths. Cover skew, wide rows, empty reducers, mixed native and Spark execution and a job with no eligible exchanges.
3. Replay the failure cases in [the integration suite](../bin/integration-test). In staging, also partition the active host from the database, fail over the PostgreSQL primary, and interrupt storage during a pack write. Verify one published pointer, no unsealed reads and no stale commits. Use a controlled test fixture for destructive failures.
4. Benchmark representative workloads with and without recovery and sweep `rangeMaps` and `checkpointPackMiB`. Record wall time, CPU, archive bytes, file counts, p95 and p99 latency, driver heap, missed heartbeats, number of recomputed maps and time to first useful read after failover. Set workload-specific SLOs and watchdog thresholds before rollout.
5. Validate restoration of keys, configuration, artifacts and snapshots. Test checkpoint cleanup on an expendable terminal run. Roll out a low-risk job first and monitor multiple full cycles. For rollback, stop new submissions, allow in-flight runs to drain or explicitly cancel them, preserve all published outputs and resume the prior batch path with fresh IDs.
