# Operating a recoverable batch

Deploy the [Kubernetes Job](kubernetes.md) with the same run ID, immutable query, release and mounted key on each attempt. Review the [architecture](architecture.md) to choose a failure boundary. Use one immutable request per run ID. Run IDs allow 1–100 letters, digits, underscores or hyphens.

## Prerequisites

- Use Spark 3.5.8, Scala 2.12.18 and the [two pinned forks](../README.md#build-the-pinned-forks). Use the same JDK 17 runtime release on all drivers. Validate Comet native library loading on each worker architecture.
- Follow the [PostgreSQL deployment and failover guide](postgresql.md). Install migrations once with a deployment role before any runtime Pod starts. Route all readers and writers to the authoritative primary. The runtime reads schema history and performs DML on the journal.
- Use immutable input snapshots, stable HDFS names and separate writable output and checkpoint trees visible to all drivers and executors. Storage must provide atomic rename, complete directory listing and read-after-close visibility. POSIX requires the explicit `sharedFileSystem=true` assertion in production. Verify the same actual mount is present across nodes. An explicit [S3A checkpoint prefix](s3.md) is supported for archives. Output still requires atomic commit semantics.
- The driver must be able to reach the Kubernetes API, Celeborn master and workers, PostgreSQL and the filesystem. Executors must reach the active driver and its Celeborn lifecycle manager. Verify routes, name resolution and firewall rules from both standby and active hosts. Use the Pod IP or host-specific Spark and Celeborn advertised hostnames.
- Use dedicated trusted service identities. Supply one Spark authentication secret, a separate PostgreSQL password and a separate random 32-byte **binary** frame key. Provide the same frame key file at the same absolute path on drivers and executors. Restrict access to the relevant service accounts. Do not put passwords or key material in job properties, artifacts or command lines.
- The frame layer protects custom shuffle content. Use authenticated archive or hybrid for shared engines. Restrict unauthenticated retained-only tests to isolated infrastructure. Verify transport security, network isolation, storage encryption, Hadoop delegation and ticket renewal according to the cluster. The suite uses a local Celeborn master and worker. It does not exercise Kerberos, remote TLS or enterprise identity providers. Test these before admitting real data.

## Job properties

The [Kubernetes example](../deploy/kubernetes/job.properties) uses HDFS. Provide Hadoop client settings on every participant. For a nameservice, supply the resolved configuration with `spark.hadoop.*` properties such as `spark.hadoop.dfs.nameservices`, `spark.hadoop.dfs.ha.namenodes.<ns>`, `spark.hadoop.dfs.namenode.rpc-address.<ns>.<id>` and `spark.hadoop.dfs.client.failover.proxy.provider.<ns>`. Ensure the service has working credentials for the entire execution and retention period.

| Setting | Default | Operator guidance |
| --- | --- | --- |
| `mode` | `production` | Requires PostgreSQL, a mounted Spark secret, authenticated encrypted Spark networking, and HDFS, S3A or an explicitly shared filesystem. `local` is for development. |
| `sql`, `sqlFile` | one query | Supply SQL text or an absolute UTF-8 file on every driver. The published output is `result`. |
| `steps`, `sql.<step>` | optional | Ordered comma-separated identifiers and one query each. Use lowercase names starting with a letter, up to 64 characters. |
| `input.<alias>` | optional | Absolute immutable Parquet snapshot. Earlier steps are registered automatically. No globs. |
| `output` | required for Parquet | HDFS, shared POSIX or S3A prefix outside inputs. |
| `icebergOutput` | unset | One qualified WAP-enabled table and one SELECT. Supply an explicit checkpoint root when omitting `output`. |
| `icebergTagRetentionSeconds` | unset | Create or extend per-run read tags for 60 seconds to 365 days. Requires catalog write permission. |
| `shuffleStorage` | `archive` | Use `hybrid` for both worker and archive descriptors. Only in isolated local tests, use `celeborn` to skip durable pack writes and rely on retained worker files. See [retention](architecture.md#cross-application-celeborn-reads). |
| `celebornRetentionSeconds` | production-profile local retained drills | Actual master application timeout. Budget for the entire gap between driver heartbeats. |
| `checkpointRoot` | `<output>/_checkpoints` | Prefer a separate directory with its own storage policy, replication and monitoring. |
| `requireProtection` | empty | Set true for a single query or list comma-separated steps whose initial plan must have a protected exchange on every source path. Use this on expensive steps. |
| `strict` | `true` | Check protected root identity and pause on recognized retained or archive read failure. Conservative operator intervention is the default. |
| `rangeMaps` | `256` | Maximum maps per stable file range. Set 0 to disable splitting. Other exchanges form one generation. |
| `rangeConcurrency` | `2` | Maximum concurrent producer jobs per query, 1–16. |
| `spark.ha.directArchive` | `false` | In archive mode, [defer worker pushes](architecture.md#direct-archive-for-small-native-aggregations) for small native exchanges and read sealed receipts on the first attempt. On overflow the entire exchange uses Celeborn. |
| `spark.ha.inlineArchiveBytes` | `512k` | Maximum accepted encrypted map payload per eligible native exchange for driver-side pack verification. Use `0` to require executor verification. [Limits and capacity](architecture.md#latency-controls). |
| `archiveConcurrency` | `1` | Maximum concurrent archive jobs per query, 1–16. |
| `asyncCheckpoint` | `true` | Admit extra ranges while the archive slots are busy. For fully serial execution also set `rangeConcurrency=1`. |
| `adaptiveRanges` | `false` | Size the first layout from cluster parallelism, bounded by `rangeMaps`. Persist the choice for partial takeover. |
| `checkpointMinMiB` | `0` | Skip exchanges with a smaller known logical input estimate. Required coverage overrides the estimate. |
| `spark.ha.rowBufferBytes` | `64m` | Per-task buffered row payload budget, 128 KiB to 1 GiB. Allow additional memory for encoding and large rows. |
| `spark.speculation` | `false` | Opt in to Spark attempt authorization before mapper commit. Winner disagreement fails the generation. |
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
/opt/batch-ha/bin/ha gc-dry-run "$run" "$job"
/opt/batch-ha/bin/ha gc "$run" "$job"
```

Run one of the two resume commands, never both. On Kubernetes each command updates only the database. [Start a new Job for the same run](kubernetes.md) after the command succeeds. A blocked run cannot be cleaned. Cancel through the database before removing the Job when the intent is permanent cancellation. Stopping only the current driver can trigger takeover.

The `gc` command checks terminal state, attempt end times and the stable random namespace. After all writers have stopped it removes `<checkpointRoot>/<run namespace>`, including abandoned packs. It deletes only losing Parquet directories whose recorded writer intents match the exact namespace, step and term. It compacts the artifacts, quarantine and attempt history in PostgreSQL. The tombstone, winning output pointers, final attempt and compact writer key list survive. A repeated sweep can reclaim a losing directory recreated by a late executor. The [scheduled batch cleanup](../deploy/kubernetes/batch-gc.yaml) is suspended until the original mounts, storage identity, retention and writer drain are confirmed. Use it only for that immutable request. Delete the schedule after drain and final verification. For interactive results use the [policy-scoped sweep](sql.md). Archive metrics before collecting the run. An unresolved Iceberg intent blocks cancellation and GC. Use `bin/ha reconcile RUN_ID JOB.properties` for an exhausted pending publication. Never delete a term directory just because a newer term succeeded. An older writer can be the published winner.

The database monitor retries transient connection, failover, serialization and timeout errors with delays from 100 ms to 1 second. Only a confirmed renewal moves the monotonic deadline. The safety margin is 20% of a lease, capped at five seconds. Ownership loss and non-transient errors take effect immediately. Investigate `HA MONITOR_RETRY` separately from scheduler heartbeat loss.

Distributed deployments require `spark.celeborn.auth.enabled=true` with an authentication-enabled Celeborn master and workers for archive or hybrid. The local and local-cluster Spark test masters permit isolated unauthenticated fixtures. Configure the internal port and internal master endpoints on the server side. Keep the internal ports restricted to Celeborn services. Retained-only mode cannot transfer a client secret across managers in the pinned release and rejects this setting. The run store fences accepted decisions. It cannot revoke credentials inside a worker.

## Rollout checks

1. Provision a staging copy of the real topology. Use the same authentication, HDFS permissions, executor artifacts, PostgreSQL failover policy and Celeborn replication settings as the intended deployment. Validate the controller and each backing service independently.
2. Run a fixed immutable snapshot both through the existing batch path and through the runner. Compare schemas, null semantics, row multiplicities, key-level aggregates and output paths. Cover skew, wide rows, empty reducers, mixed native and Spark execution and a job with no eligible exchanges.
3. Replay the failure cases in [the integration suite](../bin/integration-test). In staging, also partition the active host from the database, fail over the PostgreSQL primary, and interrupt storage during a pack write. Verify one published pointer, no unsealed reads and no stale commits. Use a controlled test fixture for destructive failures.
4. Benchmark representative workloads with and without recovery and sweep `rangeMaps` and `checkpointPackMiB`. Record wall time, CPU, archive bytes, file counts, p95 and p99 latency, driver heap, missed heartbeats, number of recomputed maps and time to first useful read after failover. Set workload-specific SLOs and watchdog thresholds before rollout.
5. Validate restoration of keys, configuration, artifacts and snapshots. Test checkpoint cleanup on an expendable terminal run. Roll out a low-risk job first and monitor multiple full cycles. For rollback, stop new submissions, allow in-flight runs to drain or explicitly cancel them, preserve all published outputs and resume the prior batch path with fresh IDs.

## Shared engine telemetry

Expose `SqlOperations.prometheus` once per engine from the host's authenticated metrics endpoint. Scrape every 15–30 seconds. The host supplies service and instance labels. Never create one target per tenant, principal or policy. Admission counts cover entries to the gate, including planning and delivery for provisional Flight commands. Process counters cover all policies sharing the classloader. JDBC pool gauges cover the built-in registry only. The journal timer includes checkout. Archive bytes count successfully materialized exchanges and exclude abandoned uploads. Result read bytes count successful reads including redelivery. Compare with storage service metrics for billed bytes.

Import the [Grafana dashboard](../deploy/monitoring/dashboard.json) with the Prometheus data source selected. Load the [alert rules](../deploy/monitoring/alerts.yaml) in a staging rule group and tune the progress threshold to the job policy. The two per-run rules need the separate batch textfile collector. Remove stale textfiles when a run is retired. The run label is appropriate only for a bounded set of active batches. Do not expose a series for every historical interactive request.

Spark SQL exchange metrics report produced and reused maps, durable bytes written and materialization time. Enable protected Spark event logs and History Server retention for offline analysis. Event logs can contain SQL literals, input paths and plan metadata. Apply service-level access controls, encryption, expiration and redaction and validate them with representative queries. Check HA HIT and HA PRODUCE events against the journal attempt counters for physical work. A map hit is a reuse decision and does not prove successful downstream delivery.

## Canary and rollback

1. Verify the exact release SHA and schema history, stage secrets by immutable key ID, and run read-only workload and failure drills in an isolated namespace. Use distinct prefixes and database roles. Monitor leases, active queries, JDBC checkout, archived bytes and result age. Retain the previous release and key through every open recovery and cleanup window.
2. Begin with normal Spark routing. Admit a small allowlist of costly, repeatable reads with authenticated archive or hybrid. Keep `strict=true`, test `requireProtection` per plan and enable result durability only where the consumer supports it. Enable `interactiveBypassMiB` only for clients that discard provisional rows. Keep writes off until the actual catalog and storage controls qualify.
3. Stop new admissions on any mismatched result, cursor regression, unexplained loss of a committed seal, unresolved catalog outcome or violated latency budget. Route **new** requests back to the previous engine. Keep active operations on their original release, policy, keys and journal. Never replay an ambiguous append with another UUID.
4. Drain or explicitly cancel safe reads. Reconcile elected writes on their original version, preserve audit data and finish result cleanup before removing the old release. A binary that rejects the installed schema needs a separate compatible schema for new traffic. Never roll a live journal back via destructive DDL, a stale backup or a forced migration history edit.
