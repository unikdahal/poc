# How a Spark batch survives driver loss

The unit of ownership is a **run**. The unit of publication is a **query**. A single SQL submission has the internal step name `result`. The unit of recovery inside a step is a **sealed range** of map partitions belonging to a shuffle exchange.

For example, consider eight Parquet file partitions, four hash reducers and `rangeMaps=2`. After two ranges seal, a driver failure costs at most the unsealed work in this producer and any unfinished work downstream. A new Spark application reads the first four maps from retained Celeborn files or an archive, runs the other four, then feeds all four ranges to the same four logical reducers. Once a downstream exchange seals, its parents can disappear and a replacement can skip the entire joined subtree.

[Design](../DESIGN.md) describes the guarantees. [Kubernetes](kubernetes.md) covers deployment. [SQL engines](sql.md) covers embedding the extension, Kyuubi and Flight SQL. [Operations](operations.md) covers diagnosis, restore and cleanup. [Open the interactive recovery example](recovery.html) locally to change the failure point.

1. [Processes and fault domains](#1-processes-and-fault-domains)
2. [Ownership, detection and fencing](#2-ownership-detection-and-fencing)
3. [Admission and Spark planning](#3-admission-and-spark-planning)
4. [Sealing a range](#4-sealing-a-range)
5. [Storage and integrity](#5-storage-and-integrity)
6. [Takeover and repair](#6-takeover-and-repair)
7. [Publishing output](#7-publishing-output)
8. [Capacity, security and validation](#8-capacity-security-and-validation)

## 1. Processes and fault domains

```mermaid
flowchart TB
  A["Kubernetes Job controller"]
  B["Replacement Pod waiting for lease"]
  A --> B
  DB[("PostgreSQL primary<br/>run, attempts, seals, outputs")]
  subgraph compute["Driver Pod and executor Pods"]
    D["Driver JVM<br/>Spark SQL, AQE, HA extension"]
    LM["Celeborn LifecycleManager<br/>run or term namespace"]
    E["Executor JVMs<br/>Comet native operators and HA tasks"]
    D --- LM
    D -->|"schedule"| E
  end
  C["Celeborn master and workers<br/>live encrypted shuffle"]
  F[("Immutable inputs<br/>Parquet and Iceberg snapshots")]
  R[("S3A, HDFS or POSIX<br/>encrypted checkpoint packs")]
  O[("Published results<br/>Parquet, Iceberg or Arrow")]
  B <-->|"observe and claim"| DB
  A -->|"launch Pod"| D
  D <-->|"claim, renew and fenced transactions"| DB
  LM <-->|"register and commit"| C
  F --> E
  E <-->|"push and fetch"| C
  E <-->|"checkpoint and recover"| R
  E -->|"stage output"| O
```

The [Kubernetes driver](../src/main/scala/org/apache/spark/sql/ha/KubernetesDriver.scala) runs one Spark driver per Pod. Its main thread claims a term and monitors a driver thread in the same JVM. A progress file feeds a kubelet probe so a frozen JVM cannot renew indefinitely. A replacement waits for the prior database lease without consuming a term or opening a Spark session. A fresh Pod advertises its own IP to its own executor Pods. Exit 1 requests a Job retry. Exit 20 ends the Job for a terminal or quarantined run. Job backoff and the PostgreSQL term budget both bound retries.

```mermaid
sequenceDiagram
  participant Job as Job controller
  participant A as Driver Pod A
  participant DB as PostgreSQL
  participant B as Driver Pod B
  Job->>A: Start
  A->>DB: Claim and renew term 1
  A->>DB: Seal completed ranges
  Note over A: Pod disappears or kubelet detects a stalled JVM
  Job->>B: Start with the same immutable request
  B->>DB: Wait for lease expiry or release
  B->>DB: Claim term 2
  DB-->>B: Admitted input identities and sealed ranges
  B->>B: Plan only missing producers
  B->>DB: Publish one output pointer
  B-->>Job: Exit 0
```

The [local test launcher](../src/main/scala/org/apache/spark/sql/ha/Supervisor.scala) uses the same database operations with a separate child process. Its host watchdog and standby polling are specific to that deployment. Both deployment types require an available immutable query and matching release on every attempt. The database retains the request digest and decisions.

[DriverShuffle](../src/main/scala/org/apache/spark/sql/ha/Batch.scala) uses a stable run identity for retained reads. In archive and hybrid modes it opens a writer lazily under `<random run namespace>t<term>`. A fully archived hit needs only the SQL record, checkpoint files and matching frame key for shuffle recovery. Unprotected exchanges and new maps still need their usual services.

| Resource lost | Surviving authority | Work at risk |
| --- | --- | --- |
| Executor | Spark scheduler and committed ranges | Spark can retry tasks. A winner mismatch fails the generation. |
| Driver | Job controller and PostgreSQL | Work since the last seal or successful Parquet commit marker |
| Driver node | Kubernetes Job and database lease clock | Pod scheduling and any remaining lease delay |
| All Celeborn files | Sealed checkpoint packs in archive and hybrid modes | Retained-only mode needs restoration or selective replay. New shuffles need Celeborn. |
| A checkpoint file | Other sealed ranges, upstream seals and pinned sources | The affected generation may require replay |
| PostgreSQL quorum or primary | Database failover policy | No new publication or claims without the authority |
| Shared output or snapshot | Storage replication and backups | SQL metadata cannot restore missing source bytes or a published result |

A permanently lost encryption key, missing snapshot and damaged last copy can make recovery impossible. PostgreSQL and shared storage must have durability and failover policies that preserve acknowledged writes. Restoring an old database snapshot into a live deployment can resurrect a stale term. Stop writers and reconcile outputs before such a restore.

## 2. Ownership, detection and fencing

[RunStore](../src/main/scala/org/apache/spark/sql/ha/RunStore.scala) locks one run row with `SELECT ... FOR UPDATE`. All participants must use the writable primary. PostgreSQL supplies wall time via `clock_timestamp()` after acquiring the lock. Each claim increments the term and generates a random owner token. In a Kubernetes Pod the monitor passes the token directly to the driver thread. The local launcher passes it to its child through the environment. Neither the token nor a PostgreSQL connection enters a Spark task payload.

```mermaid
stateDiagram-v2
    [*] --> READY: admit immutable request
    READY --> RUNNING: claim next term
    RUNNING --> RUNNING: lease expiry and new claim
    RUNNING --> READY: exit or watchdog revocation
    RUNNING --> REPLAY_BLOCKED: strict seal read failure
    REPLAY_BLOCKED --> READY: retry read or allow replay
    RUNNING --> SUCCEEDED: publish last step
    READY --> FAILED: attempt budget spent
    RUNNING --> FAILED: expired last term
    READY --> CANCELLED: cancel
    RUNNING --> CANCELLED: cancel
    REPLAY_BLOCKED --> CANCELLED: cancel
    SUCCEEDED --> [*]
    CANCELLED --> [*]
    FAILED --> [*]
```

The predicate for an owned action is `state = RUNNING AND term = myTerm AND owner = myToken AND deadline > databaseTime`. The check and update share the row lock and transaction. Network file operations happen outside the lock. A process can finish a private file after losing ownership. It cannot turn that file into a seal or a published pointer on its own. Cancellation and publication serialize on the same lock. A completed final publication wins over a later cancellation.

| Table | Primary key | Information and invariants |
| --- | --- | --- |
| `ha_schema_versions` | version | Immutable checksums of deployment-time migrations |
| `ha_operations` | run | Authenticated policy digest, encrypted SQL, published page count, contiguous ACK cursor, reader deadline and retirement flag |
| `ha_runs` | `run_id` | Request digest, state, term, token, lease deadline, stable random namespace and next physical shuffle ID |
| `ha_attempts` | run, term | Launch time, application ID, last driver heartbeat, last progress, end reason and counts of maps sealed, maps reused and bytes checkpointed |
| `ha_artifacts` | run, item | Payload and SHA-256. An existing item accepts an identical value. Conflicting values fail. |
| `ha_quarantine` | run | One blocked range key and the exact digest needed for operator-authorized invalidation |

[Journal migrations and failover](postgresql.md) describe deployment, pool limits and synchronous replication requirements. The runtime checks schema history on connection pool initialization. PostgreSQL admits a fresh run and first attempt together. New ranges share the run row lock, while takeover and cancellation require exclusive ownership. Concurrent seals can still contend on the attempt counter. A compressed artifact is accepted only if its decoded digest agrees.

[LeaseMonitor](../src/main/scala/org/apache/spark/sql/ha/LeaseMonitor.scala) starts a monotonic clock before each renewal request. A successful transaction establishes the next conservative deadline. An ambiguous commit cannot extend local authority. Transient connection, failover, lock and timeout exceptions are retried with bounded exponential backoff from 100 ms to one second. The request itself runs with a time limit. At the last confirmed request time plus the lease minus the smaller of 20% or five seconds, the monitor stops the scheduler or kills the child. The independent database check still fences stale writers. Rollback and close exceptions are recorded as suppressed causes on the original failure.

`DriverHealth` schedules a daemon independent of Spark tasks. It reports when the context and DAG event thread are alive. Job starts, successful task completions and stage completions advance the progress clock. The Pod monitor extends ownership. It checks launch, heartbeat, progress and overall deadlines every quarter lease, capped at five seconds. Revocation commits before the kill signal. A driver whose own database communication fails for a lease attempts to cancel Spark work. A stalled listener or a legitimate long-running task can trigger the progress timeout. Tune these bounds against the workload.

```mermaid
sequenceDiagram
    participant Old as Driver 7
    participant A as Pod monitor A
    participant DB as PostgreSQL
    participant B as Pod monitor B
    participant New as Driver 8
    Old->>DB: Commit range R under term 7
    A->>DB: Renew after checking health
    Note over A,Old: Host disappears or loses connectivity
    B->>DB: Claim while old lease is live
    DB-->>B: No owner granted
    Note over DB: Deadline passes on database clock
    B->>DB: Lock run and claim
    DB-->>B: New term and token
    B->>New: Start a fresh application
    New->>DB: Verify request and read R
    Old->>DB: Delayed publication with old token
    DB-->>Old: Fenced
    New->>DB: Publish after successful completion
```

Budget for Job backoff, Pod scheduling and image pulls, the remaining lease, JVM startup, executor allocation, input validation and the first verified read. Some of these intervals can overlap. Actual recovery time depends on the deployment.

## 3. Admission and Spark planning

[Batch](../src/main/scala/org/apache/spark/sql/ha/Batch.scala) hashes the sorted UTF-8 job properties, protocol and engine versions, frame-key fingerprint and [distribution identity](../src/main/scala/org/apache/spark/sql/ha/Distribution.scala). The latter includes the JDK runtime version and ordered driver jar names and SHA-256 hashes. Jobs under the same run ID must match this binding. Worker binaries, deployment-specific Spark settings, Hadoop configuration and cluster policies must be kept consistent by deployment automation.

The [replay validator](../src/main/scala/org/apache/spark/sql/ha/Replay.scala) checks parsed function identities before resolution and a restricted resolved operator and aggregate set afterward. It rejects FIRST, LAST, list and set collection, ambiguous LIMIT and OFFSET, window functions, volatile functions, UDFs, floating-point aggregate results and stale input settings. The output contract is a bag of typed rows. A sort can still leave equal-key rows unordered. A published result fixes its own order. Unknown expressions, newly introduced operators and version upgrades require differential qualification. The per-step replay digest includes SQL and semantic settings, input identity, expression and attribute binding, and analyzed types. Root exchange checks and physical range fingerprints provide separate reuse guards.

The runner accepts one deterministic `sql` or `sqlFile` query, or an explicit list of queries. The original SQL text participates in admission, including the contents of mounted files. An unnamed query publishes under `result`. Spark resolves WITH references using `CTESubstitution` before validation so hidden definitions cannot bypass input admission. Eligible sources are Parquet and Iceberg snapshots, earlier outputs and `range`. It parses the whole SQL text and then uses Spark's query parser. Admission traverses nested queries including IN, EXISTS and scalar expressions. It rejects unregistered relations, recognized volatile expressions and other table functions. An exchange containing an unevaluated subquery expression is excluded from protection. This is a trusted job interface. Arbitrary SQL from an untrusted tenant is unsafe. File enumeration stores a hash over sorted entry digests of path, size and modification time. The admitted schema avoids footer inference during replay. This inventory detects ordinary drift. It cannot establish content identity when bytes change under identical metadata. Use storage-enforced snapshots.

[IcebergSnapshots](../src/main/scala/org/apache/spark/sql/ha/IcebergSnapshots.scala) loads each configured three-part identifier and freezes a run-wide snapshot before Spark optimization. The first admission records the UUID, snapshot ID, schema ID, schema digest and manifest-list path digest. The query also seals a digest of its pin set. On retry the current catalog head may advance. The original snapshot and schema must still exist and match. A new DataSource V2 relation is built from the verified table object for every occurrence. A second name lookup could bind a replacement table. [Polaris setup](iceberg.md) describes OAuth and snapshot retention.

```mermaid
flowchart LR
  SQL["SQL or mounted file"] --> P["Spark parser + CTE substitution"]
  P --> T{"Input kind"}
  T -->|Parquet| F["Manifest + admitted schema"]
  T -->|Iceberg| I["Resolve catalog and table UUID"]
  I --> S{"Recorded snapshot?"}
  S -->|no| A["Pin first snapshot under lease"]
  S -->|yes| B["Verify original snapshot and schema"]
  A --> V["Bound V2 relation"]
  B --> V
  V --> Q["Spark optimizer and AQE"]
  F --> Q
  Q --> X["Discover and key exchanges"]
  X --> P["Commit replay identity and strict roots"]
  P --> R["Allow protected exchanges to start"]
```

For a strict first attempt, analysis computes the replay identity before physical planning. The driver persists it together with the ordered outer exchange keys under one lease check. Until that transaction succeeds the exchange refuses to submit work. Input snapshots are pinned independently. A replacement checks the replay identity before physical planning may consult a saved layout, then compares the outer keys before executing. The two keys keep their existing on-disk format. Non-strict plans persist only the analysis identity.

[HAExtensions and Protect](../src/main/scala/org/apache/spark/sql/ha/ProtectedExchange.scala) run in query-stage preparation and before columnar transitions. They replace eligible Spark hash, single-partition and range exchanges. A synchronous consumer receives a DataFrame backed by the admitted physical plan's RDD. A writer that independently planned the query could otherwise change the protected boundaries.

```mermaid
flowchart LR
    A["Scan events"] --> X["Exchange X"]
    B["Scan accounts"] --> Y["Exchange Y"]
    X --> J["Join"]
    Y --> J
    J --> Z["Exchange Z"]
    Z --> G["Final aggregate"]
    G --> W["Write"]
    S[("Seal for Z")] -.->|"replace subtree"| R["RetainedRDD for Z"]
    R --> G
```

The dashed path is the replacement plan when Z is complete. Its executable lineage begins at `RetainedRDD`. The original aggregate still runs over Z, but the join and both scans disappear. If only X is complete, Spark can run Y and the join while reading X from its archive.

**What constitutes a match**

| Layer | Inputs to the decision | Reason |
| --- | --- | --- |
| Run | Bound properties, execution version, key fingerprint, admitted snapshots and published step paths | Prevent accidental cross-job reuse |
| Exchange | Step, canonical operator tree, expression JSON, output types and nullability, file roots, required schemas, source columns and nested exchange keys | Separate genuinely different producers while surviving fresh planner IDs |
| Layout | Partitioning expression, reducer count, map count, row or IPC format, range width and split digest where applicable | Prevent combinations of overlapping or incompatible physical ranges |
| Generation | Run namespace, producer term, monotonically allocated Celeborn ID, exact Spark/Celeborn winners, locations or location digest, reducer proofs and optional archive offsets | Identify the bytes belonging to one accepted generation |

Spark plan numbers and JVM expression UUIDs are removed. The rule substitutes a child exchange's own key when hashing its parent. This works whether the child is still a Spark exchange, a protected exchange or a materialized AQE stage. A placeholder preserves the logical link AQE needs to build a stage. The retained RDD has no parents. Its partition specs support contiguous whole reducers, including coalesced reads. Each accepted range contributes one synthetic mapper status to a query-local Spark size index. Spark's AQE skew optimizer can request a `PartialReducerPartitionSpec` slicing whole ranges. The reader honors that interval for one reducer and never fetches an ordinary Spark block through the index. A single hot range cannot be subdivided by this method. Cleanup unregisters each synthetic shuffle ID. Local shuffle reads and rebalance-specific skew optimization are disabled. Other partition specs fail explicitly. Dynamic partition pruning can run. The actual selected splits must still match on a partial retry.

For `ORDER BY` and range repartitioning, Spark samples projected sort keys and uses a `RangePartitioner` with the planned sort direction and null ordering. The sampled bounds belong to a single physical generation on the row path. A partial retry never combines samples. A complete generation can be read without sampling again.

`strict=true` compares the ordered outermost protected keys to the previous attempt. With `requireProtection=true` for a single query or `requireProtection=rollup` for a named step, every initial leaf path of that query must pass through a protected exchange. The runner suppresses automatic broadcast for required queries. For a hinted broadcast the rule can materialize the build input through a single-partition exchange. A path that still lacks protection causes admission to fail. It does not guarantee that every intermediate operator is protected. A change in adaptive planning can still reduce reuse. This is a version-specific planner integration. Before changing Spark, Comet, compiler flags, SQL semantics or the canonicalization rules, rerun the failure suite and use new run IDs.

### File splits and partial progress

The Spark partition ID is global within the input RDD. For a range beginning at `first`, Celeborn receives dense map IDs `partitionId - first`. The last range may be shorter. The ordered manifest for Spark `FilePartition` includes the URL-encoded path, offset, length, size, modification time and partition values. A fused Comet writer hashes the partition index and the [native scan payload][comet-files] from each [shuffle input partition][comet-shuffle-part]. On the row path a [CometExecPartition][comet-part] also contributes its file paths. Splitting these Comet inputs requires one scan payload with no upstream input partitions. The [Iceberg task bridge](../src/main/scala/org/apache/iceberg/spark/source/RecoveryScanTasks.scala) preserves partition grouping, task order, file paths, offsets, delete files, residuals and spec information using Iceberg's own file task encoding. Unsupported task groups fall back to one indivisible generation. A mismatched layout stops partial recovery before issuing new maps.

```mermaid
flowchart TB
  A["8 file partitions · rangeMaps 2"]
  A --> P0["0,1 · sealed"]
  A --> P1["2,3 · sealed"]
  A --> P2["4,5 · interrupted"]
  A --> P3["6,7 · waiting"]
  P0 --> R["Read two packs from shared storage"]
  P1 --> R
  P2 --> S["Launch four source maps in two jobs"]
  P3 --> S
  R --> T["Reducer 0 reads slice 0 of all four generations"]
  S --> T
  T --> U["Same rule for reducers 1 through 3"]
```

Each range is an independent physical shuffle. A reducer consumes the same logical reducer number from every range. Range order is deterministic. Row order inside each partition has the ordinary shuffle ordering constraints. Non-file inputs, composite Comet inputs and `rangeMaps=0` use one physical shuffle. With an empty input the layout has zero starts and the aggregate receives an empty read.

### Overlap and admission limits

[RangePipeline](../src/main/scala/org/apache/spark/sql/ha/RangePipeline.scala) shares producer and archive semaphores across all exchanges in the query. The admission window for each exchange is `rangeConcurrency` plus `archiveConcurrency` when asynchronous checkpointing is enabled. Results can commit out of order. Reads preserve original map-range order. On failure, stop admitting work, drain submitted jobs and propagate the first exception. Other already sealed ranges remain valid. Every archive is still fully verified before the corresponding database seal.

```mermaid
flowchart LR
  P["Pinned file layout"] --> Q["Bounded admission"]
  Q --> A["Produce range A"]
  Q --> B["Produce range B"]
  A --> V["Verify and archive A"]
  B --> W["Verify and archive B"]
  A -->|producer slot freed| C["Produce range C"]
  C --> X["Verify and archive C"]
  V --> DB[("Individually fenced seals")]
  W --> DB
  X --> DB
  DB --> R["Read ranges in layout order"]
```

`adaptiveRanges=true` computes the initial width as the smaller of `rangeMaps` and the ceiling of Spark default parallelism divided by producer concurrency. The saved width wins on retry. `checkpointMinMiB` is an input size heuristic, using logical statistics when available. Unknown or large inputs remain protected, and required paths override the threshold. This policy has no measured CPU or network cost model.

## 4. Sealing a range

```mermaid
sequenceDiagram
    participant D as Driver
    participant DB as Run store
    participant M as Map tasks
    participant C as Celeborn
    participant V as Checkpoint tasks
    participant FS as Shared storage
    D->>DB: Allocate next physical ID under lease
    D->>C: Register exact map and reducer counts
    D->>M: Run selected input partitions
    M->>C: Push compressed encrypted frames
    M->>C: mapperEnd for each attempt
    M-->>D: Spark accepted map receipts
    D->>C: updateFileGroup and wait for commit
    C-->>D: File locations and accepted attempts
    D->>D: Match winners and reducer totals
    alt Retain in Celeborn
      D->>D: Keep descriptors and winners, zero checkpoint bytes
    else Small native exchange with all winning packets
      D->>D: Authenticate ciphertext and verify reducer proofs
      D->>FS: Write one immutable pack
    else Distributed archive
      D->>V: Parallel checkpoint job
      C-->>V: Committed encrypted bytes
      V->>V: Decrypt, verify and check completeness
      V->>FS: Stream original ciphertext to unique files
      V-->>D: Successful pack paths, offsets and digests
    end
    D->>DB: One fenced insert of seal and counters
    DB-->>D: Commit acknowledged
    Note over D,DB: Range is now recoverable
```

1. The driver persists the layout before launch. It allocates an ID from a database counter. Worker-backed ranges register even when all maps are empty. Abandoned IDs are never reassigned.
2. Comet-native producers evaluate their partition expressions in DataFusion. On the row path [CelebornIO](../src/main/scala/org/apache/spark/sql/ha/CelebornIO.scala) evaluates Spark's own hash partition expression and converts rows into `UnsafeRow`. Each push has a range-local map ID and the exact Spark task attempt ID. Overflow in the 32-bit Celeborn attempt representation fails the producer.
3. Spark's accepted results are folded into one winner vector and one array of reducer totals. Duplicates, gaps, conflicting winners, failed-batch exclusions or a nonempty reducer without file locations fail acceptance. A lone `mapperEnd` acknowledgment is insufficient.
4. For a small native exchange, [InlineArchive](../src/main/scala/org/apache/spark/sql/ha/InlineArchive.scala) copies the encrypted packets into bounded Spark map receipts before handing the direct buffers to Celeborn. Once the committed attempts match, the driver can verify the winning data and write one pack. It sees decrypted IPC during verification. One oversized or incomplete receipt discards the optimization for the entire exchange. [Archive.persist](../src/main/scala/org/apache/spark/sql/ha/Archive.scala) otherwise schedules a distributed job to read committed reducer files and write immutable packs. Both paths check the authenticated map, attempt, reducer, sequence, frame hash, total bytes and completeness. Invalid proofs fail the exchange. Neither path publishes a partial pack.
5. After the selected policy completes, `RunStore.seal` checks ownership and commits the seal and byte/map counters together. The archive record retains a digest of the original locations and the successful pack descriptors. A retained seal includes full locations. A hybrid seal contains both descriptors. Neither path calls the old lifecycle manager.

| Crash boundary | What a successor may do |
| --- | --- |
| Before the seal transaction commits | Allocate a fresh physical generation. Incomplete packs and ambiguous attempts cannot be consumed. |
| After commit, before the driver logs `HA SEALED` | Find the seal by exchange and range. The database decision wins over the missing log line. |
| After sealing while consuming live Celeborn data | Restart the reducer using the selected source. Never switch sources midway through a stream. |
| After some ranges but before a downstream seal | Reuse the accepted ranges and repeat the remaining producer work. |

### Cross-application Celeborn reads

The first driver generates a run-specific Celeborn application identity in the fenced run record. Each Spark application has a new Spark application ID. In `shuffleStorage=celeborn` the private HA lifecycle manager in each application uses the same stored Celeborn namespace and resumes heartbeats before catalog validation. Every physical shuffle ID comes from the fenced run counter through `reserveLayout` or `allocate`. A replacement uses a fresh ID for unsealed work, including after ambiguous commits. A delayed task from an old term can write only to the ID it received. No driver asks a fresh lifecycle manager to reconstruct accepted attempts.

```mermaid
sequenceDiagram
  participant O as Original application
  participant DB as Fenced run store
  participant C as Celeborn master
  participant W as Workers
  participant N as New Spark application
  O->>C: Heartbeat for run U
  O->>W: Write and commit U, shuffle 17
  O->>DB: Persist locations, winner vector and proofs
  Note over O: Driver disappears
  N->>DB: Claim new term and recover U
  N->>C: Resume heartbeat for U
  DB-->>N: Saved reducer locations and attempts for 17
  N->>W: Read complete reducer with saved locations and winners
  W-->>N: Encrypted frames
  N->>N: Authenticate, verify totals and decode
  N->>DB: Allocate a fresh ID for any missing range
```

- [The fork's heartbeater](https://github.com/unikdahal/celeborn/blob/1d79f64de4ca4aa78b6e590f370ba6b5a710f9dc/client/src/main/scala/org/apache/celeborn/client/ApplicationHeartbeater.scala) normally unregisters an application on orderly shutdown. Retained mode forces `spark.celeborn.client.application.unregister.enabled=false`. Cleanup after the last driver exits follows the master's inactivity policy. Database garbage collection only removes archive objects.
- Set `celeborn.master.heartbeat.application.timeout` on the masters. For example, a master value of `1800s` corresponds to `celebornRetentionSeconds=1800` in job properties. A production-profile local drill checks that the declaration exceeds the combined lease, launch and heartbeat deadlines. Distributed Spark rejects retained-only recovery. The declaration is an operator assertion. Measure time from the last successful heartbeat to the first replacement heartbeat, including eviction, pending Pods and controller backoff. Size replication and disk capacity for the corresponding retained data.
- The [read client](../src/main/scala/org/apache/spark/sql/ha/CelebornIO.scala) reconstructs protobuf locations and supplies them with the winning attempts to `readPartition`. Any empty reducer requires a zero receipt. Missing nonempty bytes, a changed winner vector, wrong keys or invalid frame totals fail recovery. Read-time validation does not preflight every remote replica at seal time.
- This path is limited to isolated local tests. The fork has no server-side retention token or credential-transfer handshake. Client authentication is rejected on this path. A master timeout, lost final replica or long manual intervention can exhaust the recovery window. Choose archive mode when this is unacceptable.

### Native and row exchange paths

```mermaid
flowchart TB
  P["Protected hash or single-partition exchange"] --> N{"Comet native producer and supported layout?"}
  N -->|yes| W["Fused CometNativeShuffleWriter"]
  W --> B["Native Arrow IPC block"]
  N -->|no| S["Spark partition expression and UnsafeRows"]
  B --> E["Integrity proof + AES-GCM"]
  S --> E
  E --> C["Celeborn or verified archive"]
  C --> R["Parentless partition reads"]
  R -->|comet-ipc| V["NativeBatchDecoderIterator + expected schema"]
  V --> A["Arrow ColumnarBatch"]
  R -->|spark-row| U["UnsafeRow iterator"]
```

The [bridge](../src/main/scala/org/apache/spark/sql/comet/execution/shuffle/RecoveryBridge.scala) uses the fork's native context, plan-data slices, metrics and task-local input iterator. A Comet-native producer with a serializable schema can use single partition or hash partitioning on supported primitive attributes and decimals. Unsupported partition expressions and producer types use the row path. The pinned layout includes the format even for an empty input. The runner bypasses automatic [Comet manager selection][comet-manager] for protected shuffles because the standard manager excludes Spark I/O encryption. It invokes the native writer with its own encrypted destination. Automatic Comet shuffle replacement is disabled so it cannot preempt HA planning.

The [task callback](../src/main/scala/org/apache/spark/sql/ha/NativeFrames.scala) receives encoded frames from native threads. It serializes a task's packet counter, computes per-reducer evidence and releases each borrowed native buffer exactly once. The native callback hashes the borrowed IPC block and encrypts directly into a pooled Netty buffer. It passes a release callback to the fork's `pushRawData` API. JCE can still allocate internal buffers and the read path materializes decrypted data. There is no JVM row materialization in the native shuffle writer, checkpoint verifier or recovery reader. The decoder validates the expected logical schema and imports Arrow vectors. Spark can still require a row transition at another operator or at the output writer. Block counts are never reported to AQE as row counts.

The standard [archive writer](../src/main/scala/org/apache/spark/sql/ha/Archive.scala) is shared by both formats. It writes a unique key for each successful task attempt and seals the winning paths only. The [S3A backend](s3.md) uses direct object writes and exact-range reads. A missing or short object, wrong length or same-size corruption fails the read. S3A Parquet output uses a separate magic committer.

On a POSIX host with the standard Hadoop local filesystem, [LocalCheckpoint](../src/main/scala/org/apache/spark/sql/ha/LocalCheckpoint.scala) creates payloads and checksum sidecars exclusively and applies the configured Hadoop umask through NIO. This avoids forked permission commands while retaining Hadoop CRC checks and the application digest. Custom filesystem implementations, S3A and HDFS use their own writers. Local disks remain unsuitable for cross-host recovery. Shared POSIX volumes must provide the advertised close and persistence semantics.

## 5. Storage and integrity

```mermaid
flowchart LR
  N["Comet IPC block"] --> M["Header, length and SHA-256"]
  M --> E
  A["Spark UnsafeRows"] --> B["Frame header and sized rows"]
  B --> C["SHA-256 footer"]
  C --> D["Zstandard compression"]
  D --> E["AES-256-GCM envelope"]
  E --> F["Celeborn worker"]
  F -->|archive| G["Verified encrypted pack"]
  F -->|retained| I
  G --> H["Seek reducer byte range"]
  H --> I["Authenticate and decompress"]
  I --> J["Verify frame and reducer evidence"]
  J --> K["Spark rows or native Arrow batches"]
```

A row frame consists of four 32-bit integers (frame size, map ID, sequence, row count), repeated 32-bit row lengths followed by row bytes, then a 32-byte digest over the preceding bytes. The total signed row frame is bounded at 64 MiB. A Comet block including its internal envelope remains bounded at 16 MiB. The row writer compresses the complete signed frame with Zstandard level 1. A native frame carries one sized IPC block. A negative plaintext length in the authenticated envelope marks a block already encoded by Comet and skips outer compression. The encrypted envelope contains its total length, plaintext length and 12-byte nonce, followed by ciphertext and a 16-byte authentication tag.

A 32-byte raw key is mounted separately on each node. The executor receives its path and SHA-256 fingerprint. Key bytes are loaded into a transient field and checked before use. HMAC-SHA-256 derives one AES key per producer application and physical shuffle. A 64-bit task attempt ID plus a checked 32-bit sequence counter makes up the nonce. The authenticated data binds the header and reducer. Never roll back allocation state and then reuse an old run namespace and key.

A reducer's independent evidence is its plaintext byte count, item count (rows or IPC blocks) and two 64-bit additive sums from the first 128 bits of each frame digest. This tolerates different frame delivery orders. The sums detect missing, duplicated or substituted frames relative to the Spark receipts. They are an integrity cross-check. GCM authenticates individual frames. The archive writer checks all frames against the receipts. Readers validate the header and digest before creating an unsafe row and check totals at end of stream. On successful early termination a task completion callback drains its open reducer slice. It does not open unrelated reducers.

The pack index records the first reducer and cumulative ciphertext offsets. Adjacent equal offsets denote an empty reducer. The index must cover exactly the expected reducer interval without holes. The archive reader seeks to the starting offset and limits each read to the selected slice. A premature EOF or a mismatched SHA-256 digest fails. Each slice has its own digest so an executor need not fetch neighboring reducers. Normal map output lives in Celeborn, while archive data lives under `<checkpointRoot>/<run namespace>/<physical shuffle>/<random UUID>.pack`.

## 6. Takeover and repair

```mermaid
flowchart TD
  A["Recover the query"] --> B{"Published pointer?"}
  B -->|"yes"| C["Validate manifest and skip"]
  B -->|"no"| D{"Earlier committed write?"}
  D -->|"yes"| E["Adopt and publish"]
  D -->|"no"| F["Walk plan from output to inputs"]
  F --> G{"Complete sealed exchange?"}
  G -->|"yes"| H["Replace producer with retained leaf"]
  G -->|"no"| I{"Some sealed ranges?"}
  I -->|"yes"| J["Verify actual split assignment"]
  J --> K["Produce missing ranges"]
  I -->|"no"| L["Visit children and run producer"]
  H --> M["Consume reducers"]
  K --> M
  L --> M
  M --> N{"Valid retained data or archive?"}
  N -->|"yes"| O["Continue downstream"]
  N -->|"read error in strict mode"| P["Quarantine exact seal"]
  P -->|"retry-read"| F
  P -->|"allow-replay"| Q["Remove matching generation"]
  Q --> F
```

An archive producer normally reads from Celeborn on the first attempt. Eligible direct archives and the optional encrypted receipt reader can serve those first reads from authenticated map receipts. A retried task or replacement driver reads the archive using the original producer identity for decryption. A live-source error leaves the durable copy intact. In retained mode retries reopen the recorded worker files. The first recognized error on the authoritative read source reaching the driver identifies a physical shuffle in the step's consumed-range map. Under the current owner lock, `invalidate` checks the digest again. This prevents a delayed failure from removing a newer generation.

Hybrid mode keeps both the live and archive descriptors. The original task uses Celeborn unless the encrypted receipt reader is enabled and has the whole exchange. A retried task or a new driver uses the archive. Hybrid, like archive, assigns a distinct authenticated application per term when `spark.celeborn.auth.enabled=true`. New writes cannot use another term's application secret. A replacement can finish an all-hit plan with the master and workers offline. A missing producer range still needs a live manager.

With strict replay, the error records a quarantine row and moves the run to `REPLAY_BLOCKED` in one transaction. The seal stays intact. `retry-read` retains it and permits another driver after the storage problem is fixed. `allow-replay` deletes only that matching seal before resuming. Both consume a term. With `strict=false`, the failed record is removed automatically and normal retry limits apply. Failures that cannot be attributed to a specific consumed generation never authorize deletion. A transient filesystem outage can look like corruption. Diagnose storage first.

If a complete descendant seal is usable, the ancestor's availability does not matter. If that descendant fails and is explicitly invalidated, its original computation can be reconstructed on the next attempt. Other intact branches remain reusable. There is no arbitrary JVM heap restore. Cache contents, broadcast materializations, pending tasks and unsealed work can be recreated.

## 7. Publishing output

[OutputJournal and Storage](../src/main/scala/org/apache/spark/sql/ha/Storage.scala) use a unique private Parquet directory per writer term and the Hadoop file output committer's final `_SUCCESS` marker. On HDFS and shared POSIX the deployment must provide atomic rename and the job uses algorithm 1. [S3A](s3.md) uses multipart upload completion and a validated magic committer marker. [Iceberg appends](iceberg.md#recovering-an-append) and [Arrow manifests](sql.md) have separate publication protocols.

```mermaid
sequenceDiagram
    participant D as Writer term 7
    participant DB as Run store
    participant FS as Shared Parquet
    participant N as Successor term 8
    D->>DB: Record write intent with output path and schema
    D->>FS: Stage and commit task files
    D->>FS: Write _SUCCESS
    Note over D: Driver dies before publication
    N->>DB: Find intent with no output pointer
    N->>FS: Verify expected path and _SUCCESS
    N->>FS: Hash file inventory
    N->>DB: Fenced publication of term 7 path
    DB->>DB: Insert output and finish final run atomically
    DB-->>N: Committed
```

| Durable observations | Decision |
| --- | --- |
| No intent | Start the current writer |
| Intent without `_SUCCESS` | Leave that private directory alone. Start a new writer at its own path. |
| Intent and `_SUCCESS` without pointer | Adopt the newest completed writer with a matching run, step and writer path |
| Published pointer | Validate its stored manifest when loading the step and skip execution |
| Final pointer and lost database reply | A replacement exits successfully without starting Spark. Retrieve the original pointer with `status`. |

A reader follows `HA OUTPUT <step>` or the equivalent `output/<step>` row. Reading all terms by wildcard can duplicate results. The publication guarantee is one pointer per query. Multiple physical writes may exist. The Iceberg append protocol is limited to one WAP table and one immutable decision. Arbitrary catalog mutations, non-idempotent callbacks and driver-side user code are outside this contract. Completing an earlier step makes it visible even if a later step fails. A consumer requiring the entire batch waits for `SUCCEEDED`.

### Metadata index

| Artifact key | Meaning |
| --- | --- |
| `snapshot/<input>` and `schema/<input>` | Metadata fingerprint and reusable Parquet schema |
| `iceberg/<name hash>` and `iceberg-inputs/<step>` | Table pin and digest of the query pin set |
| `roots/<step>` | Original outer protected keys for a strict step |
| `layout/<exchange>` | Map count, range width, reducer count, native format flag, optional split hash |
| `seal/<exchange>/<first map>` | Winners, reducer evidence and either retained locations or an archive index |
| `operation/domain` and `output/arrow` | Server policy identity and ordered encrypted page descriptors |
| `iceberg-target` and `iceberg-publish` | Qualified target, UUID and the irrevocably elected WAP snapshot |
| `write/<step>/<term>` | Admitted writer path and schema |
| `output/<step>` | Published writer path, writer term, schema and manifest digest |

A run UUID is distinct from the operator's ID and the Spark application ID. The write term in an adopted output can be lower than the term in the final successful run record.

## 8. Capacity, security and validation

### Cost model

For `M` maps, `R` reducers and a stable file range of width `W`, an exchange requires `ceil(M / W)` independently schedulable generations. Each generation schedules the producer. Archive and hybrid add a distributed verification job when the exchange exceeds the inline limits. Reducing W lowers potential lost map work but raises scheduler and metadata overhead. W controls the first eligible file exchange only. A non-file exchange can still repeat as a whole.

- Map tasks have a bounded set of row buffers. The default payload budget is 64 MiB per task. Producers target 128 KiB frames regardless of reducer count. On memory pressure the writer flushes the largest of a sample of cold buffers. Individual rows can temporarily require more memory.
- Spark delivers one receipt vector of size `O(R)` per accepted map. The driver folds receipts online and retains `O(W + R)` proof state for that generation. Network transfer and Spark's aggregate result-size accounting can still grow with `W × R`.
- The PostgreSQL prefix index uses `varchar_pattern_ops`. The store tries Zstandard compression for larger artifacts, keeps the shorter representation and checks a digest over the original content. GC retains a run tombstone and the committed result, then prunes intermediate records and older attempts.
- Durable metadata retains all winner IDs, reducer proof arrays, pack paths and offsets. Across many generations this is `O(M + R × generations)` plus paths. A very large descriptor can hit Spark result, broadcast, Jackson or PostgreSQL size limits. Size partitions and ranges before admitting a new workload.
- Archive mode pays a Celeborn push and a durable write in addition to the downstream fetch. A bounded winning receipt replaces the worker verification read only when every packet fits. The archive is compressed before encryption. A recovery read trades source scans, joins and producer tasks for reads of the archived slices. Use `HA CHECKPOINT` records to measure actual bytes and elapsed milliseconds. File pack size is based on plaintext, so compressed sizes will differ.
- Retained mode avoids the entire archive job but stores worker descriptors in the run database. Bound the number of physical generations, worker replicas and split locations per reducer. Check maximum serialized seal sizes with real partition counts.
- Native producers avoid converting each shuffled row. They still need memory for encoded IPC, frame protection and the Celeborn transport. Monitor native memory, spill and peak JVM heap with the intended batch size.

### Latency controls

The pinned Celeborn release wakes slot reservation, endpoint lookup and worker commit processing on RPC completion. Outstanding work is still checked periodically against the original deadline. The driver and executor HA clients default to a 1 ms check for in-flight push acknowledgements. Explicit client settings take precedence. This can increase wakeups under congestion. Worker commit, mapper acknowledgement and proof validation remain mandatory.

The per-exchange inline limit is `spark.ha.inlineArchiveBytes=512k`. Set it to zero to keep all verification on executors. The maximum is 1 MiB. Admission requires one range, at most 64 maps and 128 reducers, and a Spark driver result limit of at least 16 MiB or unlimited. Each task gets an equal share and at most 256 packets. The limit bounds accepted ciphertext only. Budget separately for task serialization, speculative attempts, proof arrays, temporary decryption and concurrent exchanges. The driver must have write access to the checkpoint root. Setting this to zero changes the transport path only. Pack format, term-specific encryption, recovery and the time of publication stay the same.

Worker registration overlaps map startup by default. A pool of 16 threads shares the producer limit. The client registration table serializes the first push with registration on each JVM. Empty tasks resolve locations explicitly before sending their mapper completion. The producer joins the driver RPC before commit or cleanup, including on job failure. Registration and producer timers overlap. Set `spark.ha.overlapRegistration=false` to restore serial registration.

Set `spark.ha.inlineRead=true` to read the first eligible archive or hybrid exchange from its winning receipts after verifying the worker commit and durable seal. This avoids a redundant read and leaves both writes intact. The default is false for worker-backed policies and true for direct archives. An explicit false forces first reads to use Celeborn where available or the durable pack for a fully direct exchange. Neither setting affects retries.

The local snapshot inventory uses the standard Hadoop checksum filter and hashes the same sorted path, length and modification-time entries without asking for block locations or POSIX ownership. This avoids launching a subprocess per file when libhadoop is absent. It rejects symbolic links in the tree. HDFS and S3A keep their connector’s recursive traversal. The engine exports `spark_ha_manifest_seconds_total` and `spark_ha_admission_seconds_total` separately. The inventory timing covers both input and output inventories.

### Direct archive for small native aggregations

Set `spark.ha.directArchive=true` on an **archive** engine to defer Celeborn registration for eligible native exchanges. The default is false. Eligible maps encrypt native IPC directly into bounded receipt arrays. They release each native handle before returning to Comet. A fully captured exchange can run without a Celeborn manager, client or worker reservation for that operation.

[ArchiveSpill](../src/main/scala/org/apache/spark/sql/ha/ArchiveSpill.scala) installs a short-lived endpoint on the existing authenticated Spark RPC service. The first overflowing map presents a random capability scoped to the driver shuffle. A bounded pool opens the term’s manager outside Spark dispatcher threads. The driver selects the destination and application. The executor checks the application and creates its client under the Spark task class loader. No encryption key or storage credential crosses this endpoint. Closing the scope revokes the endpoint. A manager already opened by another exchange of this operation can serve overflow directly. Only the accepted Spark attempt for a map can supply the deferred ciphertext. Enabling this option does not affect hybrid, retained, row or multi-range shuffles.

```mermaid
flowchart TD
  A[Native map task] --> B{Fits map budget?}
  B -->|Yes| C[Return encrypted packets to driver]
  B -->|No| R[Resolve term manager via Spark RPC]
  R --> D[Push buffered prefix and remaining packets to Celeborn]
  C --> E{Any accepted map spilled?}
  D --> E
  E -->|Yes| F[Submit small and empty winners to same generation]
  F --> G[Require exact worker winners and verify distributed packs]
  E -->|No| H[Driver checks all winners and writes one verified pack]
  G --> I[Commit seal under current fence]
  H --> I
  I --> J[Read winning data]
```

A spill never starts a second map job. A registration, handoff or winner mismatch fails the generation. Until the journal accepts the seal, no successor can reuse those packets. For a fully direct exchange there are no worker locations. The durable pack remains authoritative. One exchange in the current recovery scope can also retain the encrypted receipts for the initial read. Spark carries just the selected reducers with each task. The verifier and native reader authenticate directly from the receipt arrays. Each array must contain exactly one encrypted packet. They check the same header, winner, sequence, authenticated plaintext and reducer proof as a storage read. An advertised empty reducer cannot carry any packets. The storage reader reuses ciphertext scratch space up to 256 KiB per cipher and allocates larger packets separately. Decrypted payloads remain independently owned. A new task attempt, stage retry or driver replacement reads the pack from storage. Budget up to the inline cap per scope in addition to the receipt window, plus copies during task serialization. A large fan-out or repeated exchange consumer can increase driver egress. Disable direct archives on those engines.

For an isolated small exchange, `HA DIRECT ... spill=false manager=false` confirms that it avoided startup. A losing speculative task can still open a writer. Inspect `HA DIRECT`, `HA SPILL`, `HA CHECKPOINT` and `HA INLINE_READ` in the driver log. For rollback disable direct archives for new requests. Disable inline packing separately with `spark.ha.inlineArchiveBytes=0`. Finish open requests under their admitted release and settings before replacing the engine.

### Normal-path measurement

[bin/benchmark](../bin/benchmark) runs the [same keyed aggregate](../src/test/scala/org/apache/spark/sql/ha/OverheadBenchmark.scala) in a fresh JVM per mode. Each mode uses Spark 3.5.8, Comet 1.2.0, the pinned Celeborn manager, the same eight Parquet input files, eight shuffle partitions, one million rows and 4,096 keys. It checks every count and sum. The stock plan must contain both `CometNativeScan` and `CometNativeShuffle`. HA plans must produce Comet IPC. Use `bin/benchmark --postgres --concurrent` to repeat after packaging. Run `bin/benchmark --planner-only` for the separate [adaptive planning drill](../src/test/scala/org/apache/spark/sql/ha/PlannerRecoveryIT.scala). It checks Spark's executed plan for skewed reads and dynamic pruning, verifies each sum and then repeats the query under a new owner with zero new maps.

The release gate uses `--postgres --reference reference --rows 1000000 --warmups 5 --repeats 40 --max-overhead-percent 10`. The reference directory contains the original shaded client and the matching master and worker from `3a696bb4`. Each protected mode and ordinary execution with the extension installed must stay within 10% of the same run's original stock mean, median, p95 and maximum. The maximum compares sample maxima, which can vary substantially on shared runners. The report also compares the original build at 1 ms polling and the updated stack without HA at 1 ms polling. The latter isolates the additional cost of recovery more closely. Gains from tuning common code can mask this cost in a comparison against the old stack.

The archive and hybrid modes run twice, once with default worker reads and once with the optional encrypted receipt reader. An additional paired test alternates query order in two sessions of one JVM. Both sessions see the same files under the same table name. The control uses the engine’s normal native shuffle. The protected session binds a fresh request on every trial and must produce and seal native maps. Checks after each pair confirm that no recovery scope escaped and the parent shuffle setting stayed unchanged. This measures two pre-bound sessions and excludes gateway session creation. It supplements the separate-JVM comparison against the original forks.

The [qualification report](qualification.md) contains optimized measurements, method and interpretation. The benchmark times setup, admission, source fingerprinting, query execution, publication and shuffle client shutdown. It excludes JVM startup, input generation, and final client transport. Fresh statements do not reuse results. Each warm retry creates a second ownership term after collect and before publication, verifies the result against the first term, and requires zero new maps. The retry measurement includes history lookup and output comparison. JVM startup, failure detection and rescheduling are separate costs. Never add the transport baseline to these numbers without measuring the combined client path.

The concurrent phase runs an unscoped Comet-native statement alongside two tenants with the same UUID, a hybrid shuffle and descending range order. A forced broadcast query follows. It verifies the ordered keys and distinct sums outside the timed samples. The [SQL delivery guide](sql.md) describes the journal-free path for provisional queries, bounded result production and acknowledged delivery. The expensive query and storage policies require explicit workload qualification.

### Trust boundaries

Deploy one trusted workload domain per service identity, database schema and key set. The process loading the job is privileged to run Spark SQL and set Spark options. Database users can see paths and all metadata. The artifact SHA-256 detects accidental corruption and does not protect against a malicious database administrator. Use a trusted writable primary, TLS with certificate verification, access-controlled deployment configuration, protected storage and isolated Spark/Celeborn network access.

The production profile enables Spark RPC authentication, network encryption and Spark I/O encryption. The frame envelope protects the contents of the custom shuffle and archive. It does not encrypt output Parquet files, Celeborn control messages or all other shuffle paths. Configure the underlying cluster and filesystem for those requirements. Use distinct credentials for Spark authentication, frame encryption and PostgreSQL. Keep the original frame key available for all outstanding runs. Validate executor artifacts separately from the driver classpath.

### Executable evidence

| Invariant | Exercised by |
| --- | --- |
| One owner, immutable request, terminal publication and cancellation | [RunStoreTest](../src/test/scala/org/apache/spark/sql/ha/RunStoreTest.scala) |
| Stale writers, adoption after a crash, duplicate receipts and retry quarantine | [JournalTest](../src/test/scala/org/apache/spark/sql/ha/JournalTest.scala) |
| Frame truncation, duplicate contents and missing reducers | [FramesTest](../src/test/scala/org/apache/spark/sql/ha/FramesTest.scala) |
| Cross-shuffle ciphertext, key changes, slice bounds and pack coverage | [ArchiveTest](../src/test/scala/org/apache/spark/sql/ha/ArchiveTest.scala) |
| Relation binding and volatile expressions | [QueryTest](../src/test/scala/org/apache/spark/sql/ha/QueryTest.scala) |
| Snapshot pinning, table replacement, schema changes and catalog authentication | [IcebergSnapshotsTest](../src/test/scala/org/apache/spark/sql/ha/IcebergSnapshotsTest.scala) and the [Polaris drill](../bin/test-polaris) |
| Pod configuration, executor mounts, term takeover and retry decisions | [KubernetesDriverTest](../src/test/scala/org/apache/spark/sql/ha/KubernetesDriverTest.scala) |
| Concurrent statements, absolute result offsets, principal separation, blocked JDBC calls | [OperationsTest](../src/test/scala/org/apache/spark/sql/ha/OperationsTest.scala) |
| Kyuubi backend replacement, operation replay and Thrift paging | [RecoveringKyuubiTest](../gateways/src/test/scala/org/apache/kyuubi/engine/spark/operation/RecoveringKyuubiTest.scala) |
| Routed ADBC across engine and Flight loss | [Independent gateway, Kyuubi engines and PostgreSQL](../bin/test-routed-adbc) |
| Server replacement and ticket replay | [RecoveryFlightTest](../gateways/src/test/scala/org/apache/spark/sql/ha/RecoveryFlightTest.scala) |
| Driver SIGKILL, Job replacement and selective executor cleanup | [Kubernetes drill](../bin/test-kubernetes) |
| S3A endpoint validation, byte-range integrity and cleanup | [S3StorageTest](../src/test/scala/org/apache/spark/sql/ha/S3StorageTest.scala) against a [loopback S3 service](../bin/test-s3) |
| Real Spark, native Comet, Celeborn, PostgreSQL, process loss and incorrect archive bytes | [Integration suite](../bin/integration-test) and [independent Parquet checker](../src/test/scala/org/apache/spark/sql/ha/CheckOutput.scala) |

The PostgreSQL outage drill stops the private test primary during a running term and waits for a failed monitor request before restarting it. Recovery must commit in that same term. The authenticated hybrid drill runs a SASL-enabled master and worker, verifies distinct term identities, then stops both servers and reads the S3A archives. The integration suite runs on a single machine. It cannot establish a remote cluster's availability, cross-zone network behavior, database failover durability, HDFS authorization or workload-specific throughput. See the [rollout checks](operations.md#rollout-checks).

[comet-files]: https://github.com/unikdahal/datafusion-comet/blob/c0ed423ffd07b9965703b1af94740c71b31dab10/spark/src/main/scala/org/apache/spark/sql/comet/CometNativeScanExec.scala#L214-L238
[comet-part]: https://github.com/unikdahal/datafusion-comet/blob/c0ed423ffd07b9965703b1af94740c71b31dab10/spark/src/main/scala/org/apache/spark/sql/comet/CometExecRDD.scala#L98-L106
[comet-shuffle-part]: https://github.com/unikdahal/datafusion-comet/blob/c0ed423ffd07b9965703b1af94740c71b31dab10/spark/src/main/scala/org/apache/spark/sql/comet/execution/shuffle/CometNativeShuffleInputRDD.scala#L100-L109
[comet-manager]: https://github.com/unikdahal/datafusion-comet/blob/c0ed423ffd07b9965703b1af94740c71b31dab10/spark/src/main/scala/org/apache/spark/sql/comet/execution/shuffle/CometCelebornShuffleManager.scala#L609-L635
