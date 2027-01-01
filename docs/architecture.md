# How a Spark batch survives driver loss

The unit of ownership is a **run**. The unit of publication is a **query**. A single SQL submission has the internal step name `result`. The unit of recovery inside a step is a **sealed range** of map partitions belonging to a shuffle exchange.

For example, consider eight Parquet file partitions, four hash reducers and `rangeMaps=2`. After two ranges seal, a driver failure costs at most the unsealed work in this producer and any unfinished work downstream. A new Spark application reads the first four maps from retained Celeborn files, runs the other four, then feeds all four ranges to the same four logical reducers. Once a downstream exchange seals, its parents can disappear and a replacement can skip the entire joined subtree.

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
  O[("Published results<br/>Parquet, Iceberg or Arrow")]
  B <-->|"observe and claim"| DB
  A -->|"launch Pod"| D
  D <-->|"claim, renew and fenced transactions"| DB
  LM <-->|"register and commit"| C
  F --> E
  E <-->|"push and fetch"| C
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

[DriverShuffle](../src/main/scala/org/apache/spark/sql/ha/Batch.scala) opens one private lifecycle manager for each authenticated run and ownership term. Only this manager suppresses application unregister. Unscoped Spark jobs retain the engine's normal shuffle lifecycle. A sealed exchange can outlive the originating Spark application, executor Pods and lifecycle manager.

| Resource lost | Surviving authority | Work at risk |
| --- | --- | --- |
| Executor | Spark scheduler and committed ranges | Spark can retry tasks. A winner mismatch fails the generation. |
| Driver | Job controller and PostgreSQL | Work since the last seal or successful Parquet commit marker |
| Driver node | Kubernetes Job and database lease clock | Pod scheduling and any remaining lease delay |
| All Celeborn files | PostgreSQL and original input snapshots | No lost worker file can be recovered from journal metadata. Replay needs the original inputs. |
| One committed worker file | Other replicas, other ranges and pinned sources | Exhausted retries can quarantine the affected generation. |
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
| `ha_attempts` | run, term | Launch time, application ID, last driver heartbeat, last progress, end reason and counts of maps sealed and maps reused |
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

The dashed path is the replacement plan when Z is complete. Its executable lineage begins at `RetainedRDD`. The original aggregate still runs over Z, but the join and both scans disappear. If only X is complete, Spark can run Y and the join while reading X from the original workers.

**What constitutes a match**

| Layer | Inputs to the decision | Reason |
| --- | --- | --- |
| Run | Bound properties, execution version, key fingerprint, admitted snapshots and published step paths | Prevent accidental cross-job reuse |
| Exchange | Step, canonical operator tree, expression JSON, output types and nullability, file roots, required schemas, source columns and nested exchange keys | Separate genuinely different producers while surviving fresh planner IDs |
| Layout | Partitioning expression, reducer count, map count, row or IPC format, range width and split digest where applicable | Prevent combinations of overlapping or incompatible physical ranges |
| Generation | Run namespace, producer term, monotonically allocated Celeborn ID, exact Spark/Celeborn winners, worker locations and reducer proofs | Identify the bytes belonging to one accepted generation |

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
  P0 --> R["Fetch two ranges from workers"]
  P1 --> R
  P2 --> S["Launch four source maps in two jobs"]
  P3 --> S
  R --> T["Reducer 0 reads slice 0 of all four generations"]
  S --> T
  T --> U["Same rule for reducers 1 through 3"]
```

Each range is an independent physical shuffle. A reducer consumes the same logical reducer number from every range. Range order is deterministic. Row order inside each partition has the ordinary shuffle ordering constraints. Non-file inputs, composite Comet inputs and `rangeMaps=0` use one physical shuffle. With an empty input the layout has zero starts and the aggregate receives an empty read.

### Overlap and admission limits

[RangePipeline](../src/main/scala/org/apache/spark/sql/ha/RangePipeline.scala) shares a producer semaphore across exchanges in each query and another across the engine. A range holds the permits through registration, map completion and worker commit. The driver then seals the generation in PostgreSQL. At most `rangeConcurrency` range tasks per exchange are in flight. Cancellation drains admitted work before the operation releases its endpoint.

```mermaid
flowchart LR
  P["Pinned file layout"] --> Q["Bounded admission"]
  Q --> A["Produce range A"]
  Q --> B["Produce range B"]
  A --> V["Commit and validate A"]
  B --> W["Commit and validate B"]
  A -->|producer slot freed| C["Produce range C"]
  C --> X["Commit and validate C"]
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
    participant DB as PostgreSQL
    participant L as Lifecycle manager
    participant E as Spark tasks
    participant C as Celeborn workers
    D->>DB: Reserve layout and unique shuffle ID under lease
    par Registration
        D->>L: Resolve partition locations
        L->>C: Reserve files
    and Computation
        D->>E: Run maps for this range
        E->>C: Push encrypted frames
        E->>E: Check Spark authorization and drain all pushes
        E-->>D: Spark accepts one receipt per map
    end
    D->>L: Elect complete vector of accepted attempts locally
    L->>C: Commit files
    C-->>L: Committed locations
    L-->>D: Winners and reducer file groups
    D->>D: Compare winners and validate locations
    D->>DB: Fenced seal and counters
    DB-->>D: Commit acknowledged
    Note over D,DB: Replacement may now adopt this range
```

1. The driver persists the layout before launch. It allocates an ID from a database counter. Worker-backed ranges register even when all maps are empty. Abandoned IDs are never reassigned.
2. Comet-native producers evaluate their partition expressions in DataFusion. On the row path [CelebornIO](../src/main/scala/org/apache/spark/sql/ha/CelebornIO.scala) evaluates Spark's own hash partition expression and converts rows into `UnsafeRow`. Each push has a range-local map ID and the exact Spark task attempt ID. Overflow in the 32-bit Celeborn attempt representation fails the producer.
3. Spark's accepted results are folded into one winner vector and one array of reducer totals. Duplicates, gaps, conflicting winners, failed-batch exclusions or a nonempty reducer without file locations fail acceptance. A lone `mapperEnd` acknowledgment is insufficient. Authenticated tasks drain all pushes before returning a receipt. A failed batch requires a new attempt. After Spark returns all receipts and registration succeeds, the driver calls the local lifecycle manager once per range. Under the mapper lock it replaces a pristine winner vector with a copy of Spark’s choices, including empty maps. It rejects a partial or second election, an existing individual vote, or a closed stage. The regular Celeborn stage commit and file-group verification still run. A lost task result can leave bytes in a worker file. The winning attempt ID filters them during reads, and the frame verifier checks it again. The driver exposes no remote bulk-election RPC. `spark.ha.schedulerWinners.enabled=false` restores per-task mapper completion and still requires exact winner equality before sealing.
4. [RunStore.seal](../src/main/scala/org/apache/spark/sql/ha/RunStore.scala) commits the producer application, shuffle ID, range start, exact winners, reducer proofs and serialized partition locations under the owning term. No payload enters the journal or driver receipts. Data integrity is checked when reading. A seal records a committed location and proof, without promising that a future read will succeed.

| Crash boundary | What a successor may do |
| --- | --- |
| Before the seal transaction commits | Allocate a fresh physical generation. Unsealed files and ambiguous attempts cannot be consumed. |
| After commit, before the driver logs `HA SEALED` | Find the seal by exchange and range. The database decision wins over the missing log line. |
| After sealing while consuming live Celeborn data | Restart the reducer against the same sealed generation. |
| After some ranges but before a downstream seal | Reuse the accepted ranges and repeat the remaining producer work. |

### Cross-application Celeborn reads

The database creates a random namespace such as `ha` followed by 32 hexadecimal digits. The authenticated Celeborn application ID is `rha1_<namespace>_<term>`. Every term has a fresh SASL credential. [RetainedApplication](https://github.com/unikdahal/celeborn/blob/f58c35c504b693f13c0825b9ad2c7fcaa9a10d19/common/src/main/java/org/apache/celeborn/common/protocol/RetainedApplication.java) validates the namespace and bounds the term to 1–100. Ordinary registration cannot claim this prefix.

```mermaid
sequenceDiagram
    participant R as Replacement driver
    participant J as Journal
    participant M as Celeborn master
    participant T as Executor
    participant W as Worker
    R->>J: Claim term 3 and verify operation
    R->>M: Authenticate term 3 and heartbeat
    M->>M: Renew surviving term 1 and 2 timestamps
    M-->>R: Acknowledge term 3
    R->>J: Load layout and seals
    R->>T: Wrapped term 3 credential and producer descriptors
    T->>R: Authenticate executor control RPC with term 3
    T->>W: Authenticate term 3 and open term 1 files
    W->>M: Resolve term 3 secret internally on cache miss
    W-->>T: Committed chunks
    T->>T: Verify term 1 key, winners and proofs
    T->>W: Fetch term 2 files as term 3
    W-->>T: Committed chunks
    T->>T: Verify term 2 key, winners and proofs
```

**Credentials.** Mount a raw 32-byte authority secret at `CELEBORN_RETAINED_KEY_FILE` on trusted drivers and every master. They derive an application password with HMAC-SHA-256 over a domain label and the full application ID. The master rejects ordinary credential registration for these IDs. Worker credential lookup uses the internal master endpoint. Keep internal ports private to the Celeborn services. Enforce network isolation and protect these links in transit. SASL authentication alone does not encrypt all control messages.

The independent 32-byte `HA_KEY_FILE` is mounted on trusted drivers and executors. The driver wraps only the current term password using an application-specific AES wrapping key derived from this payload root. Tasks carry a key reference, fingerprint and wrapped credential. Once the full endpoint matches, a task can use the key reference verified when the client authenticated. This avoids reopening the key file for each map. Cipher and digest state remain task-local. Key files must be immutable for the life of the endpoint. Rotate by mounting a new version for new runs. The old producer password never enters the replacement. Preserve both key versions until all affected runs drain. A credential holder with the authority key can create other terms. Isolate hostile workloads in different services and clusters.

**Permissions.** The master checks the authenticated producer and the newest live heartbeat. Applying an ordinary heartbeat log record for a retained application also updates surviving earlier terms of that run. The same timestamps are included in master snapshots. Earlier terms cannot extend the lease while a newer term is present. A retained client cannot explicitly unregister a generation or application. The worker rejects reopening committed generations for writing. Fetch permits the same term and later terms of the same run. A chunk stream belongs to the SASL principal that opened it, including after a channel reconnect. PostgreSQL remains the authority for all seals and output decisions. A stale process can still have live connections or produce orphan data in its own namespace.

**Expiry under concurrent renewal.** The master captures the producer timestamp when it schedules an expiration. The standalone metadata manager and the Raft state machine compare this timestamp with the current value at deletion. If a replacement renewed the files while cleanup was queued, the stale request leaves the registration intact. Retained slot requests cannot recreate an expired lease or change timestamps using local replica clocks. Upgrade every master before enabling these clients. Mixing versions risks an older replica ignoring the conditional deletion field.

**Retention.** Set `celeborn.master.heartbeat.application.timeout` on every master, for example `1800s`, and declare that same value in seconds as `celebornRetentionSeconds=1800`. The declared timeout is an operator assertion. The client cannot extend the lifetime while there is no driver. Budget for all missed heartbeats, fencing, scheduler queueing, backoff, image pulls, admission and startup. The Kubernetes minimum check includes one 300-second backoff and `podSchedulingSeconds`. Repeated failures may require a longer interval. Expiration and replica loss can force replay. Longer timeouts increase worker occupancy even after success.

**Local fixtures.** The in-process and local-cluster test harnesses can use anonymous Celeborn with the stable run ID. Production requires SASL. The authenticated drills use the actual client, master and worker.

### Native and row exchange paths

```mermaid
flowchart TB
  P["Protected hash or single-partition exchange"] --> N{"Comet native producer and supported layout?"}
  N -->|yes| W["Fused CometNativeShuffleWriter"]
  W --> B["Native Arrow IPC block"]
  N -->|no| S["Spark partition expression and UnsafeRows"]
  B --> E["Integrity proof + AES-GCM"]
  S --> E
  E --> C["Celeborn worker files"]
  C --> R["Parentless partition reads"]
  R -->|comet-ipc| D{"Eligible final aggregate?"}
  D -->|yes| F["Comet ShuffleScan + native hash merge"]
  F --> A
  D -->|no| V["NativeBatchDecoderIterator + expected schema"]
  V --> A["Arrow ColumnarBatch"]
  R -->|spark-row| U["UnsafeRow iterator"]
```

The [bridge](../src/main/scala/org/apache/spark/sql/comet/execution/shuffle/RecoveryBridge.scala) uses the fork's native context, plan-data slices, metrics and task-local input iterator. A Comet-native producer with a serializable schema can use single partition or hash partitioning on supported primitive attributes and decimals. Unsupported partition expressions and producer types use the row path. The pinned layout includes the format even for an empty input. The runner bypasses automatic [Comet manager selection][comet-manager] for protected shuffles because the standard manager excludes Spark I/O encryption. It invokes the native writer with its own encrypted destination. Automatic Comet shuffle replacement is disabled so it cannot preempt HA planning.

The [task callback](../src/main/scala/org/apache/spark/sql/ha/NativeFrames.scala) receives encoded frames from native threads. It serializes a task's packet counter, computes per-reducer evidence and releases each borrowed native buffer exactly once. The native callback hashes the borrowed IPC block and encrypts directly into a pooled Netty buffer. It passes a release callback to the fork's `pushRawData` API. JCE can still allocate internal buffers and the read path materializes decrypted data. There is no JVM row materialization in the native shuffle writer or recovery reader. The decoder validates the expected logical schema and imports Arrow vectors. Spark can still require a row transition at another operator or at the output writer. Block counts are never reported to AQE as row counts.

### Small grouped queries

[RetainedFanout](../src/main/scala/org/apache/spark/sql/ha/RetainedFanout.scala) can reduce the number of writer destinations before the first map runs. AQE usually combines small partitions after the producer has already written them. Each original destination can require a file reservation, an encrypted IPC block per map, a proof and a separate worker stream. Reducing this work early helps short grouped queries.

```mermaid
flowchart TD
  A["Required protection or opted-in ordinary session with AQE coalescing"] --> B{"Direct file scan, partial aggregate, implicit hash exchange and integral final merge?"}
  B -->|no| C["Standard protected exchange and AQE"]
  B -->|yes| D["Estimate destinations from file sizes or pinned Iceberg summary"]
  D -->|ordinary| J["Spark and Comet execute the resized shuffle"]
  D --> E{"Reduced to one destination?"}
  E -->|no| C
  E -->|yes| F["SingleReducerExchange"]
  F --> G["Run every input map and check the exact winners"]
  G --> H["Commit the range seals in PostgreSQL"]
  H --> I["Read authenticated blocks and merge groups"]
  C --> I
```

For Iceberg V2 reads, use only the numeric snapshot on the bound SparkTable. Its summary must report positive file bytes and records, zero delete files and no runtime filters on the scan. Incomplete summaries and unknown sizes keep the original routing. A qualifying Comet scan can supply its lazy task descriptors for early registration. The original scan and native scan must both have empty runtime filters. A pruned retry never asks the native scan to plan partitions.

Ordinary queries may opt into the same writer sizing rule with `spark.sql.ha.ordinary.adaptiveFanout.enabled=true` or the server policy `ordinaryAdaptiveFanout=true` for provisional SQL reads. They retain ordinary Spark/Comet shuffle ownership. Leave this off by default until the workload qualifies. A global `spark.sql.ha.retained.adaptiveFanout.enabled=false` disables the sizing rule in both paths.

For a single destination, [TerminalFingerprint](../src/main/scala/org/apache/spark/sql/ha/TerminalFingerprint.scala) handles unfiltered, unpartitioned Parquet scans and qualifying snapshot-bound Iceberg scans with simple integral grouping, arguments and buffers. It hashes the replay digest with the source schema and options, ordered column positions, nullability, aggregate kinds and modes, buffer positions and hash routing. The binding starts in scan order so exchanging two same-typed columns changes the key. Expressions outside that grammar retain the full canonical tree and expression JSON checks. Neither path caches plans or results across queries. Finish in-flight requests on the release that admitted them.

The estimate budgets eight bytes of intermediate state per compressed input byte. It applies only up to one advisory partition of input and respects an explicit minimum. An explicit initial partition count, an explicit repartition, a join, a sort or a nonmatching plan leaves scheduling to Spark. The reduced partition count participates in the exchange fingerprint and layout. Every original input task remains independently accounted for. With a single destination there is no remaining join, skew or partition grouping choice. The final operator executes the same protected exchange directly and skips the intermediate AQE statistics registration and logical replan.

[RecoveryReducer](../src/main/scala/org/apache/spark/sql/comet/execution/shuffle/RecoveryReducer.scala) uses Comet's support checks and aggregate serializer for compatible grouped integer sums, counts, minima and maxima. Its ShuffleScan reads authenticated IPC from the elected producer and validates the expected schema. It passes final Arrow batches to the output transition. On a sealed single-reducer retry the planner replaces the entire producer with a non-executable `RetainedInput`. It derives the partial aggregate descriptor from a schema-only input and passes it only to the Comet serializer to verify buffer compatibility. The executed plan has no file scan. The map counters record the recovered work. Other pruned producers on takeover may lack the partial aggregate information Comet needs. The ordinary retained decoder and Spark final aggregate remain available in that case. A read error fails the task. There is no fallback after consumption starts.

The size estimate cannot predict cardinality, skew or exceptional compression. Monitor spill, skew and tail latency. For new requests set `spark.sql.ha.retained.adaptiveFanout.enabled=false` to restore the configured shuffle width. Set `spark.comet.shuffle.directRead.enabled=false` to disable direct merges. Drain existing requests under their original settings so replay identity stays stable.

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
  F -->|"original worker file"| I["Authenticate and decompress"]
  I --> J["Verify frame and reducer evidence"]
  J --> K["Spark rows or native Arrow batches"]
```

A row frame consists of four 32-bit integers (frame size, map ID, sequence, row count), repeated 32-bit row lengths followed by row bytes, then a 32-byte digest over the preceding bytes. The total signed row frame is bounded at 64 MiB. A Comet block including its internal envelope remains bounded at 16 MiB. The row writer compresses the complete signed frame with Zstandard level 1. A native frame carries one sized IPC block. A negative plaintext length in the authenticated envelope marks a block already encoded by Comet and skips outer compression. The encrypted envelope contains its total length, plaintext length and 12-byte nonce, followed by ciphertext and a 16-byte authentication tag.

A 32-byte raw key is mounted separately on each node. The executor receives its path and SHA-256 fingerprint. Key bytes are loaded into a transient field and checked before use. HMAC-SHA-256 derives one AES key per producer application and physical shuffle. A 64-bit task attempt ID plus a checked 32-bit sequence counter makes up the nonce. The authenticated data binds the header and reducer. Never roll back allocation state and then reuse an old run namespace and key.

A reducer's independent evidence is its plaintext byte count, item count (rows or IPC blocks) and two 64-bit additive sums from the first 128 bits of each frame digest. This tolerates different frame delivery orders. The sums detect missing, duplicated or substituted frames relative to the Spark receipts. They are an integrity cross-check. GCM authenticates individual frames. Readers validate the header and digest before creating an unsafe row and check totals at end of stream. On successful early termination a task completion callback drains its open reducer slice. It does not open unrelated reducers.

An empty reducer has a zero proof. A nonempty reducer requires at least one location. Each decoder uses the sealed producer ID and shuffle number to derive its key, even when reading with a later credential. A reader verifies the opened reducer through EOF on successful task completion, including short-circuit reads.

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
  M --> N{"Valid retained data?"}
  N -->|"yes"| O["Continue downstream"]
  N -->|"read error in strict mode"| P["Quarantine exact seal"]
  P -->|"retry-read"| F
  P -->|"allow-replay"| Q["Remove matching generation"]
  Q --> F
```

Every task and replacement reads from the sealed worker locations. [CelebornIO](../src/main/scala/org/apache/spark/sql/ha/CelebornIO.scala) passes the original producer key and exact map winner vector to the fork's reader. It never asks the new lifecycle manager to reconstruct old map outputs. Failures marked `HA_LIVE_READ_FAILED[id]` identify a generation. The driver matches the ID against the query's used seals and checks the journal digest under its lease before quarantining.

With strict replay, the error records a quarantine row and moves the run to `REPLAY_BLOCKED` in one transaction. The seal stays intact. `retry-read` retains it and permits another driver after the storage problem is fixed. `allow-replay` deletes only that matching seal before resuming. Both consume a term. With `strict=false`, the failed record is removed automatically and normal retry limits apply. Failures that cannot be attributed to a specific consumed generation never authorize deletion. A transient worker outage can look like corruption. Diagnose storage first.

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
| `seal/<exchange>/<first map>` | Winners, reducer evidence and producer ID and committed locations |
| `operation/domain` and `output/arrow` | Server policy identity and ordered encrypted page descriptors |
| `iceberg-target` and `iceberg-publish` | Qualified target, UUID and the irrevocably elected WAP snapshot |
| `write/<step>/<term>` | Admitted writer path and schema |
| `output/<step>` | Published writer path, writer term, schema and manifest digest |

A run UUID is distinct from the operator's ID and the Spark application ID. The write term in an adopted output can be lower than the term in the final successful run record.

## 8. Capacity, security and validation

### Cost model

For `M` maps, `R` reducers and a stable file range of width `W`, an exchange requires `ceil(M / W)` independently schedulable generations. Each generation schedules the producer. Reducing W lowers potential lost map work but raises scheduler and metadata overhead. W controls the first eligible file exchange only. A non-file exchange can still repeat as a whole.

- Map tasks have a bounded set of row buffers. The default payload budget is 64 MiB per task. Producers target 128 KiB frames regardless of reducer count. On memory pressure the writer flushes the largest of a sample of cold buffers. Individual rows can temporarily require more memory.
- Spark delivers one receipt vector of size `O(R)` per accepted map. The driver folds receipts online and retains `O(W + R)` proof state for that generation. Network transfer and Spark's aggregate result-size accounting can still grow with `W × R`.
- The PostgreSQL prefix index uses `varchar_pattern_ops`. The store tries Zstandard compression for larger artifacts, keeps the shorter representation and checks a digest over the original content. GC retains a run tombstone and the committed result, then prunes intermediate records and older attempts.
- Durable metadata retains all winner IDs, reducer proof arrays, producer IDs and worker descriptors. Across many generations this is `O(M + R × generations)` plus serialized locations. A very large descriptor can hit Spark result, broadcast, Jackson or PostgreSQL size limits. Size partitions and ranges before admitting a new workload.
- Each sealed range incurs one producer job and a metadata decision. There is no extra verification job, object-store write or recovery GET for shuffle data. Worker replication, retries and normal fetches still consume bandwidth.
- Worker capacity depends on the rate of protected queries, bytes per shuffle, replication and retention. Size for interrupted runs, skew, overlapping generations and the cleanup lag after expiry. Measure actual disk and network usage at the worker.
- Native producers avoid converting each shuffled row. They still need memory for encoded IPC, frame protection and the Celeborn transport. Monitor native memory, spill and peak JVM heap with the intended batch size.

### Latency controls

The pinned Celeborn release wakes slot reservation, endpoint lookup and worker commit processing on RPC completion. Outstanding work is still checked periodically against the original deadline. Mapper completion wakes on the final worker acknowledgement. The deadline uses elapsed monotonic time. The driver and executor HA clients default to a 1 ms check for push errors without callbacks and for in-flight backpressure. Explicit client settings take precedence. This can increase wakeups under congestion. Worker commit, mapper acknowledgement and proof validation remain mandatory.

For a required exchange or replacement, the batch driver starts manager initialization before Spark startup. A shared engine overlaps it with session setup and SQL analysis. Up to eight background initializations run per classloader. At capacity the first consumer initializes synchronously. A single FutureTask protects startup against concurrent AQE producers. It joins the initial master heartbeat before exposing the endpoint. The driver uses its own local manager mailbox. Remote executors unwrap the term credential and authenticate both lifecycle RPCs and worker connections. The master and worker control clients share one per-term RPC environment because they use the same service transport and SASL identity. The lifecycle server accepts only its own term. Outbound retained service and executor RPC clients use the existing authenticated response channel. They open no listening port and start no dispatcher loops. The lifecycle server defaults to between three and eight dispatcher threads depending on available processors. Private clients default to two through eight Netty loops per group, bounded by the local processor count within those limits. Explicit settings for `spark.celeborn.data.io.threads`, `spark.celeborn.rpc.io.threads` and module-specific client or server threads take precedence. The engine's unprotected client keeps its own configuration.

The authenticated manager owns mutable shuffle IDs, winner state, a private SASL credential and a heartbeat tied to one run and term. Sharing a manager across those identities would mix credentials and retirement deadlines. A separate outbound I/O pool shares only Netty event loops keyed by module, transport, thread count and chooser. Each factory tracks and closes its channels, including late connections. The pool caches at most twelve configurations per classloader and retires the last reference after 30 idle seconds. Additional configurations use private loops. Set `spark.celeborn.client.io.shareEventLoops.enabled=false` to revert this optimization. A retained manager using an ephemeral port leases a listener exclusively. On stop the server unregisters its SASL secret before returning the listener. Each inbound request must be from a currently registered principal and resolves to the private mailbox for that run and term. A late request from a previous connection cannot reach a succeeding term. At most eight listeners stay idle for up to 30 seconds per classloader. Reuse requires an identical host and Celeborn configuration. Set `spark.celeborn.client.retained.reuseListener.enabled=false` to give each manager its own listener. Private listeners start dispatcher shutdown from the stop callback without joining their own thread. The retained client starts partition-change, release, batch-commit, revival and expired-shuffle scheduling at the first corresponding request. A shutting-down worker with outstanding partition locations also starts the batch-commit scheduler. The application heartbeat remains eager. Teardown cancels timers even when the first request races shutdown.

Executors retain at most eight idle application clients after task cleanup. A one-second sweep removes clients idle for three seconds. Reacquisition and retirement check the same client identity and task pins under the per-application map lock. The driver releases its client on scope closure. Neither action deletes retained worker files.

Worker registration overlaps map startup by default. On a fresh strict single-reducer aggregation with fixed Comet scan partitions and one range, the driver reserves the layout after plan admission and can start registration during final Spark planning. There are at most four such early RPCs per classloader. A saturated client registers on demand. This path excludes dynamic partition pruning, adaptive range widths and retries. The Parquet fast path also excludes filters and bucketed inputs. The driver checks the actual input layout before producing any map and joins the registration before the winner check. The terminal reader submits the map job from its existing SQL thread. Concurrent callers await a single promise and Spark still schedules all mapper tasks. General adaptive exchanges continue to use asynchronous stage submission. Scope cleanup drains unused RPCs. Set `spark.ha.earlyRegistration=false` to defer registration until materialization. The `spark_ha_early_registrations_total` counter reports early submissions.

Worker registration uses the same capacity across operations. A pool of 16 threads shares the producer limit. The client registration table serializes the first push with registration on each JVM. Empty tasks resolve locations explicitly before sending their mapper completion. The producer joins the driver RPC before commit or cleanup, including on job failure. Registration and producer timers overlap. Set `spark.ha.overlapRegistration=false` to restore serial registration.

The local snapshot inventory uses the standard Hadoop checksum filter and hashes the same sorted path, length and modification-time entries without asking for block locations or POSIX ownership. This avoids launching a subprocess per file when libhadoop is absent. It rejects symbolic links in the tree. HDFS and S3A keep their connector’s recursive traversal. The engine exports `spark_ha_manifest_seconds_total` and `spark_ha_admission_seconds_total` separately. The inventory timing covers both input and output inventories.

### Normal-path measurement

[bin/benchmark](../bin/benchmark) executes a keyed aggregate in fresh runs. It validates each output against the expected values, checks the Comet native plan, and measures a second term that reopens the original workers. A paired comparison alternates protected and unprotected sessions within one Spark engine to isolate the cost of HA on the same fork.

The release gate uses `--postgres --reference reference --rows 1000000 --warmups 5 --repeats 40 --max-overhead-percent 10 --max-paired-overhead-percent 10`. In the shared engine the retained median, mean, p95 and maximum must each be less than 10% above the unprotected statistic. The paired check uses full precision before display rounding. It runs alongside the original-stack check. The reference directory contains the original shaded client and the matching master and worker from `3a696bb4`. Retained and ordinary execution with the extension installed must stay within 10% of the same run's original stock mean, median, p95 and maximum. The maximum compares sample maxima, which can vary substantially on shared runners. The report also compares the original build at 1 ms polling and the updated stack without HA at 1 ms polling. The latter isolates the additional cost of recovery more closely. Gains from tuning common code can mask this cost in a comparison against the old stack.

The [qualification report](qualification.md) contains optimized measurements, method and interpretation. The benchmark times setup, admission, source fingerprinting, query execution, publication and shuffle client shutdown. It excludes JVM startup, input generation, and final client transport. Fresh statements do not reuse results. Each warm retry creates a second ownership term after collect and before publication, verifies the result against the first term, and requires zero new maps. The retry measurement includes history lookup and output comparison. JVM startup, failure detection and rescheduling are separate costs. Never add the transport baseline to these numbers without measuring the combined client path.

The concurrent phase runs an unscoped Comet-native statement alongside two tenants with the same UUID, retained shuffles and descending range order. A forced broadcast query follows. It verifies the ordered keys and distinct sums outside the timed samples. The [SQL delivery guide](sql.md) describes the journal-free path for provisional queries, bounded result production and acknowledged delivery. The expensive query and storage policies require explicit workload qualification.

### Trust boundaries

Deploy one trusted workload domain per service identity, database schema and key set. The process loading the job is privileged to run Spark SQL and set Spark options. Database users can see paths and all metadata. The artifact SHA-256 detects accidental corruption and does not protect against a malicious database administrator. Use a trusted writable primary, TLS with certificate verification, access-controlled deployment configuration, protected storage and isolated Spark/Celeborn network access.

The production profile enables Spark RPC authentication, network encryption and Spark I/O encryption. The frame envelope protects the contents of the custom shuffle. It does not encrypt output Parquet files, Celeborn control messages or all other shuffle paths. Configure the underlying cluster and filesystem for those requirements. Use distinct credentials for Spark authentication, frame encryption and PostgreSQL. Keep the original frame key available for all outstanding runs. Validate executor artifacts separately from the driver classpath.

### Executable evidence

| Invariant | Exercised by |
| --- | --- |
| One owner, immutable request, terminal publication and cancellation | [RunStoreTest](../src/test/scala/org/apache/spark/sql/ha/RunStoreTest.scala) |
| Stale writers, adoption after a crash, duplicate receipts and retry quarantine | [JournalTest](../src/test/scala/org/apache/spark/sql/ha/JournalTest.scala) |
| Frame truncation, duplicate contents and missing reducers | [FramesTest](../src/test/scala/org/apache/spark/sql/ha/FramesTest.scala) |
| Cross-shuffle ciphertext, key changes, slice bounds and stream integrity | [FrameCipherTest](../src/test/scala/org/apache/spark/sql/ha/FrameCipherTest.scala) |
| Relation binding and volatile expressions | [QueryTest](../src/test/scala/org/apache/spark/sql/ha/QueryTest.scala) |
| Snapshot pinning, table replacement, schema changes and catalog authentication | [IcebergSnapshotsTest](../src/test/scala/org/apache/spark/sql/ha/IcebergSnapshotsTest.scala) and the [Polaris drill](../bin/test-polaris) |
| Pod configuration, executor mounts, term takeover and retry decisions | [KubernetesDriverTest](../src/test/scala/org/apache/spark/sql/ha/KubernetesDriverTest.scala) |
| Concurrent statements, absolute result offsets, principal separation, blocked JDBC calls | [OperationsTest](../src/test/scala/org/apache/spark/sql/ha/OperationsTest.scala) |
| Kyuubi backend replacement, operation replay and Thrift paging | [RecoveringKyuubiTest](../gateways/src/test/scala/org/apache/kyuubi/engine/spark/operation/RecoveringKyuubiTest.scala) |
| Routed ADBC across engine and Flight loss | [Independent gateway, Kyuubi engines and PostgreSQL](../bin/test-routed-adbc) |
| Server replacement and ticket replay | [RecoveryFlightTest](../gateways/src/test/scala/org/apache/spark/sql/ha/RecoveryFlightTest.scala) |
| Driver SIGKILL, Job replacement and selective executor cleanup | [Kubernetes drill](../bin/test-kubernetes) |
| S3A endpoint validation, byte-range integrity and cleanup | [S3StorageTest](../src/test/scala/org/apache/spark/sql/ha/S3StorageTest.scala) against a [loopback S3 service](../bin/test-s3) |
| Real Spark, native Comet, Celeborn, PostgreSQL, process loss and damaged worker files | [Integration suite](../bin/integration-test) and [independent Parquet checker](../src/test/scala/org/apache/spark/sql/ha/CheckOutput.scala) |

The PostgreSQL outage drill stops the private test primary during a running term and waits for a failed monitor request before restarting it. Recovery must commit in that same term. Authenticated drills retain worker data, kill applications, damage source pages and verify reuse across multiple producer terms. These tests share one host. Qualify remote availability, cross-zone failure, database promotion and production throughput separately. See [rollout checks](operations.md#rollout-checks).

[comet-files]: https://github.com/unikdahal/datafusion-comet/blob/c0ed423ffd07b9965703b1af94740c71b31dab10/spark/src/main/scala/org/apache/spark/sql/comet/CometNativeScanExec.scala#L214-L238
[comet-part]: https://github.com/unikdahal/datafusion-comet/blob/c0ed423ffd07b9965703b1af94740c71b31dab10/spark/src/main/scala/org/apache/spark/sql/comet/CometExecRDD.scala#L98-L106
[comet-shuffle-part]: https://github.com/unikdahal/datafusion-comet/blob/c0ed423ffd07b9965703b1af94740c71b31dab10/spark/src/main/scala/org/apache/spark/sql/comet/execution/shuffle/CometNativeShuffleInputRDD.scala#L100-L109
[comet-manager]: https://github.com/unikdahal/datafusion-comet/blob/c0ed423ffd07b9965703b1af94740c71b31dab10/spark/src/main/scala/org/apache/spark/sql/comet/execution/shuffle/CometCelebornShuffleManager.scala#L609-L635


### First native push

A single-destination native exchange can begin SASL negotiation while Comet scans its first input. The local driver uses the existing early registration call. A remote executor starting a new client uses one of four prefetch slots and binds the explicit Spark task context. When the slots are busy the requesting task runs setup synchronously. The first frame and mapper completion both wait for successful registration. The task drains the setup future on failure and cancellation before its completion listeners can retire the client.

Only the primary push address from the registered partition may be warmed. The attempt creates no batch or mapper acknowledgement and does not select a winner. An I/O failure opening the speculative connection leaves retry and revival to the regular push. The client checks the current location and channel liveness again on that push. Set `spark.ha.overlapPushHandshake=false` on the Spark application to revert to demand connection setup.

Protobuf initialization runs once per Celeborn classloader. An outbound client has no RPC inbox, so it needs no queue metrics cleanup thread. A single-destination reservation or commit submits its asynchronous RPC directly. Requests to multiple workers retain parallel submission and the same completion and retry checks.

### Outbound RPC capacity

Retained client environments with no listening socket share a JVM pool of up to 64 blocking connection workers, 128 queued connects and two separate deadline threads. Each connection still performs SASL. Channels, promises and routing belong to one environment. Shutdown fails that environment’s pending asks and removes its timers. A saturated queue fails the affected outbox immediately. The next request can open a new one. An RPC that expires in the connection queue is skipped when the channel opens. A timeout after dispatch still has an ambiguous outcome.

The shared threads start without inherited tenant thread-local state. They use the Celeborn class loader. An explicit nondefault connect thread count or a JVM without this thread constructor uses private executors. Set `spark.celeborn.client.retained.shareRpcWorkers.enabled=false` on the driver and executors to restore private execution pools. The fork leaves sharing off outside the HA client settings.

### Worker commit and drain

The worker marks a partition closing before draining pending writes. A push reserves its write before the final closed check. A late push drops the reservation and follows Celeborn's split handling. A previously admitted push must be able to enter the writer, so the closer waits outside the monitor used by writes and eviction. Only one closer can perform this sequence for a partition.

After the last accepted write completes, the worker locks the current storage tier, submits the final flush and waits for the last flush completion. The wait uses a monotonic deadline, rechecks the pending count after every wakeup and preserves the first I/O error. A timeout, interrupt, failed flush or failed file close prevents the worker from reporting commit success. The same worker code serves ordinary and retained shuffles. Spark still verifies accepted attempts against the committed file groups before publishing a seal.

When a worker requests a hard split, a background commit can already own some of the files. The final reduce-stage commit excludes those files from its own requests. It therefore joins all outstanding batches before using their locations. Each batch records an exception before releasing its count, even when a later batch succeeds. The last completion wakes the finalizer. A failed batch, interruption or expiry of `celeborn.client.push.stageEnd.timeout` marks the stage lost and completes pending file-group requests with data loss. A late response cannot turn that stage into a successful seal. This deadline bounds the drain after the final worker RPCs, which have their own timeouts.

### Distributed registration for a single destination

For a pre-registered, single-destination native range with scheduler election, the driver can ship the registered primary and its peer information inside Spark's task binary. The executor checks the producer, shuffle ID and mapper count before installing the route. A live route always wins over a copied route, including after a revive. Only an existing authenticated operation can enable this path. The task carries no extra credential. Worker channels still authenticate with the attempt's SASL password, and encryption and winner checks remain mandatory.

The executor creates a private manager RPC environment on its first control operation. A missing location, a split, or a revive still uses the authenticated manager. A complete retained read uses the locations from the journal seal. The registration wait before Spark task submission is visible as `spark_ha_route_wait_seconds_total`, and `spark_ha_task_routes_total` counts submitted routes. The deployment can set `spark.ha.taskRoutes.enabled=false` to restore eager executor control handshakes. The local Spark path has no remote control connection to avoid.
