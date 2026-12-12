# How a Spark batch survives driver loss

The unit of ownership is a **run**. The unit of publication is a named **step**. The unit of recovery inside a step is a **sealed range** of map partitions belonging to a shuffle exchange.

For example, consider eight Parquet file partitions, four hash reducers and `rangeMaps=2`. After two ranges seal, a driver failure costs at most the unsealed work in this producer and any unfinished work downstream. A new Spark application reads the first four maps from shared storage, runs the other four, then feeds all four ranges to the same four logical reducers. Once a downstream exchange seals, its parents can disappear and a replacement can skip the entire joined subtree.

This guide describes the runnable branch. [The original design](../DESIGN.md) also covers a possible future Celeborn master protocol. [Operations](operations.md) covers installation, diagnosis, restore and cleanup. [Open the interactive recovery example](recovery.html) locally to change the failure point.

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
  subgraph control["Independent supervisor hosts"]
    A["Supervisor A<br/>active term 7"]
    B["Supervisor B<br/>waiting"]
  end
  DB[("PostgreSQL primary<br/>run, attempts, seals, outputs")]
  subgraph compute["Replaceable Spark application"]
    D["Driver JVM<br/>Spark SQL, AQE, HA extension"]
    LM["Celeborn LifecycleManager<br/>created on first push"]
    E["Executor JVMs<br/>Comet native operators and HA tasks"]
    D --- LM
    D -->|"schedule"| E
  end
  C["Celeborn master and workers<br/>live encrypted shuffle"]
  F[("Immutable inputs<br/>Parquet snapshots")]
  R[("Shared recovery storage<br/>encrypted checkpoint packs")]
  O[("Shared output storage<br/>Parquet by writer term")]
  A <-->|"claim and renew"| DB
  B <-->|"observe and claim"| DB
  A -->|"launch and monitor"| D
  D <-->|"pulse and fenced transactions"| DB
  LM <-->|"register and commit"| C
  F --> E
  E <-->|"push and fetch"| C
  E <-->|"checkpoint and recover"| R
  E -->|"stage output"| O
```

The active [supervisor](../src/main/scala/org/apache/spark/sql/ha/Supervisor.scala) is a separate JVM from the Spark driver. Install identical releases on two hosts with the same job properties and run ID. Each supervisor runs one job. The standby polls the same authoritative database. The job file is deployed to both hosts. PostgreSQL stores the request digest and decisions. It cannot reconstruct a missing job file.

[DriverShuffle](../src/main/scala/org/apache/spark/sql/ha/Batch.scala) creates a Celeborn writer session lazily under `<random run namespace>t<term>`. The attempt owns its live files. Once a range seals, the durable read path needs only the SQL record, its encrypted files and the matching key. A replacement with a complete hit does not start this writer session. New maps, unprotected exchanges and new Spark applications still need their normal services.

| Resource lost | Surviving authority | Work at risk |
| --- | --- | --- |
| Executor | Spark scheduler and committed ranges | Spark can retry tasks. A winner mismatch fails the generation. |
| Driver | Supervisor and PostgreSQL | Work since the last seal or successful Parquet commit marker |
| Supervisor host | Standby and database lease clock | Startup waits for the old lease to expire unless the attempt was released |
| All Celeborn files | Sealed checkpoint packs | New shuffles need Celeborn. Committed archive reads can run without it. |
| A checkpoint file | Other sealed ranges, upstream seals and pinned sources | The affected generation may require replay |
| PostgreSQL quorum or primary | Database failover policy | No new publication or claims without the authority |
| Shared output or snapshot | Storage replication and backups | SQL metadata cannot restore missing source bytes or a published result |

A permanently lost encryption key, missing snapshot and damaged last copy can make recovery impossible. PostgreSQL and shared storage must have durability and failover policies that preserve acknowledged writes. Restoring an old database snapshot into a live deployment can resurrect a stale term. Stop writers and reconcile outputs before such a restore.

## 2. Ownership, detection and fencing

[RunStore](../src/main/scala/org/apache/spark/sql/ha/RunStore.scala) locks one run row with `SELECT ... FOR UPDATE`. All participants must use the writable primary. PostgreSQL supplies wall time via `clock_timestamp()` after acquiring the lock. Each claim increments the term and generates a random owner token. The driver receives the token through its environment. Executors receive neither a PostgreSQL connection nor the token through the task payload.

```mermaid
stateDiagram-v2
    [*] --> READY: admit immutable request
    READY --> RUNNING: claim next term
    RUNNING --> RUNNING: lease expiry and new claim
    RUNNING --> READY: exit or watchdog revocation
    RUNNING --> REPLAY_BLOCKED: strict archive read failure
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
| `ha_runs` | `run_id` | Request digest, state, term, token, lease deadline, stable random namespace and next physical shuffle ID |
| `ha_attempts` | run, term | Launch time, application ID, last driver heartbeat, last progress, end reason and counts of maps sealed, maps reused and bytes checkpointed |
| `ha_artifacts` | run, item | Payload and SHA-256. An existing item accepts an identical value. Conflicting values fail. |
| `ha_quarantine` | run | One blocked range key and the exact digest needed for operator-authorized invalidation |

`DriverHealth` schedules a daemon independent of Spark tasks. It reports when the context and DAG event thread are alive. Job starts, successful task completions and stage completions advance the progress clock. Only the supervisor can extend ownership. It checks launch, heartbeat, progress and overall deadlines every quarter lease. Revocation commits before the kill signal. A driver whose own database communication fails for a lease attempts to cancel Spark work. A stalled listener or a legitimate long-running task can trigger the progress timeout. Tune these bounds against the workload.

```mermaid
sequenceDiagram
    participant Old as Driver 7
    participant A as Supervisor A
    participant DB as PostgreSQL
    participant B as Supervisor B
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

For a host failure, the time to useful work is approximately remaining lease + standby poll delay + JVM startup + executor allocation + metadata validation + first archive read. A surviving supervisor can observe process exit immediately. Actual recovery time depends on the deployment.

## 3. Admission and Spark planning

[Batch](../src/main/scala/org/apache/spark/sql/ha/Batch.scala) hashes the sorted UTF-8 job properties, protocol and engine versions, frame-key fingerprint and [distribution identity](../src/main/scala/org/apache/spark/sql/ha/Distribution.scala). The latter includes the JDK runtime version and ordered driver jar names and SHA-256 hashes. Jobs under the same run ID must match this binding. Worker binaries, deployment-specific Spark settings, Hadoop configuration and cluster policies must be kept consistent by deployment automation.

The runner accepts deterministic named SELECT steps over Parquet snapshots, earlier steps and `range`. It parses the whole SQL text and then uses Spark's query parser. It rejects unregistered relations, expression subqueries, volatile expressions it recognizes and other table functions. This is a trusted job interface. Arbitrary SQL from an untrusted tenant is unsafe. File enumeration stores a hash over sorted entry digests of path, size and modification time. The admitted schema avoids footer inference during replay. This inventory detects ordinary drift. It cannot establish content identity when bytes change under identical metadata. Use storage-enforced snapshots.

[HAExtensions and Protect](../src/main/scala/org/apache/spark/sql/ha/ProtectedExchange.scala) run in query-stage preparation and before columnar transitions. They replace eligible Spark hash and single-partition exchanges. The runner pins the inspected query execution by passing its internal-row RDD to the Parquet writer. A writer that independently planned the query could otherwise change the protected boundaries.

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
| Layout | Partitioning expression, reducer count, map count, range width and split digest where applicable | Prevent combinations of overlapping or incompatible physical ranges |
| Generation | Run namespace, producer term, monotonically allocated Celeborn ID, exact Spark/Celeborn winners, location digest, reducer proofs and archive offsets | Identify the bytes belonging to one accepted generation |

Spark plan numbers and JVM expression UUIDs are removed. The rule substitutes a child exchange's own key when hashing its parent. This works whether the child is still a Spark exchange, a protected exchange or a materialized AQE stage. A placeholder preserves the logical link AQE needs to build a stage. The retained RDD has no parents. Its partition specs support contiguous whole reducers, including coalesced reads. Adaptive local shuffle reads, skew splitting, speculative tasks and dynamic partition pruning are disabled. Other partition specs fail explicitly.

`strict=true` compares the ordered outermost protected keys to the previous attempt. With `requireProtection=rollup`, every initial leaf path of `rollup` must pass through a protected exchange. This catches branches with only scans or broadcast inputs outside a protected path. It does not guarantee that every intermediate operator is protected. A change in adaptive planning can still reduce reuse. This is a version-specific planner integration. Before changing Spark, Comet, compiler flags, SQL semantics or the canonicalization rules, rerun the failure suite and use new run IDs.

### File splits and partial progress

The Spark partition ID is global within the input RDD. For a range beginning at `first`, Celeborn receives dense map IDs `partitionId - first`. The last range may be shorter. The ordered manifest for Spark `FilePartition` includes the URL-encoded path, offset, length, size, modification time and partition values. For Comet 1.2.0, the runner hashes the native scan's [per-partition file payload][comet-files] and paths carried by [CometExecPartition][comet-part]. Splitting requires one scan payload with no upstream input partitions. A mismatched layout stops partial recovery before issuing new maps.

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
    D->>V: Parallel checkpoint job
    C-->>V: Committed encrypted bytes
    V->>V: Decrypt, verify and check completeness
    V->>FS: Stream original ciphertext to unique files
    V-->>D: Successful pack paths and offsets
    D->>DB: One fenced insert of seal and counters
    DB-->>D: Commit acknowledged
    Note over D,DB: Range is now recoverable
```

1. The driver persists the layout before launch. It allocates an ID from a database counter and registers even a range whose maps might all be empty. Abandoned IDs are never reassigned.
2. [CelebornIO](../src/main/scala/org/apache/spark/sql/ha/CelebornIO.scala) evaluates Spark's own hash partition expression and converts rows into `UnsafeRow`. Each push has a range-local map ID and the exact Spark task attempt ID. Overflow in the 32-bit Celeborn attempt representation fails the producer.
3. Spark's accepted results are folded into one winner vector and one array of reducer totals. Duplicates, gaps, conflicting winners, failed-batch exclusions or a nonempty reducer without file locations fail acceptance. A lone `mapperEnd` acknowledgment is insufficient.
4. [Archive.persist](../src/main/scala/org/apache/spark/sql/ha/Archive.scala) schedules a separate distributed job. Each task reads committed reducer files, validates the bytes and writes one immutable pack with a unique task-attempt suffix. Pack boundaries follow estimated plaintext bytes or 128 reducers. A single reducer can exceed the target. The driver receives paths and offsets, never row payloads.
5. Once every pack is closed and its file length matches, `RunStore.seal` checks ownership and commits the seal and byte/map counters together. The database record retains a digest of the original Celeborn locations. Live locations remain in the producing JVM. A restart does not deserialize those locations or call the old lifecycle manager.

| Crash boundary | What a successor may do |
| --- | --- |
| Before the seal transaction commits | Allocate a fresh physical generation. Incomplete packs and ambiguous attempts cannot be consumed. |
| After commit, before the driver logs `HA SEALED` | Find the seal by exchange and range. The database decision wins over the missing log line. |
| After sealing while consuming live Celeborn data | Reread an entire reducer from the archive in a new task attempt or new driver. Never switch sources midway through a row iterator. |
| After some ranges but before a downstream seal | Reuse the accepted ranges and repeat the remaining producer work. |

## 5. Storage and integrity

```mermaid
flowchart LR
  A["Spark UnsafeRows"] --> B["Frame header and sized rows"]
  B --> C["SHA-256 footer"]
  C --> D["Zstandard compression"]
  D --> E["AES-256-GCM envelope"]
  E --> F["Celeborn worker"]
  F --> G["Verified encrypted pack"]
  G --> H["Seek reducer byte range"]
  H --> I["Authenticate and decompress"]
  I --> J["Verify frame and reducer evidence"]
  J --> K["Spark consumer"]
```

The plaintext frame consists of four 32-bit integers (frame size, map ID, sequence, row count), repeated 32-bit row lengths followed by row bytes, then a 32-byte digest over the preceding bytes. The total plaintext size is bounded at 16 MiB. The writer compresses the complete signed frame with Zstandard level 1. The encrypted envelope contains its total length, plaintext length and 12-byte nonce, followed by ciphertext and a 16-byte authentication tag.

A 32-byte raw key is mounted separately on each node. The executor receives its path and SHA-256 fingerprint. Key bytes are loaded into a transient field and checked before use. HMAC-SHA-256 derives one AES key per producer application and physical shuffle. A 64-bit task attempt ID plus a checked 32-bit sequence counter makes up the nonce. The authenticated data binds the header and reducer. Never roll back allocation state and then reuse an old run namespace and key.

A reducer's independent evidence is its plaintext byte count, row count and two 64-bit additive sums from the first 128 bits of each frame digest. This tolerates different frame delivery orders. The sums detect missing, duplicated or substituted frames relative to the Spark receipts. They are an integrity cross-check. GCM authenticates individual frames. The archive writer checks all frames against the receipts. Readers validate the header and digest before creating an unsafe row and check totals at end of stream. On successful early termination a task completion callback drains its open reducer slice. It does not open unrelated reducers.

The pack index records the first reducer and cumulative ciphertext offsets. Adjacent equal offsets denote an empty reducer. The index must cover exactly the expected reducer interval without holes. The archive reader seeks to the starting offset and limits each read to the selected slice. A premature EOF fails. Normal map output lives in Celeborn, while archive data lives under `<checkpointRoot>/<run namespace>/<physical shuffle>/<first reducer>-<checkpoint task ID>.pack`.

## 6. Takeover and repair

```mermaid
flowchart TD
  A["Rebuild the named step"] --> B{"Published pointer?"}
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
  M --> N{"Valid archive?"}
  N -->|"yes"| O["Continue downstream"]
  N -->|"read error in strict mode"| P["Quarantine exact seal"]
  P -->|"retry-read"| F
  P -->|"allow-replay"| Q["Remove matching generation"]
  Q --> F
```

The producing attempt initially reads from Celeborn. A retried task or replacement driver reads the archive using the original producer identity for decryption. A live-source error leaves the durable copy intact. The first recognized archive read error reaching the driver identifies a physical shuffle in the step's consumed-range map. Under the current owner lock, `invalidate` checks the digest again. This prevents a delayed failure from removing a newer generation.

With strict replay, the error records a quarantine row and moves the run to `REPLAY_BLOCKED` in one transaction. The seal stays intact. `retry-read` retains it and permits another driver after the storage problem is fixed. `allow-replay` deletes only that matching seal before resuming. Both consume a term. With `strict=false`, the failed record is removed automatically and normal retry limits apply. Failures that cannot be attributed to a specific consumed archive never authorize deletion. A transient filesystem outage can look like corruption. Diagnose storage first.

If a complete descendant seal is usable, the ancestor's availability does not matter. If that descendant fails and is explicitly invalidated, its original computation can be reconstructed on the next attempt. Other intact branches remain reusable. There is no arbitrary JVM heap restore. Cache contents, broadcast materializations, pending tasks and unsealed work can be recreated.

## 7. Publishing output

[OutputJournal and Storage](../src/main/scala/org/apache/spark/sql/ha/Storage.scala) use a unique private Parquet directory per writer term and the Hadoop file output committer's final `_SUCCESS` marker. The deployment must provide the expected HDFS or shared POSIX visibility and rename behavior. The job forces committer algorithm 1 and successful job markers.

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
| Final pointer and lost database reply | The run is already successful. A duplicate submission returns the original pointer. |

A reader follows `HA OUTPUT <step>` or the equivalent `output/<step>` row. Reading all terms by wildcard can duplicate results. The publication guarantee is one pointer per named step. Multiple physical writes may exist. Arbitrary catalog mutations, non-idempotent callbacks, driver-side user code and exactly-once external sinks are outside this contract. Completing an earlier step makes it visible even if a later step fails. A consumer requiring the entire batch waits for `SUCCEEDED`.

### Metadata index

| Artifact key | Meaning |
| --- | --- |
| `snapshot/<input>` and `schema/<input>` | Metadata fingerprint and reusable Parquet schema |
| `roots/<step>` | Original outer protected keys for a strict step |
| `layout/<exchange>` | Map count, range width, reducer count, optional split hash |
| `seal/<exchange>/<first map>` | Winners, reducer evidence, producer application, locations digest and checkpoint pack index |
| `write/<step>/<term>` | Admitted writer path and schema |
| `output/<step>` | Published writer path, writer term, schema and manifest digest |

A run UUID is distinct from the operator's ID and the Spark application ID. The write term in an adopted output can be lower than the term in the final successful run record.

## 8. Capacity, security and validation

### Cost model

For `M` maps, `R` reducers and a stable file range of width `W`, an exchange requires `ceil(M / W)` sequential generations. Each generation schedules the producer and an archive verification job. Reducing W lowers potential lost map work but raises scheduler and metadata overhead. W controls the first eligible file exchange only. A non-file exchange can still repeat as a whole.

- Map tasks have a bounded set of row buffers. A task can keep up to 4,096 active reducers. Its target frame size is the smaller of 128 KiB and a 16 MiB budget divided by the number of active slots. Individual rows can temporarily require more memory.
- Spark delivers one receipt vector of size `O(R)` per accepted map. The driver folds receipts online and retains `O(W + R)` proof state for that generation. Network transfer and Spark's aggregate result-size accounting can still grow with `W × R`.
- Durable metadata retains all winner IDs, reducer proof arrays, pack paths and offsets. Across many generations this is `O(M + R × generations)` plus paths. A very large descriptor can hit Spark result, broadcast, Jackson or PostgreSQL size limits. Size partitions and ranges before admitting a new workload.
- The normal path pays a Celeborn push, a verification read and a durable write in addition to the downstream fetch. The archive is compressed before encryption. A recovery read trades source scans, joins and producer tasks for reads of the archived slices. Use `HA CHECKPOINT` records to measure actual bytes and elapsed milliseconds. File pack size is based on plaintext, so compressed sizes will differ.
- The Comet 1.2.0 plugin and native execution remain enabled. Protected boundaries convert to Spark rows. Comet native shuffle is disabled explicitly. [Comet's manager][comet-manager] still handles ordinary shuffle registration. Native frame reuse, server-side Celeborn retention and transparent takeover of a running application would each require a different integration.

### Trust boundaries

Deploy one trusted workload domain per service identity, database schema and key set. The process loading the job is privileged to run Spark SQL and set Spark options. Database users can see paths and all metadata. The artifact SHA-256 detects accidental corruption and does not protect against a malicious database administrator. Use a trusted writable primary, TLS with certificate verification, access-controlled deployment configuration, protected storage and isolated Spark/Celeborn network access.

The production profile enables Spark RPC authentication, network encryption and Spark I/O encryption. The frame envelope protects the contents of the custom shuffle and archive. It does not encrypt output Parquet files, Celeborn control messages or all other shuffle paths. Configure the underlying cluster and filesystem for those requirements. Use distinct credentials for Spark authentication, frame encryption and PostgreSQL. Keep the original frame key available for all outstanding runs. Validate executor artifacts separately from the supervisor classpath.

### Executable evidence

| Invariant | Exercised by |
| --- | --- |
| One owner, immutable request, terminal publication and cancellation | [RunStoreTest](../src/test/scala/org/apache/spark/sql/ha/RunStoreTest.scala) |
| Stale writers, adoption after a crash, duplicate receipts and retry quarantine | [JournalTest](../src/test/scala/org/apache/spark/sql/ha/JournalTest.scala) |
| Frame truncation, duplicate contents and missing reducers | [FramesTest](../src/test/scala/org/apache/spark/sql/ha/FramesTest.scala) |
| Cross-shuffle ciphertext, key changes, slice bounds and pack coverage | [ArchiveTest](../src/test/scala/org/apache/spark/sql/ha/ArchiveTest.scala) |
| Relation binding and volatile expressions | [QueryTest](../src/test/scala/org/apache/spark/sql/ha/QueryTest.scala) |
| Real Spark, native Comet, Celeborn, PostgreSQL, process loss and incorrect archive bytes | [Integration suite](../bin/integration-test) and [independent Parquet checker](../src/test/scala/org/apache/spark/sql/ha/CheckOutput.scala) |

The integration suite runs on a single machine. It cannot establish a remote cluster's availability, cross-zone network behavior, database failover durability, HDFS authorization or workload-specific throughput. See the [rollout checks](operations.md#rollout-checks).

[comet-files]: https://github.com/apache/datafusion-comet/blob/ab46419fcc99bcd34aa4d89f7b545d5d51694a88/spark/src/main/scala/org/apache/spark/sql/comet/CometNativeScanExec.scala#L214-L238
[comet-part]: https://github.com/apache/datafusion-comet/blob/ab46419fcc99bcd34aa4d89f7b545d5d51694a88/spark/src/main/scala/org/apache/spark/sql/comet/CometExecRDD.scala#L98-L106
[comet-manager]: https://github.com/apache/datafusion-comet/blob/ab46419fcc99bcd34aa4d89f7b545d5d51694a88/spark/src/main/scala/org/apache/spark/sql/comet/execution/shuffle/CometCelebornShuffleManager.scala#L609-L635
