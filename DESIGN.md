# Spark driver recovery design

## Contract

A driver may disappear without warning. Its successor starts a fresh Spark 3.5.8 application and recovers the latest committed work for the **same run ID**. The submission is a deterministic SQL query, its immutable input identities, an output root and a recovery policy. PostgreSQL serializes ownership and publication. Each finished range has one authoritative generation. A Spark task success alone has no recovery meaning.

Three decisions determine how far a replacement must go back.

1. A published output pointer ends the query. A committed writer directory with an admitted intent and a success marker can be adopted.
2. A complete protected exchange replaces the entire upstream subtree. A partial exchange can reuse complete ranges when the split assignment is unchanged.
3. With no reusable boundary on an input path, Spark recomputes that path. An unreadable seal in strict mode pauses the run for repair or explicit replay approval.

No replacement driver attaches to orphaned executors. It reconstructs Spark's plan and starts new tasks. External side effects, cached RDD state, streaming offsets and unfinished result tasks are outside the protocol.

## Process and data flow

```mermaid
flowchart TB
  Job["Kubernetes Job"] --> P["Driver Pod · one ownership term"]
  P <-->|"claim, renew, verify, publish"| DB[("PostgreSQL writer")]
  P --> Q["Spark SQL planner"]
  Q <-->|"resolve UUID and pinned snapshot"| I["Polaris / Iceberg"]
  Q --> E["Executors · Comet or Spark producer"]
  E -->|"encrypted frames"| C[("Celeborn workers")]
  C -->|"accepted locations + winners"| DB
  C -->|"archive policy only"| V["Executor verification job"]
  V --> A[("Immutable checkpoint packs")]
  V -->|"paths, byte ranges, digests"| DB
  Job --> R["Replacement Pod"]
  DB -->|"seals and admitted inputs"| R
  R --> B["Parentless reducer reads"]
  C -->|"retained policy"| B
  A -->|"archive policy"| B
  B --> O["Downstream operators + Parquet writer"]
  O -->|"publish one pointer under lease"| DB
```

The arrows into PostgreSQL represent decisions submitted by the owning driver. Executors, Celeborn and the catalog have no run-store credentials. The owner token and a monotonically increasing term fence all updates. A Kubernetes Job can temporarily have overlapping Pods during a partition or deletion. Only the current database owner can advance the run.

## Choose the failure boundary

| Situation | `shuffleStorage=celeborn` | `shuffleStorage=archive` |
| --- | --- | --- |
| First execution | One Celeborn push per frame and a metadata seal | Same push plus distributed verification and durable pack writes |
| Driver and all executors die | New lifecycle manager uses the run namespace and saved worker descriptors | Replacement reads independently verified ciphertext from storage |
| All workers lose the data | Repair the worker data or authorize selective replay | Seals remain usable while the packs, key and database survive |
| Long gap before scheduling | Master application timeout can remove files | Storage retention and the operator's cleanup policy determine availability |
| Master unavailable | New live sessions and producers need the service | A fully archived plan can read without a live manager |

Archive is the default. Choose retained mode when the deployment can keep files available for the complete failover interval. A successful heartbeat extends an application's life. It cannot recreate a deleted file. Production admission requires a declared server timeout, and the administrator must verify it on every master. No component in this repository patches the two pinned forks.

## Native execution

[RecoveryBridge](src/main/scala/org/apache/spark/sql/comet/execution/shuffle/RecoveryBridge.scala) constructs the pinned Comet writer's native input context. The DataFusion plan evaluates the producer and partitions the result. [NativeFrames](src/main/scala/org/apache/spark/sql/ha/NativeFrames.scala) receives complete encoded blocks, binds each to its map, sequence and destination, and encrypts it. A replacement verifies the same bytes and uses Comet's native decoder to return columnar batches. The row fallback uses Spark's own partition expressions. The physical format is pinned before the first map. A restart cannot combine incompatible formats.

## State and invariants

```mermaid
sequenceDiagram
  participant A as Driver A
  participant DB as PostgreSQL
  participant C as Celeborn
  participant K as Kubernetes
  participant B as Driver B
  A->>DB: Claim term 1 and allocate shuffle 1
  A->>C: Register, push and commit
  C-->>A: Worker descriptors and map winners
  A->>DB: Seal range 0 with verified metadata
  A->>DB: Allocate shuffle 2
  Note over A,C: Failure before the second seal
  K->>B: Start replacement Pod
  B->>DB: Wait for expiry, then claim term 2
  B->>DB: Read the existing layout and range 0
  B->>DB: Allocate shuffle 3 for the missing range
  B->>C: Produce and commit missing maps
  B->>DB: Seal range 1 under term 2
  A--xDB: Stale term cannot publish
  B->>DB: Publish completed result
```

- **Read identity.** Bind the query text and admitted data. Iceberg pins span the run. Parquet inputs require storage-enforced immutability.
- **Write identity.** Never reuse a physical shuffle ID in a run. A stale driver can consume resources, but its writes cannot replace accepted decisions.
- **Integrity.** Compare manager winners with Spark receipts. Verify frame authentication, checksums and per-reducer totals. Archive reads also verify the saved byte range digest.
- **Progress.** A fenced monitor checks launch, heartbeat, progress and attempt deadlines. Job retry policy and the database attempt budget are independent.
- **Publication.** Each writer term owns a unique directory. Readers use only the committed pointer. Deleting abandoned output is a separate storage operation.

## Implementation and operation

The [architecture guide](docs/architecture.md) traces the planner, task APIs, encryption, metadata and failure windows. See [Kubernetes](docs/kubernetes.md) for orchestration, [Iceberg and Polaris](docs/iceberg.md) for snapshot and credential handling, [S3A](docs/s3.md) for checkpoint storage and [operations](docs/operations.md) for recovery decisions and rollout tests. [Build and verification](README.md#build-the-pinned-forks) uses the exact fork commits and a real process failure harness.
