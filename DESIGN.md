# Spark driver recovery design

## Contract

A driver may disappear without warning. Its successor starts a fresh Spark 3.5.8 application and recovers the latest committed work for the **same run ID**. The submission is a deterministic SQL query, its immutable input identities, a result destination and a recovery policy. PostgreSQL serializes ownership and publication. Each finished range has one authoritative generation. A Spark task success alone has no recovery meaning.

Three decisions determine how far a replacement must go back.

1. A published Parquet pointer, Arrow manifest or Iceberg snapshot ends the query. A committed writer directory with an admitted intent and a success marker can be adopted.
2. A complete protected exchange replaces the entire upstream subtree. A partial exchange can reuse complete ranges when the split assignment is unchanged.
3. With no reusable boundary on an input path, Spark recomputes that path. An unreadable seal in strict mode pauses the run for repair or explicit replay approval.

No replacement driver attaches to orphaned executors. It reconstructs Spark's plan and starts new tasks. Arbitrary external side effects, cached RDD state, streaming offsets and unfinished result tasks are outside the protocol.

## Process and data flow

```mermaid
flowchart TB
  Job["Kubernetes Job"] --> P["Driver Pod · one ownership term"]
  P <-->|"claim, renew, verify, publish"| DB[("PostgreSQL writer")]
  P --> Q["Spark SQL planner"]
  Q <-->|"resolve UUID and pinned snapshot"| I["Polaris / Iceberg"]
  Q --> E["Executors · Comet or Spark producer"]
  E -->|"encrypted frames"| C[("Celeborn workers")]
  C -->|"accepted locations + winners"| P
  Job --> R["Replacement Pod"]
  DB -->|"seals and admitted inputs"| R
  R --> B["Parentless reducer reads"]
  C -->|"read original files"| B
  B --> O["Downstream operators + result writer"]
  O -->|"publish one pointer under lease"| DB
```

The arrows into PostgreSQL represent decisions submitted by the owning driver. Executors, Celeborn and the catalog have no run-store credentials. The owner token and a monotonically increasing term fence all updates. A Kubernetes Job can temporarily have overlapping Pods during a partition or deletion. Only the current database owner can advance the run.

## Failure boundary

| Event | Replacement behavior |
| --- | --- |
| A driver and all its executors die | The new term authenticates to Celeborn, renews the run and fetches worker files named in accepted seals. |
| Two producers finish different ranges | Each seal names its exact producer. The next term can combine them after checking the layout and map winners. |
| A producer keeps running after losing the lease | PostgreSQL fences publication. Once the master sees a newer term it rejects old producer heartbeats and requests for new slots. Old clients cannot unregister retained files. |
| A worker loses every replica of a range | Strict mode pauses on a recognized read failure. Repair and retry, or authorize selective recomputation against the original pinned input. |
| No active driver can reach the master | Heartbeats stop. If the master expires the run, its worker data can disappear. A replacement needs the service even on a full hit. |

The [pinned fork](README.md#build-the-pinned-forks) keeps credentials specific to each owner term. PostgreSQL grants ownership and the trusted driver derives credentials for that term. A successful heartbeat extends the lifetime of earlier producers that still exist. It cannot recreate expired files.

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
- **Integrity.** Compare manager winners with Spark receipts. Verify frame authentication, checksums and per-reducer totals.
- **Progress.** A fenced monitor checks launch, heartbeat, progress and attempt deadlines. Job retry policy and the database attempt budget are independent.
- **Publication.** A Parquet writer owns a private term directory. Interactive reads publish an ordered Arrow manifest. Iceberg uses an elected staged append and commits the current snapshot and a run tag together. Readers follow the durable decision.

## Query ownership

The [SQL execution extension](docs/sql.md) installs planning rules once per engine. Each operation creates an isolated Spark session, an opaque execution scope, a cancellable job group and a leased namespace. A Spark task sees only the metadata needed for its own generation. Query-scoped state is removed when the consumer finishes.

```mermaid
flowchart LR
  B["Batch Job"] --> Q["Admit SQL and bind inputs"]
  D["Routed Flight server"] -->|"ExecuteStatement, stable UUID"| K["Kyuubi operation"]
  K --> Q
  F["Flight SQL statement"] --> H{"Explicit handle or durability policy?"}
  H -->|"Yes or uncertain cost"| Q
  H -->|"Eligible provisional read"| S["Bounded one-pass delivery"]
  S --> U["Restart from zero on loss"]
  Q --> P["Plan in a query scope"]
  P --> R["Rehydrate seals or run missing ranges"]
  R --> C{"Result contract"}
  C --> A["Immutable Arrow packs and ACK cursor"]
  C --> I["Elected Iceberg WAP snapshot"]
  C --> O["Private Parquet directory"]
  A --> D[("Fenced result manifest")]
  I --> D
  O --> D
```

## Qualification boundaries

See [release evidence](docs/qualification.md) for the tested topology and the remaining deployment gates.

| Path | Evidence | Remaining operational boundary |
| --- | --- | --- |
| Job and lease | Real driver SIGKILL under Kubernetes, orphan cleanup, process freeze, primary restart during renewal | The kind lab shares one host. Qualify node loss and managed database promotion separately. |
| SQL and shuffle | Native range reuse, join subtree elision, simultaneous tenants, forced broadcast, range order, skewed Spark AQE reads and dynamic partition pruning | A task or generation that has no seal can run again. Unsupported exchanges remain ordinary Spark work. The size threshold is a heuristic. |
| PostgreSQL and S3A | Replay quarantine, Arrow range integrity, Parquet magic commit adoption | PostgreSQL must preserve acknowledged writes. The S3 service in CI runs on loopback. |
| Authenticated Celeborn | Native recovery across SASL identities, including a mixed-producer read after two failures | Retention ends on master expiry or loss of worker replicas. A database fence does not terminate existing network connections. |
| Comet transport | Borrowed IPC input, direct encrypted output, fork buffer release callbacks and native schema validation | AES-GCM creates separate ciphertext. JVM cryptography and read-side decoding can still copy bytes. |
| Iceberg | Catalog snapshot pin, historical schema, read tags and staged append reconciliation with a concurrent writer on Polaris | Preserve the staged snapshot and commit tag. One WAP append is supported. Other external mutations need their own idempotency protocol. |
| SQL gateways | Replacement Kyuubi backend with Thrift results, replacement Flight server with authenticated tickets | The server stores encrypted SQL and whole-page acknowledgements. The caller must retain its UUID, commit consumption and reconnect to a compatible engine. Untrusted principals need separate isolation domains. |

## Implementation and operation

The [architecture guide](docs/architecture.md) traces the planner, task APIs, encryption, metadata and failure windows. See [Kubernetes](docs/kubernetes.md) for orchestration, [Iceberg and Polaris](docs/iceberg.md) for snapshot and credential handling, [S3A](docs/s3.md) for output and Arrow result storage and [operations](docs/operations.md) for recovery decisions and rollout tests. [Build and verification](README.md#build-the-pinned-forks) uses the exact fork commits and a real process failure harness.
