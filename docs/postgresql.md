# PostgreSQL journal deployment and recovery

Use a separate database or locked schema per trust domain. This design requires one **authoritative writer with no loss of acknowledged transactions**. An asynchronous standby that can be promoted behind the last acknowledged commit breaks the fencing proof. It could forget a published output, elect a second append or reset an acknowledged cursor.

## Before first traffic

1. Provision an empty schema, for example `batch_ha`, owned by a dedicated deployment role `batch_ha_migrator`. Create a separate restricted runtime login `batch_ha`. Remove public CREATE access and ensure no untrusted schemas appear in the search path. Use the identical `currentSchema=batch_ha` on both JDBC URLs or set the same search path on both roles.
2. Mount the database password file and CA only on authorized Pods. Use the writer endpoint with `sslmode=verify-full`. Set `HA_DB_USER`, `HA_DB_PASSWORD_FILE` and `HA_JDBC_URL`. Run `bin/ha migrate` using the release and the deployment role. In Kubernetes edit and run the [migration Job](../deploy/kubernetes/migrate.yaml) and wait for completion. The migrator Secret must be inaccessible to workload authors. Pod creation in a namespace can grant indirect access to its Secrets. Run the migrator in an isolated deployment namespace or enforce admission controls and remove its Secret before starting Spark.
3. Grant runtime access after the migration. For the example schema use the following statements as the owner.

```sql
REVOKE CREATE ON SCHEMA batch_ha FROM PUBLIC;
GRANT USAGE ON SCHEMA batch_ha TO batch_ha;
GRANT SELECT ON batch_ha.ha_schema_versions TO batch_ha;
GRANT SELECT, INSERT, UPDATE ON batch_ha.ha_runs TO batch_ha;
GRANT SELECT, INSERT, UPDATE, DELETE ON batch_ha.ha_artifacts,
  batch_ha.ha_attempts, batch_ha.ha_operations, batch_ha.ha_quarantine TO batch_ha;
```

4. Replace the migration credentials with runtime credentials. Verify admissions and results in a disposable tenant. Test that the runtime identity cannot modify schema history or create objects. H2 bootstrap is confined to test stores.

The [migration runner](../src/main/scala/org/apache/spark/sql/ha/JournalMigrations.scala) runs the embedded [scripts](../src/main/resources/org/apache/spark/sql/ha/migrations) in order. It serializes deployments on the version table, verifies checksums and checks columns and primary keys before commit. Version 1 creates the batch journal, version 2 adds a collation-independent artifact prefix index and version 3 adds the encrypted operation registry and expiry indexes. The index build can take locks. Rehearse with a production-sized copy and schedule the migration before traffic. A different version history fails verification on a new pool. Drain old pools during upgrades.

## Publication and cursor consistency

The built-in pool uses the implicit PostgreSQL transaction for fresh admission, first-term artifact inserts, initial layout reservation, lease renewal, counter allocation, status and single-item reads. Each is one complete statement. A first-term insert collision changes nothing. The caller reacquires the owner lock, verifies the lease again and compares the full winning value and digest. Later terms keep the lock across the insert and comparison. External pools retain explicit transactions for transaction-local timeouts and durability settings. A connection loss after a write still has an ambiguous outcome.

New strict plans save the replay digest and ordered roots in a single fenced transaction. A conflicting key triggers a full comparison of both items before commit. A mismatch rolls back any sibling insert. Replacement drivers check the replay digest separately before consulting layouts. Fresh Parquet input registration skips the initial schema lookup and still compares any concurrent schema insert. The one-exchange PostgreSQL benchmark uses six transactions per fresh protected query, including publication. The paired benchmark reports the nested phase timers on the slowest trial and phase medians for each session.

Final publication of a batch result, an append receipt or a shuffle-only stream digest uses one fenced PostgreSQL statement. The attempt must still be open. When the output key already exists, the transaction compares the stored digest and full content in a fresh read under the same lock. A conflict rolls back the attempted status change. Non-final steps keep the attempt open.

For a durable Arrow result the engine compresses and hashes the manifest before locking the owner. A single PostgreSQL statement verifies the live term after acquiring its lock, sets the page count, inserts the manifest, finishes the attempt and marks the run successful. Each write consumes the previous write’s returned row. Missing prerequisites abort the transaction. Cancellation uses the same run lock. An uncertain commit is resolved by looking up the original immutable request.

A separate statement locks the operation row and advances only the contiguous page. Repeating a committed page returns the current position without rewriting it. A gap, post-expiry ACK or index past the final page fails. The [journal measurements](qualification.md#postgresql-cost-and-contention) include cold and warm behavior and the lost-commit tests.

## What must survive promotion

```mermaid
sequenceDiagram
    participant A as Term 1
    participant P as Writer
    participant S as Synchronous standby
    participant B as Replacement
    A->>P: Lock live term, insert immutable seal and statistics
    P->>S: Replicate commit
    S-->>P: Durable flush or apply
    P--xA: Reply may be lost
    Note over P,S: Fence old writer before promotion
    B->>S: Verify request and inspect durable state
    alt Lease remains valid
        S-->>B: Wait for expiry or winner
    else Lease expired
        B->>S: Claim term 2 under row lock
        S-->>B: Original seal and winning attempts
        A->>S: Attempt term 1 publication
        S-->>A: Reject stale token
    end
```

Configure durable WAL, fsync and synchronous replication to eligible promotion targets. The shared pool requests at least `synchronous_commit=on` and retains `remote_apply` if configured. Without a synchronous standby configuration, `on` alone only provides local durability. If a quorum allows different standbys to acknowledge different commits, promote only a candidate known to contain all acknowledged WAL. Refuse promotion when the operator cannot establish that fact. Isolate the old writer at the infrastructure layer, prevent writes through stale endpoints, monitor clock skew, enforce backup policy and qualify slot retention and catch-up. Never point an active workload at a restored older journal. Freeze admission and reconcile external decisions before any disaster restore.

[The promotion drill](../bin/test-promotion) uses two local PostgreSQL processes, SCRAM, a physical base backup, synchronous apply, immediate primary shutdown and explicit promotion. It uses a multi-host JDBC URL and the same running pool across failover. The new writer has no further replica in that disposable environment. This tests one failure and cannot establish managed service quorum or partition behavior.

## Capacity and ambiguous outcomes

- Each JVM classloader shares up to eight distinct JDBC configurations. Each has at most five connections. A rotated credential creates a separate identity. Unused pools are eligible for retirement after two minutes. Count all engines, deployment and administrative connections when sizing database capacity. Prefer a single restricted identity per trusted engine. Inject a bounded DataSource when the embedding service manages pooling. It must use READ COMMITTED, a writer-only endpoint, TLS and finite connection and socket timeouts.
- Built-in checkout is bounded at two seconds. Lock, statement and idle transaction limits are 1.5, 5 and 8 seconds. JDBC socket timeout is eight seconds. Reducing the lease below the network budget can force takeover. The monitor retries transient failures only to the local safety deadline. Lease ownership still requires a term, random token and database deadline checked after locking.
- A new PostgreSQL admission inserts the run, attempt and optional encrypted SQL registration in one statement. The handle can reuse the committed immutable application ID. A first owner reserves the initial shuffle ID and inserts the layout in one fenced statement. A conflicting insert spends no ID and requires a journal read. A replacement reads the verified layout and range start keys in one statement. Only the layout and a completeness flag survive in the query scope for repeated AQE planning. Materialization reads and verifies the full seals before using them. A missing layout with surviving seals fails closed. Concurrent range writers take shared run locks and insert the immutable artifact and update counts together. The attempt counter can still serialize simultaneous completions. Compression precedes the lock. Recovery reads seals by exchange. Slow storage requests run outside transactions.
- On a lost commit reply, look up the **same** request. An existing digest must agree. A completed operation retains its published cursor. A live owner keeps its lease. No generic transaction wrapper repeats external mutations. Monitor connection checkout delay, lock waits, replication lag, WAL volume and table bloat. Tune autovacuum on the high-update attempt and operation tables. Never purge an elected append based on age.
- Expired interactive results retain one run tombstone to prevent a duplicate from starting new work. A permanent duplicate-rejection guarantee has a permanent index cost. There is no automatic deletion of tombstones. Bound accepted request volume and budget retention. A future finite replay horizon would require authenticated request issuance times and rejection of older requests even after tombstone removal.
