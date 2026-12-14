# Recoverable Spark SQL execution

[RecoverySQL](../src/main/scala/org/apache/spark/sql/ha/RecoverySQL.scala) owns binding, deterministic-query checks, exchange selection, and the lifetime of a physical plan. Batch submission, the interactive [SqlOperations](../src/main/scala/org/apache/spark/sql/ha/SqlOperations.scala) API and the optional gateway adapters use the same execution path. The caller chooses how to consume the plan. The interactive path has no Parquet writer or named step requirement.

## Embedding in an engine

Install `org.apache.spark.sql.ha.HAExtensions` before `org.apache.comet.CometSparkSessionExtensions` in `spark.sql.extensions` when constructing the engine. For a programmatic builder, `withExtensions(RecoverySQL.install)` installs the HA rules. Ordinary queries without an active recovery scope go through Spark unchanged. Use the pinned Spark 3.5.8 distribution and the Comet plugin, native loading, off-heap memory and Celeborn shuffle manager settings in [Batch.sparkConf](../src/main/scala/org/apache/spark/sql/ha/Batch.scala). Leave `spark.comet.shuffle.enabled=false` so the HA rule sees Spark exchanges and calls the native writer directly. Configure Spark authentication, the catalog, Hadoop and all service endpoints before Spark starts.

```scala
import java.util.UUID
import org.apache.spark.sql.ha._

val policy = Map(
  "input.sales" -> "hdfs://ns/snapshots/sales-20261212",
  "shuffleStorage" -> "archive",
  "requireProtection" -> "true",
  "rangeMaps" -> "128",
  "rangeConcurrency" -> "2",
  "leaseSeconds" -> "30")
val operations = new SqlOperations(spark,
  id => new RunStore(jdbcUrl, id, sharedPool = Some(tenantDataSource)),
  KeyRef.admit("/run/secrets/ha/frame.key"),
  "hdfs://ns/ha/interactive", releaseDigest, policy)
val id = OperationId(authenticatedTenant, authenticatedUser, operationUuid)
val result = operations.execute(id, "SELECT account, sum(amount) FROM sales GROUP BY account")
val firstPage = result.pages.headOption.map(_ => operations.fetch(id, 0))
```

Supply a bounded, authenticated PostgreSQL `DataSource` owned by the engine. Set connection and socket timeouts inside the lease budget. Use the same immutable release identifier, key, checkpoint root, Spark semantics, options and input policy after takeover. For S3A, pass the same `spark.hadoop.fs.s3a.*` provider and TLS settings in the trusted policy and Spark configuration. For Iceberg, call `IcebergSnapshots.configure` on the original Spark configuration with the catalog options before opening the session.

```mermaid
sequenceDiagram
    participant Front as Authenticated frontend
    participant Engine as SqlOperations
    participant DB as PostgreSQL
    participant SQL as Spark SQL and AQE
    participant FS as Encrypted objects
    Front->>Engine: Authenticated identity, UUID and exact query
    Engine->>DB: Verify request digest and claim
    alt Complete
        DB-->>Engine: Arrow result manifest
    else New or expired
        Engine->>SQL: New session, job group and opaque scope
        SQL->>DB: Check roots and sealed ranges
        SQL->>FS: Write unique result pages
        SQL-->>Engine: Ordered descriptors only
        Engine->>DB: Publish manifest under current term
    end
    Engine-->>Front: Schema and page count
    Front->>Engine: Fetch page N with same principal
    Engine->>DB: Verify domain and committed manifest
    Engine->>FS: Read, hash and decrypt page N
    Engine-->>Front: Arrow IPC stream
```

The gateway allocates a UUID **before** starting work and persists the exact SQL and the identity in its own durable request log. The run key hashes tenant, principal and UUID. A different query cannot silently reuse the handle. A completed query can be fetched from a replacement process with `resume(id)` or `execute(id, sameSql)`. If the original query was interrupted, resubmit the exact request after the previous lease expires. An active lease prevents a competing claim. A blocked, cancelled, exhausted or running operation has no completed result. Retry according to its run state. Server-side errors must be sanitized before exposure to clients.

Each query has a separate Spark session, job group, fresh shuffle namespace and lease. Its opaque scope is propagated through Spark local properties to AQE and bounded range workers. Plan nodes capture the scope during planning. A late attempt to resolve a closed scope fails. Finally blocks restore the parent thread's properties, remove the scope, unregister shuffle size statistics and release per-application Celeborn clients. Executor clients stay pinned by active tasks and are retired after idle time. Cancelling one handle fences publication and cancels only that job group.

Each winning task emits Arrow IPC pages with a schema, at most 4,096 rows and a target of 4 MiB. A large individual row may exceed the target and the protected frame limit still applies. Ordering follows the planned partition order and batch sequence. SQL requires `ORDER BY` for a deterministic global order. Acknowledgement is a frontend responsibility. Persist an absolute page and row offset per client after consumption. The operation API supports repeatable reads, so clients must handle an acknowledgement lost after processing. A failure before manifest publication can repeat final result encoding. Sealed upstream work remains reusable. After the retention interval and reader drain, call `expire(id)` to remove private objects and compact the run. A collected UUID cannot start new work.

## Kyuubi 1.12.0

Compile with `mvn -B -Pgateways package`. The gateway APIs are provided by the host process. The [Kyuubi adapter](../gateways/src/main/scala/org/apache/kyuubi/engine/spark/operation/RecoveringExecuteStatement.scala) provides `RecoveringBackendService`, session and operation managers and an `ExecuteStatement` subclass. Use it on a dedicated read-only engine. Kyuubi's stock Spark backend constructs its operation manager directly. At the engine's backend construction point instantiate the following service.

```scala
new org.apache.kyuubi.engine.spark.operation.RecoveringBackendService(
  spark, session => trustedPolicies.forAuthenticatedSession(session))
```

The policy resolver returns a server-derived tenant and a `SqlOperations` instance. Require the authenticated frontend to forward its own `KYUUBI_OPERATION_HANDLE_KEY`, including on engine replacement. The manager rejects missing handles. Keep the mapping to user, statement, fetch position and handle outside the engine. The operation rebuilds a Thrift row iterator from the encrypted pages, restores the result schema and uses Kyuubi's cancellation hooks. Resume an interrupted fetch by replaying from the durable client offset. The adapter does not restore a lost frontend session, transport connection, arbitrary session mutations or a client's last acknowledgement. Deployment requires engine wiring and a frontend that preserves this state. [RecoveringKyuubiTest](../gateways/src/test/scala/org/apache/kyuubi/engine/spark/operation/RecoveringKyuubiTest.scala) uses Kyuubi 1.12.0's backend, operation state machine and Thrift result generator. It fetches 19 rows, replaces the backend and verifies all 5,000 rows and identical result objects on resubmission. Frontend routing, process failover and client cursor restoration still require an end-to-end deployment test.

## Arrow Flight SQL

Install [RecoveryFlightProducer](../gateways/src/main/scala/org/apache/spark/sql/ha/RecoveryFlightProducer.scala) on an Arrow Flight 12.0.1 server with authenticated TLS. Provide the tenant, a bounded Arrow allocator and a middleware function that maps a request to its durable UUID. The producer rejects anonymous peers. A command is a read-only `CommandStatementQuery` without a transaction. Each `TicketStatementQuery` carries a UUID and an absolute page number. Every fetch derives the principal again from the authenticated call. Keep tickets in endpoint order for ordered results. After server replacement, reconnect and fetch the first unacknowledged ticket. Unsupported Flight operations, prepared statements and transaction APIs are outside this surface.

[RecoveryFlightTest](../gateways/src/test/scala/org/apache/spark/sql/ha/RecoveryFlightTest.scala) replaces a real loopback gRPC server between pages, verifies 5,000 ordered IDs and denies another principal using the original ticket. The loopback fixture uses test-only credentials. Production must implement TLS, request identity persistence and authorization.

## Isolation boundary

These scopes protect execution ownership, checkpoint selection and result lookup. A shared Spark JVM still shares memory, filesystem credentials, plugin state and scheduler capacity. Run mutually untrusted tenants in separate engines with distinct Kubernetes identities, storage prefixes, database roles, key material and resource quotas. The SQL parser is an admission check for trusted jobs. It is unsafe as a sandbox for arbitrary expressions, UDFs or filesystem access. Never accept a client-specified policy, input binding, Spark configuration, service identity or JDBC URL.
