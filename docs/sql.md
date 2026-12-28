# Recoverable Spark SQL execution

[RecoverySQL](../src/main/scala/org/apache/spark/sql/ha/RecoverySQL.scala) owns binding, deterministic-query checks, exchange selection, and the lifetime of a physical plan. Batch submission, the interactive [SqlOperations](../src/main/scala/org/apache/spark/sql/ha/SqlOperations.scala) API and the optional gateway adapters use the same execution path. The caller chooses how to consume the plan. The interactive path has no Parquet writer or named step requirement.

## Embedding in an engine

Install `org.apache.spark.sql.ha.HAExtensions` before `org.apache.comet.CometSparkSessionExtensions` in `spark.sql.extensions` when constructing the engine. For a programmatic builder, `withExtensions(RecoverySQL.install)` installs the HA rules. Ordinary queries without an active recovery scope go through Spark unchanged. Use the pinned Spark 3.5.8 distribution and the Comet plugin, native loading, off-heap memory and Celeborn shuffle manager settings in [Batch.sparkConf](../src/main/scala/org/apache/spark/sql/ha/Batch.scala). For shared engines keep `spark.comet.enabled=true`, `spark.comet.shuffle.enabled=true` and `spark.comet.shuffle.mode=native` for ordinary queries. The service disables ordinary Comet exchange replacement inside each private protected session so the HA rule can see Spark exchanges and invoke the Comet native writer itself. The batch driver handles only protected workflows and sets this flag at startup. Never toggle the parent session during a query. Configure Spark authentication, the catalog, Hadoop and all service endpoints before Spark starts.

```scala
import java.util.UUID
import org.apache.spark.sql.ha._

val policy = Map(
  "input.sales" -> "hdfs://ns/snapshots/sales-20261212",
  "celebornRetentionSeconds" -> "1800",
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

Supply a bounded, authenticated PostgreSQL `DataSource` owned by the engine. Set connection and socket timeouts inside the lease budget. Use the same immutable release identifier, key, Arrow result root, Spark semantics, options and input policy after takeover. For S3A, pass the same `spark.hadoop.fs.s3a.*` provider and TLS settings in the trusted policy and Spark configuration. For Iceberg, call `IcebergSnapshots.configure` on the original Spark configuration with the catalog options before opening the session.

## Interactive input authorization

Configure a trusted policy per principal or group. `input.sales` grants access to exactly that registered Parquet name. For Iceberg, configuring a SparkCatalog grants no interactive reads by itself. Add `icebergReadTables=lake.sales.orders,lake.sales.lines` for exact tables or `icebergReadNamespaces=lake.shared` for an entire namespace, including future tables. Both lists are case-sensitive. Wildcards are invalid. The service checks the complete query, including subqueries, before opening inputs. It only lists the referenced Parquet snapshots. Batch submissions use their separate operator-controlled job definitions.

Derive these options from authenticated server policy and re-resolve that policy on every RPC. Policy changes invalidate access to previous results and acknowledgements through that policy. Drain affected sessions and invalidate outstanding streams before revoking credentials. Preserve the old policy in a restricted maintenance worker until cleanup finishes. Align Polaris roles with these grants. The application check cannot constrain a separate Spark interface with the same storage credentials. Shared SQL engines require the [authenticated Celeborn deployment](kubernetes.md#celeborn-retention) with the authority key on each trusted engine driver. The declared timeout must exceed the lease plus the replacement routing wait. The fourth `SqlOperations` argument is the independent result directory. No shuffle payload is written there.

## Execution and publication choices

| Entry point | Work before first delivery | After failure |
| --- | --- | --- |
| Normal Spark outside a recovery scope | Original engine execution | The caller decides whether to issue a fresh query |
| `stream(id, sql, StreamMode.Ordinary)` | Bind the current inputs and run one partition | Discard provisional output. A fresh query may see a newer snapshot. No PostgreSQL or result objects. |
| `stream(id, sql, StreamMode.ShuffleOnly)` | Admit the replay contract and produce any needed upstream seals | Retry interrupted work with the same ID. Discard provisional output and start delivery at zero. A completed stream has no result to refetch. |
| `execute(id, sql)` | Finish every result partition, then publish the manifest and page count in one fenced transaction | A new owner can reuse seals before publication. After publication resume by absolute page. |

A streaming consumer receives an `ArrowBatch` synchronously. It receives only a winning Spark task's output. Slow callbacks prevent fetching the next partition. A blocking aggregate or sort can still delay the first row. A partition over the streaming budget fails. A failed stream can have already delivered rows. Avoid non-idempotent side effects until successful completion.

```mermaid
sequenceDiagram
    participant C as Data Compute Service
    participant G as Gateway
    participant P as PostgreSQL
    participant E as Spark
    participant S as Object store
    C->>G: Authenticated request and SQL
    alt Provisional small read
        G->>E: Bind current snapshot, check plan and estimates
        G-->>C: One expiring endpoint
        C->>G: DoGet on original producer
        E-->>C: Bounded provisional Arrow batches
    else Durable request UUID
        G->>P: Claim term and register encrypted SQL
        G->>E: Isolated query with pinned semantics
        E->>S: Immutable packs per nonempty result task
        E->>P: Publish manifest and page count
        G-->>C: One endpoint starting at next page
        C->>G: DoGet
        G->>P: Check policy and reader deadline
        G->>S: Read authenticated page range
        G-->>C: Arrow record batch
        C->>C: Commit consumption by request and page
        C->>G: Acknowledge committed page
        G->>P: Advance contiguous cursor
        Note over G,E: Server or driver lost
        C->>G: Discover replacement and retry pending acknowledgement
        G->>P: Resolve immutable request and cursor
        G-->>C: Remaining pages in original order
    end
```

## Durable protocol

Generate a random UUID before the first call and retain it through any ambiguous outcome. Authenticate each RPC and resolve tenant, principal and policy on the server. The run ID hashes tenant, principal and UUID. The request also binds exact SQL, delivery class, release, key fingerprint, checkpoint root and policy. A different statement cannot replace it. The first PostgreSQL term and encrypted SQL registration commit together. A random per-registration subkey protects the SQL. This does not redact Spark event logs, plans, SQL history or Kyuubi logs. Restrict those stores separately.

`recover(id)` decrypts the original SQL and discovers a completed result or competes for a new term after expiry. Waiting uses jittered backoff up to `recoveryWaitSeconds` (45 by default). A timeout never steals a lease. `resume(id)` is a metadata read. `fetch(id, index)` is a repeatable, absolute read of one IPC page. Trusted gateway code can use `acknowledge(id, index)` after the consumer commits that entire page. It advances one contiguous page, accepts a repeated earlier ACK and rejects gaps and indexes past the end. `acknowledged(id)` returns the next page number. One logical consumer owns this cursor. Multiple independent consumers require different request IDs.

Spark writes encrypted Arrow IPC frames into one object per nonempty task attempt, recording only winning ordered descriptors. Every page has a bounded byte range and digest. Results remain private until fenced publication. An empty result has a schema and zero pages. A single oversized row fails the operation. No page splitting or row truncation occurs. The implementation converts Spark rows to IPC at the output boundary. The durable writer encrypts only the initialized prefix of its reusable page buffer. After the page length, digest and authenticated encryption checks succeed, Flight reads the IPC slice from the decrypted array. This avoids two page-sized copies. The public byte-array fetch API still returns a separate IPC array. Flight loads record batches without a row round trip. The native shuffle path has independent buffer ownership and encryption.

| Server option | Default | Purpose |
| --- | ---: | --- |
| `maxResultRows`, `maxResultBytes` | 10,000,000 and 1 GiB | Cumulative result budget |
| `maxResultPages`, `maxResultPartitions` | 8,192 and 16,384 | Descriptor and task bounds |
| `maxResultPageRows`, `maxResultPageBytes` | 4,096 and 8 MiB | Hard per-page limits, target near 4 MiB |
| `resultTasks` | 8 | Concurrent result partitions per group |
| `streamPartitionBytes` | 16 MiB | One provisional partition on the driver |
| `interactiveBypassMiB` | 0 | Opt into small provisional Flight reads |
| `retentionSeconds` | 86,400 | Minimum terminal result age before collection |

Groups may write losing objects before the driver can reject a cumulative limit. The manifest is bounded at 16 MiB. The process caches up to 16 decoded manifests per policy with 60-second idle expiry. Each fetch still checks the domain and published state. For nonempty PostgreSQL results the publication statement includes the initial 125-second reader reservation. The store renews a reader reservation to 125 seconds if fewer than 65 seconds remain. Reads taking 60 seconds or longer are discarded. GC can expire an idle stream between pages. Schedule `sweep(limit, dryRun = true)` and then `sweep(limit, dryRun = false)` from a trusted maintenance worker using the original policy. Use batches of 1–1,000. It marks the result unavailable before deleting private objects. A failed deletion remains eligible for retry. Export statistics before compaction. Interrupted resumable operations require a retry or explicit cancellation before expiry. Keep the original key and policy available through cleanup.

## Arrow Flight SQL and ADBC

Install [RecoveryFlightProducer](../gateways/src/main/scala/org/apache/spark/sql/ha/RecoveryFlightProducer.scala) on an Arrow Flight 12.0.1 server. Register `RecoveryFlightProducer.Requests` with `RequestKey` and pass `RecoveryFlightProducer.requestId` to the producer. Supply an authenticated TLS transport, a bounded Arrow allocator and a trusted principal-to-session resolver. Reject anonymous identities. Keep the policy instance stable between planning and fetching a provisional read. The test server uses a loopback-only token fixture.

- One read-only `CommandStatementQuery` returns one ordered `TicketStatementQuery` stream. Durable clients set `x-ha-request-id` to the canonical UUID on each submission. Reuse the UUID for the same SQL only. Set headers per statement or isolate connections per request. Never leave a handle or authorization header in a pooled session returned to a different caller.
- When no request ID is supplied, the middleware generates one. Durable delivery is the default. With a positive bypass threshold, only simple projections, filters and eligible scans below the estimate at **every** analyzed node can use provisional delivery. Required protection, explicit handles, subqueries, unknown sizes and expensive operations bypass this shortcut. The one-use ticket is bound to that principal and policy on that producer. The cache holds 32 plans for 30 seconds. Route DoGet to that producer. On loss discard partial output and submit a fresh read. Estimates do not limit runtime scan size.
- Transport readiness is checked before reads and sends. The default executor admits 16 simultaneous streams with no backlog. A 30-second readiness stall fails delivery. A published stream cannot be cancelled by deleting its output. Use the HA cancel action for in-flight durable work.
- The server does not implement prepared statements, transaction APIs, metadata enumeration, update commands, arbitrary session mutation or resumable row offsets within a page. Stock clients can submit and consume reads. They cannot infer application acknowledgement from transport prefetch.

Actions use big-endian binary integers and raw 16-byte UUIDs. Every call reauthorizes the principal.

| Action | Request | Response |
| --- | --- | --- |
| `ha.lookup.v1` | UUID | Recover or look up. Next page as int32 followed by serialized FlightInfo |
| `ha.cursor.v1` | UUID | Next page, total page count and remaining page row counts, all int32 |
| `ha.ack.v1` | UUID and absolute page int32 | Next page as int32 |
| `ha.cancel.v1` | UUID | Empty response after cancellation request |

The [Python delivery helper](../clients/flight_recovery.py) uses ADBC Flight SQL and driver manager 1.9.0 with PyArrow 26.0.0. On x86-64 Linux with CPython 3.12 install the [locked wheels](../clients/requirements-linux-py312.txt) using `python3.12 -m pip install --require-hashes --only-binary=:all: -r clients/requirements-linux-py312.txt`. The release artifact places both lock files alongside the Python client. CI also exercises PyArrow 19.0.1 for compatibility. Supply trusted service discovery, for example a Kubernetes Service with environment CA trust, and a fresh bearer token for the same principal. It reconnects with the exact query, retries an ambiguous ACK before resubmitting, verifies batch boundaries and stops on application callback errors. Resolution must select a compatible engine with access to the same registry and storage. Never let clients supply arbitrary endpoints. Timeout settings apply per RPC. The caller owns the end-to-end deadline and cancellation policy.

```python
from flight_recovery import deliver

deliver(resolve_engine_and_token, persisted_uuid, exact_sql, commit_page)
```

The callback takes a UUID, absolute page number and PyArrow RecordBatch. It must commit idempotently by UUID and page before returning. A client process crash after a downstream side effect and before ACK can replay that page. No database cursor can make an unrelated downstream transaction atomic. [The process test](../bin/test-adbc) runs both a stock DB-API read and an automatic reconnect to a replacement JVM on a different port.

## Kyuubi 1.12.0

Compile the optional gateway module with `mvn -B -Pgateways package`. The [engine adapter](../gateways/src/main/scala/org/apache/kyuubi/engine/spark/operation/RecoveringExecuteStatement.scala) replaces the Spark backend construction point.

```scala
new org.apache.kyuubi.engine.spark.operation.RecoveringBackendService(
  spark, session => trustedPolicies.forAuthenticatedSession(session))
```

On a dedicated SELECT-only engine, require the authenticated frontend to set `KYUUBI_OPERATION_HANDLE_KEY` to a stable request UUID. Strip end-user overrides. The engine returns a fresh Thrift operation handle for each connection. Only the trusted request ID persists. The frontend must route subsequent Thrift fetches to that returned handle and open a new session on replacement. Thrift rows are decoded one bounded IPC page at a time starting at the durable page cursor. Every new page read rechecks the acknowledged position. In-flight rows may already be buffered. Use one logical consumer. The adapter replaces the statement in Kyuubi job descriptions and sanitizes operation failures before Kyuubi serializes them. A stock Thrift FETCH_NEXT call cannot signal committed consumption. An external frontend without an ACK integration must discard the provisional result on failure. [The process drill](../bin/test-kyuubi) exercises Kyuubi's binary engine frontend, Spark backend and Thrift clients across a JVM kill. A standalone Kyuubi server with its production discovery and authentication configuration remains a separate qualification boundary. The same backend can also receive durable queries from the routed Flight service below.

## Flight to Kyuubi routing

The [routed service](../gateways/src/main/scala/org/apache/spark/sql/ha/KyuubiFlightOperations.scala) runs without a SparkContext. It sends a synchronous TCLIService request and reads encrypted Arrow pages from the shared result store. This keeps rows off the Thrift control connection. It supports durable statements only. Continue to route provisional reads to the ordinary engine or the local producer.

```mermaid
sequenceDiagram
    participant A as ADBC consumer
    participant F as Stateless Flight server
    participant D as Engine discovery
    participant K as Kyuubi frontend and Spark backend
    participant J as PostgreSQL
    participant S as Result store
    A->>F: Bearer identity, UUID and exact SQL
    F->>J: Check immutable request and publication
    alt Unpublished
        F->>D: Open a session for this principal and tenant
        D-->>F: Exclusive authenticated TCLIService session
        F->>K: ExecuteStatement with stable UUID
        K->>J: Register or claim operation
        K--xF: Engine lost during execution
        F->>J: Check for a committed result
        F->>D: Discover a replacement and open a fresh session
        F->>K: Repeat identical request
        K->>J: Wait for prior lease, restore pins and seals
        K->>S: Immutable Arrow packs
        K->>J: Fenced publication
        K-->>F: Ephemeral operation handle
        F->>K: CloseOperation and release session
    end
    F->>J: Validate request, result and cursor
    F-->>A: Single Flight endpoint
    A->>F: DoGet
    F->>S: Authenticated range reads
    F-->>A: Record batches
    A->>F: ACK after application commit
    F->>J: Advance once
```

Supply a bounded provider of [KyuubiBinding](../gateways/src/main/scala/org/apache/spark/sql/ha/KyuubiFlightOperations.scala) instances. On each `open`, discover an eligible engine, authenticate the user through trusted delegation and return the **effective** principal and tenant from that session. Do not echo a client-supplied identity. Use the same authenticated principal spelling and policy on both tiers. Configure verified TLS, RPC and discovery timeouts in the provider. Its `close` must release the session and transport, including on failure. Never reuse a Thrift client concurrently. Keep pool keys separate by principal, tenant, credential generation, engine and session policy.

```scala
val routed = new KyuubiFlightOperations(hadoopConfiguration, storeFactory,
  keyRef, resultRoot, releaseDigest, trustedOptions, discovery.open)
val producer = new RecoveryFlightProducer(
  (principal: String) => RecoveryFlightProducer.Session(
    trustedTenant(principal), authorizedRoute(principal)),
  allocator, RecoveryFlightProducer.requestId _)
```

Here `authorizedRoute` selects the corresponding long-lived `routed` instance for the authenticated user. The gateway needs the same versioned key, release, journal, domain options, object paths and Hadoop providers as the engine. It can read the result store and must be inside the service trust boundary. Use separate credentials with read-only object access where possible. On a transport failure the gateway rechecks publication, then reopens the session with jittered backoff. The default is four retries with a 120-second budget checked between attempts. Bound the provider's blocking calls separately. Set client timeouts accordingly. Protocol or authorization failures do not trigger transport replay. Gateway cancellation fences the operation in the journal. The remote driver learns of cancellation on its next ownership check. It may still have running tasks until then.

The [routed process drill](../bin/test-routed-adbc) uses disposable PostgreSQL, loopback Kyuubi NOSASL listeners and a fixture for service discovery. A real provider must use authenticated discovery and session delegation. An intermediate Kyuubi server that replaces the reserved handle needs a trusted forwarding integration before use. The gateway rejects missing or mismatched publications. Do not enable writes or arbitrary session mutations on this route.

## Isolation and scheduling

Every query receives its own Spark session, opaque scope, job group and shuffle namespace. The engine bounds concurrent SQL execution by `spark.ha.maxQueries` (16), `spark.ha.maxTenantQueries` (4), `spark.ha.maxQueued` (64) and `spark.ha.admissionTimeoutMs` (2,000). Eligible waiters proceed in arrival order. A tenant at quota does not block other tenants. Enable Spark FAIR scheduling for the hashed tenant pools and provision scheduler weights and namespace quotas. Across one classloader, 16 producer jobs can run concurrently. The 64 range threads have a 256-entry queue and drain admitted jobs on failure. SQL result group limits are per query. The host owns service lifetime, storage quotas and overall capacity. Avoid unbounded creation of policy instances.

Execution ownership cannot isolate mutually hostile tenants in one JVM. Use separate engines, service identities, storage prefixes, journals and keys for different security domains. SQL restrictions are defense in depth. A tenant with the same shared Spark credentials may still obtain data through other engine APIs. Deny untrusted configuration, arbitrary code, UDF registration, client-selected catalogs and direct filesystem access.
