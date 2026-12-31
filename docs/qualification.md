# Spark driver recovery qualification

**Staging only.** The only protected shuffle path is authenticated Celeborn retention. The system can preserve a completed range across a driver failure while its worker files remain readable. It cannot inherit running tasks or restore lost copies. A query without a reusable sealed exchange can repeat all work. Repeated runs of the same grouped query crossed the 10% threshold in both directions. Compare the full latency distribution on the intended deployment. Production workload latency remains unqualified. Keep short reads on the ordinary route.

## Matched Iceberg cost gate

The [matched runner](../bin/test-matched) measures the actual SqlOperations provisional Arrow stream on Spark 3.5.8. It runs with PostgreSQL and authenticated Celeborn, a Hadoop Iceberg catalog, local Parquet data and a pinned optimized Comet build. Each one-million-row tenant table has different expected aggregates. Queries use a common request UUID across tenants in a wave and a new UUID on every wave. The distributed test checks table grants, both executor PIDs, recovery after an interrupted consumer and removal of idle clients.

| Arm | Writer destinations | Retention and journal |
| --- | ---: | --- |
| ordinary | 8 | None |
| optimized | 1 | None |
| retained | 1 | Authenticated, with a new operation and verified seal |

The optimized arm is the denominator for the HA cost gate. This controls for the number of destinations. The writers, authentication paths and final merge implementations still differ. The existing stock comparison measures the full change against the original fork. Both checks remain mandatory.

The runner shuffles the order within a round using seed 358. The single-engine cohort runs 20 warmups and 120 rounds. Two standalone workers run four concurrent tenants per arm for eight warmups and 30 rounds. Each worker hosts one executor JVM. All processes share one runner. Elapsed time includes tenant admission, catalog resolution, Spark execution, Arrow encoding and synchronous delivery. The first callback stops the first-batch timer. Result validation and plan inspection run outside the timed call. Each arm must return every key with the correct count and sum. PostgreSQL traffic must remain zero for ordinary reads. A warm retry after a new Iceberg commit must reuse the original maps without scanning again.

Each job publishes JSON for every wave including warmups. The fixed-layout retained arm must perform exactly five journal calls per operation, including publication. Per-phase counters are nested and overlap. They show mean driver-side duration per query within a wave. An ordinary collection includes physical planning. Retained collection begins after physical planning and admission of the plan. Never sum these timers. Inspect `shared.json` for latency and CPU, and the two fresh JVM cohorts for memory. The [release check](../bin/qualify-cost) requires less than 10% additional median, mean, p95, p99, maximum, median time to first batch, mean combined driver and executor CPU per query, and sampled driver and executor RSS. CPU is process time across a wave. RSS is sampled after waves, so brief peaks can be missed. Fresh JVM measurements exclude the final retry. The gate rejects missing and nonfinite samples. The sample size cannot establish a production p99.9.

The data path ends at the service callback. Flight RPC, remote object storage, production Polaris credential vending, worker-host network latency, and competing node loads require staging evidence. A failed budget blocks rollout even when correctness tests pass. Preserve every sample and gate report with the release revision.

## Retained recovery evidence

The [retention run at cfde075](https://github.com/unikdahal/poc/actions/runs/52238161114) used Spark 3.5.8, Comet `c0ed423f` and Celeborn `0121f4e0`. All 19 jobs passed. The following drill table predates the later conditional timeout and authenticated manager RPC changes. The [master and worker suite at 4dbbb2d](https://github.com/unikdahal/poc/actions/runs/52239530427/job/161545592646) verified the conditional deletion through Raft message conversion, the stale timeout decision and the reader identity checks on Celeborn `70c9edf6`. Keep the tested commit, release checksum, image digest, logs, build inputs and timings with each deployment.

| Drill | What was observed | Boundary |
| --- | --- | --- |
| [Driver loss after all maps sealed](https://github.com/unikdahal/poc/actions/runs/52238161114/job/161541841272) | The replacement read four native IPC ranges from the first term, reused all eight maps and published with the input pages damaged. | The same worker survived. |
| [Renewal and expiry](https://github.com/unikdahal/poc/actions/runs/52238161114/job/161541841304) | Two authenticated runs shared a worker. With a 12-second timeout, term two still read the first producer after 27 seconds. The idle run was cleaned up. An older heartbeat and a foreign run read were rejected. | One master and one worker. The cross-run check in this drill occurs in the client. |
| [Corrupt worker files and repeated loss](https://github.com/unikdahal/poc/actions/runs/52238161114/job/161541841356) | Strict recovery entered `REPLAY_BLOCKED`. Explicit repair preserved intact ranges. A separate retry read multiple producer terms. | Process and disk fault injection on one host. |
| [Kubernetes SIGKILL](https://github.com/unikdahal/poc/actions/runs/52238161114/job/161541841301) | The replacement published on the other worker 37.24 seconds after the observed failure. It reused two maps and produced the remaining six. The reaper deleted only the failed owner's Pending executor. | Two kind workers share a physical host. This does not measure a zone outage. |

## What retention costs

The primary comparison alternates a protected and an unprotected session in the **same Spark engine**, with order reversed each pair. Both use the optimized fork, SASL, native Comet and a 1 ms push check interval. The [prior run](https://github.com/unikdahal/poc/actions/runs/52240495413/job/161548789141) measured 122.36 ms with recovery off and 159.09 ms with retention, a 30.02% median premium.

The query aggregates one million Parquet rows into 4,096 keys from eight files. Both sessions request eight shuffle partitions. The control writes eight destinations and AQE combines them for reading. The protected plan selects one destination before writing, retains all eight map outputs and merges verified IPC in Comet. Every row below uses Spark 3.5.8, Comet `c0ed423f` and PostgreSQL. The first four use Celeborn `f39003c8`. From `02009b2` both sessions use Celeborn `dfbc3b76` with callback-driven mapper completion. The interval remains the fallback for push errors and backpressure.

| Shared engine run | Off → retained median ms | Median | Mean | p95 | Maximum | Under 10% on all four |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| [839cf14](https://github.com/unikdahal/poc/actions/runs/52287891929/job/161704109431) | 119.48 → 125.61 | +5.13% | +2.16% | −8.12% | −15.06% | Yes |
| [553fb88](https://github.com/unikdahal/poc/actions/runs/52288837080/job/161707237799) | 145.33 → 152.99 | +5.28% | +3.18% | +3.57% | −9.34% | Yes |
| [c9f5217](https://github.com/unikdahal/poc/actions/runs/52289642494/job/161709983506) | 138.00 → 152.71 | +10.66% | +9.09% | +11.17% | +8.58% | No |
| [f5b228c](https://github.com/unikdahal/poc/actions/runs/52336461946/job/161868689681) | 149.07 → 154.71 | +3.78% | +6.52% | −1.22% | +8.95% | Yes |
| [02009b2](https://github.com/unikdahal/poc/actions/runs/52336994153/job/161873364234) | 113.55 → 125.10 | +10.17% | +8.96% | +12.90% | +11.82% | No |
| [3cabf8f](https://github.com/unikdahal/poc/actions/runs/52337778990/job/161873717600) | 130.77 → 134.06 | +2.52% | +5.48% | +10.04% | −7.31% | No |
| [e524034](https://github.com/unikdahal/poc/actions/runs/52338755961/job/161876526310) | 96.23 → 104.12 | +8.20% | +8.92% | +12.21% | +55.36% | No |
| [8e5afdb](https://github.com/unikdahal/poc/actions/runs/52340061255/job/161881011770) | 113.15 → 122.59 | +8.34% | +5.75% | −0.20% | +1.85% | Yes |

A passing benchmark row only describes the latency measurements. At `553fb88` and `c9f5217` the original scan remained visible on recovery. [Pruning recovered producers](https://github.com/unikdahal/poc/actions/runs/52336461946/job/161868689676) removed it, but the [nullable aggregate test](https://github.com/unikdahal/poc/actions/runs/52336461946/job/161868693073) then caught a fallback to Spark for a recovered COUNT. The serializer needs a schema-only child operator even for an aggregate description. From `decb3c5` each release benchmark retry also checks the final native operator and rejects file scans. Earlier retry timings cannot establish native merge performance.

The runner uses two local Spark cores, five warmups and 40 timed trials per mode. At the recorded revision each fresh retained query got a new identity, six journal transactions, a new authenticated producer and one seal. The current runner requires five journal calls after combining fixed-layout reservation and plan registration. The harness checks every key, sum and count. Timing includes admission, source inventory, planning, computation, seal publication, output digest, result publication and shutdown. It excludes engine startup, client transport, remote catalogs, S3 and Arrow delivery. With 40 trials the nearest-rank p99 and p99.9 both equal the sample maximum. Lower observed tails on one runner do not predict a production improvement.

At `8e5afdb` the shared engine showed a 9.44 ms median difference. Median process CPU was 295 ms with HA off and 305 ms with HA enabled. The protected path reported a median of one early registration, six journal transactions and 32 new threads per operation. The registration timer was 14.17 ms and overlapped other work. The original and updated unprotected stacks have different RPC and acknowledgement costs.

### Independent JVMs

The [same job](https://github.com/unikdahal/poc/actions/runs/52340061255/job/161881011770) also ran each configuration in a separate JVM. Startup is outside the timer but each process warms its own compiler and services. Retention added **9.60% median, 10.14% mean, 18.79% p95 and 11.59% maximum** versus the optimized unprotected stack in this comparison. Only the median met 10%. Qualify both modes if engines are frequently replaced.

| Stack | Median ms | Mean ms | p95 ms | Maximum ms | Serial queries/s | Median process CPU ms | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original Celeborn `3a696bb4` | 338.26 | 340.32 | 463.78 | 490.85 | 2.94 | 345 | 764 |
| Original with 1 ms polling | 251.11 | 253.73 | 293.34 | 312.92 | 3.94 | 365 | 719 |
| Optimized fork, extension absent | 132.20 | 139.88 | 186.50 | 206.88 | 7.15 | 345 | 728 |
| Optimized fork, extension installed and idle | 136.68 | 139.70 | 184.92 | 199.24 | 7.16 | 345 | 729 |
| Optimized fork, retained | 144.89 | 154.07 | 221.53 | 230.85 | 6.49 | 370 | 918 |

### What a retry saved

Five interruptions before publication at `8e5afdb` reused **40 of 40 maps**, with the final merge in Comet and no file scan. Median warm retry time was 67.81 ms, about 64.38 ms less than recomputing on the independent optimized control. The fresh premium on that comparison was 12.69 ms per query. Those medians put the latency break-even around 20 warm retries per 100 fresh queries. This excludes failure detection, scheduling and cold startup. Short requests are unlikely to justify protection on that basis. The protected process retained 13,526,250 logical bytes over 50 generations, including warmups and interrupted setups. Measure replication, orphaned files, storage duration and the actual incident rate before estimating dollar savings.

The [release benchmark](architecture.md#normal-path-measurement) now requires `--max-paired-overhead-percent 10`. This checks unrounded median, mean, p95 and maximum overhead independently of the original-stack comparison. The job prints `PAIRED_BUDGET` even without enforcement. Rerun with representative data sizes, cardinalities, concurrent tenants and separate executor hosts before rollout.

## Independent component evidence

The following earlier jobs exercise the journal, SQL, gateways, catalog and packaging. Their timing measurements apply to those fixtures only.

The [original image failure](https://github.com/unikdahal/poc/actions/runs/49382836039) at `146b589` involved both H2 hostname lookup and inaccessible Celeborn service classes. UID 185 could not traverse a private staging directory. The launcher now binds H2 on loopback for this fixture, and the release build checks permissions and both service entry points. The [first corrected run](https://github.com/unikdahal/poc/actions/runs/49397730853) and [expanded integration run](https://github.com/unikdahal/poc/actions/runs/50125410784) passed. The [later gateway failure](https://github.com/unikdahal/poc/actions/runs/50127837499/job/154567042709) was HTTP 429 resolving a Maven parent POM. The [gateway rerun](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657907) executed all six tests. All **18 jobs** in [the expanded release workflow](https://github.com/unikdahal/poc/actions/runs/52120435893) passed, including the comparison of independently packaged distributions, Celeborn RPC tests and authenticated recovery. A failed test is never retried as a dependency download.

| Drill | Observed result | Boundary |
| --- | --- | --- |
| [Synchronous PostgreSQL promotion](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946738) | Term 2 retained eight sealed maps and rejected stale publication. The 3,519 ms interval includes an intentional 3,100 ms lease wait. | Two PostgreSQL processes with physical replication. The old writer was stopped before promotion. |
| [Process failure and database fault injection](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946712) | A brief DB outage retained term 1. Driver loss reused ranges. A frozen driver lost ownership. Corruption blocked replay before explicit repair. Dropping a COMMIT reply left one publication. Sixteen duplicate ACK attempts advanced the cursor once. | Standalone Spark processes and disposable PostgreSQL. This does not simulate a split-brain primary. |
| [ADBC with Flight SQL](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946685) | Provisional execution created no journal or result objects. The stock client discarded 19 provisional rows and restored 10,000. Repeating ACK 0 left 5,904 rows. Automatic reconnect survived a driver death during submission and a second death before ACK. The callback observed 10,000 unique rows. | Separate loopback JVMs. Discovery came from the test resolver. One consumer per UUID. |
| [Routed ADBC through Kyuubi](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946706) | The first Spark engine died during execution. The second published once under term 2. After both engines and the first Flight server stopped, a second Flight server resumed all 10,000 rows across three acknowledged pages. | Two Kyuubi engine processes, two independent Flight processes, PostgreSQL and a shared local directory. Test-only loopback authentication and discovery. |
| [Kyuubi](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946798) | Real Thrift clients opened sessions on a replacement engine with a stable request and fresh transport handle. | Binary frontend and Spark backend in the same engine process. The production routing tier remains untested. |
| [Planner and SQL differential](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946720) | Spark without the extension and two protected attempts agreed on schemas and row multisets for 18 cases, including 12 seeded randomized queries. The second attempt produced zero new maps where the first produced seals. AQE skew and dynamic pruning ran separately. | Seed 358, small integer and nullable data. Equal-key output order is unspecified. This suite does not establish arbitrary SQL equivalence. |
| [Concurrent native and row exchange](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163948533) | Two tenants reused the same client UUID with different expressions, sorted output and verified independent sums. The protected broadcast query also passed. | Functional concurrency test, two local Spark cores. |
| [Polaris and Iceberg](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946744) | A pinned read preserved 11 while the current sum became 42. Append reconciliation handled concurrent activity and a missing database publication after catalog success. | Iceberg 1.10.2 and Polaris 1.7.0, loopback OAuth and a file warehouse. |

## Time to first row

The [real ADBC job at f2ffb97](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946685) alternated provisional and durable reads of a single-partition 10,000-row range with three warmups and 20 samples per mode. Timings in milliseconds start before DB-API execute on a new connection. Every trial checked all 10,000 values. Provisional reads created zero journal rows or packs. Each durable read produced one encrypted pack.

| Journal fixture | Delivery | Execute p50 | First row p50 | First row p95 | First row max | Complete p50 | Complete p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | provisional | 6.89 | 25.14 | 32.96 | 39.31 | 45.20 | 55.43 |
| PostgreSQL | durable | 49.23 | 53.68 | 67.84 | 72.76 | 72.89 | 91.48 |
| H2 | provisional | 8.30 | 28.04 | 41.18 | 45.75 | 46.36 | 63.77 |
| H2 | durable | 75.04 | 86.02 | 123.50 | 294.08 | 108.39 | 149.58 |

The fixture uses a local Spark Flight producer, local result files and loopback TCP. H2 is a development fixture. The table compares delivery contracts. A durable request waits for verified objects and publication and can resume at an acknowledged boundary. A failed provisional request discards partial output. The timer excludes downstream ACKs, Kyuubi routing and production authentication. Do not infer the overhead of the full LiveCube path from these samples.

## PostgreSQL cost and contention

The [journal job at f2ffb97](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946712) used a disposable PostgreSQL server on the runner, 16 callers, a five-connection pool and a restricted database role. The first 256 batch admissions included pool and JVM startup. Median admission was 4.064 ms, p95 was 222.082 ms and p99 was 252.235 ms. This is a material cold-start risk. The batch test completed 628 admissions and publications per second.

A separate warm phase completed 1,024 register, publish and ACK cycles at 2,308 cycles/s. Durations include connection checkout and commit. They use short fixed payloads. They exclude Spark, object storage, encryption of the SQL, replication latency and client delivery.

| Warm phase | p50 ms | p95 ms | p99 ms | p99.9 ms |
| --- | ---: | ---: | ---: | ---: |
| Admit and register | 1.086 | 8.776 | 13.537 | 17.478 |
| Publish manifest and page count | 1.260 | 9.345 | 15.123 | 21.986 |
| Acknowledge one page | 0.579 | 6.427 | 13.235 | 14.910 |

The [test](../src/test/scala/org/apache/spark/sql/ha/PostgresJournalIT.scala) also dropped PostgreSQL replies **after** the server emitted COMMIT for publication and acknowledgement. Repeating earlier ACKs preserved the cursor. Thirty-two concurrent cancellation and publication races ended in one complete result or a cancellation without a visible manifest. Sixteen competing writers proposed two values for the same pin. Only the eight matching the winner succeeded. The same run checked concurrent duplicate range seals and stale-owner rejection. Repeat with production-size payloads and synchronous replicas before setting capacity.

## Delivery storage and dependency review

The [S3A drill at f2ffb97](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946697) published three pages in one Arrow pack. Three independent reads recorded three metadata requests and three stream opens. Reading the same bytes through the Flight delivery cursor recorded one metadata request and one stream open. The test compared every page, rejected a stale offset after acknowledgement and stopped a resumed reader after one page. These are Hadoop client counters on a loopback service. Actual HTTP requests can include retries.

The following review covers specific project advisories and runtime assumptions. Production admission still requires a current inventory and scan of transitive libraries, shaded dependencies, native libraries, wheels and container images.

* The [pgJDBC security record](https://jdbc.postgresql.org/security/) includes 42.7.13 in affected releases for authentication policy and short stream handling. `799c7ad` pins [42.7.15](https://jdbc.postgresql.org/changelogs/2026-11-23-42.7.15-release/) including the later JDBC escape parsing fix. This is dependency hardening. The review did not establish exposure of these journal statements.
* The [Apache Arrow advisory list](https://security.apache.org/projects/arrow/) covers C++ IPC file prefetch and Parquet KMS handling in older distributions. The delivery helper uses Flight streams. It does not open IPC files or configure Parquet decryption. `e4388ce` pins PyArrow 26.0.0 for the packaged Python client and preserves 19.0.1 only as a separate CI compatibility check. The Python lock covers CPython 3.12 on x86-64 Linux. It does not change Spark's JVM Arrow version.
* [Spark's security model](https://spark.apache.org/security.html) does not isolate untrusted users inside a shared driver. Operation capabilities protect the gateway's supported API. Separate engine identities, namespaces and data permissions remain necessary where tenants are mutually untrusted.

## Implementation and remaining acceptance gates

The retained fork adds run and term credentials, renewal of surviving predecessors, and authenticated worker reads. The Spark exchange checks mapper winners, encrypted frame metadata and the sealed reducer proofs. The [protocol diagram](architecture.md#cross-application-celeborn-reads) shows the trust boundaries. Drain older operations and keep their exact releases available. The new client, master and worker form one deployment unit.

Commit references are on `spark-driver-ha-3.5.8`. Each production gate below remains open until it is verified in the intended environment.

| Area | Changes and repository evidence | Required before wider rollout |
| --- | --- | --- |
| Build and release | `7c9705d`, `43d1628`, `c480881`, `ee1b52c` isolate jobs, validate the unprivileged container, pin optimized fork sources, checksum artifacts, compare tarballs and cache parent POMs. | Preserve signed binaries and SBOMs, audit runtime vulnerabilities and licenses, verify provenance independently, rebuild twice from cold caches. Three tarballs built from one shared fork bundle do not establish independent bit reproducibility of the native toolchain. |
| Transport | `d00bd9b`, `99fe9be`, `301738d`, `9e115f3`, `08a709c`, `2229367`, `add19a6` preserve UUID, exact SQL, principal, cursor and immutable result across the [delivery protocols](sql.md). | Verify delegated identity, discovery, routing and pool isolation with the real Kyuubi deployment. Prepared statements, transactions, mutable session state and arbitrary Flight SQL APIs are outside the recoverable contract. Stock ADBC cannot acknowledge application consumption. Downstream commits must deduplicate by request and page. |
| PostgreSQL | `71cfb97`, `533a6ca`, `fac0a8b`, `77953b4`, `76c13bf`, `96dc932`, `87f46cf` add migrations, bounded pools, lock-after-wait time checks, batched range retrieval and atomic result publication. | Follow the [replication requirements](postgresql.md). Prove acknowledged WAL survives every supported promotion and the old writer is fenced. Size pools for renewals under load. Seals still serialize on attempt counters. Test repeated promotions, connection exhaustion, slow commits, contention and deadlocks under realistic load. |
| Interactive execution | `49f0a75`, `9d98daf`, `a17c9e2`, `78c7a9d` add provisional and shuffle-only streaming, bounded Arrow packs and manifests, single-use small read plans, selective input opening and one checked object stream across adjacent Flight pages. | Measure actual client time to first row, large rows, skewed partitions, slow clients and burst traffic. Durable delivery still waits for full publication. A stream retry discards partial output. A result over the configured bounds fails. |
| Replay | `b7d4430`, `a7911c7` restrict parser, expression and input resolution, bind analyzed settings and compare retries with stock Spark. | Qualify production SQL, partition changes, Iceberg deletes, AQE variants and native fallback. Unsupported order-sensitive operations, UDFs, limits, offsets and windows require ordinary routing. Immutable Parquet is a storage guarantee. A matching path, length and mtime cannot detect every replacement. |
| Tenant capacity | `49f0a75`, `1e3d697` bound admission, lease threads, producers and result groups. Failure paths drain admitted work. | Exercise fleet-wide recovery storms, fairness and cancellation at target load. Enforce CPU, native memory, storage and bandwidth quotas externally. Process admission is insufficient isolation for mutually untrusted tenants. |
| Shuffle | `8338c8a`, `8ed6d59`, `44c6e79` and `4dbbb2d` bind retained reads to their producer, authenticate the new term and check worker proofs. | Qualify real master elections, quorum loss, delayed heartbeats, worker and replica loss, internal service isolation and long-running native memory use. A lost final copy requires replay. |
| Iceberg | `9ebb383`, `3bd61c2`, `afec064`, `962bded` verify the elected WAP source and tag on catalog retries, avoid provisional tags and test independent snapshot pins. | Exercise the deployed Polaris and Iceberg versions, token renewal, vended credentials, expiration, deletes, schema and partition evolution, concurrent reconciliation and all catalog failure windows. Only single-table staged append is eligible. No multi-table snapshot guarantee or recoverable MERGE, UPDATE, DELETE or overwrite. |
| Kubernetes | `92562e4`, `81582a7`, `c720db0` guard delayed ownership, check controller UIDs and exercise [Job recovery](kubernetes.md) on two workers. | Verify real node, zone, network, API, scheduling and image failures, executor OOM, eviction and stale workloads under overlapping incidents. Measure work lost, recovery time and resource release for each. |
| Lifecycle | `5865cf1` protects fetches against expiry, compacts the journal, preserves losing writer keys, includes scheduled cleanup and an [S3 lifecycle example](s3.md). | Schedule maintenance per trust domain, drain late writers, test denied deletes and multipart failure. Audit READY and blocked runs, abandoned stages, tag expiry and stranded worker files. Permanent deduplication consumes a run tombstone per ID. No automatic safe purge of arbitrary historical IDs is assumed. |
| Security | `f65d43b`, `49f0a75`, `9e115f3`, `a17c9e2`, `1e2dca5` bind frames and operation identities, encrypt SQL registrations and require server-selected interactive table grants. | Validate end-to-end TLS, IAM, RBAC, principal delegation, key rotation and recovery with historical keys. Audit event log redaction and policy revocation. Loopback transports and fixture credentials are test-only. |
| Performance | `81582a7`, `442166e`, `a618181` measure client time to first row, per-query CPU, process memory, latency, throughput, recovery and pack bytes. | Replay actual worksheets, ingestion, large joins and heavy scans at tenant concurrency and the expected 10,000 to 1 mix. Measure independent driver/executor resources, S3 requests, network costs and tail latencies. No 20-million-table catalog or production traffic was available. |
| Operations | `6eb95f9`, `ef3df54`, `43f3b02`, `79c73f3` document migration and rollback, export Prometheus and Spark SQL metrics, and provide alerts and a dashboard. | Verify authenticated scrapes, alert routing and data retention. Rehearse rollback with in-flight operations and unresolved appends. Correlate tenant metrics through secured traces without unbounded Prometheus labels. |

## Promotion procedure

1. Pin the runtime, fork revisions, image digest, keys and policy. Install [journal schema version 3](postgresql.md) with a separate migrator. Restrict the runtime role and validate synchronous failover before enabling traffic.
2. Set up [Kubernetes](kubernetes.md), [object storage](s3.md), [catalog permissions](iceberg.md), [SQL routing](sql.md) and [monitoring](operations.md#shared-engine-telemetry) in a separate staging namespace. Keep privileged cleanup, raw storage and development transports inaccessible to clients.
3. Replay read-only traffic in shadow mode against the same immutable snapshots. Compare typed row multiplicities and published cursor behavior. Capture the actual query mix and incident costs. Exercise the open gates above before authorizing the associated features.
4. Measure the four latency statistics relative to the same deployment with recovery off. Reject rollout for any workload class exceeding 10% on any statistic. Also compare CPU, memory and request counts. Record the observed time to first row separately from the Spark action.
5. Use the [canary and rollback procedure](operations.md#canary-and-rollback). Stop new admissions on a mismatch. Preserve the original schema, keys, policies, old binaries and committed outputs through drain. Never restore a stale journal over live work or resolve an uncertain append by resubmitting under a fresh ID.
