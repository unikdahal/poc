# Spark driver recovery qualification

**Release decision — staging only.** Keep general interactive traffic on the existing engine. Start with a small set of expensive, replayable reads on authenticated hybrid or archive storage. A replacement can reuse a committed range. It cannot inherit a running Spark task. On a query with no reusable exchange, the replacement can repeat all the work. Shared production rollout and automated write recovery still need the qualifications below.

## What the tests establish

The [original image failure](https://github.com/unikdahal/poc/actions/runs/49382836039) at `146b589` involved both H2 hostname lookup and inaccessible Celeborn service classes. UID 185 could not traverse a private staging directory. The launcher now binds H2 on loopback for this fixture, and the release build checks permissions and both service entry points. The [first corrected run](https://github.com/unikdahal/poc/actions/runs/49397730853) and [expanded integration run](https://github.com/unikdahal/poc/actions/runs/50125410784) passed. The [later gateway failure](https://github.com/unikdahal/poc/actions/runs/50127837499/job/154567042709) was HTTP 429 resolving a Maven parent POM. The [gateway rerun](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657907) executed all six tests. All **15 jobs** in [the corrected workflow](https://github.com/unikdahal/poc/actions/runs/52038178558) passed, including the comparison of three independently packaged distributions. A failed test is never retried as a dependency download.

The entries below identify particular jobs. A job's success does not certify other suites or a different commit. Logs and Actions artifacts have finite retention. Preserve the selected release, checksum, source commit, build inputs, test output and image digest in the deployment system before rollout.

| Drill | Observed result | Boundary |
| --- | --- | --- |
| [Synchronous PostgreSQL promotion](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657810) | Term 2 retained eight sealed maps and rejected stale publication. The 3,709 ms interval includes an intentional 3,100 ms lease wait. | Two PostgreSQL processes with physical replication. The old writer was stopped before promotion. |
| [Process failure and database fault injection](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657880) | A brief DB outage retained term 1. Driver loss reused ranges. A frozen driver lost ownership. Corruption blocked replay before explicit repair. Dropping a COMMIT reply left one publication. Sixteen duplicate ACK attempts advanced the cursor once. | Standalone Spark processes and disposable PostgreSQL. This does not simulate a split-brain primary. |
| [ADBC with Flight SQL](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657899) | Provisional execution created no journal or result objects. The stock client discarded 19 provisional rows and restored 10,000. Repeating ACK 0 left 5,904 rows. Automatic reconnect survived a driver death during submission and a second death before ACK. The callback observed 10,000 unique rows. | Separate loopback JVMs. Discovery came from the test resolver. One consumer per UUID. |
| [Routed ADBC through Kyuubi](https://github.com/unikdahal/poc/actions/runs/52039270589/job/160904067494) | The first Spark engine died during execution. The second published once under term 2. After both engines and the first Flight server stopped, a second Flight server resumed all 10,000 rows across three acknowledged pages. | Two Kyuubi engine processes, two independent Flight processes, PostgreSQL and a shared local directory. Test-only loopback authentication and discovery. The [16-job run](https://github.com/unikdahal/poc/actions/runs/52039270589) passed. |
| [Kyuubi](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657848) | Real Thrift clients opened sessions on a replacement engine with a stable request and fresh transport handle. | Binary frontend and Spark backend in the same engine process. The production routing tier remains untested. |
| [Planner and SQL differential](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657845) | Spark without the extension and two protected attempts agreed on schemas and row multisets for 18 cases, including 12 seeded randomized queries. The second attempt produced zero new maps where the first produced seals. AQE skew and dynamic pruning ran separately. | Seed 358, small integer and nullable data. Equal-key output order is unspecified. This suite does not establish arbitrary SQL equivalence. |
| [Concurrent native and row exchange](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657887) | Two tenants reused the same client UUID with different expressions, sorted output and verified independent sums. The protected broadcast query also passed. | Functional concurrency test, two local Spark cores. |
| [Object storage](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657831) and [authenticated hybrid](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657841) | The separate S3A job exercised all five tests including the endpoint-dependent case skipped by generic Maven runs. Authenticated replacement read durable packs from the prior term. | Moto and a loopback Celeborn deployment. No transfer of a worker credential. |
| [Polaris and Iceberg](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657863) | A pinned read preserved 11 while the current sum became 42. Append reconciliation handled concurrent activity and a missing database publication after catalog success. | Iceberg 1.10.2 and Polaris 1.7.0, loopback OAuth and a file warehouse. |
| [Image](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657825) and [two-worker kind](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657843) | The unprivileged image ran the release. The replacement ran on the other worker in 37.13 seconds from observed failure to success. It reused two sealed maps and produced the remaining six. The orphan cleanup drill retained the live owner's executor. | Worker containers share one host. Real node and zone failure remain separate drills. |

## What checkpointing costs

The [optimized benchmark at c480881](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657829) used Spark 3.5.8 with the pinned Comet 1.2.0 and Celeborn 0.7.0 forks, JVM/in-process Spark `local[2]`, loopback PostgreSQL and Celeborn, and local files for packs. Stock used the native Comet shuffle without HA. Each mode started a fresh JVM and ran three warmups followed by 20 timed aggregations of one million Parquet rows across 4,096 groups. Every trial verified group sums and counts. The timer covers planning through collection, including admission, input identity, durable decisions and closing the recovery client where used. It excludes process startup, ADBC transport and final Arrow delivery. The service's existing 90 ms transport time is outside this measurement.

| Mode | Median ms | p50 ms | p95 ms | p99 and p99.9 ms | Serial queries/s | Process CPU median ms | Peak RSS KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Stock | 368.686 | 366.629 | 528.346 | 565.377 | 2.575 | 480 | 763,432 |
| Retained | 545.640 | 540.389 | 607.759 | 671.670 | 1.867 | 700 | 1,232,784 |
| Archive | 576.325 | 575.360 | 669.942 | 690.798 | 1.751 | 775 | 886,680 |
| Hybrid | 563.824 | 559.192 | 610.992 | 723.080 | 1.779 | 760 | 856,508 |

The median averages the two middle samples. Percentiles use nearest rank. Both upper percentiles equal the maximum with 20 samples, which is insufficient for a tail SLO. Peak RSS is a process high-water mark across all trials. CPU and RSS do not include the external services.

Five additional trials per protected mode deliberately changed terms after collection and before publication. Each replacement reused all 40 maps across its five trials. These were warm, same-JVM retries. Detection, scheduling, cold start, authentication and endpoint discovery can dominate real recovery time.

| Mode | Extra fresh time vs stock | Interrupted setup median | Warm retry median | Time saved vs fresh stock | Fully sealed retries per fresh execution to break even |
| --- | ---: | ---: | ---: | ---: | ---: |
| Retained | 176.95 ms (+48.0%) | 505.45 ms | 179.03 ms | 189.66 ms | 0.93 |
| Archive | 207.64 ms (+56.3%) | 527.36 ms | 100.40 ms | 268.29 ms | 0.77 |
| Hybrid | 195.14 ms (+52.9%) | 458.44 ms | 99.58 ms | 269.11 ms | 0.73 |

Divide extra fresh time by the time saved on a fully reusable retry for this diagnostic. It assumes equal failure detection cost and ignores differences in work before interruption. It is a time threshold, not a failure rate prediction. Partial reuse can make the economics worse. The measurements argue against universal HA for queries this small.

Archive and hybrid each recorded 8,848,112 bytes in 28 packs over 20 samples, three warmups and five interrupted setups. That is 316,004 bytes per fresh execution. Retained mode wrote zero packs but still consumed Celeborn resources. One pack may incur multiple storage operations. A financial ROI needs actual billed requests, storage time, worker replication, inter-zone bytes, service CPU, incident frequency and customer impact. No cloud savings can be inferred from local pack counts.

## Time to first row

The [ADBC job at 8b64ded](https://github.com/unikdahal/poc/actions/runs/52039827568/job/160905818786) alternated provisional and durable reads of a single-partition 10,000-row range, three warmups and 20 samples per mode. Timings start immediately before DB-API execute on a new connection and finish after the first row or all rows have reached Python. Every trial verified all values. Provisional reads wrote no result objects. Each durable read produced one pack. These measurements precede the adjacent-page stream optimization.

| Mode | Execute p50 | First row p50 | First row p95 | First row p99 and p99.9 | Complete p50 | Complete p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Provisional | 8.45 ms | 27.93 ms | 36.64 ms | 43.52 ms | 49.97 ms | 59.28 ms |
| Durable | 86.93 ms | 98.22 ms | 301.82 ms | 315.95 ms | 124.52 ms | 322.23 ms |

The fixture uses the local Spark Flight producer, H2 on disk, local result files and loopback TCP. It excludes downstream ACKs, the Kyuubi hop and production authentication. These figures compare delivery policies. A production overhead estimate needs the same client, network, real engine and catalog with HA off and on.

## PostgreSQL cost and contention

The [journal job at 962bded](https://github.com/unikdahal/poc/actions/runs/52039038153/job/160903315807) used a disposable PostgreSQL server on the runner, 16 callers, a five-connection pool and a restricted database role. The first 256 batch admissions included pool and JVM startup. Median admission was 4.912 ms, p95 was 279.305 ms and p99 was 305.949 ms. This is a material cold-start risk. The batch test completed 482 admissions and publications per second.

A separate warm phase completed 1,024 register, publish and ACK cycles at 1,706 cycles/s. Durations include connection checkout and commit. They use short fixed payloads. They exclude Spark, object storage, encryption of the SQL, replication latency and client delivery.

| Warm phase | p50 ms | p95 ms | p99 ms | p99.9 ms |
| --- | ---: | ---: | ---: | ---: |
| Admit and register | 1.528 | 12.150 | 20.658 | 30.285 |
| Publish manifest and page count | 1.615 | 12.310 | 21.645 | 37.124 |
| Acknowledge one page | 0.786 | 7.675 | 13.991 | 23.400 |

The [test](../src/test/scala/org/apache/spark/sql/ha/PostgresJournalIT.scala) also dropped PostgreSQL replies **after** the server emitted COMMIT for publication and acknowledgement. Repeating earlier ACKs preserved the cursor. Thirty-two concurrent cancellation and publication races ended in one complete result or a cancellation without a visible manifest. The same run checked concurrent duplicate range seals and stale-owner rejection. Repeat with production-size payloads and synchronous replicas before setting capacity.

## Delivery storage and dependency review

The [S3A drill at 555d543](https://github.com/unikdahal/poc/actions/runs/52040567386/job/160908186889) published three pages in one Arrow pack. Three independent reads recorded three metadata requests and three stream opens. Reading the same bytes through the Flight delivery cursor recorded one metadata request and one stream open. The test compared every page, rejected a stale offset after acknowledgement and stopped a resumed reader after one page. These are Hadoop client counters on a loopback service. Actual HTTP requests can include retries.

The following review covers specific project advisories and runtime assumptions. Production admission still requires a current inventory and scan of transitive libraries, shaded dependencies, native libraries, wheels and container images.

* The [pgJDBC security record](https://jdbc.postgresql.org/security/) includes 42.7.13 in affected releases for authentication policy and short stream handling. `799c7ad` pins [42.7.15](https://jdbc.postgresql.org/changelogs/2026-11-23-42.7.15-release/) including the later JDBC escape parsing fix. This is dependency hardening. The review did not establish exposure of these journal statements.
* The [Apache Arrow advisory list](https://security.apache.org/projects/arrow/) covers C++ IPC file prefetch and Parquet KMS handling in older distributions. The delivery helper uses Flight streams. It does not open IPC files or configure Parquet decryption. `e4388ce` pins PyArrow 26.0.0 for the packaged Python client and preserves 19.0.1 only as a separate CI compatibility check. The Python lock covers CPython 3.12 on x86-64 Linux. It does not change Spark's JVM Arrow version.
* [Spark's security model](https://spark.apache.org/security.html) does not isolate untrusted users inside a shared driver. Operation capabilities protect the gateway's supported API. Separate engine identities, namespaces and data permissions remain necessary where tenants are mutually untrusted.

## Implementation and remaining acceptance gates

Commit references are on `spark-driver-ha-3.5.8`. Each production gate below remains open until it is verified in the intended environment.

| Area | Changes and repository evidence | Required before wider rollout |
| --- | --- | --- |
| Build and release | `7c9705d`, `43d1628`, `c480881`, `ee1b52c` isolate jobs, validate the unprivileged container, pin optimized fork sources, checksum artifacts, compare tarballs and cache parent POMs. | Archive signed binaries and SBOMs, audit runtime vulnerabilities and licenses, verify provenance independently, rebuild twice from cold caches. Three tarballs built from one shared fork bundle do not establish independent bit reproducibility of the native toolchain. |
| Transport | `d00bd9b`, `99fe9be`, `301738d`, `9e115f3`, `08a709c`, `2229367`, `add19a6` preserve UUID, exact SQL, principal, cursor and immutable result across the [delivery protocols](sql.md). | Verify delegated identity, discovery, routing and pool isolation with the real Kyuubi deployment. Prepared statements, transactions, mutable session state and arbitrary Flight SQL APIs are outside the recoverable contract. Stock ADBC cannot acknowledge application consumption. Downstream commits must deduplicate by request and page. |
| PostgreSQL | `71cfb97`, `533a6ca`, `fac0a8b`, `77953b4`, `76c13bf`, `96dc932`, `87f46cf` add migrations, bounded pools, lock-after-wait time checks, batched range retrieval and atomic result publication. | Follow the [replication requirements](postgresql.md). Prove acknowledged WAL survives every supported promotion and the old writer is fenced. Size pools for renewals under load. Seals still serialize on attempt counters. Test repeated promotions, connection exhaustion, slow commits, contention and deadlocks under realistic load. |
| Interactive execution | `49f0a75`, `9d98daf`, `a17c9e2`, `78c7a9d` add provisional and shuffle-only streaming, bounded Arrow packs and manifests, single-use small read plans selective input opening and one checked object stream across adjacent Flight pages. | Measure actual client time to first row, large rows, skewed partitions, slow clients and burst traffic. Durable delivery still waits for full publication. A stream retry discards partial output. A result over the configured bounds fails. |
| Replay | `b7d4430`, `a7911c7` restrict parser, expression and input resolution, bind analyzed settings and compare retries with stock Spark. | Qualify production SQL, partition changes, Iceberg deletes, AQE variants and native fallback. Unsupported order-sensitive operations, UDFs, limits, offsets and windows require ordinary routing. Immutable Parquet is a storage guarantee. A matching path, length and mtime cannot detect every replacement. |
| Tenant capacity | `49f0a75`, `1e3d697` bound admission, lease threads, producers, archives and result groups. Failure paths drain admitted work. | Exercise fleet-wide recovery storms, fairness and cancellation at target load. Enforce CPU, native memory, storage and bandwidth quotas externally. Process admission is insufficient isolation for mutually untrusted tenants. |
| Shuffle | `f65d43b`, `0beb956`, `496eca2` check winning attempts, frame metadata and sequences, open the manager for fully retained reads and reject unsupported credential reuse. | Use authenticated archive or hybrid. Server-side authenticated lease transfer and revocation are absent in the pinned release. Validate master quorum loss, worker loss and replication shortfall, native memory and buffer lifetimes under prolonged faults. Encryption and decoding can copy bytes. |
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
4. Use the [canary and rollback procedure](operations.md#canary-and-rollback). Stop new admissions on a mismatch. Preserve the original schema, keys, policies, old binaries and committed outputs through drain. Never restore a stale journal over live work or resolve an uncertain append by resubmitting under a fresh ID.
