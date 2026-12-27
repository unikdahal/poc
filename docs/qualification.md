# Spark driver recovery qualification

**Release decision — staging only.** Keep general interactive traffic on the existing engine. Start with a small set of expensive, replayable reads on authenticated hybrid or archive storage. A replacement can reuse a committed range. It cannot inherit a running Spark task. On a query with no reusable exchange, the replacement can repeat all the work. Shared production rollout and automated write recovery still need the qualifications below.

## What the tests establish

The [original image failure](https://github.com/unikdahal/poc/actions/runs/49382836039) at `146b589` involved both H2 hostname lookup and inaccessible Celeborn service classes. UID 185 could not traverse a private staging directory. The launcher now binds H2 on loopback for this fixture, and the release build checks permissions and both service entry points. The [first corrected run](https://github.com/unikdahal/poc/actions/runs/49397730853) and [expanded integration run](https://github.com/unikdahal/poc/actions/runs/50125410784) passed. The [later gateway failure](https://github.com/unikdahal/poc/actions/runs/50127837499/job/154567042709) was HTTP 429 resolving a Maven parent POM. The [gateway rerun](https://github.com/unikdahal/poc/actions/runs/52038178558/job/160900657907) executed all six tests. All **18 jobs** in [the expanded release workflow](https://github.com/unikdahal/poc/actions/runs/52120435893) passed, including the comparison of independently packaged distributions, Celeborn RPC tests and authenticated direct archive recovery. A failed test is never retried as a dependency download.

The entries below identify particular jobs. A job's success does not certify other suites or a different commit. Logs and Actions artifacts have finite retention. Preserve the selected release, checksum, source commit, build inputs, test output and image digest in the deployment system before rollout.

| Drill | Observed result | Boundary |
| --- | --- | --- |
| [Synchronous PostgreSQL promotion](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946738) | Term 2 retained eight sealed maps and rejected stale publication. The 3,519 ms interval includes an intentional 3,100 ms lease wait. | Two PostgreSQL processes with physical replication. The old writer was stopped before promotion. |
| [Process failure and database fault injection](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946712) | A brief DB outage retained term 1. Driver loss reused ranges. A frozen driver lost ownership. Corruption blocked replay before explicit repair. Dropping a COMMIT reply left one publication. Sixteen duplicate ACK attempts advanced the cursor once. | Standalone Spark processes and disposable PostgreSQL. This does not simulate a split-brain primary. |
| [ADBC with Flight SQL](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946685) | Provisional execution created no journal or result objects. The stock client discarded 19 provisional rows and restored 10,000. Repeating ACK 0 left 5,904 rows. Automatic reconnect survived a driver death during submission and a second death before ACK. The callback observed 10,000 unique rows. | Separate loopback JVMs. Discovery came from the test resolver. One consumer per UUID. |
| [Routed ADBC through Kyuubi](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946706) | The first Spark engine died during execution. The second published once under term 2. After both engines and the first Flight server stopped, a second Flight server resumed all 10,000 rows across three acknowledged pages. | Two Kyuubi engine processes, two independent Flight processes, PostgreSQL and a shared local directory. Test-only loopback authentication and discovery. |
| [Kyuubi](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946798) | Real Thrift clients opened sessions on a replacement engine with a stable request and fresh transport handle. | Binary frontend and Spark backend in the same engine process. The production routing tier remains untested. |
| [Planner and SQL differential](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946720) | Spark without the extension and two protected attempts agreed on schemas and row multisets for 18 cases, including 12 seeded randomized queries. The second attempt produced zero new maps where the first produced seals. AQE skew and dynamic pruning ran separately. | Seed 358, small integer and nullable data. Equal-key output order is unspecified. This suite does not establish arbitrary SQL equivalence. |
| [Concurrent native and row exchange](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163948533) | Two tenants reused the same client UUID with different expressions, sorted output and verified independent sums. The protected broadcast query also passed. | Functional concurrency test, two local Spark cores. |
| [Object storage](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946697) and [authenticated hybrid](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946839) | The separate S3A job exercised all five tests including the endpoint-dependent case skipped by generic Maven runs. Authenticated replacement read durable packs from the prior term. | Moto and a loopback Celeborn deployment. No transfer of a worker credential. |
| [Direct archive and authenticated spill](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946783) | Overflow opened a manager and used authenticated workers. With the normal bound, eight winning maps fit into one encrypted S3A pack. The replacement read all eight after driver and worker loss with the source unavailable. It produced zero maps and no new pack. | Real Spark executor process, loopback Celeborn and Moto. This proves recovery after seal. Loss before seal still costs the unfinished generation. |
| [Polaris and Iceberg](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946744) | A pinned read preserved 11 while the current sum became 42. Append reconciliation handled concurrent activity and a missing database publication after catalog success. | Iceberg 1.10.2 and Polaris 1.7.0, loopback OAuth and a file warehouse. |
| [Image](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946857) and [two-worker kind](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946729) | The unprivileged image ran the release. The replacement ran on the other worker in 34.16 seconds from observed failure to success. It reused two sealed maps and produced the remaining six. The orphan cleanup drill retained the live owner's executor. | Worker containers share one host. Real node and zone failure remain separate drills. |

## What checkpointing costs

The [release benchmark at f2ffb97](https://github.com/unikdahal/poc/actions/runs/52120435893/job/161163946737) times planning through collection for an aggregate of one million Parquet rows, eight input files, eight shuffle partitions and 4,096 keys. Each mode ran in its own Spark 3.5.8 JVM with two local cores, native Comet 1.2.0, loopback Celeborn 0.7.0 and PostgreSQL, and local POSIX checkpoint storage. Each mode ran five warmups and 40 timed queries. Every trial checked all group sums and counts. Protected trials include a new request, manifest, journal, seal, output digest, publication and teardown. The client’s existing 90 ms transport cost, session creation, catalog traffic, S3 and Arrow delivery are outside this timer.

Original stock uses the original Celeborn fork at `3a696bb4`. The CI gate requires protected and ordinary **median, mean, p95 and sample maximum** to stay within 10% of that control. The updated control uses `1d79f64` and the same 1 ms polling interval as the HA client. Use that comparison to isolate recovery overhead after the common RPC improvements. With 40 trials the nearest-rank p99 and p99.9 both equal the largest sample. They provide little information about production tails.

| Mode | Median ms | Mean ms | p95 ms | Max ms | Median vs original | Median vs updated | Serial queries/s | Median CPU ms | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original stock | 286.31 | 305.50 | 413.53 | 485.92 | 0.0% | +120.0% | 3.27 | 315 | 730 |
| Original, 1 ms polling | 243.01 | 247.45 | 287.88 | 308.10 | -15.1% | +86.8% | 4.04 | 340 | 698 |
| Retained | 204.01 | 208.88 | 263.01 | 291.45 | -28.7% | +56.8% | 4.79 | 475 | 965 |
| Archive | 200.08 | 207.89 | 275.35 | 280.52 | -30.1% | +53.8% | 4.81 | 495 | 921 |
| Hybrid | 196.33 | 202.55 | 255.14 | 276.20 | -31.4% | +50.9% | 4.94 | 485 | 1324 |
| Direct archive | 126.81 | 138.70 | 188.14 | 206.36 | -55.7% | -2.5% | 7.21 | 330 | 855 |
| Updated, HA off | 130.12 | 134.70 | 178.96 | 193.60 | -54.6% | 0.0% | 7.42 | 360 | 752 |
| Ordinary, extension loaded | 124.72 | 128.55 | 170.68 | 188.16 | -56.4% | -4.1% | 7.78 | 335 | 958 |
| Archive, receipt read | 182.05 | 189.56 | 258.25 | 276.08 | -36.4% | +39.9% | 5.28 | 465 | 955 |
| Hybrid, receipt read | 183.16 | 190.53 | 236.81 | 240.77 | -36.0% | +40.8% | 5.25 | 445 | 924 |

The original-stock CI gate passed in every mode. With the updated engine as the control, direct archive passed this run at −2.55% median, +2.97% mean, +5.13% p95 and +6.59% maximum. Ordinary execution also passed. Worker-backed retained, archive and hybrid did not. Even with receipt reads, archive and hybrid cost roughly 40% extra at median on this query.

Wall time, per-process CPU and peak process RSS describe the local engine. They exclude the separate database and shuffle service processes. The [benchmark](../bin/benchmark) prints individual samples, nested phase timers and the four overhead comparisons. Results vary across runners. The [earlier run at a021c12](https://github.com/unikdahal/poc/actions/runs/52118493851/job/161157769914) measured direct archive at +9.71% median, +13.13% mean, +19.75% p95 and +10.88% maximum against the updated control. Meeting the original gate alone cannot certify a 10% overhead ceiling on an already optimized fleet.

### Two sessions in one shared engine

A separate comparison alternates which session runs first. The ordinary session uses the normal native Comet shuffle. The protected session writes a new encrypted pack each time. These are consecutive requests, with no other tenants competing for resources. The engine uses the updated client throughout. Each pair checks that the parent keeps its native shuffle setting and that both sessions release their query scope.

| Shared engine | Median ms | Mean ms | p95 ms | Max ms | Median CPU ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| HA off | 100.99 | 110.55 | 159.63 | 195.81 | 275.00 |
| Direct archive | 109.60 | 115.53 | 161.95 | 181.62 | 270.00 |
| Difference | +8.5% | +4.5% | +1.5% | -7.2% | -1.8% |

**Repeatability is still an open gate.** Two earlier paired runs recorded [16.92% median, 11.32% mean and 12.62% p95](https://github.com/unikdahal/poc/actions/runs/52119061955/job/161159672761) and [14.65% median, 14.30% mean and 7.97% p95](https://github.com/unikdahal/poc/actions/runs/52120259012/job/161163394112). The latter used the same direct path. The next code change fixed cancellation in worker registration. A [documentation-only repeat](https://github.com/unikdahal/poc/actions/runs/52157985052/job/161284164636) measured +11.27% median, +8.39% mean, +1.01% p95 and +2.65% maximum in the shared engine. Ordinary and direct queries passed the four statistics in separate JVMs. Variance between hosts and JVMs matters when interpreting the 8.52% result. The [first run with direct packet decoding](https://github.com/unikdahal/poc/actions/runs/52159092938/job/161287723268) measured +17.49% median, +22.15% mean, +29.22% p95 and +15.16% maximum on the shared engine. The direct path in separate JVMs recorded +2.05% median and +101.18% maximum against the updated control. This run predates grouping the replay and root pins. The packet optimization alone did not resolve the tail latency problem. Require repeated passes with representative traffic on dedicated hardware before recommending the policy broadly.

The [earlier benchmark failure](https://github.com/unikdahal/poc/actions/runs/52118805977/job/161158742202) required and forbade the same inline read. `1611621` separates the two modes and checks both.

### Recovery benefit and cost

Five additional trials per protected mode interrupted publication after collect and changed terms. Each new attempt had to reuse every sealed map and produce zero new maps. These are warm retries in the same JVM. The interruption cost below excludes detection, rescheduling and process startup. The retry includes reading history and comparing outputs.

| Mode | Maps reused | First attempt ms | Warm retry ms | Extra fresh ms vs updated | Retry savings ms vs updated | Fully reusable retries per fresh query to break even |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Retained | 40/40 | 177.83 | 99.67 | +73.9 | +30.4 | 2.43 |
| Archive | 40/40 | 165.31 | 73.30 | +70.0 | +56.8 | 1.23 |
| Hybrid | 40/40 | 170.14 | 77.14 | +66.2 | +53.0 | 1.25 |
| Direct archive | 40/40 | 112.95 | 66.94 | -3.3 | +63.2 | 0.00 |
| Archive, receipt read | 40/40 | 176.98 | 80.98 | +51.9 | +49.1 | 1.06 |
| Hybrid, receipt read | 40/40 | 163.56 | 81.94 | +53.0 | +48.2 | 1.10 |

The diagnostic divides the positive median fresh-query penalty by the median time saved on a fully reusable retry relative to restarting on the updated stack. It assumes equal failure detection costs. It is a time threshold. Real incident frequency, the point of failure and partial reuse determine whether it is attainable. Do not assign a monetary return without billing data.

Direct archive wrote 15,800,200 bytes in 50 packs including warmups and interrupted setups, or 316,004 bytes per fresh request. It skipped the worker copy on this bounded query. Archive and hybrid also wrote the worker copy. Retained wrote zero packs and requires the original worker data. Extrapolating to S3 requires measured requests per pack, replication, storage duration, cross-zone traffic, cluster CPU and native memory. Retained-only recovery lacks authenticated credential transfer in this fork.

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

The performance changes preserve the following recovery boundaries.

| Change | Retained guarantee |
| --- | --- |
| `d43e65d`, `5c972d6`, `bda52b6` | The pinned RPC completion path and concurrent registration still wait for mapper acknowledgements and exact worker winners. The manager starts with the Spark class loader. `f2ffb97` preserves the producer failure when the registration wait is interrupted. |
| `c9a40ce`, `caa4fb9`, `1049e35`, `bc2d62c`, `a7e1b65`, `1611621` | Small native exchanges can avoid worker readback. Direct archives can also avoid a worker copy. Both require a verified durable pack and committed seal before consumption. |
| `4816c17`, `79a982f`, `90772e3`, `2d83b36` | PostgreSQL publication checks ownership and conflicts. Dataset actions own their execution ID. RDD consumers retain explicit SQL tracking. |
| `ac0bd9f`, `a021c12`, `d1f0e05` | Local file creation preserves checksums and permissions. Snapshot inventory checks digest compatibility. Durable Flight saves two IPC copies with byte-for-byte wire checks. |
| `80f780c`, `d22b73a`, `bcb77a0` | Benchmarks compare both original and updated controls, isolate manifest and admission costs and measure alternating execution in a shared JVM. |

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
4. Measure the four latency statistics relative to the same deployment with recovery off. Reject rollout for any workload class exceeding 10% on any statistic. Also compare CPU, memory and request counts. Keep direct archives opt-in for small bounded shuffles. Disable `spark.ha.directArchive`, `spark.ha.inlineRead` or `spark.ha.overlapRegistration` for new runs to roll back the individual optimizations. Set `spark.ha.inlineArchiveBytes=0` to restore distributed verification for every archive.
5. Use the [canary and rollback procedure](operations.md#canary-and-rollback). Stop new admissions on a mismatch. Preserve the original schema, keys, policies, old binaries and committed outputs through drain. Never restore a stale journal over live work or resolve an uncertain append by resubmitting under a fresh ID.
