# Spark 3.5.8 driver high availability for Celeborn batch jobs

**Target architecture for Spark SQL and DataFrame batch execution**

**Status.** This is the original design study. The [current implementation and diagrams](docs/architecture.md) use encrypted, independently verified shared-storage checkpoints to survive loss of Celeborn. The master retention protocol and general external sink connectors below remain alternatives for future work. Use the [operations guide](docs/operations.md) for deployment.

**Decision.** Give a batch run a durable identity that outlives its Spark driver. When the driver dies, automatically launch a fresh Spark application. Where the new plan needs a shuffle that the run has already committed, read the original Celeborn partitions directly. Spark never schedules the tasks upstream of that read. The design works even if every original executor disappears.

The unit of recovery is a **sealed exchange**. An exchange redistributes rows between stages. Its seal records which computation produced the rows, which map attempts won, where every reducer can read its data, and how long Celeborn will protect it. A shuffle becomes a recovery point only after Spark and Celeborn agree on those facts and the run records the seal durably.

| Question | Contract |
| --- | --- |
| What survives a driver loss? | The submitted work, pinned inputs, completed steps, usable seals and the decision to publish output. |
| What restarts? | The JVM, SparkContext, scheduler, executors, planning and work beyond the nearest usable seals. The client follows one run ID across attempts. |
| What if only part of the first shuffle finished? | For large, stable inputs, seal separate map ranges as independent physical shuffles. Only unfinished or lost ranges have to run again. With a single unsealed shuffle, the whole producer can repeat. |
| What if no valid recovery point exists? | Recompute from pinned inputs if the run's replay policy permits it. A strict run pauses before an unexpected full rescan. No mechanism can recover intermediate results that were never preserved. |
| What changes are required? | A batch supervisor and run store, changes to Spark Core and SQL, and Celeborn client, master and worker support for retention and reads across application attempts. |

[Recovery example](#1-what-the-second-driver-does) · [Source evidence](#2-what-the-source-establishes) · [Failover](#3-ownership-and-failover) · [Sealing](#4-turning-a-shuffle-into-a-recovery-point) · [Spark integration](#5-how-spark-skips-the-work) · [Partial progress](#6-surviving-a-crash-during-the-first-large-shuffle) · [Output safety](#7-publishing-batch-output-once) · [Failure drills](#8-failure-drills-and-release-criteria) · [Delivery plan](#9-implementation-order-and-extension-points)

## 1. What the second driver does

Consider an aggregation over a large fact table joined to a dimension. The letters identify shuffle outputs. The cross marks the driver failure.

```text
        fact snapshot ── filter ── A ──┐
                                       ├── join ── C ── aggregate ── × ── publish
  dimension snapshot ── project ── B ──┘

   A, B and C sealed       read C ── aggregate ── publish
   only A and B sealed     read A + read B ── join ── C′ ── aggregate ── publish
   A lost, B still valid   scan fact + read B ── join ── C′ ── aggregate ── publish
```

Start at the output and walk toward the inputs. At the first valid seal on each path, stop. **A healthy C remains usable even if A has expired.** The input identities that establish C's meaning are durable. Reading C has no physical dependency on A. If C later proves unreadable, try A and B independently. This is why the run keeps more than a single “last completed stage” number.

The acceptance test for the first line is exact. Kill the driver and all executors, deny the replacement access to the original **data files** while allowing pinned metadata reads, then require the correct output, zero input scan tasks and zero producer tasks for A, B and C. A fast restart by itself proves nothing about saved work.

## 2. What the source establishes

The baseline is [Apache Spark 3.5.8][spark] at `5a48a37b` and [Apache Celeborn 0.7.0][celeborn] at `90d79ff9`. The latter's Spark 3.5 build selects Spark 3.5.8 and Scala 2.12.18. The deployed Celeborn version is unknown. Verify its writer, commit, authentication and cleanup paths before implementation. The repository's [existing version selection][poc-version] and [local Spark Connect launcher][poc-local] use Spark 3.5.10 in local mode.

| Observed behavior | Design consequence |
| --- | --- |
| [SparkContext][context] creates the schedulers. [DAGScheduler][dag] keeps active jobs and stages in memory. [JobWaiter][waiter] holds a promise and calls a driver function. [RDD][rdd] marks context and dependencies transient. | Persist a replayable batch request and its completed work. A scheduler snapshot cannot restore arbitrary application code suspended in a call to Spark. |
| [The executor backend][disconnect] exits on driver disassociation. [Executor][heartbeat] can independently exit after heartbeat failures. [Kubernetes executor pods][k8s] can have a driver pod owner reference. | Make replacement independent of executor survival, driver addresses and cluster-manager attempt IDs. |
| [ShuffleMapStage][available] checks counts in the map output tracker. [DAGScheduler][map-finish] obtains map statistics from that tracker. [A Celeborn writer][writer] calls `mapperEnd` and constructs a Spark `MapStatus` with the executor's block manager ID. | A Spark stage can look complete while storage is still committing. Restoring executor addresses would not give a Celeborn reader the files it needs. |
| [SparkShuffleManager][manager] creates a driver-side lifecycle manager, may fall back to Spark sort shuffle, and puts its endpoint into the handle. [SparkUtils][ids] derives application identity and resolves shuffle IDs. [LifecycleManager][mapping] maintains the physical mapping for stage reruns. | Record the actual provider and physical ID selected by the writer. A fresh Spark shuffle ID, a reused application name or an old handle cannot identify a safe read. |
| [The last mapper][mapper-end] queues `StageEnd` and receives a success reply. [Final commit][final-commit] marks the stage ended even on the data-loss path. [The file-group response][groups] checks data loss separately and includes attempts and failed batches. | **Neither mapper success nor the stage-end flag proves recoverability.** A positive final commit, complete winners and a frozen read manifest are required. |
| [Application shutdown][app-stop] can send `ApplicationLost`. [Master timeout and worker heartbeats][timeout] can expire shuffles. [App loss][lost] removes registrations and application metadata. [Workers][cleanup] then clean files. | A retained shuffle needs a lifetime independent of the driver heartbeat, including after a clean shutdown. |
| [The V2 write path][write] collects messages, invokes callbacks and finally calls `BatchWrite.commit`. [OutputCommitCoordinator][occ] arbitrates task attempts. | Recovering the shuffle leaves a separate problem at the sink. A driver can die after the sink commits but before the caller learns the outcome. |

Everything below is proposed behavior. Names for records and operations describe contracts to build.

## 3. Ownership and failover

```text
 Submit / status / cancel ─────► HA run store ◄──── replicated supervisors
                                │      ▲                   │
             request, steps and │      │ fenced updates    │ launch / replace
             output decisions   │      │                   ▼
                                │      └──────────── Spark driver, term t
                                │                         │
                                ▼                         ▼
                         output publisher          fresh executors
                                │                    │          │
                         committed result     read old seals   write new shuffles
                                                     │          │
                                         Celeborn masters + workers
                                         retention, manifests, bytes
```

The **run store** is a replicated transactional metadata store supporting conditional updates, unique keys and consistent reads. Large immutable objects live in shared durable storage under content digests. Store their length, format version and digest in metadata. The run store owns decisions. Celeborn owns shuffle bytes and retention. No per-task status stream goes through the run store.

### Admission

1. The submitter supplies an idempotency key. Atomically create one tenant-scoped run with an immutable request digest. Repeating a key with different content is an error. Acknowledge submission only after the request and metadata are durable.
2. Persist an ordered set or DAG of named batch steps. A step specifies its inputs, bound parameters, pinned application and library artifacts, relevant configuration, expected output and sink policy. Support submitted SQL and a deterministic DataFrame entry point that can rebuild a named step. Keep large intermediate values in durable storage.
3. Resolve source versions once and retain them for the retry window. For a table snapshot, bind table identity and snapshot, including delete semantics. For files, bind immutable object versions, exact splits and partition values. Reopening “latest” on retry would silently change the job. Reject a protected step if its input cannot be pinned.
4. Classify every exchange and output before scheduling. Expose estimated protected input bytes, the first expected recovery point and exclusions. A strict submission can require protection for the expensive path. Streaming, arbitrary side effects in user code, uncaptured session state and transparent JVM or Python stack continuation are outside this contract.

### One authority per run

Two or more supervisors in separate failure domains watch nonterminal runs. A supervisor claims a launch using a conditional update, creates a unique attempt token and starts a driver through a cluster-specific launcher. The driver exchanges that token once for a lease bound to its own instance. If the launcher dies between recording and creating an attempt, another supervisor reconciles the recorded launch ID with the cluster before retrying. A duplicate launch cannot activate twice.

| Durable record | Minimum contents |
| --- | --- |
| Run | Tenant, run ID, request digest, state, strictly increasing term, owner instance, store-time lease deadline, retry budget, cancellation revision |
| Attempt | Term, launch ID, assignment deadline, application and attempt IDs, observed health, exit reason and recovery report |
| Step | Stable step ID, dependency result digests, input bindings, active execution revision, state and final output reference |
| Exchange | Step, computation and layout descriptors, generation, physical producer identity, seal digest, expiry, validation state and fallback reason |
| Publication | Step, stable commit ID, immutable output digest, expected target version, decision and verified sink receipt |

**Fencing rule.** A term is a monotonically increasing ownership number. Every driver change to protected progress checks run, owner, term, live lease, step revision and allowed prior state in the same transaction. Use the store's clock. On lost contact the driver stops scheduling and requesting publication. A paused JVM can still wake up and compute. It can write only to its own temporary namespace. It cannot make those bytes visible, overwrite a seal, delete retained data or publish output. Drivers hold no final-output or force-delete credential.

On confirmed termination or lease expiry, claim the next term atomically and revoke the old assignment. Launch a fresh application with a new Spark and Celeborn writer identity. Never share those identities across terms. The replacement loads the run, resolves any pending publication first, skips committed steps, renews retained data and plans the first unfinished step. Supervisors replenish standby capacity and retire old applications asynchronously. A warm launcher can preload artifacts and a JVM without constructing a second active SparkContext for the run.

Use a test profile of 5 s renewals, a 20 s lease and a 60 s launch deadline. These are design inputs to measure. A hung scheduler also needs detection. Renew health only when an independent probe gets a response from the scheduler event loop or a registered planning or publication phase within its budget. A long-running executor task by itself is healthy. Bound retries across terms, back off repeated infrastructure failures and stop on deterministic user errors. Quorum loss suspends ownership changes and new publication decisions. An already authorized external commit may still finish.

**Replay policy.** Before the first task of a replacement, report which source splits the plan will reopen and why. Default to automatic recovery for the unfinished part of the plan. In strict mode, if every previously protected input would be scanned again, enter `REPLAY_BLOCKED` and preserve the run for repair or explicit authorization. Reapply this rule on each fallback. A transient lookup failure waits for the store. A confirmed missing seal permits the planner to try its parents.

For example, term 7 seals C and loses its connection. Term 8 takes over, reads C under a new grant and stages output. Term 7 wakes up and attempts to commit. Its conditional update fails because the run is at term 8. If term 7 had already won the publication decision before the takeover, term 8 would reconcile that decision and skip the computation entirely.

## 4. Turning a shuffle into a recovery point

### Identity has three layers

| Layer | What must match |
| --- | --- |
| Computation | Tenant, run and step, bound input versions, normalized producer tree, expression arguments and types, output column order and nullability, effective SQL semantics, code and library digests |
| Layout | Partitioning expressions bound by column position, hash semantics, reducer count, row encoding, serializer and codec versions, encryption key reference, supported reader features. Range-level reuse also needs the exact map input layout. |
| Physical generation | Celeborn cluster ID, original app unique ID, **resolved** Celeborn shuffle ID, immutable generation nonce and manifest digest. Spark stage, shuffle and task IDs are recorded for diagnosis within the producing attempt. |

Build a versioned descriptor from an allowlist of understood operators. Normalize ephemeral expression IDs to their input positions. Preserve literals, join sides, casts, null behavior, session time zone, ANSI settings, filters and source versions. Bind nondeterministic values once at submission where possible. Decline reuse for unknown operators, unversioned UDFs, order-sensitive results, partition-dependent expressions or unresolved dynamic pruning. A digest indexes candidates. Compare the complete descriptors before accepting one. [Spark's canonical plan and semantic hash][canonical] alone do not encode the run's pinned external inputs.

Start with Spark SQL row shuffles using hash or single partitioning and a supported Celeborn writer. Detect [actual sort-shuffle fallback][register] and mark that exchange unprotected. Exclude range and round-robin initially. [Range bounds can require a sampling job and round-robin depends on map partition identity][partitioning]. A future adapter can persist the actual bounds and prove compatibility.

### Seal protocol

Each producer gets a new generation. The driver records its intent before launching tasks. The Celeborn adapter binds the physical ID when the writer resolves it, including stage reruns. A replacement or invalidated generation never writes into an old shuffle key.

1. **Collect Spark evidence.** Extend protected map results with a writer receipt containing the resolved physical shuffle ID, generation and Celeborn encoded attempt. At [map status registration][map-accept] associate the receipt with Spark's accepted task and map index. Keep one winner per map. Freeze the winners, map count, reducer byte estimates and runtime statistics when all maps are present. Persist a small ready record referencing this immutable evidence. Do the I/O off the scheduler event loop.
2. **Collect Celeborn evidence.** After [all in-flight commits drain and data-loss checks pass][final-commit], freeze the full reducer file groups and [winning mapper vector][winners] under a consistent generation. Include split locations, peer relationships, storage descriptors, file identity and lengths, map bitmaps, failed-batch exclusions, expected integrity metadata and explicit empty reducers. Export the underlying data before any Spark broadcast wrapping or cleanup. A mutable lifecycle-manager cache is insufficient.
3. **Join the evidence.** Require identical physical generation, map and reducer counts and one matching winner per map. [Celeborn encodes stage attempt and task attempt together][encoded]. Compare that encoding, never the Spark task ID alone. The first mapper accepted by Celeborn can differ from the task Spark credits. Decline the seal on disagreement. Start with speculation disabled for protected producers, and still check retries. Reject missing files, pending commits, unknown coverage or an unverified empty partition.
4. **Protect the bytes.** Store the immutable manifest, verify its digest and ask Celeborn to retain the exact generation. Require worker confirmation for every referenced file or verified replica and a durable retention receipt from the master quorum. Freeze the generation against writes, including late tasks. Hold producer cleanup until success or explicit abandonment. A complete zero-map result has a typed empty descriptor and needs no physical files.
5. **Accept once.** A fenced transaction records the evidence digest, manifest digest and retention receipt against the expected generation. **This transaction is the recovery boundary.** Only then report a protected exchange complete and unblock its consumers. A strict run stops on a failed seal. A best-effort run can proceed with an explicit coverage gap.

Spark and Celeborn evidence can arrive in either order. The driver may die between any two steps. The replacement can finish acceptance of an orphan only when both immutable proofs were recorded under the previous authorized generation, the physical hold is live, and the replacement revalidates them under its own term. Otherwise it abandons that generation. A lost acceptance reply is resolved by reading the exact key and digest. If a hold expires between recording and use, the grant check fails before the first read.

Keep manifests in immutable pages indexed by reducer range. Store the winner vector once per physical shuffle and refer to it by digest. Fetch only the required location pages. A seal adds metadata and retention time without copying the shuffle payload. Budget for mapper entries, reducer statistics, physical file locations and failed-batch records. Avoid a dense mapper-by-reducer matrix in the run store.

### Retention that survives the writer

Extend the Celeborn master's [replicated metadata commands][ratis] and [snapshot path][snapshot] with a compact per-generation retention record. Keep full manifests outside the Raft log. Log a provisional hold **before** normal cleanup can claim the files, then confirm it after worker verification. A generation already marked for deletion cannot be resurrected. A provisional hold times out if promotion never completes.

- **Separate lifetimes.** The supervisor renews accepted holds, including during driver replacement. Readers acquire bounded leases. Renew early enough to cover driver detection, relaunch, repeat failures and an operational margin. Pin source snapshots and decryption keys for the same window. Losing a renewal makes the seal suspect. Fresh opens require a current grant.
- **Cover every deletion path.** Preserve held keys through [single and batch unregister][unregister], app loss, worker heartbeat expiry and [remote directory sweeps][dfs]. Protect files against [direct slot destruction][destroy] and [worker directory cleanup][local-clean]. Serialize retain versus deletion at the master. Have workers persist a hold or revalidate with the current master before deletion, including after restart. Reject old queued cleanup messages for held files. A resumed old driver may release its writer reference only.
- **Release deliberately.** A trusted reconciler releases after terminal run state or explicit retirement and reader drain. Reference counts include reused exchanges and other readers. Expiry has a finite upper bound for abandoned runs. Charge retained bytes to a tenant quota. A quota failure is visible before promising protection. Physical loss can still invalidate a hold.
- **Isolate reads.** Mint short-lived read-only grants scoped to the tenant, run, current reader, original physical key, generation and digest. Add verification to both [single and batch stream opens][auth]. Never copy the dead driver's credentials. Preserve applicable transport and data encryption. Keep key references in manifests and resolve them through the authorized reader. Deny unsupported combinations before adoption.

These changes require a capable Celeborn cluster. Negotiate capabilities across master, worker and client versions. An older component must cause an explicit exclusion or strict admission failure. Extending the heartbeat timeout alone cannot reconstruct the lost metadata or prevent explicit unregister.

## 5. How Spark skips the work

The replacement builds a fresh plan against the pinned inputs. Before executing the producer, replace a matching exchange with a **read-only exchange** backed by its seal. The original subtree remains available as a recovery recipe outside the executable children. A sealed read has no parent shuffle dependency, no writer and no synthetic executor locations. Apply this rule with adaptive query execution (AQE) enabled or disabled.

| Integration point | Proposed change |
| --- | --- |
| [Non-adaptive preparation][prepare] and [SparkPlan.prepare][prepare-tree] | Visit exchanges top down after distribution is established and before reuse, eager child preparation or execution. Substitute a leaf with the current output attributes and validated distribution. Preserve expression remapping for [reused exchanges][reuse]. |
| [AQE stage creation][aqe] | Look up the exchange before recursing into its child, on initial planning and [replanning][replan]. On a hit create a fresh query stage with the current logical link. Materialization completes from stored statistics through the normal [AQE completion loop][aqe-loop]. This lets AQE reconsider downstream choices. |
| [ShuffleExchangeLike][exchange] and [ShuffleQueryStageExec][query-stage] | Implement the exchange contract with a metadata-only child for the adaptive wrapper. Supply mapper count, reducer count, origin, advisory size, runtime statistics and a fresh statistics ID. Its execution and partition-spec reads use a parentless RDD. Never evaluate the original `inputRDD` or call [`submitMapStage`][submit] for a hit. |
| [AQE partition reads][specs] and [skew optimization][skew] | Initially support full reducers and contiguous coalesced reducer ranges. Preserve the reducer byte vector for coalescing and Spark's absent statistics for zero maps. Gate local and skew rules **before** they require map-level locations or sizes. For coupled join inputs choose compatible specs together. Reject unsupported partial reads or replan safely. |
| [Celeborn reader][reader] and [input stream][stream] | Use a dedicated read-only client for the original physical key. Supply immutable locations, winning attempts and failed batches from the manifest. Open fresh streams, preserve filtering, deduplication, decoding and metrics. Use no old lifecycle-manager RPCs, cached broadcast handles or writer-side rerun callbacks. |

**Two correctness traps.** [The current client][empty] can return an empty stream for unknown IDs or absent locations. The retained reader accepts an empty reducer only when all winning writers together attest to zero payload for it. Missing or disabled integrity data disqualifies the seal. [Integrity validation][integrity] can call the original lifecycle manager at end of stream. Redirect that check to the retained expected metadata. Require byte and checksum agreement for complete reads, and verify file identity and integrity for every consumed block. Exclude early-stop or partial reads that cannot be verified. Map size estimates are planning hints only.

**Read failure.** Retry a verified peer of the same immutable file first. If both copies fail, report a typed failure with the generation and reducer. Stop the affected step attempt, fence its revision and discard uncommitted output. Mark the failed generation unusable. Replan from the original recipe with that generation excluded. Keep unrelated seals and independently complete descendants. Do not inject a fetch failure for a synthetic shuffle into a scheduler that has no such map stage. Bound retries by generation and run. Authorization failures halt for remediation.

**Adaptive plan drift.** Capture the producer descriptor before child stages become opaque and its realized layout when sealing. Carry the descriptor through replacements. Re-evaluate eligibility after every adaptive rewrite. If the new plan changes the producer semantics or partitioning, descend to the next matching boundary. The design never forces a broadcast, a partition count or an old join strategy solely to obtain a hit.

### Keep the scheduler responsive

For a protected producer add a pending-seal state after the last eligible map. The scheduler event loop freezes the evidence and a bounded worker pool performs the remote calls. Post a completion event with generation, stage attempt and map-output revision back to the loop. Discard stale replies after cancellation, an invalidation or a new attempt. Recheck physical completeness before accepting the event.

Keep physical map availability separate from permission to consume. Use the same consumption check for [parent discovery][parents], [already available map jobs][already], [zero missing tasks][zero] and [normal stage completion][finish]. Two concurrent jobs sharing the same generation join one pending operation. A pending producer stays scheduled without launching more maps. Only an accepted seal or an explicit best-effort waiver releases its consumers. A retry must invalidate the pending generation in the run store before assigning another one. A late acknowledgement cannot overwrite that transition. Keep listener events out of the commit path. [The listener queue can drop events][queue].

## 6. Surviving a crash during the first large shuffle

A single final commit can leave hours of work unprotected. For expensive scan-to-hash exchanges, split the **input map partitions** into fixed, disjoint ranges. Each range produces an independent Celeborn shuffle with the same reducer layout. Each goes through the entire seal protocol. This gives partial progress without reading an open file or combining competing attempts of the same map.

**Worked example.** A pinned scan has 8,192 input partitions. The planner chooses 16 ranges of 512 maps with at most two ranges in flight. The driver fails with 13 ranges sealed, two running and one unstarted. The next attempt skips 6,656 input partitions. It schedules 1,536, including 512 that never ran. At most 1,024 previously started map partitions can be repeated due to this failure if the seals remain valid. Actual time and bytes saved depend on partition sizes.

1. Persist the ordered split manifest, range boundaries and reducer contract **before** starting the first range. The input adapter must reproduce exactly the same partition-to-split assignment. A changed split order invalidates partial reuse even when a whole exchange could still be valid.
2. Submit a distinct map-stage job per range with a narrow dependency on just its parent splits. [PartitionPruningRDD][prune] shows the parent mapping and the local renumbering. Record the mapping from local map index to original split. Exclude plans where renumbering changes semantics. Limit concurrency and include sealing in that limit.
3. For reducer *r*, read *r* once from every accepted range with that range's own mapper vector and deduplication scope. Concatenate the decoded row iterators before downstream aggregation or sorting. Preserve multiplicity. Sum per-reducer statistics across ranges. Reject gaps, overlaps, differing layouts or two winners for one range. Consumers start only after a complete cover is committed.
4. Once complete, store the ordered list of range seals as one exchange manifest. On loss of one range rebuild just that range if the exact split proof still holds. All readers of a step see the same immutable manifest revision.

This mode trades more registrations, files, commits and reducer opens for a smaller repeat window. Restrict it initially to large, independent file-scan producers. Cap the number of ranges by a measured file and open-stream budget. Use one range for ordinary exchanges. A narrow job with no shuffle needs a durable step output or a deliberately inserted materialization boundary to gain the same protection. Report that gap at admission.

## 7. Publishing batch output once

Task computation can repeat. The run must decide **which output becomes visible** once. The first supported sink is immutable staged data with a manifest pointer read through the run store. Readers never list attempt directories to infer success.

| Transition | Required behavior |
| --- | --- |
| Running → staged | Tasks write immutable files under step, term, revision and attempt. Persist an ordered manifest with one winning task output per required partition, counts, lengths and digests. Task callbacks must have no externally visible effects. |
| Staged → decided | Check the current lease, revision, cancellation and expected destination version. Atomically choose one manifest for a stable commit ID derived from tenant, run and step. Term is deliberately absent from the commit ID. |
| Decided → committed | For the first sink, install the visible pointer and complete the step in that same transaction. For an external sink, a separate publisher can apply only the chosen manifest, using a sink-enforced idempotency key and conditional target version. Record a verifiable receipt. |
| Committed → next step | Bind successors to that exact output. A replacement returns the same receipt and skips all work for this step. |

Cancellation competes with the decision in the same store. If cancellation wins, invalidate outstanding attempts and release staged output after a grace period. If the decision wins, finish reconciling it and cancel only future steps. Never report a decided write as rolled back.

For an external sink, if the publisher dies after the commit request, query the sink by commit ID and verify the manifest digest. Retry only the identical decision through an idempotent interface. A conflict or unverifiable outcome enters **NEEDS_RECONCILIATION**. Never blindly append, overwrite, abort or rerun the step. Generic V1 and V2 sinks, arbitrary JDBC writes and user callbacks do not get an exactly-once guarantee. An adapter must demonstrate staging, fencing or immutable decisions, outcome lookup and cleanup safety before automatic write recovery is enabled.

## 8. Failure drills and release criteria

Run on separate driver, executor and Celeborn processes. Compare each result with a failure-free run over the same snapshots, checking schema, row multiplicities, nulls, ordering where specified and the final destination version. Use scan instrumentation and task launch records to measure work avoided independently of the recovery service's own counters.

| Injected failure | Required observation |
| --- | --- |
| Kill the driver before the last mapper, after mapper acknowledgement, during final commit and after a data-loss stage end | No unfinished generation is consumed. Previously sealed branches survive. |
| Kill after the hold, before acceptance, or after acceptance with a lost reply | Adopt only a fully evidenced hold or retry that producer. One accepted record per generation. Orphans expire. |
| Kill driver and executors after C, wait beyond normal application expiry, then kill the replacement | Both replacements read C with fresh identities. Zero covered producer tasks and no RPC to the original lifecycle manager. |
| Freeze the old driver, partition it from the store, promote a replacement, resume the old driver and invoke shutdown | Old progress, publication and deletion attempts fail. Temporary bytes are isolated. The new reader finishes. |
| Lose a master leader, restore a snapshot, race delayed unregister and worker cleanup with active reads | Held keys remain protected. Deletion wins only before retention or after final release. Verify retained and released disk usage. |
| Delete one replica, then all replicas. Corrupt a file, truncate a manifest or omit one nonempty reducer | Use a verified peer or invalidate the generation and replan. No missing partition is silently treated as empty. |
| Change a snapshot, filter, bound literal, hash key, codec or column order. Reuse the same numeric shuffle ID in another run | Reject mismatched candidates. Pinned inputs never roll forward. Cross-tenant reads fail. |
| Exercise empty data, retried maps, differing winners, exchange reuse, AQE on and off, coalesced joins and unsupported skew reads | Same output as the reference. No phantom map status or access to an absent tracker entry. |
| Kill at 13 of 16 ranges, reorder splits, or deliberately overlap two ranges | Exact skip count in the stable case. Incompatible range sets cannot publish a combined result. |
| Crash before and after the publication decision, lose the sink reply, race cancel and retry submission | One run per request key and one visible outcome per step. Unknown external outcomes stop safely. |

### Operations and cost

Give operators one timeline per run. For each attempt show the term, failure, lease acquisition, launch, plan, first verified read and completion. For each exchange show the chosen generation, covered source splits, hold deadline, retained bytes and reason for a miss. Distinguish `UNSEALED`, `PLAN_MISMATCH`, `EXPIRED`, `DATA_LOST`, `UNSUPPORTED` and `ACCESS_DENIED`. Never silently convert an outage of the metadata service into a full rescan.

Measure recovery time from failure injection to the first useful read or task. Break it into detection, ownership transfer, application start, planning and validation. Measure repeated input bytes separately from work that had never started. Count each original split once, even when stages are shared. Track seal latency, extra worker disk occupancy, reducer opens, abandoned holds and end-to-end overhead relative to identical unprotected jobs.

Proposed release gates are zero incorrect results, zero duplicate visible commits, zero covered producer launches on a valid hit, and no leaked holds after expiry plus a cleanup cycle. Initial performance targets are p95 under 60 s to useful work with warm capacity and at most 5% median failure-free overhead for whole exchanges. Benchmark range mode separately. These are targets to test, with no benchmark results claimed.

## 9. Implementation order and extension points

1. **Prove Celeborn survival first.** Write one shuffle, seal it, terminate the producer and its lifecycle manager, let application cleanup run and read it from a different authenticated application. Include a retried mapper, an empty reducer, a failed primary and verified cleanup. Stop here if the original lifecycle manager is still required.
2. **Prove Spark can skip a producer.** Use one pinned scan, one hash exchange, fresh executors and a manifest sink. Demonstrate the data-file denial test. Add the scheduler barrier, shared-stage races, cancellation and non-adaptive execution before expanding the plan allowlist.
3. **Prove automatic failover.** Add redundant supervisors, leases, execution revisions, publication reconciliation and repeated failures. Exercise application death independently from node death. Run in observation mode first, recording candidate hits while computing normally. Enable reads on a small set of verified jobs.
4. **Expand coverage.** Qualify adaptive execution, then map ranges and multi-step workflows. Gate each storage layout, source and sink on its own fault tests. Disable new reuse by switching off admission, drain live holds and decisions, then roll back components in reverse dependency order.

Keep five contracts separate. A **launcher** replaces an attempt. A **source adapter** pins and reopens data. An **execution adapter** identifies equivalent work and replaces the producer. A **shuffle provider** seals, grants reads, validates, renews and releases. A **sink adapter** stages, publishes and reconciles. Spark SQL and Celeborn are the first implementations. Other backends, selected RDD actions with explicit replay contracts and live executor adoption can extend these contracts independently.

**Why this boundary.** A supervised restart alone discards completed computation. A live standby that depends on adopting executors still needs a recovery path after losing the entire application. Durable exchange reads solve that harder failure first. Once the no-rescan tests pass, executor adoption can reduce interruption and save in-flight tasks without becoming a prerequisite for correctness.

[spark]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/pom.xml#L25-L34
[celeborn]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/pom.xml#L1594-L1609
[poc-version]: https://github.com/unikdahal/poc/blob/b49d66a64b130f311af0877f3734bc120b5659ec/scripts/local-up.sh#L59-L63
[poc-local]: https://github.com/unikdahal/poc/blob/b49d66a64b130f311af0877f3734bc120b5659ec/harness/common.py#L359-L368
[context]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/SparkContext.scala#L570-L602
[dag]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L145-L173
[waiter]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/JobWaiter.scala#L30-L64
[rdd]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/rdd/RDD.scala#L82-L98
[disconnect]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/executor/CoarseGrainedExecutorBackend.scala#L259-L267
[heartbeat]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/executor/Executor.scala#L1233-L1253
[k8s]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/deploy/k8s/features/BasicExecutorFeatureStep.scala#L244-L271
[available]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/ShuffleMapStage.scala#L80-L96
[map-finish]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2606-L2614
[writer]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client-spark/spark-3/src/main/java/org/apache/spark/shuffle/celeborn/HashBasedShuffleWriter.java#L382-L403
[manager]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client-spark/spark-3/src/main/java/org/apache/spark/shuffle/celeborn/SparkShuffleManager.java#L153-L251
[ids]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client-spark/spark-3/src/main/java/org/apache/spark/shuffle/celeborn/SparkUtils.java#L136-L165
[mapping]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/scala/org/apache/celeborn/client/LifecycleManager.scala#L990-L1099
[mapper-end]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/scala/org/apache/celeborn/client/LifecycleManager.scala#L933-L964
[final-commit]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/scala/org/apache/celeborn/client/commit/ReducePartitionCommitHandler.scala#L196-L262
[groups]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/scala/org/apache/celeborn/client/commit/ReducePartitionCommitHandler.scala#L462-L502
[app-stop]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/scala/org/apache/celeborn/client/ApplicationHeartbeater.scala#L154-L186
[timeout]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/master/src/main/scala/org/apache/celeborn/service/deploy/master/Master.scala#L711-L769
[lost]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/master/src/main/java/org/apache/celeborn/service/deploy/master/clustermeta/AbstractMetaManager.java#L182-L187
[cleanup]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/worker/src/main/scala/org/apache/celeborn/service/deploy/worker/Worker.scala#L818-L849
[write]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/WriteToDataSourceV2Exec.scala#L376-L413
[occ]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/OutputCommitCoordinator.scala#L174-L200
[canonical]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/QueryPlan.scala#L563-L624
[register]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client-spark/spark-3/src/main/java/org/apache/spark/shuffle/celeborn/SparkShuffleManager.java#L213-L251
[partitioning]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala#L274-L324
[map-accept]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1933-L1965
[winners]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/scala/org/apache/celeborn/client/commit/ReducePartitionCommitHandler.scala#L327-L379
[encoded]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client-spark/common/src/main/java/org/apache/spark/shuffle/celeborn/SparkCommonUtils.java#L65-L75
[ratis]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/master/src/main/java/org/apache/celeborn/service/deploy/master/clustermeta/ha/StateMachine.java#L175-L220
[snapshot]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/master/src/main/java/org/apache/celeborn/service/deploy/master/clustermeta/ha/StateMachine.java#L251-L295
[unregister]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/master/src/main/java/org/apache/celeborn/service/deploy/master/clustermeta/AbstractMetaManager.java#L138-L163
[dfs]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/master/src/main/scala/org/apache/celeborn/service/deploy/master/Master.scala#L1152-L1201
[destroy]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/worker/src/main/scala/org/apache/celeborn/service/deploy/worker/Controller.scala#L739-L799
[local-clean]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/worker/src/main/scala/org/apache/celeborn/service/deploy/worker/storage/StorageManager.scala#L737-L776
[auth]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/worker/src/main/scala/org/apache/celeborn/service/deploy/worker/FetchHandler.scala#L144-L369
[prepare]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala#L436-L465
[prepare-tree]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala#L286-L299
[reuse]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/Exchange.scala#L36-L85
[aqe]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L514-L562
[replan]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L716-L740
[aqe-loop]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala#L276-L352
[exchange]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala#L43-L87
[query-stage]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala#L180-L226
[submit]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala#L137-L185
[specs]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala#L185-L233
[skew]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/ShufflePartitionsUtil.scala#L365-L394
[reader]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client-spark/spark-3/src/main/scala/org/apache/spark/shuffle/celeborn/CelebornShuffleReader.scala#L398-L435
[stream]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/java/org/apache/celeborn/client/read/CelebornInputStream.java#L855-L904
[empty]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/java/org/apache/celeborn/client/ShuffleClientImpl.java#L2014-L2075
[integrity]: https://github.com/apache/celeborn/blob/90d79ff96ed26d3ce9ccac0b0d4f653601d73c23/client/src/main/java/org/apache/celeborn/client/read/CelebornInputStream.java#L780-L808
[parents]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L765-L781
[already]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1380-L1389
[zero]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L1674-L1693
[finish]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L2501-L2530
[queue]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/scheduler/AsyncEventQueue.scala#L152-L171
[prune]: https://github.com/apache/spark/blob/5a48a37b2dbd7b51e3640cd1d947438459556cc6/core/src/main/scala/org/apache/spark/rdd/PartitionPruningRDD.scala#L35-L68
