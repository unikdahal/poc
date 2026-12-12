# Executing untrusted Python on a shared Spark engine

## Decision and trust boundary

Keep Spark SQL planning, table authorization, shuffles and Arrow ownership in the trusted engine. Run each registration in a fresh, separately constrained gVisor container on the executor's Linux node. The executor needs neither privilege nor Docker access. Only a trusted host broker can create containers. The cost is an image startup per task and physical invocation plus IPC copies. This is a proof of concept for evaluating that trade-off.

```text
Authenticated Kyuubi session
  └─ Spark parser, analyzer and physical planner
       └─ executor task
            ├─ Spark or Comet child → RunnerReader → Spark or Comet parent
            └─ Worker → launch.py ── Unix control socket ── host broker → Docker + runsc
                │                                                      │
                └──── IPC stdin, result stdout and diagnostic stderr ───┘
                                                           isolated Python process
```

The platform owns session identity, module registration, image builds, trusted configuration and service policy. Tenant code, its dependencies, native extensions, subprocesses, logs and every byte of its reply are untrusted. Assume the operator prevents arbitrary JVM execution, alternate Python features, shell commands, direct launcher access and unauthorized table or cache access. Sharing an engine with users allowed to run arbitrary Spark jobs under the executor identity would violate these assumptions. The broker trusts the executor's assertion of tenant identity on its private socket. Only that identity should be able to connect.

A sandbox cannot guarantee availability of a shared JVM, scheduler, kernel or hardware. This implementation bounds individual workers and reserves per-tenant worker slots. Spark fair scheduling, per-tenant query limits, admission control, node headroom, storage and result quotas, log access controls, runtime patching and a security review remain deployment responsibilities. For tenants requiring independent failure domains, put workers on dedicated nodes or VMs and consider separate engines.

## From SQL to a physical pipeline

[RunnerExtensions](src/main/scala/org/apache/spark/sql/lc/RunnerExtensions.scala) wraps the parser's tree, so quoted strings and comments are never searched for SQL fragments. It replaces the two unresolved function nodes with one typed, unevaluable call before catalog resolution. The exact two-part identifier selects a [session registration](src/main/scala/org/apache/spark/sql/lc/Registry.scala). Catalyst resolves the original scalar children, field access, types and coercions. A check rule revalidates tenant and registration metadata on analyzed plans, including global temporary views.

The extraction rule handles a projection with its immediate filter as one scope. It visits filter calls first and traverses expression children before parents. A map of canonical calls to generated attributes reuses identical invocations. It adds projections for computed arguments and keys, replaces calls with struct attributes and prunes unneeded columns. Zero arguments expand to the original child output before temporary aliases are introduced. A summary replaces the relation with its keys and result. Equivalent key expressions are rebound to those attributes. An unrelated sibling after reduction is an analysis error.

For the first [example query](README.md#example-queries), the conceptual bottom-up plan is

```text
Range
Project(id, id * 2 AS a)
Evaluate(m.score, args=[a], pass=[id]) → id, result
Filter(result.valid)
Project(id, upper(result.label), result.x + 10)
```

A three-level nested expression builds three ordered evaluation nodes. An outer stage starts only as its child produces data. No process is reused across registrations, even inside a single package. Different dependency sets use different image IDs. Budget for all simultaneously live stages when assigning slots. Deduplication is per query scope and task attempt. A row function runs once per chunk and a summary once per group. Spark retries, speculation, multiple actions and recomputation can repeat execution. Functions should tolerate repeats and avoid externally visible side effects.

[RunnerExec](src/main/scala/org/apache/spark/sql/lc/RunnerExec.scala) requests clustered distribution and ascending ordering on all keys. Spark can insert an exchange and spillable sort. An unkeyed summary requests a single partition, which can be a bottleneck. An ungrouped row function retains the child's partition boundaries. No order across rows is promised without SQL ORDER BY. Within a row-function chunk the envelope preserves sibling positions. A function returning deliberately permuted values can still produce a semantically wrong answer.

[RunnerReader](src/main/scala/org/apache/spark/sql/lc/RunnerReader.scala) holds a current batch, a copied comparison key, output and temporary projected vectors. It compares nulls, binary and UTF-8 contents, decimals, canonical NaNs and signed zero by Spark-compatible values. Consecutive chunks belonging to one key feed one Python iterator. The worker drains a group even if the function returns early. One group can span many input batches. The JVM never constructs a list of groups or a full group of rows. A Python function that materializes its iterator can still exhaust its own cgroup. Empty grouped input emits nothing. Empty unkeyed input calls the summary once.

## Columnar execution and ownership

* Comet 1.2 recognizes the operator through `CometContribScanMarker` and a `CometSink` placeholder. Its parent pulls the reader through `CometNativeArrowSource` and the Arrow C Stream interface. This separates native execution blocks without inserting rows at the boundary. Spark can fall back independently for unsupported expressions, sorts or shuffles.
* Comet input arrives through `executeColumnar`. Compatible plain vectors use Arrow transfer pairs to retain slices. Validity alignment and variable-width offsets can require copies. Only the projected arguments cross the sandbox boundary. The guest fast path requires null-free supported primitive vectors and full bitmap bytes. For dictionary, nullable, nested, short or incompatible input, the Comet column writer builds new vectors and the runner clears fixed-width null slots. It never mutates the source buffers.
* A Spark vectorized reader owns its reusable batch. The runner copies columns before advancing it. Spark inserts a row-to-columnar transition for row children and a columnar-to-row transition for row consumers. Comet-disabled execution still uses Comet's shaded Java Arrow library. [CometBridge](src/main/java/org/apache/spark/sql/lc/CometBridge.java) calls the actual shaded JVM descriptors. The reader callback adapter accounts for the unrelocated generic Scala signature in 1.2.0. Retest against each new Comet build.
* Argument roots close after synchronous IPC writes. Pass-through output has its own transferred or copied references before the input advances. Comet input batches close on advance or cleanup. The reader replaces the output root each time because closing a Spark struct can remove its child vectors. A C stream consumer retains its exported references independently. Reply buffers are released after vectors take their own references, including on exceptions.
* Comet's task-scoped reader factory handles Spark task completion and the allocator. Releasing the reader closes the current output, input and worker. The native stream release callback and task completion cover short reads. Tests compare the shared Comet allocator before and after native multi-batch and early-limit execution. This check cannot detect every native, kernel or Python memory leak.

## Wire contract

The executor sends one JSON line with version 1, a validated function identifier, cardinality and the trusted output schema. Each `B` frame contains a self-contained Arrow IPC stream with one batch and an end marker, at most 8,192 rows. A summary starts with `G`, acknowledges every chunk with `+`, and replies after `E`. Row functions reply immediately per batch. `Q` requests shutdown. Commands and complete chunks are explicitly flushed. No timer drives progress. At most one request is outstanding. A dedicated thread drains stderr. Misbehaving guests can stall the protocol until cancellation or the five-minute deadline.

[Replies](src/main/scala/org/apache/spark/sql/lc/Replies.scala) never parses guest-supplied Arrow schemas, object serialization, compression metadata or addresses. Results use a big-endian signed row count followed by raw Arrow buffers in registered field order. For each field the JVM reads a validity bitmap and either fixed-size data or little-endian 32-bit offsets plus data. It verifies the expected row count, cumulative 16 MiB reply budget, nullability, zero-based monotonic offsets, UTF-8 and decimal precision. It clears variable-width bytes under nulls before native export because Java skips those spans during UTF-8 validation. The output is a non-null struct of up to 64 primitive fields. Supported fields and grouping keys include signed integers, floats, booleans, strings, binary, dates, microsecond timestamps and nonnegative-scale decimals.

The IPC boundary deliberately incurs copies through the OS and Docker attachment. It does not share writable executor memory with the guest. Repeating IPC schemas and sending one reply per summary group costs latency on tiny groups. The row bound does not bound bytes for very large Spark inputs. Benchmark realistic schemas, skew and concurrency before sizing a deployment.

## Worker containment and lifetime

[launch.py](runtime/launch.py) sends only the tenant, immutable image ID and three pipe descriptors via SCM_RIGHTS. It watches the JVM through a Linux pidfd, including when the JVM is PID 1. The parent PID check handles startup races. Control channel loss tells [broker.py](runtime/broker.py) to forcibly remove the worker and optional relay. A Spark cancellation watchdog or JVM shutdown hook terminates the local client. JVM SIGKILL requires no shutdown hook. Docker owns container lifecycle, namespaces and cgroup creation. No per-task filesystem socket, Spark scratch mount, credential volume or shared temp directory exists.

The operator preloads images and sets tenant reservations whose sum fits the broker budget. The broker rejects excess work immediately, keeping nested calls from waiting indefinitely on their own slot. It invokes Docker with a fixed argument vector, mandatory `runsc`, no image pulls, non-root UID 65532, no capabilities, no new privileges, read-only root, private IPC, isolated process and mount views, and a 32 MiB private tmpfs. The guest has neither a Docker socket nor a Kubernetes token. The broker itself is highly privileged and must be protected. Its startup recovery removes only resources carrying its management label. Run exactly one broker for a daemon. If both broker and JVM die, cleanup can be delayed until broker restart. A Docker outage can also delay removal.

The [cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html) worker envelope uses a 384 MiB memory limit, equal [Docker memory and memory-swap values](https://docs.docker.com/engine/containers/resource_constraints/) for zero swap, half a CPU and 64 host tasks. Guest hard limits include 32 processes, 128 file descriptors and no core dumps. The gVisor runtime uses host tasks itself, so the guest and cgroup counts measure different things. The broker checks cgroup version at startup. CI reads actual controller files. Confirm controllers and node sizing on each production node pool.

The default network has no external interface. Opt-in guests receive an ephemeral [internal bridge with isolated gateway mode](https://docs.docker.com/engine/network/port-publishing/#gateway-modes). A dedicated gVisor [relay](runtime/relay.py) on that bridge and a separate egress network accepts connections from the guest subnet. It forwards only to one operator-approved numeric IP and port. The guest has no egress bridge or host namespace. The relay serves connections serially with limits of 128 accepts, 16 MiB per connection and a 30-second forwarding deadline plus socket timeouts. Treat the allowed service as a potential exfiltration path. Authenticate the application protocol, enforce server-side tenant authorization and enforce destination policy on the egress network as defense in depth.

Python redirects stdout to stderr before importing the registered module. The JVM retains a 16 KiB tail, terminates a worker after more than 1 MiB of diagnostics, and includes the function, exit status and available tail on failure. Docker logging is disabled. A guest can close descriptors or suppress diagnostics. Buffered, excessive or interrupted output can be lost. Do not promise lossless logging after a kernel kill. Logs can contain sensitive data and need tenant-scoped access and redaction.

## Evidence and open work

[Hosted run 49023922688](https://github.com/unikdahal/poc/actions/runs/49023922688) at `aa588e0` passed 26 Spark, 5 reply and 10 sandbox tests. The memory pressure probe exited with status 137 and the next worker succeeded. The current suite adds a sixth reply test for null string storage. The [workflow](https://github.com/unikdahal/poc/actions/workflows/lc-python-runner.yml?query=branch%3Afeat%2Flc-python-runner) publishes the JAR and JVM reports for each successful revision.

| Verified surface | What the checks establish |
| --- | --- |
| [Spark and Comet integration](src/test/scala/org/apache/spark/sql/lc/RunnerTest.scala) | Real SQL results, plan shapes, nested packages, deduplication, computed and null keys, empty inputs, early returns, cancellation, native and fallback paths, Parquet reuse, AQE and allocator balance |
| [Hostile reply tests](src/test/scala/org/apache/spark/sql/lc/RepliesTest.scala) | Rejection of forged counts, offsets, truncated data, invalid UTF-8 and forbidden nulls with allocator cleanup |
| [Linux runtime tests](tests/test_sandbox.py) | Guest probes, private tmp, no host canary or socket, actual cgroup values, memory pressure, signal logs, quota isolation, network denials and a positive service route, removal after client death and a Java parent SIGKILL |

The tests use local Spark with two executor threads on a GitHub-hosted Linux VM. The service fixture uses a Docker bridge address. No live Kyuubi, Kubernetes CNI, actual ClusterIP, multi-node failure, long-running soak, throughput comparison, exhaustive sandbox escape review or proof of zero cross-tenant interference is claimed. The workspace test launcher checks trusted fixtures only.

Current SQL coverage is scoped to scalar SELECT and WHERE expressions. A reduction cannot keep unrelated columns or combine independent summaries over the original input in one stage. Use subqueries for separate scopes. Generators, aggregate keys, window and subquery arguments, nested result fields beyond the top-level struct and arbitrary N-to-M output are outside this contract. N-to-M needs a relation-producing operator with explicit row identity and expansion limits.

A future pod launcher can implement the same stdin, stdout, stderr and exit contract behind `LC_LAUNCHER`. Use a trusted out-of-process controller, per-attempt leases, expiring Jobs, a sandboxed RuntimeClass, no service-account token, default-deny CNI policy and an authenticated transport. Keep Kubernetes credentials off the executor. The current local launcher uses Linux descriptor passing, which cannot cross machines. That backend and its failure tests remain to be built.
