# From a SQL expression to an isolated Python worker

[Overview](README.md) · [Interactive diagrams](docs/architecture.html) · [Kubernetes deployment](deploy/kubernetes/README.md) · [Test evidence](#evidence-and-release-boundary)

## Architecture decision

Keep the data engine shared. Give each physical Python invocation in a Spark task attempt its own short-lived Kubernetes Job. The broker creates the Job using a platform-owned spec and attaches a binary stream to one process. Modules and binary dependencies run inside gVisor. The shared JVM plans SQL, authorizes bindings, prepares inputs and validates every response.

This trades startup latency and transport copies for separation of kernel-facing operations, credentials and memory. A local Python interpreter in the executor would share its authority. Per-task Linux namespace setup in a privileged executor would give it considerable control over the host. Here kubelet and the container runtime create the worker's cgroup and sandbox. The Spark JVM needs no Linux capabilities, container runtime socket or delegated cgroup hierarchy.

```mermaid
flowchart TB
  Client["SQL client"] --> Server["Authenticated Kyuubi server"]
  subgraph Engine["Trusted engine · lc-engine"]
    Driver["Shared Spark driver<br/>Catalyst and signed identity check"]
    Registry["Read-only registry<br/>pinned keys, users, typed functions"]
    subgraph Executor["Executor pod"]
      Spark["Spark or Comet<br/>RunnerExec and RunnerReader"]
      Launch["Local launcher<br/>pidfd and three pipes"]
      Broker["Broker sidecar<br/>tenant slots and image policy"]
      Token["Projected API token"]
      Spark --> Launch
      Launch <-->|"Unix socket and file descriptors"| Broker
      Token --> Broker
    end
    Registry --> Driver
    Driver -->|"serialized binding and task"| Spark
  end
  Server -->|"signed user and SQL"| Driver
  Broker -->|"create and delete Jobs"| API["Kubernetes API server<br/>RBAC and admission"]
  Broker <-->|"non-TTY exec stream"| API
  subgraph Workers["lc-workers · restricted namespace"]
    Job["Single attempt Job<br/>deadline and TTL"]
    subgraph Guest["Untrusted worker pod · lc-gvisor"]
      Python["Python, PyArrow and tenant module<br/>private tmpfs, offline"]
    end
    Job --> Python
  end
  API -->|"Job controller and kubelet"| Job
  API <-->|"kubelet stream"| Python
```

The diagram shows logical calls. The launcher passes file descriptors to the broker once. It never copies each batch in Python. The broker connects the pipes to a local kubectl process. Kubernetes routes exec streams through the API server and kubelet. This path handles sensitive row data. Include both endpoints, transport encryption and audit infrastructure in the trust assessment. The guest has no inbound listener and requires no connection back to the engine.

### Threat model and residual authority

| Actor | Authority | Boundary and residual risk |
| --- | --- | --- |
| Tenant | Submit authorized SQL and supply arbitrary Python, wheels and native code | Treat results and logs as malicious. Never run module imports, package hooks or tenant Dockerfiles on an engine node. A module can read every value in its own input and return incorrect results. |
| Kyuubi server and Spark driver | Authenticate users, choose active session and map names to bindings | Restrict direct engine access, user impersonation, configuration overrides, alternate code execution, file access, cache access and query budgets. This extension does not authorize tables. |
| Executor JVM | Read authorized Spark columns, start the launcher, assert tenant and digest | Linux peer credentials authenticate the executor UID. A compromised executor could impersonate any tenant allowed by that broker. Block arbitrary JVM jobs, shell commands, Python UDFs outside the runner, untrusted JARs and unrestricted SQL reflection. |
| Broker | Create and delete Jobs, inspect pods and exec in the worker namespace | Only the sidecar mounts this API token. Namespace-wide exec is powerful. Reserve the namespace for workers. Use separate broker identities and namespaces for mutually untrusted operator domains. |
| Cluster operator | Configure admission, runtime, node placement, quotas and network enforcement | A policy that names a RuntimeClass cannot attest the binary on a node. Protect node labels, verify the runtime configuration and keep it patched. |
| Shared infrastructure | CPU scheduler, caches, storage, kernel, control plane, Spark and Kyuubi | Cgroups and quotas bound specific work. Contention, side channels, faulty native components and scheduler overload remain possible. Use dedicated engines and node pools where independent failure domains are required. |

## Registration and identity

The platform builds a fixed worker image with the module under `/opt/lc/modules`. Pin the published manifest digest in the [driver registry](src/main/scala/org/apache/spark/sql/lc/KyuubiRunnerExtensions.scala), the broker's per-tenant allowlist and the worker image map. The admission policy is rendered from that map. Kubernetes enforces the union of allowed references and the broker enforces each tenant's subset. Each dependency environment may use a different immutable image. Registration happens outside SQL.

```mermaid
sequenceDiagram
  participant U as SQL client
  participant K as Kyuubi server
  participant E as Spark SQL engine
  participant R as Driver registry
  participant B as Broker
  U->>K: Authenticated session and SQL
  K->>E: Principal, public key and signature
  E->>E: Set local properties for this operation
  E->>R: Resolve module.function for this principal
  R->>R: Verify pinned key and ECDSA over UTF-8 user
  alt Invalid identity or missing binding
    R-->>E: AnalysisException
    E-->>U: Reject before scheduling a task
  else Approved
    R-->>E: Tenant, digest, mode and StructType
    E->>E: Recheck analyzed bindings including views
    E->>B: Executor sends tenant, digest and pipes
    B->>B: Verify UID, image, slots and pipe types
    B-->>E: Worker stream and final status
  end
```

The Kyuubi extension reads a bounded immutable registry once at extension construction. It validates the three operation-local properties `kyuubi.session.user`, `kyuubi.session.sign.publickey` and `kyuubi.session.user.sign`. It never uses user-controlled SQLConf as identity. The server's key must already be pinned. The signature covers the user string. It carries no query hash, expiration or replay protection. Protect the server-to-engine channel and session state. Recheck binding equality on analyzed plans because a global temporary view can embed a resolved call. Protect cached results and persisted data separately, since they may have no remaining invocation to recheck.

For an embedded trusted application, [Registry.install](src/main/scala/org/apache/spark/sql/lc/Registry.scala) binds one snapshot per SparkSession. Choose a single extension at engine creation. The embedded route requires the host to authenticate the tenant itself.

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

### Following a nested query

```sql
SELECT id, lc_python_runner(other.double(lc_python_runner(m.score(id)).x + 1)).x
FROM range(10)
WHERE lc_python_runner(m.score(id)).valid;
```

```mermaid
flowchart TB
  Input["Range · id"] --> A["RunnerExec · m.score<br/>send id, keep id, produce r1"]
  A --> Filter["Filter · r1.valid"]
  Filter --> P["Project · id and a = r1.x + 1"]
  P --> B["RunnerExec · other.double<br/>send a, keep id, produce r2"]
  B --> Final["Project · id and r2.x"]
  A <-.->|"one worker for this task"| W1["Image A · fresh pod"]
  B <-.->|"one worker for this task"| W2["Image B · fresh pod"]
```

The predicate consumes `r1` first, so rejected rows never reach the second module. For `id = 2` the sample score returns `x = 3`, the projected argument is 4 and the final value is 8. The alias for `r1` prevents a second evaluation of the same expression. Same-image calls also get distinct processes. Execution is pull-based and both workers may be live at the same time. No cross-query result cache exists.

Only scalar SELECT and WHERE positions are supported. Generators, aggregate expressions in keys, window and subquery arguments, duplicate keys, nondeterministic keys and references to discarded columns fail analysis. Use a subquery for a second reduction scope. Independent sibling summaries over one original relation and arbitrary N-to-M expansion need a different logical operator. There is no exactly-once guarantee for side effects.

### How a group crosses batch boundaries

```mermaid
flowchart LR
  C["Compute key<br/>lower(region)"] --> D["Exchange by key<br/>as needed"]
  D --> S["Sort by key<br/>as needed"]
  S --> B1["Batch 1<br/>A A A"]
  S --> B2["Batch 2<br/>A B B"]
  B1 -->|"3 rows"| A["Group A<br/>one iterator"]
  B2 -->|"1 row"| A
  B2 -->|"2 rows"| B["Group B<br/>one iterator"]
  A --> SA["A and summary A"]
  B --> SB["B and summary B"]
```

The labels denote successive events in one reader. Key equality is checked while scanning the current batch. The reader retains the first key and any required output keys before it advances. A change of key ends the iterator, even in the middle of a batch. Grouping expressions stay in the JVM unless they also appear as explicit arguments. For row mode with keys, the same chunk boundary rule applies but the Python function receives one batch at a time. Never assume a key fits in one call in row mode. A malicious function can remember earlier groups in the same worker. Grouping is not an authorization boundary.

## Columnar execution and ownership

```mermaid
flowchart TB
  Comet["Comet Arrow vectors"] --> Choice{"Compatible and safe<br/>to retain?"}
  Choice -->|yes| Slice["splitAndTransfer<br/>retain a slice"]
  Choice -->|no| Copy["Comet ArrowWriter<br/>owned projected vectors"]
  Vector["Spark reusable columns"] --> Copy
  Row["Spark InternalRow"] -->|"RowToColumnar"| Vector
  Slice --> Args["Temporary argument root"]
  Copy --> Args
  Args -->|"synchronous Arrow IPC"| Guest["Isolated worker"]
  Guest -->|"untrusted bytes"| Validate["Bound and validate<br/>registered schema only"]
  Validate --> Struct["Owned result struct"]
  Pass["Required siblings or keys<br/>retained or copied separately"] --> Root["Current output root"]
  Struct --> Root
  Root -->|"C Stream"| Native["Comet parent"]
  Root -->|"ColumnarBatch"| Spark["Spark columnar parent"]
  Spark -->|"ColumnarToRow if required"| Consumer["Row parent"]
```


* Comet 1.2 recognizes the operator through `CometContribScanMarker` and a `CometSink` placeholder. Its parent pulls the reader through `CometNativeArrowSource` and the Arrow C Stream interface. This separates native execution blocks without inserting rows at the boundary. Spark can fall back independently for unsupported expressions, sorts or shuffles.
* Comet input arrives through `executeColumnar`. Compatible plain vectors use Arrow transfer pairs to retain slices. Validity alignment and variable-width offsets can require copies. Only the projected arguments cross the sandbox boundary. The guest fast path requires null-free supported primitive vectors and full bitmap bytes. For dictionary, nullable, nested, short or incompatible input, the Comet column writer builds new vectors and the runner clears fixed-width null slots. It never mutates the source buffers.
* A Spark vectorized reader owns its reusable batch. The runner copies columns before advancing it. Spark inserts a row-to-columnar transition for row children and a columnar-to-row transition for row consumers. Comet-disabled execution still uses Comet's shaded Java Arrow library. [CometBridge](src/main/java/org/apache/spark/sql/lc/CometBridge.java) calls the actual shaded JVM descriptors. The reader callback adapter accounts for the unrelocated generic Scala signature in 1.2.0. Retest against each new Comet build.
* Argument roots close after synchronous IPC writes. Pass-through output has its own transferred or copied references before the input advances. Comet input batches close on advance or cleanup. The reader replaces the output root each time because closing a Spark struct can remove its child vectors. A C stream consumer retains its exported references independently. Reply buffers are released after vectors take their own references, including on exceptions.
* Comet's task-scoped reader factory handles Spark task completion and the allocator. Releasing the reader closes the current output, input and worker. The native stream release callback and task completion cover short reads. Tests compare the shared Comet allocator before and after native multi-batch and early-limit execution. This check cannot detect every native, kernel or Python memory leak.

### Memory accounting

| Resource | Owner and release point | Limit or accounting boundary |
| --- | --- | --- |
| Borrowed input batch | Upstream Spark reader owns reusable columns. Runner closes closeable Comet batches on advance or cleanup. | One batch per active reader, plus retained references |
| Projected arguments | Temporary root closes in `finally` after a synchronous send. The input child allocator closes with the reader. | 8,192 rows per chunk, 64 MiB limit on allocations charged to that child. Retained source buffers and upstream allocations may be charged elsewhere. |
| Group state | JVM owns the current comparison key and required key output. Python owns accumulator state. | Independent of the number of groups held by a partition. A single long key or user accumulator can still be expensive. |
| Result buffers | Decoder holds temporary references until vector load or failure. The output root and any exported handles then own their references. | 16 MiB of received field buffers per reply and 256 MiB per reader by default. `LC_MAX_RESULT_BYTES` is a positive executor environment value. |
| Consumer references | Native C Stream, vectorized Spark or a row converter | References may outlive the reader's current batch. Budget for outstanding consumers and the number of concurrent task attempts. |

The byte limits count logical response buffers, including validity and offsets. They exclude the count prefix, locally generated parent bitmap, allocator rounding, JVM objects, transport buffers and the surrounding pipeline. Size the executor's off-heap and container overhead separately. A serializer can still encounter a very large source value before a cap is checked. Enforce input column and query size limits upstream.

## Wire contract

```mermaid
sequenceDiagram
  participant J as RunnerReader
  participant T as Pipes and Kubernetes exec
  participant P as Python worker
  J->>T: JSON header and newline
  T->>P: Import registered module in the guest
  alt Row function
    loop One exchange per chunk
      J->>P: B and Arrow IPC batch with EOS
      P-->>J: Count and field buffers
    end
  else Summary function
    loop One exchange per group
      J->>P: G
      loop Zero or more chunks
        J->>P: B and Arrow IPC batch with EOS
        P-->>J: + after decoding each chunk
      end
      J->>P: E
      P-->>J: Count of one and field buffers
    end
  end
  J->>P: Q
  P-->>T: Exit
  T-->>J: Status through broker and launcher
```


The executor sends one JSON line with version 1, a validated function identifier, cardinality and the trusted output schema. Each `B` frame contains a self-contained Arrow IPC stream with one batch and an end marker, at most 8,192 rows. A summary starts with `G`, acknowledges every chunk with `+`, and replies after `E`. Row functions reply immediately per batch. `Q` requests shutdown. Commands and complete chunks are explicitly flushed. No timer drives progress. At most one request is outstanding. A dedicated thread drains stderr. Misbehaving guests can stall the protocol until cancellation or the five-minute deadline.

[Replies](src/main/scala/org/apache/spark/sql/lc/Replies.scala) never parses guest-supplied Arrow schemas, object serialization, compression metadata or addresses. Results use a big-endian signed row count followed by raw Arrow buffers in registered field order. For each field the JVM reads a validity bitmap and either fixed-size data or little-endian 32-bit offsets plus data. It verifies the expected row count, cumulative 16 MiB reply budget, nullability, zero-based monotonic offsets, UTF-8 and decimal precision. It clears variable-width bytes under nulls before native export because Java skips those spans during UTF-8 validation. The output is a non-null struct of up to 64 primitive fields. Supported fields and grouping keys include signed integers, floats, booleans, strings, binary, dates, microsecond timestamps and nonnegative-scale decimals.

The IPC boundary deliberately incurs copies through the OS and Kubernetes exec stream or Docker attachment. It does not share writable executor memory with the guest. Repeating IPC schemas and sending one reply per summary group costs latency on tiny groups. The row bound does not bound bytes for very large Spark inputs. Benchmark realistic schemas, skew and concurrency before sizing a deployment.

## Worker containment and lifetime

### Linux and Kubernetes responsibilities

1. The Java worker starts [launch.py](runtime/launch.py) with a digest and tenant ID. The launcher compares its parent PID to the JVM-provided PID, opens a Linux pidfd and checks again. It sends the strings and stdin, stdout and stderr pipe descriptors over a private Unix `SOCK_SEQPACKET` socket via `SCM_RIGHTS`. This works across the two containers through a shared socket directory. A launcher in another machine would need its own transport.
2. [broker.py](runtime/broker.py) checks `SO_PEERCRED`, limits concurrent admission handlers, accepts exactly three pipes, validates the tenant and image, then acquires a nonblocking tenant semaphore. The broker's Linux UID differs from the executor's. Its socket is group-accessible through the pod fsGroup. An executor can connect but has a read-only volume mount. No guest mounts this volume.
3. [kube.py](runtime/kube.py) checks the namespace-wide deny policy before listening. It creates a random Job name and uses a matching label to find the pod. It checks the Job owner's UID, readiness, image, runtime, account, mounts and basic security settings before attaching. The [admission policies](deploy/kubernetes/admission.yaml.in) apply to Jobs and actual pods, including changes after template creation. Missing policy bindings, a bad RuntimeClass mapping or a node that ignores its configuration must be detected by rollout checks.
4. Kubelet starts the pod through containerd's `lc-gvisor` handler. [runsc](https://gvisor.dev/docs/architecture_guide/intro/) implements the guest system call interface and provides sandboxed process, filesystem, IPC and network views. The untrusted process sees a separate pod, a read-only image and a 32 MiB memory-backed `/tmp`. It runs as 65532 with all capabilities dropped and no privilege escalation. It has no executor scratch, service token, host filesystem or shared process namespace. [Restricted Pod Security](https://kubernetes.io/docs/concepts/security/pod-security-standards/) supplies a second admission layer.
5. The [runtime configuration](deploy/kubernetes/runsc.toml) selects `systrap` and disables external networking. A namespace-wide NetworkPolicy also denies ingress and egress. NetworkPolicies are additive and require a supporting CNI. A guest can communicate with processes inside its own sandbox over loopback. It cannot reach the executor over that loopback. The Kubernetes backend currently supports an empty external allowlist only. Any future exception needs a separate authenticated, tenant-authorized service path with explicit data budgets.
6. The Job runs a sleeping PID 1 with Python site initialization disabled. The worker starts by non-TTY `kubectl exec -i`. This keeps its normal binary stdout separate from the container log stream. Treat the entire pod and any logs it can produce as untrusted. The worker redirects prints and native stdout writes to diagnostics before importing the module. Its private reply descriptor remains untrusted.
7. [Cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html) is managed by kubelet and the runtime. The pod requests and limits half a CPU, 384 MiB of memory and 64 MiB ephemeral storage. The pool configures `podPidsLimit: 128` and disables swap. PID accounting includes runtime host tasks. Guest process counts under gVisor can differ. CPU quota throttles consumption, memory pressure can kill the process, and memory-backed scratch consumes memory. Kubernetes ephemeral storage enforcement can involve eviction, so treat the tmpfs size and memory limit separately.

### Cancellation, failure and recovery

```mermaid
stateDiagram-v2
  [*] --> Requested
  Requested --> Rejected: UID, digest or capacity check fails
  Requested --> Creating: Reserve tenant slot
  Creating --> Attached: Owned pod ready
  Creating --> Deleting: Startup error or disconnect
  Attached --> Deleting: Q and exit
  Attached --> Deleting: Cancellation, JVM death or timeout
  Deleting --> Released: Delete request and descriptor cleanup
  Creating --> Orphan: Broker lost
  Attached --> Orphan: Broker lost
  Deleting --> Orphan: API unavailable
  Orphan --> Expired: Job deadline and controller recovery
  Expired --> Removed: TTL garbage collection
  Released --> Removed: Foreground cascade completes
  Removed --> [*]
  Rejected --> [*]
```

| Trigger | What the runtime does | Remaining uncertainty |
| --- | --- | --- |
| Normal completion | Flush `Q`, wait up to 10 s for launcher status, close inputs and output vectors. The broker requests foreground Job deletion with `wait=false`. | Deletion is asynchronous. A slot may be reused while the previous pod terminates. |
| Downstream LIMIT or early failure | Task-scoped reader closes its launcher and Arrow resources. The broker observes the control socket close, terminates the local attachment and requests deletion. | A blocked API request has its own timeout. A short read need not see a later guest error. |
| Spark cancellation or JVM shutdown | A 100 ms watchdog checks task interruption. A shutdown hook destroys live launchers. Neither drives data flushing. | Cancellation is cooperative within Spark. The broker independently times out the attachment. |
| JVM SIGKILL | The launcher's pidfd becomes readable or the entire container disappears. Control socket loss reaches the broker without a Java hook. | If the broker also dies, cleanup moves to Kubernetes. |
| Broker SIGKILL, lost create response or broken API | Every Job has a 330 s active deadline, no Job retries and 30 s TTL after finishing. Kubernetes reconciles the remaining resources. | [Deadlines and TTL](https://kubernetes.io/docs/concepts/workloads/controllers/job/) require functioning controllers and nodes. A partitioned node or stuck finalizer can delay removal. Inspect Job age and orphan counts. |
| Invalid response, signal or OOM | Fail the Spark task and release its reader. A signal can appear as exit 137. Use pod events and cgroup evidence to diagnose OOM. | The exec transport can return a generic failure. Exit 137 alone does not identify a cause. |

The broker allows up to 60 s for pod readiness within a 240 s budget in the executor template. The JVM watchdog has a five-minute deadline. API calls have an 8 s request timeout and a 12 s subprocess timeout. Cleanup and the final status handoff can extend past a budget. The Job deadline supplies independent cleanup even when a worker forks descendants that ignore signals. Kubernetes Job success is not the SQL result signal. The broker normally deletes a still-running sleeper after the attached worker exits.

The JVM continuously drains stderr, retains the last 16 KiB and ends execution after 1 MiB of diagnostics. Spark errors include the function, status and failure context. The default hides guest output in the shared Spark event log. Enable `LC_DIAGNOSTIC_TAIL=1` only for isolated diagnostics with access-controlled logs. Guest messages can include input values. Buffered output, socket loss, log limits and abrupt termination prevent any guarantee of lossless diagnostics.

## Docker alternative

The operator preloads images and sets tenant reservations whose sum fits the broker budget. The broker rejects excess work immediately, keeping nested calls from waiting indefinitely on their own slot. It invokes Docker with a fixed argument vector, mandatory `runsc`, no image pulls, non-root UID 65532, no capabilities, no new privileges, read-only root, private IPC, isolated process and mount views, and a 32 MiB private tmpfs. The guest has neither a Docker socket nor a Kubernetes token. The broker itself is highly privileged and must be protected. Its startup recovery removes only resources carrying its management label. Run exactly one broker for a daemon. If both broker and JVM die, cleanup can be delayed until broker restart. A Docker outage can also delay removal.

The [cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html) worker envelope uses a 384 MiB memory limit, equal [Docker memory and memory-swap values](https://docs.docker.com/engine/containers/resource_constraints/) for zero swap, half a CPU and 64 host tasks. Guest hard limits include 32 processes, 128 file descriptors and no core dumps. The gVisor runtime uses host tasks itself, so the guest and cgroup counts measure different things. The broker checks cgroup version at startup. CI reads actual controller files. Confirm controllers and node sizing on each production node pool.

The default network has no external interface. Opt-in guests receive an ephemeral [internal bridge with isolated gateway mode](https://docs.docker.com/engine/network/port-publishing/#gateway-modes). A dedicated gVisor [relay](runtime/relay.py) on that bridge and a separate egress network accepts connections from the guest subnet. It forwards only to one operator-approved numeric IP and port. The guest has no egress bridge or host namespace. The relay serves connections serially with limits of 128 accepts, 16 MiB per connection and a 30-second forwarding deadline plus socket timeouts. Treat the allowed service as a potential exfiltration path. Authenticate the application protocol, enforce server-side tenant authorization and enforce destination policy on the egress network as defense in depth.

## Performance and capacity

* For a row pipeline, estimate launches as the sum of nonempty partitions at each distinct physical runner, multiplied by attempts. A plan with two nested calls across eight nonempty partitions can launch sixteen workers even when both functions use the same image. A global summary has one input partition. Avoid speculation for costly functions.
* A task can hold inner and outer workers simultaneously. Reserve enough per-tenant slots for the maximum live depth times concurrent tasks per executor. Reservations apply to a single broker. Across many executors, one tenant can still consume all namespace quota. Apply admission across the fleet and Spark fair scheduling. Avoid retry storms on quota rejection.
* A stream of one million tiny groups has at least one million result exchanges. Incremental consumption keeps group state small but per-group round trips, repeated IPC schemas and the sort remain expensive. Skewed groups and global reductions can dominate wall time.
* No end-to-end zero-copy claim is made. Measure launch latency, per-stage bytes, throughput, tail latency and the slowdown of a simultaneous control query. The Kubernetes API server currently carries all application data. For workloads beyond the tested envelope, a separate mutually authenticated data transport would need expiring per-attempt credentials, stream quotas and explicit network policy. Keep tenant-controlled pointers and writable guest memory out of the JVM.

## Evidence and release boundary

The [workflow](../.github/workflows/lc-python-runner.yml) runs the following tests on disposable GitHub-hosted Linux runners. Use the green run for the exact revision being deployed. A successful local JVM run with `tests/trusted-fixture` verifies no sandbox properties.

| Suite | What it exercises |
| --- | --- |
| [RunnerTest](src/test/scala/org/apache/spark/sql/lc/RunnerTest.scala) | SQL results and plan shapes, computed keys, nested and repeated calls, cancellation, native and fallback boundaries, Parquet reuse, AQE, short reads, allocator balance, data minimization and SQL metrics |
| [RepliesTest](src/test/scala/org/apache/spark/sql/lc/RepliesTest.scala) | Rejection of forged counts, offsets, truncated data, invalid UTF-8, forbidden nulls and excess bytes, plus buffer cleanup |
| [KyuubiTest](src/test/scala/org/apache/spark/sql/lc/KyuubiTest.scala) | Kyuubi 1.12.0 Spark SQL engine sessions, actual operation properties, signed users, forged key, wrong signer, unauthorized function, SQLConf spoofing and malformed registry |
| [Docker probes](tests/test_sandbox.py) | Real runsc, read-only image, temporary storage, cgroup controls, quotas, network denials, positive relay to a bridge fixture, memory pressure, crash logs and cleanup |
| [Admission checks](tests/admission.py) | Server-side dry runs of two valid resources and seven rejected mutations, including a changed deadline, missing runtime, injected environment and mutable image |
| [Kubernetes probes](tests/test_kubernetes.py) | Real kind, containerd and gVisor Jobs, Linux cgroup readings, no swap, one saturated tenant alongside a successful second tenant, memory pressure and recovery, offline worker, signal diagnostics, cleanup after killing a Java parent |
| [Deployment exercise](tests/kubernetes.sh) | Namespace RBAC denials, selected SQL tests over Jobs, projected broker token and unprivileged executor in one pod, Kyuubi engine fixture and empty worker namespace after teardown |

The CI engine runs Spark in local mode. The in-pod fixture uses a test registry and generates its signing keys in process. It does not launch a full Kyuubi server or distributed Spark application. The checks do not certify a production CNI, multi-node control plane, node loss, long-term key rotation, tenant-wide fairness, saturation throughput or absence of sandbox escapes. A memory snapshot in one JVM cannot prove absence of native leaks over a long run. Use the [rollout gates](deploy/kubernetes/README.md#release-gates) before expanding access.
