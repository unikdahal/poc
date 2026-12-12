# Kubernetes deployment and operations

[Architecture and diagrams](../../DESIGN.md) · [Engine pod template](executor.yaml) · [Worker namespace](workers.yaml) · [CI reproduction](../../tests/kubernetes.sh)

Use this procedure in a dedicated staging cluster first. Commands assume a shell in `lc-python-runner/`, a reviewed Kubernetes context and an operator identity authorized to provision namespaces, RuntimeClass and admission policies. The broker itself never needs these administrative rights. Use a separate change process for existing clusters with resources of the same names.

## 1. Prepare a worker node pool

* The hosted reference uses Linux amd64, cgroup v2, containerd, Kubernetes 1.34, Java 17, Spark 3.5.9, Scala 2.12.18, Comet 1.2.0 and Kyuubi engine 1.12.0. Revalidate the exact runtime, Spark distribution and admission configuration on every upgrade. The [workflow](../../../.github/workflows/lc-python-runner.yml) records pinned downloads for the disposable cluster.
* Use dedicated worker nodes with no swap, `podPidsLimit: 128` and working CPU, memory and PID controllers. Reserve headroom for the sandbox runtime. Set a taint and matching RuntimeClass toleration if other workloads can land there. Keep the Kyuubi and Spark hosts out of the worker pool.
* Install [runsc and the containerd shim](https://gvisor.dev/docs/user_guide/containerd/quick_start/) on each worker node. Use the `lc-gvisor` runtime handler and install [runsc.toml](runsc.toml) as `/etc/containerd/lc-runsc.toml`. The [kind configuration](kind.yaml) shows the tested containerd patch and kubelet setting. Adapt the plugin path for the installed containerd config version. Inspect the effective config and run a real offline probe after a node roll. Merely installing the binary does not configure a handler.
* Require the Node authorizer and NodeRestriction admission plugin before applying the [protected node label](https://kubernetes.io/docs/concepts/scheduling-eviction/assign-pod-node/#node-isolation-restriction) `lc.example.com.node-restriction.kubernetes.io/sandbox=true`. The example prefix is part of the RuntimeClass selector. Change it consistently for your organization.
* Enable Restricted Pod Security, native [sidecar containers](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/), [validating admission policies](https://kubernetes.io/docs/reference/access-authn-authz/validating-admission-policy/), Job TTL cleanup, namespace quotas and a [NetworkPolicy-capable CNI](https://kubernetes.io/docs/concepts/services-networking/network-policies/). Exclude automatic mesh and monitoring injection from worker pods. Keep the namespace free of secrets, unrelated workloads and additive network allows. A private registry needs node-level pull credentials or another controlled pull mechanism.

## 2. Build a release

Build the extension and broker on trusted builders. Prepare each module in a separate ephemeral, restricted build environment. A user package is untrusted even at install time. The example copies a reviewed fixture and uses no user build scripts.

```bash
mvn -B -ntp -DskipTests package
docker build -f runtime/Broker.Dockerfile -t lc-broker:stage .
docker build -f runtime/Dockerfile -t lc-worker:base .
bundle=$(mktemp -d)
mkdir "$bundle/modules"
cp examples/m.py "$bundle/modules/"
docker build -f runtime/Module.Dockerfile -t lc-worker:stage "$bundle"
```

Publish through the platform's isolated image pipeline. Pin base images, lock and verify dependency artifacts, scan, sign and retain provenance. Record each registry **manifest digest**. A Docker local image ID is a different identifier. The broker image contains the kubectl client. Use a version compatible with the control plane.

Include the built runner JAR and `org.apache.datafusion:comet-spark-spark3.5_2.12:1.2.0` on both driver and executor classpaths. Keep Comet on the classpath when native execution is disabled. Copy [launch.py](../../runtime/launch.py) to `/opt/lc/launch.py` with mode 0755 in the executor image. It requires Linux pidfds and `/usr/bin/python3` version 3.10 or newer. PyArrow runs only in the guest. Match the executor UID to `--executor-uid` in [executor.yaml](executor.yaml), currently 185. Ensure that UID resolves to a local username inside the executor image. Hadoop login can fail before Spark starts if the passwd entry is missing. The sidecar runs as 65532 and shares group 22000 through the volume. Keep the socket directory read-only in the executor.

## 3. Bind identities, images and budgets

Create three operator-owned files. The example uses one tenant and a fictitious digest. Substitute real values consistently. Never include the private signing key.

**Driver-only `registry.json`** maps authenticated, case-sensitive principal names to tenant IDs and immutable definitions. It accepts up to 4 MiB of JSON, rejects duplicate keys, and uses Spark DDL for a flat struct of 1–64 supported fields. Use a read-only driver volume and an absolute path. For a single ConfigMap observe the smaller Kubernetes size limit.

```json
{
  "publicKeys": ["REPLACE_WITH_BASE64_X509_EC_PUBLIC_KEY"],
  "users": {"alice": "tenant-1"},
  "tenants": {
    "tenant-1": {
      "m.score": {
        "image": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "output": "x BIGINT, valid BOOLEAN, label STRING",
        "mode": "rows"
      },
      "m.total": {
        "image": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "output": "x BIGINT",
        "mode": "summary"
      }
    }
  }
}
```

**Broker-only `tenants.json`** maps tenant IDs to approved digests and concurrent worker limits. The sum of all reservations must fit `--slots` on each executor. If a tenant with four slots runs two tasks, each with two nested calls, a fifth concurrent launch is rejected immediately.

```json
{
  "tenant-1": {
    "slots": 4,
    "images": ["sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]
  }
}
```

**Broker and admission `kube.json`** maps exactly the union of the tenant digests to fully qualified references. Cluster admission allows this union and the broker further restricts by tenant. Only operators may edit any of these files.

```json
{
  "namespace": "lc-workers",
  "images": {
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa": "registry.example.com/lc/m@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }
}
```

## 4. Provision the namespace and enforce policy

Use `release/` for the reviewed files above. The template assumes namespace `lc-workers`. For a separate deployment use distinct identities, namespace selectors and cluster-scoped policy names consistently. Review rendered admission resources before applying. Do not install the engine until policy checks succeed.

```bash
kubectl config current-context
kubectl apply -f deploy/kubernetes/workers.yaml
python3 deploy/kubernetes/admission.py release/kube.json > release/admission.yaml
kubectl apply --dry-run=server -f release/admission.yaml
kubectl apply -f release/admission.yaml
kubectl get validatingadmissionpolicy lc-worker-boundary lc-worker-deadline -o yaml
kubectl -n lc-engine create configmap lc-worker-policy \
  --from-file=release/kube.json --from-file=release/tenants.json
kubectl -n lc-workers get resourcequota,networkpolicy
kubectl auth can-i create jobs.batch -n lc-workers --as=system:serviceaccount:lc-engine:lc-broker
kubectl auth can-i get secrets -n lc-workers --as=system:serviceaccount:lc-engine:lc-broker
```

The permission checks should return `yes` and `no` respectively. The second command exits nonzero by design. Inspect policy type-check warnings and verify rejection of a missing RuntimeClass and a modified image using the [server-side test pattern](../../tests/admission.py). CI uses an ephemeral registry reference. Never provision production from the CI fixture.

The Role allows Job creation and deletion, pod get and list, pod exec and reading the named network policy. It cannot grant itself more rights. The worker service account has no RoleBinding. The socket startup probe gates the main container. The sidecar uses `tokenFile` so a new kubectl process reads the current projected token. Only the broker has the token and policy mounts. Keep Spark's driver service account separate and bound to its own namespace.

## 5. Configure Kyuubi and Spark

Enable real authentication at the Kyuubi server and protect the connection from the server to the SQL engine. Configure the server with these settings for a shared engine and retain separate Spark sessions. Deny client overrides of security settings, Spark extensions, images, credentials and process environment.

```properties
kyuubi.engine.share.level=SERVER
kyuubi.session.user.sign.enabled=true
```

In Kyuubi 1.12.0 [the session manager](https://github.com/apache/kyuubi/blob/v1.12.0/kyuubi-server/src/main/scala/org/apache/kyuubi/session/KyuubiSessionManager.scala) generates an EC key pair per server process. [Session creation](https://github.com/apache/kyuubi/blob/v1.12.0/kyuubi-server/src/main/scala/org/apache/kyuubi/session/KyuubiSessionImpl.scala) forwards the public key and a signature over the username. A trusted server bootstrap needs to export the Base64 X.509 public key, e.g. `Base64.getEncoder.encodeToString(sessionManager.signingPublicKey.getEncoded)`. Pin each active server's public key through your trusted configuration channel. Never learn pins from a SQL statement or the first session. This repository does not install a key-export service. Server restarts and failover require coordinated pin rotation.

Install [the executor template](executor.yaml) on the driver after replacing `BROKER_IMAGE` and `EXECUTOR_IMAGE` with approved digest references. Keep the executor image consistent with the engine configuration. Provide `/etc/lc/registry.json` on the driver, or set the driver environment variable `LC_KYUUBI_REGISTRY`. Set these properties before creating SparkSession. Use `KyuubiRunnerExtensions` as the only runner extension.

```properties
spark.kyuubi.session.user.sign.enabled=true
spark.sql.extensions=org.apache.comet.CometSparkSessionExtensions,org.apache.spark.sql.lc.KyuubiRunnerExtensions
spark.kubernetes.namespace=lc-engine
spark.kubernetes.authenticate.executor.serviceAccountName=lc-broker
spark.kubernetes.executor.podTemplateFile=/etc/lc/executor.yaml
spark.kubernetes.executor.podTemplateContainerName=spark-kubernetes-executor
spark.comet.enabled=true
spark.comet.shuffle.enabled=false
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=512m
spark.speculation=false
spark.executorEnv.LC_MAX_RESULT_BYTES=268435456
```

The memory settings are a starting point for the example workload. Account for JVM native memory, retained Arrow buffers, concurrent tasks and Spark overhead. Size the [Spark Kubernetes executor](https://spark.apache.org/docs/3.5.9/running-on-kubernetes.html) separately from the worker quota. The shipped namespace permits sixteen live worker pods and thirty-two Jobs, with aggregate limits of 8 CPUs, 6 GiB memory and 1 GiB ephemeral storage. Production needs tenant concurrency accounting across executors, query deadlines and backpressure before Spark task scheduling.

## 6. Validate the canary

1. Inspect an actual Spark-created executor pod. Confirm the broker is a restartable init container, the main container runs as UID 185, token automount is disabled, the entrypoint can execute the launcher and the projected token mount belongs only to the broker. Check that Spark's pod template processing preserved these settings.
2. Use an authenticated `alice` session for the queries below. The first returns three rows with values 3, 4 and 5. The second returns keys 0 and 1 with totals 20 and 25. Confirm one runner in the first plan. Verify a principal outside the registry receives an analysis error and starts no pod.
3. In an isolated canary environment, exercise cancellations, broker loss, node disruption and token rotation. Confirm that no guest has executor storage or external connectivity. Inspect expected rejection events during policy probes and verify eventual cleanup. A terminating pod can remain visible after the launcher exits.

```sql
SELECT id, lc_python_runner(m.score(id)).x AS value
FROM range(5) WHERE lc_python_runner(m.score(id)).valid ORDER BY id;

SELECT id % 2 AS k, lc_python_runner(m.total(id), id % 2).x AS total
FROM range(10) ORDER BY k;
```

## Operations and rollback

| Signal | Interpretation and action |
| --- | --- |
| Spark SQL worker launch attempts, input rows, Arrow IPC bytes, summary groups, output rows and validated reply bytes | Compare against plan depth, retries and expected cardinality. Count only runner stages. Output bytes exclude protocol framing. |
| Broker `lc_worker` JSON | Outcome, duration in milliseconds, exit code and admitted tenant and image. Track rejection rates, launch duration and failure counts by tenant. Do not publish restricted logs to other tenants. |
| Broker `lc_api_failure` or failed startup probe | Check the broker-only logs, projected token, API connectivity, RBAC and `lc-deny`. A missing deny policy prevents startup. |
| Jobs remain pending | Examine scheduling events, admission failures, namespace quota, node labels, runtime handler and image availability. The readiness budget is 60 seconds. |
| Exit 124, 125 or 137 | Investigate timeout, interruption/infrastructure failure or signal respectively. Verify against pod events and cgroup memory counters. Process exit codes are not authoritative root causes. |
| High queue time or slow unrelated queries | Stop new runner admissions, lower tenant concurrency and inspect API server latency, quota utilization, cold pulls and skew. Measure a control workload alongside the canary. |
| Jobs older than their deadline plus cleanup grace | Alert on pod and Job age. Check node reachability, deletion timestamps, finalizers and controllers. Confirm the corresponding Spark task has stopped before operator intervention. |

The registry and broker allowlists are snapshots. To add an image, expand the admission allowlist first, then roll versioned broker configuration and finally the driver registry. To remove a registration, stop new use and drain old sessions and tasks before removing its digest. Roll new engines with overlapping trusted pins during a planned signing-key change. For emergency revocation, block new operations, stop affected sessions and worker Jobs, revoke the compromised identity or digest and restart from a known-good configuration. A registry file edit alone leaves live plans and workers intact.

Roll back by stopping new runner submissions, draining or cancelling active operations, verifying the worker namespace is empty and restoring a matched set of driver, broker, extension and admission configuration. To disable the feature, start a fresh engine without the runner extension. Keep network denies, cleanup controllers and worker restrictions in place during recovery. Never switch to the trusted test launcher as a fallback.

## Release gates

- Verify key provisioning, authentication, per-user sessions, table and cache access, configuration restrictions, Spark UI access controls and tenant-scoped logs with the real Kyuubi front end.
- Confirm production runtime and CNI behavior on every eligible node. Review worker image provenance, quotas, allowed syscalls, secret exposure, node isolation and the implications of namespace-wide broker exec access.
- Run distributed Spark with the target Comet build. Compare startup, throughput, memory growth, API server saturation and unrelated-query p95/p99 latency at realistic tenant concurrency, batch widths, key skew and nesting depth. Define acceptable thresholds from the platform's service objectives.
- Exercise a broker crash, kubelet and control-plane interruption, node loss, image withdrawal, denied admission, signing-key rollover, cgroup OOM, Spark retry and a long soak. Verify cleanup after recovery and alert delivery.
- Obtain a security review of the build service, shared JVM permissions and runtime separation before opening registration to hostile tenants. The [evidence table](../../DESIGN.md#evidence-and-release-boundary) identifies what CI covers.
