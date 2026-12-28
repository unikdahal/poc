# Driver failover with a Kubernetes Job

Use Kubernetes 1.31 or newer for the stable [Job Pod failure policy](https://kubernetes.io/docs/concepts/workloads/controllers/job/#pod-failure-policy). The [Job](../deploy/kubernetes/job.yaml) runs one JVM per Pod. The entrypoint executes `bin/ha pod RUN_ID JOB.properties` and starts Spark in [Kubernetes client mode](https://spark.apache.org/docs/3.5.8/running-on-kubernetes.html#client-mode). The Job controller supplies replacement Pods. No standby process or host service is needed.

## Build and install

Build the release following the [README](../README.md). Use **only** [unikdahal/datafusion-comet release-1.2.0-celeborn-zero-copy](https://github.com/unikdahal/datafusion-comet/tree/release-1.2.0-celeborn-zero-copy) and [unikdahal/celeborn feat/retained-shuffle-0.7.0-zero-copy](https://github.com/unikdahal/celeborn/tree/feat/retained-shuffle-0.7.0-zero-copy), including the external Celeborn deployment. A version string alone cannot establish fork provenance. Verify the release checksum against your trusted build. The [Dockerfile](../deploy/kubernetes/Dockerfile) takes the **extracted distribution** as build context. Both roles use its ordered `lib/classpath`. The executor resolves application and fork jars through the `executor/` links. The image does not download any Spark, Comet or Celeborn jars.

```bash
sha256sum --check target/batch-ha-0.1.0.tar.gz.sha256
release=$(mktemp -d)
tar -xzf target/batch-ha-0.1.0.tar.gz -C "$release" --strip-components=1
(cd "$release" && sha256sum --quiet --check SHA256SUMS)
image=registry.example.com/batch-ha:YOUR_RELEASE_ID
docker build -f "$release/deploy/kubernetes/Dockerfile" -t "$image" "$release"
docker run --rm --network=none "$image" check-native
bin/test-image "$image"
docker push "$image"
```

The image pins a Java 17 runtime with glibc 2.43. The build runs `check-native` as UID 185, verifies the release checksums, loads `libcomet.so` and calls a native timezone-data method. Expect `HA COMET JNI loaded` with the architecture and tzdata version. Repeat the check on each target node type. If the library needs a newer glibc or a different architecture, rebuild the forks for that runtime. The Spark configuration requires native loading. Spark operators outside Comet's supported plans can still use the row path.

The [image test](../bin/test-image) expects `CELEBORN_HOME` from the fork build. It starts a private master and worker inside a container with external networking disabled, runs the sample rollup and requires native IPC output and four seals. Set `HA_CONTAINER_CLI=podman` for Podman. The test exercises local Spark in the image. Validate the Kubernetes scheduler, secrets, network and Pod replacement separately in staging.

Edit a deployment copy of the manifests. Set `image: &release` in `job.yaml` to the published registry digest. The YAML alias supplies the same image to Spark. Keep the image, JDK, request and key version stable for every retry. Configure private registry credentials on **both** service accounts as needed. Use nodes compatible with the packaged native libraries and provide executable temporary storage.

### Infrastructure and credentials

1. Apply `kubectl apply -f deploy/kubernetes/rbac.yaml` to create the dedicated namespace, service accounts and Role. The Role grants the driver Pod creation, observation and removal rights in this namespace. Pod creation allows indirect access to mounted Secrets and service accounts. Isolate trusted workloads and use admission policies appropriate to the cluster. The executor has no Role binding or API token. Spark uses the driver's projected in-cluster credentials. This configuration disables Spark's executor ConfigMap, driver Service cleanup and dynamic volume ownership. Additional allocators, decommission labels and dynamic PVCs can require extra permissions.
2. Run the [migration Job](../deploy/kubernetes/migrate.yaml) and apply the [runtime grants](postgresql.md) before starting a driver. Keep deployment credentials separate. Update the JDBC endpoint and user in `job.yaml`. Keep TLS hostname verification enabled. Configure the Celeborn and HDFS endpoints in [job.properties](../deploy/kubernetes/job.properties). Ensure the Spark user can read inputs and write outputs from each Pod. The example assumes an accessible HDFS NameNode. Supply the appropriate Hadoop HA, storage, Kerberos or catalog credentials for your environment. For [S3 output](s3.md), grant suitable storage identities to both roles.
3. Permit driver access to the Kubernetes API and database. Allow Pod-to-Pod Spark RPC, block transfers and Celeborn lifecycle manager connections and allow both roles access to DNS, storage, and Celeborn masters and workers. Spark advertises the current IPv4 Pod IP directly. No Service routes replacement executors to the old driver. Cluster-specific network policies must allow these connections, including dynamic ports.
4. Provision versioned Secrets from the secret manager. `batch-ha-retention-v1` contains the independent 32-byte random binary authority key named `key`. This Secret is excluded from the executor template. `batch-ha-keys-v1` contains a raw random **32-byte** `frame.key` and a separate random single-line `spark` secret of at least 32 characters. `batch-ha-db-v1` contains `password` and the PostgreSQL CA `ca.crt`. Only the driver mounts database credentials. The [executor template](../deploy/kubernetes/executor.yaml) receives the two shared files at the same paths as the driver. Spark reads the authentication file directly. Keep secret values out of SQL, properties, image layers and CLI arguments.

For example, with those files prepared in a protected directory outside the build context, run the following once. Use versioned, immutable Secrets and ConfigMaps. The examples use `jq` to set immutability before creation.

```bash
set -eo pipefail
kubectl -n batch-ha create secret generic batch-ha-retention-v1 \
  --from-file=key="$keys/retention.key" --dry-run=client -o json |
  jq '.immutable=true' | kubectl -n batch-ha create -f -
kubectl -n batch-ha create secret generic batch-ha-keys-v1 \
  --from-file="$keys/frame.key" --from-file="$keys/spark" --dry-run=client -o json |
  jq '.immutable=true' | kubectl -n batch-ha create -f -
kubectl -n batch-ha create secret generic batch-ha-db-v1 \
  --from-file="$keys/password" --from-file="$keys/ca.crt" --dry-run=client -o json |
  jq '.immutable=true' | kubectl -n batch-ha create -f -
kubectl -n batch-ha create configmap rollup-001 \
  --from-file=deploy/kubernetes/job.properties --dry-run=client -o json |
  jq '.immutable=true' | kubectl -n batch-ha create -f -
kubectl create -f deploy/kubernetes/job.yaml
kubectl -n batch-ha get pods -w
```

The example runs a deterministic SQL aggregation. To mount a separate SQL file, replace `sql=...` with `sqlFile=/etc/batch-ha/query.sql` and add `--from-file=query.sql=/path/to/query.sql` when creating the ConfigMap. Use a fresh ConfigMap, Job name and run ID for each new request. Match `HA_DRIVER_MEMORY` with the desired JVM heap and allow headroom for off-heap memory, native allocations and the JVM in the driver container limit.

## Failure handling

- A candidate initializes or verifies the durable request, waits for any prior owner and claims at most one term. Only the winner starts Spark. The downward API supplies the current Pod name, namespace and IP. Spark sets executor owner references to that Pod's UID. Normal shutdown removes executors. After a hard crash the [executor reaper](../deploy/kubernetes/reaper.yaml) can reclaim executors while the owning Pod is still present. Failed Pod objects can persist until the finished Job is collected.
- The driver thread reports scheduler health and progress. A separate thread in the same JVM calls the transactional lease monitor at most five seconds apart under normal conditions. A deadline violation revokes the term before stopping the JVM. Transient database errors retry within the monotonic renewal budget. Failure to confirm renewal before the safety margin stops the JVM and the next candidate waits for lease expiry. A whole-JVM stall stops updates to the liveness file. The kubelet terminates a stale container and the Job replaces the Pod. Startup allows about three minutes for classpath verification and database admission. Probe and node eviction delays, controller backoff, scheduling and image pulls all affect takeover time.
- Exit 0 follows durable success, including rediscovery after a lost success response. Exit 20 signals `FAILED`, `CANCELLED` or `REPLAY_BLOCKED` and makes the Job fail immediately. Other failures consume Kubernetes retries. A replacement can finalize an exhausted attempt budget without launching Spark. Keep `backoffLimit` above `maxAttempts` with room for startup failures. If Kubernetes exhausts its own budget first, check the database before resubmission.
- Collect logs from every driver Pod before the 24-hour Job TTL. Test with an expendable run by deleting the active Pod after a seal, then verify a new Pod and term, changed executor owner UID, retained-range hits, a single final output pointer and correct result rows. Separately test scheduler stalls, complete JVM freezes and database failover in staging.

### Reclaiming stranded executors

Set the reaper image in `deploy/kubernetes/reaper.yaml` to the same immutable release as the Job and apply the manifest in the dedicated namespace. The separate CronJob runs once a minute. Its identity can list, get and delete Pods in that namespace. Keep the namespace closed to other workloads. The reaper requires matching application and component labels, one Pod owner reference, an exact owner name and UID, and a terminal driver phase. Deletes use a resource version precondition. A live, unknown or replaced owner is left alone. Kubernetes garbage collection still handles deleted owners. Monitor failed or missed CronJobs and `HA REAP` logs.

### Celeborn retention

Deploy the exact master, worker and client from the [fork build](../README.md#build-the-pinned-forks) together. The original 0.7.0 server cannot authenticate replacement reads. On every master and worker configure the service with the matching internal endpoints. Example for a single test master:

```properties
celeborn.auth.enabled true
celeborn.internal.port.enabled true
celeborn.master.endpoints celeborn-master.internal:9097
celeborn.master.internal.endpoints celeborn-master.internal:19097
celeborn.master.internal.port 19097
celeborn.master.heartbeat.application.timeout 1800s
```

Mount the **same immutable authority key version** on all masters and trusted drivers. Export `CELEBORN_RETAINED_KEY_FILE` with the absolute file path on each. The [driver Job](../deploy/kubernetes/job.yaml) uses `/run/batch-ha/authority/key`. Workers retrieve application credentials over the private master channel. Block access to internal endpoints from workload Pods and other networks, including executor Pods. Protect the internal channel in transit. Limit driver access to a dedicated namespace and enforce which Secrets Pods can mount through admission policy. Permission to create Pods can otherwise expose Secrets in that namespace.

Use `spark.celeborn.auth.enabled=true` on Spark and `celebornRetentionSeconds=1800` for the example above. Measure maximum gaps including multiple Job retries. A scheduled replacement must authenticate and heartbeat before the master expires the earlier producer. No Job restart can regenerate a missing worker replica without replay. Verify replication and failure-domain placement on the service. See [retention details](architecture.md#cross-application-celeborn-reads).

## Inspect or intervene

Use a short-lived administrative Pod with the original image and mounts. The following uses the edited Job file and removes driver probes and API credentials. Choose one action from `status`, `metrics`, `cancel`, `retry-read`, `allow-replay`, `reconcile` `gc-dry-run` or `gc`.

```bash
action=status
pod=$(kubectl create --dry-run=client -f deploy/kubernetes/job.yaml -o json |
  jq --arg action "$action" '{
    apiVersion: "v1", kind: "Pod",
    metadata: {generateName: "ha-admin-", namespace: .metadata.namespace},
    spec: (.spec.template.spec |
      del(.serviceAccountName, .containers[0].startupProbe, .containers[0].livenessProbe) |
      .volumes |= map(select(.name != "retained-authority")) |
      .containers[0].volumeMounts |= map(select(.name != "retained-authority")) |
      .containers[0].env |= map(select(.name != "CELEBORN_RETAINED_KEY_FILE")) |
      .automountServiceAccountToken = false |
      .containers[0].args[0] = $action)
  }' | kubectl create -f - -o name)
kubectl -n batch-ha logs -f "$pod" --pod-running-timeout=2m
kubectl -n batch-ha get "$pod" -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}'
kubectl -n batch-ha delete "$pod"
```

Cancel through the database to fence publication. Deleting only a Pod triggers replacement. After repairing a quarantined seal, use `retry-read` to keep it, or authorize recomputation with `allow-replay`. These commands only update the database for Kubernetes requests. Submit a fresh Job with a different `metadata.name`, the **same** run ID in `args` and unchanged ConfigMap and image. Do this only with remaining attempt budget. Inspect the published paths and follow the [retention procedure](operations.md) before garbage collection.

## Two-worker failure drill

The Actions harness [bin/test-kind](../bin/test-kind) builds the unprivileged release image, starts a control plane and two workers, mounts the same test storage, starts PostgreSQL and the pinned Celeborn services, migrates the journal and kills the driver after a seal. It cordons the original worker and requires the replacement to finish on another worker. It also plants an owned Pending executor and an unrelated Pod to check reaper selection. Time is measured from observation of the failed Pod to observation of success. The test preserves the original worker for shared services. It exercises rescheduling on one physical host. Real node loss, eviction, partitions, zone outages, identity renewal and API outages require staging.

## Single-node failure drill

[bin/test-kubernetes](../bin/test-kubernetes) requires a disposable single-node kind cluster, kubectl, Python 3 with PyYAML, and the pinned Celeborn distribution in `CELEBORN_HOME`. The following uses rootless Podman. Run it in a dedicated test environment. The script refuses any current context other than `kind-spark-ha-lab`. The hostPath and loopback fixtures are test-only.

```bash
set -eo pipefail
export KIND_EXPERIMENTAL_PROVIDER=podman
lab=$(mktemp -d)
export KUBECONFIG="$lab/config"
systemd-run --user --scope -p Delegate=yes kind create cluster --name spark-ha-lab \
  --kubeconfig "$KUBECONFIG" --wait 120s
node=spark-ha-lab-control-plane
podman cp "$CELEBORN_HOME" "$node:/opt/celeborn"
podman exec "$node" install -d -m 0750 -o 185 -g 185 /tmp/ha-test
podman pull docker.io/library/postgres:16-alpine
podman build -f "$release/deploy/kubernetes/Dockerfile" -t localhost/batch-ha:lab "$release"
for image in docker.io/library/postgres:16-alpine localhost/batch-ha:lab; do
  podman save "$image" | podman exec -i "$node" ctr -n k8s.io images import -
done
bin/test-kubernetes
kind delete cluster --name spark-ha-lab
```

The test creates a fresh namespace, real Spark driver and executor Pods, PostgreSQL, and a Celeborn master and worker. It sends SIGKILL to the first driver JVM immediately after a seal, keeps its failed Pod, and verifies takeover, a seal hit and publication in term two. It then creates two Pending executor fixtures. The reaper must delete the one owned by the failed driver while leaving the unowned one. The namespace is deleted on success. Failed fixtures remain available for inspection on the disposable cluster.

This test passed on Kubernetes v1.34.0 under kind. It exercises the control plane and real Pods on one physical host. Multi-node eviction, unavailable zones, network policies, cloud workload identity, remote durable volumes and a managed PostgreSQL failover still need qualification in the target environment.
