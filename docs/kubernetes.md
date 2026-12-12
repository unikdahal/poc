# Running Ember on Kubernetes

Ember ships as a container image (`Dockerfile`) and a Helm chart
(`deploy/helm/ember`). This page covers what the chart sets up, how to point
it at your event logs, how to put it behind a proxy with access control, and
how to size it.

## What runs

| | |
|---|---|
| Replicas | 1. The catalog is SQLite and the index lives on one volume, so one pod owns it. The Deployment uses the `Recreate` strategy: the old pod stops before the new one starts. |
| Port | 18080 (`http`) |
| `/healthz` | liveness. 200 while the process answers, 503 if a log-directory scan has been running longer than `ember.health.scanStallTimeout` (30 min), which usually means a hung storage call. |
| `/readyz` | readiness. 503 until the first scan of the log directory has finished, then 200. A scan that could not list the directory still counts as done, and the body says why. |
| `/metrics` | Prometheus (enable `metrics.serviceMonitor` for the Prometheus Operator) |
| `/data` | PersistentVolumeClaim: catalog, snapshots, statement index, Parquet warehouse. The claim has `helm.sh/resource-policy: keep`, so uninstalling the release does not drop the index. |
| `/tmp` | emptyDir (`tmp.sizeLimit`, 8Gi by default) for SQL console spills |
| User | 65532, non-root, read-only root filesystem, no capabilities, `RuntimeDefault` seccomp |
| SIGTERM | stops accepting connections and lets in-flight requests finish (`terminationGracePeriodSeconds`, 60 s). Every index file is written under a temporary name and renamed, so stopping mid-write loses nothing. |

## Install

The chart uses the public image `docker.io/unikdahal/ember`, for amd64 and
arm64. Its tags are:

- `0.2.0`, the version in `Cargo.toml`;
- `latest`;
- `sha-<commit>`, a fixed tag to pin.

### Publishing

Every push to `shs-rs-v2` whose tests pass publishes the image. So does
"Run workflow" on the ci workflow in the Actions tab. The version tag is
replaced by each publish until the version changes. To pin an exact build,
deploy its `sha-<commit>` tag.

Bump the version in `Cargo.toml` and in the chart's `version` and
`appVersion` together; CI checks they agree. Publishing needs a `DOCKERHUB_TOKEN`
repository secret: a Docker Hub access token with Read & Write scope. If the
Docker Hub account name differs from the GitHub owner, also set a
`DOCKERHUB_USERNAME` repository variable. Each architecture is built on its
own runner and tested before anything is pushed:

- it runs as uid 65532 with a read-only root filesystem;
- `/readyz` turns ready and every fixture application is listed;
- the UI is served;
- SIGTERM exits cleanly.

### Building your own image

```bash
docker build -t registry.example.com/ember:0.2.0 .
docker build --build-arg CARGO_FEATURES=hdfs -t registry.example.com/ember:0.2.0-hdfs .   # hdfs:// support
```

A minimal install for logs in S3, with IRSA:

```yaml
# values-prod.yaml
image:
  repository: registry.example.com/ember
  tag: "0.2.0"
serviceAccount:
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/spark-history
sparkConf:
  spark.history.fs.logDirectory: s3a://data-platform-logs/spark-events
  spark.hadoop.fs.s3a.endpoint.region: eu-west-1
persistence:
  size: 50Gi
resources:
  requests: {cpu: "2", memory: 8Gi}
  limits: {memory: 8Gi}
```

```bash
helm upgrade --install spark-history deploy/helm/ember -n data -f values-prod.yaml
kubectl -n data rollout status deploy/spark-history-ember
```

`sparkConf` becomes `spark-defaults.conf`, the same keys Spark's own history
server reads. The chart owns the port, the data directory and whatever it
derives from `proxyBase` and `auth`. A change to `sparkConf` rolls the pod,
because the pod template carries a checksum of the rendered config.

## Event-log storage

Ember reads the `spark.hadoop.*` settings your Spark jobs already use to write
the logs, so the history server needs no second copy of the storage
configuration. `ember.storage.<opendal option>` overrides anything derived.

**Credentials.** Prefer workload identity to keys. With nothing set
explicitly, each cloud's default chain is used:

| Cloud | Identity | Chart values |
|---|---|---|
| AWS | IRSA (web identity), EKS Pod Identity, instance profile | `serviceAccount.annotations: {eks.amazonaws.com/role-arn: ...}` for IRSA; nothing for Pod Identity |
| Azure | AKS workload identity, managed identity | `serviceAccount.annotations: {azure.workload.identity/client-id: ...}` and `podLabels: {azure.workload.identity/use: "true"}` |
| GCP | GKE workload identity | `serviceAccount.annotations: {iam.gke.io/gcp-service-account: ...}` |

**S3 (`s3a://`).** Ember maps these settings:

- `fs.s3a.endpoint`. Ember uses plain HTTP when `fs.s3a.connection.ssl.enabled=false`.
- `endpoint.region`. If it is not set, Ember derives the region from an AWS endpoint, then reads `AWS_REGION`.
- `access.key`, `secret.key`, `session.token`.
- `path.style.access`:
  - it defaults to virtual-hosted requests on AWS;
  - it defaults to path-style requests behind a custom endpoint (MinIO, Ceph);
  - an explicit setting wins.
- `aws.credentials.provider`:
  - `AssumedRoleCredentialProvider` with `assumed.role.arn`, `.session.name`, `.external.id` and `.session.duration`;
  - `AnonymousAWSCredentialsProvider` for public buckets.
- Per-bucket overrides `fs.s3a.bucket.<bucket>.<key>` win, as in Hadoop.

**Azure.** `abfss://container@account.dfs.core.windows.net/path` uses the Data Lake
Storage Gen2 API on the dfs endpoint, and `wasbs://` the Blob API. `fs.azure.account.auth.type`
(optionally suffixed with the account host, as in Hadoop) selects:

- `SharedKey` (default): `fs.azure.account.key[.<host>]`
- `OAuth` with `ClientCredsTokenProvider`: `fs.azure.account.oauth2.client.id`, `.client.secret`, `.client.endpoint`
- `OAuth` with `MsiTokenProvider` or `WorkloadIdentityTokenProvider`: the default chain, no further settings
- `SAS`: `fs.azure.sas.fixed.token`

**Permissions.** Ember needs list and read on the log prefix. It writes only if
you enable Spark's event-log cleaner (`spark.history.fs.cleaner.enabled=true`).
The cleaner then also needs delete.

**Secrets.** If you must use keys, keep them out of the ConfigMap. Ember
supports two ways:

1. Reference environment variables, as Spark does: put
   `spark.hadoop.fs.s3a.secret.key: ${env:S3_SECRET_KEY}` in `sparkConf` and
   set `env` with a `secretKeyRef`.
2. Supply a second properties file from a Secret (`secretConf.existingSecret`).
   Ember reads it after `spark-defaults.conf`, and later files win.

## Behind a proxy, under a path

Set `proxyBase: /spark-history` (Spark's `spark.ui.proxyBase`). Every link,
redirect, asset URL and API call that Ember emits carries the prefix, in the
new UI, the classic Spark UI and the SPA's client-side routes alike. Ember
accepts requests with or without the prefix, so the ingress may pass the path
through or strip it.

```yaml
proxyBase: /spark-history
ingress:
  enabled: true
  className: nginx
  hosts:
    - host: tools.example.com
      paths: [{path: /spark-history, pathType: Prefix}]
```

Without `proxyBase`, Ember also honours a Knox-style `X-Forwarded-Context`
header per request, as Spark does.

## Access control

Ember follows Spark's history-server ACLs (`spark.history.ui.acls.enable`).
Like Spark, it does not authenticate users itself. It reads the user, and
optionally their groups, from headers set by an authenticating proxy in front
of it, such as oauth2-proxy or an ingress with external auth:

```yaml
auth:
  aclsEnabled: true
  adminUsers: [alice]                 # spark.history.ui.admin.acls
  adminGroups: [data-platform]        # spark.history.ui.admin.acls.groups
  userHeader: X-Auth-Request-User
  groupsHeader: X-Auth-Request-Groups # comma-separated
networkPolicy:
  enabled: true
  from:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: oauth2-proxy}}
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
```

**Who may see an attempt.** These people may see an attempt, exactly as in Spark:

- its owner (`sparkUser`);
- the users in its own `spark.admin.acls` and `spark.ui.view.acls`;
- members of the groups in its own `spark.admin.acls.groups` and `spark.ui.view.acls.groups`;
- history admins.

`*` admits everyone.

**Behaviour per surface:**

| Surface | With ACLs on, for a non-admin |
|---|---|
| `/api/v1/applications`, the classic history listing | unfiltered, as in Spark |
| `/api/v1/applications/{id}/...`, `/history/{id}/...`, `/classic/...`, `/v2/apps/{id}/...`, `/v2/queries/{id}/...`, `/v2/diff` | 403 for an attempt the viewer may not see. The API returns Spark's message `user "bob" is not authorized`. |
| Runs list, statement search, table and pipeline runs, query runs | only attempts the viewer may see; search counts and histograms exclude the rest |
| SQL console, table and pipeline catalogues, cost profiles | history admins only: they span every application |
| A request without the user header | 401: it did not come through the proxy |
| `/healthz`, `/readyz`, `/metrics` | open, so probes and Prometheus need no identity |

Two things follow from trusting headers:

- **Only the proxy may reach Ember.** Enable `networkPolicy` and list the proxy, the ingress controller and Prometheus as peers. With the policy on and no peers listed, nothing can connect.
- **ACLs need a user header.** With `aclsEnabled` but no `userHeader`, no request carries a user, and Spark's semantics then restrict nothing. Ember logs a warning at startup.

An attempt's ACLs are read from the index. An attempt that is not indexed yet
appears in lists only for its owner, and opening it loads it, as in Spark.

## S3 profile for 20,000 engines on 5 GB RAM and a 15 GB PVC

Use [values-s3-5gb.yaml](../deploy/helm/ember/values-s3-5gb.yaml) when
S3 holds the history and developers mainly search recent statements and
compare Comet execution. The profile requests two CPUs, sets the memory
request and limit to `5G`, and requests a `15G` PVC. Kubernetes uses decimal
units here. Ember cache sizes use binary units.

Use a dedicated log prefix containing Spark logs and rolling
`eventlog_v2_*` directories. Grant the pod list and read access to that
prefix. The cleaner stays off. Use a fresh claim for a trial, since
changing the size in Helm cannot shrink an existing claim. The zero
snapshot quota and SQL budget can evict previously cached data on a
reused claim. Disabling the warehouse leaves existing Parquet files in
place.

Put your bucket, region and workload identity in a site override. Pin an
image published from a commit containing this profile.

```yaml
# site.yaml
image:
  tag: "sha-RELEASED_COMMIT"
serviceAccount:
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/spark-history
sparkConf:
  spark.history.fs.logDirectory: "s3a://example-bucket/spark-events/"
  spark.hadoop.fs.s3a.endpoint.region: "eu-west-1"
```

```bash
helm upgrade --install ember ./deploy/helm/ember \
  -f deploy/helm/ember/values-s3-5gb.yaml -f site.yaml
```

### What developers can see

- **Engines** lists every age. Every 120 seconds the server pages through
  the prefix, grouping rolling files from that listing. It reuses the
  persisted listing for unchanged logs. The first range is 64 KiB. Plain
  logs can also need a 64 KiB tail. Headers that span multiple ranges
  cost more. Compressed logs defer end details until replay.
- **Query history** fills as the server replays finished logs modified in
  the past 24 hours, newest first. Opening an older engine requests its
  replay. Each full replay reads the log from S3, with ranges that grow
  to 8 MiB. If the entire 5 TB changes in a day, background indexing can
  still read all 5 TB. Reduce `ember.index.maxAge` if the queue grows.
  Setting it to zero includes all ages.
- **SQL compare** uses stored Comet summaries for completed statements
  with a retained plan and a summary up to 32 KiB. Full plans and cache
  misses can require replay. Only the last 500 SQL executions are retained
  per engine. Task views sample up to 20,000 rows per stage and 150,000
  per application. Aggregate job and stage totals are computed separately.
- **SQL console** is disabled because this profile skips the Parquet
  warehouse. It also skips full application snapshots. Expect a cold
  open after a restart or UI cache eviction.

### Capacity and acceptance checks

The statement index has a seven-day retention setting and an 8 GiB
compressed file budget. Whichever limit is reached first determines
coverage. Quota eviction removes the oldest UTC day first, then the
oldest written file within that day. Evicted statements can disappear
from search while the engine is still listed. The catalog, filesystem
overhead, temporary writes and listing also need space. The server pauses
indexing below 2 GiB free. That check runs between jobs and cannot
guarantee that a single large write fits.

One cold replay uses two parser threads. The server retains one live
tail, up to 640 MiB of estimated UI cache and 192 MiB of statement
metadata. Background replay pauses at 2,900 MiB RSS. Already running
requests, decoded plans, large SQL strings and the filesystem cache can
still consume the remaining memory. Validate the largest engines before
routing the whole team to the pod.

1. Check `/v2/status` after `scansDone` reaches one. Compare `applications`
   with the expected count. Watch `listingFailures`, `indexQueue`,
   `indexFailures`, `rssBytes` and the pod's cgroup memory during peak
   traffic. If `ember_listing_failures_total` keeps growing, check S3
   permissions and timeouts. Ember retries failed reads on the next scan.
2. Use `/metrics` to alert on `ember_data_disk_pressure == 1`, growth in
   `ember_query_evictions_total` and `ember_query_index_bytes` approaching
   8 GiB. Check PVC free space and inode usage separately.
3. Search a busy hour, compare two statements, then open a large plan.
   Restart with the same PVC. With unchanged logs and indexing caught up,
   `listingToRead` and `indexedThisRun` should both be zero.
4. For a repeatable test, [the S3 simulator](../tools/s3_discovery.py)
   checks paginated requests and restart using virtual 250 MB objects.
   [The container workload](../tools/scale_workload.py) indexes 20,000
   small local fixtures on a disposable Actions runner. Neither test
   measures production S3 bandwidth or replays 5 TB of event bodies.

### Reference measurements

The [review image run](https://github.com/unikdahal/poc/actions/runs/48918860066)
used a development build. The runner limited the local indexing workload to
two CPUs and 5,000,000,000 bytes of memory on a 15,000,000,000-byte ext4
volume. These figures are reproducibility checks. Real logs vary in task
count, SQL length, compression and plan complexity.

| Workload | Observed result |
|---|---|
| S3 protocol simulation with 10,000 plain logs and 10,000 rolling directories | 30 listing pages and 40,000 reads of 64 KiB. Restart used 30 listing pages and zero log reads. |
| 20,000 short local logs with one Comet statement each | 34.2 s for the first index. Restart took 2.34 s and reindexed zero logs. |
| Three metadata searches in each phase | First search 953–1,003 ms. Subsequent searches 102–120 ms. |
| Local resource use across both phases | Up to 168 MiB sampled process RSS and 100 MiB of allocated disk space, rounded up. RSS sampling can miss brief peaks and excludes the filesystem cache. |

For high event counts in one engine, [the task replay check](../tools/task_workload.py)
streams 500,000 synthetic task starts and ends into a zstd log. With an
Actions-built image already loaded, run the following from the repository
root on Linux with `zstd` installed. Supply the tag of your loaded image.

```bash
python3 tools/task_workload.py podman docker.io/library/ember:review
```

The check verifies that Spark's job and stage endpoints still count all
500,000 completed tasks while the timeline retains at most 20,000 rows.
The task pairs repeat the same metrics and compress unusually well. Use
a representative sample from the actual cluster to estimate bandwidth.

## Sizing

| | |
|---|---|
| Memory | Set requests equal to limits. Defaults are sized from the container's memory limit: the UI cache gets 20%, background indexing pauses above 60%, one cold replay runs at a time under 8 GiB, and the default task row count targets 15% of the limit per application. Large plans, accumulators and statement histories add memory beyond the task budget. |
| CPU | A cold replay uses as many parser threads as the container's CPU quota (up to 8 without one; `EMBER_CPUS` overrides). Set a CPU limit: a pod with a 0.5-CPU request and no limit otherwise sizes for 8 threads. A running engine's tail costs a few percent of a core. |
| Disk | Measure the statement index, catalog and optional warehouse on representative logs. The size depends on the event mix. Snapshots of loaded applications are capped at `ember.snapshots.maxDiskUsage` (falls back to `spark.history.store.maxDiskUsage`, then 10g), and the least recently used are dropped. |

Ember runs as a single replica: there is no HA mode. A restart restores the
saved listing and re-reads only logs that changed, and every index it built
survives on the volume.

### Large log directories

Measured against an S3-compatible server holding 9,400 logs, 1.13 TB, 7,400
of them (1.09 TB) modified in the last 10 days, with
`ember.memory.limitMb=5120` on 2 shared CPUs:

| | |
|---|---|
| Ready (`/readyz`) | 2 s after start: the directory is listed, applications appear newest first as their heads are read |
| Listing all 7,400 logs | about 8 s, one 256 KiB ranged read per log (1.9 GB); the 2,000 older logs cost no reads |
| Background indexing | about 180 MB/s of event log on 2 cores; peak RSS 483 MB over 7 minutes |
| Four 410 MB applications opened at once, during indexing | peak RSS 975 MB |
| Restart | the saved listing of 7,400 applications loads in 31 ms; no log is re-read |

Indexing reads every byte once: at that rate 1 TB takes about 1.5 hours per
2 cores, newest applications first, and only once. Until an application is
indexed, opening it replays its log (seconds for a few hundred MB).

