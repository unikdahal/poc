# lc_python_runner

Run tenant-supplied Python from Spark SQL on a shared Kyuubi engine. Each physical call in each nonempty Spark task attempt uses a fresh Python process in its own **Kubernetes Job and gVisor sandbox**. Empty global summaries also start a worker. The Spark executor keeps normal networking. The Kubernetes worker has no external network route, broker socket or service-account token.

| Start here | What it covers |
| --- | --- |
| [Architecture and diagrams](DESIGN.md) | Signed identities, Catalyst rewrites, grouping, Arrow lifetimes, protocol, resource limits, cleanup and evidence |
| [Interactive diagrams](docs/architecture.html) | Open the local HTML file offline to trace a query, its buffers and cancellation |
| [Kubernetes deployment and operations](deploy/kubernetes/README.md) | Build and pin images, configure Kyuubi, enforce admission, validate a canary, monitor and roll back |
| [Hosted checks](https://github.com/unikdahal/poc/actions/workflows/lc-python-runner.yml?query=branch%3Afeat%2Flc-python-runner) | Disposable Linux, Docker and kind clusters with real gVisor |

**Release status** — candidate for an isolated staging cluster. The current transport carries data through the Kubernetes API server. Measure it against the workload and review shared-engine permissions before admitting untrusted tenants. The platform owns authentication, table and cache authorization, the registry and the isolated image build service. SQL cannot upload code or choose a tenant or container image.

## Example queries

```sql
SELECT id, upper(lc_python_runner(m.score(id * 2)).label) AS label,
       lc_python_runner(m.score(id * 2)).x + 10 AS adjusted
FROM range(10)
WHERE lc_python_runner(m.score(id * 2)).valid;

SELECT id % 2 AS k, lc_python_runner(m.total(id), id % 2).x AS total
FROM range(10);

SELECT lc_python_runner(other.double(lc_python_runner(m.score(id)).x + 1)).x
FROM range(3);
```

The second query returns totals of 20 and 25 for keys 0 and 1. Omit the grouping arguments to summarize all rows. An empty argument list such as `m.width()` requests the entire input relation. SQL field names come from the registration.

## Run the tests

The [workflow](../.github/workflows/lc-python-runner.yml) runs [the Kubernetes integration suite](tests/kubernetes.sh) on kind with containerd. Its second job installs gVisor on a disposable GitHub-hosted Linux runner and runs [tests/ci.sh](tests/ci.sh). It builds two distinct fixture images and runs Spark through the same launcher and broker as the isolation probes. It publishes the JAR and Surefire reports.

For a quick JVM and Arrow developer loop with Java 17, Maven and Python 3.12+, run the commands below from this directory. **Only use the checked-in trusted fixtures in this mode.** The fixture launcher bypasses isolation and is never included in the production JAR.

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install pyarrow==23.0.1 numpy==2.4.3
LC_LAUNCHER="$PWD/tests/trusted-fixture" mvn -B -ntp verify
```

## Alternative deployment with a Docker host broker

For Kubernetes follow the [deployment guide](deploy/kubernetes/README.md). The following setup is for a trusted application using the explicit session registration API and a Docker host broker. Never give a worker or executor the Docker socket.

1. Build with `mvn -B -ntp -DskipTests package` on Java 17. Put the resulting `target/lc-python-runner_2.12-0.1.0-SNAPSHOT.jar` and `org.apache.datafusion:comet-spark-spark3.5_2.12:1.2.0` on driver and executor classpaths. Tested with Spark 3.5.9 and Scala 2.12.18. Comet supplies the shaded Arrow classes even with native execution disabled.
2. Enable the extension at engine creation. Keep your existing Comet shuffle manager if configured. These settings use Spark shuffle and enable native ranges for exercising the examples.

```properties
spark.sql.extensions=org.apache.comet.CometSparkSessionExtensions,org.apache.spark.sql.lc.RunnerExtensions
spark.comet.enabled=true
spark.comet.shuffle.enabled=false
spark.comet.exec.range.enabled=true
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=512m
```

3. On an isolated build host, build the worker and one image per approved dependency environment. Use a platform-controlled Dockerfile. Never evaluate user code or install arbitrary source packages on the driver, executor or broker. CI uses a separate test Dockerfile containing diagnostic probes.

```bash
docker build -f runtime/Dockerfile -t lc-worker:base .
package_dir=$(mktemp -d)
mkdir "$package_dir/modules"
cp examples/m.py "$package_dir/modules/"
docker build -f runtime/Module.Dockerfile -t lc-worker:m "$package_dir"
docker image inspect lc-worker:m -f '{{.Id}}'
```

4. Distribute the same image by immutable ID to each worker node. Install [runsc](https://gvisor.dev/docs/user_guide/quick_start/docker/) as a Docker runtime and enable cgroups v2. Keep the Docker socket and broker process outside the executor pod. Run one supervised broker per daemon. Prepare `/run/lc` as a broker-owned, setgid directory with executor group access and no executor write permission. Use an operator-owned tenant file like this, replacing the sample ID with the full image ID.

```json
{
  "tenant-1": {
    "slots": 4,
    "images": ["sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]
  }
}
```

```bash
python3 -I runtime/broker.py --executor-uid 185 --tenants /etc/lc/tenants.json --slots 8 --socket /run/lc/runner.sock
```

5. Mount the socket directory read-only in the executor at `/run/lc`. Install [runtime/launch.py](runtime/launch.py) as a trusted executable at `/opt/lc/launch.py` with `/usr/bin/python3` version 3.10+ on Linux. No PyArrow dependency is needed in the executor. The optional executor environment overrides are `LC_LAUNCHER` and `LC_SOCKET`. Do not expose them through user SQL.
6. In a trusted application embedding Spark, use one SparkSession per authenticated tenant. Install the immutable snapshot before parsing SQL. The host supplies `spark` and `imageId`. The third example also requires a separate image and registration for `other.double`.

```scala
import org.apache.spark.sql.lc.{Registration, Registry}
import org.apache.spark.sql.types.StructType

val one = StructType.fromDDL("x BIGINT")
Registry.install(spark, "tenant-1", Map(
  "m.score" -> Registration(imageId, StructType.fromDDL("x BIGINT, valid BOOLEAN, label STRING")),
  "m.width" -> Registration(imageId, one),
  "m.total" -> Registration(imageId, one, summary = true)
))
```

There is no SQL command for uploading code, choosing the tenant or replacing a binding. Refresh registrations by installing a new snapshot in a fresh session. The platform owns authentication, the durable registry and image publication.

## Python contract

See [examples/m.py](examples/m.py). A row-preserving function receives a `pyarrow.RecordBatch`. Return a record batch or an ordered dict of columns with exactly the registered names, types and input row count, in input order. Read computed arguments by position. When keys are present a chunk stays within one key, but a large group can span calls.

A summary receives an iterator of batches for exactly one group and returns one row in the same format. Accumulate incrementally to stay within the worker memory limit. A group without keys receives an empty iterator for an empty input. An empty keyed input produces no groups.

```python
import pyarrow.compute as pc

def total(batches):
    value = sum(pc.sum(batch.column(0)).as_py() or 0 for batch in batches)
    return {"x": [value]}
```

## Optional internal service for Docker only

With no policy, every worker starts with networking disabled. To enable a specific image, create a broker-controlled Docker network named `lc-egress` with a route to the approved service. Supply `--policy /etc/lc/services.json` to the broker. Use the trusted base image ID as the relay and the module image ID as the policy key. Example values follow.

```json
{
  "service_cidr": "10.96.0.0/12",
  "relay_image": "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "services": {
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa": ["10.96.7.42", 443]
  }
}
```

The guest connects to `lc-service:8443`. Use TLS with the service's actual server name. The relay forwards bytes to the fixed numeric endpoint. A private CIDR alone cannot establish service identity. Verify the IP against the Kubernetes service inventory and manage IP reuse. Do not approve a general proxy, a metadata service or the Kubernetes API. Use separate image IDs for tenants with different network policies.
