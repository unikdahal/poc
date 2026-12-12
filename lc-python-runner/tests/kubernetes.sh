#!/usr/bin/env bash
# Disposable GitHub runner only. The broker receives a namespace-scoped token.
set -euo pipefail
export LC_SOCKET="$RUNNER_TEMP/kube.sock" LC_LAUNCHER="$PWD/runtime/launch.py"
node=lc-control-plane
kind create cluster --name lc --config deploy/kubernetes/kind.yaml --wait 180s
for file in runsc containerd-shim-runsc-v1; do
  docker cp "$RUNNER_TEMP/$file" "$node:/usr/local/bin/$file"
done
docker cp deploy/kubernetes/runsc.toml "$node:/etc/containerd/lc-runsc.toml"
docker exec "$node" systemctl restart containerd
kubectl wait --for=condition=Ready nodes --all --timeout=120s
kubectl label node "$node" lc.example.com.node-restriction.kubernetes.io/sandbox=true
kubectl apply -f deploy/kubernetes/workers.yaml
kubectl -n lc-workers get networkpolicy
docker build -f runtime/Dockerfile -t lc-worker:base .
mkdir -p "$RUNNER_TEMP/bundle/modules"
cp examples/m.py tests/probes.py "$RUNNER_TEMP/bundle/modules"
docker build -f runtime/Module.Dockerfile -t lc-worker:kind "$RUNNER_TEMP/bundle"
kind load docker-image lc-worker:kind --name lc
repo=docker.io/library/lc-worker
digest=$(docker exec "$node" ctr -n k8s.io images ls | awk '$1=="docker.io/library/lc-worker:kind"{print $3}')
[[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]
docker exec "$node" ctr -n k8s.io images tag --force "$repo:kind" "$repo@$digest"
export LC_TEST_IMAGE="$digest"
cat > "$RUNNER_TEMP/tenants.json" <<EOF
{"tenant-1":{"images":["$digest"],"slots":4},
 "tenant-2":{"images":["$digest"],"slots":1}}
EOF
printf '{"namespace":"lc-workers","images":{"%s":"%s@%s"}}\n' "$digest" "$repo" "$digest" > "$RUNNER_TEMP/kube.json"
python3 deploy/kubernetes/admission.py "$RUNNER_TEMP/kube.json" | kubectl apply -f -
python3 tests/admission.py
config="$RUNNER_TEMP/broker.kubeconfig"
kubectl config view --raw --minify -o json | python3 -c '
import json, sys
data=json.load(sys.stdin)
data["users"]=[{"name":"broker", "user": {"tokenFile":sys.argv[1]}}]
data["contexts"][0]["context"]["user"]="broker"
print(json.dumps(data))' "$RUNNER_TEMP/token" > "$config"
(umask 077; kubectl -n lc-engine create token lc-broker --duration=20m > "$RUNNER_TEMP/token")
if kubectl --kubeconfig "$config" auth can-i get secrets -n lc-workers; then exit 1; fi
if kubectl --kubeconfig "$config" auth can-i create pods -n lc-engine; then exit 1; fi
KUBECONFIG="$config" python3 -I runtime/broker.py --tenants "$RUNNER_TEMP/tenants.json" \
  --kubernetes "$RUNNER_TEMP/kube.json" --socket "$LC_SOCKET" &
broker=$!
trap 'kill "$broker" || true; kubectl -n lc-workers get jobs,pods' EXIT
for _ in {1..120}; do
  [[ ! -S $LC_SOCKET ]] || break
  sleep .1
done
test -S "$LC_SOCKET"
python3 tests/test_kubernetes.py
mvn -B -ntp -Dtest=RunnerTest#oneToOne+comet+grouped+sparkCancellation+executionMetrics+diagnostics verify
kubectl -n lc-workers wait --for=delete jobs --all --timeout=45s || test -z "$(kubectl -n lc-workers get jobs -o name)"
test -z "$(kubectl -n lc-workers get pods -o name)"

# Now use a real in-cluster projected ServiceAccount and executor UID. Only the
# fixture image, concrete worker ID and broker image differ from the deployment.
docker build -t lc-broker:kind -f runtime/Broker.Dockerfile .
bundle="$RUNNER_TEMP/engine"
mkdir -p "$bundle/classpath"
python3 tests/classpath.py "$bundle"
cp -r target/classes target/test-classes runtime/launch.py tests/engine.sh "$bundle/"
docker build -f tests/Engine.Dockerfile -t lc-engine:kind "$bundle"
kind load docker-image lc-broker:kind lc-engine:kind --name lc
kubectl -n lc-engine create configmap lc-worker-policy --from-file="$RUNNER_TEMP/tenants.json" --from-file="$RUNNER_TEMP/kube.json"
sed -e 's/BROKER_IMAGE/lc-broker:kind/' -e 's/EXECUTOR_IMAGE/lc-engine:kind/' \
  -e "/image: lc-engine:kind/a\\      env: [{name: LC_TEST_IMAGE, value: '$digest'}]" \
  deploy/kubernetes/executor.yaml | kubectl create -f -
kubectl -n lc-engine wait pod/lc-executor --for=condition=Initialized --timeout=65s
kubectl -n lc-engine wait pod/lc-executor --for=jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}' --timeout=180s
test "$(kubectl -n lc-engine get pod lc-executor -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}')" = 0
kubectl -n lc-engine wait pod/lc-executor --for=jsonpath='{.status.phase}'=Succeeded --timeout=45s
kubectl -n lc-engine logs lc-executor -c spark-kubernetes-executor | tail -8 | tee "$RUNNER_TEMP/engine.log"
grep -F 'OK (2 tests)' "$RUNNER_TEMP/engine.log"
kubectl -n lc-engine logs lc-executor -c broker | tee "$RUNNER_TEMP/broker.log"
python3 - "$RUNNER_TEMP/broker.log" <<'PYTHON'
import json, sys
with open(sys.argv[1]) as log:
    events = [json.loads(line) for line in log if line.startswith("{")]
assert [(e.get("tenant"), e.get("outcome")) for e in events if e.get("event") == "lc_worker"] == [
    ("tenant-1", "success"), ("tenant-2", "success")], events
PYTHON
kubectl -n lc-workers wait --for=delete jobs --all --timeout=45s || test -z "$(kubectl -n lc-workers get jobs -o name)"
test -z "$(kubectl -n lc-workers get pods -o name)"
