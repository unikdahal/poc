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
printf '{"tenant-1":{"images":["%s"],"slots":4}}\n' "$digest" > "$RUNNER_TEMP/tenants.json"
printf '{"namespace":"lc-workers","images":{"%s":"%s@%s"}}\n' "$digest" "$repo" "$digest" > "$RUNNER_TEMP/kube.json"
config="$RUNNER_TEMP/broker.kubeconfig"
kubectl config view --raw --minify -o json | python3 -c '
import json, sys
data=json.load(sys.stdin)
data["users"]=[{"name":"broker", "user": {"tokenFile":sys.argv[1]}}]
data["contexts"][0]["context"]["user"]="broker"
print(json.dumps(data))' "$RUNNER_TEMP/token" > "$config"
umask 077
kubectl -n lc-engine create token lc-broker --duration=20m > "$RUNNER_TEMP/token"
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
mvn -B -ntp -Dtest=RunnerTest#oneToOne+comet+grouped+sparkCancellation verify
kubectl -n lc-workers wait --for=delete jobs --all --timeout=45s || test -z "$(kubectl -n lc-workers get jobs -o name)"
test -z "$(kubectl -n lc-workers get pods -o name)"
