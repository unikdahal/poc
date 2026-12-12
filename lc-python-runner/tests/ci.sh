#!/usr/bin/env bash
set -euo pipefail
docker build -f runtime/Dockerfile -t lc-worker:base .
for module in m other; do
  docker build -f tests/Dockerfile --build-arg MODULE="$module" -t "lc-worker:$module" .
done
export LC_SOCKET="$RUNNER_TEMP/runner.sock" LC_LAUNCHER="$PWD/runtime/launch.py"
LC_TEST_IMAGE=$(docker image inspect lc-worker:m -f '{{.Id}}')
LC_OTHER_IMAGE=$(docker image inspect lc-worker:other -f '{{.Id}}')
export LC_TEST_IMAGE LC_OTHER_IMAGE LC_HOST_CANARY=outside
touch /tmp/host-canary
# Stand in for a single operator-approved Kubernetes ClusterIP, unreachable from guest bridges.
docker network create --subnet 10.177.15.0/24 lc-egress
docker run -d --network lc-egress --ip 10.177.15.2 --name fixture --entrypoint python lc-worker:base -m http.server 8080
cat > "$RUNNER_TEMP/policy.json" <<EOF
{"service_cidr":"10.177.15.0/24","relay_image":"$(docker image inspect lc-worker:base -f '{{.Id}}')",
 "services":{"$LC_OTHER_IMAGE":["10.177.15.2",8080]}}
EOF
cat > "$RUNNER_TEMP/tenants.json" <<EOF
{"tenant-1":{"images":["$LC_TEST_IMAGE","$LC_OTHER_IMAGE"],"slots":6},
 "tenant-2":{"images":["$LC_TEST_IMAGE"],"slots":1}}
EOF
python3 -u runtime/broker.py --tenants "$RUNNER_TEMP/tenants.json" --policy "$RUNNER_TEMP/policy.json" --socket "$LC_SOCKET" &
broker=$!
trap 'kill "$broker" || true; docker rm -f fixture; docker network rm lc-egress; docker ps -a --filter label=io.lc.managed=runner-v1' EXIT
for _ in {1..100}; do
  if [[ -S $LC_SOCKET ]]; then break; fi
  sleep .1
done
test -S "$LC_SOCKET"
python3 tests/test_sandbox.py
LC_DIAGNOSTIC_TAIL=1 mvn -B -ntp verify
for _ in {1..100}; do
  if [[ -z $(docker ps -aq --filter label=io.lc.managed=runner-v1) ]]; then break; fi
  sleep .1
done
test -z "$(docker ps -aq --filter label=io.lc.managed=runner-v1)"
