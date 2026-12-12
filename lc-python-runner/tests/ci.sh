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
python3 -u runtime/broker.py --socket "$LC_SOCKET" "$LC_TEST_IMAGE" "$LC_OTHER_IMAGE" &
broker=$!
trap 'kill "$broker" || true; docker ps -a --filter label=io.lc.managed=runner-v1' EXIT
for _ in {1..100}; do
  if [[ -S $LC_SOCKET ]]; then break; fi
  sleep .1
done
test -S "$LC_SOCKET"
python3 tests/test_sandbox.py
mvn -B -ntp verify
test -z "$(docker ps -aq --filter label=io.lc.managed=runner-v1)"
