#!/usr/bin/env bash
# Differential compatibility suite: replays every response recorded from the
# real Spark 4.0.1 History Server against this server and diffs byte-for-byte.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${BIN:-$ROOT/target/release/spark-history-rs}"
WORK="$(mktemp -d)"
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$WORK"' EXIT
[ -x "$BIN" ] || (cd "$ROOT" && cargo build --release)
tar xJf "$ROOT/testdata/eventlogs.tar.xz" -C "$WORK"   # tar keeps mtimes: lastUpdated depends on them
tar xJf "$ROOT/testdata/golden.tar.xz" -C "$WORK"

run() { # name logdir port extra-conf...
  local name=$1 dir=$2 port=$3; shift 3
  SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$WORK/$dir -Dspark.history.ui.port=$port $*" \
    "$BIN" >"$WORK/$name.log" 2>&1 &
  local pid=$!
  for _ in $(seq 100); do curl -sf "http://127.0.0.1:$port/api/v1/applications" >/dev/null && break; sleep 0.1; done
  echo "== $name"
  python3 "$ROOT/tools/compare.py" "$WORK/$name" "http://127.0.0.1:$port" --show 5 || FAIL=1
  kill $pid
}
FAIL=0
run golden  eventlogs  18201
run golden2 eventlogs2 18202
run golden3 eventlogs2 18203 -Dspark.ui.retainedJobs=5 -Dspark.ui.retainedStages=8 \
  -Dspark.ui.retainedTasks=10 -Dspark.ui.retainedDeadExecutors=3 -Dspark.sql.ui.retainedExecutions=3
exit $FAIL
