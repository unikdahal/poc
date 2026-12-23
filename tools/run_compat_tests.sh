#!/usr/bin/env bash
# Differential compatibility suite: replays every response recorded from the
# real Spark 4.0.1 History Server against this server and diffs byte-for-byte.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${BIN:-$ROOT/target/release/ember}"
WORK="$(mktemp -d)"
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "$WORK"' EXIT
[ -x "$BIN" ] || (cd "$ROOT" && cargo build --release)
tar xJf "$ROOT/testdata/eventlogs.tar.xz" -C "$WORK"   # tar keeps mtimes: lastUpdated depends on them
tar xJf "$ROOT/testdata/golden.tar.xz" -C "$WORK"

# The recorded logs only get older: list them whatever their age.
# A lazy listing shows a compressed log's modification time as its end until the
# log is indexed, so the suite reads listings as Spark does.
start() { # name logdir port data extra-conf...
  local name=$1 dir=$2 port=$3 data=$4; shift 4
  SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$WORK/$dir -Dspark.history.ui.port=$port -Dember.data.dir=$data -Dember.listing.maxAge=0 -Dember.listing.lazy=false $*" \
    "$BIN" >>"$WORK/$name.log" 2>&1 &
  PID=$!
  for _ in $(seq 100); do curl -sf "http://127.0.0.1:$port/api/v1/applications" >/dev/null && break; sleep 0.1; done
}
run() { # name logdir port extra-conf...
  local name=$1 dir=$2 port=$3; shift 3
  local data="$WORK/data-$name"
  start "$name" "$dir" "$port" "$data" "$@"
  echo "== $name (replay)"
  python3 "$ROOT/tools/compare.py" "$WORK/$name" "http://127.0.0.1:$port" --show 5 || FAIL=1
  # wait for background indexing to write snapshots, then restart and serve from them
  for _ in $(seq 300); do
    [ "$(curl -sf "http://127.0.0.1:$port/v2/status" | python3 -c 'import sys,json; print(json.load(sys.stdin)["indexQueue"])' 2>/dev/null)" = "0" ] && break
    sleep 0.2
  done
  kill $PID; wait $PID 2>/dev/null || true
  start "$name" "$dir" "$port" "$data" "$@"
  echo "== $name (snapshots)"
  python3 "$ROOT/tools/compare.py" "$WORK/$name" "http://127.0.0.1:$port" --show 5 || FAIL=1
  grep -c "from Snapshot" "$WORK/$name.log" | sed 's/^/   apps served from snapshots: /'
  kill $PID; wait $PID 2>/dev/null || true
}
FAIL=0
run golden  eventlogs  18201
run golden2 eventlogs2 18202
run golden3 eventlogs2 18203 -Dspark.ui.retainedJobs=5 -Dspark.ui.retainedStages=8 \
  -Dspark.ui.retainedTasks=10 -Dspark.ui.retainedDeadExecutors=3 -Dspark.sql.ui.retainedExecutions=3
exit $FAIL
