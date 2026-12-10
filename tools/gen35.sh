#!/usr/bin/env bash
# Generate the Spark 3.5.x test logs (same workloads as the 4.0.1 suite plus a
# Kyuubi-shaped engine). Needs a Python env with pyspark==3.5.x and Java 17.
#   PY=/path/to/venv/bin/python JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 tools/gen35.sh <out-dir>
set -euo pipefail
OUT=$(realpath "$1"); mkdir -p "$OUT/eventlogs" "$OUT/eventlogs2" "$OUT/kyuubi"
PY=${PY:-python3}
T=$(cd "$(dirname "$0")" && pwd)
export SPARK_HOME=${SPARK_HOME:-$($PY -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))')}
for w in basic zstd lz4 snappy rolling inprogress; do
  echo "== $w"; (cd "$OUT" && timeout 900 "$PY" "$T/gen_workloads.py" eventlogs "$w" > "$OUT/gen-$w.log" 2>&1) || echo "   ($w exited $?)"
done
for w in cluster executor_loss many_jobs; do
  echo "== $w"; (cd "$OUT" && timeout 900 "$PY" "$T/gen_cluster.py" eventlogs2 "$w" > "$OUT/gen-$w.log" 2>&1) || echo "   ($w exited $?)"
done
basic=$(find "$OUT/eventlogs" -maxdepth 1 -type f -exec grep -l '"shs-fixture-basic"' {} + | head -1)
cluster=$(find "$OUT/eventlogs2" -maxdepth 1 -type f -exec grep -l '"shs-fixture-cluster"' {} + | head -1)
# Spark 3.5 finalises the log even on os._exit; make the in-progress fixture
# a log cut before its end, as a running app's log is
ip=$(find "$OUT/eventlogs" -maxdepth 1 -type f -exec grep -l '"shs-fixture-inprogress"' {} + | head -1)
if [ -n "$ip" ] && [ "${ip%.inprogress}" = "$ip" ]; then
  grep -v '"SparkListenerApplicationEnd"' "$ip" > "$ip.inprogress" && rm "$ip"
fi
"$PY" "$T/synth.py" "$basic" "$cluster" "$OUT/eventlogs2"
echo "== kyuubi"; (cd "$OUT" && timeout 1800 "$PY" "$T/gen_kyuubi.py" kyuubi 150 > "$OUT/gen-kyuubi.log" 2>&1)
ls -la "$OUT"/eventlogs "$OUT"/eventlogs2 "$OUT"/kyuubi
