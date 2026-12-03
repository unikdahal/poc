"""Is Vortex an exchange format between Spark and Spice, or only Spice's private storage?

Runs Spark 3.5 (classic, local[4]) with the vortex-spark connector (dev.vortex:vortex-spark-3.5_2.12):
  1. read the Vortex files Cayenne wrote for `lineitem` straight from disk and compare with the source
  2. write TPC-H `orders` as Vortex files with Spark, for Spice to read with its file connector

  python -m harness.spice.vortex_spark <cayenne_dir> <out_dir> <orders_parquet> <vortex_spark_version>
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path


def main():
    cay, out_dir, orders_parquet, ver = sys.argv[1:5]
    import urllib.request

    from pyspark.sql import SparkSession

    # the shaded `-all` jar: the plain artifact expects relocated Arrow classes it does not bring
    res = {"vortex_spark": f"dev.vortex:vortex-spark-3.5_2.12:{ver}:all"}
    jar = f"/tmp/vortex-spark-3.5_2.12-{ver}-all.jar"
    if not Path(jar).exists():
        urllib.request.urlretrieve(f"https://repo1.maven.org/maven2/dev/vortex/vortex-spark-3.5_2.12/{ver}/"
                                   f"vortex-spark-3.5_2.12-{ver}-all.jar", jar)
    spark = (SparkSession.builder.master("local[4]").appName("vortex-interop")
             .config("spark.jars", jar)
             .config("spark.driver.memory", "6g").config("spark.ui.enabled", "false").getOrCreate())
    files = [str(p) for p in Path(cay).rglob("*.vortex")]
    li = [f for f in files if "lineitem" in f]
    res["cayenne_vortex_files"] = len(files)
    res["lineitem_files"] = len(li)
    res["sample_paths"] = li[:5] or files[:10]
    if li:
        try:
            t0 = time.time()
            df = spark.read.format("vortex").load(li)
            r = df.selectExpr("count(*)", "sum(l_quantity)", "count(distinct l_orderkey)").collect()[0]
            res["spark_reads_cayenne_lineitem"] = {"ok": True, "count": r[0], "sum_qty": str(r[1]),
                                                   "distinct_orders": r[2], "s": round(time.time() - t0, 1),
                                                   "schema": df.schema.simpleString()[:1500]}
        except Exception as e:  # noqa: BLE001
            res["spark_reads_cayenne_lineitem"] = {"ok": False, "error": str(e)[:1500]}
    try:
        t0 = time.time()
        o = spark.read.parquet(orders_parquet)
        o.write.mode("overwrite").format("vortex").save(out_dir)
        written = [str(p) for p in Path(out_dir).rglob("*.vortex")]
        back = spark.read.format("vortex").load(out_dir).selectExpr("count(*)", "sum(o_totalprice)").collect()[0]
        res["spark_writes_vortex_orders"] = {"ok": True, "files": len(written), "s": round(time.time() - t0, 1),
                                             "bytes": sum(Path(p).stat().st_size for p in written),
                                             "parquet_bytes": sum(p.stat().st_size for p in Path(orders_parquet).rglob("*") if p.is_file()) if Path(orders_parquet).is_dir() else Path(orders_parquet).stat().st_size,
                                             "spark_reads_back": [back[0], str(back[1])]}
    except Exception as e:  # noqa: BLE001
        res["spark_writes_vortex_orders"] = {"ok": False, "error": str(e)[:1500]}
    print("RESULT " + json.dumps(res, default=str))


if __name__ == "__main__":
    main()
