"""
jobs/query_benchmark.py
Query timings on the same candles stored in three Delta layouts.

    A  small_files  partitioned by (symbol, partition_date) with several files per
                    partition, like the streaming job leaves Silver (many MERGEs)
    B  optimized    table A after OPTIMIZE (one file per partition); A stays
                    readable through time travel (VERSION AS OF)
    C  zorder       partitioned by symbol only, OPTIMIZE ZORDER BY (open_time)

Every query runs once to warm up, then --runs times; the median is reported with
the number of files the scan read. The layouts are written under
<DELTA_BASE_PATH>/bench/ and rebuilt on every run.

Run:
    spark-submit spark/jobs/query_benchmark.py --source silver/ohlcv_history \
        [--reference silver/ohlcv] [--files-per-partition 8] [--out-json /out/bench.json]
"""

import argparse
import json
import logging
import os
import statistics
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from spark.utils.spark_session import DELTA_BASE, create_spark_session, delta_path  # noqa: E402

logger = logging.getLogger("QueryBenchmark")

QUERIES = {
    "Q1 one coin, one day (filter on open_time)": """
        SELECT COUNT(*) AS n, AVG(close) AS avg_close FROM t
        WHERE symbol = 'BTCUSDT'
          AND open_time >= TIMESTAMP'{day} 00:00:00' AND open_time < TIMESTAMP'{day} 00:00:00' + INTERVAL 1 DAY""",
    "Q2 one coin, one day (filter on partition_date)": """
        SELECT COUNT(*) AS n, AVG(close) AS avg_close FROM t
        WHERE symbol = 'BTCUSDT' AND partition_date = DATE'{day}'""",
    "Q3 daily OHLC, all coins, whole period": """
        SELECT symbol, partition_date, MIN_BY(open, open_time) AS open, MAX(high) AS high,
               MIN(low) AS low, MAX_BY(close, open_time) AS close, SUM(volume) AS volume
        FROM t GROUP BY symbol, partition_date""",
    "Q4 BTC-ETH minute return correlation, one month (join)": """
        WITH r AS (
            SELECT symbol, open_time,
                   LN(close / LAG(close) OVER (PARTITION BY symbol ORDER BY open_time)) AS ret
            FROM t WHERE symbol IN ('BTCUSDT', 'ETHUSDT')
              AND open_time >= TIMESTAMP'{month} 00:00:00'
              AND open_time < TIMESTAMP'{month} 00:00:00' + INTERVAL 1 MONTH)
        SELECT CORR(a.ret, b.ret) AS corr, COUNT(*) AS n
        FROM r a JOIN r b ON a.open_time = b.open_time
        WHERE a.symbol = 'BTCUSDT' AND b.symbol = 'ETHUSDT'""",
    "Q5 full scan (count, total volume)": """
        SELECT COUNT(*) AS n, SUM(volume) AS volume FROM t""",
}


def files_read(df) -> int:
    """Sum of the 'number of files read' metric over the scans of an executed query."""
    total = 0
    stack = [df._jdf.queryExecution().executedPlan()]
    while stack:
        node = stack.pop()
        name = node.nodeName()
        if name.startswith("AdaptiveSparkPlan"):
            stack.append(node.executedPlan())
            continue
        if "QueryStage" in name:
            stack.append(node.plan())
            continue
        metrics = node.metrics()
        if metrics.contains("numFiles"):
            total += int(metrics.apply("numFiles").value())
        children = node.children()
        stack.extend(children.apply(i) for i in range(children.size()))
    return total


def time_query(spark: SparkSession, sql: str, runs: int) -> dict:
    """Warm-up run, then `runs` timed runs. Returns the median seconds and the files read."""
    spark.sql(sql).collect()
    seconds, files = [], 0
    for _ in range(runs):
        spark.catalog.clearCache()
        df = spark.sql(sql)
        t = time.perf_counter()
        df.collect()
        seconds.append(time.perf_counter() - t)
        files = files_read(df)
    return {"median_s": round(statistics.median(seconds), 3), "files_read": files}


def table_files(spark: SparkSession, path: str, version: int = None) -> int:
    """Number of data files in a Delta table version."""
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.load(path).select(F.input_file_name()).distinct().count()


def describe(spark: SparkSession, path: str) -> dict:
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0]
    return {"files": detail["numFiles"], "size_mb": round(detail["sizeInBytes"] / 2 ** 20, 1),
            "partition_columns": list(detail["partitionColumns"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", default="silver/ohlcv_history")
    parser.add_argument("--reference", default=None,
                        help="table to report the file layout of (read only), e.g. silver/ohlcv")
    parser.add_argument("--files-per-partition", type=int, default=8)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--day", default="2026-06-15")
    parser.add_argument("--month", default="2026-06-01")
    parser.add_argument("--out-json", default=None)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    to_path = lambda t: t if "://" in t else delta_path(*t.split("/", 1))  # noqa: E731
    spark = create_spark_session(app_name="CryptoAnalytics-Query-Benchmark")
    report = {"source": to_path(args.source), "layouts": {}, "queries": {}}

    if args.reference:
        ref = to_path(args.reference)
        partitions = spark.read.format("delta").load(ref).select("symbol", "partition_date").distinct().count()
        report["reference"] = {**describe(spark, ref), "path": ref, "partitions": partitions}
        logger.info("Reference %s: %s", ref, report["reference"])

    source = spark.read.format("delta").load(to_path(args.source))
    bench = f"{DELTA_BASE.rstrip('/')}/bench"
    path_a, path_c = f"{bench}/small_files", f"{bench}/zorder"

    # A: several files per (symbol, day), as left by many small streaming writes
    t = time.time()
    k = args.files_per_partition
    (
        source.withColumn("_bucket", (F.rand(seed=42) * k).cast("int"))
        .repartition(k * 64, "symbol", "partition_date", "_bucket").drop("_bucket")
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .partitionBy("symbol", "partition_date").save(path_a)
    )
    version_a = spark.sql(f"DESCRIBE HISTORY delta.`{path_a}` LIMIT 1").collect()[0]["version"]
    report["layouts"]["A small_files"] = {**describe(spark, path_a), "build_s": round(time.time() - t, 1)}

    # B: compact A in place; A remains readable as version_a
    t = time.time()
    spark.sql(f"OPTIMIZE delta.`{path_a}`")
    report["layouts"]["B optimized"] = {**describe(spark, path_a), "build_s": round(time.time() - t, 1)}

    # C: one partition per coin, rows clustered by time
    t = time.time()
    source.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("symbol").save(path_c)
    spark.sql(f"OPTIMIZE delta.`{path_c}` ZORDER BY (open_time)")
    report["layouts"]["C zorder"] = {**describe(spark, path_c), "build_s": round(time.time() - t, 1)}
    for name, info in report["layouts"].items():
        logger.info("Layout %s: %s", name, info)

    views = {
        "A small_files": spark.read.format("delta").option("versionAsOf", version_a).load(path_a),
        "B optimized": spark.read.format("delta").load(path_a),
        "C zorder": spark.read.format("delta").load(path_c),
    }
    for qname, template in QUERIES.items():
        sql = template.format(day=args.day, month=args.month)
        report["queries"][qname] = {}
        for lname, df in views.items():
            df.createOrReplaceTempView("t")
            result = time_query(spark, sql, args.runs)
            report["queries"][qname][lname] = result
            logger.info("%s | %s | %s", qname, lname, result)

    # Time travel: the same table before and after OPTIMIZE holds the same rows
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path_a}`").select("version", "operation").collect()
    report["time_travel"] = {
        "history": [f"v{r['version']} {r['operation']}" for r in history],
        "rows_before_optimize": views["A small_files"].count(),
        "rows_after_optimize": views["B optimized"].count(),
    }

    lines = ["| Query | " + " | ".join(views) + " |", "|---|" + "---|" * len(views)]
    for qname, per_layout in report["queries"].items():
        cells = [f"{v['median_s']} s ({v['files_read']} files)" for v in per_layout.values()]
        lines.append(f"| {qname} | " + " | ".join(cells) + " |")
    print("\n".join(lines))
    print(json.dumps(report, indent=2, default=str))
    if args.out_json:
        with open(args.out_json, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, default=str)
    spark.stop()


if __name__ == "__main__":
    main()
