"""
jobs/batch_analytics.py
Batch analytics on the stored 1-minute candles, written in Spark SQL.

Reads a Delta table with the Silver candle columns (the streaming Silver table or
the history loaded by load_history.py) and recomputes three result tables:

    daily_stats     per coin and day: OHLC, volume, return, realized volatility,
                    share of minutes present
    correlation     correlation of hourly log returns between every pair of coins
    hourly_profile  per coin and hour of day: average share of the day's volume
                    and average absolute return

Each table is overwritten in Delta (gold/analytics_<name>) and in MongoDB
(collection analytics_<name>), so a rerun gives the same result.

Run:
    spark-submit spark/jobs/batch_analytics.py --source silver/ohlcv_history [--from 2026-01-01 --to 2026-10-31]
"""

import argparse
import logging
import os
import sys
import time

from pyspark.sql import DataFrame, SparkSession

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from spark.utils.spark_session import create_spark_session, delta_path  # noqa: E402

logger = logging.getLogger("BatchAnalytics")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "crypto_analytics")
MINUTES_PER_DAY = 1440

# One row per candle: the Silver MERGE already guarantees it, but keep the newest
# version anyway so the job also works on any table with the same columns.
CANDLES_SQL = """
SELECT symbol, open_time, open, high, low, close, volume, quote_volume, trade_count
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY symbol, open_time ORDER BY ingest_time DESC) AS rn
    FROM source
    WHERE `interval` = '1m' {date_filter}
)
WHERE rn = 1
"""

DAILY_STATS_SQL = f"""
WITH r AS (
    SELECT *,
           LN(close / LAG(close) OVER (PARTITION BY symbol ORDER BY open_time)) AS log_ret
    FROM candles
)
SELECT symbol,
       TO_DATE(open_time)                                         AS day,
       MIN_BY(open, open_time)                                    AS open,
       MAX(high)                                                  AS high,
       MIN(low)                                                   AS low,
       MAX_BY(close, open_time)                                   AS close,
       SUM(volume)                                                AS volume,
       SUM(quote_volume)                                          AS quote_volume,
       SUM(trade_count)                                           AS trade_count,
       (MAX_BY(close, open_time) / MIN_BY(open, open_time) - 1) * 100 AS return_pct,
       (MAX(high) - MIN(low)) / MIN_BY(open, open_time) * 100     AS range_pct,
       STDDEV_SAMP(log_ret) * SQRT({MINUTES_PER_DAY}) * 100       AS volatility_pct,
       COUNT(*)                                                   AS candles,
       COUNT(*) / {MINUTES_PER_DAY}                               AS completeness
FROM r
GROUP BY symbol, TO_DATE(open_time)
"""

# Hourly closes -> hourly log returns, then Pearson correlation per pair of coins
# over the hours both coins have.
CORRELATION_SQL = """
WITH hourly AS (
    SELECT symbol, DATE_TRUNC('HOUR', open_time) AS hour, MAX_BY(close, open_time) AS close
    FROM candles
    GROUP BY symbol, DATE_TRUNC('HOUR', open_time)
),
ret AS (
    SELECT symbol, hour,
           LN(close / LAG(close) OVER (PARTITION BY symbol ORDER BY hour)) AS log_ret
    FROM hourly
)
SELECT a.symbol AS symbol_a,
       b.symbol AS symbol_b,
       'hourly_log_return' AS measure,
       CORR(a.log_ret, b.log_ret) AS correlation,
       COUNT(*) AS observations,
       MIN(a.hour) AS first_hour,
       MAX(a.hour) AS last_hour
FROM ret a
JOIN ret b ON a.hour = b.hour AND a.symbol < b.symbol
WHERE a.log_ret IS NOT NULL AND b.log_ret IS NOT NULL
GROUP BY a.symbol, b.symbol
"""

# Share of each day's volume traded in each hour (UTC), averaged over the days
HOURLY_PROFILE_SQL = """
WITH h AS (
    SELECT symbol,
           TO_DATE(open_time) AS day,
           HOUR(open_time) AS hour_utc,
           SUM(volume) AS volume,
           ABS(LN(MAX_BY(close, open_time) / MIN_BY(open, open_time))) * 100 AS abs_return_pct
    FROM candles
    GROUP BY symbol, TO_DATE(open_time), HOUR(open_time)
),
d AS (
    SELECT *, volume / SUM(volume) OVER (PARTITION BY symbol, day) * 100 AS volume_share_pct
    FROM h
)
SELECT symbol,
       hour_utc,
       (hour_utc + 7) % 24     AS hour_vn,
       AVG(volume)             AS avg_volume,
       AVG(volume_share_pct)   AS avg_volume_share_pct,
       AVG(abs_return_pct)     AS avg_abs_return_pct,
       COUNT(*)                AS days
FROM d
GROUP BY symbol, hour_utc
"""

RESULTS = {
    "daily_stats": DAILY_STATS_SQL,
    "correlation": CORRELATION_SQL,
    "hourly_profile": HOURLY_PROFILE_SQL,
}


def register_candles(spark: SparkSession, source: DataFrame, date_from=None, date_to=None) -> DataFrame:
    """Register the deduplicated 1-minute candles as the `candles` view."""
    source.createOrReplaceTempView("source")
    conditions = []
    if date_from:
        conditions.append(f"AND partition_date >= DATE'{date_from}'")
    if date_to:
        conditions.append(f"AND partition_date <= DATE'{date_to}'")
    candles = spark.sql(CANDLES_SQL.format(date_filter=" ".join(conditions)))
    candles.createOrReplaceTempView("candles")
    return candles


def compute(spark: SparkSession) -> dict:
    """Run every result query on the `candles` view."""
    return {name: spark.sql(sql) for name, sql in RESULTS.items()}


def write_result(name: str, df: DataFrame, write_mongo: bool) -> int:
    """Overwrite one result in Delta and, optionally, MongoDB. Returns its row count."""
    df = df.cache()
    rows = df.count()
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(delta_path("gold", f"analytics_{name}"))
    if write_mongo:
        (
            df.write.format("mongodb").mode("overwrite")
            .option("spark.mongodb.write.connection.uri", MONGO_URI)
            .option("spark.mongodb.write.database", MONGO_DB)
            .option("spark.mongodb.write.collection", f"analytics_{name}")
            .save()
        )
    df.unpersist()
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", default="silver/ohlcv",
                        help="table under DELTA_BASE_PATH (layer/table) or a full s3a:// path")
    parser.add_argument("--from", dest="date_from", default=None, help="first day, YYYY-MM-DD")
    parser.add_argument("--to", dest="date_to", default=None, help="last day, YYYY-MM-DD")
    parser.add_argument("--no-mongo", action="store_true", help="write the results to Delta only")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    source_path = args.source if "://" in args.source else delta_path(*args.source.split("/", 1))

    spark = create_spark_session(app_name="CryptoAnalytics-Batch-Analytics")
    t0 = time.time()
    candles = register_candles(spark, spark.read.format("delta").load(source_path), args.date_from, args.date_to)
    candles.cache()
    logger.info("Source %s: %d candles", source_path, candles.count())

    for name, df in compute(spark).items():
        t = time.time()
        rows = write_result(name, df, write_mongo=not args.no_mongo)
        logger.info("%s: %d rows in %.1f s", name, rows, time.time() - t)
    logger.info("Batch analytics done in %.1f s", time.time() - t0)
    spark.stop()


if __name__ == "__main__":
    main()
