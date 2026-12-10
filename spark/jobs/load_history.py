"""
jobs/load_history.py
Batch load of historical 1-minute candles from Binance's public bulk data
(https://data.binance.vision) into a Delta table with the Silver candle columns.

The streaming job only keeps what arrived while it was running; this gives the
batch analytics and the query benchmark a year of data to work on.

Run (local mode: the downloaded files are read from the driver's disk):
    spark-submit --master "local[2]" spark/jobs/load_history.py \
        --symbols BTCUSDT,ETHUSDT --start 2025-11 --end 2026-10 --download-dir /data/history

Writes to delta_path("silver", "ohlcv_history"), so point DELTA_BASE_PATH at a
separate prefix (for example s3a://crypto-lake/batch) to keep the real tables apart.
"""

import argparse
import hashlib
import logging
import os
import sys
import time
import urllib.request
import zipfile

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StructField, StructType

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from spark.utils.spark_session import create_spark_session, delta_path  # noqa: E402

logger = logging.getLogger("LoadHistory")

BULK_URL = "https://data.binance.vision/data/spot/monthly/klines/{symbol}/1m/{symbol}-1m-{month}.zip"
DEFAULT_SYMBOLS = "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT"
CANDLE_KEY = ["symbol", "interval", "open_time"]

# Column order of the bulk CSV files (they have no header)
BULK_SCHEMA = StructType([
    StructField("open_time_raw", LongType()),
    StructField("open", DoubleType()),
    StructField("high", DoubleType()),
    StructField("low", DoubleType()),
    StructField("close", DoubleType()),
    StructField("volume", DoubleType()),
    StructField("close_time_raw", LongType()),
    StructField("quote_volume", DoubleType()),
    StructField("trade_count", LongType()),
    StructField("taker_buy_base_vol", DoubleType()),
    StructField("taker_buy_quote_vol", DoubleType()),
    StructField("ignore", DoubleType()),
])


def months_between(start: str, end: str) -> list:
    """Inclusive list of 'YYYY-MM' months from start to end."""
    year, month = map(int, start.split("-"))
    end_year, end_month = map(int, end.split("-"))
    months = []
    while (year, month) <= (end_year, end_month):
        months.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return months


def download(symbol: str, month: str, target_dir: str) -> str:
    """Download and unzip one monthly file, checking its published SHA-256. Returns the CSV path."""
    csv_path = os.path.join(target_dir, f"{symbol}-1m-{month}.csv")
    if os.path.exists(csv_path):
        return csv_path
    url = BULK_URL.format(symbol=symbol, month=month)
    zip_path = csv_path[:-4] + ".zip"
    urllib.request.urlretrieve(url, zip_path)
    with urllib.request.urlopen(url + ".CHECKSUM", timeout=30) as resp:
        expected = resp.read().decode().split()[0]
    with open(zip_path, "rb") as f:
        actual = hashlib.sha256(f.read()).hexdigest()
    if actual != expected:
        os.remove(zip_path)
        raise ValueError(f"Checksum mismatch for {url}")
    with zipfile.ZipFile(zip_path) as z:
        name = z.namelist()[0]
        with z.open(name) as src, open(csv_path, "wb") as dst:
            dst.write(src.read())
    os.remove(zip_path)
    return csv_path


def to_timestamp(col: F.Column) -> F.Column:
    """Bulk files use milliseconds before 2025 and microseconds from 2025 on."""
    seconds = F.when(col >= F.lit(10 ** 15), col / F.lit(1_000_000)).otherwise(col / F.lit(1000))
    return F.to_timestamp(seconds)


def to_silver_columns(raw: DataFrame) -> DataFrame:
    """Map bulk CSV rows (with a `symbol` column) to the Silver candle columns, one row per candle."""
    df = (
        raw
        .withColumn("open_time", to_timestamp(F.col("open_time_raw")))
        .withColumn("close_time", to_timestamp(F.col("close_time_raw")))
        .withColumn("interval", F.lit("1m"))
        .withColumn("partition_date", F.to_date("open_time"))
        .withColumn("ingest_time", F.current_timestamp())
        .withColumn("source", F.lit("binance_bulk"))
        .select(
            "symbol", "interval", "open_time", "close_time",
            "open", "high", "low", "close", "volume", "quote_volume",
            "trade_count", "taker_buy_base_vol", "partition_date", "ingest_time", "source",
        )
        .filter((F.col("close") > 0) & (F.col("volume") >= 0) & (F.col("high") >= F.col("low")))
    )
    return df.dropDuplicates(CANDLE_KEY)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--symbols", default=DEFAULT_SYMBOLS)
    parser.add_argument("--start", required=True, help="first month, YYYY-MM")
    parser.add_argument("--end", required=True, help="last month, YYYY-MM")
    parser.add_argument("--download-dir", default="/tmp/history")
    parser.add_argument("--out", default=None, help="Delta path (default: silver/ohlcv_history)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    months = months_between(args.start, args.end)
    out = args.out or delta_path("silver", "ohlcv_history")
    os.makedirs(args.download_dir, exist_ok=True)

    t0 = time.time()
    files = [download(s, m, args.download_dir) for s in symbols for m in months]
    t_download = time.time() - t0
    logger.info("Downloaded %d files in %.1f s", len(files), t_download)

    spark: SparkSession = create_spark_session(app_name="CryptoAnalytics-Load-History")
    t1 = time.time()
    raw = (
        spark.read.schema(BULK_SCHEMA).csv(["file://" + os.path.abspath(f) for f in files])
        .withColumn("symbol", F.regexp_extract(F.input_file_name(), r"([A-Z0-9]+)-1m-\d{4}-\d{2}\.csv$", 1))
    )
    candles = to_silver_columns(raw)
    (
        candles.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("symbol", "partition_date")
        .save(out)
    )
    t_write = time.time() - t1

    written = spark.read.format("delta").load(out)
    summary = (
        written.groupBy("symbol")
        .agg(F.count("*").alias("candles"),
             F.countDistinct("open_time").alias("distinct_candles"),
             F.min("open_time").alias("first"), F.max("open_time").alias("last"))
        .orderBy("symbol").collect()
    )
    total = sum(r["candles"] for r in summary)
    for r in summary:
        expected = int((r["last"] - r["first"]).total_seconds() // 60) + 1
        logger.info("%s: %d candles (%d distinct), %s -> %s, %d minutes missing",
                    r["symbol"], r["candles"], r["distinct_candles"], r["first"], r["last"],
                    expected - r["distinct_candles"])
    logger.info("Wrote %d candles to %s in %.1f s (%.0f candles/s)", total, out, t_write, total / max(t_write, 1e-9))
    spark.stop()


if __name__ == "__main__":
    main()
