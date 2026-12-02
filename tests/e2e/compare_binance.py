"""Compare the 1m candles the pipeline stored (Silver, e2e paths) with Binance's own record.

For the test window, fetches the closed 1m klines from the Binance REST API and checks,
per symbol: candles missing from Silver, extra candles, and values that differ
(open, high, low, close, volume, trade_count). For each missing minute, shows what
Bronze holds (only unclosed updates, or nothing), which tells whether the gap comes
from ingestion or from Spark. Read-only.
"""
import json
import time
import urllib.request
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.utils.spark_session import delta_path

SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT"]
BASES = ["https://api.binance.com", "https://data-api.binance.vision"]
FIELDS = ["open", "high", "low", "close", "volume", "trade_count"]

assert "/e2e/" in delta_path("silver", "ohlcv"), "not an e2e path"
spark = SparkSession.builder.appName("e2e-compare-binance").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def read_time(name, default=None):
    try:
        text = open(f"/e2e/out/{name}", encoding="utf-8").read().strip()
    except FileNotFoundError:
        return default
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


start = read_time("start_time.txt")
end = read_time("end_time.txt", datetime.now(timezone.utc))
# No candle can be expected after ingestion was stopped on purpose ("FINISH stop ingestion")
try:
    for line in open("/e2e/out/events.log", encoding="utf-8"):
        if "FINISH stop ingestion" in line:
            end = min(end, datetime.fromisoformat(line.split()[0].replace("Z", "+00:00")) + timedelta(minutes=1))
            break
except FileNotFoundError:
    pass
first = (start + timedelta(minutes=1)).replace(second=0, microsecond=0)
last = (end - timedelta(minutes=3)).replace(second=0, microsecond=0)   # last candle surely closed and processed
print(f"RESULT binance window {first:%Y-%m-%d %H:%M} -> {last:%H:%M} UTC")


def klines(symbol, interval="1m", step_ms=60_000):
    rows, cursor = [], int(first.timestamp() * 1000)
    stop = int(last.timestamp() * 1000)
    while cursor <= stop:
        query = f"/api/v3/klines?symbol={symbol}&interval={interval}&startTime={cursor}&endTime={stop}&limit=1000"
        for base in BASES:
            try:
                with urllib.request.urlopen(base + query, timeout=20) as resp:
                    batch = json.load(resp)
                break
            except Exception as exc:  # try the next base URL
                error = exc
        else:
            raise RuntimeError(f"Binance unreachable: {error}")
        if not batch:
            break
        rows += batch
        cursor = batch[-1][0] + step_ms
        time.sleep(0.2)
    return {
        datetime.fromtimestamp(k[0] / 1000, tz=timezone.utc).replace(tzinfo=None): {
            "open": float(k[1]), "high": float(k[2]), "low": float(k[3]), "close": float(k[4]),
            "volume": float(k[5]), "trade_count": int(k[8]),
        }
        for k in rows
    }


silver = spark.read.format("delta").load(delta_path("silver", "ohlcv"))
bronze = spark.read.format("delta").load(delta_path("bronze", "ohlcv"))
window = (F.col("open_time") >= F.lit(first.replace(tzinfo=None))) & (F.col("open_time") <= F.lit(last.replace(tzinfo=None)))
total_missing = total_bad = 0
for symbol in SYMBOLS:
    truth = klines(symbol)
    stored = {r.open_time: r for r in silver.filter((F.col("symbol") == symbol) & window).collect()}
    missing = sorted(set(truth) - set(stored))
    extra = sorted(set(stored) - set(truth))
    bad = []
    for minute in sorted(set(truth) & set(stored)):
        row, ref = stored[minute], truth[minute]
        diff = [f for f in FIELDS if row[f] is None
                or abs(float(row[f]) - ref[f]) > max(1e-9, abs(ref[f]) * 1e-9)]
        if diff:
            bad.append((minute, diff))
    total_missing += len(missing)
    total_bad += len(bad)
    print(f"RESULT binance {symbol}: Binance {len(truth)} candles, stored {len(stored)}, missing {len(missing)}, "
          f"extra {len(extra)}, values differ {len(bad)}" + (f" e.g. {bad[0]}" if bad else ""))
    if missing:
        held = {
            (r.open_time, r.is_closed): r["count"]
            for r in bronze.filter((F.col("symbol") == symbol) & F.col("open_time").isin(missing))
            .groupBy("open_time", "is_closed").count().collect()
        }
        for minute in missing[:20]:
            print(f"MISSING {symbol} {minute:%H:%M} bronze closed={held.get((minute, True), 0)} "
                  f"unclosed={held.get((minute, False), 0)}")
# Gold 5m against Binance's own 5m candles: a lost 1m candle makes the window wrong even
# though it is consistent with Bronze, so verify.py cannot see it.
gold = spark.read.format("delta").load(delta_path("gold", "ohlcv")).filter("timeframe = '5m'")
for symbol in SYMBOLS:
    truth5 = {k: v for k, v in klines(symbol, "5m", 300_000).items()
              if k >= first.replace(tzinfo=None) and k + timedelta(minutes=5) <= last.replace(tzinfo=None) + timedelta(minutes=1)}
    stored5 = {r.window_start: r for r in gold.filter((F.col("symbol") == symbol)
                                                      & (F.col("window_start") >= F.lit(first.replace(tzinfo=None)))).collect()}
    wrong = []
    for start5, ref in sorted(truth5.items()):
        row = stored5.get(start5)
        diff = ["window missing"] if row is None else [
            f for f in FIELDS if abs(float(row[f]) - ref[f]) > max(1e-6, abs(ref[f]) * 1e-6)]
        if diff:
            wrong.append((start5, diff))
    print(f"RESULT gold 5m vs Binance {symbol}: {len(truth5)} windows compared, {len(wrong)} wrong"
          + (f" {[(f'{w:%H:%M}', d) for w, d in wrong[:4]]}" if wrong else ""))
print(f"RESULT binance all symbols: missing {total_missing}, values differ {total_bad}")
spark.stop()
