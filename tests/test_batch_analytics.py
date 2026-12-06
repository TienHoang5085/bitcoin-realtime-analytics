"""
tests/test_batch_analytics.py
Unit tests for the history loader and the Spark SQL batch analytics.

Run (needs PySpark, e.g. inside the Spark image):
    pytest tests/test_batch_analytics.py -v
"""

import math
import os
import sys
from datetime import date, datetime, timedelta

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

pyspark = pytest.importorskip("pyspark", reason="PySpark not installed")

from pyspark.sql import Row, SparkSession  # noqa: E402

from spark.jobs import batch_analytics, load_history  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test-batch-analytics")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def candle(symbol, minute, close, open_=None, volume=1.0, ingest=0):
    """One Silver-like 1m candle `minute` minutes after 2026-01-01 00:00 UTC."""
    t = datetime(2026, 1, 1) + timedelta(minutes=minute)
    return Row(symbol=symbol, interval="1m", open_time=t, open=open_ if open_ is not None else close,
               high=close, low=open_ if open_ is not None else close, close=close, volume=volume,
               quote_volume=volume * close, trade_count=1, partition_date=t.date(),
               ingest_time=datetime(2026, 2, 1) + timedelta(seconds=ingest))


# ── load_history ──────────────────────────────────────────────────────────────

class TestLoadHistory:
    def test_months_between_crosses_year(self):
        assert load_history.months_between("2025-11", "2026-02") == ["2025-11", "2025-12", "2026-01", "2026-02"]

    def test_timestamps_in_ms_and_us(self, spark):
        df = spark.createDataFrame([(1735689600000,), (1767225600000000,)], ["raw"])
        got = [r[0] for r in df.select(load_history.to_timestamp(df.raw)).collect()]
        assert got == [datetime(2025, 1, 1), datetime(2026, 1, 1)]

    def test_to_silver_columns_drops_duplicates_and_bad_rows(self, spark):
        rows = [
            ("BTCUSDT", 1767225600000000, 1.0, 2.0, 0.5, 1.5, 10.0, 1767225659999999, 15.0, 3, 5.0, 7.5, 0.0),
            ("BTCUSDT", 1767225600000000, 1.0, 2.0, 0.5, 1.5, 10.0, 1767225659999999, 15.0, 3, 5.0, 7.5, 0.0),
            ("BTCUSDT", 1767225660000000, 1.0, 0.4, 0.5, 1.5, 10.0, 1767225719999999, 15.0, 3, 5.0, 7.5, 0.0),
        ]
        cols = ["symbol"] + [f.name for f in load_history.BULK_SCHEMA.fields]
        out = load_history.to_silver_columns(spark.createDataFrame(rows, cols)).collect()
        assert len(out) == 1                              # duplicate and high < low removed
        assert out[0]["interval"] == "1m"
        assert out[0]["partition_date"] == date(2026, 1, 1)
        assert out[0]["open_time"] == datetime(2026, 1, 1)


# ── batch_analytics ───────────────────────────────────────────────────────────

class TestBatchAnalytics:
    def run(self, spark, rows):
        batch_analytics.register_candles(spark, spark.createDataFrame(rows))
        return {name: df.collect() for name, df in batch_analytics.compute(spark).items()}

    def test_daily_stats(self, spark):
        closes = [100.0, 110.0, 99.0, 104.0]
        rows = [candle("BTCUSDT", i, c, open_=closes[i - 1] if i else 100.0) for i, c in enumerate(closes)]
        day = self.run(spark, rows)["daily_stats"][0]
        assert day["open"] == 100.0 and day["close"] == 104.0
        assert day["high"] == 110.0 and day["low"] == 99.0
        assert day["return_pct"] == pytest.approx(4.0)
        assert day["candles"] == 4 and day["completeness"] == pytest.approx(4 / 1440)
        rets = [math.log(b / a) for a, b in zip(closes, closes[1:])]
        mean = sum(rets) / len(rets)
        sd = math.sqrt(sum((r - mean) ** 2 for r in rets) / (len(rets) - 1))
        assert day["volatility_pct"] == pytest.approx(sd * math.sqrt(1440) * 100)

    def test_newest_version_of_a_candle_wins(self, spark):
        rows = [candle("BTCUSDT", 0, 100.0, ingest=0), candle("BTCUSDT", 0, 200.0, ingest=5)]
        day = self.run(spark, rows)["daily_stats"][0]
        assert day["candles"] == 1 and day["close"] == 200.0

    def test_correlation_of_hourly_returns(self, spark):
        rows = []
        for h, (a, b) in enumerate([(100, 50), (110, 55), (99, 49.5), (120, 60)]):
            rows += [candle("BTCUSDT", h * 60, float(a)), candle("ETHUSDT", h * 60, float(b)),
                     candle("XRPUSDT", h * 60, float(1000 - a))]
        corr = {(r["symbol_a"], r["symbol_b"]): r for r in self.run(spark, rows)["correlation"]}
        assert set(corr) == {("BTCUSDT", "ETHUSDT"), ("BTCUSDT", "XRPUSDT"), ("ETHUSDT", "XRPUSDT")}
        assert corr[("BTCUSDT", "ETHUSDT")]["correlation"] == pytest.approx(1.0)
        assert corr[("BTCUSDT", "XRPUSDT")]["correlation"] < 0
        assert corr[("BTCUSDT", "ETHUSDT")]["observations"] == 3

    def test_hourly_profile_shares_sum_to_100(self, spark):
        rows = [candle("BTCUSDT", 0, 100.0, volume=3.0), candle("BTCUSDT", 60, 100.0, volume=1.0)]
        profile = {r["hour_utc"]: r for r in self.run(spark, rows)["hourly_profile"]}
        assert profile[0]["avg_volume_share_pct"] == pytest.approx(75.0)
        assert profile[1]["avg_volume_share_pct"] == pytest.approx(25.0)
        assert profile[0]["hour_vn"] == 7
