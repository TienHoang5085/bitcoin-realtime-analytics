"""
tests/test_spark_jobs.py
Integration tests for Spark jobs — require a local SparkSession.
Run with:  pytest tests/test_spark_jobs.py -m spark -v

These tests spin up a local Spark session (local[2]) and run the indicator
UDFs inside Spark. The tests for silver_clean.py and gold_aggregate.py were
removed together with those jobs, which unified_streaming.py replaced.
"""

import os
import sys
import tempfile

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Skip Spark integration tests on Windows where Hadoop/winutils is not available
if os.name == "nt":
    import pytest as _pytest
    _pytest.skip("Skipping Spark integration tests on Windows (requires winutils/HADOOP_HOME)", allow_module_level=True)

# ─────────────────────────────────────────────
# Skip entire module if PySpark not installed
# ─────────────────────────────────────────────
pyspark = pytest.importorskip("pyspark", reason="PySpark not installed – skipping Spark tests")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ─────────────────────────────────────────────
# Shared SparkSession fixture (session-scoped for speed)
# ─────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    """Create a minimal local SparkSession with Delta Lake support."""
    # Ensure HADOOP_HOME is set on Windows to avoid winutils startup error.
    # Create a temporary Hadoop home with a `bin` folder and a stubbed
    # `winutils.exe` so Spark can initialize on Windows CI/dev machines.
    if os.name == "nt":
        if not os.environ.get("HADOOP_HOME"):
            tmp_hadoop = tempfile.mkdtemp(prefix="hadoop_home_")
            bin_dir = os.path.join(tmp_hadoop, "bin")
            os.makedirs(bin_dir, exist_ok=True)
            os.environ["HADOOP_HOME"] = tmp_hadoop

    session = (
        SparkSession.builder
        # Use a single local worker on Windows to avoid multiprocessing socket
        # issues in test environments. Multiple workers are still used in CI
        # when appropriate.
        .master("local[1]" if os.name == "nt" else "local[2]")
        .appName("CryptoAnalytics-Tests")
        .config("spark.jars.packages",
                "io.delta:delta-spark_2.12:3.1.0")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")    # Small for tests
        .config("spark.driver.memory",          "1g")
        .config("spark.ui.enabled",             "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ─────────────────────────────────────────────
# UDF Integration Tests (with SparkSession)
# ─────────────────────────────────────────────

@pytest.mark.spark
class TestUDFsWithSpark:

    def test_candle_udf_in_spark(self, spark):
        from spark.udfs.indicator_udfs import udf_classify_candle
        data = [
            (100.0, 105.0, 95.0, 100.2),   # Doji
            (100.0, 101.0, 90.0, 100.5),   # Hammer
            (100.0, 110.0, 99.5, 100.1),   # Shooting star (bearish close)
        ]
        df = spark.createDataFrame(data, ["open", "high", "low", "close"])
        result = df.withColumn(
            "pattern",
            udf_classify_candle(F.col("open"), F.col("high"), F.col("low"), F.col("close"))
        )
        patterns = [r.pattern for r in result.select("pattern").collect()]
        assert "DOJI" in patterns
        assert "HAMMER" in patterns

    def test_format_signal_udf_in_spark(self, spark):
        from spark.udfs.indicator_udfs import udf_format_signal
        import json as _json
        data = [("BTCUSDT", "BUY", 37050.0, 28.5, -50.0, 2.1, "HAMMER", "rule-001")]
        df = spark.createDataFrame(
            data, ["symbol", "action", "close", "rsi_14", "macd",
                   "volume_ratio", "candle_pattern", "rule_id"]
        )
        result = df.withColumn(
            "signal",
            udf_format_signal(
                F.col("symbol"), F.col("action"), F.col("close"),
                F.col("rsi_14"), F.col("macd"), F.col("volume_ratio"),
                F.col("candle_pattern"), F.col("rule_id"),
            )
        )
        signal_json = result.select("signal").collect()[0].signal
        assert signal_json is not None
        parsed = _json.loads(signal_json)
        assert parsed["symbol"] == "BTCUSDT"
        assert parsed["action"] == "BUY"
        assert "signal_type" in parsed
