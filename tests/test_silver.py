"""
Unit tests for silver-layer cleaning logic.

Spark jobs can fail quietly — wrong row counts, no exception — so I test dedupe and
DQ on small fixed DataFrames before production. Run with pytest tests/.
"""
import pytest
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType,
)


@pytest.fixture(scope="session")
def spark():
    """One SparkSession for the whole test session — startup is too slow to repeat per test."""
    session = (
        SparkSession.builder
        .appName("tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")  # smaller for tests
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_dedupe_keeps_latest_record(spark):
    """Duplicate keys should collapse to the row with the latest order_col."""
    from src.silver import _dedupe_keep_latest

    schema = StructType([
        StructField("id", StringType()),
        StructField("ts", TimestampType()),
        StructField("value", StringType()),
    ])
    data = [
        ("A", datetime(2024, 1, 1), "old"),
        ("A", datetime(2024, 1, 5), "new"),    # latest for A
        ("B", datetime(2024, 1, 2), "only_b"),
    ]
    df = spark.createDataFrame(data, schema)

    result = _dedupe_keep_latest(df, "id", "ts").orderBy("id").collect()

    assert len(result) == 2
    assert result[0]["id"] == "A" and result[0]["value"] == "new"
    assert result[1]["id"] == "B"


def test_dedupe_handles_null_order_col(spark):
    """Null order_col values sort last (desc_nulls_last), so the dated row wins."""
    from src.silver import _dedupe_keep_latest

    schema = StructType([
        StructField("id", StringType()),
        StructField("ts", TimestampType()),
        StructField("value", StringType()),
    ])
    data = [
        ("A", None, "null_ts"),
        ("A", datetime(2024, 1, 1), "has_ts"),  # should win
    ]
    df = spark.createDataFrame(data, schema)
    result = _dedupe_keep_latest(df, "id", "ts").collect()

    assert len(result) == 1
    assert result[0]["value"] == "has_ts"


def test_dq_check_fails_on_too_many_nulls(spark):
    """run_dq_checks should raise ValueError when null % on a critical col exceeds the threshold."""
    from src.silver import run_dq_checks

    schema = StructType([
        StructField("id", StringType(), True),
        StructField("critical_col", StringType(), True),
    ])
    # 50% nulls in critical_col — way above 1% threshold
    data = [("a", "x"), ("b", None), ("c", None), ("d", "y")] * 30
    df = spark.createDataFrame(data, schema)

    with pytest.raises(ValueError, match="nulls"):
        run_dq_checks(df, "test_table", ["critical_col"])


def test_dq_check_passes_clean_data(spark):
    """run_dq_checks should pass without raising when critical columns are fully populated."""
    from src.silver import run_dq_checks

    schema = StructType([
        StructField("id", StringType(), True),
        StructField("critical_col", StringType(), True),
    ])
    data = [(f"id_{i}", f"val_{i}") for i in range(200)]
    df = spark.createDataFrame(data, schema)

    # Should not raise
    run_dq_checks(df, "test_table", ["id", "critical_col"])


def test_dq_check_fails_on_too_few_rows(spark):
    """run_dq_checks should raise ValueError when row count is below min_row_count."""
    from src.silver import run_dq_checks

    schema = StructType([StructField("id", StringType(), True)])
    data = [("a",), ("b",)]
    df = spark.createDataFrame(data, schema)

    with pytest.raises(ValueError, match="rows"):
        run_dq_checks(df, "test_table", ["id"])
