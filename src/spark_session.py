"""
SparkSession factory — one place to create and tear down Spark.

I never want two SparkSessions in one process (weird errors), so everything goes
through get_spark/stop_spark; config lives in config.py and tests can swap this module.
"""
from pyspark.sql import SparkSession
from src.config import SPARK_APP_NAME, SPARK_MASTER, SPARK_CONFIG


def get_spark(app_name: str = SPARK_APP_NAME) -> SparkSession:
    """Return a configured SparkSession, reusing the active one if it already exists."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(SPARK_MASTER)
    )
    for k, v in SPARK_CONFIG.items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()
    # Reduce log noise — INFO floods the console on every job
    spark.sparkContext.setLogLevel("WARN")
    return spark


def stop_spark(spark: SparkSession) -> None:
    """Stop Spark cleanly so I don't get the shutdown-hook warning on exit."""
    if spark is not None:
        spark.stop()
