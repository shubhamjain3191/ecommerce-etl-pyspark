"""
Silver layer — cleaned, deduplicated, typed, and validated.

I treat silver as one row per business entity, with types enforced via bronze
schemas and verified again here. Critical columns must be non-null — bad rows
are dropped in this version, though in production I'd quarantine them for
investigation. This is where most cleaning and DQ decisions live.
"""
import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.config import BRONZE_DIR, SILVER_DIR, DQ_THRESHOLDS

logger = logging.getLogger(__name__)


def _read_bronze(spark: SparkSession, table_name: str) -> DataFrame:
    return spark.read.parquet(str(BRONZE_DIR / table_name))


def _drop_metadata_cols(df: DataFrame) -> DataFrame:
    """I strip `_`-prefixed bronze ingestion columns before writing silver."""
    meta_cols = [c for c in df.columns if c.startswith("_")]
    return df.drop(*meta_cols)


def _dedupe_keep_latest(df: DataFrame, key_col: str, order_col: str) -> DataFrame:
    """
    Deduplicate on key_col and keep the row with the latest order_col.

    I reach for row_number() over dropDuplicates() here — dropDuplicates doesn't
    guarantee which duplicate wins; Spark just keeps whichever row it sees first,
    so you can get different outputs run to run. For a production pipeline where
    the same input should always yield the same output, that's not acceptable.
    """
    w = Window.partitionBy(key_col).orderBy(F.col(order_col).desc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(w))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )


# ─── Per-table cleaning functions ───────────────────────────────────────

def clean_orders(spark: SparkSession) -> DataFrame:
    """I dedupe on order_id (latest purchase timestamp wins) and drop rows missing a purchase timestamp."""
    df = _read_bronze(spark, "orders")
    df = _drop_metadata_cols(df)

    before = df.count()

    # Drop rows missing the most critical fields (order_id, customer_id, purchase timestamp)
    df = df.filter(
        F.col("order_id").isNotNull() &
        F.col("customer_id").isNotNull() &
        F.col("order_purchase_timestamp").isNotNull()
    )

    # Dedupe — keep most recently updated record per order_id
    df = _dedupe_keep_latest(df, "order_id", "order_purchase_timestamp")

    # Derive useful business columns
    df = (
        df
        .withColumn("order_year", F.year("order_purchase_timestamp"))
        .withColumn("order_month", F.month("order_purchase_timestamp"))
        .withColumn(
            "delivery_days",
            F.datediff("order_delivered_customer_date", "order_purchase_timestamp")
        )
        .withColumn(
            "is_delivered",
            F.col("order_status") == F.lit("delivered")
        )
    )

    after = df.count()
    logger.info(f"orders silver: {before:,} → {after:,} rows ({before-after:,} dropped)")
    return df


def clean_order_items(spark: SparkSession) -> DataFrame:
    """I dedupe on (order_id, order_item_id) and drop rows with null or non-positive price."""
    df = _read_bronze(spark, "order_items")
    df = _drop_metadata_cols(df)

    before = df.count()

    df = df.filter(F.col("price").isNotNull() & (F.col("price") > 0))

    # Composite key dedupe
    w = Window.partitionBy("order_id", "order_item_id").orderBy(F.col("shipping_limit_date").desc_nulls_last())
    df = df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

    # Useful derived column
    df = df.withColumn("total_item_cost", F.col("price") + F.col("freight_value"))

    after = df.count()
    logger.info(f"order_items silver: {before:,} → {after:,} rows")
    return df


def clean_customers(spark: SparkSession) -> DataFrame:
    """I dedupe on customer_id and normalize city (lower/trim) and state (upper/trim)."""
    df = _read_bronze(spark, "customers")
    df = _drop_metadata_cols(df)

    before = df.count()

    df = (
        df
        .withColumn("customer_city", F.lower(F.trim(F.col("customer_city"))))
        .withColumn("customer_state", F.upper(F.trim(F.col("customer_state"))))
    )

    df = df.dropDuplicates(["customer_id"])

    after = df.count()
    logger.info(f"customers silver: {before:,} → {after:,} rows")
    return df


def clean_products(spark: SparkSession) -> DataFrame:
    """I dedupe on product_id and coalesce missing product_category_name to 'unknown'."""
    df = _read_bronze(spark, "products")
    df = _drop_metadata_cols(df)

    before = df.count()

    df = (
        df
        .withColumn("product_category_name", F.coalesce(F.col("product_category_name"), F.lit("unknown")))
        .dropDuplicates(["product_id"])
    )

    after = df.count()
    logger.info(f"products silver: {before:,} → {after:,} rows")
    return df


def clean_payments(spark: SparkSession) -> DataFrame:
    """I drop null/non-positive payment_value rows and normalize payment_type (lower/trim)."""
    df = _read_bronze(spark, "payments")
    df = _drop_metadata_cols(df)

    before = df.count()

    df = (
        df
        .filter(F.col("payment_value").isNotNull() & (F.col("payment_value") > 0))
        .withColumn("payment_type", F.lower(F.trim(F.col("payment_type"))))
    )

    after = df.count()
    logger.info(f"payments silver: {before:,} → {after:,} rows")
    return df


# ─── Data quality checks ────────────────────────────────────────────────

def run_dq_checks(df: DataFrame, table_name: str, critical_cols: list[str]) -> None:
    """
    Run DQ checks and raise if anything fails — the pipeline halts.

    In production I'd emit these to a metrics table; for this portfolio I log
    and raise so bad data doesn't silently ship downstream.
    """
    row_count = df.count()
    if row_count < DQ_THRESHOLDS["min_row_count"]:
        raise ValueError(f"DQ FAIL [{table_name}]: only {row_count} rows, expected >= {DQ_THRESHOLDS['min_row_count']}")

    for col in critical_cols:
        null_count = df.filter(F.col(col).isNull()).count()
        null_pct = null_count / row_count if row_count else 0
        if null_pct > DQ_THRESHOLDS["max_null_pct_critical_cols"]:
            raise ValueError(
                f"DQ FAIL [{table_name}.{col}]: {null_pct:.2%} nulls "
                f"(threshold {DQ_THRESHOLDS['max_null_pct_critical_cols']:.2%})"
            )

    logger.info(f"DQ checks passed for {table_name}")


# ─── Orchestrator ───────────────────────────────────────────────────────

def build_silver(spark: SparkSession) -> dict:
    """I build every silver table, run DQ checks, and write each to Parquet."""
    logger.info("Starting silver layer build")

    tables = {
        "orders":      (clean_orders(spark),      ["order_id", "customer_id", "order_purchase_timestamp"]),
        "order_items": (clean_order_items(spark), ["order_id", "product_id", "price"]),
        "customers":   (clean_customers(spark),   ["customer_id"]),
        "products":    (clean_products(spark),    ["product_id"]),
        "payments":    (clean_payments(spark),    ["order_id", "payment_value"]),
    }

    results = {}
    for name, (df, critical_cols) in tables.items():
        run_dq_checks(df, name, critical_cols)

        target = SILVER_DIR / name
        df.write.mode("overwrite").parquet(str(target))
        results[name] = df.count()
        logger.info(f"Silver: wrote {results[name]:,} rows to {target}")

    return results
