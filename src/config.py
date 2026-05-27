"""
Central config for the e-commerce ETL pipeline.

I keep paths, Spark settings, source table names, and DQ thresholds here so
bronze/silver/gold modules stay focused on transformation logic.
"""
from pathlib import Path

# ─── Paths ───────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).parent.parent
DATA_DIR = PROJECT_ROOT / "data"

RAW_DIR = DATA_DIR / "raw"           # original CSVs as-is from source
BRONZE_DIR = DATA_DIR / "bronze"     # raw + ingestion metadata (Parquet)
SILVER_DIR = DATA_DIR / "silver"     # cleaned, typed, deduplicated (Parquet)
GOLD_DIR = DATA_DIR / "gold"         # business-ready aggregates (Parquet)

# ─── Spark config ────────────────────────────────────────────────────────
SPARK_APP_NAME = "ecommerce-etl"
SPARK_MASTER = "local[*]"            # use all local cores; change for cluster

SPARK_CONFIG = {
    "spark.sql.shuffle.partitions": "8",       # tuned for laptop; raise for cluster
    "spark.sql.adaptive.enabled": "true",      # AQE — dynamic partition coalescing
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.driver.memory": "2g",
}

# ─── Source tables ───────────────────────────────────────────────────────
# Olist e-commerce dataset structure. We model 5 of the 9 tables — enough
# to demonstrate joins, fact/dim modelling, and aggregations.
SOURCE_TABLES = {
    "orders":        "olist_orders.csv",
    "order_items":   "olist_order_items.csv",
    "customers":     "olist_customers.csv",
    "products":      "olist_products.csv",
    "payments":      "olist_order_payments.csv",
}

# ─── Data quality thresholds ─────────────────────────────────────────────
# If a check fails over the threshold, the pipeline halts. Industry norm.
DQ_THRESHOLDS = {
    "max_null_pct_critical_cols": 0.01,    # 1% nulls allowed on critical cols
    "max_duplicate_pct": 0.0,              # zero duplicates in silver
    "min_row_count": 100,                  # silver should never be tiny
}
