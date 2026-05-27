"""
Gold layer — joined, aggregated tables ready for BI or APIs.

I keep gold denormalised: one table per business question, which is what analysts
actually query. This module builds four tables — fact_orders_enriched (multi-way
joins), agg_monthly_revenue (time agg + MoM via LAG), agg_customer_lifetime
(RFM-style rollup), and agg_top_categories (RANK + percent-of-total).
"""
import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.config import SILVER_DIR, GOLD_DIR

logger = logging.getLogger(__name__)


def _read_silver(spark: SparkSession, table_name: str) -> DataFrame:
    return spark.read.parquet(str(SILVER_DIR / table_name))


# ─── Fact table: enriched orders ───────────────────────────────────────

def build_fact_orders_enriched(spark: SparkSession) -> DataFrame:
    """
    One row per order, enriched with customer, line-item, and payment summaries.

    I pre-aggregate order_items and payments to order grain before joining so the
    join doesn't explode rows, then join five tables with a broadcast on customers
    since it's small enough to ship to every executor.
    """
    orders = _read_silver(spark, "orders")
    customers = _read_silver(spark, "customers")
    order_items = _read_silver(spark, "order_items")
    payments = _read_silver(spark, "payments")

    # Aggregate order_items to order grain BEFORE joining
    # (otherwise the join explodes rows: 1 order × 3 items = 3 rows)
    items_agg = (
        order_items.groupBy("order_id")
        .agg(
            F.count("*").alias("item_count"),
            F.sum("price").alias("items_total_price"),
            F.sum("freight_value").alias("items_total_freight"),
            F.sum("total_item_cost").alias("items_total_cost"),
        )
    )

    # Aggregate payments to order grain (one order can have multiple payments)
    payments_agg = (
        payments.groupBy("order_id")
        .agg(
            F.sum("payment_value").alias("total_payment_value"),
            F.max("payment_installments").alias("max_installments"),
            F.first("payment_type").alias("primary_payment_type"),
        )
    )

    # Join: orders is the fact; customers is small enough to broadcast
    enriched = (
        orders
        .join(F.broadcast(customers), on="customer_id", how="left")
        .join(items_agg, on="order_id", how="left")
        .join(payments_agg, on="order_id", how="left")
        .select(
            "order_id", "customer_id", "customer_unique_id",
            "customer_city", "customer_state",
            "order_status", "is_delivered",
            "order_purchase_timestamp", "order_year", "order_month",
            "delivery_days",
            "item_count", "items_total_price", "items_total_freight", "items_total_cost",
            "total_payment_value", "max_installments", "primary_payment_type",
        )
    )

    return enriched


# ─── Aggregate: monthly revenue with MoM growth ────────────────────────

def build_agg_monthly_revenue(fact_orders: DataFrame) -> DataFrame:
    """
    Monthly revenue with month-over-month growth %.

    I aggregate delivered orders by year/month, then use LAG over that time series
    to compute mom_growth_pct — period-over-period without a self-join.
    """
    monthly = (
        fact_orders
        .filter(F.col("is_delivered") == True)
        .groupBy("order_year", "order_month")
        .agg(
            F.count("order_id").alias("orders_count"),
            F.sum("total_payment_value").alias("revenue"),
            F.avg("total_payment_value").alias("avg_order_value"),
            F.countDistinct("customer_unique_id").alias("unique_customers"),
            # Count of high-value orders (>= 500). Useful for tracking premium activity.
            F.sum(F.when(F.col("total_payment_value") >= 500, 1).otherwise(0)).alias("high_value_orders_count"),
        )
    )

    # MoM growth using LAG window function
    w = Window.orderBy("order_year", "order_month")
    monthly = (
        monthly
        .withColumn("prev_month_revenue", F.lag("revenue", 1).over(w))
        .withColumn(
            "mom_growth_pct",
            F.when(
                F.col("prev_month_revenue").isNotNull() & (F.col("prev_month_revenue") > 0),
                ((F.col("revenue") - F.col("prev_month_revenue")) / F.col("prev_month_revenue") * 100)
            ).otherwise(None)
        )
        .withColumn("mom_growth_pct", F.round("mom_growth_pct", 2))
    )

    return monthly


# ─── Aggregate: customer lifetime value (RFM-style) ────────────────────

def build_agg_customer_lifetime(fact_orders: DataFrame) -> DataFrame:
    """
    Per-customer rollup — foundation for RFM-style analysis.

    I aggregate frequency and monetary on delivered orders, compute recency_days
    via datediff from the dataset's max order date, and bucket into segments with
    when().otherwise() chains.
    """
    # Get reference date (most recent order in dataset)
    max_date = fact_orders.agg(F.max("order_purchase_timestamp")).collect()[0][0]

    customer_agg = (
        fact_orders
        .filter(F.col("is_delivered") == True)
        .groupBy("customer_unique_id")
        .agg(
            F.count("order_id").alias("frequency"),
            F.sum("total_payment_value").alias("monetary"),
            F.max("order_purchase_timestamp").alias("last_order_date"),
            F.min("order_purchase_timestamp").alias("first_order_date"),
        )
        .withColumn(
            "recency_days",
            F.datediff(F.lit(max_date), F.col("last_order_date"))
        )
        .withColumn(
            "customer_segment",
            F.when((F.col("frequency") >= 3) & (F.col("monetary") >= 500), "VIP")
             .when((F.col("frequency") >= 2) | (F.col("monetary") >= 200), "Loyal")
             .when(F.col("recency_days") <= 90, "New")
             .otherwise("At Risk")
        )
    )

    return customer_agg


# ─── Aggregate: top product categories with ranking ────────────────────

def build_agg_top_categories(spark: SparkSession, fact_orders: DataFrame) -> DataFrame:
    """
    Revenue by product category with rank and share of total.

    I join silver order_items and products back to the gold fact for delivered
    orders only, aggregate by category, then add revenue_rank (RANK) and
    revenue_share_pct via a window over the whole result set.
    """
    order_items = _read_silver(spark, "order_items")
    products = _read_silver(spark, "products")

    # Join items to products and orders
    items_with_category = (
        order_items
        .join(F.broadcast(products.select("product_id", "product_category_name")), on="product_id", how="left")
        .join(fact_orders.select("order_id", "is_delivered"), on="order_id", how="inner")
        .filter(F.col("is_delivered") == True)
    )

    category_agg = (
        items_with_category
        .groupBy("product_category_name")
        .agg(
            F.sum("total_item_cost").alias("category_revenue"),
            F.countDistinct("order_id").alias("orders_with_category"),
            F.count("*").alias("items_sold"),
        )
    )

    # Add ranking + % of total
    total_window = Window.partitionBy()  # window over whole table
    rank_window = Window.orderBy(F.col("category_revenue").desc())

    category_agg = (
        category_agg
        .withColumn("total_revenue", F.sum("category_revenue").over(total_window))
        .withColumn("revenue_share_pct", F.round(F.col("category_revenue") / F.col("total_revenue") * 100, 2))
        .withColumn("revenue_rank", F.rank().over(rank_window))
        .drop("total_revenue")
    )

    return category_agg


# ─── Orchestrator ──────────────────────────────────────────────────────

def build_gold(spark: SparkSession) -> dict:
    """Build all gold tables; I cache fact_orders_enriched because three aggs reuse it."""
    logger.info("Starting gold layer build")

    fact_orders = build_fact_orders_enriched(spark)
    fact_orders.cache()                  # reused by 3 downstream aggs
    fact_orders.count()                  # force cache materialization

    fact_path = GOLD_DIR / "fact_orders_enriched"
    fact_orders.write.mode("overwrite").parquet(str(fact_path))
    logger.info(f"Gold: wrote fact_orders_enriched to {fact_path}")

    aggs = {
        "agg_monthly_revenue":    build_agg_monthly_revenue(fact_orders),
        "agg_customer_lifetime":  build_agg_customer_lifetime(fact_orders),
        "agg_top_categories":     build_agg_top_categories(spark, fact_orders),
    }

    results = {"fact_orders_enriched": fact_orders.count()}
    for name, df in aggs.items():
        target = GOLD_DIR / name
        df.write.mode("overwrite").parquet(str(target))
        count = df.count()
        results[name] = count
        logger.info(f"Gold: wrote {count:,} rows to {target}")

    fact_orders.unpersist()
    return results
