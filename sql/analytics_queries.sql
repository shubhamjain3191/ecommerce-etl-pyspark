-- ─────────────────────────────────────────────────────────────────────
-- Spark SQL analytical queries on gold tables.
--
-- Demonstrates that the same analysis is doable in SQL — useful for
-- analysts who prefer SQL over Python. Run these in a Databricks SQL
-- notebook or via spark.sql() after registering the gold parquet
-- files as tables/views.
-- ─────────────────────────────────────────────────────────────────────

-- ─── Setup: register gold tables as views ────────────────────────────
-- (Run this once in a session; in Databricks use CREATE TABLE instead.)

CREATE OR REPLACE TEMPORARY VIEW fact_orders   USING parquet OPTIONS (path 'data/gold/fact_orders_enriched');
CREATE OR REPLACE TEMPORARY VIEW agg_monthly   USING parquet OPTIONS (path 'data/gold/agg_monthly_revenue');
CREATE OR REPLACE TEMPORARY VIEW agg_customer  USING parquet OPTIONS (path 'data/gold/agg_customer_lifetime');
CREATE OR REPLACE TEMPORARY VIEW agg_category  USING parquet OPTIONS (path 'data/gold/agg_top_categories');


-- ─── Q1: Top 10 revenue months with MoM growth ───────────────────────
SELECT
    order_year,
    order_month,
    revenue,
    orders_count,
    unique_customers,
    mom_growth_pct
FROM agg_monthly
ORDER BY revenue DESC
LIMIT 10;


-- ─── Q2: Customer segmentation distribution ──────────────────────────
SELECT
    customer_segment,
    COUNT(*) AS customer_count,
    ROUND(AVG(monetary), 2) AS avg_lifetime_value,
    ROUND(AVG(frequency), 2) AS avg_order_count,
    ROUND(AVG(recency_days), 0) AS avg_recency_days
FROM agg_customer
GROUP BY customer_segment
ORDER BY avg_lifetime_value DESC;


-- ─── Q3: Top 10 categories by revenue share ──────────────────────────
SELECT
    revenue_rank,
    product_category_name,
    category_revenue,
    revenue_share_pct,
    items_sold
FROM agg_category
WHERE revenue_rank <= 10
ORDER BY revenue_rank;


-- ─── Q4: Revenue by state, ranked within each year ───────────────────
-- Shows window function: RANK partitioned by year
SELECT
    order_year,
    customer_state,
    SUM(total_payment_value) AS state_revenue,
    RANK() OVER (PARTITION BY order_year ORDER BY SUM(total_payment_value) DESC) AS revenue_rank_in_year
FROM fact_orders
WHERE is_delivered = TRUE
GROUP BY order_year, customer_state
HAVING revenue_rank_in_year <= 5
ORDER BY order_year, revenue_rank_in_year;


-- ─── Q5: Delivery performance by month ──────────────────────────────
-- Average delivery days + delivery SLA hit rate
SELECT
    order_year,
    order_month,
    COUNT(*) AS orders_delivered,
    ROUND(AVG(delivery_days), 1) AS avg_delivery_days,
    ROUND(AVG(CASE WHEN delivery_days <= 7 THEN 1.0 ELSE 0.0 END) * 100, 2) AS pct_delivered_within_7days
FROM fact_orders
WHERE is_delivered = TRUE
GROUP BY order_year, order_month
ORDER BY order_year, order_month;


-- ─── Q6: Cohort analysis — repeat purchase rate ──────────────────────
-- For customers acquired in each month, what % made a second purchase?
WITH first_orders AS (
    SELECT
        customer_unique_id,
        MIN(order_purchase_timestamp) AS first_order_ts,
        DATE_TRUNC('month', MIN(order_purchase_timestamp)) AS cohort_month
    FROM fact_orders
    WHERE is_delivered = TRUE
    GROUP BY customer_unique_id
),
customer_order_counts AS (
    SELECT
        customer_unique_id,
        COUNT(DISTINCT order_id) AS total_orders
    FROM fact_orders
    WHERE is_delivered = TRUE
    GROUP BY customer_unique_id
)
SELECT
    f.cohort_month,
    COUNT(DISTINCT f.customer_unique_id) AS cohort_size,
    SUM(CASE WHEN c.total_orders >= 2 THEN 1 ELSE 0 END) AS repeat_customers,
    ROUND(
        SUM(CASE WHEN c.total_orders >= 2 THEN 1 ELSE 0 END) * 100.0
        / COUNT(DISTINCT f.customer_unique_id),
        2
    ) AS repeat_rate_pct
FROM first_orders f
JOIN customer_order_counts c USING (customer_unique_id)
GROUP BY f.cohort_month
ORDER BY f.cohort_month;
