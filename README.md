# E-Commerce ETL Pipeline (PySpark + Medallion Architecture)

> A personal learning project: I built an end-to-end PySpark pipeline that ingests
> e-commerce CSVs through bronze/silver/gold layers and lands business-ready Parquet
> tables for analysis.

## Author

**Shubham Jain**

Personal portfolio project — feedback and suggestions welcome.

## What I Built

I built a medallion-style ETL pipeline in PySpark that takes raw e-commerce CSVs (or
synthetic sample data I generate locally), lands them in bronze with ingestion metadata,
cleans and validates them in silver, and produces gold tables ready for BI or SQL.

On the gold layer I ship four outputs: an enriched order fact table, monthly revenue with
month-over-month growth, customer lifetime / RFM-style segments, and category rankings with
revenue share. I also added DQ checks that halt the pipeline on threshold breaches, unit
tests on silver logic, and Spark SQL queries over the gold Parquet files.

## Notes from Running

I ran this on **Windows 10** with **PySpark 3.5** (local `local[*]` master, Java 11 Temurin)
using the bundled sample data generator. A full bronze → silver → gold run took about **26
seconds** on my laptop.

A few things I noticed in the output:

- Silver dropped **1 order** (missing `order_purchase_timestamp`) and **20 duplicate
  customers** — the DQ gates behaved as expected.
- Querying `agg_top_categories`, **`home_garden` is the top revenue category at 15.69%
  share** (rank 1), ahead of fashion (10.94%) and sports (10.61%).
- Spark logged `WindowExec: No Partition Defined` warnings on the gold window functions —
  fine at this scale; I'd partition those windows if I moved to a cluster.

## What this project demonstrates

I use this repo to practice **data engineering fundamentals** in PySpark:

| Concept | Where |
|---|---|
| Medallion architecture (bronze → silver → gold) | `src/bronze.py`, `src/silver.py`, `src/gold.py` |
| Explicit schema enforcement (no `inferSchema`) | `src/schemas.py` |
| Data quality checks with fail-on-threshold | `src/silver.py::run_dq_checks` |
| Deterministic deduplication via window functions | `src/silver.py::_dedupe_keep_latest` |
| Multi-way joins with broadcast hints | `src/gold.py::build_fact_orders_enriched` |
| Pre-aggregation to avoid join explosion | `src/gold.py` |
| Window functions: LAG, RANK, percent-of-total | `src/gold.py`, `sql/analytics_queries.sql` |
| Partitioning for incremental loads | `src/bronze.py` |
| Caching reused DataFrames | `src/gold.py::build_gold` |
| Unit tests on Spark transformations | `tests/test_silver.py` |

## Architecture

```
┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│  Raw CSVs    │───▶│   BRONZE     │───▶│   SILVER     │───▶│    GOLD      │
│  (source)    │    │ (parquet,    │    │ (cleaned,    │    │ (aggregated, │
│              │    │  partitioned)│    │  validated)  │    │  ready for   │
│              │    │              │    │              │    │  BI / API)   │
└──────────────┘    └──────────────┘    └──────────────┘    └──────────────┘
                    ingestion             dedup, type            joins,
                    metadata              enforcement,           windows,
                    added                 DQ checks              aggregates
```

I chose medallion layers so I can re-run silver/gold after a logic bug without
re-ingesting from source. Bronze keeps raw history; silver is my cleaned source of truth;
gold is denormalized for how analysts actually query (dashboards, APIs, ad hoc SQL).

## Dataset

[Brazilian E-Commerce dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) — real anonymized data from a Brazilian marketplace,
2016–2018, ~100K orders. I also ship `src/generate_sample_data.py` so you can run the
pipeline without downloading anything (~5K synthetic orders).

## Project structure

```
ecommerce-etl-pyspark/
├── src/
│   ├── config.py                # paths, Spark conf, DQ thresholds
│   ├── schemas.py               # explicit StructType per source table
│   ├── spark_session.py         # SparkSession factory
│   ├── bronze.py                # raw ingestion with metadata
│   ├── silver.py                # cleaning, dedup, DQ checks
│   ├── gold.py                  # fact + aggregate tables
│   ├── pipeline.py              # orchestrator (bronze → silver → gold)
│   └── generate_sample_data.py  # synthetic data for out-of-box runs
├── sql/
│   └── analytics_queries.sql    # 6 analytical queries on gold tables
├── tests/
│   └── test_silver.py           # unit tests on cleaning logic
├── notebooks/
│   └── exploration.ipynb        # optional EDA notebook
├── data/                        # generated; gitignored
│   ├── raw/                     # source CSVs
│   ├── bronze/                  # ingested parquet
│   ├── silver/                  # cleaned parquet
│   └── gold/                    # aggregated parquet
├── requirements.txt
└── README.md
```

## Quick start

```bash
# 1. Set up
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt

# 2. Generate sample data (or download real Olist CSVs to data/raw/)
python -m src.generate_sample_data

# 3. Run the full pipeline
python -m src.pipeline

# 4. Or run specific stages
python -m src.pipeline bronze
python -m src.pipeline silver gold

# 5. Run tests
pytest tests/ -v

# 6. Run SQL queries
spark-sql -f sql/analytics_queries.sql
```

On Windows, use **Java 11** (I used Temurin JDK 11). Point 
`JAVA_HOME` at your JDK root and restart the terminal after changing it.

## Sample output

From my local run (sample data, Windows, PySpark 3.5):

```
[INFO] STAGE 1: BRONZE
[INFO] Bronze: wrote 5,001 rows to data/bronze/orders
[INFO] Bronze: wrote 8,016 rows to data/bronze/order_items
...
[INFO] orders silver: 5,001 → 5,000 rows (1 dropped)
[INFO] DQ checks passed for orders
...
[INFO] Gold: wrote 11 rows to data/gold/agg_top_categories
[INFO] PIPELINE COMPLETE in 26.2s
```

## Key design decisions

### Why explicit schemas?

I avoid `inferSchema=True` because it reads the whole file once just to guess types,
inferred types can drift if the source shifts, and bad rows fail silently. Explicit
schemas catch problems at the ingestion boundary and document the contract.

### Why `row_number()` instead of `dropDuplicates()`?

`dropDuplicates()` picks an arbitrary winner — I've seen that cause "why did my dashboard
change overnight" bugs. `row_number()` with an explicit `ORDER BY` makes the choice
reproducible.

### Why pre-aggregate before joins?

Joining `orders` (one row per order) to `order_items` (many rows per order) explodes the
grain: one order × three items becomes three rows. Pre-aggregating `order_items` to one row
per `order_id` keeps the fact table at the right grain and avoids double-counting.

### Why broadcast joins for dimensions?

`customers` and `products` are small dimension tables. Broadcasting sends a copy to every
executor and skips the shuffle a normal join would need. AQE sometimes does this automatically;
I still use `F.broadcast()` as a clear signal of intent.

### Why caching the fact table?

`build_fact_orders_enriched()` feeds three downstream aggregations. Without caching, the join
chain re-runs for each. I cache after the join and call `.count()` to materialize — trading
memory for compute, which is a pattern I use whenever one DataFrame fans out to several aggs.

## Running on Databricks

The code is Databricks-compatible. To run there I would:

1. Upload the `src/` folder to the workspace
2. Replace local paths (`data/raw/`) with DBFS or Unity Catalog paths
3. Replace `parquet` writes with `delta` for ACID + time travel
4. Schedule the pipeline as a Databricks Workflow

`src/pipeline.py` and the transformation logic in `src/silver.py` / `src/gold.py` would
need no changes.

## What I'd add for true production

This is a portfolio project. For production I'd add:

- **Orchestration**: Airflow / Dagster / Databricks Workflows for scheduling, retries, alerting
- **Delta Lake**: replace parquet with delta tables for ACID transactions, MERGE for upserts, time travel
- **Schema evolution**: handle source schema changes without pipeline crashes
- **Incremental loads**: use `_ingestion_date` partition + watermark to process only new data, not full refresh
- **Observability**: emit metrics (row counts, duration, DQ failures) to a monitoring system
- **CI/CD**: GitHub Actions to run tests + deploy to dev/stage/prod environments
- **Data contracts**: enforce schema agreements with upstream producers

## License

MIT
