"""
Bronze layer — raw ingestion with metadata, no transforms.

I ingest as-is (no filtering or cleaning), attach ingestion metadata (timestamp,
source file, batch id), and land Parquet partitioned by ingestion date so I can
backfill by day. If silver or gold logic breaks, I can re-run from bronze without
hitting the source again — that matters when the source is a slow or paid API.
"""
import logging
from datetime import datetime
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import RAW_DIR, BRONZE_DIR, SOURCE_TABLES
from src.schemas import SCHEMA_MAP

logger = logging.getLogger(__name__)


def ingest_table(spark: SparkSession, table_name: str, batch_id: str) -> DataFrame:
    """I read one CSV with an explicit schema, attach ingestion metadata, and write bronze Parquet."""
    source_path = RAW_DIR / SOURCE_TABLES[table_name]
    target_path = BRONZE_DIR / table_name

    logger.info(f"Ingesting {table_name} from {source_path}")

    df = (
        spark.read
        .schema(SCHEMA_MAP[table_name])     # explicit schema, no inference
        .option("header", "true")
        .option("mode", "PERMISSIVE")       # bad rows → nulls, don't fail
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(str(source_path))
    )

    # Add ingestion metadata — useful for debugging and incremental loads
    df_with_meta = (
        df
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.lit(SOURCE_TABLES[table_name]))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingestion_date", F.current_date())
    )

    # Write partitioned by ingestion date — enables incremental backfills
    (
        df_with_meta.write
        .mode("overwrite")                  # for portfolio; "append" in prod
        .partitionBy("_ingestion_date")
        .parquet(str(target_path))
    )

    row_count = df_with_meta.count()
    logger.info(f"Bronze: wrote {row_count:,} rows to {target_path}")
    return df_with_meta


def ingest_all(spark: SparkSession) -> dict:
    """I ingest every table in SOURCE_TABLES under one batch_id."""
    batch_id = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    logger.info(f"Starting bronze ingestion — batch_id={batch_id}")

    results = {}
    for table_name in SOURCE_TABLES:
        df = ingest_table(spark, table_name, batch_id)
        results[table_name] = df.count()

    logger.info(f"Bronze ingestion complete: {results}")
    return results
