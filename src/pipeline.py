"""
Pipeline orchestrator — bronze → silver → gold end-to-end.

Run the full flow with `python -m src.pipeline`, or import run_pipeline and pass
stages=["bronze", "silver"] (or any subset) when you only need to re-run a layer.
"""
import logging
import sys
import time

from src.spark_session import get_spark, stop_spark
from src.bronze import ingest_all
from src.silver import build_silver
from src.gold import build_gold

# Configure logging — INFO level, timestamped
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def run_pipeline(stages: list[str] = None) -> dict:
    """
    Run pipeline stages in order and return row counts per stage/table.

    Args:
        stages: subset of ["bronze", "silver", "gold"]; defaults to all three.

    Returns:
        Dict mapping stage name to per-table row counts.
    """
    stages = stages or ["bronze", "silver", "gold"]
    spark = get_spark()
    results = {}

    try:
        start = time.time()

        if "bronze" in stages:
            logger.info("=" * 60)
            logger.info("STAGE 1: BRONZE")
            logger.info("=" * 60)
            results["bronze"] = ingest_all(spark)

        if "silver" in stages:
            logger.info("=" * 60)
            logger.info("STAGE 2: SILVER")
            logger.info("=" * 60)
            results["silver"] = build_silver(spark)

        if "gold" in stages:
            logger.info("=" * 60)
            logger.info("STAGE 3: GOLD")
            logger.info("=" * 60)
            results["gold"] = build_gold(spark)

        elapsed = time.time() - start
        logger.info("=" * 60)
        logger.info(f"PIPELINE COMPLETE in {elapsed:.1f}s")
        logger.info("=" * 60)
        for stage, counts in results.items():
            logger.info(f"{stage}: {counts}")

        return results

    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        raise
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    # Allow CLI: python -m src.pipeline bronze silver gold
    stages = sys.argv[1:] if len(sys.argv) > 1 else None
    run_pipeline(stages)
