"""End-to-end runner for the orders bronze -> silver -> gold pipeline."""

from __future__ import annotations

import argparse

from src.common.config import load_config
from src.common.logging_utils import get_logger
from src.common.spark import get_spark_session
from src.ingest.bronze_orders import ingest_orders_bronze
from src.transform.gold_daily_sales import run_gold_daily_sales
from src.transform.silver_orders import run_orders_silver


logger = get_logger("ecom_pipeline.orders_runner")


def run_orders_pipeline(env: str = "dev", batch_id: str = "orders_batch_001") -> None:
    """Execute bronze, silver, and gold stages for orders."""
    config = load_config(env=env)
    spark = get_spark_session(
        app_name=f"ecom-orders-{env}",
        warehouse_dir=config.project_root / "data" / "warehouse",
    )
    try:
        logger.info("Starting orders pipeline (env=%s, batch_id=%s)", env, batch_id)
        ingest_orders_bronze(spark, config, batch_id=batch_id)
        run_orders_silver(spark, config)
        run_gold_daily_sales(spark, config)
        logger.info("Completed orders pipeline successfully.")
    finally:
        if not config.use_autoloader:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run orders bronze -> silver -> gold pipeline.")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    parser.add_argument("--batch-id", default="orders_batch_001")
    args = parser.parse_args()
    run_orders_pipeline(env=args.env, batch_id=args.batch_id)


if __name__ == "__main__":
    main()
