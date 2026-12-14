"""End-to-end runner for the full e-commerce pipeline (all sources + quality gates)."""

from __future__ import annotations

import argparse

from src.common.config import load_config
from src.common.io import read_delta_table, table_exists
from src.common.logging_utils import get_logger
from src.common.spark import get_spark_session
from src.common.status_store import update_pipeline_status
from src.ingest.bronze_customers import ingest_customers_bronze
from src.ingest.bronze_events import ingest_events_bronze
from src.ingest.bronze_orders import ingest_orders_bronze
from src.quality.checks import DataQualityError, validate_bronze_layer, validate_gold_layer, validate_silver_layer
from src.transform.gold_customer_features import run_gold_customer_features
from src.transform.gold_daily_sales import run_gold_daily_sales
from src.transform.silver_customers import run_customers_silver
from src.transform.silver_events import run_events_silver
from src.transform.silver_orders import run_orders_silver


logger = get_logger("ecom_pipeline.runner")


STAGES = (
    "bronze_customers",
    "bronze_orders",
    "bronze_events",
    "bronze",
    "quality_bronze",
    "silver_customers",
    "silver_orders",
    "silver_events",
    "silver",
    "quality_silver",
    "gold_daily_sales",
    "gold_customer_features",
    "gold",
    "quality_gold",
    "all",
)


def run_stage(stage: str, env: str = "dev", batch_id: str = "batch_001") -> None:
    """Run a single pipeline stage/task or the complete end-to-end pipeline with quality gates."""
    config = load_config(env=env)
    spark = get_spark_session(
        app_name=f"ecom-pipeline-{env}-{stage}",
        warehouse_dir=config.project_root / "data" / "warehouse",
    )
    try:
        logger.info("Running stage=%s env=%s batch_id=%s", stage, env, batch_id)
        table_counts: dict[str, int] = {}

        if stage in ("bronze_customers", "bronze", "all"):
            ingest_customers_bronze(spark, config, batch_id=batch_id)
            table_counts["bronze_customers"] = read_delta_table(
                spark, config.tables["bronze_customers"], write_mode=config.write_mode
            ).count()
        if stage in ("bronze_orders", "bronze", "all"):
            ingest_orders_bronze(spark, config, batch_id=batch_id)
            table_counts["bronze_orders"] = read_delta_table(
                spark, config.tables["bronze_orders"], write_mode=config.write_mode
            ).count()
        if stage in ("bronze_events", "bronze", "all"):
            ingest_events_bronze(spark, config, batch_id=batch_id)
            table_counts["bronze_events"] = read_delta_table(
                spark, config.tables["bronze_events"], write_mode=config.write_mode
            ).count()

        if stage in ("quality_bronze", "all"):
            bronze_checks = validate_bronze_layer(spark, config)
            update_pipeline_status(
                config,
                stage=stage,
                batch_id=batch_id,
                table_counts=table_counts,
                quality_stage="bronze",
                checks=bronze_checks,
            )

        if stage in ("silver_customers", "silver", "all"):
            df = run_customers_silver(spark, config)
            table_counts["silver_customers"] = df.count()
        if stage in ("silver_orders", "silver", "all"):
            df = run_orders_silver(spark, config)
            table_counts["silver_orders"] = df.count()
        if stage in ("silver_events", "silver", "all"):
            df = run_events_silver(spark, config)
            table_counts["silver_events"] = df.count()

        if stage in ("quality_silver", "all"):
            silver_checks = validate_silver_layer(spark, config)
            update_pipeline_status(
                config,
                stage=stage,
                batch_id=batch_id,
                table_counts=table_counts,
                quality_stage="silver",
                checks=silver_checks,
            )

        if stage in ("gold_daily_sales", "gold", "all"):
            df = run_gold_daily_sales(spark, config)
            table_counts["gold_daily_sales"] = df.count()
        if stage in ("gold_customer_features", "gold", "all"):
            df = run_gold_customer_features(spark, config)
            table_counts["gold_customer_features"] = df.count()

        if stage in ("quality_gold", "all"):
            gold_checks = validate_gold_layer(spark, config)
            update_pipeline_status(
                config,
                stage=stage,
                batch_id=batch_id,
                table_counts=table_counts,
                quality_stage="gold",
                checks=gold_checks,
            )

        # Ensure table_counts are persisted even when a non-quality stage ran
        for tbl_key in (
            "bronze_customers",
            "bronze_orders",
            "bronze_events",
            "silver_customers",
            "silver_orders",
            "silver_events",
            "gold_daily_sales",
            "gold_customer_features",
        ):
            if tbl_key not in table_counts and tbl_key in config.tables:
                if table_exists(spark, config.tables[tbl_key], write_mode=config.write_mode):
                    table_counts[tbl_key] = read_delta_table(
                        spark, config.tables[tbl_key], write_mode=config.write_mode
                    ).count()

        update_pipeline_status(config, stage=stage, batch_id=batch_id, table_counts=table_counts)
        logger.info("Completed stage=%s successfully.", stage)
    except DataQualityError as exc:
        update_pipeline_status(
            config,
            stage=stage,
            batch_id=batch_id,
            status="FAILED",
            error_message=str(exc),
        )
        raise
    finally:
        if not config.use_autoloader:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the e-commerce lakehouse pipeline.")
    parser.add_argument("--stage", default="all", choices=STAGES)
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    parser.add_argument("--batch-id", default="batch_001")
    args = parser.parse_args()
    run_stage(stage=args.stage, env=args.env, batch_id=args.batch_id)


if __name__ == "__main__":
    main()
