"""Gold transformation for ``gold_daily_sales`` (grain: ``order_date``, ``region``)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.common.config import PipelineConfig
from src.common.io import merge_delta_table, read_delta_table
from src.common.logging_utils import get_logger, log_stage_counts
from src.common.schemas import GOLD_DAILY_SALES_SCHEMA
from src.transform.common import project_to_schema


logger = get_logger("ecom_pipeline.transform.gold_daily_sales")

SUM_AMOUNT_TYPE = DecimalType(14, 2)
AVG_AMOUNT_TYPE = DecimalType(12, 2)


def transform_gold_daily_sales(
    silver_orders_df: DataFrame,
    updated_at: datetime | None = None,
) -> DataFrame:
    """Pure transformation aggregating ``silver_orders`` to daily sales metrics by region.

    Grain: one row per ``(order_date, region)``.
    Revenue metrics (``gross_revenue``, ``total_discount``, ``net_revenue``, ``avg_order_value``)
    are computed over ``completed`` orders while volume counts reflect all statuses.
    """
    ts = updated_at or datetime.now(timezone.utc)
    is_completed = F.col("order_status") == F.lit("completed")
    is_cancelled_or_refunded = F.col("order_status").isin("cancelled", "refunded")

    aggregated = (
        silver_orders_df.groupBy("order_date", "region")
        .agg(
            F.count("order_id").cast("long").alias("order_count"),
            F.sum(F.when(is_completed, 1).otherwise(0)).cast("long").alias("completed_order_count"),
            F.sum(F.when(is_cancelled_or_refunded, 1).otherwise(0))
            .cast("long")
            .alias("cancelled_or_refunded_count"),
            F.countDistinct("customer_id").cast("long").alias("unique_customers"),
            F.coalesce(
                F.sum(F.when(is_completed, F.col("subtotal_amount")).otherwise(F.lit(0))),
                F.lit(0),
            )
            .cast(SUM_AMOUNT_TYPE)
            .alias("gross_revenue"),
            F.coalesce(
                F.sum(F.when(is_completed, F.col("discount_amount")).otherwise(F.lit(0))),
                F.lit(0),
            )
            .cast(SUM_AMOUNT_TYPE)
            .alias("total_discount"),
            F.coalesce(
                F.sum(F.when(is_completed, F.col("total_amount")).otherwise(F.lit(0))),
                F.lit(0),
            )
            .cast(SUM_AMOUNT_TYPE)
            .alias("net_revenue"),
        )
        .withColumn(
            "avg_order_value",
            F.when(
                F.col("completed_order_count") > 0,
                (F.col("net_revenue") / F.col("completed_order_count")).cast(AVG_AMOUNT_TYPE),
            ).otherwise(F.lit(0).cast(AVG_AMOUNT_TYPE)),
        )
        .withColumn("updated_at", F.lit(ts).cast("timestamp"))
    )

    return project_to_schema(aggregated, GOLD_DAILY_SALES_SCHEMA)


def run_gold_daily_sales(
    spark: SparkSession,
    config: PipelineConfig,
    updated_at: datetime | None = None,
) -> DataFrame:
    """Read ``silver_orders``, compute ``gold_daily_sales``, and MERGE on ``(order_date, region)``."""
    silver_cfg = config.tables["silver_orders"]
    gold_cfg = config.tables["gold_daily_sales"]

    silver_df = read_delta_table(spark, silver_cfg, write_mode=config.write_mode)
    rows_in = silver_df.count()

    gold_df = transform_gold_daily_sales(silver_df, updated_at=updated_at)
    rows_out = gold_df.count()
    log_stage_counts(logger, "gold_transform", gold_cfg.name, rows_in, rows_out)

    merge_delta_table(
        spark,
        gold_df,
        gold_cfg,
        key_columns=["order_date", "region"],
        write_mode=config.write_mode,
        delete_unmatched=True,
    )
    export_daily_sales_json(gold_df, config)
    return gold_df


def export_daily_sales_json(gold_df: DataFrame, config: PipelineConfig) -> str | None:
    """Export ``gold_daily_sales`` rows to a local JSON snapshot for fast dashboard reads."""
    export_cfg = config.tables.get("gold_daily_sales_json_export")
    if export_cfg is None or config.write_mode == "unity_catalog":
        return None

    rows = [
        {
            "order_date": r["order_date"].isoformat(),
            "region": r["region"],
            "order_count": int(r["order_count"]),
            "completed_order_count": int(r["completed_order_count"]),
            "cancelled_or_refunded_count": int(r["cancelled_or_refunded_count"]),
            "unique_customers": int(r["unique_customers"]),
            "gross_revenue": float(r["gross_revenue"]),
            "total_discount": float(r["total_discount"]),
            "net_revenue": float(r["net_revenue"]),
            "avg_order_value": float(r["avg_order_value"]),
        }
        for r in gold_df.orderBy("order_date", "region").collect()
    ]
    out_path = Path(export_cfg.path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")
    logger.info("Exported daily sales JSON snapshot (%d rows) to %s", len(rows), out_path)
    return str(out_path)
