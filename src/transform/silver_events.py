"""Silver transformation for clickstream events: timestamp parsing, dedup, and orphan filtering."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.io import merge_delta_table, read_delta_table
from src.common.logging_utils import get_logger, log_stage_counts
from src.common.schemas import SILVER_EVENTS_SCHEMA
from src.transform.common import clean_nullable_string, parse_mixed_timestamp, project_to_schema


logger = get_logger("ecom_pipeline.transform.silver_events")


def transform_events_silver(
    bronze_events_df: DataFrame,
    silver_customers_df: DataFrame,
    silver_orders_df: DataFrame,
    processed_at: datetime | None = None,
) -> DataFrame:
    """Pure transformation converting ``bronze_events`` into valid, deduplicated ``silver_events``.

    - Parses heterogeneous ``event_timestamp`` formats and derives ``event_date``.
    - Deduplicates by ``event_id``.
    - Drops orphan events whose ``customer_id`` is missing from ``silver_customers`` or whose
      non-null ``order_id`` is missing from ``silver_orders``.
    """
    ts = processed_at or datetime.now(timezone.utc)

    cleaned = (
        bronze_events_df
        .withColumn("event_id", clean_nullable_string("event_id"))
        .withColumn("session_id", clean_nullable_string("session_id"))
        .withColumn("customer_id", clean_nullable_string("customer_id"))
        .withColumn("order_id", clean_nullable_string("order_id"))
        .withColumn("event_timestamp", parse_mixed_timestamp("event_timestamp"))
        .filter(
            F.col("event_id").isNotNull()
            & F.col("session_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("event_timestamp").isNotNull()
        )
        .withColumn("event_date", F.to_date(F.col("event_timestamp")))
        .withColumn("event_type", F.coalesce(F.lower(clean_nullable_string("event_type")), F.lit("unknown")))
        .withColumn("page_url", F.coalesce(clean_nullable_string("page_url"), F.lit("/")))
        .withColumn("device_type", F.coalesce(F.lower(clean_nullable_string("device_type")), F.lit("unknown")))
    )

    dedup_window = Window.partitionBy("event_id").orderBy(
        F.col("ingested_at").desc(),
        F.col("batch_id").desc(),
    )
    deduped = (
        cleaned.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    valid_customers = silver_customers_df.select("customer_id").distinct()
    valid_orders = silver_orders_df.select("order_id").distinct().withColumn("_order_exists", F.lit(True))

    referentially_valid = (
        deduped.join(valid_customers, on="customer_id", how="left_semi")
        .join(valid_orders, on="order_id", how="left")
        .filter(F.col("order_id").isNull() | F.col("_order_exists").isNotNull())
        .drop("_order_exists")
        .withColumn("source_batch_id", F.col("batch_id"))
        .withColumn("processed_at", F.lit(ts).cast("timestamp"))
    )

    return project_to_schema(referentially_valid, SILVER_EVENTS_SCHEMA)


def run_events_silver(
    spark: SparkSession,
    config: PipelineConfig,
    processed_at: datetime | None = None,
) -> DataFrame:
    """Read ``bronze_events``, filter orphans against silver parents, and MERGE into ``silver_events``."""
    bronze_cfg = config.tables["bronze_events"]
    silver_cfg = config.tables["silver_events"]

    bronze_df = read_delta_table(spark, bronze_cfg, write_mode=config.write_mode)
    customers_df = read_delta_table(spark, config.tables["silver_customers"], write_mode=config.write_mode)
    orders_df = read_delta_table(spark, config.tables["silver_orders"], write_mode=config.write_mode)

    rows_in = bronze_df.count()
    silver_df = transform_events_silver(
        bronze_df,
        silver_customers_df=customers_df,
        silver_orders_df=orders_df,
        processed_at=processed_at,
    )
    rows_out = silver_df.count()
    log_stage_counts(logger, "silver_transform", silver_cfg.name, rows_in, rows_out)

    merge_delta_table(
        spark,
        silver_df,
        silver_cfg,
        key_columns=["event_id"],
        write_mode=config.write_mode,
    )
    return silver_df
