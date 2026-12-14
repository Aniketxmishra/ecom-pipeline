"""Silver transformation for customers: standardization and current-state deduplication."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.io import merge_delta_table, read_delta_table
from src.common.logging_utils import get_logger, log_stage_counts
from src.common.schemas import SILVER_CUSTOMERS_SCHEMA
from src.transform.common import clean_nullable_string, parse_mixed_timestamp, project_to_schema


logger = get_logger("ecom_pipeline.transform.silver_customers")


def transform_customers_silver(
    bronze_customers_df: DataFrame,
    processed_at: datetime | None = None,
) -> DataFrame:
    """Pure transformation resolving ``bronze_customers`` batches to one current row per customer."""
    ts = processed_at or datetime.now(timezone.utc)

    cleaned = (
        bronze_customers_df
        .withColumn("customer_id", clean_nullable_string("customer_id"))
        .filter(F.col("customer_id").isNotNull())
        .withColumn("first_name", F.coalesce(clean_nullable_string("first_name"), F.lit("Unknown")))
        .withColumn("last_name", F.coalesce(clean_nullable_string("last_name"), F.lit("Unknown")))
        .withColumn("email", F.lower(clean_nullable_string("email")))
        .withColumn(
            "has_valid_email",
            F.col("email").isNotNull() & F.col("email").contains("@"),
        )
        .withColumn("region", F.coalesce(F.upper(clean_nullable_string("region")), F.lit("UNKNOWN")))
        .withColumn("loyalty_tier", F.coalesce(F.lower(clean_nullable_string("loyalty_tier")), F.lit("bronze")))
        .withColumn("marketing_opt_in", F.coalesce(F.col("marketing_opt_in").cast("boolean"), F.lit(False)))
        .withColumn("created_at_parsed", parse_mixed_timestamp("created_at"))
        .withColumn("updated_at_parsed", parse_mixed_timestamp("updated_at"))
        .withColumn("created_at", F.coalesce(F.col("created_at_parsed"), F.col("updated_at_parsed"), F.col("ingested_at")))
        .withColumn("updated_at", F.coalesce(F.col("updated_at_parsed"), F.col("created_at"), F.col("ingested_at")))
    )

    dedup_window = Window.partitionBy("customer_id").orderBy(
        F.col("updated_at").desc(),
        F.col("batch_id").desc(),
        F.col("ingested_at").desc(),
    )

    deduped = (
        cleaned.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "created_at_parsed", "updated_at_parsed")
        .withColumn("source_batch_id", F.col("batch_id"))
        .withColumn("processed_at", F.lit(ts).cast("timestamp"))
    )

    return project_to_schema(deduped, SILVER_CUSTOMERS_SCHEMA)


def run_customers_silver(
    spark: SparkSession,
    config: PipelineConfig,
    processed_at: datetime | None = None,
) -> DataFrame:
    """Read ``bronze_customers``, transform to current customer state, and MERGE into ``silver_customers``."""
    bronze_cfg = config.tables["bronze_customers"]
    silver_cfg = config.tables["silver_customers"]

    bronze_df = read_delta_table(spark, bronze_cfg, write_mode=config.write_mode)
    rows_in = bronze_df.count()

    silver_df = transform_customers_silver(bronze_df, processed_at=processed_at)
    rows_out = silver_df.count()
    log_stage_counts(logger, "silver_transform", silver_cfg.name, rows_in, rows_out)

    merge_delta_table(
        spark,
        silver_df,
        silver_cfg,
        key_columns=["customer_id"],
        write_mode=config.write_mode,
    )
    return silver_df
