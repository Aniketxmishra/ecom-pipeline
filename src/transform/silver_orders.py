"""Silver transformation for orders: cleaning, typing, null handling, and deduplication."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.common.config import PipelineConfig
from src.common.io import merge_delta_table, read_delta_table, table_exists
from src.common.logging_utils import get_logger, log_stage_counts
from src.common.schemas import SILVER_ORDERS_SCHEMA
from src.transform.common import clean_nullable_string, parse_mixed_timestamp, project_to_schema


logger = get_logger("ecom_pipeline.transform.silver_orders")

AMOUNT_TYPE = DecimalType(12, 2)


def transform_orders_silver(
    bronze_orders_df: DataFrame,
    silver_customers_df: DataFrame | None = None,
    processed_at: datetime | None = None,
) -> DataFrame:
    """Pure transformation converting ``bronze_orders`` into deduplicated, typed ``silver_orders``.

    - Normalizes MySQL ``\\N`` and blank strings to NULL.
    - Parses mixed timestamp formats into UTC timestamps and derives ``order_date``.
    - Casts monetary fields to ``Decimal(12, 2)``, defaulting null ``discount_amount`` to ``0.00``
      and backfilling null ``total_amount`` as ``subtotal_amount - discount_amount``.
    - Standardizes ``region`` (backfilling from ``silver_customers_df`` when available, otherwise
      ``UNKNOWN``), ``order_status``, ``currency``, and ``payment_method``.
    - Deduplicates on ``order_id`` keeping the newest ``updated_at`` (then ``ingested_at``,
      ``batch_id``).
    """
    ts = processed_at or datetime.now(timezone.utc)

    cleaned = (
        bronze_orders_df
        .withColumn("order_id", clean_nullable_string("order_id"))
        .withColumn("customer_id", clean_nullable_string("customer_id"))
        .filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
        .withColumn("order_timestamp", parse_mixed_timestamp("order_timestamp"))
        .withColumn("updated_at_parsed", parse_mixed_timestamp("updated_at"))
        .withColumn("updated_at", F.coalesce(F.col("updated_at_parsed"), F.col("order_timestamp"), F.col("ingested_at")))
        .filter(F.col("order_timestamp").isNotNull())
        .withColumn("order_date", F.to_date(F.col("order_timestamp")))
        .withColumn("order_status", F.coalesce(F.lower(clean_nullable_string("order_status")), F.lit("unknown")))
        .withColumn("region", F.upper(clean_nullable_string("region")))
        .withColumn("currency", F.coalesce(F.upper(clean_nullable_string("currency")), F.lit("USD")))
        .withColumn("payment_method", F.coalesce(F.lower(clean_nullable_string("payment_method")), F.lit("unknown")))
        .withColumn("subtotal_amount", clean_nullable_string("subtotal_amount").cast(AMOUNT_TYPE))
        .filter(F.col("subtotal_amount").isNotNull())
        .withColumn(
            "discount_amount",
            F.coalesce(clean_nullable_string("discount_amount").cast(AMOUNT_TYPE), F.lit(0).cast(AMOUNT_TYPE)),
        )
        .withColumn(
            "total_amount",
            F.coalesce(
                clean_nullable_string("total_amount").cast(AMOUNT_TYPE),
                (F.col("subtotal_amount") - F.col("discount_amount")).cast(AMOUNT_TYPE),
            ),
        )
    )

    if silver_customers_df is not None:
        cust_regions = silver_customers_df.select(
            F.col("customer_id"),
            F.col("region").alias("_cust_region"),
        )
        cleaned = (
            cleaned.join(cust_regions, on="customer_id", how="left")
            .withColumn("region", F.coalesce(F.col("region"), F.col("_cust_region"), F.lit("UNKNOWN")))
            .drop("_cust_region")
        )
    else:
        cleaned = cleaned.withColumn("region", F.coalesce(F.col("region"), F.lit("UNKNOWN")))

    dedup_window = Window.partitionBy("order_id").orderBy(
        F.col("updated_at").desc(),
        F.col("ingested_at").desc(),
        F.col("batch_id").desc(),
    )

    deduped = (
        cleaned.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "updated_at_parsed")
        .withColumn("source_batch_id", F.col("batch_id"))
        .withColumn("processed_at", F.lit(ts).cast("timestamp"))
    )

    return project_to_schema(deduped, SILVER_ORDERS_SCHEMA)


def run_orders_silver(
    spark: SparkSession,
    config: PipelineConfig,
    processed_at: datetime | None = None,
) -> DataFrame:
    """Read ``bronze_orders`` (and ``silver_customers`` if available), transform, and MERGE."""
    bronze_cfg = config.tables["bronze_orders"]
    silver_cfg = config.tables["silver_orders"]

    bronze_df = read_delta_table(spark, bronze_cfg, write_mode=config.write_mode)
    rows_in = bronze_df.count()

    customers_df: DataFrame | None = None
    if "silver_customers" in config.tables and table_exists(
        spark, config.tables["silver_customers"], write_mode=config.write_mode
    ):
        customers_df = read_delta_table(spark, config.tables["silver_customers"], write_mode=config.write_mode)

    silver_df = transform_orders_silver(bronze_df, silver_customers_df=customers_df, processed_at=processed_at)
    rows_out = silver_df.count()
    log_stage_counts(logger, "silver_transform", silver_cfg.name, rows_in, rows_out)

    merge_delta_table(
        spark,
        silver_df,
        silver_cfg,
        key_columns=["order_id"],
        write_mode=config.write_mode,
    )
    return silver_df
