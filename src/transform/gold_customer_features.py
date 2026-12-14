"""Gold transformation for ``gold_customer_features`` (ML feature table & LLM JSON view)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.common.config import PipelineConfig
from src.common.io import merge_delta_table, read_delta_table
from src.common.logging_utils import get_logger, log_stage_counts
from src.common.schemas import GOLD_CUSTOMER_FEATURES_SCHEMA
from src.transform.common import project_to_schema


logger = get_logger("ecom_pipeline.transform.gold_customer_features")

SPEND_TYPE = DecimalType(14, 2)
AVG_TYPE = DecimalType(12, 2)


def transform_gold_customer_features(
    silver_customers_df: DataFrame,
    silver_orders_df: DataFrame,
    silver_events_df: DataFrame,
    as_of_timestamp: datetime | None = None,
) -> DataFrame:
    """Pure transformation building per-customer ML and LLM-ready features.

    Grain: one row per ``customer_id``.
    Metrics:
    - Order behavior: ``order_count``, ``completed_order_count``, ``total_spend``,
      ``avg_order_value``, ``last_order_timestamp``, ``recency_days``.
    - Clickstream behavior: ``session_count``, ``event_count``, ``avg_session_length_seconds``,
      ``preferred_device``.
    - AI-ready narrative: ``feature_summary_text``.
    """
    ts = as_of_timestamp or datetime.now(timezone.utc)
    as_of_col = F.lit(ts).cast("timestamp")

    is_completed = F.col("order_status") == F.lit("completed")
    order_agg = (
        silver_orders_df.groupBy("customer_id")
        .agg(
            F.count("order_id").cast("long").alias("order_count"),
            F.sum(F.when(is_completed, 1).otherwise(0)).cast("long").alias("completed_order_count"),
            F.coalesce(
                F.sum(F.when(is_completed, F.col("total_amount")).otherwise(F.lit(0))),
                F.lit(0),
            )
            .cast(SPEND_TYPE)
            .alias("total_spend"),
            F.max("order_timestamp").alias("last_order_timestamp"),
        )
        .withColumn(
            "avg_order_value",
            F.when(
                F.col("completed_order_count") > 0,
                (F.col("total_spend") / F.col("completed_order_count")).cast(AVG_TYPE),
            ).otherwise(F.lit(0).cast(AVG_TYPE)),
        )
        .withColumn(
            "recency_days",
            F.datediff(F.to_date(as_of_col), F.to_date(F.col("last_order_timestamp"))).cast("int"),
        )
    )

    session_agg = (
        silver_events_df.groupBy("customer_id", "session_id")
        .agg(
            (F.unix_timestamp(F.max("event_timestamp")) - F.unix_timestamp(F.min("event_timestamp")))
            .cast("double")
            .alias("session_length_seconds"),
            F.count("event_id").cast("long").alias("session_events"),
        )
    )
    event_agg = (
        session_agg.groupBy("customer_id")
        .agg(
            F.count("session_id").cast("long").alias("session_count"),
            F.sum("session_events").cast("long").alias("event_count"),
            F.round(F.avg("session_length_seconds"), 2).cast("double").alias("avg_session_length_seconds"),
        )
    )

    device_rank_win = Window.partitionBy("customer_id").orderBy(
        F.col("_device_cnt").desc(),
        F.col("device_type").asc(),
    )
    preferred_device_df = (
        silver_events_df.groupBy("customer_id", "device_type")
        .agg(F.count("event_id").alias("_device_cnt"))
        .withColumn("_rn", F.row_number().over(device_rank_win))
        .filter(F.col("_rn") == 1)
        .select("customer_id", F.col("device_type").alias("preferred_device"))
    )

    joined = (
        silver_customers_df.select(
            "customer_id",
            "region",
            "loyalty_tier",
            "marketing_opt_in",
            "has_valid_email",
        )
        .join(order_agg, on="customer_id", how="left")
        .join(event_agg, on="customer_id", how="left")
        .join(preferred_device_df, on="customer_id", how="left")
        .withColumn("order_count", F.coalesce(F.col("order_count"), F.lit(0).cast("long")))
        .withColumn("completed_order_count", F.coalesce(F.col("completed_order_count"), F.lit(0).cast("long")))
        .withColumn("total_spend", F.coalesce(F.col("total_spend"), F.lit(0).cast(SPEND_TYPE)))
        .withColumn("avg_order_value", F.coalesce(F.col("avg_order_value"), F.lit(0).cast(AVG_TYPE)))
        .withColumn("session_count", F.coalesce(F.col("session_count"), F.lit(0).cast("long")))
        .withColumn("event_count", F.coalesce(F.col("event_count"), F.lit(0).cast("long")))
        .withColumn(
            "avg_session_length_seconds",
            F.coalesce(F.col("avg_session_length_seconds"), F.lit(0.0).cast("double")),
        )
        .withColumn(
            "feature_summary_text",
            F.format_string(
                "Customer %s (%s, %s tier): %d completed orders ($%s total spend, avg $%s), "
                "recency %s days, %d sessions (avg %.1fs, preferred device %s).",
                F.col("customer_id"),
                F.col("region"),
                F.col("loyalty_tier"),
                F.col("completed_order_count"),
                F.col("total_spend").cast("string"),
                F.col("avg_order_value").cast("string"),
                F.coalesce(F.col("recency_days").cast("string"), F.lit("N/A")),
                F.col("session_count"),
                F.col("avg_session_length_seconds"),
                F.coalesce(F.col("preferred_device"), F.lit("none")),
            ),
        )
        .withColumn("updated_at", as_of_col)
    )

    return project_to_schema(joined, GOLD_CUSTOMER_FEATURES_SCHEMA)


def export_customer_features_json_view(
    spark: SparkSession,
    gold_df: DataFrame,
    config: PipelineConfig,
) -> str:
    """Export an AI/LLM-ready JSON view of ``gold_customer_features``."""
    view_cfg = config.tables["gold_customer_features_json_view"]
    llm_df = gold_df.select(
        "customer_id",
        F.struct(
            "region",
            "loyalty_tier",
            "marketing_opt_in",
            "has_valid_email",
            "preferred_device",
        ).alias("profile"),
        F.struct(
            "order_count",
            "completed_order_count",
            F.col("total_spend").cast("double").alias("total_spend_usd"),
            F.col("avg_order_value").cast("double").alias("avg_order_value_usd"),
            "recency_days",
            "session_count",
            "event_count",
            "avg_session_length_seconds",
        ).alias("metrics"),
        "feature_summary_text",
        F.date_format("updated_at", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("updated_at_utc"),
    )

    if config.write_mode == "unity_catalog":
        gold_table = config.tables["gold_customer_features"].name
        spark.sql(
            f"""
            CREATE OR REPLACE VIEW {view_cfg.name} AS
            SELECT
                customer_id,
                to_json(named_struct(
                    'customer_id', customer_id,
                    'profile', named_struct(
                        'region', region,
                        'loyalty_tier', loyalty_tier,
                        'marketing_opt_in', marketing_opt_in,
                        'has_valid_email', has_valid_email,
                        'preferred_device', preferred_device
                    ),
                    'metrics', named_struct(
                        'order_count', order_count,
                        'completed_order_count', completed_order_count,
                        'total_spend_usd', CAST(total_spend AS DOUBLE),
                        'avg_order_value_usd', CAST(avg_order_value AS DOUBLE),
                        'recency_days', recency_days,
                        'session_count', session_count,
                        'event_count', event_count,
                        'avg_session_length_seconds', avg_session_length_seconds
                    ),
                    'feature_summary_text', feature_summary_text,
                    'updated_at_utc', date_format(updated_at, "yyyy-MM-dd'T'HH:mm:ss'Z'")
                )) AS llm_prompt_json
            FROM {gold_table}
            """
        )
        return view_cfg.name

    out_path = Path(view_cfg.path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    llm_df.createOrReplaceTempView(view_cfg.name)
    json_lines = llm_df.orderBy("customer_id").toJSON().collect()
    out_path.write_text("\n".join(json_lines) + ("\n" if json_lines else ""), encoding="utf-8")
    logger.info("Exported LLM JSON view (%d records) to %s", len(json_lines), out_path)
    return str(out_path)


def run_gold_customer_features(
    spark: SparkSession,
    config: PipelineConfig,
    as_of_timestamp: datetime | None = None,
) -> DataFrame:
    """Build ``gold_customer_features`` Delta table and LLM-ready JSON view."""
    customers_df = read_delta_table(spark, config.tables["silver_customers"], write_mode=config.write_mode)
    orders_df = read_delta_table(spark, config.tables["silver_orders"], write_mode=config.write_mode)
    events_df = read_delta_table(spark, config.tables["silver_events"], write_mode=config.write_mode)

    rows_in = customers_df.count()
    gold_df = transform_gold_customer_features(
        customers_df,
        orders_df,
        events_df,
        as_of_timestamp=as_of_timestamp,
    )
    rows_out = gold_df.count()

    gold_cfg = config.tables["gold_customer_features"]
    log_stage_counts(logger, "gold_transform", gold_cfg.name, rows_in, rows_out)

    merge_delta_table(
        spark,
        gold_df,
        gold_cfg,
        key_columns=["customer_id"],
        write_mode=config.write_mode,
        delete_unmatched=True,
    )
    export_customer_features_json_view(spark, gold_df, config)
    return gold_df
