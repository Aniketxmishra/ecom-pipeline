"""Explicit PySpark StructType schemas for raw, bronze, silver, and gold tables."""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# ---------------------------------------------------------------------------
# Orders schemas (raw CSV -> bronze -> silver -> gold_daily_sales)
# ---------------------------------------------------------------------------

RAW_ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=True),
        StructField("customer_id", StringType(), nullable=True),
        StructField("order_timestamp", StringType(), nullable=True),
        StructField("order_status", StringType(), nullable=True),
        StructField("region", StringType(), nullable=True),
        StructField("subtotal_amount", StringType(), nullable=True),
        StructField("discount_amount", StringType(), nullable=True),
        StructField("total_amount", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("payment_method", StringType(), nullable=True),
        StructField("updated_at", StringType(), nullable=True),
    ]
)

BRONZE_ORDERS_SCHEMA = StructType(
    [
        *RAW_ORDERS_SCHEMA.fields,
        StructField("source", StringType(), nullable=False),
        StructField("ingested_at", TimestampType(), nullable=False),
        StructField("batch_id", StringType(), nullable=False),
    ]
)

SILVER_ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("order_timestamp", TimestampType(), nullable=False),
        StructField("order_date", DateType(), nullable=False),
        StructField("order_status", StringType(), nullable=False),
        StructField("region", StringType(), nullable=False),
        StructField("subtotal_amount", DecimalType(12, 2), nullable=False),
        StructField("discount_amount", DecimalType(12, 2), nullable=False),
        StructField("total_amount", DecimalType(12, 2), nullable=False),
        StructField("currency", StringType(), nullable=False),
        StructField("payment_method", StringType(), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
        StructField("source_batch_id", StringType(), nullable=False),
        StructField("processed_at", TimestampType(), nullable=False),
    ]
)

GOLD_DAILY_SALES_SCHEMA = StructType(
    [
        StructField("order_date", DateType(), nullable=False),
        StructField("region", StringType(), nullable=False),
        StructField("order_count", LongType(), nullable=False),
        StructField("completed_order_count", LongType(), nullable=False),
        StructField("cancelled_or_refunded_count", LongType(), nullable=False),
        StructField("unique_customers", LongType(), nullable=False),
        StructField("gross_revenue", DecimalType(14, 2), nullable=False),
        StructField("total_discount", DecimalType(14, 2), nullable=False),
        StructField("net_revenue", DecimalType(14, 2), nullable=False),
        StructField("avg_order_value", DecimalType(12, 2), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
    ]
)


# ---------------------------------------------------------------------------
# Customers schemas (raw JSON -> bronze -> silver)
# ---------------------------------------------------------------------------

RAW_CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), nullable=True),
        StructField("first_name", StringType(), nullable=True),
        StructField("last_name", StringType(), nullable=True),
        StructField("email", StringType(), nullable=True),
        StructField("region", StringType(), nullable=True),
        StructField("loyalty_tier", StringType(), nullable=True),
        StructField("marketing_opt_in", BooleanType(), nullable=True),
        StructField("created_at", StringType(), nullable=True),
        StructField("updated_at", StringType(), nullable=True),
        StructField("source_batch", StringType(), nullable=True),
    ]
)

BRONZE_CUSTOMERS_SCHEMA = StructType(
    [
        *RAW_CUSTOMERS_SCHEMA.fields,
        StructField("source", StringType(), nullable=False),
        StructField("ingested_at", TimestampType(), nullable=False),
        StructField("batch_id", StringType(), nullable=False),
    ]
)

SILVER_CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), nullable=False),
        StructField("first_name", StringType(), nullable=False),
        StructField("last_name", StringType(), nullable=False),
        StructField("email", StringType(), nullable=True),
        StructField("has_valid_email", BooleanType(), nullable=False),
        StructField("region", StringType(), nullable=False),
        StructField("loyalty_tier", StringType(), nullable=False),
        StructField("marketing_opt_in", BooleanType(), nullable=False),
        StructField("created_at", TimestampType(), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
        StructField("source_batch_id", StringType(), nullable=False),
        StructField("processed_at", TimestampType(), nullable=False),
    ]
)


# ---------------------------------------------------------------------------
# Events schemas (raw JSON -> bronze -> silver)
# ---------------------------------------------------------------------------

RAW_EVENTS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=True),
        StructField("session_id", StringType(), nullable=True),
        StructField("customer_id", StringType(), nullable=True),
        StructField("order_id", StringType(), nullable=True),
        StructField("event_type", StringType(), nullable=True),
        StructField("event_timestamp", StringType(), nullable=True),
        StructField("page_url", StringType(), nullable=True),
        StructField("device_type", StringType(), nullable=True),
    ]
)

BRONZE_EVENTS_SCHEMA = StructType(
    [
        *RAW_EVENTS_SCHEMA.fields,
        StructField("source", StringType(), nullable=False),
        StructField("ingested_at", TimestampType(), nullable=False),
        StructField("batch_id", StringType(), nullable=False),
    ]
)

SILVER_EVENTS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("session_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("order_id", StringType(), nullable=True),
        StructField("event_type", StringType(), nullable=False),
        StructField("event_timestamp", TimestampType(), nullable=False),
        StructField("event_date", DateType(), nullable=False),
        StructField("page_url", StringType(), nullable=False),
        StructField("device_type", StringType(), nullable=False),
        StructField("source_batch_id", StringType(), nullable=False),
        StructField("processed_at", TimestampType(), nullable=False),
    ]
)


# ---------------------------------------------------------------------------
# Gold customer features schema (ML & LLM-ready)
# ---------------------------------------------------------------------------

GOLD_CUSTOMER_FEATURES_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), nullable=False),
        StructField("region", StringType(), nullable=False),
        StructField("loyalty_tier", StringType(), nullable=False),
        StructField("marketing_opt_in", BooleanType(), nullable=False),
        StructField("has_valid_email", BooleanType(), nullable=False),
        StructField("order_count", LongType(), nullable=False),
        StructField("completed_order_count", LongType(), nullable=False),
        StructField("total_spend", DecimalType(14, 2), nullable=False),
        StructField("avg_order_value", DecimalType(12, 2), nullable=False),
        StructField("last_order_timestamp", TimestampType(), nullable=True),
        StructField("recency_days", IntegerType(), nullable=True),
        StructField("session_count", LongType(), nullable=False),
        StructField("event_count", LongType(), nullable=False),
        StructField("avg_session_length_seconds", DoubleType(), nullable=False),
        StructField("preferred_device", StringType(), nullable=True),
        StructField("feature_summary_text", StringType(), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
    ]
)
