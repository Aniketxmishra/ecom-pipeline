"""Unit tests for customers, events, gold_customer_features, and data quality gates."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from src.common.schemas import (
    GOLD_CUSTOMER_FEATURES_SCHEMA,
    RAW_CUSTOMERS_SCHEMA,
    RAW_EVENTS_SCHEMA,
    RAW_ORDERS_SCHEMA,
    SILVER_CUSTOMERS_SCHEMA,
    SILVER_EVENTS_SCHEMA,
)
from src.ingest.bronze_customers import add_customers_bronze_metadata
from src.ingest.bronze_events import add_events_bronze_metadata
from src.ingest.bronze_orders import add_orders_bronze_metadata
from src.quality.checks import (
    DataQualityError,
    check_freshness,
    check_min_row_count,
    check_null_threshold,
    check_referential_integrity,
    check_uniqueness,
    enforce_checks,
)
from src.transform.gold_customer_features import transform_gold_customer_features
from src.transform.silver_customers import transform_customers_silver
from src.transform.silver_events import transform_events_silver
from src.transform.silver_orders import transform_orders_silver


def _schema_signature(schema: object) -> list[tuple[str, object]]:
    return [(f.name, f.dataType) for f in schema.fields]


def test_customers_silver_resolves_latest_attributes_and_null_email(spark: SparkSession) -> None:
    ts = datetime(2026, 11, 20, 0, 0, 0, tzinfo=timezone.utc)
    raw_df = spark.createDataFrame(
        [
            (
                "CUST-0001",
                "Maya",
                "Patel",
                None,
                "na",
                "bronze",
                True,
                "2026-01-10T10:00:00Z",
                "2026-11-01 09:00:00",
                "customers_batch_001",
            ),
            (
                "CUST-0001",
                "Maya",
                "Patel",
                "MAYA.PATEL@EXAMPLE.COM",
                "emea",
                "silver",
                False,
                "2026-01-10T10:00:00Z",
                "2026/11/15 14:30:00",
                "customers_batch_002",
            ),
            (
                "CUST-0002",
                "Liam",
                "Chen",
                None,
                "apac",
                "gold",
                True,
                "2026-02-01 08:00:00",
                "2026-11-01T08:00:00+00:00",
                "customers_batch_001",
            ),
        ],
        schema=RAW_CUSTOMERS_SCHEMA,
    )
    bronze_df = add_customers_bronze_metadata(raw_df, "customers_json", "b1", ingested_at=ts)
    silver_df = transform_customers_silver(bronze_df, processed_at=ts)

    assert _schema_signature(silver_df.schema) == _schema_signature(SILVER_CUSTOMERS_SCHEMA)
    rows = {r["customer_id"]: r for r in silver_df.collect()}
    assert len(rows) == 2
    assert rows["CUST-0001"]["region"] == "EMEA"
    assert rows["CUST-0001"]["loyalty_tier"] == "silver"
    assert rows["CUST-0001"]["email"] == "maya.patel@example.com"
    assert rows["CUST-0001"]["has_valid_email"] is True
    assert rows["CUST-0001"]["marketing_opt_in"] is False
    assert rows["CUST-0002"]["email"] is None
    assert rows["CUST-0002"]["has_valid_email"] is False


def test_orders_silver_enriches_missing_region_from_customers(spark: SparkSession) -> None:
    ts = datetime(2026, 11, 20, 0, 0, 0, tzinfo=timezone.utc)
    cust_raw = spark.createDataFrame(
        [
            (
                "CUST-0001",
                "Maya",
                "Patel",
                "maya@example.com",
                "apac",
                "gold",
                True,
                "2026-01-10T10:00:00Z",
                "2026-11-01 09:00:00",
                "customers_batch_001",
            )
        ],
        schema=RAW_CUSTOMERS_SCHEMA,
    )
    silver_cust = transform_customers_silver(
        add_customers_bronze_metadata(cust_raw, "customers_json", "b1", ts), processed_at=ts
    )

    ord_raw = spark.createDataFrame(
        [
            (
                "ORD-1",
                "CUST-0001",
                "2026-11-05 10:00:00",
                "completed",
                r"\N",
                "100.00",
                "0.00",
                "100.00",
                "USD",
                "card",
                "2026-11-05 10:01:00",
            )
        ],
        schema=RAW_ORDERS_SCHEMA,
    )
    silver_ord = transform_orders_silver(
        add_orders_bronze_metadata(ord_raw, "orders_csv", "b1", ts),
        silver_customers_df=silver_cust,
        processed_at=ts,
    )
    assert silver_ord.collect()[0]["region"] == "APAC"


def test_events_silver_filters_orphans_and_deduplicates(spark: SparkSession) -> None:
    ts = datetime(2026, 11, 20, 0, 0, 0, tzinfo=timezone.utc)
    silver_cust = transform_customers_silver(
        add_customers_bronze_metadata(
            spark.createDataFrame(
                [("CUST-1", "A", "B", "a@b.com", "NA", "bronze", True, "2026-11-01 00:00:00", "2026-11-01 00:00:00", "b1")],
                schema=RAW_CUSTOMERS_SCHEMA,
            ),
            "customers_json",
            "b1",
            ts,
        ),
        processed_at=ts,
    )
    silver_ord = transform_orders_silver(
        add_orders_bronze_metadata(
            spark.createDataFrame(
                [("ORD-1", "CUST-1", "2026-11-02 10:00:00", "completed", "NA", "50.00", "0.00", "50.00", "USD", "card", "2026-11-02 10:01:00")],
                schema=RAW_ORDERS_SCHEMA,
            ),
            "orders_csv",
            "b1",
            ts,
        ),
        processed_at=ts,
    )

    raw_events = spark.createDataFrame(
        [
            # Valid browse event (order_id is None)
            ("EVT-1", "SES-1", "CUST-1", None, "page_view", "2026-11-02T09:55:00Z", "/", "mobile"),
            # Duplicate EVT-1
            ("EVT-1", "SES-1", "CUST-1", None, "page_view", "2026-11-02 09:55:00", "/", "mobile"),
            # Valid purchase event
            ("EVT-2", "SES-1", "CUST-1", "ORD-1", "purchase", "2026/11/02 10:00:00", "/checkout", "mobile"),
            # Orphan customer
            ("EVT-3", "SES-2", "CUST-9999", None, "product_view", "2026-11-02 11:00:00", "/p", "desktop"),
            # Orphan order
            ("EVT-4", "SES-3", "CUST-1", "ORD-99999", "purchase", "2026-11-02 12:00:00", "/checkout", "desktop"),
        ],
        schema=RAW_EVENTS_SCHEMA,
    )
    bronze_events = add_events_bronze_metadata(raw_events, "events_json", "b1", ts)
    silver_events = transform_events_silver(bronze_events, silver_cust, silver_ord, processed_at=ts)

    assert _schema_signature(silver_events.schema) == _schema_signature(SILVER_EVENTS_SCHEMA)
    ids = sorted(r["event_id"] for r in silver_events.collect())
    assert ids == ["EVT-1", "EVT-2"]


def test_gold_customer_features_computes_spend_recency_and_session_length(spark: SparkSession) -> None:
    as_of = datetime(2026, 11, 12, 0, 0, 0, tzinfo=timezone.utc)
    silver_cust = transform_customers_silver(
        add_customers_bronze_metadata(
            spark.createDataFrame(
                [("CUST-1", "A", "B", "a@b.com", "NA", "gold", True, "2026-11-01 00:00:00", "2026-11-01 00:00:00", "b1")],
                schema=RAW_CUSTOMERS_SCHEMA,
            ),
            "customers_json",
            "b1",
            as_of,
        ),
        processed_at=as_of,
    )
    silver_ord = transform_orders_silver(
        add_orders_bronze_metadata(
            spark.createDataFrame(
                [
                    ("ORD-1", "CUST-1", "2026-11-02 10:00:00", "completed", "NA", "100.00", "0.00", "100.00", "USD", "card", "2026-11-02 10:01:00"),
                    ("ORD-2", "CUST-1", "2026-11-10 10:00:00", "completed", "NA", "200.00", "0.00", "200.00", "USD", "card", "2026-11-10 10:01:00"),
                    ("ORD-3", "CUST-1", "2026-11-10 11:00:00", "cancelled", "NA", "50.00", "0.00", "50.00", "USD", "card", "2026-11-10 11:01:00"),
                ],
                schema=RAW_ORDERS_SCHEMA,
            ),
            "orders_csv",
            "b1",
            as_of,
        ),
        processed_at=as_of,
    )
    silver_events = transform_events_silver(
        add_events_bronze_metadata(
            spark.createDataFrame(
                [
                    # SES-1: 120 seconds
                    ("EVT-1", "SES-1", "CUST-1", None, "page_view", "2026-11-02 09:58:00", "/", "desktop"),
                    ("EVT-2", "SES-1", "CUST-1", "ORD-1", "purchase", "2026-11-02 10:00:00", "/checkout", "desktop"),
                    # SES-2: 60 seconds
                    ("EVT-3", "SES-2", "CUST-1", None, "page_view", "2026-11-10 09:59:00", "/", "mobile"),
                    ("EVT-4", "SES-2", "CUST-1", "ORD-2", "purchase", "2026-11-10 10:00:00", "/checkout", "mobile"),
                    ("EVT-5", "SES-2", "CUST-1", None, "product_view", "2026-11-10 09:59:30", "/p", "mobile"),
                ],
                schema=RAW_EVENTS_SCHEMA,
            ),
            "events_json",
            "b1",
            as_of,
        ),
        silver_cust,
        silver_ord,
        processed_at=as_of,
    )

    gold_df = transform_gold_customer_features(silver_cust, silver_ord, silver_events, as_of_timestamp=as_of)
    assert _schema_signature(gold_df.schema) == _schema_signature(GOLD_CUSTOMER_FEATURES_SCHEMA)

    row = gold_df.collect()[0]
    assert row["order_count"] == 3
    assert row["completed_order_count"] == 2
    assert row["total_spend"] == Decimal("300.00")
    assert row["avg_order_value"] == Decimal("150.00")
    assert row["recency_days"] == 2
    assert row["session_count"] == 2
    assert row["event_count"] == 5
    assert row["avg_session_length_seconds"] == pytest.approx(90.0)
    assert row["preferred_device"] == "mobile"
    assert "CUST-1" in row["feature_summary_text"]


def test_data_quality_checks_pass_and_raise_on_failure(spark: SparkSession) -> None:
    now = datetime(2026, 11, 20, 12, 0, 0, tzinfo=timezone.utc)
    stale = now - timedelta(hours=48)

    parent_df = spark.createDataFrame([("CUST-1",)], ["customer_id"])
    child_df = spark.createDataFrame(
        [
            ("ORD-1", "CUST-1", "a@b.com", now),
            ("ORD-1", "CUST-999", None, stale),
        ],
        ["order_id", "customer_id", "email", "updated_at"],
    )

    assert check_min_row_count(child_df, "orders", 2).passed is True
    assert check_min_row_count(child_df, "orders", 5).passed is False
    assert check_null_threshold(child_df, "orders", "email", 0.50).passed is True
    assert check_null_threshold(child_df, "orders", "email", 0.10).passed is False
    assert check_uniqueness(child_df, "orders", ["order_id"]).passed is False
    assert check_uniqueness(parent_df, "customers", ["customer_id"]).passed is True
    assert check_referential_integrity(child_df, parent_df, "orders", "customers", ["customer_id"]).passed is False
    assert check_freshness(child_df, "orders", "updated_at", 24, reference_time=now).passed is True
    assert (
        check_freshness(
            child_df.filter("order_id = 'ORD-1' AND customer_id = 'CUST-999'"),
            "orders",
            "updated_at",
            24,
            reference_time=now,
        ).passed
        is False
    )

    with pytest.raises(DataQualityError):
        enforce_checks([check_uniqueness(child_df, "orders", ["order_id"])], stage="silver")
