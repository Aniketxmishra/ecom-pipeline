"""Unit and integration tests for the orders bronze -> silver -> gold pipeline."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from pyspark.sql import Row, SparkSession

from src.common.config import PipelineConfig, SourceConfig, TableConfig
from src.common.io import read_delta_table
from src.common.schemas import (
    BRONZE_ORDERS_SCHEMA,
    GOLD_DAILY_SALES_SCHEMA,
    RAW_ORDERS_SCHEMA,
    SILVER_ORDERS_SCHEMA,
)
from src.ingest.bronze_orders import add_orders_bronze_metadata, ingest_orders_bronze
from src.transform.gold_daily_sales import run_gold_daily_sales, transform_gold_daily_sales
from src.transform.silver_orders import run_orders_silver, transform_orders_silver


def _schema_signature(schema: object) -> list[tuple[str, object]]:
    return [(f.name, f.dataType) for f in schema.fields]


def _make_raw_orders_df(spark: SparkSession, rows: list[tuple]) -> object:
    return spark.createDataFrame(rows, schema=RAW_ORDERS_SCHEMA)


def test_add_orders_bronze_metadata_preserves_raw_and_schema(spark: SparkSession) -> None:
    raw_df = _make_raw_orders_df(
        spark,
        [
            (
                "ORD-00001",
                "CUST-0001",
                "2026-11-05 10:00:00",
                "completed",
                "NA",
                "100.00",
                r"\N",
                "100.00",
                "USD",
                "card",
                "2026-11-05T10:05:00Z",
            )
        ],
    )
    ingested_ts = datetime(2026, 11, 6, 0, 0, 0, tzinfo=timezone.utc)
    bronze_df = add_orders_bronze_metadata(
        raw_df,
        source_name="orders_csv",
        batch_id="batch_test_1",
        ingested_at=ingested_ts,
    )

    assert bronze_df.schema.names == BRONZE_ORDERS_SCHEMA.names
    row = bronze_df.collect()[0]
    assert row["order_id"] == "ORD-00001"
    assert row["discount_amount"] == r"\N"
    assert row["source"] == "orders_csv"
    assert row["batch_id"] == "batch_test_1"


def test_transform_orders_silver_deduplicates_and_parses_mixed_timestamps(spark: SparkSession) -> None:
    ingested_ts = datetime(2026, 11, 6, 0, 0, 0, tzinfo=timezone.utc)
    raw_df = _make_raw_orders_df(
        spark,
        [
            # Older pending version
            (
                "ORD-00010",
                "CUST-0010",
                "2026-11-05 10:00:00",
                "pending",
                "NA",
                "120.00",
                "20.00",
                "100.00",
                "USD",
                "card",
                "2026-11-05 10:05:00",
            ),
            # Newer completed version with US slash timestamp
            (
                "ORD-00010",
                "CUST-0010",
                "2026-11-05T10:00:00Z",
                "completed",
                "NA",
                "120.00",
                "20.00",
                "100.00",
                "USD",
                "card",
                "11/05/2026 12:30:00",
            ),
        ],
    )
    bronze_df = add_orders_bronze_metadata(raw_df, "orders_csv", "b1", ingested_ts)
    silver_df = transform_orders_silver(bronze_df, processed_at=ingested_ts)

    assert _schema_signature(silver_df.schema) == _schema_signature(SILVER_ORDERS_SCHEMA)
    rows = silver_df.collect()
    assert len(rows) == 1
    assert rows[0]["order_status"] == "completed"
    assert rows[0]["order_date"] == date(2026, 11, 5)
    assert rows[0]["total_amount"] == Decimal("100.00")


def test_transform_orders_silver_handles_mysql_nulls_and_computes_total(spark: SparkSession) -> None:
    ingested_ts = datetime(2026, 11, 6, 0, 0, 0, tzinfo=timezone.utc)
    raw_df = _make_raw_orders_df(
        spark,
        [
            (
                "ORD-00020",
                "CUST-0020",
                "2026/11/07 08:15:00",
                "COMPLETED",
                r"\N",
                "80.00",
                r"\N",
                r"\N",
                "usd",
                "PAYPAL",
                "2026-11-07T08:20:00+00:00",
            )
        ],
    )
    bronze_df = add_orders_bronze_metadata(raw_df, "orders_csv", "b1", ingested_ts)
    silver_df = transform_orders_silver(bronze_df, processed_at=ingested_ts)

    row = silver_df.collect()[0]
    assert row["region"] == "UNKNOWN"
    assert row["order_status"] == "completed"
    assert row["currency"] == "USD"
    assert row["payment_method"] == "paypal"
    assert row["discount_amount"] == Decimal("0.00")
    assert row["total_amount"] == Decimal("80.00")


def test_transform_gold_daily_sales_aggregates_by_date_and_region(spark: SparkSession) -> None:
    ts = datetime(2026, 11, 8, 12, 0, 0, tzinfo=timezone.utc)
    silver_rows = [
        Row(
            order_id="ORD-1",
            customer_id="CUST-1",
            order_timestamp=ts,
            order_date=date(2026, 11, 8),
            order_status="completed",
            region="NA",
            subtotal_amount=Decimal("100.00"),
            discount_amount=Decimal("10.00"),
            total_amount=Decimal("90.00"),
            currency="USD",
            payment_method="card",
            updated_at=ts,
            source_batch_id="b1",
            processed_at=ts,
        ),
        Row(
            order_id="ORD-2",
            customer_id="CUST-2",
            order_timestamp=ts,
            order_date=date(2026, 11, 8),
            order_status="completed",
            region="NA",
            subtotal_amount=Decimal("200.00"),
            discount_amount=Decimal("0.00"),
            total_amount=Decimal("200.00"),
            currency="USD",
            payment_method="paypal",
            updated_at=ts,
            source_batch_id="b1",
            processed_at=ts,
        ),
        Row(
            order_id="ORD-3",
            customer_id="CUST-1",
            order_timestamp=ts,
            order_date=date(2026, 11, 8),
            order_status="cancelled",
            region="NA",
            subtotal_amount=Decimal("50.00"),
            discount_amount=Decimal("0.00"),
            total_amount=Decimal("50.00"),
            currency="USD",
            payment_method="card",
            updated_at=ts,
            source_batch_id="b1",
            processed_at=ts,
        ),
    ]
    silver_df = spark.createDataFrame(silver_rows, schema=SILVER_ORDERS_SCHEMA)
    gold_df = transform_gold_daily_sales(silver_df, updated_at=ts)

    assert _schema_signature(gold_df.schema) == _schema_signature(GOLD_DAILY_SALES_SCHEMA)
    rows = gold_df.collect()
    assert len(rows) == 1
    row = rows[0]
    assert row["order_date"] == date(2026, 11, 8)
    assert row["region"] == "NA"
    assert row["order_count"] == 3
    assert row["completed_order_count"] == 2
    assert row["cancelled_or_refunded_count"] == 1
    assert row["unique_customers"] == 2
    assert row["gross_revenue"] == Decimal("300.00")
    assert row["total_discount"] == Decimal("10.00")
    assert row["net_revenue"] == Decimal("290.00")
    assert row["avg_order_value"] == Decimal("145.00")


def test_orders_pipeline_end_to_end_and_idempotent_rerun(spark: SparkSession, tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw" / "orders"
    raw_dir.mkdir(parents=True)
    csv_file = raw_dir / "orders.csv"
    csv_file.write_text(
        "order_id,customer_id,order_timestamp,order_status,region,subtotal_amount,discount_amount,total_amount,currency,payment_method,updated_at\n"
        "ORD-1,CUST-1,2026-11-01 10:00:00,completed,NA,100.00,\\N,100.00,USD,card,2026-11-01 10:05:00\n"
        "ORD-1,CUST-1,2026-11-01 10:00:00,completed,NA,100.00,\\N,100.00,USD,card,2026-11-01 10:05:00\n"
        "ORD-2,CUST-2,2026-11-01T11:00:00Z,completed,EMEA,50.00,5.00,45.00,USD,paypal,2026-11-01T11:10:00Z\n",
        encoding="utf-8",
    )

    cfg = PipelineConfig(
        env="dev",
        use_autoloader=False,
        write_mode="local_delta",
        secret_scope="",
        secret_keys={},
        sources={
            "orders": SourceConfig(
                path=str(raw_dir),
                format="csv",
                checkpoint=str(tmp_path / "checkpoints" / "orders"),
            )
        },
        tables={
            "bronze_orders": TableConfig("bronze_orders", str(tmp_path / "delta" / "bronze_orders")),
            "silver_orders": TableConfig("silver_orders", str(tmp_path / "delta" / "silver_orders")),
            "gold_daily_sales": TableConfig("gold_daily_sales", str(tmp_path / "delta" / "gold_daily_sales")),
        },
        quality={},
        project_root=tmp_path,
    )

    # Run twice to verify idempotency across bronze (replaceWhere) and silver/gold (MERGE)
    for _ in range(2):
        ingest_orders_bronze(spark, cfg, batch_id="b_001")
        run_orders_silver(spark, cfg)
        run_gold_daily_sales(spark, cfg)

    assert read_delta_table(spark, cfg.tables["bronze_orders"]).count() == 3
    assert read_delta_table(spark, cfg.tables["silver_orders"]).count() == 2
    assert read_delta_table(spark, cfg.tables["gold_daily_sales"]).count() == 2
