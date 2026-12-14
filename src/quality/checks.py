"""Data quality checks for Bronze, Silver, and Gold tables."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.io import read_delta_table
from src.common.logging_utils import get_logger


logger = get_logger("ecom_pipeline.quality")


class DataQualityError(RuntimeError):
    """Raised when one or more data quality checks fail."""


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single data quality assertion."""

    name: str
    table: str
    passed: bool
    metric_value: str
    threshold: str
    details: str


def check_min_row_count(df: DataFrame, table_name: str, min_rows: int) -> CheckResult:
    """Verify that ``df`` contains at least ``min_rows`` records."""
    count = df.count()
    passed = count >= min_rows
    return CheckResult(
        name="min_row_count",
        table=table_name,
        passed=passed,
        metric_value=str(count),
        threshold=f">={min_rows}",
        details=f"row_count={count} (min={min_rows})",
    )


def check_null_threshold(
    df: DataFrame,
    table_name: str,
    column: str,
    max_null_ratio: float,
) -> CheckResult:
    """Verify the fraction of NULL values in ``column`` does not exceed ``max_null_ratio``."""
    agg = df.agg(
        F.count(F.lit(1)).alias("total"),
        F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias("nulls"),
    ).collect()[0]
    total = int(agg["total"] or 0)
    nulls = int(agg["nulls"] or 0)
    ratio = (nulls / total) if total > 0 else 1.0
    passed = total > 0 and ratio <= max_null_ratio
    return CheckResult(
        name=f"null_threshold:{column}",
        table=table_name,
        passed=passed,
        metric_value=f"{ratio:.4f}",
        threshold=f"<={max_null_ratio:.4f}",
        details=f"column={column} nulls={nulls}/{total} ({ratio:.4f})",
    )


def check_uniqueness(
    df: DataFrame,
    table_name: str,
    key_columns: Sequence[str],
) -> CheckResult:
    """Verify that ``key_columns`` contain no duplicate combinations."""
    total = df.count()
    distinct_count = df.select(*key_columns).distinct().count()
    duplicates = total - distinct_count
    passed = total > 0 and duplicates == 0
    key_label = ",".join(key_columns)
    return CheckResult(
        name=f"uniqueness:{key_label}",
        table=table_name,
        passed=passed,
        metric_value=str(duplicates),
        threshold="0 duplicates",
        details=f"keys=({key_label}) total={total} distinct={distinct_count} duplicates={duplicates}",
    )


def check_referential_integrity(
    child_df: DataFrame,
    parent_df: DataFrame,
    child_table: str,
    parent_table: str,
    join_cols: Sequence[str],
    filter_expr: str | None = None,
    max_orphan_ratio: float = 0.0,
) -> CheckResult:
    """Verify child keys exist in ``parent_df`` within ``max_orphan_ratio``."""
    scoped_child = child_df.filter(filter_expr) if filter_expr else child_df
    total = scoped_child.count()
    if total == 0:
        return CheckResult(
            name=f"referential_integrity:{child_table}->{parent_table}",
            table=child_table,
            passed=True,
            metric_value="0.0000",
            threshold=f"<={max_orphan_ratio:.4f}",
            details=f"no matching rows to check against {parent_table}",
        )

    parent_keys = parent_df.select(*join_cols).distinct()
    orphans = scoped_child.join(parent_keys, on=list(join_cols), how="left_anti").count()
    ratio = orphans / total
    passed = ratio <= max_orphan_ratio
    return CheckResult(
        name=f"referential_integrity:{child_table}->{parent_table}",
        table=child_table,
        passed=passed,
        metric_value=f"{ratio:.4f}",
        threshold=f"<={max_orphan_ratio:.4f}",
        details=f"orphans={orphans}/{total} against {parent_table} on ({','.join(join_cols)})",
    )


def check_freshness(
    df: DataFrame,
    table_name: str,
    timestamp_col: str,
    max_age_hours: float,
    reference_time: datetime | None = None,
) -> CheckResult:
    """Verify the latest ``timestamp_col`` in ``df`` is within ``max_age_hours``."""
    ref = reference_time or datetime.now(timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=timezone.utc)

    latest = df.agg(F.max(timestamp_col).alias("max_ts")).collect()[0]["max_ts"]
    if latest is None:
        return CheckResult(
            name=f"freshness:{timestamp_col}",
            table=table_name,
            passed=False,
            metric_value="None",
            threshold=f"<={max_age_hours}h",
            details=f"no non-null timestamps in {timestamp_col}",
        )

    if latest.tzinfo is None:
        latest = latest.astimezone(timezone.utc)
    age_hours = (ref - latest).total_seconds() / 3600.0
    passed = age_hours <= max_age_hours
    return CheckResult(
        name=f"freshness:{timestamp_col}",
        table=table_name,
        passed=passed,
        metric_value=f"{age_hours:.2f}h",
        threshold=f"<={max_age_hours}h",
        details=f"latest_{timestamp_col}={latest.isoformat()} age_hours={age_hours:.2f}",
    )


def enforce_checks(results: Sequence[CheckResult], stage: str) -> list[CheckResult]:
    """Log all check outcomes and raise ``DataQualityError`` if any check failed."""
    failures: list[CheckResult] = []
    for res in results:
        status = "PASS" if res.passed else "FAIL"
        log_fn = logger.info if res.passed else logger.error
        log_fn(
            "quality_check=%s stage=%s table=%s status=%s value=%s threshold=%s (%s)",
            res.name,
            stage,
            res.table,
            status,
            res.metric_value,
            res.threshold,
            res.details,
        )
        if not res.passed:
            failures.append(res)

    if failures:
        summary = "; ".join(f"{f.table}.{f.name}: {f.details}" for f in failures)
        raise DataQualityError(f"Data quality gate failed at stage '{stage}': {summary}")

    return list(results)


def validate_bronze_layer(
    spark: SparkSession,
    config: PipelineConfig,
    reference_time: datetime | None = None,
) -> list[CheckResult]:
    """Run row-count, null-threshold, key-uniqueness, and freshness checks on Bronze tables."""
    q = config.quality
    min_counts = q.get("min_row_counts", {})
    max_age_hours = float(q.get("max_freshness_hours", 24))

    bronze_orders = read_delta_table(spark, config.tables["bronze_orders"], write_mode=config.write_mode)
    bronze_customers = read_delta_table(spark, config.tables["bronze_customers"], write_mode=config.write_mode)
    bronze_events = read_delta_table(spark, config.tables["bronze_events"], write_mode=config.write_mode)

    results = [
        check_min_row_count(bronze_orders, "bronze_orders", int(min_counts.get("bronze_orders", 1))),
        check_min_row_count(bronze_customers, "bronze_customers", int(min_counts.get("bronze_customers", 1))),
        check_min_row_count(bronze_events, "bronze_events", int(min_counts.get("bronze_events", 1))),
        check_uniqueness(bronze_customers, "bronze_customers", ["customer_id", "batch_id"]),
        check_uniqueness(bronze_events, "bronze_events", ["event_id"]),
        check_null_threshold(bronze_customers, "bronze_customers", "email", float(q.get("max_null_email_ratio", 0.15))),
        check_freshness(bronze_orders, "bronze_orders", "ingested_at", max_age_hours, reference_time=reference_time),
        check_freshness(bronze_customers, "bronze_customers", "ingested_at", max_age_hours, reference_time=reference_time),
        check_freshness(bronze_events, "bronze_events", "ingested_at", max_age_hours, reference_time=reference_time),
    ]
    return enforce_checks(results, stage="bronze")


def validate_silver_layer(
    spark: SparkSession,
    config: PipelineConfig,
    reference_time: datetime | None = None,
) -> list[CheckResult]:
    """Run completeness, uniqueness, referential integrity, and freshness checks on Silver tables."""
    q = config.quality
    min_counts = q.get("min_row_counts", {})
    max_age_hours = float(q.get("max_freshness_hours", 24))

    silver_orders = read_delta_table(spark, config.tables["silver_orders"], write_mode=config.write_mode)
    silver_customers = read_delta_table(spark, config.tables["silver_customers"], write_mode=config.write_mode)
    silver_events = read_delta_table(spark, config.tables["silver_events"], write_mode=config.write_mode)

    results = [
        check_min_row_count(silver_orders, "silver_orders", int(min_counts.get("silver_orders", 1))),
        check_min_row_count(silver_customers, "silver_customers", int(min_counts.get("silver_customers", 1))),
        check_min_row_count(silver_events, "silver_events", int(min_counts.get("silver_events", 1))),
        check_uniqueness(silver_orders, "silver_orders", ["order_id"]),
        check_uniqueness(silver_customers, "silver_customers", ["customer_id"]),
        check_uniqueness(silver_events, "silver_events", ["event_id"]),
        check_null_threshold(silver_orders, "silver_orders", "total_amount", 0.0),
        check_null_threshold(silver_customers, "silver_customers", "email", float(q.get("max_null_email_ratio", 0.15))),
        check_referential_integrity(
            silver_orders, silver_customers, "silver_orders", "silver_customers", ["customer_id"], max_orphan_ratio=0.0
        ),
        check_referential_integrity(
            silver_events, silver_customers, "silver_events", "silver_customers", ["customer_id"], max_orphan_ratio=0.0
        ),
        check_referential_integrity(
            silver_events,
            silver_orders,
            "silver_events",
            "silver_orders",
            ["order_id"],
            filter_expr="order_id IS NOT NULL",
            max_orphan_ratio=0.0,
        ),
        check_freshness(silver_orders, "silver_orders", "processed_at", max_age_hours, reference_time=reference_time),
        check_freshness(silver_customers, "silver_customers", "processed_at", max_age_hours, reference_time=reference_time),
        check_freshness(silver_events, "silver_events", "processed_at", max_age_hours, reference_time=reference_time),
    ]
    return enforce_checks(results, stage="silver")


def validate_gold_layer(
    spark: SparkSession,
    config: PipelineConfig,
    reference_time: datetime | None = None,
) -> list[CheckResult]:
    """Run row-count, primary-key uniqueness, null-threshold, and freshness checks on Gold tables."""
    q = config.quality
    min_counts = q.get("min_row_counts", {})
    max_age_hours = float(q.get("max_freshness_hours", 24))

    gold_sales = read_delta_table(spark, config.tables["gold_daily_sales"], write_mode=config.write_mode)
    gold_features = read_delta_table(spark, config.tables["gold_customer_features"], write_mode=config.write_mode)

    results = [
        check_min_row_count(gold_sales, "gold_daily_sales", int(min_counts.get("gold_daily_sales", 1))),
        check_min_row_count(gold_features, "gold_customer_features", int(min_counts.get("gold_customer_features", 1))),
        check_uniqueness(gold_sales, "gold_daily_sales", ["order_date", "region"]),
        check_uniqueness(gold_features, "gold_customer_features", ["customer_id"]),
        check_null_threshold(gold_sales, "gold_daily_sales", "net_revenue", 0.0),
        check_null_threshold(gold_features, "gold_customer_features", "feature_summary_text", 0.0),
        check_freshness(gold_sales, "gold_daily_sales", "updated_at", max_age_hours, reference_time=reference_time),
        check_freshness(gold_features, "gold_customer_features", "updated_at", max_age_hours, reference_time=reference_time),
    ]
    return enforce_checks(results, stage="gold")
