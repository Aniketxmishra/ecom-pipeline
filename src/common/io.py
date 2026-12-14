"""Shared Delta Lake read/write and idempotent MERGE utilities."""

from __future__ import annotations

from pathlib import Path
from typing import Sequence

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from src.common.config import TableConfig


def _ensure_parent_dir(table_path: str) -> None:
    if not table_path.startswith(("dbfs:/", "s3://", "abfss://", "gs://", "/Volumes/")):
        Path(table_path).parent.mkdir(parents=True, exist_ok=True)


def table_exists(spark: SparkSession, table: TableConfig, write_mode: str = "local_delta") -> bool:
    """Check whether a Delta table exists either in Unity Catalog or at a local path."""
    if write_mode == "unity_catalog":
        return spark.catalog.tableExists(table.name)
    return DeltaTable.isDeltaTable(spark, table.path)


def read_delta_table(spark: SparkSession, table: TableConfig, write_mode: str = "local_delta") -> DataFrame:
    """Read a Delta table from Unity Catalog or local filesystem path."""
    if write_mode == "unity_catalog":
        return spark.read.table(table.name)
    return spark.read.format("delta").load(table.path)


def write_bronze_batch(
    spark: SparkSession,
    df: DataFrame,
    table: TableConfig,
    batch_id: str,
    write_mode: str = "local_delta",
) -> None:
    """Idempotently write a bronze batch using Delta ``replaceWhere`` on ``batch_id``."""
    _ensure_parent_dir(table.path)
    writer = (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"batch_id = '{batch_id}'")
    )
    if write_mode == "unity_catalog":
        writer.saveAsTable(table.name)
    else:
        writer.save(table.path)


def merge_delta_table(
    spark: SparkSession,
    df: DataFrame,
    table: TableConfig,
    key_columns: Sequence[str],
    write_mode: str = "local_delta",
    delete_unmatched: bool = False,
) -> None:
    """Idempotently upsert ``df`` into a Delta table using ``MERGE`` on ``key_columns``."""
    _ensure_parent_dir(table.path)

    if not table_exists(spark, table, write_mode=write_mode):
        writer = df.write.format("delta").mode("overwrite")
        if write_mode == "unity_catalog":
            writer.saveAsTable(table.name)
        else:
            writer.save(table.path)
        return

    delta_tbl = (
        DeltaTable.forName(spark, table.name)
        if write_mode == "unity_catalog"
        else DeltaTable.forPath(spark, table.path)
    )
    join_cond = " AND ".join(f"target.{col} = source.{col}" for col in key_columns)
    merge_builder = (
        delta_tbl.alias("target")
        .merge(df.alias("source"), join_cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
    )
    if delete_unmatched:
        merge_builder = merge_builder.whenNotMatchedBySourceDelete()
    merge_builder.execute()
