"""Shared Auto Loader and local batch ingestion helpers for Bronze tables."""

from __future__ import annotations

import logging
from typing import Callable, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from src.common.config import PipelineConfig, SourceConfig, TableConfig
from src.common.io import merge_delta_table, write_bronze_batch
from src.common.logging_utils import log_stage_counts


def ingest_file_source_to_bronze(
    spark: SparkSession,
    config: PipelineConfig,
    source_cfg: SourceConfig,
    table_cfg: TableConfig,
    raw_schema: StructType,
    enrich_fn: Callable[[DataFrame], DataFrame],
    logger: logging.Logger,
    batch_id: str,
    reader_options: dict[str, str] | None = None,
    merge_keys: Sequence[str] | None = None,
) -> int:
    """Ingest a file source into a Bronze Delta table via Auto Loader or local batch read.

    When ``merge_keys`` is provided, local batch writes use idempotent Delta ``MERGE``.
    Otherwise, writes use Delta ``replaceWhere`` scoped to ``batch_id``.
    """
    options = dict(reader_options or {})

    if config.use_autoloader:
        stream_reader = spark.readStream.format("cloudFiles").option("cloudFiles.format", source_cfg.format)
        for key, val in options.items():
            stream_reader = stream_reader.option(key, val)
        raw_stream = stream_reader.schema(raw_schema).load(source_cfg.path)
        bronze_stream = enrich_fn(raw_stream)

        writer = (
            bronze_stream.writeStream.format("delta")
            .option("checkpointLocation", source_cfg.checkpoint)
            .trigger(availableNow=True)
        )
        query = writer.toTable(table_cfg.name) if config.write_mode == "unity_catalog" else writer.start(table_cfg.path)
        query.awaitTermination()
        progress = query.lastProgress or {}
        rows_out = int(progress.get("numInputRows", 0))
        log_stage_counts(logger, "bronze_ingest", table_cfg.name, rows_out, rows_out)
        return rows_out

    batch_reader = spark.read.format(source_cfg.format)
    for key, val in options.items():
        batch_reader = batch_reader.option(key, val)
    raw_df = batch_reader.schema(raw_schema).load(source_cfg.path)

    rows_in = raw_df.count()
    bronze_df = enrich_fn(raw_df)
    rows_out = bronze_df.count()

    if merge_keys:
        merge_delta_table(spark, bronze_df, table_cfg, key_columns=merge_keys, write_mode=config.write_mode)
    else:
        write_bronze_batch(spark, bronze_df, table_cfg, batch_id=batch_id, write_mode=config.write_mode)

    log_stage_counts(logger, "bronze_ingest", table_cfg.name, rows_in, rows_out)
    return rows_out
