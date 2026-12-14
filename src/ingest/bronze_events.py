"""Bronze ingestion for raw clickstream events JSON logs."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.logging_utils import get_logger
from src.common.schemas import BRONZE_EVENTS_SCHEMA, RAW_EVENTS_SCHEMA
from src.ingest.common import ingest_file_source_to_bronze
from src.transform.common import project_to_schema


logger = get_logger("ecom_pipeline.ingest.events")


def add_events_bronze_metadata(
    raw_df: DataFrame,
    source_name: str,
    batch_id: str,
    ingested_at: datetime | None = None,
) -> DataFrame:
    """Pure transformation adding bronze metadata to raw clickstream event logs."""
    ts = ingested_at or datetime.now(timezone.utc)
    enriched = (
        raw_df.withColumn("source", F.lit(source_name))
        .withColumn("ingested_at", F.lit(ts).cast("timestamp"))
        .withColumn("batch_id", F.lit(batch_id))
    )
    return project_to_schema(enriched, BRONZE_EVENTS_SCHEMA)


def ingest_events_bronze(
    spark: SparkSession,
    config: PipelineConfig,
    batch_id: str = "events_batch_001",
    ingested_at: datetime | None = None,
) -> int:
    """Load raw clickstream JSON files into ``bronze_events``."""
    return ingest_file_source_to_bronze(
        spark=spark,
        config=config,
        source_cfg=config.sources["events"],
        table_cfg=config.tables["bronze_events"],
        raw_schema=RAW_EVENTS_SCHEMA,
        enrich_fn=lambda df: add_events_bronze_metadata(
            df, source_name="events_json", batch_id=batch_id, ingested_at=ingested_at
        ),
        logger=logger,
        batch_id=batch_id,
        merge_keys=["event_id"],
    )
