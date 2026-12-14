"""Bronze ingestion for raw orders CSV exports."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.logging_utils import get_logger
from src.common.schemas import BRONZE_ORDERS_SCHEMA, RAW_ORDERS_SCHEMA
from src.ingest.common import ingest_file_source_to_bronze
from src.transform.common import project_to_schema


logger = get_logger("ecom_pipeline.ingest.orders")


def add_orders_bronze_metadata(
    raw_df: DataFrame,
    source_name: str,
    batch_id: str,
    ingested_at: datetime | None = None,
) -> DataFrame:
    """Pure transformation adding bronze ingestion metadata while keeping raw columns."""
    ts = ingested_at or datetime.now(timezone.utc)
    enriched = (
        raw_df.withColumn("source", F.lit(source_name))
        .withColumn("ingested_at", F.lit(ts).cast("timestamp"))
        .withColumn("batch_id", F.lit(batch_id))
    )
    return project_to_schema(enriched, BRONZE_ORDERS_SCHEMA)


def ingest_orders_bronze(
    spark: SparkSession,
    config: PipelineConfig,
    batch_id: str = "manual_001",
    ingested_at: datetime | None = None,
) -> int:
    """Load raw orders CSV files into ``bronze_orders`` using Auto Loader or local batch read."""
    return ingest_file_source_to_bronze(
        spark=spark,
        config=config,
        source_cfg=config.sources["orders"],
        table_cfg=config.tables["bronze_orders"],
        raw_schema=RAW_ORDERS_SCHEMA,
        enrich_fn=lambda df: add_orders_bronze_metadata(
            df, source_name="orders_csv", batch_id=batch_id, ingested_at=ingested_at
        ),
        logger=logger,
        batch_id=batch_id,
        reader_options={"header": "true", "nullValue": r"\N"},
        merge_keys=None,
    )
