"""Bronze ingestion for raw customer JSON batches."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.logging_utils import get_logger
from src.common.schemas import BRONZE_CUSTOMERS_SCHEMA, RAW_CUSTOMERS_SCHEMA
from src.ingest.common import ingest_file_source_to_bronze
from src.transform.common import project_to_schema


logger = get_logger("ecom_pipeline.ingest.customers")


def add_customers_bronze_metadata(
    raw_df: DataFrame,
    source_name: str,
    batch_id: str,
    ingested_at: datetime | None = None,
) -> DataFrame:
    """Pure transformation adding bronze metadata while preserving raw customer batch records."""
    ts = ingested_at or datetime.now(timezone.utc)
    resolved_batch = F.coalesce(F.nullif(F.trim(F.col("source_batch")), F.lit("")), F.lit(batch_id))
    enriched = (
        raw_df.withColumn("source", F.lit(source_name))
        .withColumn("ingested_at", F.lit(ts).cast("timestamp"))
        .withColumn("batch_id", resolved_batch)
    )
    return project_to_schema(enriched, BRONZE_CUSTOMERS_SCHEMA)


def ingest_customers_bronze(
    spark: SparkSession,
    config: PipelineConfig,
    batch_id: str = "customers_batch_001",
    ingested_at: datetime | None = None,
) -> int:
    """Load raw customer JSON files into ``bronze_customers``."""
    return ingest_file_source_to_bronze(
        spark=spark,
        config=config,
        source_cfg=config.sources["customers"],
        table_cfg=config.tables["bronze_customers"],
        raw_schema=RAW_CUSTOMERS_SCHEMA,
        enrich_fn=lambda df: add_customers_bronze_metadata(
            df, source_name="customers_json", batch_id=batch_id, ingested_at=ingested_at
        ),
        logger=logger,
        batch_id=batch_id,
        merge_keys=["customer_id", "batch_id"],
    )
