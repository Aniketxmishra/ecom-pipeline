"""Shared pure DataFrame helpers for Silver and Gold transformations."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


TIMESTAMP_PATTERNS = (
    "yyyy-MM-dd'T'HH:mm:ss'Z'",
    "yyyy-MM-dd'T'HH:mm:ssXXX",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy/MM/dd HH:mm:ss",
    "MM/dd/yyyy HH:mm:ss",
)


def clean_nullable_string(col_name: str) -> Column:
    """Normalize MySQL ``\\N`` markers and blank strings to SQL NULL."""
    trimmed = F.trim(F.col(col_name))
    return F.when(
        F.col(col_name).isNull() | (trimmed == "") | (trimmed == r"\N"),
        F.lit(None).cast("string"),
    ).otherwise(trimmed)


def parse_mixed_timestamp(col_name: str) -> Column:
    """Parse heterogeneous timestamp string formats into a UTC TimestampType column."""
    cleaned = clean_nullable_string(col_name)
    candidates = [F.to_timestamp(cleaned, fmt) for fmt in TIMESTAMP_PATTERNS]
    return F.coalesce(*candidates)


def project_to_schema(df: DataFrame, schema: StructType) -> DataFrame:
    """Select and explicitly cast columns to match the target ``StructType`` order and types."""
    return df.select([F.col(field.name).cast(field.dataType).alias(field.name) for field in schema.fields])
