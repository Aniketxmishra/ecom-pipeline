"""Shared pytest fixtures for local Spark and Delta Lake tests."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.common.spark import get_spark_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Create a session-scoped Delta-enabled local SparkSession for unit tests."""
    warehouse_dir: Path = tmp_path_factory.mktemp("spark_warehouse")
    session = get_spark_session(app_name="ecom-pipeline-tests", warehouse_dir=warehouse_dir)
    yield session
    session.stop()
