"""SparkSession builder configured for Delta Lake locally and on Databricks."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark_session(
    app_name: str = "ecom-pipeline",
    warehouse_dir: Path | str | None = None,
) -> SparkSession:
    """Return an active Databricks SparkSession or create a local Delta-enabled session."""
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        active = SparkSession.getActiveSession()
        if active is not None:
            return active
        return SparkSession.builder.appName(app_name).getOrCreate()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    project_root = Path(__file__).resolve().parents[2]
    ivy_dir = project_root / ".ivy2"
    ivy_dir.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.jars.ivy", str(ivy_dir))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
    )
    if warehouse_dir is not None:
        builder = builder.config("spark.sql.warehouse.dir", str(warehouse_dir))

    cached_jars = sorted((ivy_dir / "jars").glob("*.jar")) if (ivy_dir / "jars").exists() else []
    if cached_jars:
        classpath = os.pathsep.join(str(p) for p in cached_jars)
        builder = builder.config("spark.driver.extraClassPath", classpath)
        if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
            if any(p.name == "win-local-fs.jar" for p in cached_jars):
                builder = (
                    builder.config(
                        "spark.hadoop.fs.file.impl",
                        "com.ecom.hadoop.WindowsLocalFileSystem",
                    )
                    .config(
                        "spark.hadoop.fs.AbstractFileSystem.file.impl",
                        "com.ecom.hadoop.WindowsAbstractLocalFs",
                    )
                    .config("spark.hadoop.fs.file.impl.disable.cache", "true")
                )
        return builder.getOrCreate()

    return configure_spark_with_delta_pip(builder).getOrCreate()
