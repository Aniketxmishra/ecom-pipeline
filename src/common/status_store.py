"""Persist lightweight JSON status snapshots for the local dashboard UI."""

from __future__ import annotations

import json
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.common.config import PipelineConfig
from src.quality.checks import CheckResult


def _is_cloud_path(path_str: str) -> bool:
    return path_str.startswith(("dbfs:/", "s3://", "abfss://", "gs://", "/Volumes/"))


def load_pipeline_status(config: PipelineConfig) -> dict[str, Any]:
    """Load the latest persisted pipeline status JSON if present locally."""
    cfg = config.tables.get("pipeline_status_export")
    if cfg is None or _is_cloud_path(cfg.path):
        return {"tables": {}, "quality_checks": {}, "last_run": None}
    path = Path(cfg.path)
    if not path.exists():
        return {"tables": {}, "quality_checks": {}, "last_run": None}
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def update_pipeline_status(
    config: PipelineConfig,
    *,
    stage: str,
    batch_id: str,
    table_counts: dict[str, int] | None = None,
    quality_stage: str | None = None,
    checks: list[CheckResult] | None = None,
    status: str = "SUCCEEDED",
    error_message: str | None = None,
) -> None:
    """Merge updated table counts and quality check outcomes into ``pipeline_status.json``."""
    cfg = config.tables.get("pipeline_status_export")
    if cfg is None or _is_cloud_path(cfg.path):
        return

    current = load_pipeline_status(config)
    tables = dict(current.get("tables", {}))
    if table_counts:
        for tbl_name, count in table_counts.items():
            tables[tbl_name] = {
                "row_count": int(count),
                "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }

    quality_checks = dict(current.get("quality_checks", {}))
    if quality_stage and checks is not None:
        quality_checks[quality_stage] = [asdict(c) for c in checks]

    payload = {
        "env": config.env,
        "last_run": {
            "stage": stage,
            "batch_id": batch_id,
            "status": status,
            "error": error_message,
            "finished_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        "tables": tables,
        "quality_checks": quality_checks,
    }

    out_path = Path(cfg.path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
