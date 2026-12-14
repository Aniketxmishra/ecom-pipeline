"""Configuration loader and secret-scope helpers for the e-commerce pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class SourceConfig:
    """Configuration for a single raw input source."""

    path: str
    format: str
    checkpoint: str


@dataclass(frozen=True)
class TableConfig:
    """Configuration for a target Delta table or export."""

    name: str
    path: str


@dataclass(frozen=True)
class PipelineConfig:
    """Typed pipeline settings loaded from ``config/<env>.yaml``."""

    env: str
    use_autoloader: bool
    write_mode: str
    secret_scope: str
    secret_keys: dict[str, str]
    sources: dict[str, SourceConfig]
    tables: dict[str, TableConfig]
    quality: dict[str, Any]
    project_root: Path


def _resolve_path(raw_path: str, project_root: Path) -> str:
    """Resolve relative local paths against ``project_root`` while leaving cloud URIs untouched."""
    if raw_path.startswith(("dbfs:/", "s3://", "abfss://", "gs://", "/Volumes/")):
        return raw_path
    path_obj = Path(raw_path)
    if path_obj.is_absolute():
        return str(path_obj)
    return str((project_root / path_obj).resolve())


def load_config(env: str = "dev", config_dir: Path | None = None) -> PipelineConfig:
    """Load pipeline configuration for the given environment name (``dev`` or ``prod``)."""
    base_dir = config_dir or (PROJECT_ROOT / "config")
    config_file = base_dir / f"{env}.yaml"
    if not config_file.exists():
        raise FileNotFoundError(f"Config file not found: {config_file}")

    with config_file.open("r", encoding="utf-8") as fh:
        raw: dict[str, Any] = yaml.safe_load(fh)

    sources = {
        name: SourceConfig(
            path=_resolve_path(cfg["path"], PROJECT_ROOT),
            format=cfg["format"],
            checkpoint=_resolve_path(cfg["checkpoint"], PROJECT_ROOT),
        )
        for name, cfg in raw["sources"].items()
    }
    tables = {
        name: TableConfig(
            name=cfg["name"],
            path=_resolve_path(cfg["path"], PROJECT_ROOT),
        )
        for name, cfg in raw["tables"].items()
    }
    secrets_cfg = raw.get("secrets", {})
    return PipelineConfig(
        env=raw["env"],
        use_autoloader=bool(raw.get("use_autoloader", False)),
        write_mode=raw.get("write_mode", "local_delta"),
        secret_scope=secrets_cfg.get("scope", ""),
        secret_keys=dict(secrets_cfg.get("keys", {})),
        sources=sources,
        tables=tables,
        quality=dict(raw.get("quality", {})),
        project_root=PROJECT_ROOT,
    )


def get_secret(scope: str, key: str, env: str = "dev", dbutils: Any = None) -> str | None:
    """Fetch a secret from Databricks secret scopes in prod; return None in local dev mode."""
    if env == "dev" or dbutils is None:
        return None
    return dbutils.secrets.get(scope=scope, key=key)
