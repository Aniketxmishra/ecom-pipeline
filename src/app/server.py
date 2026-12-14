"""Lightweight HTTP server exposing lakehouse metrics, schema catalog, LLM views, and runner APIs."""

from __future__ import annotations

import argparse
import json
import mimetypes
import os
import subprocess
import sys
import threading
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from generator.generate_data import DEFAULT_NUM_CUSTOMERS, DEFAULT_NUM_ORDERS, DEFAULT_SEED, generate_all
from src.common.config import PROJECT_ROOT, PipelineConfig, load_config
from src.common.schemas import (
    BRONZE_CUSTOMERS_SCHEMA,
    BRONZE_EVENTS_SCHEMA,
    BRONZE_ORDERS_SCHEMA,
    GOLD_CUSTOMER_FEATURES_SCHEMA,
    GOLD_DAILY_SALES_SCHEMA,
    SILVER_CUSTOMERS_SCHEMA,
    SILVER_EVENTS_SCHEMA,
    SILVER_ORDERS_SCHEMA,
)
from src.common.status_store import load_pipeline_status


FRONTEND_DIR = PROJECT_ROOT / "frontend"

TABLE_CATALOG_SPEC = (
    {
        "layer": "bronze",
        "name": "bronze_customers",
        "grain": "One raw customer record per pull",
        "primary_key": ["customer_id", "batch_id"],
        "description": "Raw JSON customer batches with source, ingested_at, and batch_id metadata.",
        "transforms": ["Explicit RAW_CUSTOMERS_SCHEMA", "Add source/ingested_at/batch_id", "Idempotent Delta MERGE"],
        "schema": BRONZE_CUSTOMERS_SCHEMA,
    },
    {
        "layer": "bronze",
        "name": "bronze_orders",
        "grain": "One raw order row per CSV export",
        "primary_key": ["order_id", "batch_id"],
        "description": "Raw MySQL-style CSV order exports preserving duplicates and \\N markers.",
        "transforms": ["Explicit RAW_ORDERS_SCHEMA", "Add source/ingested_at/batch_id", "Delta replaceWhere by batch_id"],
        "schema": BRONZE_ORDERS_SCHEMA,
    },
    {
        "layer": "bronze",
        "name": "bronze_events",
        "grain": "One raw clickstream event",
        "primary_key": ["event_id"],
        "description": "Raw JSON clickstream events linked to sessions, customers, and orders.",
        "transforms": ["Explicit RAW_EVENTS_SCHEMA", "Add source/ingested_at/batch_id", "Idempotent Delta MERGE"],
        "schema": BRONZE_EVENTS_SCHEMA,
    },
    {
        "layer": "silver",
        "name": "silver_customers",
        "grain": "One current customer",
        "primary_key": ["customer_id"],
        "description": "Deduplicated current customer state across batches with normalized emails and regions.",
        "transforms": ["Parse mixed timestamps", "Normalize email & track has_valid_email", "Window dedup by updated_at desc"],
        "schema": SILVER_CUSTOMERS_SCHEMA,
    },
    {
        "layer": "silver",
        "name": "silver_orders",
        "grain": "One deduplicated, typed order",
        "primary_key": ["order_id"],
        "description": "Typed orders with MySQL \\N cleanup, computed totals, and customer region enrichment.",
        "transforms": ["Cast Decimal(12,2)", "Backfill null discount/total", "Join silver_customers for region", "MERGE on order_id"],
        "schema": SILVER_ORDERS_SCHEMA,
    },
    {
        "layer": "silver",
        "name": "silver_events",
        "grain": "One referentially valid event",
        "primary_key": ["event_id"],
        "description": "Deduplicated clickstream events filtered against silver_customers and silver_orders.",
        "transforms": ["Parse mixed timestamps", "Dedup by event_id", "Drop orphan customer_id/order_id rows"],
        "schema": SILVER_EVENTS_SCHEMA,
    },
    {
        "layer": "gold",
        "name": "gold_daily_sales",
        "grain": "One row per order_date + region",
        "primary_key": ["order_date", "region"],
        "description": "BI-ready daily regional revenue, order counts, unique customers, and AOV.",
        "transforms": ["Group by (order_date, region)", "Revenue over completed orders", "MERGE with delete_unmatched"],
        "schema": GOLD_DAILY_SALES_SCHEMA,
    },
    {
        "layer": "gold",
        "name": "gold_customer_features",
        "grain": "One row per customer_id",
        "primary_key": ["customer_id"],
        "description": "ML feature store table & LLM-ready narrative summary per customer.",
        "transforms": ["Order spend & recency", "Session duration aggregation", "Export JSON view for LLM prompts"],
        "schema": GOLD_CUSTOMER_FEATURES_SCHEMA,
    },
)


def _schema_to_list(schema: Any) -> list[dict[str, Any]]:
    return [
        {
            "name": field.name,
            "type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        for field in schema.fields
    ]


def _inspect_raw_sources(config: PipelineConfig) -> dict[str, dict[str, Any]]:
    summary: dict[str, dict[str, Any]] = {}
    for name, src_cfg in config.sources.items():
        src_dir = Path(src_cfg.path)
        files = sorted(p for p in src_dir.glob("*") if p.is_file()) if src_dir.exists() else []
        total_bytes = sum(p.stat().st_size for p in files)
        row_count = 0
        for file_path in files:
            with file_path.open("r", encoding="utf-8") as fh:
                lines = sum(1 for _ in fh)
            if src_cfg.format == "csv" and lines > 0:
                lines -= 1
            row_count += lines
        summary[name] = {
            "format": src_cfg.format,
            "files": len(files),
            "size_kb": round(total_bytes / 1024.0, 1),
            "records": row_count,
        }
    return summary


def build_overview_payload(config: PipelineConfig) -> dict[str, Any]:
    """Assemble overview metadata, raw source counts, persisted quality results, and table catalog."""
    status = load_pipeline_status(config)
    tables_status = status.get("tables", {})
    catalog = []
    for entry in TABLE_CATALOG_SPEC:
        tbl_status = tables_status.get(entry["name"], {})
        catalog.append(
            {
                "layer": entry["layer"],
                "name": entry["name"],
                "grain": entry["grain"],
                "primary_key": entry["primary_key"],
                "description": entry["description"],
                "transforms": entry["transforms"],
                "row_count": tbl_status.get("row_count"),
                "updated_at_utc": tbl_status.get("updated_at_utc"),
                "schema": _schema_to_list(entry["schema"]),
            }
        )

    return {
        "project": "ecom-pipeline",
        "domain": "e-commerce",
        "platform": "Databricks (Delta Lake) + PySpark",
        "env": config.env,
        "raw_sources": _inspect_raw_sources(config),
        "last_run": status.get("last_run"),
        "quality_checks": status.get("quality_checks", {}),
        "catalog": catalog,
    }


def build_sales_payload(config: PipelineConfig, region: str = "ALL") -> dict[str, Any]:
    """Read ``daily_sales.json`` export and compute KPIs, regional totals, and daily trend."""
    export_cfg = config.tables.get("gold_daily_sales_json_export")
    rows: list[dict[str, Any]] = []
    if export_cfg and Path(export_cfg.path).exists():
        with Path(export_cfg.path).open("r", encoding="utf-8") as fh:
            rows = json.load(fh)

    all_regions = sorted({r["region"] for r in rows})
    filtered = rows if region.upper() == "ALL" else [r for r in rows if r["region"].upper() == region.upper()]

    total_net = round(sum(r["net_revenue"] for r in filtered), 2)
    total_gross = round(sum(r["gross_revenue"] for r in filtered), 2)
    total_discount = round(sum(r["total_discount"] for r in filtered), 2)
    total_orders = sum(r["order_count"] for r in filtered)
    completed_orders = sum(r["completed_order_count"] for r in filtered)
    cancelled_orders = sum(r["cancelled_or_refunded_count"] for r in filtered)
    active_days = len({r["order_date"] for r in filtered})
    aov = round(total_net / completed_orders, 2) if completed_orders else 0.0

    by_region: dict[str, dict[str, Any]] = {}
    for row in rows:
        reg = row["region"]
        bucket = by_region.setdefault(
            reg,
            {"region": reg, "net_revenue": 0.0, "order_count": 0, "completed_order_count": 0},
        )
        bucket["net_revenue"] = round(bucket["net_revenue"] + row["net_revenue"], 2)
        bucket["order_count"] += row["order_count"]
        bucket["completed_order_count"] += row["completed_order_count"]

    by_date: dict[str, dict[str, Any]] = {}
    for row in filtered:
        dt = row["order_date"]
        bucket = by_date.setdefault(dt, {"order_date": dt, "net_revenue": 0.0, "order_count": 0})
        bucket["net_revenue"] = round(bucket["net_revenue"] + row["net_revenue"], 2)
        bucket["order_count"] += row["order_count"]

    return {
        "regions": all_regions,
        "selected_region": region.upper(),
        "kpis": {
            "total_net_revenue": total_net,
            "total_gross_revenue": total_gross,
            "total_discount": total_discount,
            "total_orders": total_orders,
            "completed_orders": completed_orders,
            "cancelled_or_refunded_orders": cancelled_orders,
            "avg_order_value": aov,
            "active_days": active_days,
        },
        "by_region": sorted(by_region.values(), key=lambda x: x["net_revenue"], reverse=True),
        "daily_series": sorted(by_date.values(), key=lambda x: x["order_date"]),
        "rows": sorted(filtered, key=lambda x: (x["order_date"], x["region"]), reverse=True),
    }


def build_customers_payload(
    config: PipelineConfig,
    query: str = "",
    region: str = "ALL",
    tier: str = "ALL",
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    """Read ``customer_features_llm.jsonl`` export with search and facet filtering."""
    export_cfg = config.tables.get("gold_customer_features_json_view")
    records: list[dict[str, Any]] = []
    if export_cfg and Path(export_cfg.path).exists():
        with Path(export_cfg.path).open("r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if stripped:
                    records.append(json.loads(stripped))

    q_lower = query.strip().lower()
    region_upper = region.strip().upper()
    tier_lower = tier.strip().lower()

    filtered = []
    for rec in records:
        prof = rec.get("profile", {})
        if region_upper != "ALL" and str(prof.get("region", "")).upper() != region_upper:
            continue
        if tier_lower != "ALL" and str(prof.get("loyalty_tier", "")).lower() != tier_lower:
            continue
        if q_lower:
            haystack = f"{rec.get('customer_id', '')} {rec.get('feature_summary_text', '')}".lower()
            if q_lower not in haystack:
                continue
        filtered.append(rec)

    filtered.sort(key=lambda r: float(r.get("metrics", {}).get("total_spend_usd", 0.0)), reverse=True)
    total = len(filtered)
    sliced = filtered[max(0, offset) : max(0, offset) + max(1, min(limit, 200))]

    avg_spend = (
        round(sum(float(r.get("metrics", {}).get("total_spend_usd", 0.0)) for r in filtered) / total, 2)
        if total
        else 0.0
    )
    avg_session = (
        round(sum(float(r.get("metrics", {}).get("avg_session_length_seconds", 0.0)) for r in filtered) / total, 1)
        if total
        else 0.0
    )

    return {
        "total": total,
        "all_count": len(records),
        "summary": {
            "avg_spend_usd": avg_spend,
            "avg_session_length_seconds": avg_session,
        },
        "items": sliced,
    }


class JobManager:
    """Thread-safe background runner for executing pipeline stages from the UI."""

    def __init__(self, project_root: Path) -> None:
        self._project_root = project_root
        self._lock = threading.Lock()
        self._state: dict[str, Any] = {
            "running": False,
            "stage": None,
            "batch_id": None,
            "exit_code": None,
            "started_at_utc": None,
            "finished_at_utc": None,
            "logs": [],
        }

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {**self._state, "logs": list(self._state["logs"])}

    def start(self, stage: str, batch_id: str) -> tuple[bool, str]:
        with self._lock:
            if self._state["running"]:
                return False, f"Pipeline stage '{self._state['stage']}' is already running."
            self._state = {
                "running": True,
                "stage": stage,
                "batch_id": batch_id,
                "exit_code": None,
                "started_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "finished_at_utc": None,
                "logs": [],
            }

        thread = threading.Thread(
            target=self._run_subprocess,
            args=(stage, batch_id),
            daemon=True,
        )
        thread.start()
        return True, f"Started stage '{stage}'"

    def _run_subprocess(self, stage: str, batch_id: str) -> None:
        cmd = [
            sys.executable,
            "-m",
            "src.pipelines.run_all",
            "--stage",
            stage,
            "--env",
            "dev",
            "--batch-id",
            batch_id,
        ]
        proc = subprocess.Popen(
            cmd,
            cwd=str(self._project_root),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        assert proc.stdout is not None
        for line in proc.stdout:
            clean_line = line.rstrip("\r\n")
            with self._lock:
                self._state["logs"].append(clean_line)
                if len(self._state["logs"]) > 250:
                    self._state["logs"] = self._state["logs"][-250:]
        exit_code = proc.wait()
        with self._lock:
            self._state["running"] = False
            self._state["exit_code"] = exit_code
            self._state["finished_at_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_handler(config: PipelineConfig, job_manager: JobManager, frontend_dir: Path = FRONTEND_DIR) -> type[BaseHTTPRequestHandler]:
    """Create a request handler bound to ``config`` and ``job_manager``."""

    class DashboardHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        def _serve_static(self, rel_path: str) -> None:
            target = (frontend_dir / rel_path.lstrip("/")).resolve()
            if not str(target).startswith(str(frontend_dir.resolve())) or not target.is_file():
                self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
                return
            mime, _ = mimetypes.guess_type(str(target))
            data = target.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)

            if parsed.path == "/healthz":
                self._send_json({"status": "ok", "env": config.env})
                return
            if parsed.path == "/api/overview":
                self._send_json(build_overview_payload(config))
                return
            if parsed.path == "/api/sales":
                region = qs.get("region", ["ALL"])[0]
                self._send_json(build_sales_payload(config, region=region))
                return
            if parsed.path == "/api/customers":
                query = qs.get("q", [""])[0]
                region = qs.get("region", ["ALL"])[0]
                tier = qs.get("tier", ["ALL"])[0]
                limit = int(qs.get("limit", ["50"])[0])
                offset = int(qs.get("offset", ["0"])[0])
                self._send_json(
                    build_customers_payload(
                        config, query=query, region=region, tier=tier, limit=limit, offset=offset
                    )
                )
                return
            if parsed.path == "/api/job-status":
                self._send_json(job_manager.status())
                return
            if parsed.path in ("/", "/index.html"):
                self._serve_static("index.html")
                return
            self._serve_static(parsed.path)

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/api/generate":
                body = self._read_json_body()
                seed = int(body.get("seed", DEFAULT_SEED))
                customers = int(body.get("customers", DEFAULT_NUM_CUSTOMERS))
                orders = int(body.get("orders", DEFAULT_NUM_ORDERS))
                raw_dir = config.project_root / "data" / "raw"
                stats = generate_all(raw_dir, seed=seed, num_customers=customers, num_orders=orders)
                self._send_json(
                    {
                        "status": "ok",
                        "seed": seed,
                        "raw_sources": _inspect_raw_sources(config),
                        "stats": stats.__dict__,
                    }
                )
                return

            if parsed.path == "/api/run":
                body = self._read_json_body()
                stage = str(body.get("stage", "all"))
                batch_id = str(body.get("batch_id", f"ui_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"))
                started, msg = job_manager.start(stage=stage, batch_id=batch_id)
                code = HTTPStatus.ACCEPTED if started else HTTPStatus.CONFLICT
                self._send_json({"started": started, "message": msg, "job": job_manager.status()}, status=code)
                return

            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

    return DashboardHandler


def create_server(host: str = "127.0.0.1", port: int = 8000, env: str = "dev") -> ThreadingHTTPServer:
    """Instantiate a ``ThreadingHTTPServer`` for the dashboard."""
    config = load_config(env=env)
    job_manager = JobManager(config.project_root)
    handler = make_handler(config, job_manager)
    return ThreadingHTTPServer((host, port), handler)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the E-Commerce Lakehouse Web Dashboard.")
    parser.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")))
    parser.add_argument("--env", default=os.environ.get("ECOM_ENV", "dev"), choices=["dev", "prod"])
    args = parser.parse_args()

    server = create_server(host=args.host, port=args.port, env=args.env)
    actual_port = server.server_address[1]
    print(f"E-Commerce Lakehouse UI running at http://{args.host}:{actual_port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down dashboard server.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
