"""Tests for the web dashboard backend API and static asset server."""

from __future__ import annotations

import http.client
import json
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from src.app.server import JobManager, make_handler
from src.common.config import PipelineConfig, SourceConfig, TableConfig


@pytest.fixture()
def dashboard_port(tmp_path: Path) -> int:
    raw_orders = tmp_path / "raw" / "orders"
    raw_orders.mkdir(parents=True)
    (raw_orders / "orders_001.csv").write_text("order_id,customer_id\nORD-1,CUST-1\n", encoding="utf-8")

    exports_dir = tmp_path / "exports"
    exports_dir.mkdir(parents=True)
    (exports_dir / "daily_sales.json").write_text(
        json.dumps(
            [
                {
                    "order_date": "2026-11-01",
                    "region": "NA",
                    "order_count": 3,
                    "completed_order_count": 2,
                    "cancelled_or_refunded_count": 1,
                    "unique_customers": 2,
                    "gross_revenue": 250.0,
                    "total_discount": 10.0,
                    "net_revenue": 240.0,
                    "avg_order_value": 120.0,
                }
            ]
        ),
        encoding="utf-8",
    )
    (exports_dir / "customer_features_llm.jsonl").write_text(
        json.dumps(
            {
                "customer_id": "CUST-0001",
                "profile": {
                    "region": "NA",
                    "loyalty_tier": "gold",
                    "marketing_opt_in": True,
                    "has_valid_email": True,
                    "preferred_device": "desktop",
                },
                "metrics": {
                    "order_count": 2,
                    "completed_order_count": 2,
                    "total_spend_usd": 240.0,
                    "avg_order_value_usd": 120.0,
                    "recency_days": 5,
                    "session_count": 3,
                    "event_count": 10,
                    "avg_session_length_seconds": 180.0,
                },
                "feature_summary_text": "Customer CUST-0001 (NA, gold tier): 2 completed orders.",
                "updated_at_utc": "2026-12-14T13:00:00Z",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (exports_dir / "pipeline_status.json").write_text(
        json.dumps(
            {
                "env": "dev",
                "last_run": {
                    "stage": "all",
                    "batch_id": "b1",
                    "status": "SUCCEEDED",
                    "error": None,
                    "finished_at_utc": "2026-12-14T13:00:00Z",
                },
                "tables": {"gold_daily_sales": {"row_count": 1, "updated_at_utc": "2026-12-14T13:00:00Z"}},
                "quality_checks": {},
            }
        ),
        encoding="utf-8",
    )

    cfg = PipelineConfig(
        env="dev",
        use_autoloader=False,
        write_mode="local_delta",
        secret_scope="",
        secret_keys={},
        sources={"orders": SourceConfig(str(raw_orders), "csv", str(tmp_path / "cp"))},
        tables={
            "gold_daily_sales_json_export": TableConfig(
                "gold_daily_sales_json_export", str(exports_dir / "daily_sales.json")
            ),
            "gold_customer_features_json_view": TableConfig(
                "gold_customer_features_json_view", str(exports_dir / "customer_features_llm.jsonl")
            ),
            "pipeline_status_export": TableConfig(
                "pipeline_status_export", str(exports_dir / "pipeline_status.json")
            ),
        },
        quality={},
        project_root=tmp_path,
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(cfg, JobManager(tmp_path)))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server.server_port
    server.shutdown()
    server.server_close()


def _get(port: int, path: str) -> tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def test_dashboard_overview_sales_customers_and_static(dashboard_port: int) -> None:
    status, body = _get(dashboard_port, "/healthz")
    assert status == 200
    assert json.loads(body.decode("utf-8"))["status"] == "ok"

    status, body = _get(dashboard_port, "/")
    assert status == 200
    assert "E-Commerce Lakehouse Pipeline" in body.decode("utf-8")

    status, body = _get(dashboard_port, "/api/overview")
    assert status == 200
    overview = json.loads(body.decode("utf-8"))
    assert overview["project"] == "ecom-pipeline"
    assert overview["raw_sources"]["orders"]["records"] == 1
    assert len(overview["catalog"]) == 8

    status, body = _get(dashboard_port, "/api/sales?region=NA")
    assert status == 200
    sales = json.loads(body.decode("utf-8"))
    assert sales["kpis"]["total_net_revenue"] == 240.0
    assert sales["kpis"]["completed_orders"] == 2

    status, body = _get(dashboard_port, "/api/customers?q=CUST-0001&tier=gold")
    assert status == 200
    customers = json.loads(body.decode("utf-8"))
    assert customers["total"] == 1
    assert customers["items"][0]["customer_id"] == "CUST-0001"

    status, _ = _get(dashboard_port, "/../pyproject.toml")
    assert status == 404
