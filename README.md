# E-Commerce Lakehouse Pipeline (Databricks, PySpark & Delta Lake)

End-to-end medallion (`bronze → silver → gold`) data pipeline built with PySpark and Delta Lake. Designed to run locally on generated demo data with zero external credentials, and deploy directly to Databricks Workflows / Unity Catalog using Auto Loader and Databricks Asset Bundles.

## Architecture

```mermaid
flowchart LR
    GEN["Seeded Generator<br/>(generator/generate_data.py)"] --> RAW["data/raw/<br/>orders.csv · customers.json · events.json"]
    RAW --> BC["bronze_customers"]
    RAW --> BO["bronze_orders"]
    RAW --> BE["bronze_events"]

    BC --> QB{"Quality Gate:<br/>Bronze"}
    BO --> QB
    BE --> QB

    QB --> SC["silver_customers"]
    SC --> SO["silver_orders"]
    SC --> SE["silver_events"]
    SO --> SE

    SE --> QS{"Quality Gate:<br/>Silver"}

    QS --> GDS["gold_daily_sales<br/>(BI Dashboards)"]
    QS --> GCF["gold_customer_features<br/>(ML Feature Table)"]

    GCF --> LLM["gold_customer_features_llm_view<br/>(LLM-Ready JSON)"]
    GDS --> QG{"Quality Gate:<br/>Gold"}
    GCF --> QG
```

## Project Structure

```text
ecom-pipeline/
├── config/
│   ├── dev.yaml                      # Local Delta paths, Auto Loader off, dev thresholds
│   └── prod.yaml                     # Unity Catalog + Volumes paths, Auto Loader on, secret scopes
├── data/
│   ├── raw/                          # Seeded demo data (generated)
│   ├── warehouse/                    # Local Delta tables (generated at runtime)
│   └── exports/                      # LLM-ready JSON view export (generated at runtime)
├── generator/
│   └── generate_data.py              # Reproducible demo data generator with injected anomalies
├── jobs/
│   └── ecom_pipeline_job.json        # Databricks Workflows Jobs API definition
├── src/
│   ├── common/                       # Config loader, SparkSession, Delta MERGE/IO, schemas, logging
│   ├── ingest/                       # Bronze loaders (Auto Loader in prod, batch locally)
│   ├── transform/                    # Pure DataFrame transforms for Silver & Gold
│   ├── quality/                      # Row count, null, uniqueness, RI, and freshness gates
│   └── pipelines/                    # CLI entrypoints (run_orders.py, run_all.py)
├── tests/                            # Pytest suite with local Spark & Delta Lake
├── databricks.yml                    # Databricks Asset Bundle (DAB) definition
├── frontend/                         # Interactive lakehouse & LLM explorer UI
│   ├── index.html
│   ├── styles.css
│   └── app.js
├── pyproject.toml
└── requirements.txt
```

## Table Inventory

| Layer | Table | Grain | Primary Key | Idempotency Strategy |
|---|---|---|---|---|
| Bronze | `bronze_orders` | One raw order row per export | `(order_id, batch_id)` | Delta `replaceWhere` on `batch_id` |
| Bronze | `bronze_customers` | One raw customer record per pull | `(customer_id, batch_id)` | Delta `MERGE` on `(customer_id, batch_id)` |
| Bronze | `bronze_events` | One clickstream event | `event_id` | Delta `MERGE` on `event_id` |
| Silver | `silver_orders` | One deduplicated, typed order | `order_id` | Delta `MERGE` on `order_id` |
| Silver | `silver_customers` | One current customer | `customer_id` | Delta `MERGE` on `customer_id` |
| Silver | `silver_events` | One referentially valid event | `event_id` | Delta `MERGE` on `event_id` |
| Gold | `gold_daily_sales` | One row per `order_date` + `region` | `(order_date, region)` | Delta `MERGE` on `(order_date, region)` |
| Gold | `gold_customer_features` | One row per `customer_id` | `customer_id` | Delta `MERGE` on `customer_id` |

### `gold_customer_features` Schema & AI-Ready Output

`gold_customer_features` is persisted as a Delta table (`data/warehouse/gold/customer_features` in `dev`, `ecom_prod.gold.gold_customer_features` in `prod`) and projected into an LLM-consumable JSON view (`data/exports/customer_features_llm.jsonl` in `dev`, `ecom_prod.gold.gold_customer_features_llm_view` in `prod`):

| Column | Type | Description |
|---|---|---|
| `customer_id` | `STRING` | Primary key (`CUST-xxxx`) |
| `region` | `STRING` | Standardized customer region (`NA`, `EMEA`, `APAC`, `LATAM`, or `UNKNOWN`) |
| `loyalty_tier` | `STRING` | Current loyalty tier (`bronze`, `silver`, `gold`, `platinum`) |
| `marketing_opt_in` | `BOOLEAN` | Current opt-in preference |
| `has_valid_email` | `BOOLEAN` | Whether customer has a non-null, syntactically valid email |
| `order_count` | `LONG` | Total orders placed across all statuses |
| `completed_order_count` | `LONG` | Total `completed` orders |
| `total_spend` | `DECIMAL(14,2)` | Sum of `total_amount` for `completed` orders |
| `avg_order_value` | `DECIMAL(12,2)` | Average spend per completed order (`0.00` if none) |
| `last_order_timestamp` | `TIMESTAMP` | Timestamp of most recent order (`NULL` if no orders) |
| `recency_days` | `INT` | Days since `last_order_timestamp` relative to pipeline run timestamp |
| `session_count` | `LONG` | Distinct valid clickstream sessions |
| `event_count` | `LONG` | Total valid clickstream events |
| `avg_session_length_seconds` | `DOUBLE` | Mean session duration (`max(event_timestamp) - min(event_timestamp)`) in seconds |
| `preferred_device` | `STRING` | Most frequent device (`desktop`, `mobile`, `tablet`) |
| `feature_summary_text` | `STRING` | Concise natural-language summary ready for RAG / LLM prompt injection |
| `updated_at` | `TIMESTAMP` | Feature computation timestamp (UTC) |

## Setup & Running Locally

### 1. Create virtual environment and install dependencies

```powershell
python -m venv .venv
.\.venv\Scripts\pip.exe install -r requirements.txt
```

> **Note for Windows local runs:** Spark 3.5 + Delta Lake requires Java 8/11/17 on `PATH`. If `HADOOP_HOME` / `winutils.exe` is not installed locally, `src/common/spark.py` automatically loads a lightweight local `WindowsLocalFileSystem` shim (when `.ivy2/jars/win-local-fs.jar` is present) so Delta writes and `MERGE` operations run without Hadoop native binaries.

### 2. Generate demo data

```powershell
.\.venv\Scripts\python.exe -m generator.generate_data --seed 42
```

This creates deterministic raw files in `data/raw/`:
- `customers/`: 660 JSON records across 3 batches (500 unique customers, attribute changes over time, null emails, mixed timestamps)
- `orders/`: 5,150 MySQL-style CSV rows across 3 exports (5,000 unique orders, 150 duplicate rows, `\N` nulls, mixed timestamps)
- `events/`: 22,392 JSON clickstream events across 5 files (5,839 sessions, 89 orphan events)

### 3. Run unit & integration tests

```powershell
.\.venv\Scripts\pytest.exe
```

### 4. Run the pipeline end-to-end

Run only `orders` (bronze → silver → gold):

```powershell
.\.venv\Scripts\python.exe -m src.pipelines.run_orders --env dev --batch-id orders_batch_001
```

Run all sources, quality gates, and exports:

```powershell
.\.venv\Scripts\python.exe -m src.pipelines.run_all --stage all --env dev --batch-id demo_001
```

### 5. Launch the interactive web dashboard

```powershell
.\.venv\Scripts\python.exe -m src.app.server --host 127.0.0.1 --port 8000
```

Open http://127.0.0.1:8000 in your browser to:
- Inspect the **Medallion Lineage & Explicit Schemas** for every Bronze, Silver, and Gold table
- Explore **Daily Regional Sales** (`gold_daily_sales`) with interactive charts and region filters
- Search **AI-Ready Customer Features** (`gold_customer_features`) and copy grounded LLM prompt payloads
- **Regenerate Demo Data**, trigger **PySpark Pipeline Stages**, and review **Data Quality Gate** results live

## Docker & Cloud Deployment (Render / Railway / Cloud Run)

The repository includes a production [Dockerfile](Dockerfile), [.dockerignore](.dockerignore), and [render.yaml](render.yaml) Blueprint (Python 3.11 + OpenJDK 17 + pre-cached Delta Lake JARs + pre-populated demo snapshots).

### Local Docker

```powershell
docker build -t ecom-pipeline:latest .
docker run -p 8000:8000 ecom-pipeline:latest
```

### Deploy to Render (via `render.yaml`)

1. Sign in to [Render](https://render.com) and choose **New + → Blueprint**.
2. Connect your `Aniketxmishra/ecom-pipeline` GitHub repository — Render reads `render.yaml`, builds the Docker image, and exposes `/healthz` automatically.
   > **Note:** Spark + Java requires at least ~1.5–2 GB RAM when running live pipeline stages from the UI (`plan: standard` in `render.yaml`).

### Deploy to Railway or Google Cloud Run

- **Railway:** Create a new project from `Aniketxmishra/ecom-pipeline` — Railway detects the `Dockerfile` and binds `$PORT` automatically.
- **Google Cloud Run:**

```bash
gcloud run deploy ecom-lakehouse-dashboard \
  --source . \
  --port 8000 \
  --memory 2Gi \
  --allow-unauthenticated
```

## Deploying to Databricks

- **Secrets:** Never commit credentials. `config/prod.yaml` references secret scope `ecom-pipeline-prod` and key names only; `src/common/config.py` reads them via `dbutils.secrets.get(scope, key)`.
- **Workflows JSON:** Import [jobs/ecom_pipeline_job.json](jobs/ecom_pipeline_job.json) in Databricks Workflows (or via `databricks jobs create --json @jobs/ecom_pipeline_job.json`).
- **Databricks Asset Bundles:** Deploy with:

```bash
databricks bundle validate -t prod
databricks bundle deploy -t prod
databricks bundle run ecom_lakehouse_pipeline -t prod
```

## Defaults & Design Decisions

- **Pure transformations:** All Silver and Gold transform functions (`transform_*`) take and return PySpark `DataFrame`s with no side effects, making them directly testable on small local DataFrames.
- **Explicit schemas:** Every raw, bronze, silver, and gold table uses an explicit `StructType` defined in `src/common/schemas.py` (`inferSchema` is never used).
- **Timestamp standardization:** `parse_mixed_timestamp` normalizes ISO-8601 (`Z` and `+00:00`), MySQL (`yyyy-MM-dd HH:mm:ss`), and slash formats (`yyyy/MM/dd HH:mm:ss`, `MM/dd/yyyy HH:mm:ss`) to UTC.
- **Order null handling & region enrichment:** MySQL `\N` values become SQL `NULL`; null `discount_amount` defaults to `0.00`, null `total_amount` is recomputed as `subtotal_amount - discount_amount`, and null order `region` is backfilled from `silver_customers` (falling back to `UNKNOWN`).
- **Revenue definition:** `gold_daily_sales` and `gold_customer_features` compute revenue/spend over `completed` orders while still tracking total `order_count` and `cancelled_or_refunded_count`.
- **Orphan event handling:** `silver_events` enforces referential integrity by dropping events with unknown `customer_id` or unknown non-null `order_id`.
- **Freshness checks:** `check_freshness` validates pipeline SLA freshness against `ingested_at`, `processed_at`, and `updated_at` metadata timestamps so historical demo event dates pass while stale pipeline tables fail the quality gate.

## What to Monitor in Production

1. **Workflow & Auto Loader Health**
   - Job success/failure alerts (`email_notifications.on_failure` / Slack/PagerDuty webhooks), task retry counts, and end-to-end SLA duration.
   - Auto Loader (`cloudFiles`) queue depth, `numInputRows` per trigger, and `_rescued_data` volume to catch unexpected upstream schema drift early.
2. **Stage Row-Count & Anomaly Drift**
   - Compare `rows_in` vs `rows_out` logged at every stage: sudden spikes in dropped duplicate orders or orphan events indicate upstream extraction bugs or late-arriving parent batches.
   - Alert on null-email ratio drift (`max_null_email_ratio`) and missing order regions (`UNKNOWN` share).
3. **Data Quality Gates & Freshness**
   - Monitor `DataQualityError` failures at `quality_bronze`, `quality_silver`, and `quality_gold` (uniqueness violations, referential integrity breaks, or `max_freshness_hours` SLA breaches).
4. **Delta Lake Storage & Compute Efficiency**
   - Track small-file counts and transaction log size; schedule `OPTIMIZE` (with `ZORDER BY (order_date, region)` on `gold_daily_sales` and `(customer_id)` on `silver_orders` / `silver_events`) and periodic `VACUUM` retention sweeps.
   - Watch Spark UI / cluster metrics for shuffle spill, GC overhead, and data skew on high-volume `customer_id` joins.
