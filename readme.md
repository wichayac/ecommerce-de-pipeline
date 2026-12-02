# E-Commerce Orders ELT Pipeline

## Project Goal

Build a production-minded, end-to-end **ELT data pipeline** for e-commerce order data. The goal is to demonstrate core Data Engineering fundamentals—raw ingestion, data quality validation, local analytical warehousing, incremental SQL modeling, idempotency, and automated testing—without over-engineering the infrastructure.

---

## Progress & Roadmap

### Completed
- [x] **Milestone 0 — Project Setup:** Repository structure, virtual environment, `.gitignore`, `.env.example`, and `requirements.txt`.
- [x] **Milestone 1 — Extract (Raw Layer):** Built `src/pipelines/extract_orders.py` to pull order/cart data from a REST API into Hive-partitioned JSONL files (`dt=YYYY-MM-DD`) with strict date validation, request timeouts, and fail-fast HTTP error handling.
- [x] **Milestone 2 — Validate (Data Quality Gate):** Built `src/pipelines/validate_orders.py` to enforce the raw data contract (non-empty files, valid JSON, required fields, unique IDs, numeric range checks) and output a structured `validation_report.json`.
- [x] **Milestone 3 — Load Raw (ELT):** Built `src/pipelines/load_raw.py` to enforce the validation gate and load raw JSONL partitions into **DuckDB** (`raw_orders`) using transactional delete-insert for idempotency.
- [x] **Milestone 4A — Transform SQL Modeling:** Authored `sql/create_tables.sql` and `sql/incremental_orders_load.sql` implementing watermark-based incremental loading, partition-scoped rebuilds, `ROW_NUMBER()` deduplication, and daily aggregation.

### Next Steps
- [ ] **Milestone 4B — Transform Runner:** Build `src/pipelines/transform_orders.py` to execute the incremental SQL, upsert `orders_daily_summary`, and update `pipeline_watermarks` atomically.
- [ ] **Milestone 5 — Productionize & Test:** Add unit tests (`pytest`) with valid/invalid fixtures, structured logging, retry logic, and document engineering trade-offs.
- [ ] **Milestone 6 — Orchestration (Bonus):** Connect all stages via a unified CLI runner (`src/main.py`) or an Airflow DAG.

---

## Problem Statement

- **Source data:** E-commerce order/cart records exposed via REST API (`https://dummyjson.com/carts`).
- **Problem with ad-hoc ingestion:** Pulling API data directly into analytics tables without raw storage, schema validation, or idempotency causes duplicated rows on reruns, silent failures on upstream errors, and makes backfilling historical data difficult.
- **Downstream use case:** Daily order volume, item-level sales breakdown, and revenue reporting for analytics teams.
- **Target freshness:** Daily batch run partitioned by run date (`YYYY-MM-DD`).

---

## Architecture

```text
Source API -> Raw Layer (JSONL) -> Validation Gate -> DuckDB Raw Table -> Incremental SQL -> Serving Layer
```

| Step | Description | Tool | Status |
| :--- | :--- | :--- | :--- |
| **Extract** | Fetch order payloads from REST API with timeout and HTTP checks | Python (`requests`) | Done |
| **Raw Storage** | Save immutable records in date-partitioned JSON Lines files | Local JSONL (`dt=YYYY-MM-DD`) | Done |
| **Validate** | Enforce schema, null, uniqueness, and business rules; output report | Python (`json`) | Done |
| **Load Raw** | Enforce quality gate and load raw partitions transactionally | DuckDB | Done |
| **Transform** | Incremental load using watermark, deduplication, and daily aggregation | SQL (DuckDB) | In Progress (SQL Ready) |
| **Test** | Automated unit tests for validation rules and transformations | `pytest` | Planned |

---

## Data Contract (Raw Orders)

| Field | Type | Required | Rule |
| :--- | :--- | :--- | :--- |
| `id` | integer | yes | Primary key; must be unique per partition |
| `userId` | integer | yes | Non-null customer identifier |
| `total` | float / int | yes | Must be non-negative (`>= 0`) |
| `products` | list | yes | Must contain at least 1 product item |

**Metadata:**
- **Grain:** 1 row = 1 cart/order (`id`), containing nested `products` line items.
- **Primary key:** `id`
- **Partition column:** `dt` (run date in `YYYY-MM-DD` format)
- **Refresh frequency:** Daily batch

---

## Setup

```bash
# 1. Create and activate virtual environment
python -m venv .venv
source .venv/bin/activate        # macOS / Linux
# .venv\Scripts\activate         # Windows

# 2. Install dependencies
pip install -r requirements.txt

# 3. Create local environment file
cp .env.example .env
```

---

## Run

Run each pipeline stage for a specific partition date:

```bash
# 1. Extract raw orders from API to JSONL
python src/pipelines/extract_orders.py --run-date 2026-11-22

# 2. Validate raw payload against data contract
python src/pipelines/validate_orders.py --run-date 2026-11-22

# 3. Load validated partition into DuckDB (raw_orders)
python src/pipelines/load_raw.py --run-date 2026-11-22
```

**Expected Outputs:**
- Raw partition: `data/raw/orders/dt=2026-11-22/orders.jsonl`
- Validation audit log: `data/staging/orders/dt=2026-11-22/validation_report.json`
- Analytical warehouse table: `raw_orders` inside `data/warehouse.duckdb`

---

## Validation Output Examples

**Passed (`validation_report.json`):**
```json
{
  "run_date": "2026-11-22",
  "input_path": "data/raw/orders/dt=2026-11-22/orders.jsonl",
  "total_rows": 50,
  "error_count": 0,
  "status": "PASSED",
  "errors": []
}
```

**Failed (Sabotage Test — 5 Contract Violations Caught):**
```json
{
  "run_date": "2026-11-22",
  "input_path": "data/raw/orders/dt=2026-11-22/orders.jsonl",
  "total_rows": 50,
  "error_count": 5,
  "status": "FAILED",
  "errors": [
    "Line 1: missing or null field 'id'",
    "Line 2: invalid total -139.93",
    "Line 3: products must be a non-empty list",
    "Line 5: duplicate id 4",
    "Line 6: Invalid JSON format"
  ]
}
```

---

## Reliability & Engineering Decisions

### Implemented
- **Idempotency (Extract & Raw Load):** Extract writes to Hive-style date partitions (`dt=YYYY-MM-DD`) in overwrite mode (`"w"`). Raw loading uses transactional **delete-insert** (`BEGIN` / `DELETE WHERE run_date = ?` / `INSERT` / `COMMIT` with `ROLLBACK` on failure) so reruns never duplicate rows or leave partial partitions.
- **Data Quality Circuit Breaker:** `validate_orders.py` writes an audit report (`validation_report.json`) before raising a `ValueError` on failures, and `load_raw.py` refuses to ingest any partition without a `PASSED` report.
- **Fail-Fast Error Handling:** Validates `--run-date` ISO format via `argparse`, enforces HTTP timeouts, checks `raise_for_status()` before JSON parsing, and re-raises exceptions to prevent silent failures.
- **Raw Layer Replayability (ELT):** Persists raw API payloads as JSON Lines (`.jsonl`) and loads them into `raw_orders` with ingestion metadata (`run_date`, `ingested_at`) before SQL transformation.

### In Progress / Planned
- **Incremental Watermark & Deduplication:** SQL logic authored (`sql/incremental_orders_load.sql`) using watermark filtering, affected-partition rebuilds, and `ROW_NUMBER()` deduplication; Python execution runner (`transform_orders.py`) in progress.
- **Automated Testing & Retry:** Unit tests via `pytest` and transient API retry/backoff logic.

---

## Project Structure

```text
.
├── README.md
├── .env.example
├── .gitignore
├── requirements.txt
├── sql/
│   ├── create_tables.sql
│   └── incremental_orders_load.sql
└── src/
    └── pipelines/
        ├── extract_orders.py
        ├── validate_orders.py
        └── load_raw.py
```
*(Folders `tests/` and `data/` are omitted or excluded via `.gitignore`; `data/warehouse.duckdb` is generated locally at runtime.)*