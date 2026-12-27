# GCP E-Commerce Data Engineering Pipeline

[![CI](https://github.com/CHIRAG-TYAGI/GCP_firstSteps/actions/workflows/ci.yml/badge.svg)](https://github.com/CHIRAG-TYAGI/GCP_firstSteps/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

Enterprise-grade **Google Cloud Platform (GCS → Cloud Functions → BigQuery)** data engineering pipeline with declarative schema & data-quality gates, identifier injection guards, SHA-256 batch reconciliation, idempotent BigQuery `MERGE` deduplication, dead-letter queue (`error/` + `error_logs/`) archival, and automated CI tests.

---

## Architecture Flow

```mermaid
flowchart LR
    GEN["generate_sample_data.py<br/>(NDJSON / CSV)"] --> GCS["GCS Landing Zone<br/>input/*.csv, *.json"]
    GCS --> VAL["DataValidator & Path Guard<br/>(Strict Schema, Email/Numeric Rules)"]
    VAL -->|"Fail / Strict Mode"| DLQ["DLQ Archival<br/>error/ + error_logs/*.error.json"]
    VAL -->|"Pass"| REC["SHA-256 Reconciliation & Transform<br/>(Row Count, Numeric Sums, Checksum)"]
    REC --> STG["BigQuery Staging Load<br/>(Validated Identifiers + Temp CSV Fallback)"]
    STG --> MRG["Idempotent BigQuery MERGE<br/>(ROW_NUMBER Dedup + TRUNCATE Staging)"]
    MRG --> DONE["Move GCS Object -> processed/"]
```

---

## Enterprise Capabilities Implemented

1. **Lazy Cloud Client Initialization & Injection:** `get_storage_client()` and `get_bigquery_client()` avoid import-time ADC failures and enable deterministic offline unit/integration testing via dependency injection.
2. **Input Path & Identifier Hardening:** Rejects path traversal (`..`), invalid GCS prefixes, and non-alphanumeric BigQuery project/dataset/table identifiers before dynamic DDL/`MERGE` execution.
3. **Declarative Quality & Reconciliation Engine:** Enforces strict email regex, positive numeric constraints, non-mutating DataFrame cleaning, and deterministic SHA-256 checksum + row/amount reconciliation reports (`compute_reconciliation_report`).
4. **Dead-Letter Queue (DLQ) & Error Telemetry:** Failed files automatically move to `error/` alongside structured JSON failure diagnostics in `error_logs/`.
5. **Valid BigQuery DDL (`project/schemas.sql`):** Partitioned (`DATE(order_date)`) and clustered production schemas for `customers`, `products`, `orders`, and `order_items`.

---

## Quick Start & Offline Tests

```powershell
python -m pip install -r project/structured_data_pipeline/functions/requirements.txt pytest
python -m pytest project/structured_data_pipeline/tests -v

# Generate synthetic referential dataset locally
python project/generate_sample_data.py
```
