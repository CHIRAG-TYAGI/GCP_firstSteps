# Enterprise Data Architecture Plan — `GCP_firstSteps`

> Self-contained roadmap for daily automated engineering commits on `E:\GCP_firstSteps`. Each daily run implements the next unchecked (`- [ ]`) phase, verifies everything offline with `py_compile` + `pytest`, updates the status checkbox below, commits with author `CHIRAG-TYAGI`, and pushes `origin/main`.

## Completed Foundation (`2026-12-27`)
- [x] **Phase 0 — Enterprise Pipeline Hardening (`aa27e53`):** Lazy GCP clients (`get_storage_client`, `get_bigquery_client`), GCS input path guard, BigQuery identifier injection checks, strict validator rules, SHA-256 reconciliation report, DLQ routing (`error/` + `error_logs/`), valid BigQuery DDL (`project/schemas.sql`), GitHub Actions CI, and 8 passing offline tests.

---

## Daily Architecture Roadmap

- [ ] **Phase 1 — Medallion Lakehouse + Kimball Star Schema & SCD Type 2**
  - Add Bronze (`raw_ecommerce`), Silver (`dim_customers_scd2`, `dim_products_scd2`, `dim_date`, `fact_order_items` at line-item grain with `-1` late-arriving surrogate key handling), and Gold (`mart_daily_revenue`, `mart_customer_ltv`) BigQuery DDL + Python/SQLite deterministic SCD Type 2 merge engine + unit tests.
- [ ] **Phase 2 — Data Contracts & Schema Evolution Gate**
  - Add declarative YAML/JSON data contracts (`owner`, `freshness_sla_minutes`, PII classification `PUBLIC`/`INTERNAL`/`CONFIDENTIAL`/`RESTRICTED_PII`, compatibility mode) and a CI breaking-change detector catching dropped columns, narrowed types, or missing SLAs + pytest suite.
- [ ] **Phase 3 — Data Governance: Dynamic Column Masking, Row-Level Security & DPDP/GDPR Erasure**
  - Add BigQuery Policy Tag & Authorized Masking View SQL, Regional Row Access Policy DDL (`country` scoping), plus a deterministic Python customer crypto-shredding / erasure workflow preserving aggregate order revenue facts + pytest verification.
- [ ] **Phase 4 — OpenLineage Telemetry & Cross-Layer Reconciliation (`Bronze = Silver = Gold`)**
  - Emit OpenLineage-compatible JSON column/table lineage events per batch run and enforce a strict 3-tier reconciliation gate verifying row counts and revenue sums across Bronze, Silver, and Gold with zero discrepancy tolerance + tests.
- [ ] **Phase 5 — Data Observability SLOs, Anomaly Detection & FinOps Cost Guardrails (`₹`)**
  - Implement freshness SLO checks, null-rate drift and volume anomaly detection, plus a BigQuery FinOps query auditor checking `require_partition_filter`, clustering alignment, `SELECT *` rejection, and estimated INR (`₹`) scan cost per query + tests.
- [ ] **Phase 6 — Streaming / CDC Watermark Processor + Airflow / Beam Architecture & Trade-Off Guide**
  - Build a deterministic CDC event processor handling `INSERT`, `UPDATE`, `DELETE` tombstones and out-of-order sequence watermarks, add an Apache Beam / Airflow orchestration blueprint, and document Kimball vs. OBT vs. Data Vault 2.0 & Lambda vs. Kappa trade-offs + tests.
