"""Enterprise integration, security, and reconciliation tests for GCP_firstSteps."""

from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
FUNCTIONS_DIR = REPO_ROOT / "project" / "structured_data_pipeline" / "functions"
PROJECT_DIR = REPO_ROOT / "project"

for p in (str(FUNCTIONS_DIR), str(PROJECT_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import generate_sample_data  # noqa: E402
from main import (  # noqa: E402
    BigQueryLoader,
    DataValidator,
    compute_reconciliation_report,
    process_file,
)


class _FakeJob:
    def result(self):
        return iter([])


class _FakeBigQueryClient:
    def __init__(self) -> None:
        self.loaded_tables: list[tuple[str, int]] = []
        self.queries: list[str] = []

    def load_table_from_dataframe(self, df: pd.DataFrame, table_id: str, job_config=None):
        self.loaded_tables.append((table_id, len(df)))
        return _FakeJob()

    def query(self, sql: str):
        self.queries.append(sql)
        return _FakeJob()


class _FakeBlob:
    def __init__(self, bucket: "_FakeBucket", name: str, data: bytes = b"") -> None:
        self.bucket = bucket
        self.name = name
        self._data = data
        self.deleted = False

    def exists(self) -> bool:
        return self.name in self.bucket.objects

    def download_as_string(self) -> bytes:
        return self.bucket.objects[self.name]

    def upload_from_string(self, content: str | bytes, content_type: str | None = None) -> None:
        raw = content.encode("utf-8") if isinstance(content, str) else content
        self.bucket.objects[self.name] = raw


class _FakeBucket:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.copied: list[tuple[str, str]] = []
        self.deleted: list[str] = []

    def blob(self, name: str) -> _FakeBlob:
        return _FakeBlob(self, name)

    def copy_blob(self, source_blob: _FakeBlob, dest_bucket: "_FakeBucket", new_name: str) -> None:
        dest_bucket.objects[new_name] = source_blob.download_as_string()
        self.copied.append((source_blob.name, new_name))
        if source_blob.name.startswith("input/"):
            source_blob_orig = source_blob

            def _track_delete() -> None:
                dest_bucket.objects.pop(source_blob_orig.name, None)
                self.deleted.append(source_blob_orig.name)

            source_blob.delete = _track_delete  # type: ignore[method-assign]


class _FakeStorageClient:
    def __init__(self, bucket: _FakeBucket) -> None:
        self._bucket = bucket

    def bucket(self, name: str) -> _FakeBucket:
        return self._bucket


def test_bigquery_loader_rejects_invalid_identifiers_and_runs_merge() -> None:
    fake_bq = _FakeBigQueryClient()
    with pytest.raises(ValueError):
        BigQueryLoader("my-project; DROP TABLE x", "ecommerce_data", client=fake_bq)

    loader = BigQueryLoader("gcp-demo-proj", "ecommerce_data", client=fake_bq)
    with pytest.raises(ValueError):
        loader.move_to_production("gcp-demo-proj.ecommerce_data.staging_c", "prod_customers; --", "customer_id")

    df = pd.DataFrame(
        {
            "customer_id": ["C1"],
            "first_name": ["AARAV"],
            "last_name": ["SHARMA"],
            "email": ["aarav@example.com"],
            "registration_date": [pd.Timestamp("2026-12-01")],
            "country": ["India"],
        }
    )
    staging = loader.load_to_staging(df, "customers", source_file="input/customers.json")
    assert staging == "gcp-demo-proj.ecommerce_data.staging_customers"
    loader.move_to_production(staging, "prod_customers")
    assert len(fake_bq.queries) == 3
    assert "CREATE TABLE IF NOT EXISTS" in fake_bq.queries[0]
    assert "MERGE INTO `gcp-demo-proj.ecommerce_data.prod_customers`" in fake_bq.queries[1]
    assert "TRUNCATE TABLE" in fake_bq.queries[2]


def test_process_file_end_to_end_reconciles_and_routes_dlq() -> None:
    bucket = _FakeBucket()
    bucket.objects["input/customers.csv"] = (
        "customer_id,first_name,last_name,email,registration_date,country\n"
        "C1,Aarav,Sharma,aarav@bankdemo.in,2026-12-20,India\n"
        "C2,Priya,Verma,bad-email,2026-12-21,India\n"
    ).encode("utf-8")

    fake_bq = _FakeBigQueryClient()
    loader = BigQueryLoader("gcp-demo-proj", "ecommerce_data", client=fake_bq)
    gcs = _FakeStorageClient(bucket)

    result = process_file(
        {"bucket": "raw-zone", "name": "input/customers.csv"},
        storage_client=gcs,
        loader=loader,
    )
    assert result["status"] == "processed"
    assert result["processed_path"] == "processed/customers.csv"
    assert result["reconciliation"]["row_count"] == 2
    assert len(result["reconciliation"]["sha256_checksum"]) == 64
    assert len(result["warnings"]) == 1
    assert "processed/customers.csv" in bucket.objects
    assert "input/customers.csv" not in bucket.objects

    # Verify DLQ routing on schema mismatch
    bucket.objects["input/broken.csv"] = b"wrong_col\n123\n"
    with pytest.raises(ValueError):
        process_file(
            {"bucket": "raw-zone", "name": "input/broken.csv"},
            storage_client=gcs,
            loader=loader,
        )
    assert "error/broken.csv" in bucket.objects
    assert "error_logs/broken.csv.error.json" in bucket.objects

    # Verify path traversal is blocked
    with pytest.raises(ValueError):
        process_file({"bucket": "raw-zone", "name": "input/../../secret.csv"}, storage_client=gcs, loader=loader)


def test_validator_numeric_rules_and_sample_generator(tmp_path: Path) -> None:
    df = pd.DataFrame({"price": [10.0, -5.0], "quantity": [2, 0], "email": ["ok@test.com", "a@b"]})
    ok, errors, _ = DataValidator.validate_data_quality(
        df,
        [
            {"column": "price", "rule": "positive_price", "severity": "error"},
            {"column": "quantity", "rule": "positive_quantity", "severity": "error"},
            {"column": "email", "rule": "email_format", "severity": "error"},
        ],
    )
    assert ok is False
    assert len(errors) == 3

    orders, items = generate_sample_data.generate_orders(
        num_orders=10,
        num_customers=5,
        num_products=5,
        output_dir=tmp_path,
    )
    assert len(orders) == 10
    assert len(items) >= 10
    assert (tmp_path / "customers.json").is_file()
    assert (tmp_path / "orders.csv").is_file()
    first_cust = json.loads((tmp_path / "customers.json").read_text(encoding="utf-8").splitlines()[0])
    assert "customer_id" in first_cust

    rep = compute_reconciliation_report(pd.DataFrame({"amount": [10.5, 20.5]}), batch_id="b-1")
    assert rep["numeric_totals"]["amount"] == 31.0
