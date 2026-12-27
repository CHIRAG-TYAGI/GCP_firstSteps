"""Enterprise Cloud Function ETL pipeline: GCS -> Validation & Reconciliation -> BigQuery MERGE."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
from io import StringIO
import json
import logging
import os
from pathlib import Path, PurePosixPath
import re
import tempfile
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

import pandas as pd

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
_BQ_IDENT_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_SAFE_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


def get_storage_client():
    """Lazily construct a Google Cloud Storage client only when executing against GCP."""
    from google.cloud import storage  # type: ignore[import-not-found]

    return storage.Client()


def get_bigquery_client():
    """Lazily construct a Google BigQuery client only when executing against GCP."""
    from google.cloud import bigquery  # type: ignore[import-not-found]

    return bigquery.Client()


def _validate_identifier(value: str, pattern: re.Pattern[str], label: str) -> str:
    if not value or not pattern.match(value):
        raise ValueError(f"Invalid BigQuery {label}: '{value}'")
    return value


def _validate_gcs_input_path(file_name: str) -> str:
    """Ensure incoming GCS object path stays cleanly under input/ without traversal."""
    posix = PurePosixPath(file_name)
    if (
        not file_name.startswith("input/")
        or ".." in posix.parts
        or file_name.endswith(".keep")
    ):
        raise ValueError(f"Invalid or ignored GCS input object path: '{file_name}'")
    return posix.name


class DataValidator:
    """Deterministic schema and data-quality rule engine."""

    @staticmethod
    def validate_schema(df: pd.DataFrame, expected_schema: Dict[str, str]) -> bool:
        """Verify all non-audit columns required by expected_schema exist on df."""
        core_schema = {
            col: dtype
            for col, dtype in expected_schema.items()
            if col not in {"processed_timestamp", "source_file", "batch_id"}
        }
        missing = [col for col in core_schema if col not in df.columns]
        if missing:
            raise ValueError(f"Missing required column(s): {missing}")
        return True

    @staticmethod
    def validate_data_quality(
        df: pd.DataFrame,
        rules: Iterable[Dict[str, Any]],
        strict_mode: bool = False,
    ) -> Tuple[bool, List[str], List[str]]:
        """Evaluate declarative data-quality rules and separate blocking errors from warnings."""
        errors: List[str] = []
        warnings: List[str] = []

        def _record(message: str, severity: str) -> None:
            if strict_mode or severity == "error":
                errors.append(message)
            else:
                warnings.append(message)

        for rule in rules:
            column = str(rule.get("column", ""))
            rule_type = str(rule.get("rule", ""))
            severity = str(rule.get("severity", "error")).lower()

            if column not in df.columns:
                _record(f"Rule target column '{column}' missing from dataset.", severity)
                continue

            series = df[column]
            if rule_type == "not_null":
                if series.isnull().any():
                    _record(f"Null values found in column: {column}", severity)
            elif rule_type == "email_format":
                non_null = series.dropna().astype(str).str.strip()
                invalid_mask = ~non_null.str.match(_EMAIL_RE)
                if invalid_mask.any():
                    _record(f"Invalid email format in column: {column}", severity)
            elif rule_type in {"positive_amount", "positive_price", "positive_quantity"}:
                numeric_vals = pd.to_numeric(series.dropna(), errors="coerce")
                min_allowed = 0.0 if rule_type == "positive_amount" else 1e-9
                if numeric_vals.isnull().any() or (numeric_vals < min_allowed).any():
                    _record(f"Non-positive or non-numeric values found in column: {column}", severity)
            else:
                _record(f"Unsupported data quality rule '{rule_type}' on column '{column}'", severity)

        return len(errors) == 0, errors, warnings


class DataTransformer:
    """Stateless, non-mutating DataFrame cleaning and transformation utilities."""

    @staticmethod
    def clean_data(df: pd.DataFrame) -> pd.DataFrame:
        """Deduplicate rows and impute nulls without mutating the caller DataFrame."""
        cleaned = df.drop_duplicates().copy()

        numeric_columns = cleaned.select_dtypes(include=["number"]).columns
        if len(numeric_columns) > 0:
            cleaned[numeric_columns] = cleaned[numeric_columns].fillna(0)

        text_columns = cleaned.select_dtypes(include=["object", "string"]).columns
        if len(text_columns) > 0:
            cleaned[text_columns] = cleaned[text_columns].fillna("UNKNOWN")

        return cleaned

    @staticmethod
    def transform_data(
        df: pd.DataFrame,
        transformations: Iterable[Callable[[pd.DataFrame], pd.DataFrame]],
    ) -> pd.DataFrame:
        """Apply transformation callables sequentially over a defensive copy."""
        result = df.copy()
        for transform in transformations:
            result = transform(result)
        return result


def compute_reconciliation_report(df: pd.DataFrame, batch_id: str) -> Dict[str, Any]:
    """Compute deterministic row-count, null-count, and SHA-256 content checksum for reconciliation."""
    canonical_json = df.sort_index(axis=1).to_json(orient="records", date_format="iso")
    checksum = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    numeric_totals = {
        col: round(float(pd.to_numeric(df[col], errors="coerce").fillna(0).sum()), 2)
        for col in df.columns
        if pd.api.types.is_numeric_dtype(df[col])
    }
    return {
        "batch_id": batch_id,
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "null_cells": int(df.isna().sum().sum()),
        "numeric_totals": numeric_totals,
        "sha256_checksum": checksum,
    }


class BigQueryLoader:
    """Handles staging loads and idempotent BigQuery MERGE operations."""

    def __init__(self, project_id: str, dataset_id: str, client: Any = None) -> None:
        self.project_id = _validate_identifier(project_id, _BQ_IDENT_RE, "project_id")
        self.dataset_id = _validate_identifier(dataset_id, _SAFE_TABLE_RE, "dataset_id")
        self._client = client

    @property
    def client(self):
        if self._client is None:
            self._client = get_bigquery_client()
        return self._client

    def load_to_staging(
        self,
        df: pd.DataFrame,
        table_name: str,
        source_file: Optional[str] = None,
    ) -> str:
        """Load dataframe into a validated BigQuery staging table with audit metadata."""
        from google.cloud import bigquery  # type: ignore[import-not-found]

        safe_table = _validate_identifier(table_name, _SAFE_TABLE_RE, "table_name")
        staged_df = df.copy()
        current_time = datetime.now(timezone.utc).replace(tzinfo=None)
        batch_prefix = Path(source_file).stem if source_file else safe_table
        staged_df["processed_timestamp"] = current_time
        staged_df["source_file"] = source_file or "direct"
        staged_df["batch_id"] = f"{batch_prefix}_{current_time.strftime('%Y%m%d_%H%M%S')}"

        staging_table = f"{self.project_id}.{self.dataset_id}.staging_{safe_table}"
        job_config = bigquery.LoadJobConfig(
            write_disposition="WRITE_APPEND",
            schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
        )

        try:
            for col in staged_df.select_dtypes(include=["datetime64[ns]"]).columns:
                staged_df[col] = staged_df[col].dt.tz_localize(None)
            job = self.client.load_table_from_dataframe(staged_df, staging_table, job_config=job_config)
            job.result()
        except ValueError as exc:
            if "pyarrow" not in str(exc).lower():
                raise
            with tempfile.TemporaryDirectory() as tmp_dir:
                temp_csv = Path(tmp_dir) / f"{safe_table}.csv"
                staged_df.to_csv(temp_csv, index=False, date_format="%Y-%m-%d %H:%M:%S")
                with temp_csv.open("rb") as handle:
                    csv_job = self.client.load_table_from_file(
                        handle,
                        staging_table,
                        job_config=bigquery.LoadJobConfig(
                            source_format=bigquery.SourceFormat.CSV,
                            write_disposition="WRITE_APPEND",
                            schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
                        ),
                    )
                    csv_job.result()

        logger.info("Loaded %d rows to %s", len(staged_df), staging_table)
        return staging_table

    def move_to_production(self, staging_table: str, prod_table: str, key_column: str = "customer_id") -> None:
        """Deduplicate staging rows and execute an idempotent BigQuery MERGE into production."""
        safe_prod = _validate_identifier(prod_table, _SAFE_TABLE_RE, "prod_table")
        safe_key = _validate_identifier(key_column, _SAFE_TABLE_RE, "key_column")
        prod_fqn = f"{self.project_id}.{self.dataset_id}.{safe_prod}"

        create_query = f"CREATE TABLE IF NOT EXISTS `{prod_fqn}` AS SELECT * FROM `{staging_table}` WHERE 1=0"
        self.client.query(create_query).result()

        merge_query = f"""
        MERGE INTO `{prod_fqn}` T
        USING (
            SELECT *,
            ROW_NUMBER() OVER (PARTITION BY {safe_key} ORDER BY processed_timestamp DESC) AS rn
            FROM `{staging_table}`
        ) S
        ON T.{safe_key} = S.{safe_key}
        WHEN MATCHED AND S.rn = 1 THEN
            UPDATE SET
                first_name = S.first_name,
                last_name = S.last_name,
                email = S.email,
                registration_date = S.registration_date,
                country = S.country,
                processed_timestamp = S.processed_timestamp,
                source_file = S.source_file,
                batch_id = S.batch_id
        WHEN NOT MATCHED BY TARGET AND S.rn = 1 THEN
            INSERT (
                customer_id, first_name, last_name, email,
                registration_date, country, processed_timestamp,
                source_file, batch_id
            )
            VALUES (
                S.customer_id, S.first_name, S.last_name, S.email,
                S.registration_date, S.country, S.processed_timestamp,
                S.source_file, S.batch_id
            )
        """
        self.client.query(merge_query).result()
        self.client.query(f"TRUNCATE TABLE `{staging_table}`").result()
        logger.info("Merged %s into %s and cleared staging", staging_table, prod_fqn)


def parse_dataframe(content_str: str, file_ext: str) -> pd.DataFrame:
    """Parse UTF-8 CSV, JSON array, or NDJSON text into a DataFrame."""
    if file_ext == ".csv":
        return pd.read_csv(StringIO(content_str))
    try:
        return pd.read_json(StringIO(content_str), lines=True)
    except ValueError:
        return pd.read_json(StringIO(content_str))


def process_file(
    event: Dict[str, Any],
    context: Any = None,
    storage_client: Any = None,
    loader: Optional[BigQueryLoader] = None,
) -> Dict[str, Any]:
    """GCS Cloud Function entrypoint orchestrating validation, reconciliation, BigQuery MERGE, and DLQ archival."""
    bucket_name = str(event.get("bucket", ""))
    file_name = str(event.get("name", ""))

    if file_name.endswith(".keep"):
        return {"status": "skipped", "reason": "placeholder_file", "file": file_name}

    base_file_name = _validate_gcs_input_path(file_name)
    file_ext = Path(base_file_name).suffix.lower()
    if file_ext not in {".csv", ".json", ".jsonl", ".ndjson"}:
        raise ValueError(f"Unsupported file type '{file_ext}' for '{base_file_name}'.")

    gcs = storage_client or get_storage_client()
    bucket = gcs.bucket(bucket_name)
    blob = bucket.blob(file_name)
    if not blob.exists():
        raise FileNotFoundError(f"GCS object not found: gs://{bucket_name}/{file_name}")

    content_bytes = blob.download_as_string()
    content_str = content_bytes.decode("utf-8")
    df = parse_dataframe(content_str, file_ext)

    for col in ("registration_date", "order_date", "delivery_date"):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    validator = DataValidator()
    transformer = DataTransformer()
    expected_schema = {
        "customer_id": "string",
        "first_name": "string",
        "last_name": "string",
        "email": "string",
        "registration_date": "datetime",
        "country": "string",
    }
    quality_rules = [
        {"column": "customer_id", "rule": "not_null", "severity": "error"},
        {"column": "email", "rule": "email_format", "severity": "warning"},
        {"column": "first_name", "rule": "not_null", "severity": "warning"},
        {"column": "country", "rule": "not_null", "severity": "warning"},
    ]

    try:
        validator.validate_schema(df, expected_schema)
        df = transformer.clean_data(df)
        strict_mode = os.getenv("STRICT_MODE", "false").lower() == "true"
        is_valid, errors, warnings = validator.validate_data_quality(df, quality_rules, strict_mode=strict_mode)
        if not is_valid:
            raise ValueError(f"Data quality validation failed: {errors}")

        def normalize_names(frame: pd.DataFrame) -> pd.DataFrame:
            out = frame.copy()
            out["first_name"] = out["first_name"].astype(str).str.strip().str.upper()
            out["last_name"] = out["last_name"].astype(str).str.strip().str.upper()
            return out

        df = transformer.transform_data(df, [normalize_names])
        reconciliation = compute_reconciliation_report(df, batch_id=base_file_name)

        bq_loader = loader or BigQueryLoader(
            os.getenv("PROJECT_ID", ""),
            os.getenv("DATASET_ID", ""),
        )
        raw_table = re.sub(r"[^A-Za-z0-9_]", "_", Path(base_file_name).stem)
        staging_table = bq_loader.load_to_staging(df, raw_table, source_file=file_name)
        bq_loader.move_to_production(staging_table, f"prod_{raw_table}")

        processed_name = file_name.replace("input/", "processed/", 1)
        bucket.copy_blob(blob, bucket, processed_name)
        blob.delete()

        return {
            "status": "processed",
            "processed_path": processed_name,
            "warnings": warnings,
            "reconciliation": reconciliation,
        }
    except Exception as exc:
        logger.error("Pipeline failed for %s: %s", file_name, exc)
        error_name = file_name.replace("input/", "error/", 1)
        bucket.copy_blob(blob, bucket, error_name)
        error_log_blob = bucket.blob(f"error_logs/{base_file_name}.error.json")
        error_log_blob.upload_from_string(
            json.dumps(
                {
                    "file_name": file_name,
                    "error": str(exc),
                    "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                }
            ),
            content_type="application/json",
        )
        raise
