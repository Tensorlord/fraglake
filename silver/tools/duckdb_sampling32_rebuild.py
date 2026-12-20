#!/usr/bin/env python3
"""Memory-efficient DuckDB rebuild for sampling=32 bronze state tables.

This tool rebuilds the existing bronze `player_states` and `team_states`
Delta tables from their current latest snapshots without reparsing demos.

Design goals:
- read source Delta tables directly from the OVH lake (OVH_S3_* environment)
- keep only rows where ``tick % 32 = 0``
- process one active source parquet file at a time
- preserve roughly the same active file count as the source table
- stream DuckDB query results straight into ``write_deltalake()``
- use a shadow-path build followed by optional catalog cutover/rollback
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

import boto3
from botocore.client import BaseClient
from botocore.exceptions import ClientError
import duckdb
from cs_platform_common.lake_access import (
    LakeSettings,
    LakeSettingsError,
    boto3_client_kwargs,
)
from cs_platform_common.lake_access import connect as connect_lake
from cs_platform_common.lake_access import storage_options as lake_storage_options
from cs_platform_common.lake_access import writer_post_commit_properties
from deltalake import DeltaTable, write_deltalake

_HERE = Path(__file__).resolve()
_PROJECT_ROOT = _HERE.parents[1]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))


DEFAULT_TABLES = ("player_states", "team_states")
DEFAULT_SOURCE_ROOT = "s3a://example-legacy-lake-bucket/bronze"
DEFAULT_TARGET_ROOT = "s3a://example-legacy-lake-bucket/bronze_sampling32"
DEFAULT_BUILD_SCHEMA = "bronze_sampling32"
DEFAULT_BACKUP_SCHEMA = "bronze_sampling4_backup"
DEFAULT_TARGET_FILE_SIZE_BYTES = 256 * 1024 * 1024
DEFAULT_MATCH_DATE_PARTITION = ["match_date"]


def _parse_csv(raw: str) -> list[str]:
    return [value.strip() for value in raw.split(",") if value.strip()]


def _parse_iso_date(value: Optional[str], field_name: str) -> Optional[str]:
    if value is None:
        return None
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise ValueError(f"Invalid {field_name}='{value}'. Expected YYYY-MM-DD.") from exc


def _parse_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"Cannot parse boolean value from '{value}'")


def _normalize_s3_uri(uri: str) -> str:
    normalized = uri.strip()
    if normalized.startswith("s3a://"):
        return f"s3://{normalized[6:]}"
    return normalized


def _sql_quote(value: Any) -> str:
    return str(value).replace("'", "''")


def _duckdb_scan_uri(uri: str) -> str:
    return _normalize_s3_uri(uri)


def _split_s3_uri(uri: str) -> tuple[str, str]:
    normalized = _normalize_s3_uri(uri)
    if not normalized.startswith("s3://"):
        raise ValueError(f"Unsupported storage URI: {uri}")
    bucket_and_key = normalized[5:]
    bucket, _, key = bucket_and_key.partition("/")
    if not bucket or not key:
        raise ValueError(f"Invalid S3 URI: {uri}")
    return bucket, key


def _extract_match_date_from_uri(uri: str) -> Optional[str]:
    normalized = _normalize_s3_uri(uri)
    match = re.search(r"/match_date=([^/]+)/", normalized)
    if match is None:
        return None
    return match.group(1)


def _disable_external_file_cache(con: duckdb.DuckDBPyConnection) -> None:
    """Avoid DuckDB httpfs cached range reads against remote parquet files."""
    try:
        con.execute("SET enable_external_file_cache=false")
    except Exception:
        # Older DuckDB versions do not expose this setting.
        pass


def create_duckdb_connection(
    *,
    lake_settings: LakeSettings,
    threads: int,
    memory_limit: Optional[str],
    temp_directory: Optional[str],
) -> duckdb.DuckDBPyConnection:
    """Create a DuckDB connection on the shared lake access (OVH Object Storage)."""
    con = connect_lake(
        lake_settings,
        extensions=("delta",),
        threads=threads,
        memory_limit=memory_limit,
        temp_directory=temp_directory,
    )
    _disable_external_file_cache(con)
    return con


def _replace_first_create_table(ddl: str, full_table_name: str) -> str:
    pattern = r"^CREATE TABLE\s+\S+\s+\("
    if re.search(pattern, ddl, flags=re.IGNORECASE | re.MULTILINE) is None:
        raise ValueError("Unable to rewrite CREATE TABLE statement header.")
    return re.sub(
        pattern,
        f"CREATE TABLE {full_table_name} (",
        ddl,
        count=1,
        flags=re.IGNORECASE | re.MULTILINE,
    )


def rewrite_create_table_ddl(ddl: str, full_table_name: str, new_location: str) -> str:
    """Rewrite a SHOW CREATE TABLE payload for a new table name and location."""
    rewritten = _replace_first_create_table(ddl.strip(), full_table_name)
    rewritten = re.sub(
        r"location\s*=\s*'[^']*'",
        f"location = '{new_location}'",
        rewritten,
        count=1,
        flags=re.IGNORECASE,
    )
    return rewritten


def _build_match_date_predicate(day: str) -> str:
    return f"match_date = '{_sql_quote(day)}'"


@dataclass(frozen=True)
class BuildConfig:
    mode: str
    tables: tuple[str, ...]
    build_id: str
    source_root: str
    target_root: str
    match_date_from: Optional[str]
    match_date_to: Optional[str]
    threads: int
    memory_limit: str
    temp_directory: str
    target_file_size_bytes: int
    keep_staging: bool
    dry_run: bool
    lake_settings: LakeSettings
    trino_host: str
    trino_port: int
    trino_user: str
    trino_catalog: str
    source_schema: str
    target_schema: str
    backup_schema: str

    @property
    def storage_options(self) -> dict[str, str]:
        # This tool is the single writer of its shadow build path, hence the
        # explicit unsafe-rename opt-in (OVH has no lock client).
        options = lake_storage_options(self.lake_settings, allow_unsafe_rename=True)
        return options | {"AWS_EC2_METADATA_DISABLED": "true"}

    def source_path(self, table: str) -> str:
        return f"{self.source_root.rstrip('/')}/{table}"

    def build_root(self) -> str:
        return f"{self.target_root.rstrip('/')}/builds/{self.build_id}"

    def final_path(self, table: str) -> str:
        return f"{self.build_root()}/{table}"

    def staging_root(self, table: str) -> str:
        return f"{self.build_root()}/staging/{table}"

    def staging_day_path(self, table: str, day: str) -> str:
        return f"{self.staging_root(table)}/{day}"

    def manifest_root(self, table: str) -> str:
        return f"{self.build_root()}/manifests/{table}"

    def manifest_path(self, table: str, day: str) -> str:
        return f"{self.manifest_root(table)}/{day}.json"


class TrinoHTTPError(RuntimeError):
    """Raised when Trino returns an error for a SQL statement."""


class TrinoStatementRunner:
    """Small Trino HTTP client for DDL cutover/rollback operations."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        user: str,
        catalog: str,
        schema: str,
        http_scheme: str = "http",
        requests_module: Any | None = None,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.catalog = catalog
        self.schema = schema
        self.http_scheme = http_scheme
        self._requests = requests_module

    @property
    def requests(self) -> Any:
        if self._requests is not None:
            return self._requests
        import requests  # imported lazily to keep the tool lightweight in tests

        self._requests = requests
        return self._requests

    @property
    def statement_url(self) -> str:
        return f"{self.http_scheme}://{self.host}:{self.port}/v1/statement"

    def _headers(self) -> dict[str, str]:
        return {
            "X-Trino-User": self.user,
            "X-Trino-Catalog": self.catalog,
            "X-Trino-Schema": self.schema,
        }

    def execute(self, sql: str) -> list[dict[str, Any]]:
        statement = sql.strip()
        if not statement:
            return []
        response = self.requests.post(
            self.statement_url,
            data=statement.encode("utf-8"),
            headers=self._headers(),
            timeout=60,
        )
        response.raise_for_status()
        payload = response.json()
        rows: list[dict[str, Any]] = []

        while True:
            error = payload.get("error")
            if error:
                raise TrinoHTTPError(str(error))

            columns = [column["name"] for column in payload.get("columns", []) or []]
            for row in payload.get("data", []) or []:
                rows.append({name: value for name, value in zip(columns, row)})

            next_uri = payload.get("nextUri")
            if not next_uri:
                break
            follow_up = self.requests.get(next_uri, headers=self._headers(), timeout=60)
            follow_up.raise_for_status()
            payload = follow_up.json()

        return rows

    def fetch_one(self, sql: str) -> Optional[dict[str, Any]]:
        rows = self.execute(sql)
        return rows[0] if rows else None


class Sampling32Rebuilder:
    """Orchestrates build, validation, cutover, and rollback."""

    def __init__(
        self,
        config: BuildConfig,
        *,
        con: Any,
        s3_client: BaseClient,
        trino_runner: Optional[TrinoStatementRunner] = None,
    ):
        self.config = config
        self.con = con
        self.s3_client = s3_client
        self.trino_runner = trino_runner
        self._source_file_cache: dict[str, list[str]] = {}

    def delta_table_exists(self, uri: str) -> bool:
        return DeltaTable.is_deltatable(_normalize_s3_uri(uri), storage_options=self.config.storage_options)

    def clear_prefix(self, uri: str) -> None:
        bucket, key_prefix = _split_s3_uri(uri)
        paginator = self.s3_client.get_paginator("list_objects_v2")
        to_delete: list[dict[str, str]] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=key_prefix.rstrip("/") + "/"):
            for obj in page.get("Contents", []) or []:
                to_delete.append({"Key": obj["Key"]})
                if len(to_delete) == 1000:
                    self.s3_client.delete_objects(Bucket=bucket, Delete={"Objects": to_delete})
                    to_delete = []
        if to_delete:
            self.s3_client.delete_objects(Bucket=bucket, Delete={"Objects": to_delete})

    def write_delta(
        self,
        uri: str,
        reader: Any,
        *,
        mode: str,
        partition_by: Optional[list[str]] = None,
        predicate: Optional[str] = None,
    ) -> None:
        write_deltalake(
            uri,
            reader,
            mode=mode,
            partition_by=partition_by,
            predicate=predicate,
            storage_options=self.config.storage_options,
            schema_mode="merge",
            target_file_size=self.config.target_file_size_bytes,
            post_commithook_properties=writer_post_commit_properties(),
        )

    def _is_day_in_window(self, day: str) -> bool:
        if self.config.match_date_from and day < self.config.match_date_from:
            return False
        if self.config.match_date_to and day > self.config.match_date_to:
            return False
        return True

    def _date_window_sql(self, column_name: str = "match_date") -> str:
        clauses: list[str] = []
        if self.config.match_date_from:
            clauses.append(f"CAST({column_name} AS VARCHAR) >= '{_sql_quote(self.config.match_date_from)}'")
        if self.config.match_date_to:
            clauses.append(f"CAST({column_name} AS VARCHAR) <= '{_sql_quote(self.config.match_date_to)}'")
        return " AND ".join(clauses)

    def _list_active_delta_file_uris(self, uri: str) -> list[str]:
        table = DeltaTable(_normalize_s3_uri(uri), storage_options=self.config.storage_options)
        return sorted(_normalize_s3_uri(file_uri) for file_uri in table.file_uris())

    def _group_file_uris_by_day(self, file_uris: Iterable[str]) -> dict[str, list[str]]:
        grouped: dict[str, list[str]] = {}
        for file_uri in sorted(file_uris):
            day = _extract_match_date_from_uri(file_uri)
            if not day or not self._is_day_in_window(day):
                continue
            grouped.setdefault(day, []).append(file_uri)
        return grouped

    def _read_json_object(self, uri: str) -> Optional[dict[str, Any]]:
        bucket, key = _split_s3_uri(uri)
        try:
            response = self.s3_client.get_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            error_code = str(exc.response.get("Error", {}).get("Code", ""))
            if error_code in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise
        body = response["Body"].read()
        if not body:
            return None
        return json.loads(body.decode("utf-8"))

    def _write_json_object(self, uri: str, payload: Mapping[str, Any]) -> None:
        bucket, key = _split_s3_uri(uri)
        self.s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
            ContentType="application/json",
        )

    def list_source_file_uris(self, table: str) -> list[str]:
        cached = self._source_file_cache.get(table)
        if cached is None:
            cached = self._list_active_delta_file_uris(self.config.source_path(table))
            self._source_file_cache[table] = cached
        return list(cached)

    def list_target_file_uris(self, table: str) -> list[str]:
        target_path = self.config.final_path(table)
        if not self.delta_table_exists(target_path):
            return []
        return self._list_active_delta_file_uris(target_path)

    def list_source_files_by_day(self, table: str) -> dict[str, list[str]]:
        return self._group_file_uris_by_day(self.list_source_file_uris(table))

    def list_target_files_by_day(self, table: str) -> dict[str, list[str]]:
        return self._group_file_uris_by_day(self.list_target_file_uris(table))

    def load_day_manifest(self, table: str, day: str) -> list[str]:
        payload = self._read_json_object(self.config.manifest_path(table, day))
        if not isinstance(payload, Mapping):
            return []
        values = payload.get("processed_source_files")
        if not isinstance(values, list):
            return []
        return sorted({str(value) for value in values})

    def save_day_manifest(self, table: str, day: str, processed_source_files: Iterable[str]) -> None:
        payload = {
            "table": table,
            "match_date": day,
            "processed_source_files": sorted({str(value) for value in processed_source_files}),
            "updated_at": datetime.now(UTC).isoformat(),
        }
        self._write_json_object(self.config.manifest_path(table, day), payload)

    def mark_file_processed(self, table: str, day: str, source_file_uri: str, processed_source_files: set[str]) -> list[str]:
        processed_source_files.add(source_file_uri)
        processed = sorted(processed_source_files)
        self.save_day_manifest(table, day, processed)
        return processed

    def build_file_sql(self, source_file_uri: str) -> str:
        source_uri = _sql_quote(_duckdb_scan_uri(source_file_uri))
        return f"""
SELECT *
FROM read_parquet('{source_uri}')
WHERE mod(CAST(tick AS BIGINT), 32) = 0
""".strip()

    def stream_source_file(self, source_file_uri: str) -> Any:
        sql = self.build_file_sql(source_file_uri)
        return self.con.execute(sql).arrow()

    def list_match_dates(self, table: str) -> list[str]:
        return list(self.list_source_files_by_day(table))

    def describe_work(self, table: str) -> dict[str, Any]:
        files_by_day = self.list_source_files_by_day(table)
        summary: list[dict[str, Any]] = []
        for day, source_files in files_by_day.items():
            summary.append({"match_date": day, "source_file_count": len(source_files)})
        return {"table": table, "days": summary, "day_count": len(summary)}

    def build_day(self, table: str, day: str, source_files: Optional[list[str]] = None) -> dict[str, Any]:
        final_path = self.config.final_path(table)
        day_source_files = list(source_files or self.list_source_files_by_day(table).get(day, []))
        manifest_path = self.config.manifest_path(table, day)
        processed_source_files = set(self.load_day_manifest(table, day))
        target_exists = self.delta_table_exists(final_path)
        if processed_source_files and not target_exists:
            processed_source_files = set()
            if not self.config.dry_run:
                self.save_day_manifest(table, day, [])

        pending_source_files = [file_uri for file_uri in day_source_files if file_uri not in processed_source_files]

        payload = {
            "table": table,
            "match_date": day,
            "source_file_count": len(day_source_files),
            "processed_source_file_count": len(processed_source_files),
            "pending_source_file_count": len(pending_source_files),
            "final_path": final_path,
            "manifest_path": manifest_path,
            "source_files_written": 0,
            "source_files_skipped": len(day_source_files) - len(pending_source_files),
            "written": False,
        }
        if self.config.dry_run:
            return payload

        day_initialized = bool(processed_source_files) and target_exists
        source_files_written = 0
        for source_file_uri in pending_source_files:
            reader = self.stream_source_file(source_file_uri)
            if day_initialized:
                mode = "append"
                predicate = None
            else:
                mode = "overwrite"
                predicate = _build_match_date_predicate(day) if target_exists else None
            self.write_delta(
                final_path,
                reader,
                mode=mode,
                partition_by=list(DEFAULT_MATCH_DATE_PARTITION),
                predicate=predicate,
            )
            day_initialized = True
            target_exists = True
            source_files_written += 1
            processed = self.mark_file_processed(table, day, source_file_uri, processed_source_files)
            payload["processed_source_file_count"] = len(processed)

        if source_files_written == 0:
            return payload

        payload["written"] = True
        payload["source_files_written"] = source_files_written
        return payload

    def build_table(self, table: str) -> dict[str, Any]:
        files_by_day = self.list_source_files_by_day(table)
        results = [self.build_day(table, day, source_files=files_by_day[day]) for day in files_by_day]
        return {
            "table": table,
            "days_processed": len(results),
            "source_file_count": sum(len(files) for files in files_by_day.values()),
            "source_files_written": sum(int(result["source_files_written"]) for result in results),
            "results": results,
        }

    def build(self) -> dict[str, Any]:
        return {
            "mode": "build",
            "build_strategy": "source_file",
            "tables": [self.build_table(table) for table in self.config.tables],
        }

    def _count_scalar(self, sql: str) -> int:
        row = self.con.execute(sql).fetchone()
        return int(row[0]) if row else 0

    def validate_table(self, table: str) -> dict[str, Any]:
        source_path = _sql_quote(_duckdb_scan_uri(self.config.source_path(table)))
        target_path = _sql_quote(_duckdb_scan_uri(self.config.final_path(table)))
        source_files_by_day = self.list_source_files_by_day(table)
        target_exists = self.delta_table_exists(self.config.final_path(table))
        target_files_by_day = self.list_target_files_by_day(table) if target_exists else {}
        source_file_count = sum(len(files) for files in source_files_by_day.values())
        target_file_count = sum(len(files) for files in target_files_by_day.values())
        per_day_file_mismatches = []
        for day in sorted(set(source_files_by_day) | set(target_files_by_day)):
            source_count = len(source_files_by_day.get(day, []))
            target_count = len(target_files_by_day.get(day, []))
            if source_count != target_count:
                per_day_file_mismatches.append(
                    {"match_date": day, "source_file_count": source_count, "target_file_count": target_count}
                )

        source_window_sql = self._date_window_sql()
        source_where = ["mod(CAST(tick AS BIGINT), 32) = 0"]
        if source_window_sql:
            source_where.append(source_window_sql)
        source_filter = " AND ".join(source_where)
        target_filter = self._date_window_sql()

        total_source = self._count_scalar(
            f"SELECT COUNT(*) FROM delta_scan('{source_path}') WHERE {source_filter}"
        )
        target_where = f"WHERE {target_filter}" if target_filter else ""
        if target_exists:
            total_target = self._count_scalar(
                f"SELECT COUNT(*) FROM delta_scan('{target_path}') {target_where}"
            )
            residue_where = ["mod(CAST(tick AS BIGINT), 32) <> 0"]
            if target_filter:
                residue_where.append(target_filter)
            residue_target = self._count_scalar(
                f"""
SELECT COUNT(*)
FROM delta_scan('{target_path}')
WHERE {" AND ".join(residue_where)}
"""
            )
        else:
            total_target = 0
            residue_target = 0

        if target_exists:
            per_day_rows = self.con.execute(
                f"""
WITH source_counts AS (
    SELECT CAST(match_date AS VARCHAR) AS match_date, COUNT(*) AS source_count
    FROM delta_scan('{source_path}')
    WHERE {source_filter}
    GROUP BY 1
),
target_counts AS (
    SELECT CAST(match_date AS VARCHAR) AS match_date, COUNT(*) AS target_count
    FROM delta_scan('{target_path}')
    {target_where}
    GROUP BY 1
)
SELECT
    COALESCE(s.match_date, t.match_date) AS match_date,
    COALESCE(s.source_count, 0) AS source_count,
    COALESCE(t.target_count, 0) AS target_count
FROM source_counts s
FULL OUTER JOIN target_counts t
    ON s.match_date = t.match_date
ORDER BY 1
"""
            ).fetchall()
        else:
            per_day_rows = self.con.execute(
                f"""
SELECT CAST(match_date AS VARCHAR) AS match_date, COUNT(*) AS source_count, 0 AS target_count
FROM delta_scan('{source_path}')
WHERE {source_filter}
GROUP BY 1
ORDER BY 1
"""
            ).fetchall()
        per_day_mismatches = [
            {"match_date": row[0], "source_count": int(row[1]), "target_count": int(row[2])}
            for row in per_day_rows
            if int(row[1]) != int(row[2])
        ]

        if target_exists:
            per_map_rows = self.con.execute(
                f"""
WITH source_counts AS (
    SELECT
        CAST(match_date AS VARCHAR) AS match_date,
        CAST(match_id AS BIGINT) AS match_id,
        CAST(map_partition AS BIGINT) AS map_partition,
        COUNT(*) AS source_count
    FROM delta_scan('{source_path}')
    WHERE {source_filter}
    GROUP BY 1, 2, 3
),
target_counts AS (
    SELECT
        CAST(match_date AS VARCHAR) AS match_date,
        CAST(match_id AS BIGINT) AS match_id,
        CAST(map_partition AS BIGINT) AS map_partition,
        COUNT(*) AS target_count
    FROM delta_scan('{target_path}')
    {target_where}
    GROUP BY 1, 2, 3
)
SELECT
    COALESCE(s.match_date, t.match_date) AS match_date,
    COALESCE(s.match_id, t.match_id) AS match_id,
    COALESCE(s.map_partition, t.map_partition) AS map_partition,
    COALESCE(s.source_count, 0) AS source_count,
    COALESCE(t.target_count, 0) AS target_count
FROM source_counts s
FULL OUTER JOIN target_counts t
    ON s.match_date = t.match_date
   AND s.match_id = t.match_id
   AND s.map_partition = t.map_partition
WHERE COALESCE(s.source_count, 0) <> COALESCE(t.target_count, 0)
ORDER BY 1, 2, 3
"""
            ).fetchall()
        else:
            per_map_rows = self.con.execute(
                f"""
SELECT
    CAST(match_date AS VARCHAR) AS match_date,
    CAST(match_id AS BIGINT) AS match_id,
    CAST(map_partition AS BIGINT) AS map_partition,
    COUNT(*) AS source_count,
    0 AS target_count
FROM delta_scan('{source_path}')
WHERE {source_filter}
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""
            ).fetchall()
        per_map_mismatch_count = len(per_map_rows)
        per_map_sample = [
            {
                "match_date": row[0],
                "match_id": int(row[1]),
                "map_partition": int(row[2]),
                "source_count": int(row[3]),
                "target_count": int(row[4]),
            }
            for row in per_map_rows[:25]
        ]

        ok = (
            target_exists
            and source_file_count == target_file_count
            and not per_day_file_mismatches
            and total_source == total_target
            and residue_target == 0
            and not per_day_mismatches
            and per_map_mismatch_count == 0
        )
        return {
            "table": table,
            "target_exists": target_exists,
            "source_file_count": source_file_count,
            "target_file_count": target_file_count,
            "per_day_file_mismatches": per_day_file_mismatches,
            "source_total": total_source,
            "target_total": total_target,
            "target_residue_count": residue_target,
            "per_day_mismatches": per_day_mismatches,
            "per_map_mismatch_count": per_map_mismatch_count,
            "per_map_mismatch_sample": per_map_sample,
            "ok": ok,
        }

    def validate(self) -> dict[str, Any]:
        results = [self.validate_table(table) for table in self.config.tables]
        return {"mode": "validate", "ok": all(result["ok"] for result in results), "tables": results}

    def _require_trino(self) -> TrinoStatementRunner:
        if self.trino_runner is None:
            raise RuntimeError("Trino runner is required for cutover/rollback mode.")
        return self.trino_runner

    def _qualified_name(self, schema: str, table: str) -> str:
        return f"{self.config.trino_catalog}.{schema}.{table}"

    def show_create_table(self, schema: str, table: str) -> str:
        runner = self._require_trino()
        row = runner.fetch_one(f"SHOW CREATE TABLE {self._qualified_name(schema, table)}")
        if not row:
            raise RuntimeError(f"SHOW CREATE TABLE returned no rows for {schema}.{table}")
        for key, value in row.items():
            if str(key).lower().replace(" ", "_") in {"create_table", "createtable"}:
                return str(value)
        return str(next(iter(row.values())))

    def _ensure_schema(self, schema: str) -> None:
        runner = self._require_trino()
        runner.execute(f"CREATE SCHEMA IF NOT EXISTS {self.config.trino_catalog}.{schema}")

    def _create_table_from_ddl(self, full_table_name: str, ddl: str) -> None:
        runner = self._require_trino()
        runner.execute(f"DROP TABLE IF EXISTS {full_table_name}")
        runner.execute(ddl)

    def cutover(self) -> dict[str, Any]:
        runner = self._require_trino()
        self._ensure_schema(self.config.target_schema)
        self._ensure_schema(self.config.backup_schema)
        results: list[dict[str, Any]] = []

        for table in self.config.tables:
            source_ddl = self.show_create_table(self.config.source_schema, table)
            shadow_full_name = self._qualified_name(self.config.target_schema, table)
            backup_full_name = self._qualified_name(self.config.backup_schema, table)
            source_full_name = self._qualified_name(self.config.source_schema, table)

            backup_ddl = rewrite_create_table_ddl(source_ddl, backup_full_name, self.config.source_path(table))
            shadow_ddl = rewrite_create_table_ddl(source_ddl, shadow_full_name, self.config.final_path(table))
            source_shadow_ddl = rewrite_create_table_ddl(source_ddl, source_full_name, self.config.final_path(table))

            self._create_table_from_ddl(backup_full_name, backup_ddl)
            self._create_table_from_ddl(shadow_full_name, shadow_ddl)
            self._create_table_from_ddl(source_full_name, source_shadow_ddl)
            results.append({"table": table, "backup_table": backup_full_name, "shadow_table": shadow_full_name})

        return {"mode": "cutover", "tables": results, "executed": True}

    def rollback(self) -> dict[str, Any]:
        results: list[dict[str, Any]] = []
        for table in self.config.tables:
            backup_ddl = self.show_create_table(self.config.backup_schema, table)
            source_full_name = self._qualified_name(self.config.source_schema, table)
            restored_ddl = rewrite_create_table_ddl(
                backup_ddl,
                source_full_name,
                self.config.source_path(table),
            )
            self._create_table_from_ddl(source_full_name, restored_ddl)
            results.append({"table": table, "restored_table": source_full_name})
        return {"mode": "rollback", "tables": results, "executed": True}


def _default_build_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def parse_args(argv: Optional[Iterable[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["build", "validate", "cutover", "rollback"], required=True)
    parser.add_argument("--tables", default=",".join(DEFAULT_TABLES))
    parser.add_argument("--build-id", default=_default_build_id())
    parser.add_argument("--source-root", default=DEFAULT_SOURCE_ROOT)
    parser.add_argument("--target-root", default=DEFAULT_TARGET_ROOT)
    parser.add_argument("--match-date-from")
    parser.add_argument("--match-date-to")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument("--temp-directory", required=True)
    parser.add_argument("--target-file-size-bytes", type=int, default=DEFAULT_TARGET_FILE_SIZE_BYTES)
    parser.add_argument("--keep-staging", default="false")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--trino-host", default=os.getenv("TRINO_HOST", "localhost"))
    parser.add_argument("--trino-port", type=int, default=int(os.getenv("TRINO_PORT", "8088")))
    parser.add_argument("--trino-user", default=os.getenv("TRINO_USER", "trino"))
    parser.add_argument("--trino-catalog", default=os.getenv("TRINO_CATALOG", "main"))
    parser.add_argument("--source-schema", default=os.getenv("TRINO_SOURCE_SCHEMA", "bronze"))
    parser.add_argument("--target-schema", default=os.getenv("TRINO_TARGET_SCHEMA", DEFAULT_BUILD_SCHEMA))
    parser.add_argument("--backup-schema", default=os.getenv("TRINO_BACKUP_SCHEMA", DEFAULT_BACKUP_SCHEMA))
    return parser.parse_args(list(argv) if argv is not None else None)


def build_config_from_args(args: argparse.Namespace, lake_settings: LakeSettings) -> BuildConfig:
    match_date_from = _parse_iso_date(args.match_date_from, "match_date_from")
    match_date_to = _parse_iso_date(args.match_date_to, "match_date_to")
    if match_date_from and match_date_to and match_date_from > match_date_to:
        raise ValueError("match_date_from cannot be greater than match_date_to")
    temp_directory = Path(args.temp_directory).expanduser().resolve()
    temp_directory.mkdir(parents=True, exist_ok=True)

    return BuildConfig(
        mode=args.mode,
        tables=tuple(_parse_csv(args.tables)),
        build_id=args.build_id,
        source_root=args.source_root.rstrip("/"),
        target_root=args.target_root.rstrip("/"),
        match_date_from=match_date_from,
        match_date_to=match_date_to,
        threads=max(1, int(args.threads)),
        memory_limit=str(args.memory_limit),
        temp_directory=str(temp_directory),
        target_file_size_bytes=max(1, int(args.target_file_size_bytes)),
        keep_staging=_parse_bool(args.keep_staging),
        dry_run=bool(args.dry_run),
        lake_settings=lake_settings,
        trino_host=str(args.trino_host),
        trino_port=int(args.trino_port),
        trino_user=str(args.trino_user),
        trino_catalog=str(args.trino_catalog),
        source_schema=str(args.source_schema),
        target_schema=str(args.target_schema),
        backup_schema=str(args.backup_schema),
    )


def create_s3_client(config: BuildConfig) -> BaseClient:
    return boto3.client("s3", **boto3_client_kwargs(config.lake_settings))


def main(argv: Optional[Iterable[str]] = None) -> int:
    args = parse_args(argv)
    try:
        lake_settings = LakeSettings.from_environment()
    except LakeSettingsError as exc:
        # The message names the variable, never a value.
        print(f"ERROR: lake settings are not configured: {exc}", file=sys.stderr)
        return 2
    config = build_config_from_args(args, lake_settings)
    con = create_duckdb_connection(
        lake_settings=config.lake_settings,
        threads=config.threads,
        memory_limit=config.memory_limit,
        temp_directory=config.temp_directory,
    )
    s3_client = create_s3_client(config)
    trino_runner = None
    if config.mode in {"cutover", "rollback"}:
        trino_runner = TrinoStatementRunner(
            host=config.trino_host,
            port=config.trino_port,
            user=config.trino_user,
            catalog=config.trino_catalog,
            schema=config.source_schema,
        )
    rebuilder = Sampling32Rebuilder(
        config,
        con=con,
        s3_client=s3_client,
        trino_runner=trino_runner,
    )

    try:
        if config.mode == "build":
            payload = rebuilder.build()
        elif config.mode == "validate":
            payload = rebuilder.validate()
        elif config.mode == "cutover":
            payload = rebuilder.cutover()
        elif config.mode == "rollback":
            payload = rebuilder.rollback()
        else:  # pragma: no cover - guarded by argparse
            raise ValueError(f"Unsupported mode: {config.mode}")
    finally:
        close = getattr(con, "close", None)
        if callable(close):
            close()

    print(json.dumps(payload, indent=2, sort_keys=True))
    if config.mode == "validate" and not payload.get("ok", False):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
