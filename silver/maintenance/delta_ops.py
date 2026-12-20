"""Reusable object-storage/Delta plumbing for silver-layer maintenance tasks.

Kept generic across the epic siblings (vacuum, table-property changes,
compaction) so each task's driver script stays a thin CLI over these
functions instead of re-deriving S3-client / DeltaTable / duckdb wiring.

The S3 client arguments, the DuckDB connection (secret DDL, TLS always on) and
the delta-rs storage options all come from ``cs_platform_common.lake_access``;
this module builds none of them itself.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

import boto3
import duckdb
import pyarrow as pa
from cs_platform_common.lake_access import (
    LakeSettings,
    RedactedOptions,
    boto3_client_kwargs,
)
from cs_platform_common.lake_access import connect as connect_lake
from cs_platform_common.lake_access import maintenance_storage_options, writer_post_commit_properties
from deltalake import DeltaTable


class DeltaStorageConfig(Protocol):
    """Structural type for the lake settings that the helpers in this module
    actually consume.

    The backend-neutral adapter in :mod:`silver.maintenance.delta_backend`
    satisfies this shape without an explicit inheritance relationship. Members
    are declared as read-only properties because the adapter exposes them as
    properties and because frozen dataclass fields satisfy a property-shaped
    Protocol member for both type checkers and duck typing.
    """

    @property
    def settings(self) -> LakeSettings: ...

    @property
    def bucket(self) -> str: ...

    def storage_options(self) -> RedactedOptions: ...


@dataclass(frozen=True)
class TableInventory:
    """Physical-vs-Delta-active snapshot for one silver table."""

    table: str
    version: int
    physical_file_count: int
    physical_bytes: int
    active_file_count: int
    active_bytes: int
    delta_log_bytes: int
    row_count: int

    @property
    def orphan_bytes(self) -> int:
        return self.physical_bytes - self.active_bytes

    def to_dict(self) -> dict:
        return {
            "table": self.table,
            "version": self.version,
            "physical_file_count": self.physical_file_count,
            "physical_bytes": self.physical_bytes,
            "active_file_count": self.active_file_count,
            "active_bytes": self.active_bytes,
            "delta_log_bytes": self.delta_log_bytes,
            "row_count": self.row_count,
            "orphan_bytes": self.orphan_bytes,
        }


def build_s3_client(config: DeltaStorageConfig):
    """boto3 S3 client for the lake (SigV4, path style), for raw object listing."""
    return boto3.client("s3", **boto3_client_kwargs(config.settings))


def build_duckdb_connection(config: DeltaStorageConfig) -> duckdb.DuckDBPyConnection:
    """duckdb connection with the delta + httpfs extensions loaded and the S3
    secret registered, for real row-count verification (delta_scan actually
    reads parquet footers off storage -- not just Delta-log metadata)."""
    return connect_lake(config.settings, extensions=("delta",))


def list_silver_tables(s3_client, config: DeltaStorageConfig, root: str = "silver") -> list[str]:
    """Every top-level table directory under `<root>/` in the bucket."""
    prefix = f"{root}/"
    paginator = s3_client.get_paginator("list_objects_v2")
    tables: list[str] = []
    for page in paginator.paginate(Bucket=config.bucket, Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            tables.append(cp["Prefix"].removeprefix(prefix).rstrip("/"))
    return sorted(tables)


def table_prefix(table: str, root: str = "silver") -> str:
    return f"{root}/{table}/"


def table_uri(config: DeltaStorageConfig, table: str, root: str = "silver") -> str:
    return f"s3://{config.bucket}/{table_prefix(table, root)}"


def open_delta_table(config: DeltaStorageConfig, table: str, root: str = "silver") -> DeltaTable:
    """Open a table for maintenance, with the long request timeout: a compaction or vacuum commit
    deletes expired log files whatever its post-commit properties say."""
    return DeltaTable(
        table_uri(config, table, root),
        storage_options=maintenance_storage_options(config.storage_options()),
    )


def physical_object_counts(s3_client, config: DeltaStorageConfig, table: str, root: str = "silver") -> tuple[int, int, int]:
    """(parquet_file_count, parquet_bytes, delta_log_bytes) from a raw S3 listing."""
    prefix = table_prefix(table, root)
    paginator = s3_client.get_paginator("list_objects_v2")
    parquet_n = parquet_b = log_b = 0
    for page in paginator.paginate(Bucket=config.bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key, size = obj["Key"], obj["Size"]
            if "/_delta_log/" in key:
                log_b += size
            elif key.endswith(".parquet"):
                parquet_n += 1
                parquet_b += size
    return parquet_n, parquet_b, log_b


def active_file_stats(dt: DeltaTable) -> tuple[int, int]:
    """(active_file_count, active_bytes) from the Delta add-actions (arro3 table
    in deltalake 1.6.0 -- must wrap with pa.table() before .column())."""
    adds = pa.table(dt.get_add_actions(flatten=True))
    active_n = adds.num_rows
    active_b = sum(v for v in adds.column("size_bytes").to_pylist() if v)
    return active_n, active_b


def row_count_via_duckdb(con: duckdb.DuckDBPyConnection, config: DeltaStorageConfig, table: str, root: str = "silver") -> int:
    """Actual row count by reading the live parquet files through delta_scan --
    exercises real storage reads (not just Delta-log stats), so a file that was
    wrongly vacuumed away shows up as a read failure or a count drop."""
    uri = table_uri(config, table, root)
    (n,) = con.execute(f"SELECT COUNT(*) FROM delta_scan('{uri}')").fetchone()
    return int(n)


def capture_inventory(
    s3_client,
    con: duckdb.DuckDBPyConnection,
    config: DeltaStorageConfig,
    table: str,
    root: str = "silver",
) -> TableInventory:
    """Full physical-vs-active-vs-row-count snapshot for one table."""
    parquet_n, parquet_b, log_b = physical_object_counts(s3_client, config, table, root)
    dt = open_delta_table(config, table, root)
    active_n, active_b = active_file_stats(dt)
    row_count = row_count_via_duckdb(con, config, table, root)
    return TableInventory(
        table=table,
        version=dt.version(),
        physical_file_count=parquet_n,
        physical_bytes=parquet_b,
        active_file_count=active_n,
        active_bytes=active_b,
        delta_log_bytes=log_b,
        row_count=row_count,
    )


def dry_run_vacuum(dt: DeltaTable, retention_hours: int, full: bool) -> list[str]:
    """List of files vacuum WOULD remove, without deleting anything."""
    return dt.vacuum(retention_hours=retention_hours, dry_run=True, full=full)


def run_vacuum(dt: DeltaTable, retention_hours: int, full: bool) -> list[str]:
    """Actually delete orphaned files. Returns the list of removed paths."""
    return dt.vacuum(
        retention_hours=retention_hours,
        dry_run=False,
        full=full,
        post_commithook_properties=writer_post_commit_properties(),
    )
