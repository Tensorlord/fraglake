# Referenced by: future gold dbt-duckdb models and duckdb_runner.py (wired in subsequent tasks).
"""
gold_pipeline/duckdb_paths.py
------------------------------
Minimal env-driven path helper for the DuckDB gold writer.

All paths are resolved from environment variables so no paths are
hard-coded in model or runner code.  Import and call ``gold_delta_path()``
to build a fully qualified ``s3://...`` path for a gold Delta table.

Environment variables
---------------------
OVH_S3_BUCKET        Required bucket name from the shared lake contract.
GOLD_PREFIX          Key prefix inside the bucket for gold tables
                     (default: warehouse/gold).
GOLD_V2_PREFIX       Key prefix inside the bucket for gold_v2 tables
                     (default: warehouse/gold_v2). Parallel prefix, DD18 —
                     legacy warehouse/gold/ is FROZEN (ML reads it directly).
GOLD_V2_BUCKET       Optional bucket override for gold_v2 writes. Without it
                     gold_v2 uses OVH_S3_BUCKET (required, no literal default).
SILVER_PREFIX        Key prefix inside the OVH_S3_BUCKET bucket for silver tables
                     (default: silver). The one place gold reads it from; the
                     dbt side is the `silver_path` meta of
                     models/sources/silver.yml (same env var, same default).
S3_BRONZE_PREFIX     Key prefix for bronze tables; exposed here so models
                     that need to reference bronze paths can import a single
                     source of truth (default: bronze).
DELTA_PARTITION_BY   Comma-separated partition column(s) for the Delta writer
                     (default: match_date).
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Optional

from cs_platform_common.lake_access import LakeSettings


# ---------------------------------------------------------------------------
# Env-resolved constants
# ---------------------------------------------------------------------------

def _env(key: str, default: str) -> str:
    """Return env var value, falling back to *default*."""
    return os.environ.get(key, default)


def lake_bucket() -> str:
    """OVH bucket that holds the Delta lake."""
    return LakeSettings.from_environment().bucket


def gold_prefix(environ: Mapping[str, str] | None = None) -> str:
    """Key prefix for gold Delta tables inside the bucket.

    ``environ`` defaults to the process environment; a script that was handed its own mapping
    passes it so the prefix follows the same source as its lake settings. The process environment is
    never bound to a local (redaction rule, ``common/src/cs_platform_common/platform_pg.py``).
    """
    return (os.environ if environ is None else environ).get("GOLD_PREFIX", "warehouse/gold").strip("/")


# The gold_v2 write prefix lives ALONGSIDE the frozen
# legacy prefix.
GOLD_V2_DEFAULT_PREFIX = "warehouse/gold_v2"


def gold_v2_bucket() -> str:
    """Bucket for gold_v2 writes (DD18).

    ``GOLD_V2_BUCKET`` when set (a scratch run writes gold_v2 elsewhere), else the
    required ``OVH_S3_BUCKET`` of the shared lake contract. There is no literal
    default: an unset contract fails naming the variable (``LakeSettingsError``).
    """
    return os.environ.get("GOLD_V2_BUCKET", "").strip() or lake_bucket()


def gold_v2_prefix() -> str:
    """Key prefix for gold_v2 Delta tables inside the bucket (parallel to gold)."""
    return _env("GOLD_V2_PREFIX", GOLD_V2_DEFAULT_PREFIX).strip("/")


def silver_bucket() -> str:
    """Bucket that holds the silver Delta tables gold reads (the contract bucket)."""
    return lake_bucket()


def silver_prefix() -> str:
    """Key prefix for silver Delta tables inside the bucket (read side)."""
    return _env("SILVER_PREFIX", "silver").strip("/")


def bronze_prefix() -> str:
    """Key prefix for bronze tables (read-side reference)."""
    return _env("S3_BRONZE_PREFIX", "bronze").strip("/")


def delta_partition_by() -> list[str]:
    """
    Partition column(s) for the Delta writer.

    Returns a list parsed from the comma-separated env var
    ``DELTA_PARTITION_BY`` (default: ``["match_date"]``).
    """
    raw = _env("DELTA_PARTITION_BY", "match_date")
    return [col.strip() for col in raw.split(",") if col.strip()]


# ---------------------------------------------------------------------------
# Path builders
# ---------------------------------------------------------------------------
# S3 scheme note: DuckDB's httpfs extension and the deltalake Python library both
# expect the ``s3://`` scheme.  Trino/Hive connectors expect the ``s3a://`` scheme.
# These are intentionally different — do NOT mix them.
# Gold build paths (this module) always return ``s3://``.  (the
# Trino-materialization macro that used ``s3a://`` — macros/trino_table_properties.sql —
# was retired and deleted; Trino is serving-read-only now.)

def gold_delta_path(table_name: str, *, bucket: Optional[str] = None, prefix: Optional[str] = None) -> str:
    """Return the ``s3://`` path for a gold Delta table.

    Args:
        table_name: Logical table name (e.g. ``"gold_economy_round"``).
        bucket:     Override the bucket from the environment.
        prefix:     Override the key prefix from the environment.

    Returns:
        Fully qualified S3 path, e.g.
        ``"s3://<OVH_S3_BUCKET>/warehouse/gold/gold_economy_round"``.
    """
    b = bucket or lake_bucket()
    p = (prefix or gold_prefix()).strip("/")
    return f"s3://{b}/{p}/{table_name}"


def gold_v2_delta_path(table_name: str, *, bucket: Optional[str] = None, prefix: Optional[str] = None) -> str:
    """Return the ``s3://`` path for a gold_v2 Delta table.

    Args:
        table_name: Logical table name (e.g. ``"fact_player_round"``).
        bucket:     Override the bucket (default: ``gold_v2_bucket()``).
        prefix:     Override the key prefix (default: ``warehouse/gold_v2``).

    Returns:
        Fully qualified S3 path, e.g.
        ``"s3://<OVH_S3_BUCKET>/warehouse/gold_v2/fact_player_round"``.
    """
    b = bucket or gold_v2_bucket()
    p = (prefix or gold_v2_prefix()).strip("/")
    return f"s3://{b}/{p}/{table_name}"


def silver_delta_path(table_name: str, *, bucket: Optional[str] = None, prefix: Optional[str] = None) -> str:
    """Return the ``s3://`` path for a silver Delta table (read side).

    Mirrors the dbt source path of ``models/sources/silver.yml``
    (``delta_scan('<this path>')``); ``tests/test_silver_source_path.py`` pins
    that both resolve the same location.

    Args:
        table_name: Logical table name (e.g. ``"kill_events"``).
        bucket:     Override the bucket (default: ``silver_bucket()``).
        prefix:     Override the key prefix (default: ``silver_prefix()``).

    Returns:
        Fully qualified S3 path, e.g.
        ``"s3://<silver bucket>/<silver prefix>/kill_events"``.
    """
    b = bucket or silver_bucket()
    p = (prefix or silver_prefix()).strip("/")
    return f"s3://{b}/{p}/{table_name}"


def bronze_delta_path(table_name: str, *, bucket: Optional[str] = None, prefix: Optional[str] = None) -> str:
    """Return the ``s3://`` path for a bronze Delta table (read side).

    Args:
        table_name: Logical table name (e.g. ``"kill_events"``).
        bucket:     Override the bucket from the environment.
        prefix:     Override the key prefix from the environment.

    Returns:
        Fully qualified S3 path, e.g.
        ``"s3://<OVH_S3_BUCKET>/bronze/kill_events"``.
    """
    b = bucket or lake_bucket()
    p = (prefix or bronze_prefix()).strip("/")
    return f"s3://{b}/{p}/{table_name}"
