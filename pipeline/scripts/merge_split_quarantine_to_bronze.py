#!/usr/bin/env python3
"""Promote QC-approved (match_id, map_partition) slices from the split quarantine
prefix into the production bronze prefix, idempotently.

The strict split backfill DAG (cs2_demo_processing_split_strict_backfill) writes
its merged output to a quarantine prefix (default ``bronze_split_quarantine/``)
so split-parsed data never enters the production bronze prefix without explicit
approval. This utility moves a QC-approved slice -- one ``(match_id,
map_partition)`` pair -- out of quarantine and into the production bronze
tables.

For every table present in the quarantine prefix (or the ``--table`` scope):

* the exact ``(match_id, map_partition)`` slice is deleted from the production
  table (tolerating a not-yet-existing production table),
* the quarantine rows for that slice are appended to the production table,
* a per-slice audit marker is written to a small Postgres audit table.

The delete-before-append semantics mirror ``parquet_conversion_tasks.py``
(``_delete_bronze_match_slice`` + ``write_deltalake(mode="append")``), making
re-runs idempotent: the slice always ends up as exactly the quarantine rows,
never duplicated.

``--dry-run`` is the DEFAULT: nothing is written (no Delta writes, no
audit rows).  Pass ``--apply`` to actually promote slices.

Refusal semantics (fail-closed): if a requested slice has no quarantine table
behind it (or an explicitly requested ``--table`` has no quarantine Delta
table), the run refuses and exits non-zero rather than silently skipping. A
slice whose quarantine kill events are a game the production bronze already
holds under another (match_id, map_partition) is refused the same way
(``cs_data_pipeline.utils.duplicate_demo_check``), in a dry run too, unless the
slice carries more of its HLTV team names than every holder: it is then promoted
over them, and the outcome's ``landed_over`` names the holders and the silver
dates to rebuild.

Configuration comes from the environment (same names the bronze upload path
uses) with CLI overrides:

* ``S3_BRONZE_PREFIX`` / ``--bronze-prefix``     (VPS: bronze, local:
  bronze_v3)
* ``S3_BRONZE_QUARANTINE_PREFIX`` / ``--quarantine-prefix`` (default
  bronze_split_quarantine)
* ``SPLIT_STRICT_VALIDATION_LOG_TABLE`` / ``--validation-log-table`` -- source
  of approved slices for ``--all-approved``
* ``MERGE_AUDIT_TABLE`` / ``--audit-table`` / ``--skip-audit`` -- audit table
  (default hltv_metadata_bronze.fact_quarantine_merge_audit)

Object-storage access (bucket, endpoint, credentials, region) comes only from the
``OVH_S3_*`` contract through ``cs_platform_common.lake_access`` (see
``docs/development.md#configuration-and-secrets``): no default, no ``--bucket`` override, a missing
variable fails the run with exit code 2 naming it. Postgres reads/audit use ``POSTGRES_*``.

Runs on python with PYTHONUTF8=1 (UTF-8 is the script's
native mode on Python 3). No PYTHONPATH is needed in a repository checkout: the
script puts the monorepo's ``common/src`` on ``sys.path`` itself.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

# Add the pipeline/ directory (this script's parent's parent) to Python path so
# the module stays importable/unit-testable the same way other scripts here are.
# The monorepo's common/src (cs_platform_common) is added too, before the import
# below, so a standalone run needs no PYTHONPATH; where the script is deployed
# without the monorepo layout (Airflow image) the directory is absent and
# cs_platform_common comes from the environment's PYTHONPATH.
_script_dir = Path(__file__).resolve().parent.parent
if str(_script_dir) not in sys.path:
    sys.path.insert(0, str(_script_dir))
_common_src = _script_dir.parent / "common" / "src"
if _common_src.is_dir() and str(_common_src) not in sys.path:
    sys.path.insert(0, str(_common_src))

from cs_platform_common.lake_access import (  # noqa: E402
    LakeSettings,
    boto3_client_kwargs,
    storage_options as lake_storage_options,
    writer_post_commit_properties,
)

LOGGER = logging.getLogger("merge_split_quarantine_to_bronze")

DEFAULT_BRONZE_PREFIX = "bronze_v3"
DEFAULT_QUARANTINE_PREFIX = "bronze_split_quarantine"
DEFAULT_VALIDATION_LOG_TABLE = "hltv_metadata_bronze.fact_demo_split_merge_validation"
DEFAULT_AUDIT_TABLE = "hltv_metadata_bronze.fact_quarantine_merge_audit"

VALID_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

SlicePair = Tuple[int, int]


class MergeRefusedError(RuntimeError):
    """The requested merge is refused (fail-closed): no partial promotion."""


class QuarantineTableMissingError(MergeRefusedError):
    """A quarantine table that a requested slice needs does not exist."""


class DuplicateDemoError(MergeRefusedError):
    """The slice's demo is already landed under another map key."""


class NoSlicesRequestedError(MergeRefusedError):
    """No slices were provided and none could be derived from approvals."""


@dataclass
class MergeConfig:
    bucket: str
    bronze_prefix: str
    quarantine_prefix: str
    slices: List[SlicePair] = field(default_factory=list)
    tables: List[str] = field(default_factory=list)
    dry_run: bool = True
    audit_table: Optional[str] = DEFAULT_AUDIT_TABLE
    validation_log_table: str = DEFAULT_VALIDATION_LOG_TABLE
    storage_options: Mapping[str, str] = field(default_factory=dict)
    lake_settings: Optional[LakeSettings] = None

    def delta_uri(self, prefix: str, table: str) -> str:
        return f"s3://{self.bucket}/{prefix.rstrip('/')}/{table}"

    def prod_uri(self, table: str) -> str:
        return self.delta_uri(self.bronze_prefix, table)

    def quarantine_uri(self, table: str) -> str:
        return self.delta_uri(self.quarantine_prefix, table)


# ---------------------------------------------------------------------------
# Small helpers (mirroring parquet_conversion_tasks.py where noted)
# ---------------------------------------------------------------------------


def setup_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    LOGGER.setLevel(level)
    LOGGER.handlers.clear()
    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(level)
    handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
    LOGGER.addHandler(handler)


def _parse_bool(value: Optional[str], default: bool) -> bool:
    if value is None:
        return default
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    return default


def parse_slice_spec(spec: str) -> SlicePair:
    """Parse ``match_id,map_partition`` (or ``match_id:map_partition``)."""
    text = str(spec or "").strip()
    separator = "," if "," in text else ":"
    parts = [part.strip() for part in text.split(separator)]
    if len(parts) != 2 or not all(parts):
        raise ValueError(
            f"invalid slice spec {spec!r}: expected MATCH_ID,{separator}MAP_PARTITION"
        )
    try:
        match_id = int(parts[0])
        map_partition = int(parts[1])
    except ValueError as exc:
        raise ValueError(f"invalid slice spec {spec!r}: match_id/map_partition must be integers") from exc
    return (match_id, map_partition)


def build_slice_predicate(slice_pair: SlicePair) -> str:
    """Mirror parquet_conversion_tasks.py:801-804 predicate shape."""
    match_id, map_partition = slice_pair
    return f"(match_id = {match_id} AND map_partition = {map_partition})"


def _validate_identifier(value: str, label: str) -> str:
    text = str(value or "").strip()
    if not VALID_IDENTIFIER.fullmatch(text):
        raise ValueError(f"invalid {label}: {value!r}")
    return text


def _validate_qualified_table(value: str, label: str) -> str:
    parts = [part.strip() for part in str(value or "").split(".") if part.strip()]
    if not parts:
        raise ValueError(f"invalid {label}: {value!r}")
    for part in parts:
        _validate_identifier(part, label)
    return ".".join(parts)


# --- Adapter functions (monkeypatch targets for unit tests) -----------------


def _create_s3_client(settings: LakeSettings) -> Any:
    import boto3

    return boto3.client("s3", **boto3_client_kwargs(settings))


def _connect_postgres() -> Any:
    import psycopg2

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.getenv("POSTGRES_DATABASE", "cs_platform"),
        user=os.getenv("POSTGRES_USER", "cs_platform_owner"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def _is_missing_delta_table_on_open_error(exc: Exception) -> bool:
    """Strict missing-table detection (mirror of
    parquet_conversion_tasks.py:728-749): only deltalake's real
    table-not-found shape may be treated as "table does not exist".
    """
    if type(exc).__name__ == "TableNotFoundError":
        return True
    try:
        from deltalake.exceptions import TableNotFoundError
    except ImportError:
        TableNotFoundError = None
    if TableNotFoundError is not None and isinstance(exc, TableNotFoundError):
        return True
    return "_delta_log" in str(exc).lower()


def _open_delta_table(table_uri: str, storage_options: Dict[str, str]) -> Any:
    from deltalake import DeltaTable

    return DeltaTable(table_uri, storage_options=dict(storage_options))


def _read_slice_rows(table_uri: str, storage_options: Dict[str, str], slice_pair: SlicePair) -> Any:
    """Read the (match_id, map_partition) rows from a quarantine Delta table.

    Refuses (fail-closed) when the quarantine table is missing: a requested
    slice must have real quarantine data behind it.
    """
    import pyarrow.compute as pc

    match_id, map_partition = slice_pair
    try:
        delta_table = _open_delta_table(table_uri, storage_options)
    except Exception as exc:
        if _is_missing_delta_table_on_open_error(exc):
            raise QuarantineTableMissingError(
                f"quarantine table {table_uri} is missing for slice "
                f"({match_id}, {map_partition})"
            ) from exc
        raise

    try:
        full = delta_table.to_pyarrow_table()
    except TypeError:
        full = delta_table.to_pyarrow()

    if "match_id" not in full.column_names or "map_partition" not in full.column_names:
        raise MergeRefusedError(
            f"quarantine table {table_uri} lacks match_id/map_partition columns; "
            "cannot scope the slice merge"
        )

    mask = pc.and_(
        pc.equal(full.column("match_id"), match_id),
        pc.equal(full.column("map_partition"), map_partition),
    )
    # SQL equality never matches NULL, so rows with a NULL partition key fall
    # outside the mask. That is safe here because the bronze upload path raises
    # on NULL match_id/map_partition upstream (_extract_match_slice_pairs,
    # parquet_conversion_tasks.py:752-775), so quarantine tables cannot contain
    # such rows; if one ever does, the merge simply ignores it rather than
    # duplicating it on re-run.
    return full.filter(mask)


def _prod_row_counts(table_uri: str, storage_options: Dict[str, str], slice_pair: SlicePair) -> Tuple[int, int]:
    """Return ``(total_rows, slice_rows)`` for an existing production table.

    A missing production table is tolerated (first promotion): (0, 0).
    """
    import pyarrow.compute as pc

    match_id, map_partition = slice_pair
    try:
        delta_table = _open_delta_table(table_uri, storage_options)
    except Exception as exc:
        if _is_missing_delta_table_on_open_error(exc):
            return (0, 0)
        raise

    try:
        narrow = delta_table.to_pyarrow_table(columns=["match_id", "map_partition"])
    except TypeError:
        narrow = delta_table.to_pyarrow_table().select(["match_id", "map_partition"])

    total = narrow.num_rows
    mask = pc.and_(
        pc.equal(narrow.column("match_id"), match_id),
        pc.equal(narrow.column("map_partition"), map_partition),
    )
    return (total, narrow.filter(mask).num_rows)


def _delete_prod_slice(table_uri: str, storage_options: Dict[str, str], slice_pair: SlicePair) -> bool:
    """Delete the exact slice from the production table (tolerates a missing
    table, mirroring parquet_conversion_tasks.py:805-813). Returns True when an
    existing table was pruned.
    """
    predicate = build_slice_predicate(slice_pair)
    try:
        delta_table = _open_delta_table(table_uri, storage_options)
    except Exception as exc:
        if _is_missing_delta_table_on_open_error(exc):
            LOGGER.info("Skipping slice delete for %s: table does not exist yet", table_uri)
            return False
        raise
    delta_table.delete(predicate, post_commithook_properties=writer_post_commit_properties())
    LOGGER.info(
        "Deleted existing bronze slice %s from %s before append (idempotent merge)",
        predicate,
        table_uri,
    )
    return True


def _resolve_prod_partition_columns(table_uri: str, storage_options: Dict[str, str], arrow_table: Any) -> Optional[List[str]]:
    """Return the production table's partition columns, or the bronze-convention
    default for a table about to be created.

    Bronze tables are written with partition_by=['match_date']
    (parquet_conversion_tasks.py:1961-1969). When the production table already
    exists its own partitioning wins (appending with a different layout is a
    Delta protocol violation).
    """
    try:
        delta_table = _open_delta_table(table_uri, storage_options)
        return list(delta_table.metadata().partition_columns)
    except Exception as exc:
        if not _is_missing_delta_table_on_open_error(exc):
            raise
    if arrow_table is not None and "match_date" in arrow_table.column_names:
        return ["match_date"]
    return None


def _append_to_prod(
    table_uri: str,
    storage_options: Dict[str, str],
    slice_pair: SlicePair,
    arrow_table: Any,
) -> None:
    from deltalake import write_deltalake

    partition_by = _resolve_prod_partition_columns(table_uri, storage_options, arrow_table)
    write_deltalake(
        table_or_uri=table_uri,
        data=arrow_table,
        mode="append",
        storage_options=dict(storage_options),
        schema_mode="merge",
        partition_by=partition_by,
        configuration={"delta.enableDeletionVectors": "false"},
        post_commithook_properties=writer_post_commit_properties(),
    )
    LOGGER.info(
        "Appended %d row(s) for slice %s to %s",
        arrow_table.num_rows,
        build_slice_predicate(slice_pair),
        table_uri,
    )


def _refuse_duplicate_demo(cfg: "MergeConfig", slice_pair: SlicePair) -> List[str]:
    """Raise when the production bronze holds the slice's game under another map key.

    A slice that carries more team names than every holder is promoted over them: the
    notes naming the holders are returned (empty otherwise). A slice without quarantine
    kill events lands no kills, so there is nothing to compare.
    """
    from cs_data_pipeline.utils.duplicate_demo_check import (
        KILL_EVENTS_TABLE,
        check_duplicate_demos,
        open_landed_kills,
    )

    try:
        rows = _read_slice_rows(cfg.quarantine_uri(KILL_EVENTS_TABLE), cfg.storage_options, slice_pair)
    except QuarantineTableMissingError:
        return []
    if rows.num_rows == 0:
        return []
    landed = open_landed_kills(cfg.prod_uri(KILL_EVENTS_TABLE), cfg.storage_options)
    check = check_duplicate_demos(rows, landed)
    if check.refused:
        raise DuplicateDemoError(" ".join(check.refused.values()))
    notes = [check.landed_over[key] for key in sorted(check.landed_over)]
    for note in notes:
        LOGGER.warning("Slice %s lands over a holder of its game: %s", slice_pair, note)
    return notes


# --- Approved-slice discovery ----------------------------------------------


def load_approved_slices(cfg: MergeConfig) -> List[SlicePair]:
    """Read distinct approved (hltv_match_id, map_partition) slices from
    fact_demo_split_merge_validation (validation_passed = TRUE). Approval is
    recorded by the strict backfill DAG's validation log; NULL map_partition
    slices are skipped (unreachable by the delete predicate).
    """
    table_name = _validate_qualified_table(cfg.validation_log_table, "validation log table")
    conn = _connect_postgres()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT DISTINCT hltv_match_id, map_partition "
            f"FROM {table_name} "
            f"WHERE validation_passed = TRUE AND map_partition IS NOT NULL"
        )
        rows = cursor.fetchall()
    finally:
        conn.close()

    slices: List[SlicePair] = []
    for row in rows:
        match_id, map_partition = row
        if match_id is None or map_partition is None:
            continue
        slices.append((int(match_id), int(map_partition)))
    return sorted(set(slices))


# --- Audit marker -----------------------------------------------------------


def _write_audit_marker(
    cfg: MergeConfig,
    slice_pair: SlicePair,
    table_results: List[Dict[str, Any]],
) -> None:
    if cfg.audit_table is None:
        LOGGER.info("Skipping audit marker for %s (audit disabled)", slice_pair)
        return

    audit_table = _validate_qualified_table(cfg.audit_table, "audit table")
    match_id, map_partition = slice_pair
    rows_appended = sum(int(t.get("quarantine_rows", 0)) for t in table_results)
    tables_merged = len(table_results)

    conn = _connect_postgres()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {audit_table} (
                merge_log_key BIGSERIAL PRIMARY KEY,
                hltv_match_id BIGINT NOT NULL,
                map_partition INTEGER NOT NULL,
                merged_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                tables_merged INTEGER NOT NULL DEFAULT 0,
                rows_appended_total BIGINT NOT NULL DEFAULT 0,
                detail JSONB NOT NULL DEFAULT '[]'::jsonb
            )
            """
        )
        cursor.execute(
            f"""
            INSERT INTO {audit_table} (
                hltv_match_id, map_partition, tables_merged, rows_appended_total, detail
            ) VALUES (%s, %s, %s, %s, %s::jsonb)
            """,
            (match_id, map_partition, tables_merged, rows_appended, json.dumps(table_results)),
        )
        conn.commit()
        LOGGER.info(
            "Wrote audit marker for slice %s: tables=%d rows=%d",
            slice_pair,
            tables_merged,
            rows_appended,
        )
    finally:
        conn.close()


# --- Merge orchestration ----------------------------------------------------


def discover_quarantine_tables(s3_client: Any, bucket: str, quarantine_prefix: str) -> List[str]:
    """List the top-level Delta table directories under the quarantine prefix."""
    prefix = quarantine_prefix.rstrip("/") + "/"
    tables = set()
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for common in page.get("CommonPrefixes", []):
            table = str(common.get("Prefix", "")).rstrip("/").rsplit("/", 1)[-1]
            if table and VALID_IDENTIFIER.fullmatch(table):
                tables.add(table)
    return sorted(tables)


def merge_slice(cfg: MergeConfig, slice_pair: SlicePair) -> Dict[str, Any]:
    """Promote one (match_id, map_partition) slice from quarantine to bronze."""
    match_id, map_partition = slice_pair
    if not cfg.tables:
        if cfg.lake_settings is None:
            raise MergeRefusedError("quarantine table discovery needs lake settings (OVH_S3_*)")
        s3_client = _create_s3_client(cfg.lake_settings)
        tables = discover_quarantine_tables(s3_client, cfg.bucket, cfg.quarantine_prefix)
        if not tables:
            raise MergeRefusedError(
                f"no quarantine tables found under s3://{cfg.bucket}/{cfg.quarantine_prefix}/ "
                f"for slice ({match_id}, {map_partition})"
            )
    else:
        tables = list(cfg.tables)

    # Before any table of the slice is touched, and whatever the table scope is.
    landed_over = _refuse_duplicate_demo(cfg, slice_pair)

    table_results: List[Dict[str, Any]] = []
    merged = 0
    skipped = 0

    for table in tables:
        table_name = _validate_identifier(table, "table name")
        quarantine_uri = cfg.quarantine_uri(table_name)
        prod_uri = cfg.prod_uri(table_name)

        rows = _read_slice_rows(quarantine_uri, cfg.storage_options, slice_pair)
        if rows.num_rows == 0:
            LOGGER.info(
                "No quarantine rows for slice %s in %s; skipping table",
                slice_pair,
                quarantine_uri,
            )
            skipped += 1
            table_results.append(
                {
                    "table": table_name,
                    "status": "skipped_no_rows",
                    "quarantine_rows": 0,
                }
            )
            continue

        before_total, before_slice = _prod_row_counts(prod_uri, cfg.storage_options, slice_pair)
        after_total = before_total - before_slice + rows.num_rows
        table_result: Dict[str, Any] = {
            "table": table_name,
            "status": "dry_run" if cfg.dry_run else "merged",
            "before_rows": before_total,
            "deleted_rows": before_slice,
            "quarantine_rows": rows.num_rows,
            "after_rows": after_total,
            "table_created": before_total == 0,
        }
        table_results.append(table_result)

        LOGGER.info(
            "slice %s table %s: before=%d delete=%d append=%d after=%d (%s)",
            slice_pair,
            table_name,
            before_total,
            before_slice,
            rows.num_rows,
            after_total,
            "dry-run" if cfg.dry_run else "merge",
        )

        if cfg.dry_run:
            continue

        _delete_prod_slice(prod_uri, cfg.storage_options, slice_pair)
        _append_to_prod(prod_uri, cfg.storage_options, slice_pair, rows)

        merged += 1

    slice_result: Dict[str, Any] = {
        "slice": [match_id, map_partition],
        "status": "dry_run" if cfg.dry_run else "merged",
        "tables": table_results,
        "tables_merged": merged,
        "tables_skipped": skipped,
        "landed_over": landed_over,
        "rows_appended_total": sum(
            int(t.get("quarantine_rows", 0))
            for t in table_results
            if t.get("status") == "merged"
        ),
    }

    if not cfg.dry_run and merged:
        _write_audit_marker(cfg, slice_pair, [t for t in table_results if t["status"] == "merged"])

    return slice_result


def run_merge(cfg: MergeConfig) -> Dict[str, Any]:
    if not cfg.slices:
        raise NoSlicesRequestedError(
            "no slices requested: pass --slice MATCH_ID,MAP_PARTITION (repeatable) "
            "or --all-approved"
        )

    started_at = datetime.now(timezone.utc)
    slice_results: List[Dict[str, Any]] = []
    refused: List[Dict[str, Any]] = []

    for slice_pair in cfg.slices:
        try:
            slice_results.append(merge_slice(cfg, slice_pair))
        except MergeRefusedError as exc:
            LOGGER.error("Refused slice %s: %s", slice_pair, exc)
            refused.append({"slice": list(slice_pair), "reason": str(exc)})

    return {
        "dry_run": cfg.dry_run,
        "bucket": cfg.bucket,
        "bronze_prefix": cfg.bronze_prefix,
        "quarantine_prefix": cfg.quarantine_prefix,
        "slices_requested": len(cfg.slices),
        "slices": slice_results,
        "refused": refused,
        "landed_over": [note for s in slice_results for note in s["landed_over"]],
        "summary": {
            "slices_merged": len(slice_results),
            "slices_refused": len(refused),
            "tables_merged": sum(int(s["tables_merged"]) for s in slice_results),
            "tables_skipped": sum(int(s["tables_skipped"]) for s in slice_results),
            "rows_appended_total": sum(
                int(s["rows_appended_total"])
                for s in slice_results
                if s.get("status") == "merged"
            ),
            "audit_markers_written": (
                0
                if cfg.dry_run
                else sum(1 for s in slice_results if s["tables_merged"])
            ),
        },
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }


# --- Config / CLI -----------------------------------------------------------


def _dedupe_slices(slices: Sequence[SlicePair]) -> List[SlicePair]:
    return sorted(set(slices))


def build_config(args: argparse.Namespace, environ: Optional[Mapping[str, str]] = None) -> MergeConfig:
    # environ=None means the process environment, resolved inside from_environment; a
    # missing OVH_S3_* variable raises LakeSettingsError naming it (never a value).
    lake_settings = LakeSettings.from_environment(environ)
    bronze_prefix = (args.bronze_prefix or os.getenv("S3_BRONZE_PREFIX") or DEFAULT_BRONZE_PREFIX).strip("/")
    quarantine_prefix = (
        args.quarantine_prefix
        or os.getenv("S3_BRONZE_QUARANTINE_PREFIX")
        or DEFAULT_QUARANTINE_PREFIX
    ).strip("/")

    slices = [parse_slice_spec(spec) for spec in (args.slice or [])]
    if args.all_approved:
        slices.extend(load_approved_slices_from_env())

    audit_table: Optional[str]
    if args.skip_audit:
        audit_table = None
    else:
        audit_table = (args.audit_table or os.getenv("MERGE_AUDIT_TABLE") or DEFAULT_AUDIT_TABLE).strip()
        if audit_table.lower() in {"", "none", "off", "disabled"}:
            audit_table = None

    validation_log_table = (
        args.validation_log_table
        or os.getenv("SPLIT_STRICT_VALIDATION_LOG_TABLE")
        or DEFAULT_VALIDATION_LOG_TABLE
    )

    return MergeConfig(
        bucket=lake_settings.bucket,
        bronze_prefix=bronze_prefix or DEFAULT_BRONZE_PREFIX,
        quarantine_prefix=quarantine_prefix or DEFAULT_QUARANTINE_PREFIX,
        slices=_dedupe_slices(slices),
        tables=[_validate_identifier(name, "table name") for name in (args.table or [])],
        dry_run=not args.apply,
        audit_table=audit_table,
        validation_log_table=validation_log_table,
        # Single writer of the production tables during an apply; a dry run only reads.
        storage_options=lake_storage_options(lake_settings, allow_unsafe_rename=bool(args.apply)),
        lake_settings=lake_settings,
    )


def load_approved_slices_from_env() -> List[SlicePair]:
    """Load approved slices using env-derived config (used by build_config)."""
    table_name = os.getenv("SPLIT_STRICT_VALIDATION_LOG_TABLE") or DEFAULT_VALIDATION_LOG_TABLE
    cfg = MergeConfig(
        bucket="",
        bronze_prefix="",
        quarantine_prefix="",
        validation_log_table=table_name,
    )
    return load_approved_slices(cfg)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Promote QC-approved (match_id, map_partition) slices from the split "
            "quarantine prefix into the production bronze prefix, idempotently."
        )
    )
    parser.add_argument(
        "--bronze-prefix",
        help=f"production bronze prefix (env S3_BRONZE_PREFIX, default {DEFAULT_BRONZE_PREFIX})",
    )
    parser.add_argument(
        "--quarantine-prefix",
        help=f"quarantine prefix (env S3_BRONZE_QUARANTINE_PREFIX, default {DEFAULT_QUARANTINE_PREFIX})",
    )
    parser.add_argument(
        "--slice",
        action="append",
        default=[],
        metavar="MATCH_ID,MAP_PARTITION",
        help="slice to promote (repeatable; also accepts MATCH_ID:MAP_PARTITION)",
    )
    parser.add_argument(
        "--all-approved",
        action="store_true",
        help="promote every validation_passed slice recorded in fact_demo_split_merge_validation",
    )
    parser.add_argument(
        "--table",
        action="append",
        default=[],
        metavar="NAME",
        help="limit promotion to these quarantine tables (repeatable; default: all discovered)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="actually promote slices (default is dry-run: report only, write nothing)",
    )
    parser.add_argument(
        "--skip-audit",
        action="store_true",
        help="do not write Postgres audit markers",
    )
    parser.add_argument(
        "--audit-table",
        help=f"Postgres audit table (env MERGE_AUDIT_TABLE, default {DEFAULT_AUDIT_TABLE})",
    )
    parser.add_argument(
        "--validation-log-table",
        help=f"approved-slice source for --all-approved (env SPLIT_STRICT_VALIDATION_LOG_TABLE, "
        f"default {DEFAULT_VALIDATION_LOG_TABLE})",
    )
    parser.add_argument("--json", action="store_true", help="emit the machine-readable result to stdout")
    parser.add_argument("--verbose", action="store_true", help="debug logging")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    setup_logging(args.verbose)

    try:
        cfg = build_config(args)
    except Exception as exc:  # includes LakeSettingsError: names the variable, never a value
        LOGGER.error("Invalid configuration: %s", exc)
        return 2

    if not cfg.slices:
        LOGGER.error(
            "No slices requested: pass --slice MATCH_ID,MAP_PARTITION (repeatable) or --all-approved"
        )
        return 2

    LOGGER.info(
        "merge_split_quarantine_to_bronze: bucket=%s bronze=%s quarantine=%s dry_run=%s slices=%d",
        cfg.bucket,
        cfg.bronze_prefix,
        cfg.quarantine_prefix,
        cfg.dry_run,
        len(cfg.slices),
    )

    try:
        result = run_merge(cfg)
    except MergeRefusedError as exc:
        LOGGER.error("Merge refused: %s", exc)
        if args.json:
            print(json.dumps({"ok": False, "error": str(exc)}))
        return 2
    except Exception as exc:
        LOGGER.error("Merge failed: %s", exc, exc_info=args.verbose)
        if args.json:
            print(json.dumps({"ok": False, "error": str(exc)}))
        return 1

    if args.json:
        print(json.dumps(result, indent=2))
    else:
        summary = result["summary"]
        LOGGER.info(
            "summary: slices_merged=%d slices_refused=%d tables_merged=%d rows_appended=%d (dry_run=%s)",
            summary["slices_merged"],
            summary["slices_refused"],
            summary["tables_merged"],
            summary["rows_appended_total"],
            result["dry_run"],
        )

    if result["refused"]:
        LOGGER.error("%d slice(s) refused; merge incomplete", len(result["refused"]))
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
