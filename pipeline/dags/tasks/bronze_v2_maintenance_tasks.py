"""
Delta maintenance tasks for bronze_v2 tables.

This module provides recurring compaction + retention maintenance with:
- configurable table scope and safety guards
- dry-run preview mode for impacted partitions
- before/after storage + Delta log metrics per table
- best-effort rollback hooks when maintenance fails mid-run
- expired Delta log cleanup of every bronze table (the writers' commits delete no log files),
  whatever the table scope of compaction and vacuum; a failure is reported, not raised
"""

from __future__ import annotations

import inspect
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

import boto3
from airflow.decorators import task
from airflow.operators.python import get_current_context
from cs_data_pipeline.config.required_env import require_env
from cs_platform_common.lake_access import (
    LakeSettings,
    boto3_client_kwargs,
    cleanup_expired_logs,
    list_delta_table_uris,
    maintenance_storage_options,
    storage_options as lake_storage_options,
    writer_post_commit_properties,
)

logger = logging.getLogger(__name__)


DEFAULT_TARGET_TABLES: Tuple[str, ...] = (
    "player_states",
    "team_states",
    "economy_events",
    "weapon_fire_events",
)


def _parse_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    return default


def _parse_int(value: Any, default: int) -> int:
    if value is None:
        return default
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


def _parse_tables(raw_tables: Any) -> List[str]:
    if raw_tables is None:
        return list(DEFAULT_TARGET_TABLES)

    if isinstance(raw_tables, str):
        values = [item.strip() for item in raw_tables.split(",")]
    elif isinstance(raw_tables, Iterable):
        values = [str(item).strip() for item in raw_tables]
    else:
        values = [str(raw_tables).strip()]

    tables = [value for value in values if value]
    return tables or list(DEFAULT_TARGET_TABLES)


def _read_override(conf: Dict[str, Any], params: Dict[str, Any], key: str) -> Any:
    if key in conf and conf[key] not in (None, ""):
        return conf[key]
    if key in params and params[key] not in (None, ""):
        return params[key]
    return None


def _build_runtime_config(
    conf: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    conf = conf or {}
    params = params or {}

    output_bucket = require_env("S3_BUCKET_BRONZE")
    bronze_prefix = os.getenv("S3_BRONZE_PREFIX", "bronze_v2").strip("/") or "bronze_v2"

    raw_tables = _read_override(conf, params, "tables")
    if raw_tables is None:
        raw_tables = os.getenv("BRONZE_V2_MAINTENANCE_TABLES")
    tables = _parse_tables(raw_tables)

    dry_run = _parse_bool(
        _read_override(conf, params, "dry_run"),
        _parse_bool(os.getenv("BRONZE_V2_MAINTENANCE_DRY_RUN", "true"), True),
    )
    enable_compaction = _parse_bool(
        _read_override(conf, params, "enable_compaction"),
        _parse_bool(os.getenv("BRONZE_V2_MAINTENANCE_ENABLE_COMPACTION", "true"), True),
    )
    enable_vacuum = _parse_bool(
        _read_override(conf, params, "enable_vacuum"),
        _parse_bool(os.getenv("BRONZE_V2_MAINTENANCE_ENABLE_VACUUM", "true"), True),
    )

    retention_hours = _parse_int(
        _read_override(conf, params, "retention_hours"),
        _parse_int(os.getenv("BRONZE_V2_MAINTENANCE_RETENTION_HOURS", "168"), 168),
    )
    min_retention_hours = _parse_int(
        _read_override(conf, params, "min_retention_hours"),
        _parse_int(os.getenv("BRONZE_V2_MAINTENANCE_MIN_RETENTION_HOURS", "24"), 24),
    )
    if retention_hours < min_retention_hours:
        raise ValueError(
            f"Retention guard violated: retention_hours={retention_hours} is lower than "
            f"minimum={min_retention_hours}"
        )

    writer_quiet_period_minutes = _parse_int(
        _read_override(conf, params, "writer_quiet_period_minutes"),
        _parse_int(os.getenv("BRONZE_V2_MAINTENANCE_WRITER_QUIET_MINUTES", "15"), 15),
    )
    skip_if_recent_writes = _parse_bool(
        _read_override(conf, params, "skip_if_recent_writes"),
        _parse_bool(os.getenv("BRONZE_V2_MAINTENANCE_SKIP_RECENT_WRITES", "true"), True),
    )
    rollback_on_failure = _parse_bool(
        _read_override(conf, params, "rollback_on_failure"),
        _parse_bool(os.getenv("BRONZE_V2_MAINTENANCE_ROLLBACK_ON_FAILURE", "true"), True),
    )

    compact_target_size_bytes = _parse_int(
        _read_override(conf, params, "compact_target_size_bytes"),
        _parse_int(os.getenv("BRONZE_V2_MAINTENANCE_COMPACT_TARGET_SIZE_BYTES", str(512 * 1024 * 1024)), 512 * 1024 * 1024),
    )
    compact_max_concurrent_tasks = _parse_int(
        _read_override(conf, params, "compact_max_concurrent_tasks"),
        _parse_int(os.getenv("BRONZE_V2_MAINTENANCE_COMPACT_MAX_CONCURRENT_TASKS", "2"), 2),
    )
    compact_min_commit_interval_seconds = _parse_int(
        _read_override(conf, params, "compact_min_commit_interval_seconds"),
        _parse_int(os.getenv("BRONZE_V2_MAINTENANCE_COMPACT_MIN_COMMIT_INTERVAL_SECONDS", "0"), 0),
    )

    partition_preview_limit = _parse_int(
        _read_override(conf, params, "partition_preview_limit"),
        _parse_int(os.getenv("BRONZE_V2_MAINTENANCE_PARTITION_PREVIEW_LIMIT", "10"), 10),
    )
    fail_on_table_error = _parse_bool(
        _read_override(conf, params, "fail_on_table_error"),
        _parse_bool(os.getenv("BRONZE_V2_MAINTENANCE_FAIL_ON_TABLE_ERROR", "false"), False),
    )

    return {
        "output_bucket": output_bucket,
        "bronze_prefix": bronze_prefix,
        "tables": tables,
        "table_uris": [f"s3://{output_bucket}/{bronze_prefix}/{table}" for table in tables],
        "dry_run": dry_run,
        "enable_compaction": enable_compaction,
        "enable_vacuum": enable_vacuum,
        "retention_hours": retention_hours,
        "min_retention_hours": min_retention_hours,
        "writer_quiet_period_minutes": max(0, writer_quiet_period_minutes),
        "skip_if_recent_writes": skip_if_recent_writes,
        "rollback_on_failure": rollback_on_failure,
        "compact_target_size_bytes": compact_target_size_bytes if compact_target_size_bytes > 0 else None,
        "compact_max_concurrent_tasks": max(1, compact_max_concurrent_tasks),
        "compact_min_commit_interval_seconds": max(0, compact_min_commit_interval_seconds),
        "partition_preview_limit": max(1, partition_preview_limit),
        "fail_on_table_error": fail_on_table_error,
    }


def _build_storage_options() -> Dict[str, str]:
    settings = LakeSettings.from_environment()
    return lake_storage_options(settings, allow_unsafe_rename=True)


def _create_s3_client() -> Any:
    settings = LakeSettings.from_environment()
    return boto3.client("s3", **boto3_client_kwargs(settings))


def _parse_s3_uri(table_uri: str) -> Tuple[str, str]:
    normalized = table_uri.strip()
    if not normalized.startswith("s3://"):
        raise ValueError(f"Unsupported table URI: {table_uri}")
    remainder = normalized[5:]
    bucket, _, key_prefix = remainder.partition("/")
    if not bucket:
        raise ValueError(f"Invalid S3 URI (missing bucket): {table_uri}")
    return bucket, key_prefix.strip("/")


def _extract_partition_prefix(relative_key: str) -> Optional[str]:
    parts = [part for part in relative_key.split("/") if part]
    if len(parts) < 3:
        return None
    if not parts[0].startswith("match_date="):
        return None
    if not parts[1].startswith("match_id="):
        return None
    if not parts[2].startswith("map_partition="):
        return None
    return "/".join(parts[:3])


def _collect_table_storage_snapshot(
    s3_client: Any,
    bucket: str,
    table_prefix: str,
    partition_preview_limit: int,
) -> Dict[str, Any]:
    normalized_prefix = table_prefix.strip("/") + "/"
    delta_log_prefix = f"{normalized_prefix}_delta_log/"
    paginator = s3_client.get_paginator("list_objects_v2")

    object_count = 0
    total_bytes = 0
    delta_log_count = 0
    latest_object_modified = None
    latest_delta_log_modified = None
    partition_preview: List[str] = []
    seen_partitions = set()

    for page in paginator.paginate(Bucket=bucket, Prefix=normalized_prefix):
        for row in page.get("Contents", []) or []:
            key = row.get("Key")
            if not key:
                continue

            object_count += 1
            total_bytes += int(row.get("Size", 0))
            modified_at = row.get("LastModified")

            if modified_at is not None and (
                latest_object_modified is None or modified_at > latest_object_modified
            ):
                latest_object_modified = modified_at

            if key.startswith(delta_log_prefix):
                delta_log_count += 1
                if modified_at is not None and (
                    latest_delta_log_modified is None or modified_at > latest_delta_log_modified
                ):
                    latest_delta_log_modified = modified_at
                continue

            relative_key = key[len(normalized_prefix):]
            partition_path = _extract_partition_prefix(relative_key)
            if partition_path and partition_path not in seen_partitions:
                seen_partitions.add(partition_path)
                if len(partition_preview) < partition_preview_limit:
                    partition_preview.append(partition_path)

    return {
        "object_count": object_count,
        "total_bytes": total_bytes,
        "delta_log_count": delta_log_count,
        "partition_preview": sorted(partition_preview),
        "latest_object_modified": latest_object_modified.isoformat() if latest_object_modified else None,
        "latest_delta_log_modified": latest_delta_log_modified.isoformat() if latest_delta_log_modified else None,
    }


def _was_recent_write(snapshot: Dict[str, Any], writer_quiet_period_minutes: int) -> bool:
    if writer_quiet_period_minutes <= 0:
        return False

    value = snapshot.get("latest_delta_log_modified")
    if not value:
        return False

    try:
        latest_delta_log_time = datetime.fromisoformat(value)
    except ValueError:
        return False

    if latest_delta_log_time.tzinfo is None:
        latest_delta_log_time = latest_delta_log_time.replace(tzinfo=timezone.utc)

    age = datetime.now(timezone.utc) - latest_delta_log_time.astimezone(timezone.utc)
    return age < timedelta(minutes=writer_quiet_period_minutes)


def _filter_kwargs(callable_obj: Any, candidates: Dict[str, Any]) -> Dict[str, Any]:
    try:
        parameters = inspect.signature(callable_obj).parameters
    except (TypeError, ValueError):
        return candidates
    return {
        key: value
        for key, value in candidates.items()
        if key in parameters and value is not None
    }


def _safe_call_with_kwargs(callable_obj: Any, candidates: Dict[str, Any]) -> Any:
    kwargs = _filter_kwargs(callable_obj, candidates)
    return callable_obj(**kwargs)


def _open_delta_table(table_uri: str, storage_options: Dict[str, str]) -> Any:
    from deltalake import DeltaTable  # Imported lazily for unit-test friendliness

    # The long timeout: a compaction or vacuum commit deletes expired log files whatever its
    # post-commit properties say.
    return DeltaTable(table_uri, storage_options=maintenance_storage_options(storage_options))


def _delta_table_version(delta_table: Any) -> Optional[int]:
    version_attr = getattr(delta_table, "version", None)
    if version_attr is None:
        return None
    try:
        return int(version_attr() if callable(version_attr) else version_attr)
    except Exception:
        return None


def _run_compaction(delta_table: Any, config: Dict[str, Any]) -> Dict[str, Any]:
    optimize = getattr(delta_table, "optimize", None)
    compact = getattr(optimize, "compact", None) if optimize is not None else None
    if not callable(compact):
        return {"status": "unsupported", "message": "DeltaTable.optimize.compact is unavailable"}

    result = _safe_call_with_kwargs(
        compact,
        {
            "target_size": config.get("compact_target_size_bytes"),
            "max_concurrent_tasks": config.get("compact_max_concurrent_tasks"),
            "min_commit_interval": config.get("compact_min_commit_interval_seconds"),
            "post_commithook_properties": writer_post_commit_properties(),
        },
    )
    return {"status": "executed", "details": str(result)}


def _run_vacuum(delta_table: Any, config: Dict[str, Any]) -> Dict[str, Any]:
    vacuum = getattr(delta_table, "vacuum", None)
    if not callable(vacuum):
        return {"status": "unsupported", "message": "DeltaTable.vacuum is unavailable"}

    result = _safe_call_with_kwargs(
        vacuum,
        {
            "retention_hours": config.get("retention_hours"),
            "dry_run": False,
            "enforce_retention_duration": True,
            "post_commithook_properties": writer_post_commit_properties(),
        },
    )
    deleted_files_count = len(result) if isinstance(result, list) else None
    return {"status": "executed", "deleted_files_count": deleted_files_count, "details": str(result)}


def _attempt_rollback(delta_table: Any, previous_version: Optional[int]) -> Dict[str, Any]:
    if previous_version is None:
        return {"status": "skipped", "message": "No baseline Delta version captured"}

    restore = getattr(delta_table, "restore", None)
    if not callable(restore):
        return {
            "status": "manual_required",
            "message": f"Automatic rollback unsupported. Restore table to version {previous_version} manually.",
        }

    attempts = (
        {"version": previous_version},
        {"table_version": previous_version},
        {"target": previous_version},
    )
    hook = _filter_kwargs(restore, {"post_commithook_properties": writer_post_commit_properties()})
    for kwargs in attempts:
        try:
            filtered_kwargs = _filter_kwargs(restore, kwargs)
            if not filtered_kwargs:
                continue
            result = restore(**filtered_kwargs, **hook)
            return {"status": "executed", "details": str(result)}
        except TypeError:
            continue
        except Exception as exc:
            return {"status": "failed", "message": str(exc)}

    try:
        result = restore(previous_version, **hook)
        return {"status": "executed", "details": str(result)}
    except Exception as exc:
        return {"status": "failed", "message": str(exc)}


def _maintain_single_table(
    table_name: str,
    table_uri: str,
    config: Dict[str, Any],
    storage_options: Dict[str, str],
    s3_client: Any,
) -> Dict[str, Any]:
    bucket, table_prefix = _parse_s3_uri(table_uri)
    before_snapshot = _collect_table_storage_snapshot(
        s3_client=s3_client,
        bucket=bucket,
        table_prefix=table_prefix,
        partition_preview_limit=config["partition_preview_limit"],
    )

    table_report: Dict[str, Any] = {
        "table_name": table_name,
        "table_uri": table_uri,
        "dry_run": config["dry_run"],
        "status": "unknown",
        "before": before_snapshot,
        "after": before_snapshot,
        "compaction": {"status": "skipped"},
        "vacuum": {"status": "skipped"},
        "rollback": {"status": "not_needed"},
        "error": None,
    }

    if config["skip_if_recent_writes"] and _was_recent_write(
        before_snapshot,
        config["writer_quiet_period_minutes"],
    ):
        table_report["status"] = "skipped_recent_writes"
        return table_report

    if config["dry_run"]:
        table_report["status"] = "dry_run"
        return table_report

    delta_table = None
    previous_version = None
    try:
        delta_table = _open_delta_table(table_uri, storage_options)
        previous_version = _delta_table_version(delta_table)

        if config["enable_compaction"]:
            table_report["compaction"] = _run_compaction(delta_table, config)

        if config["enable_vacuum"]:
            table_report["vacuum"] = _run_vacuum(delta_table, config)

        table_report["status"] = "success"
    except Exception as exc:
        table_report["status"] = "failed"
        table_report["error"] = str(exc)
        if config["rollback_on_failure"] and delta_table is not None:
            table_report["rollback"] = _attempt_rollback(delta_table, previous_version)

    table_report["after"] = _collect_table_storage_snapshot(
        s3_client=s3_client,
        bucket=bucket,
        table_prefix=table_prefix,
        partition_preview_limit=config["partition_preview_limit"],
    )
    return table_report


def _cleanup_bronze_logs(
    config: Dict[str, Any], storage_options: Dict[str, str], s3_client: Any
) -> Dict[str, Any]:
    """Delete the expired Delta log files of every table under the bronze prefix."""
    root_uri = f"s3://{config['output_bucket']}/{config['bronze_prefix']}"
    return {
        table_uri.rsplit("/", 1)[-1]: cleanup_expired_logs(table_uri, storage_options)
        for table_uri in list_delta_table_uris(s3_client, root_uri)
    }


def _sanitize_config_for_report(config: Dict[str, Any]) -> Dict[str, Any]:
    allowed_keys = {
        "output_bucket",
        "bronze_prefix",
        "tables",
        "dry_run",
        "enable_compaction",
        "enable_vacuum",
        "retention_hours",
        "min_retention_hours",
        "writer_quiet_period_minutes",
        "skip_if_recent_writes",
        "rollback_on_failure",
        "partition_preview_limit",
        "fail_on_table_error",
    }
    return {key: config[key] for key in allowed_keys if key in config}


def _execute_maintenance_plan(config: Dict[str, Any]) -> Dict[str, Any]:
    started_at = datetime.now(timezone.utc)
    storage_options = _build_storage_options()
    s3_client = _create_s3_client()

    # Before any commit of this run, so that compaction and vacuum find little to delete.
    log_cleanup = (
        {} if config["dry_run"] else _cleanup_bronze_logs(config, storage_options, s3_client)
    )

    table_reports = []
    for table_name, table_uri in zip(config["tables"], config["table_uris"]):
        logger.info("Running bronze_v2 maintenance for %s (%s)", table_name, table_uri)
        table_reports.append(
            _maintain_single_table(
                table_name=table_name,
                table_uri=table_uri,
                config=config,
                storage_options=storage_options,
                s3_client=s3_client,
            )
        )

    finished_at = datetime.now(timezone.utc)
    succeeded = sum(1 for report in table_reports if report["status"] == "success")
    failed = sum(1 for report in table_reports if report["status"] == "failed")
    skipped = sum(1 for report in table_reports if report["status"] not in {"success", "failed"})

    report = {
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_seconds": round((finished_at - started_at).total_seconds(), 3),
        "config": _sanitize_config_for_report(config),
        "log_cleanup": log_cleanup,
        "tables": table_reports,
        "summary": {
            "table_count": len(table_reports),
            "succeeded": succeeded,
            "failed": failed,
            "skipped": skipped,
        },
    }

    if failed > 0 and config.get("fail_on_table_error"):
        raise RuntimeError(
            f"bronze_v2 maintenance failed for {failed} table(s): "
            f"{', '.join(r['table_name'] for r in table_reports if r['status'] == 'failed')}"
        )

    return report


@task
def build_bronze_v2_maintenance_plan() -> Dict[str, Any]:
    context = get_current_context()
    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run else {}
    params = context.get("params", {}) or {}
    config = _build_runtime_config(conf=conf, params=params)

    logger.info(
        "Prepared bronze_v2 maintenance plan: tables=%s dry_run=%s retention_hours=%s",
        ",".join(config["tables"]),
        config["dry_run"],
        config["retention_hours"],
    )
    return config


@task
def run_bronze_v2_maintenance(plan: Dict[str, Any]) -> Dict[str, Any]:
    return _execute_maintenance_plan(plan)


@task
def publish_bronze_v2_maintenance_report(report: Dict[str, Any]) -> Dict[str, Any]:
    summary = report.get("summary", {})
    logger.info(
        "BRONZE_V2_MAINTENANCE_SUMMARY table_count=%s succeeded=%s failed=%s skipped=%s duration_seconds=%s",
        summary.get("table_count", 0),
        summary.get("succeeded", 0),
        summary.get("failed", 0),
        summary.get("skipped", 0),
        report.get("duration_seconds"),
    )

    for table_name, result in report.get("log_cleanup", {}).items():
        log = logger.info if result["status"] == "cleaned" else logger.warning
        log(
            "BRONZE_V2_LOG_CLEANUP table=%s status=%s attempts=%s error=%s",
            table_name,
            result["status"],
            result["attempts"],
            result["error"] or "none",
        )

    for table_report in report.get("tables", []):
        before = table_report.get("before", {})
        after = table_report.get("after", {})
        logger.info(
            "BRONZE_V2_TABLE_REPORT table=%s status=%s objects_before=%s objects_after=%s "
            "delta_logs_before=%s delta_logs_after=%s partition_preview=%s error=%s",
            table_report.get("table_name"),
            table_report.get("status"),
            before.get("object_count"),
            after.get("object_count"),
            before.get("delta_log_count"),
            after.get("delta_log_count"),
            "|".join(before.get("partition_preview", [])) or "none",
            table_report.get("error") or "none",
        )

    return report
