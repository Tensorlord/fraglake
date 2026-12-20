"""
Parquet Conversion Tasks for Airflow DAG

Handles JSON to Parquet conversion as a separate task following Airflow best practices.
Reads JSON files from local directory, converts to Parquet with STRUCT schema via direct function calls.
Provides detailed error logging for debugging conversion failures.

Supports multiple cloud storage backends:
- OVH Object Storage (primary S3-compatible storage)
- Azure Blob Storage (ADLS Gen2)
"""
import json
import logging
import os
import re
import shutil
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from pathlib import Path
from typing import Dict, List, Any

import boto3
from botocore.exceptions import ClientError
from airflow.decorators import task
from airflow.models.variable import Variable

from cs_platform_common.lake_access import (
    LakeSettings,
    boto3_client_kwargs,
    storage_options as lake_storage_options,
    writer_post_commit_properties,
)
from cs_data_pipeline.config.required_env import require_env
from cs_data_pipeline.utils.map_metadata import extract_demo_map_partition

logger = logging.getLogger(__name__)
UPLOAD_RESULT_CONTRACT_VERSION = "upload_result.v1"

# Shared staging directory for parquet files.
# Must be visible to both parser and upload workers when they run in separate containers.
LOCAL_STAGING_DIR = Path(
    os.getenv(
        "PARQUET_LOCAL_STAGING_DIR",
        "/opt/airflow/CS_data_pipeline/temp/parquet_conversion",
    )
)


def setup_s3_client() -> boto3.client:
    """Create a path-style S3 client from the required OVH lake contract."""
    settings = LakeSettings.from_environment()
    return boto3.client("s3", **boto3_client_kwargs(settings))


def _clean_dem_file_key(dem_file_key: str) -> str:
    """Clean dem_file_key by removing .dem extension and any underscore suffixes.

    Examples:
        "2388080-cybershoke-vs-oramond-m1-nuke_102879.dem" -> "cybershoke-vs-oramond-m1-nuke"
        "2388080-cybershoke-vs-oramond-m1-nuke.dem" -> "cybershoke-vs-oramond-m1-nuke"

    Args:
        dem_file_key: Original dem file key with .dem extension

    Returns:
        Cleaned dem_file_key without extension or suffixes
    """
    # Remove .dem extension
    clean_key = dem_file_key.rsplit('.', 1)[0]

    # Remove match_id prefix (numbers followed by dash)
    if re.match(r'^\d+-', clean_key):
        clean_key = re.sub(r'^\d+-', '', clean_key)

    # Remove any underscore suffixes with numbers
    clean_key = re.sub(r'_\d+$', '', clean_key)

    return clean_key


def _extract_map_partition(dem_file_key: str) -> int:
    """Extract map number from dem_file_key.

    Examples:
        "cybershoke-vs-oramond-m1-nuke" -> 1
        "g2-vs-falcons-m2-mirage" -> 2
        "astralis-vs-navi-m3-inferno" -> 3

    Args:
        dem_file_key: dem_file_key string (cleaned)

    Returns:
        Map number as integer, defaulting to 1 when no valid marker is found
    """
    return extract_demo_map_partition(dem_file_key)


def _normalize_inventory_columns(df, table_name: str):
    """Normalize inventory_snapshot columns into map-compatible dicts."""
    import pandas as pd

    inventory_columns = [col for col in df.columns if "inventory_snapshot" in col]
    if not inventory_columns:
        return df

    def _merge_kv(target: Dict[str, int], key: Any, value: Any) -> None:
        if key is None:
            return
        key_str = str(key)
        if not key_str:
            return
        try:
            count = int(value)
        except (TypeError, ValueError):
            return
        if count > 0:
            target[key_str] = count

    def _normalize_inventory(value: Any) -> Dict[str, int]:
        if value is None:
            return {}
        if isinstance(value, float) and pd.isna(value):
            return {}

        if isinstance(value, (bytes, bytearray)):
            try:
                value = value.decode("utf-8")
            except Exception:
                return {}

        if isinstance(value, str):
            value = value.strip()
            if not value:
                return {}
            try:
                value = json.loads(value)
            except (TypeError, ValueError, json.JSONDecodeError):
                return {}

        normalized: Dict[str, int] = {}
        if isinstance(value, dict):
            if "count" in value and ("item_id" in value or "itemId" in value):
                _merge_kv(normalized, value.get("item_id", value.get("itemId")), value.get("count"))
                return normalized
            for key, count in value.items():
                _merge_kv(normalized, key, count)
            return normalized

        if isinstance(value, (list, tuple)):
            for entry in value:
                if isinstance(entry, dict):
                    for key, count in _normalize_inventory(entry).items():
                        normalized[key] = count
                elif isinstance(entry, (list, tuple)) and len(entry) == 2:
                    _merge_kv(normalized, entry[0], entry[1])
            return normalized

        return {}

    for inventory_col in inventory_columns:
        df[inventory_col] = df[inventory_col].apply(_normalize_inventory)
        df[inventory_col] = df[inventory_col].astype("object")
        logger.info("Normalized %s column for %s", inventory_col, table_name)

    return df


def _build_arrow_table_with_inventory_types(df, table_name: str):
    """Build Arrow table with explicit map<string,int64> inventory columns."""
    import pyarrow as pa

    def _get_schema(input_df):
        temp_table = pa.Table.from_pandas(input_df, preserve_index=False)
        fields = []
        for field in temp_table.schema:
            if "inventory_snapshot" in field.name:
                fields.append(pa.field(field.name, pa.map_(pa.string(), pa.int64())))
            else:
                fields.append(field)
        return pa.schema(fields)

    try:
        schema = _get_schema(df)
        return pa.Table.from_pandas(df, schema=schema, preserve_index=False), df
    except (pa.ArrowInvalid, pa.ArrowTypeError) as exc:
        logger.warning(
            "Arrow conversion with explicit schema failed for %s: %s. Applying fallback coercion.",
            table_name,
            exc,
        )
        for col_name in df.columns:
            if df[col_name].dtype == "object" and "inventory_snapshot" not in col_name:
                df[col_name] = df[col_name].astype("str")

        try:
            schema = _get_schema(df)
            return pa.Table.from_pandas(df, schema=schema, preserve_index=False), df
        except Exception as fallback_exc:
            logger.error(
                "Fallback Arrow conversion failed for %s: %s",
                table_name,
                fallback_exc,
            )
            inventory_columns = [col for col in df.columns if "inventory_snapshot" in col]
            if inventory_columns:
                logger.warning("Dropping problematic inventory_snapshot columns: %s", inventory_columns)
                df = df.drop(columns=inventory_columns)
                return pa.Table.from_pandas(df, preserve_index=False), df
            raise


def _normalize_inventory_columns_arrow(table, table_name: str):
    """Normalize inventory_snapshot columns directly on a PyArrow table."""
    import pyarrow as pa

    inventory_columns = [name for name in table.column_names if "inventory_snapshot" in name]
    if not inventory_columns:
        return table

    map_type = pa.map_(pa.string(), pa.int64())

    def _merge_kv(target: Dict[str, int], key: Any, value: Any) -> None:
        if key is None:
            return
        key_str = str(key)
        if not key_str:
            return
        try:
            count = int(value)
        except (TypeError, ValueError):
            return
        if count > 0:
            target[key_str] = count

    def _normalize_inventory(value: Any) -> List[tuple[str, int]]:
        if value is None:
            return []

        if isinstance(value, float) and value != value:
            return []

        if isinstance(value, (bytes, bytearray)):
            try:
                value = value.decode("utf-8")
            except Exception:
                return []

        if isinstance(value, str):
            value = value.strip()
            if not value:
                return []
            try:
                value = json.loads(value)
            except (TypeError, ValueError, json.JSONDecodeError):
                return []

        normalized: Dict[str, int] = {}

        def _visit(entry: Any) -> None:
            if entry is None:
                return
            if isinstance(entry, dict):
                if "count" in entry and ("item_id" in entry or "itemId" in entry):
                    _merge_kv(normalized, entry.get("item_id", entry.get("itemId")), entry.get("count"))
                    return
                for key, count in entry.items():
                    _merge_kv(normalized, key, count)
                return
            if isinstance(entry, (list, tuple)):
                if len(entry) == 2 and not isinstance(entry[0], (dict, list, tuple)):
                    _merge_kv(normalized, entry[0], entry[1])
                    return
                for nested in entry:
                    _visit(nested)

        _visit(value)
        return list(normalized.items())

    for inventory_col in inventory_columns:
        idx = table.schema.get_field_index(inventory_col)
        normalized_values = [
            _normalize_inventory(value)
            for value in table.column(inventory_col).to_pylist()
        ]
        inventory_array = pa.array(normalized_values, type=map_type)
        table = table.set_column(idx, pa.field(inventory_col, map_type), inventory_array)
        logger.info("Normalized %s column for %s", inventory_col, table_name)

    return table


def _with_partition_columns(table, match_id: int, map_partition: int):
    """Replace partition columns with fresh int64 Arrow columns."""
    import pyarrow as pa

    for column_name in ("match_id", "map_partition"):
        column_idx = table.schema.get_field_index(column_name)
        if column_idx >= 0:
            table = table.remove_column(column_idx)

    row_count = table.num_rows
    table = table.append_column(
        "match_id",
        pa.array([int(match_id)] * row_count, type=pa.int64()),
    )
    table = table.append_column(
        "map_partition",
        pa.array([int(map_partition)] * row_count, type=pa.int64()),
    )
    return table


def _ensure_partition_columns_int64(table, default_match_id: int):
    """Ensure match_id/map_partition exist as int64 without rewriting existing values."""
    import pyarrow as pa
    import pyarrow.compute as pc

    row_count = table.num_rows
    match_idx = table.schema.get_field_index("match_id")
    map_idx = table.schema.get_field_index("map_partition")

    if match_idx >= 0:
        match_col = table.column("match_id")
        if not match_col.type.equals(pa.int64()):
            match_col = pc.cast(match_col, target_type=pa.int64(), safe=False)
    else:
        match_col = pa.array([int(default_match_id)] * row_count, type=pa.int64())

    if map_idx >= 0:
        map_col = table.column("map_partition")
        if not map_col.type.equals(pa.int64()):
            map_col = pc.cast(map_col, target_type=pa.int64(), safe=False)
    else:
        map_col = pa.array([0] * row_count, type=pa.int64())

    for idx in sorted([idx for idx in (match_idx, map_idx) if idx >= 0], reverse=True):
        table = table.remove_column(idx)

    table = table.append_column("match_id", match_col)
    table = table.append_column("map_partition", map_col)
    return table


def _ensure_inventory_schema_arrow(table, table_name: str):
    """Ensure inventory_snapshot columns are explicitly typed as map<string, int64>."""
    import pyarrow as pa

    inventory_columns = [name for name in table.column_names if "inventory_snapshot" in name]
    if not inventory_columns:
        return table

    map_type = pa.map_(pa.string(), pa.int64())
    for inventory_col in inventory_columns:
        idx = table.schema.get_field_index(inventory_col)
        column = table.column(inventory_col)
        if column.type == map_type:
            continue
        cast_array = pa.array(column.to_pylist(), type=map_type)
        table = table.set_column(idx, pa.field(inventory_col, map_type), cast_array)
        logger.info("Applied explicit Arrow MAP typing for %s on %s", inventory_col, table_name)

    return table


def _inventory_columns_already_normalized(table) -> bool:
    """Return True when all inventory_snapshot columns are map<string,int64>."""
    import pyarrow as pa

    map_type = pa.map_(pa.string(), pa.int64())
    for field in table.schema:
        if "inventory_snapshot" in field.name and field.type != map_type:
            return False
    return True


def _inventory_fields_already_normalized(schema) -> bool:
    """Return True when inventory_snapshot fields in a schema are map<string,int64>."""
    import pyarrow as pa

    map_type = pa.map_(pa.string(), pa.int64())
    for field in schema:
        if "inventory_snapshot" in field.name and field.type != map_type:
            return False
    return True


def _player_states_inventory_struct_type():
    """Return Arrow type for bronze `player_states.inventory` schema contract."""
    import pyarrow as pa

    weapon_type = pa.struct(
        [
            pa.field("ammo_in_clip", pa.int64()),
            pa.field("ammo_reserve", pa.int64()),
            pa.field("name", pa.string()),
            pa.field("type", pa.string()),
        ]
    )
    return pa.struct(
        [
            pa.field("has_defuse", pa.bool_()),
            pa.field("weapons", pa.list_(weapon_type)),
        ]
    )


_BRONZE_TABLES_REQUIRING_MAP_NAME = frozenset(
    {
        "bomb_events",
        "damage_events",
        "economy_events",
        "event_index",
        "flash_events",
        "freeze_time_changed_events",
        "grenade_events",
        "kill_events",
        "player_event_states",
        "player_states",
        "round_events",
        "team_event_states",
        "team_states",
        "weapon_fire_events",
    }
)

_BRONZE_TABLES_REQUIRING_EVENT_ID = frozenset(
    {
        "bomb_events",
        "damage_events",
        "event_index",
        "flash_events",
        "freeze_time_changed_events",
        "grenade_events",
        "kill_events",
        "player_event_states",
        "round_events",
        "team_event_states",
    }
)


class SchemaContractViolationError(ValueError):
    """Raised when incoming parquet payload violates bronze schema contract."""


def _validate_bronze_schema_contract(table_name: str, parquet_schema) -> None:
    """Validate required bronze schema columns/types before Delta writes."""
    import pyarrow as pa

    if table_name in _BRONZE_TABLES_REQUIRING_MAP_NAME:
        map_name_idx = parquet_schema.get_field_index("map_name")
        if map_name_idx < 0:
            raise SchemaContractViolationError(
                f"schema contract violation: {table_name} missing required map_name column"
            )
        if parquet_schema.field(map_name_idx).type != pa.string():
            raise SchemaContractViolationError(
                "schema contract violation: "
                f"{table_name}.map_name must be string, got {parquet_schema.field(map_name_idx).type}"
            )

    if table_name in _BRONZE_TABLES_REQUIRING_EVENT_ID:
        event_id_idx = parquet_schema.get_field_index("event_id")
        if event_id_idx < 0:
            raise SchemaContractViolationError(
                f"schema contract violation: {table_name} missing required event_id column"
            )
        if parquet_schema.field(event_id_idx).type != pa.string():
            raise SchemaContractViolationError(
                "schema contract violation: "
                f"{table_name}.event_id must be string, got {parquet_schema.field(event_id_idx).type}"
            )

    if table_name in {"player_states", "player_event_states"}:
        inventory_idx = parquet_schema.get_field_index("inventory")
        if inventory_idx < 0:
            raise SchemaContractViolationError(
                f"schema contract violation: {table_name} missing required inventory column"
            )
        expected_type = _player_states_inventory_struct_type()
        actual_type = parquet_schema.field(inventory_idx).type
        if actual_type != expected_type:
            raise SchemaContractViolationError(
                "schema contract violation: "
                f"{table_name}.inventory expected {expected_type}, got {actual_type}"
            )


def _grenade_schema_already_normalized(schema) -> bool:
    """Return True when grenade nested columns are strongly typed (not string-encoded)."""
    import pyarrow as pa

    trajectory_idx = schema.get_field_index("trajectory")
    if trajectory_idx >= 0:
        trajectory_field = schema.field(trajectory_idx)
        point_type = pa.struct(
            [
                pa.field("x", pa.float64()),
                pa.field("y", pa.float64()),
                pa.field("z", pa.float64()),
            ]
        )
        if trajectory_field.type != pa.list_(point_type):
            return False

    damage_ticks_idx = schema.get_field_index("damage_ticks")
    if damage_ticks_idx >= 0:
        damage_ticks_field = schema.field(damage_ticks_idx)
        if damage_ticks_field.type != pa.list_(pa.int64()):
            return False

    return True


def _normalize_grenade_columns_arrow(table, table_name: str):
    """Normalize grenade nested columns when parquet carries JSON strings."""
    import pyarrow as pa

    if table_name != "grenade_events":
        return table

    point_type = pa.struct(
        [
            pa.field("x", pa.float64()),
            pa.field("y", pa.float64()),
            pa.field("z", pa.float64()),
        ]
    )
    trajectory_type = pa.list_(point_type)
    damage_ticks_type = pa.list_(pa.int64())

    def _coerce_point(value: Any) -> Dict[str, float] | None:
        if value is None:
            return None
        if isinstance(value, dict):
            try:
                return {
                    "x": float(value.get("x")),
                    "y": float(value.get("y")),
                    "z": float(value.get("z")),
                }
            except (TypeError, ValueError):
                return None
        if isinstance(value, (list, tuple)) and len(value) == 3:
            try:
                return {"x": float(value[0]), "y": float(value[1]), "z": float(value[2])}
            except (TypeError, ValueError):
                return None
        return None

    def _normalize_trajectory(value: Any) -> List[Dict[str, float]]:
        if value is None:
            return []
        if isinstance(value, (bytes, bytearray)):
            try:
                value = value.decode("utf-8")
            except Exception:
                return []
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                return []
            try:
                value = json.loads(stripped)
            except (TypeError, ValueError, json.JSONDecodeError):
                return []

        points: List[Dict[str, float]] = []
        if isinstance(value, list):
            for item in value:
                point = _coerce_point(item)
                if point is not None:
                    points.append(point)
        elif isinstance(value, dict):
            point = _coerce_point(value)
            if point is not None:
                points.append(point)
        return points

    def _normalize_damage_ticks(value: Any) -> List[int]:
        if value is None:
            return []
        if isinstance(value, (bytes, bytearray)):
            try:
                value = value.decode("utf-8")
            except Exception:
                return []
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                return []
            try:
                value = json.loads(stripped)
            except (TypeError, ValueError, json.JSONDecodeError):
                return []

        if not isinstance(value, (list, tuple)):
            return []

        normalized: List[int] = []
        for item in value:
            try:
                normalized.append(int(item))
            except (TypeError, ValueError):
                continue
        return normalized

    trajectory_idx = table.schema.get_field_index("trajectory")
    if trajectory_idx >= 0:
        trajectory_values = [_normalize_trajectory(value) for value in table.column("trajectory").to_pylist()]
        trajectory_array = pa.array(trajectory_values, type=trajectory_type)
        table = table.set_column(
            trajectory_idx,
            pa.field("trajectory", trajectory_type),
            trajectory_array,
        )
        logger.info("Normalized trajectory column for %s", table_name)

    damage_ticks_idx = table.schema.get_field_index("damage_ticks")
    if damage_ticks_idx >= 0:
        damage_ticks_values = [_normalize_damage_ticks(value) for value in table.column("damage_ticks").to_pylist()]
        damage_ticks_array = pa.array(damage_ticks_values, type=damage_ticks_type)
        table = table.set_column(
            damage_ticks_idx,
            pa.field("damage_ticks", damage_ticks_type),
            damage_ticks_array,
        )
        logger.info("Normalized damage_ticks column for %s", table_name)

    return table


def _schema_has_int64_field(schema, field_name: str) -> bool:
    """Return True when schema contains the field and it is int64."""
    import pyarrow as pa

    field_index = schema.get_field_index(field_name)
    if field_index < 0:
        return False
    return schema.field(field_index).type == pa.int64()


def _is_streaming_upload_candidate(schema, inventory_schema_normalized: bool) -> bool:
    """Check whether parquet schema can be streamed directly to Delta without materialization."""
    if not inventory_schema_normalized:
        return False
    if "match_date" not in schema.names:
        return False
    if not _schema_has_int64_field(schema, "match_id"):
        return False
    if not _schema_has_int64_field(schema, "map_partition"):
        return False
    if inventory_schema_normalized and not _inventory_fields_already_normalized(schema):
        return False
    if not _grenade_schema_already_normalized(schema):
        return False
    return True


def _is_missing_delta_table_error(exc: Exception) -> bool:
    """Detect Delta write errors that indicate the target table does not exist yet."""
    error_text = str(exc).strip().lower()
    missing_patterns = (
        "_delta_log",
        "not a delta table",
        "no such file or directory",
        "not found",
        "table path",
    )
    return any(pattern in error_text for pattern in missing_patterns)


def _is_timestamp_ntz_feature_error(exc: Exception) -> bool:
    """Detect Delta protocol errors that require the timestamp NTZ table feature."""
    error_text = str(exc).strip()
    lowered = error_text.lower()
    return (
        "TimestampWithoutTimezone" in error_text
        or "timestampwithouttimezone" in lowered
        or (
            "error parsing property" in lowered
            and "delta.feature.timestampntz" in lowered
        )
    )


def _enable_timestamp_ntz_feature(table_uri: str, storage_options: Dict[str, str]) -> bool:
    """Enable TimestampWithoutTimezone on an existing Delta table, if supported."""
    try:
        from deltalake import DeltaTable
        try:
            from deltalake.table import TableFeatures
        except ImportError:
            from deltalake import TableFeatures  # type: ignore

        delta_table = DeltaTable(table_uri, storage_options=storage_options)
        delta_table.alter.add_feature(
            TableFeatures.TimestampWithoutTimezone,
            allow_protocol_versions_increase=True,
            post_commithook_properties=writer_post_commit_properties(),
        )
        logger.info(
            "Enabled TimestampWithoutTimezone table feature for existing Delta table %s",
            table_uri,
        )
        return True
    except Exception as feature_exc:
        logger.error(
            "Failed to enable TimestampWithoutTimezone for %s: %s",
            table_uri,
            feature_exc,
            exc_info=True,
        )
        return False


def _is_missing_delta_table_on_open_error(exc: Exception) -> bool:
    """Strict missing-table detection for the fail-closed delete-before-append path.

    Unlike `_is_missing_delta_table_error` (broad substrings, used for
    write-failure diagnostics), this guard decides whether it is safe to
    append WITHOUT pruning, so it only accepts deltalake's specific
    table-not-found shape: the `TableNotFoundError` type, or a message naming
    the missing `_delta_log`. Generic "not found" infra errors (proxy 404s,
    DNS, auth) must fail closed instead of silently skipping the delete.
    """
    if type(exc).__name__ == "TableNotFoundError":
        return True
    try:
        from deltalake.exceptions import TableNotFoundError
    except ImportError:
        TableNotFoundError = None
    if TableNotFoundError is not None and isinstance(exc, TableNotFoundError):
        return True
    # Residual risk: an infra error whose message echoes a `_delta_log` URL
    # (e.g. a proxy 404 quoting the request path) can still false-positive
    # here. Accepted, since this mirrors deltalake's real TableNotFoundError shape.
    return "_delta_log" in str(exc).lower()


def _extract_match_slice_pairs(arrow_table) -> List[tuple[int, int]]:
    """Return distinct (match_id, map_partition) pairs present in an Arrow table.

    Raises ValueError when any row has a NULL partition key: a SQL equality
    predicate can never match NULL, so appending such rows would bypass the
    delete-before-append prune and silently duplicate them on rerun.
    """
    pairs = set()
    null_key_row_count = 0
    for match_value, partition_value in zip(
        arrow_table.column("match_id").to_pylist(),
        arrow_table.column("map_partition").to_pylist(),
    ):
        if match_value is None or partition_value is None:
            null_key_row_count += 1
            continue
        pairs.add((int(match_value), int(partition_value)))
    if null_key_row_count:
        raise ValueError(
            f"cannot upload {null_key_row_count} row(s) with NULL match_id/map_partition: "
            "they are unreachable by the delete-before-append predicate and would "
            "duplicate on rerun"
        )
    return sorted(pairs)


def _delete_bronze_match_slice(
    table_uri: str,
    slice_pairs: List[tuple[int, int]],
    storage_options: Dict[str, str],
) -> bool:
    """Delete the exact (match_id, map_partition) slice about to be appended.

    Makes re-uploads (Airflow retry, force_reprocess, partial-map re-runs)
    idempotent: the append that follows rewrites exactly the slice removed
    here. The predicate is built from the incoming data's own partition
    pairs, so it is always scoped to this run's slice -- never a full-table
    operation, and never touching maps of the same match that this run did
    not reprocess. Returns True when an existing table was pruned, False
    when there was nothing to delete (first write or empty slice).
    """
    from deltalake import DeltaTable

    if not slice_pairs:
        logger.info(
            "Skipping pre-append match-slice delete for %s: no rows in incoming slice",
            table_uri,
        )
        return False
    predicate = " OR ".join(
        f"(match_id = {match_value} AND map_partition = {partition_value})"
        for match_value, partition_value in slice_pairs
    )
    try:
        delta_table = DeltaTable(table_uri, storage_options=storage_options)
    except Exception as exc:
        if _is_missing_delta_table_on_open_error(exc):
            logger.info(
                "Skipping pre-append match-slice delete for %s: table does not exist yet",
                table_uri,
            )
            return False
        raise
    delta_table.delete(predicate, post_commithook_properties=writer_post_commit_properties())
    max_logged_pairs = 5
    logger.info(
        "Deleted existing bronze slice (%d pair(s): %s%s) from %s before append (idempotent re-upload)",
        len(slice_pairs),
        ", ".join(
            f"(match_id={match_value}, map_partition={partition_value})"
            for match_value, partition_value in slice_pairs[:max_logged_pairs]
        ),
        ", ..." if len(slice_pairs) > max_logged_pairs else "",
        table_uri,
    )
    return True


def _is_schema_mismatch_error(exc: Exception) -> bool:
    """Detect schema mismatch failures for existing Delta tables."""
    error_text = str(exc).strip()
    lowered = error_text.lower()
    return (
        "schemamismatcherror" in lowered
        or "cannot cast schema" in lowered
        or "number of fields does not match" in lowered
    )


def _classify_upload_failure(exc: Exception) -> str:
    """Return a stable, queryable failure class for upload diagnostics."""
    error_text = str(exc).strip().lower()

    if isinstance(exc, TimeoutError) or "timeout" in error_text or "timed out" in error_text:
        return "timeout"
    if isinstance(exc, SchemaContractViolationError) or "schema contract violation" in error_text:
        return "schema_contract_violation"
    if isinstance(exc, ClientError):
        error_code = (
            str(getattr(exc, "response", {}).get("Error", {}).get("Code", "")).strip().lower()
        )
        if "timeout" in error_code:
            return "timeout"
        return f"s3_{error_code or 'client_error'}"
    if _is_schema_mismatch_error(exc):
        return "schema_mismatch"
    if _is_missing_delta_table_error(exc):
        return "missing_delta_table"
    if _is_timestamp_ntz_feature_error(exc):
        return "timestamp_ntz_feature"
    if isinstance(exc, ValueError):
        return "validation_error"
    return "unknown"


def _coerce_optional_int(value: Any) -> int | None:
    """Convert optional value to int when possible."""
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _format_upload_error_message(
    *,
    stage: str,
    match_id: int | None,
    detail: str,
) -> str:
    """Build stage-aware, match-aware upload error message."""
    match_id_text = str(match_id) if match_id is not None else "unknown"
    detail_text = str(detail or "").strip() or "unspecified upload failure"
    return f"[{stage}] match_id={match_id_text} {detail_text}"


def _build_upload_result_contract(
    *,
    success: bool,
    stage: str,
    match_id: int | None,
    match_key: Any,
    error_message: str | None,
    failure_class: str,
    uploaded_files: List[str] | None = None,
    table_metrics: List[Dict[str, Any]] | None = None,
    failed_tables: List[Dict[str, Any]] | None = None,
    s3_parquet_path: str | None = None,
    match_date: str | None = None,
    dem_file_key: str | None = None,
    s3_key: str | None = None,
    demo_local_path: str | None = None,
    map_partition: int | None = None,
    partition_structure: str | None = None,
    table_row_counts: Dict[str, int] | None = None,
) -> Dict[str, Any]:
    """Return deterministic upload result contract for downstream status prep."""
    uploaded_files_value = sorted(str(item) for item in (uploaded_files or []) if str(item).strip())
    table_metrics_value = sorted(
        [
            dict(item)
            for item in (table_metrics or [])
            if isinstance(item, dict)
        ],
        key=lambda item: str(item.get("table_name") or ""),
    )
    if failed_tables is None:
        failed_tables_value = [
            dict(item)
            for item in table_metrics_value
            if str(item.get("status") or "") == "failed"
        ]
    else:
        failed_tables_value = sorted(
            [
                dict(item)
                for item in (failed_tables or [])
                if isinstance(item, dict)
            ],
            key=lambda item: str(item.get("table_name") or ""),
        )

    return {
        "contract_version": UPLOAD_RESULT_CONTRACT_VERSION,
        "success": bool(success),
        "stage": str(stage or "upload"),
        "error_message": str(error_message or "").strip() or None,
        "failure_class": str(failure_class or "none"),
        "match_id": match_id,
        "match_key": match_key,
        "uploaded_files": uploaded_files_value,
        "table_metrics": table_metrics_value,
        "failed_tables": failed_tables_value,
        "s3_parquet_path": str(s3_parquet_path or "").strip() or None,
        "match_date": str(match_date or "").strip() or None,
        "dem_file_key": str(dem_file_key or "").strip() or None,
        "s3_key": str(s3_key or "").strip() or None,
        "demo_local_path": str(demo_local_path or "").strip() or None,
        "map_partition": map_partition,
        "partition_structure": str(partition_structure or "").strip() or None,
        "table_row_counts": {
            str(key): int(value)
            for key, value in (table_row_counts or {}).items()
        },
    }


def _extract_delta_field_names(delta_schema) -> List[str]:
    """Extract field names from deltalake schema objects across library versions."""
    if delta_schema is None:
        return []

    if hasattr(delta_schema, "fields"):
        fields = getattr(delta_schema, "fields")
        if callable(fields):
            fields = fields()
        if fields:
            names = []
            for field in fields:
                if hasattr(field, "name"):
                    names.append(field.name)
                elif isinstance(field, dict) and "name" in field:
                    names.append(field["name"])
            if names:
                return names

    for method_name in ("to_pyarrow", "to_arrow"):
        if hasattr(delta_schema, method_name):
            arrow_schema = getattr(delta_schema, method_name)()
            if hasattr(arrow_schema, "schema"):
                arrow_schema = arrow_schema.schema
            return [field.name for field in arrow_schema]

    for method_name in ("to_json", "json"):
        if hasattr(delta_schema, method_name):
            schema_json = getattr(delta_schema, method_name)()
            schema_payload = json.loads(schema_json)
            return [field["name"] for field in schema_payload.get("fields", []) if "name" in field]

    raise TypeError(f"Unsupported Delta schema object type: {type(delta_schema)!r}")


def _log_schema_difference(table_uri: str, arrow_table, storage_options: Dict[str, str]) -> None:
    """Log incoming vs existing schema column names for a mismatched Delta write."""
    try:
        from deltalake import DeltaTable

        delta_table = DeltaTable(table_uri, storage_options=storage_options)
        existing_fields = _extract_delta_field_names(delta_table.schema())
        incoming_fields = [field.name for field in arrow_table.schema]
        existing_only = [name for name in existing_fields if name not in incoming_fields]
        incoming_only = [name for name in incoming_fields if name not in existing_fields]

        logger.warning(
            "Schema mismatch for %s. existing_fields=%s incoming_fields=%s existing_only=%s incoming_only=%s",
            table_uri,
            len(existing_fields),
            len(incoming_fields),
            existing_only,
            incoming_only,
        )
    except Exception as diff_exc:
        logger.warning(
            "Failed to inspect schema difference for %s: %s",
            table_uri,
            diff_exc,
        )


@task
def download_json_files_from_s3(
    match_id: int,
    parser_result: Dict[str, Any],
    **context
) -> Dict[str, Any]:
    """
    Task: Download JSON files from S3 to local staging directory.

    Args:
        match_id: Match ID
        parser_result: XCom output from parser task containing s3_json_path and files_created

    Returns:
        Dict with local_json_dir path and file list
    """
    s3_json_path = parser_result.get("s3_json_path")
    files_created = parser_result.get("files_created", [])

    if not s3_json_path:
        raise ValueError("parser_result missing s3_json_path")

    logger.info(f"Downloading {len(files_created)} JSON files from {s3_json_path}")

    # Parse S3 path
    if not s3_json_path.startswith("s3://"):
        raise ValueError(f"Invalid S3 path: {s3_json_path}")

    parts = s3_json_path[5:].rstrip("/").split("/", 1)
    bucket = parts[0]
    prefix = parts[1] if len(parts) > 1 else ""

    # Setup local directory
    local_json_dir = LOCAL_STAGING_DIR / str(match_id) / "json"
    local_json_dir.mkdir(parents=True, exist_ok=True)

    # Download files
    s3_client = setup_s3_client()
    downloaded_files = []

    for filename in files_created:
        s3_key = f"{prefix}/{filename}"
        local_path = local_json_dir / filename

        logger.info(f"Downloading s3://{bucket}/{s3_key} -> {local_path}")
        s3_client.download_file(bucket, s3_key, str(local_path))
        downloaded_files.append(str(local_path))

    logger.info(f"Downloaded {len(downloaded_files)} JSON files to {local_json_dir}")

    return {
        "local_json_dir": str(local_json_dir),
        "files_downloaded": downloaded_files,
        "match_id": match_id
    }


@task(retries=2, retry_delay=timedelta(seconds=10))
def convert_json_to_parquet(
    parser_result: Dict[str, Any],
    **context
) -> Dict[str, Any]:
    """
    Task: Convert JSON files to Parquet with TRANSACTIONAL behavior.

    All files must succeed or none - transaction-like conversion:
    - Converts all JSON files to Parquet
    - If ANY file fails, deletes all partial parquet files and raises error
    - Airflow will retry up to 2 times with 10 second delay between retries
    - Provides detailed error logging for each file conversion

    Args:
        parser_result: XCom output from parser task containing local_json_path

    Returns:
        Dict with local_parquet_dir path and file list

    Raises:
        RuntimeError: If any file conversion fails (triggers retry)
    """
    # Import conversion functions directly instead of subprocess
    import gc
    import sys
    sys.path.insert(0, '/opt/airflow/dags/scripts')
    from convert_json_to_parquet import convert_json_to_parquet as convert_file

    local_json_path = parser_result.get("local_json_path")
    if not local_json_path:
        raise ValueError("parser_result must contain 'local_json_path' (local mode required)")

    local_json_dir = Path(local_json_path)
    match_id = parser_result.get("match_id", 0)
    parser_dem_file_key = str(parser_result.get("dem_file_key") or "").strip()
    parser_map_partition = parser_result.get("map_partition")
    parser_s3_key = str(parser_result.get("s3_key") or "").strip()
    parser_demo_local_path = str(parser_result.get("demo_local_path") or "").strip()

    logger.info(f"Using local JSON directory: {local_json_dir}")

    # Verify input directory exists and has JSON files
    if not local_json_dir.exists():
        raise RuntimeError(f"Input JSON directory does not exist: {local_json_dir}")

    json_files = list(local_json_dir.glob("*.json"))
    if not json_files:
        raise RuntimeError(f"No JSON files found in input directory: {local_json_dir}")

    # Get retry info from Airflow context
    ti = context.get("ti") or context.get("task_instance")
    try_number = ti.try_number if ti else 1

    # Prefer mapped parser payload; keep XCom fallback for legacy single-demo runs.
    dem_file_key = parser_dem_file_key
    if not dem_file_key and ti:
        dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed")

    if not dem_file_key:
        logger.warning("dem_file_key not found in XCom, map_name will be 'unknown' in parquet files")
        dem_file_key = "unknown"

    # Use a per-demo parquet dir to avoid cross-map collisions for same match_id
    clean_dem_key = _clean_dem_file_key(dem_file_key)
    local_parquet_dir = LOCAL_STAGING_DIR / f"{match_id}_{clean_dem_key}" / "parquet"
    local_parquet_dir.mkdir(parents=True, exist_ok=True)

    logger.info(f"đź”„ Conversion attempt {try_number}/3")
    logger.info(f"Converting {len(json_files)} JSON files to Parquet: {local_json_dir} -> {local_parquet_dir}")
    logger.info(f"JSON files to convert: {[f.name for f in json_files]}")
    logger.info(f"âš ď¸Ź  TRANSACTIONAL MODE: All {len(json_files)} files must succeed or none will be kept")

    # Convert each file individually with detailed error logging
    # Use transaction-like approach: all succeed or none
    parquet_files = []
    failed_files = []
    conversion_error = None

    try:
        for json_file in json_files:
            file_type = json_file.stem
            parquet_file = local_parquet_dir / f"{file_type}.parquet"

            logger.info(f"Converting {json_file.name} -> {parquet_file.name}")

            try:
                # Call conversion function directly - full traceback on error
                success = convert_file(
                    json_file=json_file,
                    parquet_file=parquet_file,
                    file_type=file_type,
                    dem_file_key=dem_file_key
                )

                if success:
                    if parquet_file.exists():
                        parquet_files.append(str(parquet_file))
                        logger.info(f"âś“ Successfully converted {json_file.name}")
                    else:
                        error_msg = f"Conversion returned success but file doesn't exist: {parquet_file}"
                        logger.error(f"âś— {error_msg}")
                        failed_files.append(json_file.name)
                        conversion_error = RuntimeError(error_msg)
                        break  # Stop on first failure
                else:
                    error_msg = f"Conversion failed for {json_file.name}"
                    logger.error(f"âś— {error_msg}")
                    failed_files.append(json_file.name)
                    conversion_error = RuntimeError(error_msg)
                    break  # Stop on first failure

            except Exception as e:
                logger.error(f"âś— Exception converting {json_file.name}: {type(e).__name__}: {e}")
                logger.exception(f"Full traceback for {json_file.name}:")
                failed_files.append(json_file.name)
                conversion_error = e
                break  # Stop on first failure
            finally:
                # The converter handles large JSON payloads; force collection between files
                # to reduce peak RSS during this long-lived task process.
                gc.collect()

        # Check transaction result
        if failed_files or conversion_error:
            # ROLLBACK: Delete all partial parquet files
            logger.error(f"âťŚ TRANSACTION FAILED: {len(failed_files)} file(s) failed: {failed_files}")
            logger.error(f"đź—‘ď¸Ź  ROLLBACK: Deleting all {len(parquet_files)} partial parquet files from {local_parquet_dir}")

            cleanup_count = 0
            for parquet_path in parquet_files:
                try:
                    Path(parquet_path).unlink()
                    cleanup_count += 1
                except Exception as cleanup_error:
                    logger.warning(f"Failed to delete {parquet_path}: {cleanup_error}")

            logger.info(f"đź—‘ď¸Ź  Cleaned up {cleanup_count}/{len(parquet_files)} partial files")

            # Raise error to trigger Airflow retry
            error_msg = f"Conversion failed for {len(failed_files)} file(s): {failed_files}. All partial files deleted."
            if try_number < 3:
                logger.warning(f"âŹł Will retry in 10 seconds... (attempt {try_number + 1}/3)")
            else:
                logger.error(f"âťŚ FINAL FAILURE after 3 attempts")

            raise RuntimeError(error_msg) from conversion_error

        # COMMIT: All files converted successfully
        logger.info(f"âś… TRANSACTION COMMITTED: All {len(json_files)} files converted successfully")
        logger.info(f"Created {len(parquet_files)} Parquet files: {[Path(f).name for f in parquet_files]}")

        return {
            "local_parquet_dir": str(local_parquet_dir),
            "parquet_files": parquet_files,
            "match_id": match_id,
            "local_json_path": str(local_json_dir),
            "dem_file_key": dem_file_key,
            "map_partition": parser_map_partition,
            "s3_key": parser_s3_key,
            "demo_local_path": parser_demo_local_path,
        }

    except Exception as e:
        # Catch-all for unexpected errors - still cleanup
        logger.error(f"âťŚ Unexpected error during conversion: {type(e).__name__}: {e}")
        if parquet_files:
            logger.error(f"đź—‘ď¸Ź  Emergency cleanup: Deleting {len(parquet_files)} partial files")
            for parquet_path in parquet_files:
                try:
                    Path(parquet_path).unlink()
                except Exception:
                    pass
        gc.collect()
        raise


def _is_merge_semantic_int64_field(field_name: str) -> bool:
    normalized = str(field_name or "").strip().lower()
    return normalized.endswith("_steam_id") or normalized.endswith("_hltv_id")


def _build_schema_with_semantic_int_overrides(source_schema):
    import pyarrow as pa
    import pyarrow.types as pat

    fields = []
    for field in source_schema:
        if _is_merge_semantic_int64_field(field.name):
            if not (pat.is_integer(field.type) or pat.is_floating(field.type)):
                raise ValueError(
                    "merge_match_tables cannot harmonize "
                    f"{field.name} from type {field.type} to int64"
                )
            fields.append(
                pa.field(
                    field.name,
                    pa.int64(),
                    nullable=field.nullable,
                    metadata=field.metadata,
                )
            )
            continue
        fields.append(field)
    return pa.schema(fields, metadata=source_schema.metadata)


def _build_unified_merge_schema(source_paths):
    import pyarrow as pa
    import pyarrow.parquet as pq

    source_schemas = [pq.ParquetFile(path).schema_arrow for path in source_paths]
    if not source_schemas:
        raise ValueError("merge_match_tables requires at least one source schema")
    patched_schemas = [
        _build_schema_with_semantic_int_overrides(schema)
        for schema in source_schemas
    ]
    return pa.unify_schemas(patched_schemas)


def _coerce_semantic_int64_column(
    column,
    *,
    field_name: str,
    source_label: str,
):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.types as pat

    if column.type == pa.int64():
        return column
    if pat.is_integer(column.type):
        return pc.cast(column, target_type=pa.int64(), safe=True)
    if not pat.is_floating(column.type):
        raise ValueError(
            "merge_match_tables cannot coerce "
            f"{field_name} from unsupported type {column.type} in {source_label}"
        )

    non_null = pc.drop_null(column)
    if len(non_null) > 0:
        finite_mask = pc.is_finite(non_null)
        if not bool(pc.all(finite_mask).as_py()):
            raise ValueError(
                "merge_match_tables cannot coerce "
                f"{field_name} with non-finite float values in {source_label}"
            )

        integral_mask = pc.equal(non_null, pc.floor(non_null))
        if not bool(pc.all(integral_mask).as_py()):
            non_integral_values = pc.filter(non_null, pc.invert(integral_mask))
            sample_values = non_integral_values.slice(0, 5).to_pylist()
            raise ValueError(
                "merge_match_tables cannot coerce "
                f"{field_name} to int64 due to non-integral float values "
                f"in {source_label}: {sample_values}"
            )

    return pc.cast(column, target_type=pa.int64(), safe=True)


def _align_table_to_schema(table, target_schema):
    """Align a table to the target schema (fill missing fields with nulls)."""
    import pyarrow as pa
    import pyarrow.compute as pc

    aligned_columns = []
    table_schema_names = set(table.schema.names)
    for field in target_schema:
        if field.name in table_schema_names:
            column = table.column(field.name)
            if not column.type.equals(field.type):
                if _is_merge_semantic_int64_field(field.name) and field.type == pa.int64():
                    column = _coerce_semantic_int64_column(
                        column,
                        field_name=field.name,
                        source_label="merge source batch",
                    )
                else:
                    column = pc.cast(column, target_type=field.type, safe=False)
            aligned_columns.append(column)
        else:
            aligned_columns.append(pa.nulls(table.num_rows, type=field.type))
    return pa.Table.from_arrays(aligned_columns, schema=target_schema)


@task(multiple_outputs=False)
def merge_match_tables(
    conversion_results,
) -> Dict[str, Any]:
    """Merge mapped per-demo parquet outputs into one parquet file per table for a DAG run."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    # Handle Airflow 3.x XCom objects.
    if hasattr(conversion_results, "result"):
        conversion_results = conversion_results.result

    if isinstance(conversion_results, dict):
        normalized_results = [conversion_results]
    elif isinstance(conversion_results, list):
        normalized_results = []
        for item in conversion_results:
            if hasattr(item, "result"):
                item = item.result
            if isinstance(item, dict):
                normalized_results.append(item)
    else:
        normalized_results = []

    if not normalized_results:
        raise ValueError("merge_match_tables requires at least one conversion result")

    match_ids = sorted(
        {
            int(item["match_id"])
            for item in normalized_results
            if item.get("match_id") is not None
        }
    )
    if not match_ids:
        raise ValueError("merge_match_tables requires at least one match_id in conversion results")
    primary_match_id = match_ids[0]

    match_key_rows: List[Dict[str, Any]] = []
    for match_id_value in match_ids:
        keys_for_match = {
            int(item["match_key"])
            for item in normalized_results
            if _coerce_optional_int(item.get("match_id")) == match_id_value
            and item.get("match_key") is not None
        }
        if len(keys_for_match) > 1:
            raise ValueError(
                f"Conflicting match_key values for match_id={match_id_value}: {sorted(keys_for_match)}"
            )
        match_key_rows.append(
            {
                "match_id": match_id_value,
                "match_key": next(iter(keys_for_match), None),
            }
        )

    primary_match_key = next(
        (
            item.get("match_key")
            for item in match_key_rows
            if int(item["match_id"]) == primary_match_id
        ),
        None,
    )

    resolved_dates = sorted(
        {
            str(item.get("resolved_match_date") or "").strip()
            for item in normalized_results
            if str(item.get("resolved_match_date") or "").strip()
        }
    )
    if not resolved_dates:
        raise ValueError("merge_match_tables requires resolved_match_date in conversion results")
    primary_resolved_match_date = resolved_dates[0]

    merge_batch_rows = max(1024, int(os.getenv("MERGE_PARQUET_BATCH_ROWS", "65536")))
    merge_root = LOCAL_STAGING_DIR / f"run_{primary_match_id}_merged_{uuid.uuid4().hex[:10]}"
    merged_dir = merge_root / "parquet"
    merged_dir.mkdir(parents=True, exist_ok=True)

    table_to_sources: Dict[str, List[Path]] = {}
    for item in normalized_results:
        parquet_files = item.get("parquet_files") or []
        if not parquet_files:
            parquet_dir = item.get("local_parquet_dir")
            if parquet_dir:
                parquet_files = [str(path) for path in Path(parquet_dir).glob("*.parquet")]

        for parquet_file in parquet_files:
            source_path = Path(parquet_file)
            if not source_path.exists():
                logger.warning("Skipping missing parquet source during merge: %s", source_path)
                continue
            table_to_sources.setdefault(source_path.stem, []).append(source_path)

    if not table_to_sources:
        raise ValueError("merge_match_tables found no parquet files to merge")

    merged_files: List[str] = []
    table_row_counts: Dict[str, int] = {}

    for table_name in sorted(table_to_sources):
        source_paths = sorted(table_to_sources[table_name], key=lambda value: str(value))
        destination = merged_dir / f"{table_name}.parquet"
        writer = None
        total_rows = 0

        try:
            unified_schema = _build_unified_merge_schema(source_paths)

            for source_path in source_paths:
                parquet_file = pq.ParquetFile(source_path)
                for batch in parquet_file.iter_batches(batch_size=merge_batch_rows):
                    table = pa.Table.from_batches([batch])
                    table = _align_table_to_schema(table, unified_schema)

                    if writer is None:
                        writer = pq.ParquetWriter(destination, unified_schema, compression="snappy")

                    writer.write_table(table)
                    total_rows += table.num_rows
        finally:
            if writer is not None:
                writer.close()

        merged_files.append(str(destination))
        table_row_counts[table_name] = total_rows

    logger.info(
        "Merged %s demo parquet outputs into %s table files for run scope (match_ids=%s)",
        len(normalized_results),
        len(merged_files),
        match_ids,
    )

    return {
        "local_parquet_dir": str(merged_dir),
        "parquet_files": merged_files,
        "match_id": primary_match_id,
        "match_key": primary_match_key,
        "resolved_match_date": primary_resolved_match_date,
        "run_match_ids": match_ids,
        "run_match_keys": match_key_rows,
        "run_resolved_match_dates": resolved_dates,
        "inventory_schema_normalized": all(
            bool(item.get("inventory_schema_normalized")) for item in normalized_results
        ),
        "merged_demo_count": len(normalized_results),
        "table_row_counts": table_row_counts,
    }


def _resolve_bronze_target(output_bucket: str | None, bronze_prefix: str | None) -> tuple[str, str]:
    """Bucket and prefix of the bronze tables: the explicit values, else the environment's."""
    bucket = str(output_bucket or require_env("S3_BUCKET_BRONZE")).strip()
    if bronze_prefix is None:
        prefix = os.getenv("S3_BRONZE_PREFIX", "bronze_v3").strip("/") or "bronze_v3"
    else:
        prefix = str(bronze_prefix).strip("/")
    return bucket, prefix


@task(multiple_outputs=False, execution_timeout=timedelta(minutes=30))
def refuse_duplicate_demos(
    processed_results,
    output_bucket: str | None = None,
    bronze_prefix: str | None = None,
    fail_on_refusal: bool = False,
    **context,
) -> Dict[str, Any] | List[Dict[str, Any]]:
    """
    Task: Keep a demo whose game bronze already holds under another map key from landing.

    The processing results of the run's demos pass through; a demo refused by
    ``cs_data_pipeline.utils.duplicate_demo_check`` against the bronze ``kill_events`` of
    ``output_bucket``/``bronze_prefix`` (defaults: the upload's) comes out as a failed result
    carrying the reason. With ``fail_on_refusal`` the task fails instead, for a run whose
    upload does not read the results' success flag. Reprocessing a map key is not refused.

    A demo that lands over a holder of its game (a foreign copy that landed first, with fewer
    of the HLTV team names) is passed on under the XCom key ``LANDED_OVER_XCOM_KEY``
    (``tasks.landing_check_contract``; the DAGs run this task as ``LANDING_CHECK_TASK_ID``) with a
    note naming both keys and the holder's match_date, the silver date to rebuild.
    ``upload_parquet_to_minio`` sends the notes to Slack once it has written the demo, so a
    failed upload reports no landing.
    """
    from cs_data_pipeline.utils.duplicate_demo_check import (
        KILL_EVENTS_TABLE,
        open_landed_kills,
        refuse_duplicate_results,
    )
    from tasks.demo_batch_context import normalize_processed_map_results
    from tasks.landing_check_contract import LANDED_OVER_XCOM_KEY

    if hasattr(processed_results, "result"):
        processed_results = processed_results.result
    results = normalize_processed_map_results(processed_results)

    bucket, prefix = _resolve_bronze_target(output_bucket, bronze_prefix)
    table_uri = f"s3://{bucket}/{prefix}/{KILL_EVENTS_TABLE}" if prefix else f"s3://{bucket}/{KILL_EVENTS_TABLE}"
    storage_options = lake_storage_options(LakeSettings.from_environment(), allow_unsafe_rename=False)
    started_at = time.perf_counter()
    check = refuse_duplicate_results(results, open_landed_kills(table_uri, storage_options))
    checked = check.results
    refused = [
        after["error_message"]
        for before, after in zip(results, checked)
        if before.get("success", True) and not after.get("success", True)
    ]
    logger.info(
        "DUPLICATE_DEMO_CHECK table=%s demos=%d refused=%d landed_over=%d seconds=%.1f",
        table_uri,
        len(results),
        len(refused),
        len(check.landed_over),
        time.perf_counter() - started_at,
    )
    if refused and fail_on_refusal:
        from airflow.exceptions import AirflowFailException

        raise AirflowFailException(" ".join(refused))
    ti = context.get("ti") or context.get("task_instance")
    if ti is not None:
        ti.xcom_push(
            key=LANDED_OVER_XCOM_KEY,
            value={
                "checked_against": table_uri,
                "notes": [
                    {"match_id": match_id, "map_partition": map_partition, "note": note}
                    for (match_id, map_partition), note in check.landed_over.items()
                ],
            },
        )
    if isinstance(processed_results, dict):
        return checked[0]
    return checked


def _alert_demos_landed_over(context: Dict[str, Any], uploaded_match_ids: List[int], target_uri: str) -> None:
    """Send one Slack message naming the demos of ``uploaded_match_ids`` that landed over a holder of their game.

    The notes are those ``refuse_duplicate_demos`` passed on in this run; the upload calls this only after it
    has written the matches. Without ``SLACK_WEBHOOK_URL`` the message is a log line.
    """
    from tasks.landing_check_contract import LANDED_OVER_XCOM_KEY, LANDING_CHECK_TASK_ID

    ti = context.get("ti") or context.get("task_instance")
    if ti is None:
        return
    landed_over = ti.xcom_pull(task_ids=LANDING_CHECK_TASK_ID, key=LANDED_OVER_XCOM_KEY)
    if not landed_over:
        return
    uploaded = {int(match_id) for match_id in uploaded_match_ids}
    notes = [entry["note"] for entry in landed_over["notes"] if int(entry["match_id"]) in uploaded]
    if not notes:
        return
    from tasks.shared.slack_alerts import send_slack_message

    send_slack_message(
        "\n".join(
            [
                f":warning: *Duplicate demo landed over a foreign copy* ({len(notes)}, written to "
                f"`{target_uri}`, checked against `{landed_over['checked_against']}`). Rebuild silver for "
                "each named match_date so that duplicate_recording rejects the copy:",
                *(f"- {note}" for note in notes),
            ]
        )
    )


@task(multiple_outputs=False)
def upload_parquet_to_minio(
    conversion_result,
    output_bucket: str | None = None,
    bronze_prefix: str | None = None,
    **context
) -> Dict[str, Any] | List[Dict[str, Any]]:
    """
    Task: Write Parquet files to MinIO as primary Delta tables.

    Writes Delta tables to MinIO at:
    s3://{output_bucket}/{bronze_prefix}/{table_name}/
    or, when prefix is empty:
    s3://{output_bucket}/{table_name}/

    Notes:
    - Bronze Delta partitioning is fixed to `match_date`.
    - Uploads are idempotent per match slice: the exact (match_id,
      map_partition) pairs about to be written are deleted from the target
      table right before each append, so Airflow retries and force_reprocess
      re-runs never duplicate rows.

    Args:
        conversion_result: XCom output from conversion task
        output_bucket: Optional explicit bucket override (defaults to S3_BUCKET_BRONZE env)
        bronze_prefix: Optional explicit prefix override (defaults to S3_BRONZE_PREFIX env)

    Returns:
        Structured per-match upload contract with deterministic success/failure fields.
    """
    if hasattr(conversion_result, "result"):
        actual_conversion_result = conversion_result.result
    else:
        actual_conversion_result = conversion_result

    if not isinstance(actual_conversion_result, dict):
        return _build_upload_result_contract(
            success=False,
            stage="merge",
            match_id=None,
            match_key=None,
            error_message=_format_upload_error_message(
                stage="merge",
                match_id=None,
                detail="conversion_result must be a dictionary",
            ),
            failure_class="validation_error",
        )

    match_id = _coerce_optional_int(actual_conversion_result.get("match_id"))
    local_parquet_dir_raw = str(actual_conversion_result.get("local_parquet_dir") or "").strip()
    match_key = actual_conversion_result.get("match_key")
    run_match_ids = sorted(
        {
            int(value)
            for value in (actual_conversion_result.get("run_match_ids") or [])
            if _coerce_optional_int(value) is not None
        }
    )
    run_match_key_by_match_id: Dict[int, Any] = {}
    for row in actual_conversion_result.get("run_match_keys") or []:
        if not isinstance(row, dict):
            continue
        row_match_id = _coerce_optional_int(row.get("match_id"))
        if row_match_id is None:
            continue
        run_match_key_by_match_id[int(row_match_id)] = row.get("match_key")

    if match_id is None and run_match_ids:
        match_id = int(run_match_ids[0])
    if match_id is not None and match_id not in run_match_ids:
        run_match_ids = sorted(set(run_match_ids + [int(match_id)]))
    if match_id is not None:
        match_key = run_match_key_by_match_id.get(int(match_id), match_key)

    output_contract_match_ids = list(run_match_ids)
    if not output_contract_match_ids and match_id is not None:
        output_contract_match_ids = [int(match_id)]

    resolved_match_date = str(actual_conversion_result.get("resolved_match_date") or "").strip()
    run_resolved_match_dates = sorted(
        {
            str(value).strip()
            for value in (actual_conversion_result.get("run_resolved_match_dates") or [])
            if str(value).strip()
        }
    )
    if not resolved_match_date and run_resolved_match_dates:
        resolved_match_date = run_resolved_match_dates[0]

    inventory_schema_normalized = bool(actual_conversion_result.get("inventory_schema_normalized"))
    conversion_dem_file_key = str(actual_conversion_result.get("dem_file_key") or "").strip()
    conversion_map_partition = _coerce_optional_int(actual_conversion_result.get("map_partition"))
    table_row_counts = actual_conversion_result.get("table_row_counts") or {}
    ti = context.get("ti") or context.get("task_instance")
    dem_file_key = conversion_dem_file_key
    if not dem_file_key and ti:
        dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed")
    map_partition = conversion_map_partition

    def _build_upload_contract_output(
        *,
        success: bool,
        stage: str,
        error_message: str | None,
        failure_class: str,
        uploaded_files: List[str] | None = None,
        table_metrics: List[Dict[str, Any]] | None = None,
        failed_tables: List[Dict[str, Any]] | None = None,
        s3_parquet_path: str | None = None,
        partition_structure: str | None = None,
    ) -> Dict[str, Any] | List[Dict[str, Any]]:
        common_payload = {
            "success": success,
            "stage": stage,
            "error_message": error_message,
            "failure_class": failure_class,
            "uploaded_files": uploaded_files,
            "table_metrics": table_metrics,
            "failed_tables": failed_tables,
            "s3_parquet_path": s3_parquet_path,
            "match_date": resolved_match_date or None,
            "dem_file_key": dem_file_key,
            "s3_key": actual_conversion_result.get("s3_key"),
            "demo_local_path": actual_conversion_result.get("demo_local_path"),
            "map_partition": map_partition,
            "partition_structure": partition_structure,
            "table_row_counts": table_row_counts,
        }

        if not output_contract_match_ids:
            return _build_upload_result_contract(
                match_id=match_id,
                match_key=match_key,
                **common_payload,
            )

        payloads = []
        for contract_match_id in output_contract_match_ids:
            payloads.append(
                _build_upload_result_contract(
                    match_id=int(contract_match_id),
                    match_key=run_match_key_by_match_id.get(int(contract_match_id), match_key),
                    **common_payload,
                )
            )

        if len(payloads) == 1:
            return payloads[0]
        return payloads

    if not local_parquet_dir_raw:
        return _build_upload_contract_output(
            success=False,
            stage="merge",
            error_message=_format_upload_error_message(
                stage="merge",
                match_id=match_id,
                detail="conversion_result missing required local_parquet_dir",
            ),
            failure_class="validation_error",
        )

    if match_id is None and not output_contract_match_ids:
        return _build_upload_contract_output(
            success=False,
            stage="merge",
            error_message=_format_upload_error_message(
                stage="merge",
                match_id=None,
                detail="conversion_result missing required match_id",
            ),
            failure_class="validation_error",
        )

    if not resolved_match_date:
        return _build_upload_contract_output(
            success=False,
            stage="merge",
            error_message=_format_upload_error_message(
                stage="merge",
                match_id=match_id,
                detail="conversion_result missing required resolved_match_date",
            ),
            failure_class="validation_error",
        )

    local_parquet_dir = Path(local_parquet_dir_raw)

    output_bucket, bronze_prefix = _resolve_bronze_target(output_bucket, bronze_prefix)

    configured_partition_by = [
        column.strip()
        for column in os.getenv("DELTA_PARTITION_BY", "match_date").split(",")
        if column.strip()
    ]
    if configured_partition_by and configured_partition_by != ["match_date"]:
        logger.warning(
            "DELTA_PARTITION_BY=%s ignored for bronze upload mode; forcing partition_by=['match_date']",
            ",".join(configured_partition_by),
        )
    delta_partition_by = ["match_date"]

    s3_parquet_path = (
        f"s3://{output_bucket}/{bronze_prefix}/"
        if bronze_prefix
        else f"s3://{output_bucket}/"
    )

    if bronze_prefix:
        destination_path_hint = f"{output_bucket}/{bronze_prefix}/{{table_name}}"
    else:
        destination_path_hint = f"{output_bucket}/{{table_name}}"
    logger.info(
        "Writing Delta tables to MinIO as the primary storage layer under %s",
        destination_path_hint,
    )

    lake_settings = LakeSettings.from_environment()
    target_file_size = int(os.getenv("DELTA_TARGET_FILE_SIZE_BYTES", str(512 * 1024 * 1024)))
    if target_file_size <= 0:
        target_file_size = None

    storage_options = lake_storage_options(lake_settings, allow_unsafe_rename=True)

    skip_tables = {
        name.strip()
        for name in os.getenv("MINIO_SKIP_TABLES", "game_flow_events,match_metadata").split(",")
        if name.strip()
    }
    max_parallel_table_writes = max(1, int(os.getenv("MINIO_UPLOAD_TABLE_WORKERS", "2")))
    max_parallel_table_writes = min(max_parallel_table_writes, 8)
    stream_batch_rows = max(1024, int(os.getenv("MINIO_UPLOAD_BATCH_ROWS", "131072")))

    delta_tables: List[str] = []
    stage_started_at = time.perf_counter()
    stage_metrics: List[Dict[str, Any]] = []
    stage_failure_class = "none"
    stage_failure_message: str | None = None
    parquet_files = sorted(Path(local_parquet_dir).glob("*.parquet"), key=lambda path: path.stem)

    if not parquet_files:
        return _build_upload_contract_output(
            success=False,
            stage="merge",
            error_message=_format_upload_error_message(
                stage="merge",
                match_id=match_id,
                detail=f"no parquet files found in merge output directory: {local_parquet_dir}",
            ),
            failure_class="validation_error",
            s3_parquet_path=s3_parquet_path,
            partition_structure="match_date=<dynamic>",
        )

    logger.info(
        "MinIO upload runtime config: table_workers=%s stream_batch_rows=%s parquet_tables=%s partition_by=%s",
        max_parallel_table_writes,
        stream_batch_rows,
        len(parquet_files),
        ",".join(delta_partition_by),
    )

    class _TableWriteFailed(RuntimeError):
        def __init__(self, original_error: Exception, table_metrics: Dict[str, Any]) -> None:
            super().__init__(str(original_error))
            self.original_error = original_error
            self.table_metrics = table_metrics

    def _init_table_metrics(table_name: str) -> Dict[str, Any]:
        return {
            "table_name": table_name,
            "status": "success",
            "write_attempts": 0,
            "schema_merge_retries": 0,
            "missing_table_fallbacks": 0,
            "timestamp_feature_upgrades": 0,
            "pre_append_deleted": False,
            "failure_class": "none",
            "failure_type": "none",
            "is_timeout": False,
            "retry_markers": [],
        }

    def _log_table_metric(table_metrics: Dict[str, Any], elapsed_seconds: float) -> None:
        retry_markers = ",".join(table_metrics["retry_markers"]) or "none"
        logger.info(
            "UPLOAD_TABLE_METRIC table=%s status=%s elapsed_seconds=%.3f write_attempts=%d "
            "schema_merge_retries=%d missing_table_fallbacks=%d timestamp_feature_upgrades=%d "
            "pre_append_deleted=%s retry_markers=%s failure_class=%s failure_type=%s is_timeout=%s",
            table_metrics["table_name"],
            table_metrics["status"],
            elapsed_seconds,
            table_metrics["write_attempts"],
            table_metrics["schema_merge_retries"],
            table_metrics["missing_table_fallbacks"],
            table_metrics["timestamp_feature_upgrades"],
            str(table_metrics["pre_append_deleted"]).lower(),
            retry_markers,
            table_metrics["failure_class"],
            table_metrics["failure_type"],
            str(table_metrics["is_timeout"]).lower(),
        )

    def _write_single_table(parquet_file: Path) -> Dict[str, Any]:
        table_name = parquet_file.stem
        table_started_at = time.perf_counter()
        table_metrics = _init_table_metrics(table_name)

        try:
            if table_name in skip_tables:
                table_metrics["status"] = "skipped"
                logger.info("Skipping %s for MinIO upload (MINIO_SKIP_TABLES)", table_name)
                return {"table_metrics": table_metrics, "delta_uri": None}

            if bronze_prefix:
                delta_table_uri = f"s3://{output_bucket}/{bronze_prefix}/{table_name}"
            else:
                delta_table_uri = f"s3://{output_bucket}/{table_name}"
            logger.info("Writing Delta table %s -> %s", table_name, delta_table_uri)

            import pyarrow.dataset as ds
            import pyarrow.parquet as pq
            from deltalake import write_deltalake

            dataset = ds.dataset(str(parquet_file), format="parquet")
            parquet_schema = dataset.schema
            if "match_date" not in parquet_schema.names:
                raise ValueError(
                    f"{parquet_file.name} is missing required match_date column before MinIO write"
                )
            _validate_bronze_schema_contract(table_name, parquet_schema)

            allow_schema_merge_fallback = (
                os.getenv("DELTA_ALLOW_SCHEMA_MERGE_FALLBACK", "true").strip().lower() == "true"
            )
            use_streaming_reader = _is_streaming_upload_candidate(
                parquet_schema,
                inventory_schema_normalized,
            )

            if use_streaming_reader:
                logger.info(
                    "Using streaming upload reader for %s (batch_rows=%s)",
                    table_name,
                    stream_batch_rows,
                )
                incoming_table_for_schema_diff = None
                # Slice-pair derivation reads only the two narrow int64 partition
                # columns (columnar projection), so the extra scan is negligible
                # next to the full-row streamed write below; tapping the write
                # reader instead would complicate the write path for no real win.
                slice_pairs = _extract_match_slice_pairs(
                    dataset.scanner(columns=["match_id", "map_partition"]).to_table()
                )

                def _build_delta_data():
                    return dataset.scanner(batch_size=stream_batch_rows).to_reader()
            else:
                arrow_table = pq.read_table(parquet_file)
                if inventory_schema_normalized and _inventory_columns_already_normalized(arrow_table):
                    logger.info(
                        "Skipping inventory normalization for %s (already normalized upstream)",
                        table_name,
                    )
                else:
                    if inventory_schema_normalized and not _inventory_fields_already_normalized(parquet_schema):
                        logger.warning(
                            "Upstream marked inventory schema as normalized but %s needs normalization; applying fallback",
                            table_name,
                        )
                    arrow_table = _normalize_inventory_columns_arrow(arrow_table, table_name)
                    arrow_table = _ensure_inventory_schema_arrow(arrow_table, table_name)

                arrow_table = _normalize_grenade_columns_arrow(arrow_table, table_name)
                arrow_table = _ensure_partition_columns_int64(arrow_table, int(match_id))
                incoming_table_for_schema_diff = arrow_table
                slice_pairs = _extract_match_slice_pairs(arrow_table)

                def _build_delta_data():
                    return arrow_table

            write_configuration = {
                "delta.enableDeletionVectors": "false",
            }

            def _write_delta(
                mode: str,
                predicate: str | None = None,
                schema_mode: str | None = None,
            ) -> None:
                table_metrics["write_attempts"] += 1
                write_kwargs = {
                    "table_or_uri": delta_table_uri,
                    "data": _build_delta_data(),
                    "mode": mode,
                    "storage_options": storage_options,
                    "target_file_size": target_file_size,
                    "partition_by": delta_partition_by,
                    "configuration": write_configuration,
                    "post_commithook_properties": writer_post_commit_properties(),
                }
                if predicate is not None:
                    write_kwargs["predicate"] = predicate
                if schema_mode is not None:
                    write_kwargs["schema_mode"] = schema_mode

                write_deltalake(**write_kwargs)

            def _write_with_schema_fallback(mode: str) -> None:
                try:
                    _write_delta(mode)
                except Exception as write_exc:
                    if not (_is_schema_mismatch_error(write_exc) and allow_schema_merge_fallback):
                        raise
                    table_metrics["schema_merge_retries"] += 1
                    table_metrics["retry_markers"].append("schema_merge")
                    if incoming_table_for_schema_diff is not None:
                        _log_schema_difference(delta_table_uri, incoming_table_for_schema_diff, storage_options)
                    logger.warning(
                        "Retrying %s for %s with schema_mode='merge' due to schema mismatch",
                        mode,
                        delta_table_uri,
                    )
                    _write_delta(mode, schema_mode="merge")

            table_metrics["pre_append_deleted"] = _delete_bronze_match_slice(
                delta_table_uri,
                slice_pairs,
                storage_options,
            )

            try:
                _write_with_schema_fallback("append")
            except Exception as exc:
                if _is_timestamp_ntz_feature_error(exc):
                    table_metrics["timestamp_feature_upgrades"] += 1
                    table_metrics["retry_markers"].append("timestamp_ntz_upgrade")
                    logger.warning(
                        "Delta table %s requires TimestampWithoutTimezone feature; attempting upgrade",
                        delta_table_uri,
                    )
                    if not _enable_timestamp_ntz_feature(delta_table_uri, storage_options):
                        raise
                    _write_with_schema_fallback("append")
                else:
                    raise

            return {"table_metrics": table_metrics, "delta_uri": delta_table_uri}
        except Exception as exc:
            table_metrics["status"] = "failed"
            table_metrics["failure_class"] = _classify_upload_failure(exc)
            table_metrics["failure_type"] = type(exc).__name__
            table_metrics["is_timeout"] = table_metrics["failure_class"] == "timeout"
            logger.error("Failed Delta write for table %s: %s", table_name, exc, exc_info=True)
            raise _TableWriteFailed(exc, table_metrics) from exc
        finally:
            elapsed_seconds = time.perf_counter() - table_started_at
            _log_table_metric(table_metrics, elapsed_seconds)

    try:
        effective_workers = min(max_parallel_table_writes, max(1, len(parquet_files)))
        if effective_workers == 1:
            for parquet_file in parquet_files:
                try:
                    result = _write_single_table(parquet_file)
                    stage_metrics.append(result["table_metrics"])
                    if result["delta_uri"]:
                        delta_tables.append(result["delta_uri"])
                except _TableWriteFailed as table_error:
                    stage_metrics.append(table_error.table_metrics)
                    raise table_error.original_error
        else:
            with ThreadPoolExecutor(
                max_workers=effective_workers,
                thread_name_prefix="minio-upload",
            ) as executor:
                future_to_parquet = {
                    executor.submit(_write_single_table, parquet_file): parquet_file
                    for parquet_file in parquet_files
                }
                consumed_futures = set()
                for future in as_completed(future_to_parquet):
                    consumed_futures.add(future)
                    try:
                        result = future.result()
                        stage_metrics.append(result["table_metrics"])
                        if result["delta_uri"]:
                            delta_tables.append(result["delta_uri"])
                    except _TableWriteFailed as table_error:
                        stage_metrics.append(table_error.table_metrics)
                        for pending_future in future_to_parquet:
                            pending_future.cancel()
                        # In-flight worker threads keep running after the first
                        # failure (executor shutdown waits for them) and their
                        # writes DO land in bronze. Harvest every remaining
                        # outcome so the failure payload truthfully reports
                        # which tables were actually uploaded. Futures already
                        # consumed by the main loop above must be skipped --
                        # re-recording them would double-count their tables.
                        for other_future in future_to_parquet:
                            if other_future in consumed_futures or other_future.cancelled():
                                continue
                            try:
                                other_result = other_future.result()
                            except _TableWriteFailed as other_error:
                                stage_metrics.append(other_error.table_metrics)
                                continue
                            stage_metrics.append(other_result["table_metrics"])
                            if other_result["delta_uri"]:
                                delta_tables.append(other_result["delta_uri"])
                        raise table_error.original_error
    except Exception as stage_exc:
        stage_failure_class = _classify_upload_failure(stage_exc)
        stage_failure_message = _format_upload_error_message(
            stage="upload",
            match_id=match_id,
            detail=f"delta table upload failed ({type(stage_exc).__name__}): {stage_exc}",
        )
    finally:
        total_elapsed_seconds = time.perf_counter() - stage_started_at
        processed_tables = len(stage_metrics)
        succeeded_tables = sum(1 for metric in stage_metrics if metric["status"] == "success")
        failed_table_count = sum(1 for metric in stage_metrics if metric["status"] == "failed")
        skipped_tables = sum(1 for metric in stage_metrics if metric["status"] == "skipped")
        logger.info(
            "UPLOAD_STAGE_SUMMARY total_elapsed_seconds=%.3f processed_tables=%d "
            "succeeded_tables=%d failed_tables=%d skipped_tables=%d parallel_workers=%d "
            "match_id=%s match_date=%s map_partition=%s stage_failure_class=%s",
            total_elapsed_seconds,
            processed_tables,
            succeeded_tables,
            failed_table_count,
            skipped_tables,
            min(max_parallel_table_writes, max(1, len(parquet_files))),
            match_id,
            resolved_match_date,
            map_partition,
            stage_failure_class,
        )

    # Defense in depth: each table's metrics/URI must appear exactly once in
    # the payload even if an outcome was ever recorded twice.
    seen_metric_tables = set()
    deduped_stage_metrics = []
    for item in stage_metrics:
        metric_table = str(item.get("table_name") or "")
        if metric_table in seen_metric_tables:
            continue
        seen_metric_tables.add(metric_table)
        deduped_stage_metrics.append(item)
    stage_metrics = sorted(deduped_stage_metrics, key=lambda item: str(item.get("table_name") or ""))
    failed_tables = [
        dict(item)
        for item in stage_metrics
        if str(item.get("status") or "") == "failed"
    ]
    delta_tables = sorted({str(path) for path in delta_tables})

    if stage_failure_message:
        return _build_upload_contract_output(
            success=False,
            stage="upload",
            error_message=stage_failure_message,
            failure_class=stage_failure_class,
            uploaded_files=delta_tables,
            table_metrics=stage_metrics,
            failed_tables=failed_tables,
            s3_parquet_path=s3_parquet_path,
            partition_structure="match_date=<dynamic>",
        )

    logger.info("Wrote %d Delta tables to MinIO with commit logs", len(delta_tables))
    if bronze_prefix:
        logger.info(
            "Example Delta table path: s3://%s/%s/{table_name}/",
            output_bucket,
            bronze_prefix,
        )
    else:
        logger.info(
            "Example Delta table path: s3://%s/{table_name}/",
            output_bucket,
        )

    partition_value_map = {
        "match_date": resolved_match_date,
        "match_id": str(match_id),
        "map_partition": str(map_partition),
    }

    _alert_demos_landed_over(context, output_contract_match_ids, s3_parquet_path)
    return _build_upload_contract_output(
        success=True,
        stage="upload",
        error_message=None,
        failure_class="none",
        uploaded_files=delta_tables,
        table_metrics=stage_metrics,
        failed_tables=failed_tables,
        s3_parquet_path=s3_parquet_path,
        partition_structure="/".join(
            f"{column}={partition_value_map.get(column, '<dynamic>')}"
            for column in delta_partition_by
        ),
    )


@task
def upload_parquet_to_azure(
    conversion_result,
    **context
) -> Dict[str, Any]:
    """
    Task: Upload Parquet files to Azure Blob Storage with three-level partitioning.

    Uploads parquet files to Azure Blob Storage (ADLS Gen2) using three-level partitioning structure:
    abfss://{container}@{storage_account}.dfs.core.windows.net/{table_name}/match_id={hltv_match_id}/map_partition={map_num}/map_name={map_name}/{table_name}.parquet

    Args:
        conversion_result: XCom output from conversion task

    Returns:
        Dict with azure_parquet_path and uploaded file list
    """
    from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

    # Handle Airflow 3.x XCom objects
    if hasattr(conversion_result, 'result'):
        actual_conversion_result = conversion_result.result
    else:
        actual_conversion_result = conversion_result

    local_parquet_dir = Path(actual_conversion_result["local_parquet_dir"])
    match_id = actual_conversion_result["match_id"]

    # Get Azure configuration from Airflow Variables
    azure_conn_id = Variable.get("azure_blob_conn_id", default_var="azure_default")
    storage_account = Variable.get("azure_storage_account", default_var="csesportsstorage")
    container_name = Variable.get("azure_container_bronze", default_var="bronze")

    # Get dem_file_key from XCom
    ti = context.get("ti") or context.get("task_instance")
    dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed")

    if not dem_file_key:
        logger.warning("dem_file_key not found in XCom, using fallback naming")
        clean_dem_key = f"match_{match_id}_unknown_map"
        map_partition = 0
        map_name = "unknown"
    else:
        # Clean dem_file_key and extract partition info
        clean_dem_key = _clean_dem_file_key(dem_file_key)
        map_partition = _extract_map_partition(clean_dem_key)

        # Extract map name from the dem_file_key
        from tasks.demo_processing_tasks_s3 import _extract_map_info_from_filename
        map_info = _extract_map_info_from_filename(dem_file_key)
        map_name = map_info.get("map_name") or "unknown"

        logger.info(f"Using cleaned dem_file_key for Azure partitioning: {clean_dem_key}")
        logger.info(f"Extracted map_partition: {map_partition}")
        logger.info(f"Extracted map_name: {map_name}")
        logger.info(f"Original dem_file_key: {dem_file_key} -> Cleaned: {clean_dem_key}")

    logger.info(f"Uploading Parquet files to Azure Blob Storage with three-level partitioning")
    logger.info(f"Storage Account: {storage_account}, Container: {container_name}")
    logger.info(f"Partitioning: match_id={match_id}/map_partition={map_partition}/map_name={map_name}")

    # Initialize Azure Blob Hook
    azure_hook = WasbHook(wasb_conn_id=azure_conn_id)
    uploaded_files = []

    for parquet_file in Path(local_parquet_dir).glob("*.parquet"):
        table_name = parquet_file.stem

        # Construct blob path with three-level partitioning:
        # {table_name}/match_id={match_id}/map_partition={map_partition}/map_name={map_name}/{table_name}.parquet
        blob_name = f"{table_name}/match_id={match_id}/map_partition={map_partition}/map_name={map_name}/{parquet_file.name}"

        logger.info(f"Uploading {table_name} -> {container_name}/{blob_name}")

        # Upload to Azure Blob Storage
        azure_hook.load_file(
            file_path=str(parquet_file),
            container_name=container_name,
            blob_name=blob_name,
            overwrite=True
        )

        # Store full ABFS URI for reference
        abfss_uri = f"abfss://{container_name}@{storage_account}.dfs.core.windows.net/{blob_name}"
        uploaded_files.append(abfss_uri)

    logger.info(f"Uploaded {len(uploaded_files)} Parquet files to Azure Blob Storage with three-level partitioning")
    logger.info(f"âś“ Three-level partitioning structure: match_id={match_id}/map_partition={map_partition}/map_name={map_name}")
    logger.info(f"âś“ Example Azure path: {table_name}/match_id={match_id}/map_partition={map_partition}/map_name={map_name}/{table_name}.parquet")

    # Return the base path with all partition levels
    base_path = f"abfss://{container_name}@{storage_account}.dfs.core.windows.net/"
    return {
        "azure_parquet_path": base_path,
        "uploaded_files": uploaded_files,
        "match_id": match_id,
        "map_partition": map_partition,
        "map_name": map_name,
        "partition_structure": f"match_id={match_id}/map_partition={map_partition}/map_name={map_name}",
        "storage_account": storage_account,
        "container_name": container_name
    }


def _remove_staging_dir(directory: Path) -> OSError | None:
    """Remove ``directory`` with its content; return the error that left it on disk."""
    try:
        shutil.rmtree(directory)
    except OSError as exc:
        # A directory another cleanup removed first is not a failed removal.
        if directory.exists():
            logger.error("Failed to remove staging directory %s: %s", directory, exc)
            return exc
    return None


@task
def cleanup_local_staging_dir(
    conversion_result: Dict[str, Any] | None = None,
    match_id: int | None = None,
    **context
) -> None:
    """
    Task: Clean up local staging directory after successful processing.
    Also cleans up parser local staging directory if it exists.

    The task runs whatever happened upstream. With neither a ``conversion_result`` (its
    producer was skipped or failed) nor a match id (the already-processed check was skipped
    or is not part of the DAG), no match directory can be named and the task succeeds.
    A directory that cannot be removed fails the task, after the others were tried.

    Args:
        conversion_result: Result naming the staging directories to remove
        match_id: Match ID
    """
    if hasattr(conversion_result, "result"):
        conversion_result = conversion_result.result
    ti = context.get("ti") or context.get("task_instance")
    if match_id is None and isinstance(conversion_result, dict):
        match_id = conversion_result.get("match_id")
    if match_id is None and ti:
        match_id = ti.xcom_pull(task_ids="check_s3_already_processed")
    if match_id is None and conversion_result is not None:
        raise ValueError("match_id not provided and not available in XCom")

    # Clean up only this run's parquet staging directory to avoid cross-run races.
    # Multiple maps from the same match_id can be parsed concurrently.
    candidate_dirs: list[Path] = []
    if isinstance(conversion_result, dict):
        local_parquet_dir = conversion_result.get("local_parquet_dir")
        if local_parquet_dir:
            parquet_dir_path = Path(local_parquet_dir)
            # conversion path ends with /parquet, parent is the per-demo staging dir.
            per_demo_staging_dir = parquet_dir_path.parent
            if per_demo_staging_dir.exists() and LOCAL_STAGING_DIR in per_demo_staging_dir.parents:
                candidate_dirs.append(per_demo_staging_dir)

    # Backward compatibility for old layout (<match_id>/...): only remove if empty.
    legacy_staging_dir = None if match_id is None else LOCAL_STAGING_DIR / str(match_id)
    if legacy_staging_dir is not None and legacy_staging_dir.exists():
        try:
            if not any(legacy_staging_dir.iterdir()):
                candidate_dirs.append(legacy_staging_dir)
            else:
                logger.info(
                    "Skipping non-empty legacy staging directory to avoid deleting concurrent data: %s",
                    legacy_staging_dir,
                )
        except Exception as exc:
            logger.warning("Could not inspect legacy staging directory %s: %s", legacy_staging_dir, exc)

    removal_errors: list[OSError] = []
    if candidate_dirs:
        removed_count = 0
        seen_dirs = set()
        for staging_dir in candidate_dirs:
            if staging_dir in seen_dirs:
                continue
            seen_dirs.add(staging_dir)
            logger.info("Cleaning up staging directory: %s", staging_dir)
            error = _remove_staging_dir(staging_dir)
            if error:
                removal_errors.append(error)
            else:
                removed_count += 1
        logger.info("Parquet staging cleanup completed (%d directories)", removed_count)
    else:
        logger.info("No run-specific parquet staging directory found for cleanup")

    # Clean up parser local staging directory.
    parser_local_dir = None
    if isinstance(conversion_result, dict):
        parser_local_dir = (
            conversion_result.get("local_parquet_path")
            or conversion_result.get("local_parquet_dir")
        )

    if not parser_local_dir and ti:
        parser_result_from_xcom = ti.xcom_pull(task_ids="parse_parser_output")
        if isinstance(parser_result_from_xcom, dict):
            parser_local_dir = (
                parser_result_from_xcom.get("local_parquet_path")
                or parser_result_from_xcom.get("local_parquet_dir")
            )

    if not parser_local_dir and ti:
        parser_context = ti.xcom_pull(task_ids="prepare_parser_context")
        if isinstance(parser_context, dict):
            parser_local_dir = parser_context.get("local_parquet_path")

    if parser_local_dir:
        parser_dir_path = Path(parser_local_dir)
        parser_base_dir = Path(os.getenv("PARSER_LOCAL_BASE_DIR", "/opt/airflow/CS_data_pipeline/temp/demo_parsing"))

        if not parser_dir_path.exists():
            logger.info("Parser local directory does not exist: %s", parser_dir_path)
        elif parser_dir_path == parser_base_dir or parser_base_dir not in parser_dir_path.parents:
            logger.warning(
                "Skipping parser local directory cleanup outside base dir %s: %s",
                parser_base_dir,
                parser_dir_path,
            )
        else:
            logger.info("Cleaning up parser local directory: %s", parser_dir_path)
            error = _remove_staging_dir(parser_dir_path)
            if error:
                removal_errors.append(error)
            else:
                logger.info("Parser local directory cleanup completed")
    else:
        logger.info("No parser local directory found in XCom")

    if removal_errors:
        raise RuntimeError(
            "Staging cleanup left directories on disk: " + "; ".join(str(error) for error in removal_errors)
        ) from removal_errors[0]
