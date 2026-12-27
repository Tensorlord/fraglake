"""Helpers for demo DAG batch payload normalization and processed filtering."""

from __future__ import annotations

import json
import logging
import re
from collections import Counter
from collections.abc import Iterable
from pathlib import PurePosixPath
from typing import Any, Dict, List, Optional, Sequence, Tuple

from cs_data_pipeline.utils.map_metadata import extract_demo_map_partition

_WINDOWS_DRIVE_PATH_RE = re.compile(r"^(?P<drive>[a-zA-Z]):[\\/]*(?P<rest>.*)$")
UPLOAD_RESULT_CONTRACT_VERSION = "upload_result.v1"
RUN_OBSERVABILITY_ARTIFACT_VERSION = "run_observability.v1"
DEMO_FEEDBACK_REQUEST_VERSION = "demo_feedback_request.v1"
logger = logging.getLogger(__name__)
MIN_VALID_MAP_PARTITION = 1
MAX_VALID_MAP_PARTITION = 7


def normalize_demo_local_path(path_value: Any) -> str:
    """Normalize local demo path values into Linux-style paths expected in Airflow."""
    text = str(path_value or "").strip()
    if not text:
        return ""

    normalized = text.replace("\\", "/")
    drive_match = _WINDOWS_DRIVE_PATH_RE.match(normalized)
    if not drive_match:
        return normalized

    drive = drive_match.group("drive").lower()
    rest = drive_match.group("rest").lstrip("/")
    if rest:
        return f"/mnt/{drive}/{rest}"
    return f"/mnt/{drive}"


def derive_map_partition_from_dem_file_key(dem_file_key: str) -> int:
    """Extract map partition from dem_file_key, defaulting missing markers to map 1."""
    return extract_demo_map_partition(dem_file_key)


def _valid_map_partition(map_partition_raw: Any) -> Optional[int]:
    map_partition = _coerce_optional_int(map_partition_raw)
    if map_partition is not None and MIN_VALID_MAP_PARTITION <= map_partition <= MAX_VALID_MAP_PARTITION:
        return map_partition
    return None


def normalize_demo_map_partition(map_partition_raw: Any, dem_file_key: str) -> int:
    """Normalize payload map partitions, falling back to filename parsing for invalid values."""
    map_partition = _valid_map_partition(map_partition_raw)
    if map_partition is not None:
        return map_partition

    return derive_map_partition_from_dem_file_key(dem_file_key)


def _explicit_map_partition_fields(source: Dict[str, Any]) -> Dict[str, int]:
    """The ``explicit_map_partition`` entry of ``source``, for a payload built from it.

    Present only when the run conf gave a valid ``map_partition``. The map number and map name then follow
    that value instead of the file name.
    """
    if "explicit_map_partition" not in source:
        return {}
    return {"explicit_map_partition": source["explicit_map_partition"]}


def derive_dem_file_key(demo_local_path: str, s3_key: str) -> str:
    """Resolve dem_file_key from local path or s3 key/uri."""
    raw_value = str(s3_key or demo_local_path or "").strip()
    if not raw_value:
        return ""
    normalized = raw_value.replace("\\", "/")
    return PurePosixPath(normalized).name


def normalize_batch_demos(conf: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Normalize legacy single-demo and new demos[] payloads into one shape."""
    demos_raw = conf.get("demos")
    if demos_raw is None:
        demos_raw = [
            {
                "demo_local_path": conf.get("demo_local_path"),
                "s3_key": conf.get("s3_key"),
                "dem_file_key": conf.get("dem_file_key"),
                "map_partition": conf.get("map_partition"),
            }
        ]
    if not isinstance(demos_raw, list):
        raise ValueError("dag_run.conf['demos'] must be a list")
    if not demos_raw:
        raise ValueError("dag_run.conf['demos'] must contain at least one demo entry")

    normalized_demos: List[Dict[str, Any]] = []
    for index, item in enumerate(demos_raw):
        if not isinstance(item, dict):
            raise ValueError(f"demos[{index}] must be an object")

        demo_local_path = normalize_demo_local_path(item.get("demo_local_path"))
        s3_key = str(item.get("s3_key") or "").strip().replace("\\", "/")
        if not demo_local_path and not s3_key:
            raise ValueError(f"demos[{index}] must include demo_local_path or s3_key")

        dem_file_key = str(item.get("dem_file_key") or "").strip()
        if not dem_file_key:
            dem_file_key = derive_dem_file_key(demo_local_path, s3_key)
        if not dem_file_key:
            raise ValueError(f"demos[{index}] missing dem_file_key and it could not be derived")

        map_partition = normalize_demo_map_partition(item.get("map_partition"), dem_file_key)

        normalized_demo: Dict[str, Any] = {
            "dem_file_key": dem_file_key,
            "map_partition": map_partition,
        }
        if _valid_map_partition(item.get("map_partition")) is not None:
            normalized_demo["explicit_map_partition"] = map_partition
        if demo_local_path:
            normalized_demo["demo_local_path"] = demo_local_path
        if s3_key:
            normalized_demo["s3_key"] = s3_key
        normalized_demos.append(normalized_demo)

    return normalized_demos


def reject_shared_map_partitions(demos: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Mark every demo of a match in which two demos resolve to one map_partition.

    Bronze replaces and appends per (match_id, map_partition), so two demos under one key would merge in it.
    Each demo of such a match comes back with a ``rejection_reason``; the demos of other matches come back
    without one. ``demos`` are flattened payloads holding each demo of a match once.
    """
    dem_file_keys_by_slice: Dict[Tuple[int, int], List[str]] = {}
    for demo in demos:
        slice_key = (int(demo["match_id"]), int(demo["map_partition"]))
        dem_file_keys_by_slice.setdefault(slice_key, []).append(str(demo["dem_file_key"]))

    shared_by_match: Dict[int, List[str]] = {}
    for (match_id, map_partition), dem_file_keys in sorted(dem_file_keys_by_slice.items()):
        if len(dem_file_keys) > 1:
            shared_by_match.setdefault(match_id, []).append(
                f"map_partition={map_partition} for {', '.join(dem_file_keys)}"
            )

    marked: List[Dict[str, Any]] = []
    for demo in demos:
        item = dict(demo)
        match_id = int(item["match_id"])
        if match_id in shared_by_match:
            item["rejection_reason"] = (
                f"match_id={match_id} rejected before parsing: demos share a map_partition "
                f"({'; '.join(shared_by_match[match_id])}). "
                "Set a distinct map_partition for each demo in dag_run.conf."
            )
        marked.append(item)
    return marked


def _coerce_required_match_id(raw_value: Any, *, field_name: str) -> int:
    """Convert match_id to int with consistent validation errors."""
    if raw_value in (None, ""):
        raise ValueError(f"{field_name} is required")
    try:
        return int(raw_value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be an integer") from exc


def _infer_match_id_from_demos(demos: Sequence[Dict[str, Any]]) -> Optional[int]:
    """Best-effort legacy fallback: infer match_id from dem_file_key prefix."""
    for demo in demos:
        dem_file_key = str(demo.get("dem_file_key") or "").strip()
        match = re.match(r"^(\d+)-", dem_file_key)
        if match:
            return int(match.group(1))
    return None


def normalize_match_batches(conf: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Normalize dag_run.conf into match-scoped demo batches.

    Supports:
    - New payload: {"matches": [{"match_id": int, "demos": [...]}, ...]}
    - Legacy payload: {"match_id": int, "demos": [...]} or single-demo legacy fields.
    """
    has_matches_payload = "matches" in conf
    if has_matches_payload:
        matches_raw = conf.get("matches")
        if not isinstance(matches_raw, list):
            raise ValueError("dag_run.conf['matches'] must be a list")
        if not matches_raw:
            raise ValueError("dag_run.conf['matches'] must contain at least one match entry")

        normalized_batches: List[Dict[str, Any]] = []
        for match_index, match_item in enumerate(matches_raw):
            if not isinstance(match_item, dict):
                raise ValueError(f"matches[{match_index}] must be an object")
            match_id = _coerce_required_match_id(
                match_item.get("match_id"),
                field_name=f"matches[{match_index}].match_id",
            )
            normalized_batches.append(
                {
                    "match_id": match_id,
                    "demos": normalize_batch_demos(match_item),
                }
            )
        return normalized_batches

    normalized_legacy_demos = normalize_batch_demos(conf)
    match_id_value = conf.get("match_id")
    if match_id_value in (None, ""):
        match_id_value = _infer_match_id_from_demos(normalized_legacy_demos)
    match_id = _coerce_required_match_id(match_id_value, field_name="match_id")
    return [
        {
            "match_id": match_id,
            "demos": normalized_legacy_demos,
        }
    ]


def flatten_match_batches(match_batches: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Flatten normalized match batches into per-demo payloads with explicit match_id."""
    flattened: List[Dict[str, Any]] = []
    for match_index, batch in enumerate(match_batches):
        if not isinstance(batch, dict):
            raise ValueError(f"match_batches[{match_index}] must be an object")
        match_id = _coerce_required_match_id(
            batch.get("match_id"),
            field_name=f"match_batches[{match_index}].match_id",
        )
        demos = batch.get("demos")
        if not isinstance(demos, list):
            raise ValueError(f"match_batches[{match_index}].demos must be a list")
        if not demos:
            raise ValueError(
                f"match_batches[{match_index}].demos must contain at least one demo entry"
            )

        for demo_index, demo in enumerate(demos):
            if not isinstance(demo, dict):
                raise ValueError(f"match_batches[{match_index}].demos[{demo_index}] must be an object")

            demo_local_path = normalize_demo_local_path(demo.get("demo_local_path"))
            s3_key = str(demo.get("s3_key") or "").strip().replace("\\", "/")
            if not demo_local_path and not s3_key:
                raise ValueError(
                    f"match_batches[{match_index}].demos[{demo_index}] must include "
                    "demo_local_path or s3_key"
                )

            dem_file_key = str(demo.get("dem_file_key") or "").strip()
            if not dem_file_key:
                dem_file_key = derive_dem_file_key(demo_local_path, s3_key)
            if not dem_file_key:
                raise ValueError(
                    f"match_batches[{match_index}].demos[{demo_index}] missing dem_file_key "
                    "and it could not be derived"
                )

            map_partition = normalize_demo_map_partition(demo.get("map_partition"), dem_file_key)

            normalized_demo: Dict[str, Any] = {
                "match_id": match_id,
                "dem_file_key": dem_file_key,
                "map_partition": map_partition,
                # From the normalized batch: its map_partition is set whether or not the conf gave one.
                **_explicit_map_partition_fields(demo),
            }
            if demo_local_path:
                normalized_demo["demo_local_path"] = demo_local_path
            if s3_key:
                normalized_demo["s3_key"] = s3_key
            flattened.append(normalized_demo)

    return flattened


def group_demos_by_match_id(
    demos: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Group demo payloads by match_id while preserving first-seen ordering."""
    grouped: Dict[int, List[Dict[str, Any]]] = {}
    match_order: List[int] = []

    for index, demo in enumerate(demos or []):
        if not isinstance(demo, dict):
            raise ValueError(f"demos[{index}] must be an object")
        match_id = _coerce_required_match_id(
            demo.get("match_id"),
            field_name=f"demos[{index}].match_id",
        )
        if match_id not in grouped:
            grouped[match_id] = []
            match_order.append(match_id)
        grouped[match_id].append(dict(demo))

    return [
        {
            "match_id": match_id,
            "demos": grouped[match_id],
        }
        for match_id in match_order
    ]


def _normalize_match_key_mapping(match_key_mapping: Any) -> Dict[int, Optional[int]]:
    """Normalize flexible match_key mapping payload into {match_id: match_key}."""
    if isinstance(match_key_mapping, dict):
        normalized: Dict[int, Optional[int]] = {}
        for key, value in match_key_mapping.items():
            match_id = _coerce_required_match_id(key, field_name="match_key_mapping.match_id")
            normalized[match_id] = _coerce_optional_int(value)
        return normalized

    if isinstance(match_key_mapping, list):
        normalized = {}
        for index, item in enumerate(match_key_mapping):
            if not isinstance(item, dict):
                continue
            match_id = _coerce_required_match_id(
                item.get("match_id"),
                field_name=f"match_key_mapping[{index}].match_id",
            )
            normalized[match_id] = _coerce_optional_int(item.get("match_key"))
        return normalized

    return {}


def group_processed_results_by_match_id(
    processed_results: Any,
    *,
    expected_demos: Optional[Sequence[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """Group mapped processing results by match_id with best-effort fallback inference."""
    expected_match_ids_by_dem_key: Dict[str, set[int]] = {}
    expected_match_order: List[int] = []
    if expected_demos:
        for grouped in group_demos_by_match_id(expected_demos):
            match_id = grouped["match_id"]
            expected_match_order.append(match_id)
            for demo in grouped["demos"]:
                dem_file_key = str(demo.get("dem_file_key") or "").strip()
                if not dem_file_key:
                    continue
                expected_match_ids_by_dem_key.setdefault(dem_file_key, set()).add(match_id)

    grouped: Dict[int, List[Dict[str, Any]]] = {}
    for item in normalize_processed_map_results(processed_results):
        normalized_item = dict(item)
        match_id = _coerce_optional_int(normalized_item.get("match_id"))
        if match_id is None:
            dem_file_key = str(normalized_item.get("dem_file_key") or "").strip()
            candidate_match_ids = expected_match_ids_by_dem_key.get(dem_file_key) or set()
            if len(candidate_match_ids) == 1:
                match_id = next(iter(candidate_match_ids))
        if match_id is None:
            continue

        normalized_item["match_id"] = match_id
        grouped.setdefault(match_id, []).append(normalized_item)

    output_order: List[int] = list(expected_match_order)
    for match_id in sorted(grouped):
        if match_id not in output_order:
            output_order.append(match_id)

    return [
        {
            "match_id": match_id,
            "results": grouped.get(match_id, []),
        }
        for match_id in output_order
    ]


def summarize_match_map_results(
    expected_demos: Sequence[Dict[str, Any]],
    processed_results: Any,
    *,
    match_key_mapping: Any = None,
) -> List[Dict[str, Any]]:
    """Build per-match success/failure summaries from mapped map outputs."""
    expected_by_match = group_demos_by_match_id(expected_demos or [])
    expected_order = [group["match_id"] for group in expected_by_match]
    expected_lookup = {
        group["match_id"]: group["demos"]
        for group in expected_by_match
    }
    processed_by_match = {
        group["match_id"]: group.get("results") or []
        for group in group_processed_results_by_match_id(
            processed_results,
            expected_demos=expected_demos,
        )
    }
    match_key_by_match_id = _normalize_match_key_mapping(match_key_mapping)

    match_ids: List[int] = list(expected_order)
    for match_id in sorted(processed_by_match):
        if match_id not in expected_lookup:
            match_ids.append(match_id)

    summaries: List[Dict[str, Any]] = []
    for match_id in match_ids:
        summary = collect_successful_map_results(
            expected_lookup.get(match_id, []),
            processed_by_match.get(match_id, []),
            match_id=match_id,
        )
        summaries.append(
            {
                **summary,
                "match_id": match_id,
                "match_key": match_key_by_match_id.get(match_id),
                "expected_demos": [dict(item) for item in expected_lookup.get(match_id, [])],
            }
        )

    return summaries


def summarize_run_fanout(demos: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Summarize run fanout pressure with deterministic match ordering."""
    grouped = group_demos_by_match_id(demos or [])
    grouped_sorted = sorted(grouped, key=lambda item: int(item["match_id"]))

    demos_per_match: List[Dict[str, int]] = []
    total_demos = 0
    for group in grouped_sorted:
        demo_count = len(group.get("demos") or [])
        total_demos += demo_count
        demos_per_match.append(
            {
                "match_id": int(group["match_id"]),
                "demo_count": int(demo_count),
            }
        )

    return {
        "total_matches": len(demos_per_match),
        "total_demos": int(total_demos),
        "demos_per_match": demos_per_match,
    }


def enforce_run_fanout_guardrails(
    demos: Sequence[Dict[str, Any]],
    *,
    max_demos_per_run: int,
    max_matches_per_run: int,
    warn_demos_per_match: int = 0,
    max_serialized_payload_bytes: Optional[int] = None,
) -> Dict[str, Any]:
    """Validate run fanout guardrails and return logging-friendly diagnostics."""
    if max_demos_per_run <= 0:
        raise ValueError("max_demos_per_run must be > 0")
    if max_matches_per_run <= 0:
        raise ValueError("max_matches_per_run must be > 0")
    if warn_demos_per_match < 0:
        raise ValueError("warn_demos_per_match must be >= 0")
    if max_serialized_payload_bytes is not None and max_serialized_payload_bytes < 0:
        raise ValueError("max_serialized_payload_bytes must be >= 0")

    summary = summarize_run_fanout(demos)
    serialized_payload_bytes = len(
        json.dumps(list(demos or []), sort_keys=True, separators=(",", ":"), default=str).encode(
            "utf-8"
        )
    )
    match_demo_counts_text = ",".join(
        f"{item['match_id']}:{item['demo_count']}"
        for item in summary["demos_per_match"]
    ) or "none"

    if summary["total_matches"] > max_matches_per_run:
        raise ValueError(
            "Run guardrail exceeded: "
            f"total_matches={summary['total_matches']} > "
            f"CS2_DEMO_MAX_MATCHES_PER_RUN={max_matches_per_run}; "
            f"match_demo_counts=[{match_demo_counts_text}]"
        )

    if summary["total_demos"] > max_demos_per_run:
        raise ValueError(
            "Run guardrail exceeded: "
            f"total_demos={summary['total_demos']} > "
            f"CS2_DEMO_MAX_DEMOS_PER_RUN={max_demos_per_run}; "
            f"match_demo_counts=[{match_demo_counts_text}]"
        )

    if (
        max_serialized_payload_bytes is not None
        and max_serialized_payload_bytes > 0
        and serialized_payload_bytes > max_serialized_payload_bytes
    ):
        raise ValueError(
            "Run guardrail exceeded: "
            f"serialized_payload_bytes={serialized_payload_bytes} > "
            f"CS2_DEMO_MAX_SERIALIZED_PAYLOAD_BYTES={max_serialized_payload_bytes}; "
            f"match_demo_counts=[{match_demo_counts_text}]"
        )

    warnings: List[str] = []
    if warn_demos_per_match > 0:
        for item in summary["demos_per_match"]:
            demo_count = int(item["demo_count"])
            match_id = int(item["match_id"])
            if demo_count > warn_demos_per_match:
                warnings.append(
                    "Run fanout warning: "
                    f"match_id={match_id} demos={demo_count} exceeds "
                    f"CS2_DEMO_WARN_DEMOS_PER_MATCH={warn_demos_per_match}"
                )

    return {
        **summary,
        "serialized_payload_bytes": serialized_payload_bytes,
        "warnings": warnings,
    }


def _normalize_upload_results(upload_results: Any) -> List[Dict[str, Any]]:
    """Normalize upload task return payload(s) into a list of dicts."""
    if hasattr(upload_results, "result"):
        upload_results = upload_results.result

    if isinstance(upload_results, dict):
        return [dict(upload_results)]
    if isinstance(upload_results, list):
        normalized: List[Dict[str, Any]] = []
        for item in upload_results:
            if hasattr(item, "result"):
                item = item.result
            if isinstance(item, dict):
                normalized.append(dict(item))
        return normalized
    return []


def _missing_upload_result_error(match_id: int) -> str:
    return (
        "[status-update-prep/upload] "
        f"match_id={match_id} missing upload result for successful match group"
    )


def _build_missing_upload_result_contract(
    *,
    match_id: int,
    match_key: Any,
) -> Dict[str, Any]:
    """Build deterministic failure contract when mapped upload XCom is missing."""
    return {
        "contract_version": UPLOAD_RESULT_CONTRACT_VERSION,
        "contract_validation_status": "derived_missing",
        "contract_compatibility_warning": None,
        "success": False,
        "stage": "status-update-prep",
        "error_message": _missing_upload_result_error(match_id),
        "failure_class": "missing_upload_result",
        "match_id": match_id,
        "match_key": match_key,
        "uploaded_files": [],
        "table_metrics": [],
        "failed_tables": [],
    }


def _build_invalid_upload_result_contract(
    *,
    fallback_match_id: int,
    fallback_match_key: Any,
    detail: str,
) -> Dict[str, Any]:
    detail_text = str(detail or "").strip() or "invalid upload contract"
    return {
        "contract_version": UPLOAD_RESULT_CONTRACT_VERSION,
        "contract_validation_status": "invalid",
        "contract_compatibility_warning": None,
        "success": False,
        "stage": "status-update-prep",
        "error_message": (
            "[status-update-prep/upload] "
            f"match_id={fallback_match_id} invalid upload result contract: {detail_text}"
        ),
        "failure_class": "invalid_upload_contract",
        "match_id": fallback_match_id,
        "match_key": fallback_match_key,
        "uploaded_files": [],
        "table_metrics": [],
        "failed_tables": [],
    }


def _normalize_upload_metric_list(
    value: Any,
    *,
    field_name: str,
) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    if value in (None, []):
        return [], None
    if not isinstance(value, list):
        return [], f"field `{field_name}` must be a list"

    items: List[Dict[str, Any]] = []
    for index, item in enumerate(value):
        if not isinstance(item, dict):
            return [], f"field `{field_name}[{index}]` must be an object"
        items.append(dict(item))

    return sorted(items, key=lambda item: str(item.get("table_name") or "")), None


def validate_upload_result_contract(
    upload_result: Any,
    *,
    fallback_match_id: int,
    fallback_match_key: Any,
) -> Dict[str, Any]:
    """Validate and normalize upload task payload into the v1 contract."""
    if hasattr(upload_result, "result"):
        upload_result = upload_result.result
    if not isinstance(upload_result, dict):
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail="payload is not a dictionary",
        )

    payload = dict(upload_result)
    contract_version_raw = payload.get("contract_version")
    contract_version = str(contract_version_raw or "").strip()
    is_legacy_contract = not contract_version
    if not is_legacy_contract and contract_version != UPLOAD_RESULT_CONTRACT_VERSION:
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail=f"unsupported contract_version={contract_version!r}",
        )

    if not is_legacy_contract:
        missing_keys = sorted(
            key
            for key in (
                "success",
                "stage",
                "failure_class",
                "uploaded_files",
                "table_metrics",
                "failed_tables",
            )
            if key not in payload
        )
        if missing_keys:
            return _build_invalid_upload_result_contract(
                fallback_match_id=fallback_match_id,
                fallback_match_key=fallback_match_key,
                detail=f"missing required key(s): {', '.join(missing_keys)}",
            )

    match_id_value = _coerce_optional_int(payload.get("match_id"))
    if match_id_value is None:
        match_id_value = fallback_match_id

    compatibility_warning: Optional[str] = None
    if is_legacy_contract:
        compatibility_warning = (
            "[status-update-prep/upload/compat] "
            f"match_id={match_id_value} normalized legacy upload payload without contract_version"
        )

    stage_raw = payload.get("stage")
    if stage_raw is None:
        stage_value = "upload"
    elif isinstance(stage_raw, str):
        stage_value = stage_raw.strip() or "upload"
    else:
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail="field `stage` must be a string",
        )

    error_message_raw = payload.get("error_message")
    if error_message_raw in (None, ""):
        error_message_value = ""
    elif isinstance(error_message_raw, str):
        error_message_value = error_message_raw.strip()
    else:
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail="field `error_message` must be a string or null",
        )

    uploaded_files_raw = payload.get("uploaded_files")
    if uploaded_files_raw in (None, []):
        uploaded_files_value: List[str] = []
    elif not isinstance(uploaded_files_raw, list):
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail="field `uploaded_files` must be a list",
        )
    else:
        uploaded_files_value = sorted(
            str(item).strip()
            for item in uploaded_files_raw
            if str(item).strip()
        )

    table_metrics_value, metrics_error = _normalize_upload_metric_list(
        payload.get("table_metrics"),
        field_name="table_metrics",
    )
    if metrics_error:
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail=metrics_error,
        )

    failed_tables_value, failed_tables_error = _normalize_upload_metric_list(
        payload.get("failed_tables"),
        field_name="failed_tables",
    )
    if failed_tables_error:
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail=failed_tables_error,
        )
    if not failed_tables_value:
        failed_tables_value = [
            dict(item)
            for item in table_metrics_value
            if str(item.get("status") or "") == "failed"
        ]

    success_raw = payload.get("success")
    if isinstance(success_raw, bool):
        success_value = success_raw
    elif success_raw is None and is_legacy_contract:
        success_value = bool(uploaded_files_value) and not error_message_value
        if "success" not in payload:
            compatibility_warning = (
                f"{compatibility_warning}; inferred `success` from uploaded_files/error_message"
            )
        if not success_value and not error_message_value:
            error_message_value = (
                f"[{stage_value}] match_id={match_id_value} "
                "upload result missing required boolean `success` field"
            )
    else:
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail="field `success` must be a boolean",
        )

    failure_class_raw = payload.get("failure_class")
    if failure_class_raw in (None, ""):
        failure_class_value = ""
    elif isinstance(failure_class_raw, str):
        failure_class_value = failure_class_raw.strip()
    else:
        return _build_invalid_upload_result_contract(
            fallback_match_id=fallback_match_id,
            fallback_match_key=fallback_match_key,
            detail="field `failure_class` must be a string",
        )
    if success_value:
        failure_class_value = "none"
        error_message_out: Optional[str] = None
    else:
        if not error_message_value:
            error_message_value = f"[{stage_value}] match_id={match_id_value} upload stage returned success=false"
        if not failure_class_value:
            failure_class_value = "upload_failed"
        error_message_out = error_message_value

    if compatibility_warning:
        logger.warning("%s", compatibility_warning)

    return {
        "contract_version": UPLOAD_RESULT_CONTRACT_VERSION,
        "contract_validation_status": "normalized_legacy" if is_legacy_contract else "validated_v1",
        "contract_compatibility_warning": compatibility_warning,
        "success": bool(success_value),
        "stage": stage_value,
        "error_message": error_message_out,
        "failure_class": failure_class_value,
        "match_id": match_id_value,
        "match_key": payload.get("match_key", fallback_match_key),
        "uploaded_files": sorted(uploaded_files_value),
        "table_metrics": sorted(table_metrics_value, key=lambda item: str(item.get("table_name") or "")),
        "failed_tables": sorted(failed_tables_value, key=lambda item: str(item.get("table_name") or "")),
    }


def build_status_update_payload_bundle(
    grouped_results: Sequence[Dict[str, Any]],
    upload_results: Any,
) -> Dict[str, Any]:
    """Build per-map success/failure update payloads with upload-failure isolation."""
    upload_result_items = _normalize_upload_results(upload_results)
    upload_by_match_id: Dict[int, Dict[str, Any]] = {}
    duplicate_upload_match_ids: set[int] = set()
    for item in upload_result_items:
        match_id_value = _coerce_optional_int(item.get("match_id"))
        if match_id_value is None:
            continue
        normalized_item = validate_upload_result_contract(
            item,
            fallback_match_id=int(match_id_value),
            fallback_match_key=item.get("match_key"),
        )
        if int(match_id_value) in upload_by_match_id:
            duplicate_upload_match_ids.add(int(match_id_value))
        upload_by_match_id[int(match_id_value)] = normalized_item

    success_payloads: List[Dict[str, Any]] = []
    failure_payloads: List[Dict[str, Any]] = []
    upload_outcomes: List[Dict[str, Any]] = []

    for group in grouped_results or []:
        if not isinstance(group, dict):
            continue

        match_id_value = _coerce_required_match_id(
            group.get("match_id"),
            field_name="grouped_results.match_id",
        )
        match_key_value = group.get("match_key")
        successful_results = [
            dict(item)
            for item in group.get("successful_results") or []
            if isinstance(item, dict)
        ]
        failed_results = [
            dict(item)
            for item in group.get("failed_results") or []
            if isinstance(item, dict)
        ]

        for failed_demo in failed_results:
            failure_payloads.append(
                {
                    "failed_demo": failed_demo,
                    "match_id": match_id_value,
                    "match_key": match_key_value,
                }
            )

        load_result = upload_by_match_id.get(match_id_value)
        upload_status = "not_applicable"
        upload_error_message: Optional[str] = None
        upload_failure_class = "none"
        upload_stage = "not_applicable"
        upload_success = None
        uploaded_file_count = 0
        upload_table_failure_count = 0
        upload_table_metric_count = 0
        upload_contract_version = UPLOAD_RESULT_CONTRACT_VERSION
        upload_contract_validation_status = "not_applicable"
        upload_contract_warning: Optional[str] = None

        if successful_results:
            if match_id_value in duplicate_upload_match_ids:
                load_result = {
                    "contract_version": UPLOAD_RESULT_CONTRACT_VERSION,
                    "contract_validation_status": "invalid",
                    "contract_compatibility_warning": None,
                    "success": False,
                    "stage": "status-update-prep",
                    "error_message": (
                        "[status-update-prep/upload] "
                        f"match_id={match_id_value} duplicate upload results detected for mapped task"
                    ),
                    "failure_class": "duplicate_upload_results",
                    "match_id": match_id_value,
                    "match_key": match_key_value,
                    "uploaded_files": [],
                    "table_metrics": [],
                    "failed_tables": [],
                }
            elif load_result is None:
                load_result = _build_missing_upload_result_contract(
                    match_id=match_id_value,
                    match_key=match_key_value,
                )
            else:
                load_result = dict(load_result)

            upload_success = bool(load_result.get("success"))
            upload_status = "success" if upload_success else "failed"
            upload_error_message = str(load_result.get("error_message") or "").strip() or None
            upload_failure_class = str(load_result.get("failure_class") or "").strip() or "upload_failed"
            upload_stage = str(load_result.get("stage") or "upload").strip() or "upload"
            uploaded_file_count = len(load_result.get("uploaded_files") or [])
            upload_table_metric_count = len(load_result.get("table_metrics") or [])
            upload_table_failure_count = len(load_result.get("failed_tables") or [])
            upload_contract_version = str(
                load_result.get("contract_version") or UPLOAD_RESULT_CONTRACT_VERSION
            ).strip() or UPLOAD_RESULT_CONTRACT_VERSION
            upload_contract_validation_status = str(
                load_result.get("contract_validation_status") or "validated_v1"
            ).strip() or "validated_v1"
            upload_contract_warning = str(
                load_result.get("contract_compatibility_warning") or ""
            ).strip() or None

            for parse_result in successful_results:
                if upload_success:
                    success_payloads.append(
                        {
                            "parse_result": parse_result,
                            "load_results": dict(load_result or {}),
                            "match_id": match_id_value,
                            "match_key": match_key_value,
                        }
                    )
                else:
                    failed_demo = dict(parse_result)
                    failed_demo["success"] = False
                    failed_demo["error_message"] = upload_error_message
                    failure_payloads.append(
                        {
                            "failed_demo": failed_demo,
                            "match_id": match_id_value,
                            "match_key": match_key_value,
                        }
                    )

        upload_outcomes.append(
            {
                "match_id": match_id_value,
                "match_key": match_key_value,
                "upload_status": upload_status,
                "upload_success": upload_success,
                "upload_stage": upload_stage,
                "upload_failure_class": upload_failure_class,
                "upload_error_message": upload_error_message,
                "successful_map_count": len(successful_results),
                "failed_map_count": len(failed_results),
                "uploaded_file_count": uploaded_file_count,
                "upload_table_metric_count": upload_table_metric_count,
                "upload_table_failure_count": upload_table_failure_count,
                "upload_contract_version": upload_contract_version,
                "upload_contract_validation_status": upload_contract_validation_status,
                "upload_contract_warning": upload_contract_warning,
            }
        )

    upload_outcomes = sorted(upload_outcomes, key=lambda item: int(item["match_id"]))

    return {
        "success_payloads": success_payloads,
        "failure_payloads": failure_payloads,
        "upload_outcomes": upload_outcomes,
    }


def summarize_multi_match_run_outcomes(
    grouped_results: Sequence[Dict[str, Any]],
    status_update_payload_bundle: Dict[str, Any],
) -> Dict[str, Any]:
    """Summarize mixed multi-match outcomes for diagnostics and final DAG reporting."""
    parsed_by_match: Dict[int, Dict[str, Any]] = {}
    for group in grouped_results or []:
        if not isinstance(group, dict):
            continue
        match_id_value = _coerce_optional_int(group.get("match_id"))
        if match_id_value is None:
            continue
        parsed_by_match[int(match_id_value)] = {
            "match_id": int(match_id_value),
            "match_key": group.get("match_key"),
            "expected_count": int(group.get("expected_count") or 0),
            "parse_success_count": int(group.get("success_count") or 0),
            "parse_failure_count": int(group.get("failure_count") or 0),
        }

    success_payloads = list((status_update_payload_bundle or {}).get("success_payloads") or [])
    failure_payloads = list((status_update_payload_bundle or {}).get("failure_payloads") or [])
    upload_outcomes = list((status_update_payload_bundle or {}).get("upload_outcomes") or [])

    success_count_by_match: Counter[int] = Counter()
    for payload in success_payloads:
        if not isinstance(payload, dict):
            continue
        match_id_value = _coerce_optional_int(payload.get("match_id"))
        if match_id_value is None:
            continue
        success_count_by_match[int(match_id_value)] += 1

    failure_count_by_match: Counter[int] = Counter()
    failure_reason_counts: Counter[str] = Counter()
    for payload in failure_payloads:
        if not isinstance(payload, dict):
            continue
        match_id_value = _coerce_optional_int(payload.get("match_id"))
        if match_id_value is None:
            continue
        failure_count_by_match[int(match_id_value)] += 1
        failed_demo = payload.get("failed_demo")
        if isinstance(failed_demo, dict):
            reason = str(failed_demo.get("error_message") or "").strip() or "unknown_failure_reason"
            failure_reason_counts[reason] += 1

    upload_outcome_by_match: Dict[int, Dict[str, Any]] = {}
    for outcome in upload_outcomes:
        if not isinstance(outcome, dict):
            continue
        match_id_value = _coerce_optional_int(outcome.get("match_id"))
        if match_id_value is None:
            continue
        upload_outcome_by_match[int(match_id_value)] = dict(outcome)

    match_ids = sorted(
        set(parsed_by_match)
        | set(success_count_by_match)
        | set(failure_count_by_match)
        | set(upload_outcome_by_match)
    )

    per_match: List[Dict[str, Any]] = []
    for match_id_value in match_ids:
        parse_meta = parsed_by_match.get(match_id_value, {})
        upload_meta = upload_outcome_by_match.get(match_id_value, {})
        upload_status = str(upload_meta.get("upload_status") or "not_applicable")
        upload_error_message = str(upload_meta.get("upload_error_message") or "").strip() or None
        upload_stage = str(upload_meta.get("upload_stage") or "not_applicable").strip() or "not_applicable"
        upload_failure_class = str(upload_meta.get("upload_failure_class") or "none").strip() or "none"
        upload_contract_version = str(
            upload_meta.get("upload_contract_version") or UPLOAD_RESULT_CONTRACT_VERSION
        ).strip() or UPLOAD_RESULT_CONTRACT_VERSION
        upload_contract_validation_status = str(
            upload_meta.get("upload_contract_validation_status") or "not_applicable"
        ).strip() or "not_applicable"
        upload_contract_warning = str(upload_meta.get("upload_contract_warning") or "").strip() or None

        final_success_count = int(success_count_by_match.get(match_id_value, 0))
        final_failure_count = int(failure_count_by_match.get(match_id_value, 0))
        parse_success_count = int(parse_meta.get("parse_success_count") or 0)
        parse_failure_count = int(parse_meta.get("parse_failure_count") or 0)

        per_match.append(
            {
                "match_id": int(match_id_value),
                "match_key": parse_meta.get("match_key", upload_meta.get("match_key")),
                "expected_map_count": int(parse_meta.get("expected_count") or 0),
                "parse_success_count": parse_success_count,
                "parse_failure_count": parse_failure_count,
                "upload_status": upload_status,
                "upload_stage": upload_stage,
                "upload_failure_class": upload_failure_class,
                "upload_contract_version": upload_contract_version,
                "upload_contract_validation_status": upload_contract_validation_status,
                "upload_contract_warning": upload_contract_warning,
                "upload_error_message": upload_error_message,
                "final_success_count": final_success_count,
                "final_failure_count": final_failure_count,
            }
        )

    top_failure_reasons = [
        {"reason": reason, "count": count}
        for reason, count in sorted(
            failure_reason_counts.items(),
            key=lambda item: (-int(item[1]), str(item[0])),
        )
    ]

    matches_with_parse_success = sum(1 for item in per_match if int(item["parse_success_count"]) > 0)
    matches_uploaded_successfully = sum(1 for item in per_match if item["upload_status"] == "success")
    matches_with_only_failures = sum(
        1
        for item in per_match
        if int(item["final_success_count"]) == 0 and int(item["final_failure_count"]) > 0
    )

    return {
        "total_matches": len(per_match),
        "matches_with_parse_success": matches_with_parse_success,
        "matches_uploaded_successfully": matches_uploaded_successfully,
        "matches_with_only_failures": matches_with_only_failures,
        "total_final_success_maps": int(sum(item["final_success_count"] for item in per_match)),
        "total_final_failure_maps": int(sum(item["final_failure_count"] for item in per_match)),
        "top_failure_reasons": top_failure_reasons,
        "matches": per_match,
    }


def every_demo_already_processed(batch_context: Any) -> bool:
    """True when the batch context reports demos as already processed and none as left to parse.

    A missing context (the task that builds it did not succeed) says nothing about the demos, so it
    is not "no work left".
    """
    if not isinstance(batch_context, dict):
        return False
    return not batch_context.get("demos") and bool(batch_context.get("skipped_dem_file_keys"))


def evaluate_final_outcome_mode(
    summary: Dict[str, Any],
    *,
    outcome_mode: str,
    no_work_left: bool = False,
) -> Dict[str, Any]:
    """Evaluate strict/best_effort final semantics in one deterministic place."""
    mode_value = str(outcome_mode or "").strip().lower() or "best_effort"
    if mode_value not in {"strict", "best_effort"}:
        raise ValueError(
            "Invalid final outcome mode. Expected one of: strict, best_effort"
        )
    if no_work_left:
        return {
            "mode": mode_value,
            "should_fail": False,
            "failure_reason": None,
            "warning_message": None,
        }

    total_failure_maps = int((summary or {}).get("total_final_failure_maps") or 0)
    uploaded_success_count = int((summary or {}).get("matches_uploaded_successfully") or 0)
    total_matches = int((summary or {}).get("total_matches") or 0)

    if mode_value == "strict":
        if total_failure_maps > 0:
            return {
                "mode": mode_value,
                "should_fail": True,
                "failure_reason": (
                    "Final outcome strict mode failed: "
                    f"matches={total_matches} "
                    f"final_failure_maps={total_failure_maps}"
                ),
                "warning_message": None,
            }
        return {
            "mode": mode_value,
            "should_fail": False,
            "failure_reason": None,
            "warning_message": None,
        }

    if uploaded_success_count <= 0:
        return {
            "mode": mode_value,
            "should_fail": True,
            "failure_reason": "Final outcome best_effort failed: no matches uploaded successfully.",
            "warning_message": None,
        }

    warning_message = None
    if total_failure_maps > 0:
        warning_message = (
            "Best-effort mode completed with failures: "
            f"final_failure_maps={total_failure_maps} "
            f"top_reasons={(summary or {}).get('top_failure_reasons')}"
        )
    return {
        "mode": mode_value,
        "should_fail": False,
        "failure_reason": None,
        "warning_message": warning_message,
    }


def build_demo_download_status_updates(summary: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Build per-match fact_demo_download_status updates from final DAG summary.

    The updates built here are only APPLIED by the caller
    (emit_match_outcome_summary_task in cs2_demo_processing_dag_databricks.py)
    for matches that are NOT split_routed. A split_routed match has >=1
    split map-group routed to the strict DAG; this main-DAG summary only
    knows its complete-group results, so the caller defers such matches to
    the external demo-acquisition step (not part of the public repository),
    which owns the terminal processed/demo_processed=true transition once the strict DAG's
    merged-key success row appears in fact_demo_processing_ops.
    """
    summary_value = summary if isinstance(summary, dict) else {}
    updates: List[Dict[str, Any]] = []
    for item in summary_value.get("matches") or []:
        if not isinstance(item, dict):
            continue
        match_id_value = _coerce_optional_int(item.get("match_id"))
        if match_id_value is None:
            continue

        expected_count = int(item.get("expected_map_count") or 0)
        success_count = int(item.get("final_success_count") or 0)
        failure_count = int(item.get("final_failure_count") or 0)

        complete_success = expected_count > 0 and success_count >= expected_count and failure_count == 0
        if complete_success:
            processing_status = "processed"
            demo_processed = True
        elif success_count > 0:
            processing_status = "partial_failed"
            demo_processed = False
        elif failure_count > 0:
            processing_status = "parse_failed"
            demo_processed = False
        else:
            processing_status = "pending"
            demo_processed = False

        updates.append(
            {
                "match_id": int(match_id_value),
                "match_key": item.get("match_key"),
                "processing_status": processing_status,
                "demo_processed": demo_processed,
                "success_count": success_count,
                "failure_count": failure_count,
                "expected_count": expected_count,
            }
        )
    return updates


def partition_split_routed_status_updates(
    status_updates: List[Dict[str, Any]],
    current_statuses: Dict[int, str],
) -> Tuple[List[Dict[str, Any]], List[int]]:
    """Split the main DAG's status updates into appliable vs deferred.

    The main DAG's final fact_demo_download_status UPDATE
    must NOT mark a split_routed match processed/demo_processed=true while a
    split group is outstanding -- the external demo-acquisition step (not
    part of the public repository) owns the terminal status for such
    matches (it waits for the strict DAG's merged-key success row in
    fact_demo_processing_ops AND main-DAG completion before flipping to
    'processed'). Writing any main-DAG outcome here would clobber the split
    state machine; the update must never downgrade split_routed.

    Returns ``(appliable_updates, deferred_match_ids)``: updates for matches
    whose CURRENT processing_status is 'split_routed' are deferred; the
    caller skips them (and should log the deferred ids).
    """
    appliable: List[Dict[str, Any]] = []
    deferred: List[int] = []
    for status_update in status_updates or []:
        match_id = int(status_update.get("match_id"))
        if str(current_statuses.get(match_id) or "pending") == "split_routed":
            deferred.append(match_id)
            continue
        appliable.append(status_update)
    return appliable, deferred


def build_demo_feedback_request(
    *,
    source_dag_id: str,
    source_run_id: str,
    reason: str,
    summary: Dict[str, Any],
    outcome_evaluation: Dict[str, Any],
) -> Dict[str, Any]:
    """Build a durable wake request payload for the local demo feedback controller."""
    reason_value = str(reason or "").strip() or "parser_terminal"
    summary_value = summary if isinstance(summary, dict) else {}
    outcome_value = outcome_evaluation if isinstance(outcome_evaluation, dict) else {}
    source_dag_id_value = str(source_dag_id or "").strip() or "unknown_dag"
    source_run_id_value = str(source_run_id or "").strip() or "unknown_run"

    return {
        "source_dag_id": source_dag_id_value,
        "source_run_id": source_run_id_value,
        "reason": reason_value,
        "payload": {
            "contract_version": DEMO_FEEDBACK_REQUEST_VERSION,
            "summary": summary_value,
            "outcome_evaluation": outcome_value,
        },
    }


def force_reprocess_requested(conf: Dict[str, Any]) -> bool:
    """Return true only for explicit DAG payloads that request parser reprocessing."""
    if not isinstance(conf, dict):
        return False
    if bool(conf.get("force_reprocess")):
        return True
    reprocess = conf.get("reprocess")
    if not isinstance(reprocess, dict):
        return False
    if not bool(reprocess.get("enabled")):
        return False
    mode = str(reprocess.get("mode") or "").strip().lower()
    return mode in {"missing_delta_outputs", "backfill_missing_delta_outputs"}


def _serialize_json_bytes(value: Any) -> int:
    try:
        return len(json.dumps(value, sort_keys=True).encode("utf-8"))
    except (TypeError, ValueError):
        return 0


def build_run_observability_artifact(
    *,
    summary: Dict[str, Any],
    status_update_payload_bundle: Dict[str, Any],
    guardrail_snapshot: Dict[str, Any],
    context_meta: Dict[str, Any],
    outcome_evaluation: Dict[str, Any],
) -> Dict[str, Any]:
    """Build deterministic run-level observability artifact for incident forensics."""
    summary_value = summary if isinstance(summary, dict) else {}
    payload_bundle = status_update_payload_bundle if isinstance(status_update_payload_bundle, dict) else {}
    guardrail_value = guardrail_snapshot if isinstance(guardrail_snapshot, dict) else {}
    context_meta_value = context_meta if isinstance(context_meta, dict) else {}
    outcome_value = outcome_evaluation if isinstance(outcome_evaluation, dict) else {}

    per_match_upload_outcomes: List[Dict[str, Any]] = []
    for item in payload_bundle.get("upload_outcomes") or []:
        if not isinstance(item, dict):
            continue
        match_id_value = _coerce_optional_int(item.get("match_id"))
        if match_id_value is None:
            continue
        per_match_upload_outcomes.append(
            {
                "match_id": int(match_id_value),
                "match_key": item.get("match_key"),
                "upload_status": str(item.get("upload_status") or "not_applicable"),
                "upload_stage": str(item.get("upload_stage") or "not_applicable"),
                "upload_failure_class": str(item.get("upload_failure_class") or "none"),
                "upload_contract_version": str(
                    item.get("upload_contract_version") or UPLOAD_RESULT_CONTRACT_VERSION
                ),
                "upload_contract_validation_status": str(
                    item.get("upload_contract_validation_status") or "not_applicable"
                ),
                "upload_error_message": str(item.get("upload_error_message") or "").strip() or None,
                "successful_map_count": int(item.get("successful_map_count") or 0),
                "failed_map_count": int(item.get("failed_map_count") or 0),
                "uploaded_file_count": int(item.get("uploaded_file_count") or 0),
                "upload_table_metric_count": int(item.get("upload_table_metric_count") or 0),
                "upload_table_failure_count": int(item.get("upload_table_failure_count") or 0),
            }
        )
    per_match_upload_outcomes = sorted(per_match_upload_outcomes, key=lambda item: int(item["match_id"]))

    summary_matches: List[Dict[str, Any]] = []
    for item in summary_value.get("matches") or []:
        if not isinstance(item, dict):
            continue
        match_id_value = _coerce_optional_int(item.get("match_id"))
        if match_id_value is None:
            continue
        summary_matches.append(
            {
                "match_id": int(match_id_value),
                "match_key": item.get("match_key"),
                "expected_map_count": int(item.get("expected_map_count") or 0),
                "parse_success_count": int(item.get("parse_success_count") or 0),
                "parse_failure_count": int(item.get("parse_failure_count") or 0),
                "upload_status": str(item.get("upload_status") or "not_applicable"),
                "upload_stage": str(item.get("upload_stage") or "not_applicable"),
                "upload_failure_class": str(item.get("upload_failure_class") or "none"),
                "upload_contract_version": str(
                    item.get("upload_contract_version") or UPLOAD_RESULT_CONTRACT_VERSION
                ),
                "upload_contract_validation_status": str(
                    item.get("upload_contract_validation_status") or "not_applicable"
                ),
                "upload_error_message": str(item.get("upload_error_message") or "").strip() or None,
                "final_success_count": int(item.get("final_success_count") or 0),
                "final_failure_count": int(item.get("final_failure_count") or 0),
            }
        )
    summary_matches = sorted(summary_matches, key=lambda item: int(item["match_id"]))

    top_failure_reasons: List[Dict[str, Any]] = []
    for item in summary_value.get("top_failure_reasons") or []:
        if not isinstance(item, dict):
            continue
        reason = str(item.get("reason") or "").strip()
        if not reason:
            continue
        top_failure_reasons.append({"reason": reason, "count": int(item.get("count") or 0)})
    top_failure_reasons = sorted(
        top_failure_reasons,
        key=lambda item: (-int(item["count"]), str(item["reason"])),
    )

    guardrail_demos_per_match: List[Dict[str, Any]] = []
    for item in guardrail_value.get("demos_per_match") or []:
        if not isinstance(item, dict):
            continue
        match_id_value = _coerce_optional_int(item.get("match_id"))
        if match_id_value is None:
            continue
        guardrail_demos_per_match.append(
            {
                "match_id": int(match_id_value),
                "demo_count": int(item.get("demo_count") or 0),
            }
        )
    guardrail_demos_per_match = sorted(
        guardrail_demos_per_match,
        key=lambda item: int(item["match_id"]),
    )
    guardrail_warnings = sorted(
        str(item).strip()
        for item in (guardrail_value.get("warnings") or [])
        if str(item).strip()
    )

    summary_snapshot = {
        "total_matches": int(summary_value.get("total_matches") or 0),
        "matches_with_parse_success": int(summary_value.get("matches_with_parse_success") or 0),
        "matches_uploaded_successfully": int(summary_value.get("matches_uploaded_successfully") or 0),
        "matches_with_only_failures": int(summary_value.get("matches_with_only_failures") or 0),
        "total_final_success_maps": int(summary_value.get("total_final_success_maps") or 0),
        "total_final_failure_maps": int(summary_value.get("total_final_failure_maps") or 0),
        "matches": summary_matches,
    }

    guardrail_snapshot_normalized = {
        "total_matches": int(guardrail_value.get("total_matches") or 0),
        "total_demos": int(guardrail_value.get("total_demos") or 0),
        "serialized_payload_bytes": int(guardrail_value.get("serialized_payload_bytes") or 0),
        "demos_per_match": guardrail_demos_per_match,
        "warnings": guardrail_warnings,
    }

    status_payload_counts = {
        "success_payload_count": len(payload_bundle.get("success_payloads") or []),
        "failure_payload_count": len(payload_bundle.get("failure_payloads") or []),
        "upload_outcome_count": len(per_match_upload_outcomes),
    }

    return {
        "artifact_version": RUN_OBSERVABILITY_ARTIFACT_VERSION,
        "dag_id": str(context_meta_value.get("dag_id") or ""),
        "run_id": str(context_meta_value.get("run_id") or ""),
        "logical_date": str(context_meta_value.get("logical_date") or ""),
        "outcome_mode": str(outcome_value.get("mode") or context_meta_value.get("outcome_mode") or ""),
        "should_fail": bool(outcome_value.get("should_fail")),
        "failure_reason": str(outcome_value.get("failure_reason") or "").strip() or None,
        "warning_message": str(outcome_value.get("warning_message") or "").strip() or None,
        "status_payload_counts": status_payload_counts,
        "summary": summary_snapshot,
        "per_match_upload_outcomes": per_match_upload_outcomes,
        "top_failure_reasons": top_failure_reasons,
        "guardrail_snapshot": guardrail_snapshot_normalized,
        "payload_sizes": {
            "status_bundle_bytes": _serialize_json_bytes(payload_bundle),
            "summary_bytes": _serialize_json_bytes(summary_snapshot),
            "per_match_upload_outcomes_bytes": _serialize_json_bytes(per_match_upload_outcomes),
        },
    }


def filter_unprocessed_demos(
    hook: Any,
    match_id: int,
    demos: Sequence[Dict[str, Any]],
    *,
    schema_name: str = "hltv_metadata_bronze",
    force_reprocess: bool = False,
) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Filter demos to only unprocessed dem_file_key values for the given match."""
    if force_reprocess:
        return [dict(demo) for demo in demos if str(demo.get("dem_file_key") or "").strip()], []

    query = f"""
        SELECT 1
        FROM {schema_name}.fact_demo_processing_ops
        WHERE hltv_match_id = %s
          AND dem_file_s3_key = %s
          AND parser_status = 'success'
        LIMIT 1
    """

    unprocessed_demos: List[Dict[str, Any]] = []
    skipped_dem_file_keys: List[str] = []
    for demo in demos:
        dem_file_key = str(demo.get("dem_file_key") or "").strip()
        if not dem_file_key:
            continue

        records = hook.get_records(query, parameters=(int(match_id), dem_file_key))
        if records:
            skipped_dem_file_keys.append(dem_file_key)
            continue
        unprocessed_demos.append(dict(demo))

    return unprocessed_demos, skipped_dem_file_keys


def normalize_processed_map_results(processed_results: Any) -> List[Dict[str, Any]]:
    """Normalize mapped task output into a list of dict items."""
    if hasattr(processed_results, "result"):
        processed_results = processed_results.result

    if isinstance(processed_results, dict):
        return [dict(processed_results)]

    if isinstance(processed_results, Iterable) and not isinstance(
        processed_results,
        (str, bytes, dict),
    ):
        normalized: List[Dict[str, Any]] = []
        for item in processed_results:
            if hasattr(item, "result"):
                item = item.result
            if isinstance(item, dict):
                normalized.append(dict(item))
        return normalized

    return []


def _coerce_optional_int(value: Any) -> Optional[int]:
    """Convert optional value to int when possible."""
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _normalize_map_result_contract(
    raw_result: Dict[str, Any],
    *,
    fallback_dem_file_key: str = "",
    fallback_map_partition: Optional[int] = None,
    fallback_match_id: Optional[int] = None,
) -> Dict[str, Any]:
    """Normalize one mapped result into the partial-success contract."""
    dem_file_key = str(raw_result.get("dem_file_key") or fallback_dem_file_key or "").strip()
    map_partition = _coerce_optional_int(raw_result.get("map_partition"))
    if map_partition is None:
        map_partition = _coerce_optional_int(fallback_map_partition)
    match_id = _coerce_optional_int(raw_result.get("match_id"))
    if match_id is None:
        match_id = _coerce_optional_int(fallback_match_id)

    local_parquet_dir = str(
        raw_result.get("local_parquet_dir")
        or raw_result.get("local_parquet_path")
        or ""
    ).strip()
    parquet_files_raw = raw_result.get("parquet_files") or []
    parquet_files = [str(path) for path in parquet_files_raw if str(path).strip()]
    resolved_match_date = str(raw_result.get("resolved_match_date") or "").strip() or None
    inventory_schema_normalized = bool(raw_result.get("inventory_schema_normalized"))

    explicit_success = raw_result.get("success")
    success = bool(explicit_success) if explicit_success is not None else True
    error_message = str(
        raw_result.get("error_message")
        or raw_result.get("error")
        or ""
    ).strip() or None

    # Parser identity resolved at parse time must ride through this contract;
    # dropping it here is what wrote parser_version='unknown' ops rows
    # (run on match 2396236).
    parser_version = str(raw_result.get("parser_version") or "").strip() or None
    parser_commit = str(raw_result.get("parser_commit") or "").strip() or None

    # Parse timing recorded at the parse call site must ride through
    # too -- the ops upsert derives created_at/demo_parsed_at from it so
    # run-health duration stats reflect real parse times.
    parse_started_at = str(raw_result.get("parse_started_at") or "").strip() or None
    parse_completed_at = str(raw_result.get("parse_completed_at") or "").strip() or None

    if success and (not local_parquet_dir or not parquet_files):
        success = False
        if not error_message:
            error_message = "Processed map output missing parquet artifacts"

    if not success and not error_message:
        error_message = "Map processing failed without explicit error message"

    return {
        **_explicit_map_partition_fields(raw_result),
        "success": success,
        "match_id": match_id,
        "dem_file_key": dem_file_key,
        "map_partition": map_partition,
        "local_parquet_dir": local_parquet_dir,
        "parquet_files": parquet_files,
        "resolved_match_date": resolved_match_date,
        "inventory_schema_normalized": inventory_schema_normalized,
        "error_message": error_message,
        "parser_version": parser_version,
        "parser_commit": parser_commit,
        "parse_started_at": parse_started_at,
        "parse_completed_at": parse_completed_at,
    }


def collect_successful_map_results(
    expected_demos: Sequence[Dict[str, Any]],
    processed_results: Any,
    *,
    match_id: Optional[int] = None,
) -> Dict[str, Any]:
    """Collect mapped map results into success/failure lists for partial merge flow."""
    expected_items: List[Dict[str, Any]] = []
    seen_expected_keys = set()
    for demo in expected_demos or []:
        dem_file_key = str(demo.get("dem_file_key") or "").strip()
        if not dem_file_key or dem_file_key in seen_expected_keys:
            continue
        seen_expected_keys.add(dem_file_key)
        expected_items.append(
            {
                "dem_file_key": dem_file_key,
                "map_partition": _coerce_optional_int(demo.get("map_partition")),
                **_explicit_map_partition_fields(demo),
            }
        )

    normalized_results = normalize_processed_map_results(processed_results)
    by_dem_key: Dict[str, Dict[str, Any]] = {}
    for item in normalized_results:
        dem_file_key = str(item.get("dem_file_key") or "").strip()
        if not dem_file_key or dem_file_key in by_dem_key:
            continue
        by_dem_key[dem_file_key] = item

    observed_match_id = _coerce_optional_int(match_id)
    if observed_match_id is None:
        for item in normalized_results:
            observed_match_id = _coerce_optional_int(item.get("match_id"))
            if observed_match_id is not None:
                break

    successful_results: List[Dict[str, Any]] = []
    failed_results: List[Dict[str, Any]] = []

    for expected in expected_items:
        dem_file_key = expected["dem_file_key"]
        payload = by_dem_key.get(dem_file_key)
        if payload is None:
            failed_results.append(
                {
                    "success": False,
                    "match_id": observed_match_id,
                    "dem_file_key": dem_file_key,
                    "map_partition": expected["map_partition"],
                    **_explicit_map_partition_fields(expected),
                    "local_parquet_dir": "",
                    "parquet_files": [],
                    "resolved_match_date": None,
                    "inventory_schema_normalized": False,
                    "error_message": "No mapped output produced for this demo",
                    # No parse ever ran for this demo, so identity is
                    # genuinely unresolved (None -> 'unknown' sentinel in the
                    # ops upsert builders); keys kept for contract uniformity
                    # with _normalize_map_result_contract output.
                    "parser_version": None,
                    "parser_commit": None,
                }
            )
            continue

        normalized = _normalize_map_result_contract(
            payload,
            fallback_dem_file_key=dem_file_key,
            fallback_map_partition=expected["map_partition"],
            fallback_match_id=observed_match_id,
        )
        if normalized["success"]:
            successful_results.append(normalized)
        else:
            failed_results.append(normalized)

    for dem_file_key, payload in by_dem_key.items():
        if dem_file_key in seen_expected_keys:
            continue
        normalized = _normalize_map_result_contract(
            payload,
            fallback_dem_file_key=dem_file_key,
            fallback_match_id=observed_match_id,
        )
        if normalized["success"]:
            successful_results.append(normalized)
        else:
            failed_results.append(normalized)

    return {
        "successful_results": successful_results,
        "failed_results": failed_results,
        "success_count": len(successful_results),
        "failure_count": len(failed_results),
        "expected_count": len(expected_items),
    }


def validate_match_load_atomicity(
    expected_demos: Sequence[Dict[str, Any]],
    processed_results: Any,
) -> List[Dict[str, Any]]:
    """Ensure all expected demos produced processed outputs before final match load.

    Raises:
        ValueError: when one or more expected demos are missing from processed outputs.
    """
    expected_dem_keys: List[str] = []
    for item in expected_demos:
        dem_key = str(item.get("dem_file_key") or "").strip()
        if not dem_key:
            continue
        if dem_key not in expected_dem_keys:
            expected_dem_keys.append(dem_key)

    if not expected_dem_keys:
        raise ValueError("Cannot validate match load atomicity without expected dem_file_key values")

    normalized_results = normalize_processed_map_results(processed_results)
    processed_by_key: Dict[str, Dict[str, Any]] = {}
    for item in normalized_results:
        dem_key = str(item.get("dem_file_key") or "").strip()
        if not dem_key or dem_key in processed_by_key:
            continue
        processed_by_key[dem_key] = item

    missing_dem_keys = [key for key in expected_dem_keys if key not in processed_by_key]
    if missing_dem_keys:
        raise ValueError(
            "Match-level atomic load blocked: missing processed outputs for "
            f"{len(missing_dem_keys)} demo(s): {missing_dem_keys}"
        )

    return [processed_by_key[key] for key in expected_dem_keys]
