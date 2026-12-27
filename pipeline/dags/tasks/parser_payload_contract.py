from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path
from typing import Any, Callable, Dict, Sequence

PARSER_MANIFEST_FILENAME = "_parser_manifest.json"


def _coerce_optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _coerce_optional_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip().lower()
        if text in {"true", "1", "yes"}:
            return True
        if text in {"false", "0", "no"}:
            return False
    return None


def _coerce_optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _build_base_failure_payload(
    *,
    match_id: Any,
    match_key: Any = None,
    dem_file_key: Any,
    map_partition: Any,
    local_parquet_path: str,
    error_message: str,
) -> Dict[str, Any]:
    return {
        "success": False,
        "match_id": match_id,
        "match_key": match_key,
        "dem_file_key": dem_file_key,
        "map_partition": map_partition,
        "local_parquet_dir": local_parquet_path,
        "local_parquet_path": local_parquet_path,
        "parquet_files": [],
        "error_message": error_message,
    }


def _manifest_payload_fields(manifest: Dict[str, Any], manifest_path: Path) -> Dict[str, Any]:
    return {
        "parser_manifest_used": True,
        "parser_manifest_path": str(manifest_path),
        "parser_manifest_version": manifest.get("version") or manifest.get("manifest_version"),
        "parser_schema_version": manifest.get("schema_version"),
        "parser_version": manifest.get("parser_version") or manifest.get("version"),
        "parser_commit": manifest.get("commit") or manifest.get("parser_commit"),
        "parser_output_format": manifest.get("output_format"),
    }


def parse_parser_version_output(output: Any) -> Dict[str, str]:
    """Parse ``parser --version`` stdout into payload identity fields.

    The bronze parser prints one ``key=value`` pair per line
    (``version``/``commit``/``build_date``/``schema_version`` -- see
    ``parser/cmd/bronze_parser/main.go: buildIdentityOutput``). Only the
    identity keys the parse-result payload carries are returned, and only
    when non-empty; anything else (blank lines, banner text, missing keys)
    is ignored so callers can treat the result as best-effort telemetry.
    """
    if not isinstance(output, str) or not output.strip():
        return {}

    fields: Dict[str, str] = {}
    for line in output.splitlines():
        key, separator, value = line.partition("=")
        if not separator:
            continue
        key = key.strip()
        value = value.strip()
        if not value:
            continue
        if key == "version":
            fields.setdefault("parser_version", value)
        elif key == "commit":
            fields.setdefault("parser_commit", value)
    return fields


def _manifest_file_name(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).replace("\\", "/").strip()
    if not text:
        return None
    return Path(text).name


def _normalize_manifest_file_records(manifest: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    records: Dict[str, Dict[str, Any]] = {}
    raw_files = manifest.get("files")

    if isinstance(raw_files, dict):
        for raw_name, raw_value in raw_files.items():
            name = _manifest_file_name(raw_name)
            if not name:
                continue
            record = dict(raw_value) if isinstance(raw_value, dict) else {"value": raw_value}
            record.setdefault("path", raw_name)
            records[name] = record
    elif isinstance(raw_files, list):
        for item in raw_files:
            if isinstance(item, dict):
                raw_name = (
                    item.get("name")
                    or item.get("file")
                    or item.get("filename")
                    or item.get("path")
                    or item.get("relative_path")
                )
                name = _manifest_file_name(raw_name)
                if name:
                    records[name] = dict(item)
            else:
                name = _manifest_file_name(item)
                if name:
                    records[name] = {"path": item}

    row_counts = manifest.get("row_counts")
    if isinstance(row_counts, dict):
        for raw_name, row_count in row_counts.items():
            name = _manifest_file_name(raw_name)
            if name:
                records.setdefault(name, {})["row_count"] = row_count

    checksums = manifest.get("checksums") or manifest.get("sha256")
    if isinstance(checksums, dict):
        for raw_name, checksum in checksums.items():
            name = _manifest_file_name(raw_name)
            if name:
                records.setdefault(name, {})["sha256"] = checksum

    return records


def _manifest_record_sha256(record: Dict[str, Any]) -> str | None:
    value = (
        record.get("sha256")
        or record.get("checksum")
        or record.get("sha256_checksum")
        or record.get("value")
    )
    if isinstance(value, dict):
        value = value.get("sha256") or value.get("checksum")
    return _coerce_optional_str(value)


def _manifest_record_row_count(record: Dict[str, Any]) -> int | None:
    for key in ("row_count", "rows", "num_rows"):
        value = _coerce_optional_int(record.get(key))
        if value is not None:
            return value
    return None


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_parquet_row_count(path: Path) -> int:
    try:
        import pyarrow.parquet as pq
    except ImportError as exc:  # pragma: no cover - pyarrow is expected in the Airflow image
        raise RuntimeError("pyarrow is required to validate parser manifest row counts") from exc

    try:
        return int(pq.ParquetFile(path).metadata.num_rows)
    except Exception as exc:
        raise RuntimeError(f"could not read parquet metadata for {path.name}: {exc}") from exc


def _has_no_decided_round(round_events_path: Path) -> bool:
    """True when the round table holds no round that ended with a winner (team code 2 or 3).

    A table that cannot be read gives False: the checksum and row-count validation name the file.
    """
    if round_events_path.stat().st_size == 0:
        return True
    import pyarrow.parquet as pq

    try:
        winners = pq.read_table(round_events_path, columns=["winner_team"])["winner_team"].to_pylist()
    except Exception:  # pyarrow raises several types for a damaged file
        return False
    return not any(winner in (2, 3) for winner in winners)


def _build_main_parser_success_payload(
    parser_context: Dict[str, Any],
    *,
    local_staging_dir: str,
    parquet_file_paths: Sequence[str],
    error_message: Any = None,
    extra_fields: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    payload = {
        "success": True,
        "local_parquet_dir": local_staging_dir,
        "local_parquet_path": local_staging_dir,
        "parquet_files": list(parquet_file_paths),
        "match_id": parser_context.get("match_id"),
        "match_key": parser_context.get("match_key"),
        "dem_file_key": parser_context.get("dem_file_key"),
        "map_partition": parser_context.get("map_partition"),
        "resolved_match_date": None,
        "error_message": error_message,
        "s3_key": parser_context.get("s3_key"),
        "demo_local_path": parser_context.get("demo_local_path"),
    }
    if "explicit_map_partition" in parser_context:
        payload["explicit_map_partition"] = parser_context["explicit_map_partition"]
    if extra_fields:
        payload.update(extra_fields)
    return payload


def _validate_main_parser_manifest_payload(
    parser_context: Dict[str, Any],
    *,
    local_staging_dir: str,
    required_parquet_files: Sequence[str],
    manifest_path: Path,
    logger: Any | None = None,
) -> Dict[str, Any]:
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except Exception as exc:
        return build_main_parser_failure_payload(
            parser_context,
            f"Parser manifest is not readable JSON at {manifest_path}: {exc}",
        )
    if not isinstance(manifest, dict):
        return build_main_parser_failure_payload(
            parser_context,
            f"Parser manifest must be a JSON object: {manifest_path}",
        )

    manifest_fields = _manifest_payload_fields(manifest, manifest_path)
    manifest_success = _coerce_optional_bool(manifest.get("success"))
    if manifest_success is False:
        payload = build_main_parser_failure_payload(
            parser_context,
            f"Parser manifest reports success=false for {manifest_path}",
        )
        payload.update(manifest_fields)
        return payload

    output_format = str(manifest.get("output_format") or "").strip().lower()
    if output_format and output_format not in {"parquet", "both"}:
        payload = build_main_parser_failure_payload(
            parser_context,
            f"Parser manifest output_format={output_format!r} does not include parquet",
        )
        payload.update(manifest_fields)
        return payload

    manifest_records = _normalize_manifest_file_records(manifest)
    required_names = [Path(name).name for name in required_parquet_files if str(name).strip()]
    missing_from_manifest = [
        name
        for name in required_names
        if name not in manifest_records
    ]
    if missing_from_manifest:
        payload = build_main_parser_failure_payload(
            parser_context,
            (
                "Parser manifest missing configured required Parquet file entries: "
                f"{missing_from_manifest}"
            ),
        )
        payload.update(manifest_fields)
        return payload

    parquet_record_names = sorted(
        name
        for name in manifest_records
        if name.endswith(".parquet")
    )
    validation_names = sorted(set(parquet_record_names).union(required_names))
    missing_on_disk = [
        name
        for name in validation_names
        if not (Path(local_staging_dir) / name).is_file()
    ]
    if missing_on_disk:
        payload = build_main_parser_failure_payload(
            parser_context,
            (
                "Parser manifest/file mismatch - required or listed Parquet files are "
                f"missing on disk: {missing_on_disk}"
            ),
        )
        payload.update(manifest_fields)
        return payload

    round_events_path = Path(local_staging_dir) / "round_events.parquet"
    if round_events_path.is_file() and _has_no_decided_round(round_events_path):
        payload = build_main_parser_failure_payload(
            parser_context,
            "Demo recording is incomplete: no round finished before it ends",
        )
        payload.update(manifest_fields)
        return payload

    checksum_mismatches: list[str] = []
    row_count_mismatches: list[str] = []
    row_count_errors: list[str] = []
    for name in validation_names:
        record = manifest_records.get(name, {})
        path = Path(local_staging_dir) / name
        expected_sha256 = _manifest_record_sha256(record)
        if expected_sha256:
            actual_sha256 = _sha256_file(path)
            if actual_sha256.lower() != expected_sha256.lower():
                checksum_mismatches.append(
                    f"{name}: expected sha256={expected_sha256}, actual sha256={actual_sha256}"
                )

        expected_row_count = _manifest_record_row_count(record)
        if expected_row_count is not None:
            try:
                actual_row_count = _read_parquet_row_count(path)
            except RuntimeError as exc:
                row_count_errors.append(f"{name}: {exc}")
                continue
            if actual_row_count != expected_row_count:
                row_count_mismatches.append(
                    f"{name}: expected rows={expected_row_count}, actual rows={actual_row_count}"
                )

    if checksum_mismatches or row_count_mismatches or row_count_errors:
        details: list[str] = []
        if checksum_mismatches:
            details.append(f"checksum mismatches={checksum_mismatches}")
        if row_count_mismatches:
            details.append(f"row-count mismatches={row_count_mismatches}")
        if row_count_errors:
            details.append(f"row-count validation errors={row_count_errors}")
        payload = build_main_parser_failure_payload(
            parser_context,
            "Parser manifest validation failed: " + "; ".join(details),
        )
        payload.update(manifest_fields)
        return payload

    parquet_file_paths = [
        str(path)
        for path in sorted(Path(local_staging_dir).glob("*.parquet"))
    ]
    if not parquet_file_paths:
        payload = build_main_parser_failure_payload(
            parser_context,
            "Parser manifest validation found no parquet files on disk",
        )
        payload.update(manifest_fields)
        return payload

    if logger:
        logger.info(
            "Validated parser manifest %s with %d parquet output(s)",
            manifest_path,
            len(parquet_file_paths),
        )

    return _build_main_parser_success_payload(
        parser_context,
        local_staging_dir=local_staging_dir,
        parquet_file_paths=parquet_file_paths,
        extra_fields=manifest_fields,
    )


def build_main_parser_failure_payload(
    parser_context: Dict[str, Any],
    error_message: str,
) -> Dict[str, Any]:
    parser_context_value = parser_context if isinstance(parser_context, dict) else {}
    local_staging_dir = str(parser_context_value.get("local_parquet_path") or "").strip()
    payload = _build_base_failure_payload(
        match_id=parser_context_value.get("match_id"),
        match_key=parser_context_value.get("match_key"),
        dem_file_key=parser_context_value.get("dem_file_key"),
        map_partition=parser_context_value.get("map_partition"),
        local_parquet_path=local_staging_dir,
        error_message=str(error_message),
    )
    payload.update(
        {
            "resolved_match_date": None,
            "s3_key": parser_context_value.get("s3_key"),
            "demo_local_path": parser_context_value.get("demo_local_path"),
        }
    )
    if "explicit_map_partition" in parser_context_value:
        payload["explicit_map_partition"] = parser_context_value["explicit_map_partition"]
    return payload


def evaluate_main_parser_output_payload(
    parser_context: Dict[str, Any],
    *,
    parser_outputs_include_parquet: bool,
    required_parquet_files: Sequence[str],
    retry_attempts: int = 3,
    sleep_seconds: int = 5,
    logger: Any | None = None,
) -> Dict[str, Any]:
    """Validate main parser outputs.

    During the parser-manifest rollout, runs without ``_parser_manifest.json``
    continue through the legacy directory-list validation below. Once a
    manifest exists, it is the primary validation surface for required Parquet
    files, checksums, and row counts.
    """
    parser_context_value = parser_context if isinstance(parser_context, dict) else {}
    local_staging_dir = str(parser_context_value.get("local_parquet_path") or "").strip()
    match_id_value = parser_context_value.get("match_id")
    dem_file_key = parser_context_value.get("dem_file_key")

    if not local_staging_dir:
        return build_main_parser_failure_payload(
            parser_context_value,
            "local_parquet_path not found in parser context",
        )
    if not match_id_value:
        return build_main_parser_failure_payload(
            parser_context_value,
            "match_id not found in parser context",
        )
    if not os.path.isdir(local_staging_dir):
        return build_main_parser_failure_payload(
            parser_context_value,
            f"Local staging directory does not exist: {local_staging_dir}",
        )

    parser_exit_code = 0
    parser_exit_code_path = Path(local_staging_dir) / "_parser_exit_code.txt"
    if parser_exit_code_path.exists():
        try:
            parser_exit_code = int(parser_exit_code_path.read_text(encoding="utf-8").strip() or "0")
        except Exception as exc:  # pragma: no cover - defensive parsing guard
            if logger:
                logger.warning("Could not parse parser exit code file %s: %s", parser_exit_code_path, exc)

    missing_parquet_files: list[str] = []
    parquet_files = set()
    attempts = max(1, int(retry_attempts))
    for attempt in range(1, attempts + 1):
        try:
            all_files = os.listdir(local_staging_dir)
            parquet_files = {name for name in all_files if name.endswith(".parquet")}
        except Exception as exc:
            if logger:
                logger.error("Failed to list directory %s: %s", local_staging_dir, exc)
            parquet_files = set()

        if parser_outputs_include_parquet:
            missing_parquet_files = [
                name for name in required_parquet_files if name not in parquet_files
            ]
        else:
            missing_parquet_files = []

        if not missing_parquet_files:
            if logger:
                logger.info(
                    "Found %d parquet parser outputs for dem_file_key=%s",
                    len(parquet_files),
                    dem_file_key,
                )
            break
        if logger:
            logger.warning(
                "Missing %d parquet files after attempt %d/%d for dem_file_key=%s: %s",
                len(missing_parquet_files),
                attempt,
                attempts,
                dem_file_key,
                missing_parquet_files,
            )
        if sleep_seconds > 0:
            time.sleep(sleep_seconds)

    if parser_exit_code != 0:
        error_message = (
            f"Parser command failed with exit code {parser_exit_code} for dem_file_key={dem_file_key}"
        )
        if logger:
            logger.error(error_message)
        return build_main_parser_failure_payload(parser_context_value, error_message)

    manifest_path = Path(local_staging_dir) / PARSER_MANIFEST_FILENAME
    if parser_outputs_include_parquet and manifest_path.exists():
        return _validate_main_parser_manifest_payload(
            parser_context_value,
            local_staging_dir=local_staging_dir,
            required_parquet_files=required_parquet_files,
            manifest_path=manifest_path,
            logger=logger,
        )

    if missing_parquet_files:
        error_message = (
            "Parser output incomplete - missing Parquet files: "
            f"{missing_parquet_files}"
        )
        if logger:
            logger.error(error_message)
        return build_main_parser_failure_payload(parser_context_value, error_message)

    parquet_file_paths = [
        str(path)
        for path in sorted(Path(local_staging_dir).glob("*.parquet"))
    ]
    if not parquet_file_paths:
        return build_main_parser_failure_payload(
            parser_context_value,
            "Parser produced no parquet files",
        )

    return _build_main_parser_success_payload(
        parser_context_value,
        local_staging_dir=local_staging_dir,
        parquet_file_paths=parquet_file_paths,
        extra_fields={
            "parser_manifest_used": False,
            "parser_manifest_path": None,
            "parser_validation_fallback": (
                f"{PARSER_MANIFEST_FILENAME} not found; used rollout fallback "
                "directory-list validation"
            ),
        },
    )


def _resolve_split_dem_file_key(parse_meta: Dict[str, Any], map_group_key: str) -> str:
    dem_file_key = str(parse_meta.get("dem_file_key") or "").strip()
    if not dem_file_key and map_group_key:
        dem_file_key = f"{map_group_key}.dem"
    return dem_file_key


def _resolve_split_map_partition(
    parse_meta: Dict[str, Any],
    map_group_key: str,
    map_partition_from_group_key: Callable[[str], int | None],
) -> int | None:
    map_partition = _coerce_optional_int(parse_meta.get("map_partition"))
    if map_partition is None and map_group_key:
        map_partition = _coerce_optional_int(map_partition_from_group_key(map_group_key))
    return map_partition


def build_split_parser_failure_payload(
    parse_meta: Dict[str, Any],
    error_message: str,
    *,
    parser_output_format_default: str,
    map_partition_from_group_key: Callable[[str], int | None],
) -> Dict[str, Any]:
    parse_meta_value = parse_meta if isinstance(parse_meta, dict) else {}
    map_group_key = str(parse_meta_value.get("map_group_key") or "")
    local_parquet_path = str(
        parse_meta_value.get("local_parquet_path")
        or parse_meta_value.get("run_dir")
        or ""
    ).strip()
    payload = _build_base_failure_payload(
        match_id=_coerce_optional_int(parse_meta_value.get("match_id")),
        match_key=parse_meta_value.get("match_key"),
        dem_file_key=_resolve_split_dem_file_key(parse_meta_value, map_group_key),
        map_partition=_resolve_split_map_partition(
            parse_meta_value,
            map_group_key,
            map_partition_from_group_key,
        ),
        local_parquet_path=local_parquet_path,
        error_message=str(error_message),
    )
    payload.update(
        {
            "map_group_key": map_group_key,
            "s3_keys": [str(key) for key in parse_meta_value.get("s3_keys") or []],
            "run_dir": str(parse_meta_value.get("run_dir") or ""),
            "parser_output_format": str(
                parse_meta_value.get("parser_output_format") or parser_output_format_default
            ),
            "part_dirs": [str(path) for path in parse_meta_value.get("part_dirs") or []],
        }
    )
    return payload


def evaluate_split_parser_output_payload(
    parse_meta: Dict[str, Any],
    *,
    parser_output_format_default: str,
    required_json_files: Sequence[str],
    required_parquet_files: Sequence[str],
    require_json_merge: bool,
    detect_missing_artifacts: Callable[..., Dict[str, list[str]]],
    list_available_artifacts: Callable[[Path], Dict[str, list[str]]],
    map_partition_from_group_key: Callable[[str], int | None],
    retry_attempts: int = 3,
    sleep_seconds: int = 3,
    log_error_limit: int = 25,
    logger: Any | None = None,
) -> Dict[str, Any]:
    parse_meta_value = parse_meta if isinstance(parse_meta, dict) else {}
    local_parquet_path = str(parse_meta_value.get("local_parquet_path") or "").strip()
    if not local_parquet_path:
        return build_split_parser_failure_payload(
            parse_meta_value,
            "local_parquet_path not found in split parser context",
            parser_output_format_default=parser_output_format_default,
            map_partition_from_group_key=map_partition_from_group_key,
        )
    if not os.path.isdir(local_parquet_path):
        return build_split_parser_failure_payload(
            parse_meta_value,
            f"Local split parser staging directory does not exist: {local_parquet_path}",
            parser_output_format_default=parser_output_format_default,
            map_partition_from_group_key=map_partition_from_group_key,
        )

    match_id = _coerce_optional_int(parse_meta_value.get("match_id"))
    if match_id is None:
        return build_split_parser_failure_payload(
            parse_meta_value,
            "match_id not found in split parser context",
            parser_output_format_default=parser_output_format_default,
            map_partition_from_group_key=map_partition_from_group_key,
        )

    parse_failures_file = str(parse_meta_value.get("parse_failures_file") or "").strip()
    if parse_failures_file:
        failures_file = Path(parse_failures_file)
        if failures_file.exists():
            failures = [
                line.strip()
                for line in failures_file.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            if failures:
                return build_split_parser_failure_payload(
                    parse_meta_value,
                    (
                        f"Split parser failed for {len(failures)} part(s): "
                        f"{failures[:max(1, int(log_error_limit))]}"
                    ),
                    parser_output_format_default=parser_output_format_default,
                    map_partition_from_group_key=map_partition_from_group_key,
                )

    part_dirs = [Path(path) for path in parse_meta_value.get("part_dirs") or [] if str(path).strip()]
    if not part_dirs:
        return build_split_parser_failure_payload(
            parse_meta_value,
            "part_dirs not found in split parser context",
            parser_output_format_default=parser_output_format_default,
            map_partition_from_group_key=map_partition_from_group_key,
        )

    output_format = str(parse_meta_value.get("parser_output_format") or parser_output_format_default)
    s3_keys = [str(key) for key in parse_meta_value.get("s3_keys") or []]
    attempts = max(1, int(retry_attempts))
    parquet_files: set[str] = set()

    for idx, part_dir in enumerate(part_dirs):
        part_key = s3_keys[idx] if idx < len(s3_keys) else part_dir.name
        if not part_dir.exists() or not part_dir.is_dir():
            return build_split_parser_failure_payload(
                parse_meta_value,
                f"Split parser output directory missing for {part_key}: {part_dir}",
                parser_output_format_default=parser_output_format_default,
                map_partition_from_group_key=map_partition_from_group_key,
            )

        parser_exit_code = 0
        parser_exit_code_path = part_dir / "_parser_exit_code.txt"
        if parser_exit_code_path.exists():
            try:
                parser_exit_code = int(parser_exit_code_path.read_text(encoding="utf-8").strip() or "0")
            except Exception as exc:  # pragma: no cover - defensive parser guard
                if logger:
                    logger.warning(
                        "Could not parse split parser exit code file %s: %s",
                        parser_exit_code_path,
                        exc,
                    )
        if parser_exit_code != 0:
            return build_split_parser_failure_payload(
                parse_meta_value,
                f"Split parser command failed with exit code {parser_exit_code} for {part_key}",
                parser_output_format_default=parser_output_format_default,
                map_partition_from_group_key=map_partition_from_group_key,
            )

        missing_json_files: list[str] = []
        missing_parquet_files: list[str] = []
        for attempt in range(1, attempts + 1):
            missing_result = detect_missing_artifacts(
                part_dir,
                output_format=output_format,
                required_json_files=required_json_files,
                required_parquet_files=required_parquet_files,
                require_json_merge=require_json_merge,
            )
            missing_json_files = missing_result["missing_json_files"]
            missing_parquet_files = missing_result["missing_parquet_files"]
            if not missing_json_files and not missing_parquet_files:
                break
            if missing_json_files and logger:
                logger.warning(
                    "Split parser JSON output incomplete for %s attempt %d/%d. Missing JSON: %s",
                    part_key,
                    attempt,
                    attempts,
                    missing_json_files,
                )
            if missing_parquet_files and logger:
                logger.warning(
                    "Split parser Parquet output incomplete for %s attempt %d/%d. Missing Parquet: %s",
                    part_key,
                    attempt,
                    attempts,
                    missing_parquet_files,
                )
            if sleep_seconds > 0:
                time.sleep(sleep_seconds)

        if missing_json_files or missing_parquet_files:
            available_files = list_available_artifacts(part_dir)
            return build_split_parser_failure_payload(
                parse_meta_value,
                (
                    f"Split parser missing required artifacts for {part_key}. "
                    f"Missing JSON={missing_json_files}; Missing Parquet={missing_parquet_files}; "
                    f"available={available_files}"
                ),
                parser_output_format_default=parser_output_format_default,
                map_partition_from_group_key=map_partition_from_group_key,
            )

        parquet_files.update(str(path.resolve()) for path in sorted(part_dir.glob("*.parquet")))

    if not parquet_files:
        return build_split_parser_failure_payload(
            parse_meta_value,
            "Split parser produced no parquet files",
            parser_output_format_default=parser_output_format_default,
            map_partition_from_group_key=map_partition_from_group_key,
        )

    map_group_key = str(parse_meta_value.get("map_group_key") or "")
    return {
        "success": True,
        "match_id": match_id,
        "match_key": parse_meta_value.get("match_key"),
        "map_group_key": map_group_key,
        "dem_file_key": _resolve_split_dem_file_key(parse_meta_value, map_group_key),
        "map_partition": _resolve_split_map_partition(
            parse_meta_value,
            map_group_key,
            map_partition_from_group_key,
        ),
        "s3_keys": s3_keys,
        "run_dir": str(parse_meta_value.get("run_dir") or ""),
        "local_parquet_dir": local_parquet_path,
        "local_parquet_path": local_parquet_path,
        "parquet_files": sorted(parquet_files),
        "parser_output_format": output_format,
        "part_dirs": [str(path) for path in part_dirs],
        "error_message": None,
    }
