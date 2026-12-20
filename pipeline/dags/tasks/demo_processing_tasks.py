"""Shared task utilities for the CS2 demo processing DAG."""

from __future__ import annotations

import json
import logging
import re
import uuid
from typing import Any, Dict, Optional

from cs_data_pipeline.utils.map_metadata import resolve_demo_map_info

logger = logging.getLogger(__name__)

# NOTE: ClickHouseClient is intentionally imported lazily (inside each function
# that needs it, not at module scope) so that the pure, clickhouse-free helper
# functions in this module (extract_match_id_from_filename,
# get_dem_file_key_from_s3_path, extract_map_info_from_filename) remain
# importable in environments without the clickhouse_connect package installed.


def extract_match_id_from_filename(s3_key: str) -> Optional[int]:
    """Extract ``hltv_match_id`` from a demo filename or S3 key."""

    if not s3_key:
        return None

    filename = s3_key.split("/")[-1]
    match = re.match(r"^(\d+)", filename)
    return int(match.group(1)) if match else None


def extract_map_info_from_filename(s3_key: str) -> tuple[Optional[str], Optional[int]]:
    """Extract canonical map name and map number from a demo filename.

    Examples:
        "2386918-arcred-vs-fire-flux-m1-dust2.dem" -> ("dust", 1)
        "2386918-team1-vs-team2-m2-ancient.dem" -> ("ancient", 2)
        "2386918-team1-vs-team2-m3-inferno.dem" -> ("inferno", 3)

    Returns:
        tuple: (map_name, map_number) or (None, None) if not found
    """
    resolved = resolve_demo_map_info(s3_key)
    return resolved.map_name, resolved.map_partition


def get_dem_file_key_from_s3_path(s3_path: str) -> str:
    """Extract the .dem filename from a full S3 path.

    Examples:
        "s3://bucket/hltv-demos/2386918-team1-vs-team2-m1-dust2.dem" -> "2386918-team1-vs-team2-m1-dust2.dem"
        "hltv-demos/2386918-team1-vs-team2-m1-dust2.dem" -> "2386918-team1-vs-team2-m1-dust2.dem"
    """
    return s3_path.split("/")[-1]


def is_demo_already_processed(hltv_match_id: int, dem_file_s3_key: str) -> bool:
    """Return True if the demo file already has bronze output recorded.

    Args:
        hltv_match_id: The HLTV match ID
        dem_file_s3_key: The .dem filename (e.g., "2386918-arcred-vs-fire-flux-m1-dust2.dem")
    """

    query = """
        SELECT
            demo_parsed_at IS NOT NULL AS is_processed,
            demo_bronze_s3_path,
            demo_parsing_error,
            map_name,
            map_number
        FROM hltv_analytics.fact_demo_processing_ops
        WHERE hltv_match_id = %(match_id)s
          AND dem_file_s3_key = %(dem_file_key)s
        LIMIT 1
    """

    from cs_data_pipeline.utils import ClickHouseClient

    with ClickHouseClient() as client:
        result = client.query_dict(query, {"match_id": hltv_match_id, "dem_file_key": dem_file_s3_key})

    if not result:
        logger.info(
            "Demo file %s (match %s) not found in fact_demo_processing_ops; allowing processing to continue.",
            dem_file_s3_key,
            hltv_match_id,
        )
        return False

    row = result[0]
    if row.get("is_processed"):
        logger.info(
            "Demo file %s (match %s) already processed; bronze path: %s",
            dem_file_s3_key,
            hltv_match_id,
            row.get("demo_bronze_s3_path"),
        )
        return True

    if row.get("demo_parsing_error"):
        logger.warning(
            "Demo file %s (match %s) previously failed; retrying. Last error snippet: %s",
            dem_file_s3_key,
            hltv_match_id,
            str(row.get("demo_parsing_error"))[:100],
        )

    return False


def extract_event_counts_from_logs(stdout: str) -> Dict[str, int]:
    """Return a dict of event counts parsed from the parser stdout."""

    counts: Dict[str, int] = {}
    if not stdout:
        return counts

    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if " events:" not in line.lower():
            continue

        parts = line.split(":", 1)
        if len(parts) != 2:
            continue

        label, count_str = parts
        key = label.strip().lower().replace(" ", "_")
        try:
            counts[key] = int(count_str.strip())
        except ValueError:
            continue

    return counts


def log_processing_start(
    *,
    hltv_match_id: int,
    s3_key: str,
    airflow_context: Dict[str, Any],
) -> str:
    """Insert a processing log row when parsing begins and return the log id."""

    log_id = str(uuid.uuid4())

    task_instance = airflow_context.get("task_instance")
    dag_run = airflow_context.get("dag_run")
    task = airflow_context.get("task")

    params = {
        "log_id": log_id,
        "match_id": hltv_match_id,
        "s3_key": s3_key,
        "dag_id": getattr(dag_run, "dag_id", getattr(airflow_context.get("dag"), "dag_id", None)),
        "task_id": getattr(task, "task_id", None),
        "run_id": getattr(dag_run, "run_id", None),
        "try_number": getattr(task_instance, "try_number", 0),
    }

    query = """
        INSERT INTO hltv_analytics.demo_processing_log (
            log_id,
            hltv_match_id,
            dem_file_s3_key,
            started_at,
            status,
            airflow_dag_id,
            airflow_task_id,
            airflow_run_id,
            airflow_try_number
        ) VALUES (
            %(log_id)s,
            %(match_id)s,
            %(s3_key)s,
            now64(),
            'started',
            %(dag_id)s,
            %(task_id)s,
            %(run_id)s,
            %(try_number)s
        )
    """

    from cs_data_pipeline.utils import ClickHouseClient

    with ClickHouseClient() as client:
        client.execute(query, params)

    logger.info(
        "Logged processing start for match %s (log_id=%s, s3_key=%s)",
        hltv_match_id,
        log_id,
        s3_key,
    )

    return log_id


def update_processing_success(
    *,
    hltv_match_id: int,
    dem_file_s3_key: str,
    parse_result: Dict[str, Any],
    event_counts: Dict[str, int],
) -> None:
    """Update ClickHouse state when parsing completes successfully.

    Args:
        hltv_match_id: The HLTV match ID
        dem_file_s3_key: The .dem filename (e.g., "2386918-arcred-vs-fire-flux-m1-dust2.dem")
        parse_result: Parser result dictionary
        event_counts: Dictionary of event counts from parser logs
    """

    # Extract map info for metadata
    map_name, map_number = extract_map_info_from_filename(dem_file_s3_key)

    fact_query = """
        ALTER TABLE hltv_analytics.fact_demo_processing_ops
        UPDATE
            demo_parsed_at = now64(),
            demo_parsing_error = NULL,
            demo_bronze_s3_path = %(s3_path)s,
            demo_parse_duration_ms = %(duration)s,
            demo_event_counts = %(event_counts)s,
            parser_status = 'success',
            map_name = %(map_name)s,
            map_number = %(map_number)s
        WHERE hltv_match_id = %(match_id)s
          AND dem_file_s3_key = %(dem_file_key)s
    """

    params = {
        "match_id": hltv_match_id,
        "dem_file_key": dem_file_s3_key,
        "s3_path": parse_result["s3_output_path"],
        "duration": parse_result["duration_ms"],
        "event_counts": json.dumps(event_counts) if event_counts else None,
        "map_name": map_name,
        "map_number": map_number,
    }

    from cs_data_pipeline.utils import ClickHouseClient

    with ClickHouseClient() as client:
        client.execute(fact_query, params)

    logger.info(
        "Updated success state for demo file %s (match %s, map %s)",
        dem_file_s3_key,
        hltv_match_id,
        map_name or "unknown",
    )


def update_processing_failure(
    *,
    hltv_match_id: int,
    dem_file_s3_key: str,
    parse_result: Dict[str, Any],
) -> None:
    """Update ClickHouse state when parsing fails.

    Args:
        hltv_match_id: The HLTV match ID
        dem_file_s3_key: The .dem filename (e.g., "2386918-arcred-vs-fire-flux-m1-dust2.dem")
        parse_result: Parser result dictionary containing error information
    """

    full_error = parse_result.get("error") or "Unknown error"
    stderr = parse_result.get("stderr", "")
    if stderr:
        full_error = f"{full_error}\n\nStderr:\n{stderr}"

    if len(full_error) > 10000:
        full_error = full_error[:10000] + "\n... (truncated)"

    # Extract map info for metadata
    map_name, map_number = extract_map_info_from_filename(dem_file_s3_key)

    fact_query = """
        ALTER TABLE hltv_analytics.fact_demo_processing_ops
        UPDATE
            demo_parsing_error = %(error)s,
            parser_status = 'failed',
            map_name = %(map_name)s,
            map_number = %(map_number)s
        WHERE hltv_match_id = %(match_id)s
          AND dem_file_s3_key = %(dem_file_key)s
    """

    params = {
        "match_id": hltv_match_id,
        "dem_file_key": dem_file_s3_key,
        "error": full_error,
        "map_name": map_name,
        "map_number": map_number,
    }

    from cs_data_pipeline.utils import ClickHouseClient

    with ClickHouseClient() as client:
        client.execute(fact_query, params)

    logger.error(
        "Updated failure state for demo file %s (match %s, map %s)",
        dem_file_s3_key,
        hltv_match_id,
        map_name or "unknown",
    )


__all__ = [
    "extract_match_id_from_filename",
    "extract_map_info_from_filename",
    "get_dem_file_key_from_s3_path",
    "is_demo_already_processed",
    "extract_event_counts_from_logs",
    "log_processing_start",
    "update_processing_success",
    "update_processing_failure",
]
