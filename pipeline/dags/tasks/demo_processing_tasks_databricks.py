"""Demo processing tasks for Databricks integration.

This module contains tasks for:
1. Checking if demo is already processed (PostgreSQL metadata)
2. Discovering existing Parquet files from parser output
3. Loading Parquet to Databricks Unity Catalog Delta tables (bronze.cs_data.*)
4. Updating fact_demo_processing_ops table (PostgreSQL metadata)

Architecture:
- Metadata tables (fact_demo_processing_ops, dim_matches): PostgreSQL (cs_platform)
- Event data tables (bronze.cs_data.*): Databricks Unity Catalog (AWS S3)
"""

import logging
import re
from datetime import datetime
from typing import Any, Dict, List, Optional

from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from cs_data_pipeline.config.required_env import require_env
from cs_data_pipeline.utils.map_metadata import resolve_demo_map_info

logger = logging.getLogger(__name__)


DEMO_PROCESSING_OPS_NATURAL_KEY_INDEX_SQL = """
    CREATE UNIQUE INDEX IF NOT EXISTS uk_fact_demo_processing_ops_match_demo
    ON hltv_metadata_bronze.fact_demo_processing_ops (hltv_match_id, dem_file_s3_key)
"""


def _ensure_demo_processing_ops_natural_key_guard(hook) -> None:
    """Ensure parser status upserts have a natural-key uniqueness target."""
    hook.run(DEMO_PROCESSING_OPS_NATURAL_KEY_INDEX_SQL)


# Table mapping: JSON filename -> Databricks table name
JSON_TO_TABLE_MAPPING = {
    "bomb_events.json": "bomb_events",
    "damage_events.json": "damage_events",
    "economy_events.json": "economy_events",
    "flash_events.json": "flash_events",
    "event_index.json": "event_index",
    "freeze_time_changed_events.json": "freeze_time_changed_events",
    "game_flow_events.json": "game_flow_events",
    "grenade_events.json": "grenade_events",
    "kill_events.json": "kill_events",
    "player_event_states.json": "player_event_states",
    "player_states.json": "player_states",
    "round_events.json": "round_events",
    "team_event_states.json": "team_event_states",
    "team_states.json": "team_states",
    "weapon_fire_events.json": "weapon_fire_events",
}


def _extract_map_info_from_filename(
    dem_file_s3_key: str,
    maps_played: Optional[Any] = None,
) -> Dict[str, Any]:
    """Extract map information from .dem filename.

    Expected format: {match_id}-{team1}-vs-{team2}-m{map_num}-{map_name}.dem
    Example: 2388080-arcred-vs-fire-flux-m1-dust2.dem

    Args:
        dem_file_s3_key: Filename of .dem file

    Returns:
        Dict with map_name and map_number
    """
    resolved = resolve_demo_map_info(dem_file_s3_key, maps_played=maps_played)
    if resolved.source == "hltv_maps_played":
        logger.warning(
            "Resolved demo map_name via HLTV maps_played fallback: file=%s extracted_token=%s "
            "map_number=%s fallback_token=%s map_name=%s",
            dem_file_s3_key,
            resolved.extracted_token,
            resolved.map_partition,
            resolved.fallback_token,
            resolved.map_name,
        )
    elif resolved.source == "unresolved":
        logger.warning(
            "Could not resolve demo map_name: file=%s extracted_token=%s map_number=%s reason=%s",
            dem_file_s3_key,
            resolved.extracted_token,
            resolved.map_partition,
            resolved.reason,
        )

    return {
        "map_name": resolved.map_name,
        "map_number": resolved.map_partition,
        "map_name_source": resolved.source,
        "map_name_extracted_token": resolved.extracted_token,
        "map_name_fallback_token": resolved.fallback_token,
        "map_name_resolution_reason": resolved.reason,
    }


@task
def check_databricks_already_processed(**context) -> int:
    """Check PostgreSQL fact_demo_processing_ops to see if demo is already parsed.

    Queries PostgreSQL metadata database instead of Databricks.

    Args:
        **context: Airflow context

    Returns:
        match_id (int)

    Raises:
        AirflowSkipException: If demo is already successfully processed
    """
    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run else {}
    match_id = conf.get("match_id")
    s3_key = conf.get("s3_key")
    ti = context.get("ti") or context.get("task_instance")

    if not s3_key:
        raise ValueError("s3_key is required in dag_run.conf for demo processing")

    if not match_id:
        # Try to extract from filename
        from tasks.demo_processing_tasks import extract_match_id_from_filename
        match_id = extract_match_id_from_filename(s3_key)

    if not match_id:
        raise ValueError(f"Unable to determine match_id from key: {s3_key}")

    # Extract filename from s3_key
    from tasks.demo_processing_tasks import get_dem_file_key_from_s3_path
    dem_file_key = get_dem_file_key_from_s3_path(s3_key)

    # Import at runtime to keep DAG parse-time fast.
    from tasks.shared.postgres_helper import get_postgres_hook

    # Query PostgreSQL
    hook = get_postgres_hook()
    query = """
        SELECT demo_processing_key, parser_status, demo_parsed_at, parser_output_s3_path
        FROM hltv_metadata_bronze.fact_demo_processing_ops
        WHERE hltv_match_id = %s
          AND dem_file_s3_key = %s
          AND parser_status = 'success'
    """

    existing_records = hook.get_records(query, parameters=(match_id, dem_file_key))

    if existing_records:
        record = existing_records[0]
        raise AirflowSkipException(
            f"Demo file {dem_file_key} (match {match_id}) already parsed successfully "
            f"at {record[2]}. Skipping downstream tasks."
        )

    # Not processed yet - push dem_file_key to XCom for downstream tasks
    if ti:
        ti.xcom_push(key="s3_key", value=s3_key)
        ti.xcom_push(key="dem_file_key", value=dem_file_key)

    logger.info(f"Demo {dem_file_key} (match {match_id}) not yet processed. Proceeding with pipeline.")
    return match_id


@task
def lookup_match_key(match_id: int, **context) -> Optional[int]:
    """Lookup match_key from PostgreSQL dim_matches by hltv_match_id.

    Args:
        match_id: HLTV match ID

    Returns:
        match_key (surrogate key) or None if not found
    """
    # Import at runtime to keep DAG parse-time fast.
    from tasks.shared.postgres_helper import get_postgres_hook

    hook = get_postgres_hook()
    query = """
        SELECT match_key
        FROM hltv_metadata_bronze.dim_matches
        WHERE hltv_match_id = %s
    """

    records = hook.get_records(query, parameters=(match_id,))

    if records:
        match_key = records[0][0]
        logger.info(f"Found match_key={match_key} for hltv_match_id={match_id}")
        return match_key
    else:
        logger.warning(
            f"No match_key found for hltv_match_id={match_id}. "
            f"Match may not exist in dim_matches yet."
        )
        return None


def _load_maps_played_for_match(match_id: Optional[int]) -> Optional[Any]:
    """Load HLTV maps_played for map-name fallback."""
    if match_id is None:
        return None

    try:
        from tasks.shared.postgres_helper import get_postgres_hook

        hook = get_postgres_hook()
        records = hook.get_records(
            """
            SELECT maps_played
            FROM hltv_metadata_bronze.dim_matches
            WHERE hltv_match_id = %s
            """,
            parameters=(match_id,),
        )
    except Exception as exc:
        logger.warning("Could not load maps_played for match_id=%s: %s", match_id, exc)
        return None

    if not records:
        return None
    return records[0][0]


@task
def download_parquet_to_local(
    match_id: int,
    parse_result: Dict[str, Any],
    **context
) -> Dict[str, str]:
    """Download Parquet files from MinIO to local Airflow directory.

    Creates a temporary staging directory and downloads all Parquet files
    from MinIO for pushing to Databricks.

    Args:
        match_id: HLTV match ID
        parse_result: Parser output from collect_docker_parse_result

    Returns:
        Dict mapping table_name -> local_file_path
    """
    from pathlib import Path
    from cs_data_pipeline.utils import MinIOClient

    s3_output_path = parse_result.get("s3_output_path", "")
    if not s3_output_path:
        raise ValueError("s3_output_path not found in parse_result")

    # Extract bucket and prefix from s3://bucket/prefix/ format
    s3_path_match = re.match(r's3://([^/]+)/(.+)', s3_output_path)
    if not s3_path_match:
        raise ValueError(f"Invalid S3 path format: {s3_output_path}")

    bucket_name = s3_path_match.group(1)
    prefix = s3_path_match.group(2).rstrip('/')

    # Create local staging directory
    local_staging_dir = Path(f"/tmp/databricks_staging/{match_id}")
    local_staging_dir.mkdir(parents=True, exist_ok=True)

    logger.info(f"Downloading Parquet files from s3://{bucket_name}/{prefix} to {local_staging_dir}")

    # Use MinIOClient (S3-compatible)
    minio_client = MinIOClient()
    local_paths = {}

    # List all objects in the parser output directory
    try:
        object_keys = minio_client.list_objects_in_path(
            bucket=bucket_name,
            prefix=prefix,
            recursive=True
        )

        logger.info(f"Found {len(object_keys)} objects in s3://{bucket_name}/{prefix}")

        # Download Parquet files for each table
        for table_name in JSON_TO_TABLE_MAPPING.values():
            parquet_pattern = f"{table_name}.parquet"
            s3_parquet_path = f"s3://{bucket_name}/{prefix}/{parquet_pattern}"

            # Download to local staging directory
            local_parquet_path = local_staging_dir / f"{table_name}.parquet"

            try:
                logger.info(f"Downloading {s3_parquet_path} to {local_parquet_path}")
                temp_path = minio_client.download_to_temp(
                    s3_path=s3_parquet_path,
                    suffix='.parquet',
                    prefix=f"{table_name}_"
                )

                # Move to staging directory with proper name
                temp_path.rename(local_parquet_path)

                local_paths[table_name] = str(local_parquet_path)
                logger.info(f"Downloaded {table_name} to {local_parquet_path}")

            except Exception as e:
                logger.warning(f"Failed to download {table_name}: {e}")
                continue

    except Exception as e:
        logger.error(f"Failed to download Parquet files: {e}", exc_info=True)
        raise

    if not local_paths:
        raise ValueError("No Parquet files were successfully downloaded")

    # Store staging directory in XCom for cleanup
    ti = context.get("ti") or context.get("task_instance")
    if ti:
        ti.xcom_push(key="staging_directory", value=str(local_staging_dir))

    logger.info(f"Successfully downloaded {len(local_paths)} Parquet files to local staging")
    return local_paths


@task
def update_processing_ops_success(
    match_id: int,
    match_key: Optional[int],
    parse_result: Dict[str, Any],
    load_results: Dict[str, int],
    **context
) -> None:
    """Update PostgreSQL fact_demo_processing_ops with success status.

    This marks the demo as successfully processed to prevent re-parsing.

    Args:
        match_id: HLTV match ID
        match_key: Surrogate key from dim_matches (can be None)
        parse_result: Parser output from parse_parser_output task
        load_results: Row counts from the data loading task
    """
    from tasks.shared.postgres_helper import get_postgres_hook

    ti = context.get("ti") or context.get("task_instance")
    dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_databricks_already_processed")
    s3_key = ti.xcom_pull(key="s3_key", task_ids="check_databricks_already_processed")

    if not dem_file_key:
        raise ValueError("dem_file_key not found in XCom")

    # Extract map info from filename, with HLTV maps_played fallback when available.
    map_info = _extract_map_info_from_filename(
        dem_file_key,
        maps_played=_load_maps_played_for_match(match_id),
    )

    # Prepare upsert data
    demo_s3_path = f"s3://{require_env('S3_BUCKET_DEMOS')}/{s3_key}"
    parser_output_s3_path = parse_result.get("s3_output_path")

    # Upsert to PostgreSQL using INSERT ... ON CONFLICT
    hook = get_postgres_hook()
    _ensure_demo_processing_ops_natural_key_guard(hook)
    upsert_query = """
        INSERT INTO hltv_metadata_bronze.fact_demo_processing_ops (
            match_key, hltv_match_id, dem_file_s3_key, demo_s3_path,
            map_name, map_number, parser_status, demo_parsed_at,
            parser_output_s3_path, parser_executor, data_source, created_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (hltv_match_id, dem_file_s3_key)
        DO UPDATE SET
            match_key = COALESCE(EXCLUDED.match_key, fact_demo_processing_ops.match_key),
            demo_s3_path = EXCLUDED.demo_s3_path,
            map_name = EXCLUDED.map_name,
            map_number = EXCLUDED.map_number,
            parser_status = EXCLUDED.parser_status,
            demo_parsed_at = EXCLUDED.demo_parsed_at,
            demo_parse_error = NULL,
            parser_output_s3_path = EXCLUDED.parser_output_s3_path,
            parser_executor = EXCLUDED.parser_executor,
            data_source = EXCLUDED.data_source,
            updated_at = EXCLUDED.updated_at
    """

    params = (
        match_key,
        match_id,
        dem_file_key,
        demo_s3_path,
        map_info.get("map_name"),
        map_info.get("map_number"),
        "success",  # parser_status
        datetime.now(),  # demo_parsed_at
        parser_output_s3_path,
        "docker",  # parser_executor
        "cs2_demo_processing",  # data_source
        datetime.now(),  # created_at
        datetime.now()  # updated_at
    )

    hook.run(upsert_query, parameters=params)

    logger.info(
        f"✓ Updated PostgreSQL fact_demo_processing_ops for match {match_id}, dem_file {dem_file_key} "
        f"(parser_status=success, {sum(load_results.values())} total rows loaded)"
    )


@task(trigger_rule="one_failed")
def update_processing_ops_failure(match_id: int, match_key: Optional[int], **context) -> None:
    """Update PostgreSQL fact_demo_processing_ops with failure status.

    This marks the demo as failed to track parsing errors.

    Args:
        match_id: HLTV match ID
        match_key: Surrogate key from dim_matches (can be None)
    """
    from tasks.shared.postgres_helper import get_postgres_hook

    ti = context.get("ti") or context.get("task_instance")
    dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_databricks_already_processed")
    s3_key = ti.xcom_pull(key="s3_key", task_ids="check_databricks_already_processed")

    if not dem_file_key:
        # Try to extract from dag_run.conf as fallback
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run else {}
        s3_key_fallback = conf.get("s3_key")
        if s3_key_fallback:
            from tasks.demo_processing_tasks import get_dem_file_key_from_s3_path
            dem_file_key = get_dem_file_key_from_s3_path(s3_key_fallback)
            s3_key = s3_key_fallback

    if not dem_file_key:
        raise ValueError("Unable to determine dem_file_key for failure state update")

    # Try to get failure details from parse_parser_output task
    failure_payload = None
    if ti:
        try:
            parse_result = ti.xcom_pull(task_ids="parse_parser_output")
            if parse_result and not parse_result.get("success", True):
                failure_payload = parse_result
        except Exception:
            pass

    # Extract map info from filename, with HLTV maps_played fallback when available.
    map_info = _extract_map_info_from_filename(
        dem_file_key,
        maps_played=_load_maps_played_for_match(match_id),
    )

    # Prepare error message
    error_message = "Unknown parser failure"
    parser_output_s3_path = None
    if failure_payload:
        error_message = failure_payload.get("error", error_message)
        parser_output_s3_path = failure_payload.get("s3_output_path")

    demo_s3_path = f"s3://{require_env('S3_BUCKET_DEMOS')}/{s3_key}"

    # Upsert to PostgreSQL using INSERT ... ON CONFLICT
    hook = get_postgres_hook()
    _ensure_demo_processing_ops_natural_key_guard(hook)
    upsert_query = """
        INSERT INTO hltv_metadata_bronze.fact_demo_processing_ops (
            match_key, hltv_match_id, dem_file_s3_key, demo_s3_path,
            map_name, map_number, parser_status, demo_parse_error,
            parser_output_s3_path, parser_executor, data_source, created_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (hltv_match_id, dem_file_s3_key)
        DO UPDATE SET
            match_key = COALESCE(EXCLUDED.match_key, fact_demo_processing_ops.match_key),
            demo_s3_path = EXCLUDED.demo_s3_path,
            map_name = EXCLUDED.map_name,
            map_number = EXCLUDED.map_number,
            parser_status = EXCLUDED.parser_status,
            demo_parse_error = EXCLUDED.demo_parse_error,
            parser_output_s3_path = EXCLUDED.parser_output_s3_path,
            parser_executor = EXCLUDED.parser_executor,
            data_source = EXCLUDED.data_source,
            updated_at = EXCLUDED.updated_at
    """

    params = (
        match_key,
        match_id,
        dem_file_key,
        demo_s3_path,
        map_info.get("map_name"),
        map_info.get("map_number"),
        "failed",  # parser_status
        error_message,  # demo_parse_error
        parser_output_s3_path,
        "docker",  # parser_executor
        "cs2_demo_processing",  # data_source
        datetime.now(),  # created_at
        datetime.now()  # updated_at
    )

    hook.run(upsert_query, parameters=params)

    logger.info(
        f"✓ Updated PostgreSQL fact_demo_processing_ops for match {match_id}, dem_file {dem_file_key} "
        f"(parser_status=failed, error={error_message})"
    )


@task
def cleanup_local_staging(match_id: int, **context) -> None:
    """Clean up local staging directory after successful Databricks push.

    Removes local Parquet files while keeping the permanent copies in MinIO.

    Args:
        match_id: HLTV match ID
    """
    import shutil
    from pathlib import Path

    ti = context.get("ti") or context.get("task_instance")
    staging_dir_str = ti.xcom_pull(key="staging_directory", task_ids="download_parquet_to_local")

    if not staging_dir_str:
        logger.warning("No staging directory found in XCom, skipping cleanup")
        return

    staging_dir = Path(staging_dir_str)

    if not staging_dir.exists():
        logger.warning(f"Staging directory does not exist: {staging_dir}")
        return

    try:
        # Remove the entire staging directory
        shutil.rmtree(staging_dir)
        logger.info(f"Successfully cleaned up local staging directory: {staging_dir}")
    except Exception as e:
        logger.error(f"Failed to cleanup staging directory {staging_dir}: {e}", exc_info=True)
        # Don't fail the task if cleanup fails
        pass
