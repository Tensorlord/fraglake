"""Demo processing tasks for Cloud Storage integration with Delta Lake (MinIO/S3-compatible or Azure Blob).

This module contains tasks for:
1. Checking if demo is already processed (PostgreSQL metadata)
2. Looking up match_key from PostgreSQL dim_matches
3. Writing Parquet files as Delta tables to Cloud Storage (MinIO/S3-compatible or Azure Blob) with three-level partitioning
4. Updating fact_demo_processing_ops table (PostgreSQL metadata)

Architecture:
- Metadata tables (fact_demo_processing_ops, dim_matches): PostgreSQL (cs_platform)
- Event data: Delta tables on cloud storage (MinIO/S3-compatible or Azure Blob) with three-level partitioning
- Delta format provides ACID transactions, time travel, and schema evolution

Supported Cloud Providers:
- MinIO/S3-compatible storage: Uses S3-compatible object storage paths (s3://bucket/path)
- Azure Blob Storage: Uses WasbHook and Azure credentials (abfss://container@account.dfs.core.windows.net/path)

Configuration (set via Airflow Variables):
- cloud_provider: "aws" or "azure" (default: "aws")
- For AWS:
  - aws_s3_conn_id: Airflow connection ID for AWS
  - s3_base_url: S3 base URL, "s3://<bucket>/" (required for AWS S3; no default)
  - bronze_layer: Bronze layer path (e.g., "bronze/")
- For Azure:
  - azure_blob_conn_id: Airflow connection ID for Azure Blob Storage
  - azure_storage_account: Storage account name
  - azure_container_delta: Container name for Delta tables
  - bronze_layer: Bronze layer path (e.g., "bronze/")
"""

import logging
import os
import re
import importlib
import sys
from datetime import datetime, date
from typing import Any, Dict, List, Optional, Sequence

import numpy as np
import pandas as pd
from cs_platform_common.lake_access import writer_post_commit_properties
from deltalake import write_deltalake

from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.models.variable import Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# PostgreSQL for metadata
from tasks.shared.postgres_helper import get_postgres_hook, sync_serial_sequence
from tasks.shared.nickname_audit import log_match_nickname_mismatches
from cs_data_pipeline.config.local_bronze_writer_gate import (
    assert_local_bronze_writes_enabled,
)
from cs_data_pipeline.config.required_env import require_env
from cs_data_pipeline.utils.map_metadata import extract_demo_map_partition, resolve_demo_map_info
from cs_data_pipeline.identity_resolution import (
    DOMINANT_CLAN_MIN_ROUND_NUM,
    EVENT_ROLE_IDENTITY_SOURCES,
    IdentityResolutionResult,
    ObservedPlayer,
    ObservedTeam,
    PostgresIdentityRepository,
    dominant_clan_evidence,
)

logger = logging.getLogger(__name__)


DEMO_PROCESSING_OPS_NATURAL_KEY_INDEX_SQL = """
    CREATE UNIQUE INDEX IF NOT EXISTS uk_fact_demo_processing_ops_match_demo
    ON hltv_metadata_bronze.fact_demo_processing_ops (hltv_match_id, dem_file_s3_key)
"""

DEMO_PROCESSING_OPS_PARSER_IDENTITY_COLUMNS_SQL = """
    ALTER TABLE hltv_metadata_bronze.fact_demo_processing_ops
    ADD COLUMN IF NOT EXISTS parser_version text,
    ADD COLUMN IF NOT EXISTS parser_commit text
"""

# Sentinel written instead of NULL when a parse's identity could not be
# resolved (no manifest, failed --version probe). The ops table columns are
# NOT NULL after the migration, and the upsert's DO UPDATE treats
# this sentinel like "absent" (NULLIF below) so an unresolved retry never
# erases a previously recorded real version. The same literal appears in the
# DO UPDATE SQL and in the 2026-08-04 parser identity migration under pipeline/migrations --
# test_parser_identity_sentinel_and_column_type_parity_with_migration pins
# them together.
PARSER_IDENTITY_UNKNOWN = "unknown"


def _ensure_demo_processing_ops_natural_key_guard(hook) -> None:
    """Ensure parser status upserts have a natural-key uniqueness target."""
    hook.run(DEMO_PROCESSING_OPS_NATURAL_KEY_INDEX_SQL)


def _ensure_demo_processing_ops_parser_identity_columns(hook) -> None:
    """Ensure parser identity columns exist for status upserts.

    Idempotent nullable column-add for databases created before
    silver/postgres_schema.sql carried parser_version/parser_commit; the
    one-time backfill + SET NOT NULL lives in the migration script
    under pipeline/migrations/.
    """
    hook.run(DEMO_PROCESSING_OPS_PARSER_IDENTITY_COLUMNS_SQL)


def _normalize_optional_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _run_demo_processing_insert_with_sequence_repair(
    hook,
    insert_query: str,
    params: tuple,
) -> None:
    """Run insert into fact_demo_processing_ops and repair PK sequence if needed."""
    assert_local_bronze_writes_enabled("fact_demo_processing_ops")

    try:
        hook.run(insert_query, parameters=params)
        return
    except Exception as exc:
        error_text = str(exc)
        pk_conflict = (
            "fact_demo_processing_ops_pkey" in error_text
            or "duplicate key value violates unique constraint" in error_text
        )
        if not pk_conflict:
            raise

        logger.warning(
            "Detected fact_demo_processing_ops PK conflict. Synchronizing sequence and retrying insert once."
        )
        sync_serial_sequence(
            hook,
            "hltv_metadata_bronze.fact_demo_processing_ops",
            "demo_processing_key",
        )
        hook.run(insert_query, parameters=params)


def _resolve_postgres_hook(caller_name: str):
    """Resolve PostgreSQL hook across alternate import paths used in tests/runtime."""
    candidates = []

    primary_hook_getter = globals().get("get_postgres_hook")
    if callable(primary_hook_getter):
        candidates.append(primary_hook_getter)

    for module_name in ("tasks.shared.postgres_helper", "dags.tasks.shared.postgres_helper"):
        module = sys.modules.get(module_name)
        if module is None:
            try:
                module = importlib.import_module(module_name)
            except Exception:
                module = None
        if module is None:
            continue
        hook_getter = getattr(module, "get_postgres_hook", None)
        if callable(hook_getter) and hook_getter not in candidates:
            candidates.append(hook_getter)

    for hook_getter in candidates:
        try:
            hook = hook_getter()
        except Exception:
            continue
        if hook is not None:
            return hook

    raise RuntimeError(f"get_postgres_hook returned None in {caller_name}")


def _get_cloud_storage_config() -> Dict[str, Any]:
    """Get cloud storage configuration from Airflow Variables.

    Returns:
        Dict with cloud provider configuration:
        - provider: "aws" or "azure"
        - For AWS: bucket_name, region, storage_options
        - For Azure: storage_account, container_name, storage_options
    """
    cloud_provider = Variable.get("cloud_provider", default_var="aws").lower()
    bronze_layer = Variable.get("bronze_layer", default_var="bronze").rstrip('/')

    config = {
        "provider": cloud_provider,
        "bronze_layer": bronze_layer,
    }

    if cloud_provider == "azure":
        # Azure Blob Storage configuration
        azure_conn_id = Variable.get("azure_blob_conn_id", default_var="azure_default")
        storage_account = Variable.get("azure_storage_account", default_var="csesportsstorage")
        container_name = Variable.get("azure_container_delta", default_var="delta-lake")

        # Get credentials from Airflow connection
        try:
            from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
            azure_hook = WasbHook(wasb_conn_id=azure_conn_id)

            # Get connection details
            connection = azure_hook.get_connection(azure_conn_id)
            storage_account_key = connection.password

            # Prepare storage options for delta-rs (Azure)
            storage_options = {
                "azure_storage_account_name": storage_account,
                "azure_storage_account_key": storage_account_key,
            }

            # Alternative: Use SAS token if provided in connection extra
            if connection.extra_dejson.get("sas_token"):
                storage_options = {
                    "azure_storage_account_name": storage_account,
                    "azure_storage_sas_token": connection.extra_dejson["sas_token"],
                }

            # Alternative: Use Service Principal if provided in connection extra
            if connection.extra_dejson.get("client_id"):
                storage_options = {
                    "azure_storage_account_name": storage_account,
                    "azure_client_id": connection.extra_dejson["client_id"],
                    "azure_client_secret": connection.extra_dejson["client_secret"],
                    "azure_tenant_id": connection.extra_dejson["tenant_id"],
                }

            config.update({
                "storage_account": storage_account,
                "container_name": container_name,
                "storage_options": storage_options,
                "connection_id": azure_conn_id,
            })

            logger.info(f"Configured Azure Blob Storage: {storage_account}/{container_name}")

        except Exception as e:
            logger.error(f"Failed to configure Azure storage: {e}")
            raise

    else:
        # AWS S3 configuration (default)
        s3_base_url = str(Variable.get("s3_base_url", default_var=None) or "").strip()
        if not s3_base_url:
            raise ValueError(
                "Airflow Variable s3_base_url (environment AIRFLOW_VAR_S3_BASE_URL) is not set; "
                "it is required and has no default"
            )
        s3_base_url = s3_base_url.rstrip('/')

        # Extract bucket from S3 URL
        if s3_base_url.startswith('s3://'):
            bucket_name = s3_base_url[5:]
        else:
            raise ValueError(f"Invalid S3 base URL format: {s3_base_url}")

        # Get AWS credentials from Airflow connection
        try:
            aws_conn_id = Variable.get("aws_s3_conn_id", default_var="aws_default")
            s3_hook = S3Hook(aws_conn_id=aws_conn_id)

            credentials = s3_hook.get_credentials()
            aws_region = Variable.get("aws_region", default_var="eu-central-1")

            # Prepare storage options for delta-rs (AWS)
            storage_options = {
                "AWS_REGION": aws_region,
                "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
                "AWS_ENDPOINT_URL": f"https://s3.{aws_region}.amazonaws.com",
            }

            # Add credentials if available (not needed for IAM role-based auth)
            if credentials.access_key and credentials.secret_key:
                storage_options["AWS_ACCESS_KEY_ID"] = credentials.access_key
                storage_options["AWS_SECRET_ACCESS_KEY"] = credentials.secret_key
                if credentials.token:
                    storage_options["AWS_SESSION_TOKEN"] = credentials.token

            config.update({
                "bucket_name": bucket_name,
                "region": aws_region,
                "storage_options": storage_options,
                "connection_id": aws_conn_id,
            })

            logger.info(f"Configured AWS S3: {bucket_name} (region: {aws_region})")

        except Exception as e:
            logger.error(f"Failed to configure AWS storage: {e}")
            raise

    return config


def _build_delta_table_uri(config: Dict[str, Any], table_name: str) -> str:
    """Build Delta table URI based on cloud provider.

    Args:
        config: Cloud storage configuration from _get_cloud_storage_config()
        table_name: Name of the table

    Returns:
        Full URI to Delta table (s3:// or abfss://)
    """
    bronze_layer = config["bronze_layer"]

    if config["provider"] == "azure":
        # Azure Blob Storage URI format:
        # abfss://{container}@{storage_account}.dfs.core.windows.net/{path}
        storage_account = config["storage_account"]
        container_name = config["container_name"]
        uri = f"abfss://{container_name}@{storage_account}.dfs.core.windows.net/{bronze_layer}/{table_name}"
    else:
        # AWS S3 URI format: s3://{bucket}/{path}
        bucket_name = config["bucket_name"]
        uri = f"s3://{bucket_name}/{bronze_layer}/{table_name}"

    return uri

# Table mapping: JSON filename -> S3 folder name
JSON_TO_TABLE_MAPPING = {
    "bomb_events.json": "bomb_events",
    "damage_events.json": "damage_events",
    "economy_events.json": "economy_events",
    "flash_events.json": "flash_events",
    "event_index.json": "event_index",
    "freeze_time_changed_events.json": "freeze_time_changed_events",
    # "game_flow_events.json": "game_flow_events",  # Skipped - not needed for Databricks
    "grenade_events.json": "grenade_events",
    "kill_events.json": "kill_events",
    "player_event_states.json": "player_event_states",
    "player_states.json": "player_states",
    "round_events.json": "round_events",
    "team_event_states.json": "team_event_states",
    "team_states.json": "team_states",
    "weapon_fire_events.json": "weapon_fire_events",
}

PLAYER_COLUMNS_CONFIG = {
    "bomb_events": ["player_name"],
    "damage_events": ["attacker_name", "victim_name"],
    "economy_events": ["player_name"],
    "flash_events": ["flasher_name", "flashed_name"],
    "grenade_events": ["thrower_name"],
    "kill_events": ["killer_name", "victim_name", "assister_name"],
    "player_event_states": ["player_name"],
    "player_states": ["player_name"],
    "weapon_fire_events": ["shooter_name"],
}

PLAYER_STEAM_ID_CONFIG = {
    "bomb_events": [("player_steam_id", "player_hltv_id")],
    "damage_events": [
        ("attacker_steam_id", "attacker_hltv_id"),
        ("victim_steam_id", "victim_hltv_id"),
    ],
    "economy_events": [("player_steam_id", "player_hltv_id")],
    "flash_events": [
        ("flasher_steam_id", "flasher_hltv_id"),
        ("flashed_steam_id", "flashed_hltv_id"),
    ],
    "grenade_events": [("thrower_steam_id", "thrower_hltv_id")],
    "kill_events": [
        ("killer_steam_id", "killer_hltv_id"),
        ("victim_steam_id", "victim_hltv_id"),
        ("assister_steam_id", "assister_hltv_id"),
    ],
    "player_event_states": [("steam_id_64", "player_hltv_id")],
    "player_states": [("steam_id_64", "player_hltv_id")],
    "weapon_fire_events": [("shooter_steam_id", "shooter_hltv_id")],
}

IDENTITY_RESOLUTION_SOURCE_LAYER = "parser_dag"
IDENTITY_RESOLUTION_RESOLVER_VERSION = "v1"
_IDENTITY_RESOLUTION_FALSE_VALUES = {"0", "false", "no", "off"}
_IDENTITY_SCHEMA_ENSURED = False
_PLAYER_LOOKUP_CACHE = None
_COACH_PREFIXES = ("coach|",)
_COACH_EXCLUDED_TABLES = {"team_states", "round_events", "freeze_time_changed_events"}


class IdentityResolutionIntegrationError(RuntimeError):
    """Raised when strict parser-DAG identity resolution cannot complete."""


def _normalize_nickname(value: Any) -> str:
    """Normalize nickname for consistent matching."""
    if value is None:
        return ""
    text = str(value).strip().lower()
    if not text or text == "nan":
        return ""
    return re.sub(r"[^a-z0-9\\s]", "", text)


def _load_match_metadata(match_id: int) -> Dict[str, Any]:
    """Load match metadata from PostgreSQL for a single match."""
    hook = _resolve_postgres_hook("_load_match_metadata")
    query = """
        SELECT
            match_key,
            hltv_match_id,
            match_date_key,
            match_datetime,
            event_key,
            event_name,
            team1_key,
            team2_key,
            team1_name,
            team2_name,
            team1_hltv_id,
            team2_hltv_id,
            maps_played
        FROM hltv_metadata_bronze.dim_matches
        WHERE hltv_match_id = %s
    """
    df = hook.get_pandas_df(query, parameters=(match_id,))
    if df.empty:
        logger.warning("No match metadata found for match_id=%s", match_id)
        return {}
    return df.iloc[0].to_dict()


def _maps_played_from_match_metadata(match_metadata: Dict[str, Any]) -> Optional[Any]:
    """Return HLTV maps_played from loaded match metadata if present."""
    if not match_metadata:
        return None
    return match_metadata.get("maps_played")


def _load_maps_played_for_match(match_id: Optional[int]) -> Optional[Any]:
    """Best-effort maps_played lookup for map-name fallback."""
    if match_id is None:
        return None
    try:
        return _maps_played_from_match_metadata(_load_match_metadata(match_id))
    except Exception as exc:
        logger.warning("Could not load maps_played for match_id=%s: %s", match_id, exc)
        return None


def _resolve_match_date(
    match_metadata: Dict[str, Any],
    logical_date: Optional[datetime],
) -> date:
    """Resolve a single match_date value for the entire DAG run."""
    if match_metadata:
        match_datetime = match_metadata.get("match_datetime")
        if match_datetime is not None:
            parsed_match_datetime = pd.to_datetime(match_datetime, errors="coerce")
            if isinstance(parsed_match_datetime, pd.Timestamp) and not pd.isna(parsed_match_datetime):
                return parsed_match_datetime.date()

        match_date_key = match_metadata.get("match_date_key")
        if match_date_key is not None:
            parsed_match_date = pd.to_datetime(
                str(match_date_key),
                format="%Y%m%d",
                errors="coerce",
            )
            if isinstance(parsed_match_date, pd.Timestamp) and not pd.isna(parsed_match_date):
                return parsed_match_date.date()

    if logical_date is not None:
        return logical_date.date()

    return datetime.utcnow().date()


def _load_player_lookup() -> Dict[str, int]:
    """Load player nickname lookup from PostgreSQL (current records only)."""
    global _PLAYER_LOOKUP_CACHE
    if _PLAYER_LOOKUP_CACHE is not None:
        return _PLAYER_LOOKUP_CACHE

    hook = get_postgres_hook()
    query = """
        SELECT
            hltv_player_id,
            nickname
        FROM hltv_metadata_bronze.dim_players
        WHERE is_retired = false
    """
    df = hook.get_pandas_df(query)
    if df.empty:
        logger.warning("No player metadata found in dim_players")
        _PLAYER_LOOKUP_CACHE = {}
        return _PLAYER_LOOKUP_CACHE

    df["nickname_normalized"] = df["nickname"].apply(_normalize_nickname)
    df = df[df["nickname_normalized"] != ""]
    duplicate_counts = df.groupby("nickname_normalized")["hltv_player_id"].nunique()
    unique_names = duplicate_counts[duplicate_counts == 1].index
    df = df[df["nickname_normalized"].isin(unique_names)].drop_duplicates(subset=["nickname_normalized"])
    _PLAYER_LOOKUP_CACHE = df.set_index("nickname_normalized")["hltv_player_id"].to_dict()
    return _PLAYER_LOOKUP_CACHE


def _apply_match_metadata(
    df: pd.DataFrame,
    match_metadata: Dict[str, Any],
    ingest_date: date,
    resolved_match_date: date,
) -> pd.DataFrame:
    """Attach match metadata columns and stamp a single match_date."""
    if not match_metadata:
        df["match_key"] = None
        df["match_date_key"] = None
        df["match_datetime"] = None
        df["event_key"] = None
        df["event_name"] = None
        df["team1_key"] = None
        df["team2_key"] = None
        df["team1_name"] = None
        df["team2_name"] = None
        df["team1_hltv_id"] = None
        df["team2_hltv_id"] = None
        df["match_date"] = resolved_match_date
        df["ingest_date"] = ingest_date
        return df

    match_datetime = match_metadata.get("match_datetime")
    if match_datetime is not None:
        # Bronze v2 compatibility: materialize timestamp with timezone semantics.
        match_datetime = pd.to_datetime(match_datetime, errors="coerce", utc=True)

    df["match_key"] = match_metadata.get("match_key")
    df["match_date_key"] = match_metadata.get("match_date_key")
    df["match_datetime"] = match_datetime
    df["match_date"] = resolved_match_date
    df["event_key"] = match_metadata.get("event_key")
    df["event_name"] = match_metadata.get("event_name")
    df["team1_key"] = match_metadata.get("team1_key")
    df["team2_key"] = match_metadata.get("team2_key")
    df["team1_name"] = match_metadata.get("team1_name")
    df["team2_name"] = match_metadata.get("team2_name")
    df["team1_hltv_id"] = match_metadata.get("team1_hltv_id")
    df["team2_hltv_id"] = match_metadata.get("team2_hltv_id")
    df["ingest_date"] = ingest_date
    return df


def _apply_player_metadata(
    df: pd.DataFrame,
    table_name: str,
    player_lookup: Dict[str, int],
) -> pd.DataFrame:
    """Attach player HLTV IDs based on nickname matching."""
    player_columns = PLAYER_COLUMNS_CONFIG.get(table_name, [])
    if not player_columns or not player_lookup:
        return df

    for column_name in player_columns:
        if column_name not in df.columns:
            continue
        base_name = column_name.replace("_name", "")
        hltv_id_col = f"{base_name}_hltv_id"
        normalized = df[column_name].apply(_normalize_nickname)
        df[hltv_id_col] = normalized.map(player_lookup)

    return df


def _env_flag(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() not in _IDENTITY_RESOLUTION_FALSE_VALUES


def _identity_resolution_enabled() -> bool:
    return _env_flag("CS2_IDENTITY_RESOLUTION_ENABLED", True)


def _identity_resolution_strict() -> bool:
    return _env_flag("CS2_IDENTITY_RESOLUTION_STRICT", False)


def _build_identity_repository() -> PostgresIdentityRepository:
    hook = _resolve_postgres_hook("_build_identity_repository")
    return PostgresIdentityRepository(hook.get_conn)


def _ensure_identity_schema(repository: PostgresIdentityRepository) -> None:
    global _IDENTITY_SCHEMA_ENSURED
    if _IDENTITY_SCHEMA_ENSURED:
        return
    repository.ensure_schema()
    _IDENTITY_SCHEMA_ENSURED = True


def _coerce_steam_id(value: Any) -> Optional[str]:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    text = str(value).strip()
    if not text or text.lower() in {"nan", "none", "<na>", "null"}:
        return None
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]
    if text == "0":
        return None
    return text


def _coerce_nonblank_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none", "<na>", "null"}:
        return None
    return text


def _append_distinct(values: List[str], value: Any) -> None:
    text = _coerce_nonblank_text(value)
    if text and text not in values:
        values.append(text)


def _coerce_round_num(value: Any) -> Optional[int]:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    try:
        return int(value)
    except (TypeError, ValueError):
        try:
            return int(float(str(value).strip()))
        except (TypeError, ValueError):
            return None


def _event_role_source_columns_present(
    frame: pd.DataFrame,
    required_columns: Sequence[str],
) -> bool:
    return all(column in frame.columns for column in required_columns)


def _build_observed_players_from_frames(
    frames_by_table: Dict[str, pd.DataFrame],
) -> List[ObservedPlayer]:
    grouped: Dict[str, Dict[str, List[str]]] = {}

    for source in EVENT_ROLE_IDENTITY_SOURCES:
        frame = frames_by_table.get(source.table_name)
        if frame is None or frame.empty:
            continue
        required_columns = (
            source.steam_id_column,
            source.player_name_column,
            source.clan_name_column,
            "round_num",
        )
        if not _event_role_source_columns_present(frame, required_columns):
            continue

        for row in frame[list(required_columns)].to_dict(orient="records"):
            round_num = _coerce_round_num(row.get("round_num"))
            if round_num is None or round_num <= DOMINANT_CLAN_MIN_ROUND_NUM:
                continue

            steam_id = _coerce_steam_id(row.get(source.steam_id_column))
            player_name = _coerce_nonblank_text(row.get(source.player_name_column))
            clan_name = _coerce_nonblank_text(row.get(source.clan_name_column))
            if steam_id is None or player_name is None or clan_name is None:
                continue

            bucket = grouped.setdefault(
                steam_id,
                {"aliases": [], "clan_evidence": [], "source_tables": []},
            )
            _append_distinct(bucket["aliases"], player_name)
            bucket["clan_evidence"].append(clan_name)
            _append_distinct(bucket["source_tables"], source.table_name)

    observed_players: List[ObservedPlayer] = []
    for steam_id, values in grouped.items():
        clan_evidence = dominant_clan_evidence(
            values["clan_evidence"],
            source_tables=values["source_tables"],
        )
        dominant_clan = (
            clan_evidence.get("selected_clan")
            if clan_evidence.get("accepted")
            else None
        )
        observed_players.append(
            ObservedPlayer(
                steam_id_64=steam_id,
                aliases=tuple(values["aliases"]),
                clan_names=(str(dominant_clan),) if dominant_clan else (),
                evidence={"dominant_clan": clan_evidence},
            )
        )
    return observed_players


def _build_observed_teams_from_players(
    observed_players: Sequence[ObservedPlayer],
) -> List[ObservedTeam]:
    aliases: List[str] = []
    for player in observed_players:
        for clan_name in player.clan_names:
            _append_distinct(aliases, clan_name)

    return [ObservedTeam(raw_name=alias) for alias in aliases]


def _player_resolution_map(
    result: Optional[IdentityResolutionResult],
) -> Dict[str, int]:
    if result is None:
        return {}
    return {
        str(resolution.steam_id_64): int(resolution.hltv_player_id)
        for resolution in result.player_resolutions
        if resolution.hltv_player_id is not None
    }


def _apply_identity_resolution_metadata(
    df: pd.DataFrame,
    table_name: str,
    player_resolution_map: Dict[str, int],
) -> pd.DataFrame:
    if not player_resolution_map:
        return df

    for steam_col, hltv_id_col in PLAYER_STEAM_ID_CONFIG.get(table_name, []):
        if steam_col not in df.columns:
            continue

        if hltv_id_col not in df.columns:
            df[hltv_id_col] = pd.Series(pd.NA, index=df.index, dtype="Int64")
        else:
            df[hltv_id_col] = pd.to_numeric(df[hltv_id_col], errors="coerce").astype("Int64")

        mapped_values = pd.Series(
            [
                player_resolution_map.get(_coerce_steam_id(value))
                for value in df[steam_col].tolist()
            ],
            index=df.index,
            dtype="Int64",
        )
        resolved_mask = mapped_values.notna()
        if resolved_mask.any():
            df.loc[resolved_mask, hltv_id_col] = mapped_values.loc[resolved_mask]

    return df


def _run_identity_resolution_for_map(
    *,
    match_id: int,
    map_partition: Optional[int],
    frames_by_table: Dict[str, pd.DataFrame],
    strict: bool,
    map_name: Optional[str] = None,
) -> Optional[IdentityResolutionResult]:
    if not _identity_resolution_enabled():
        logger.info("Identity resolution disabled by CS2_IDENTITY_RESOLUTION_ENABLED")
        return None

    observed_players = _build_observed_players_from_frames(frames_by_table)
    observed_teams = _build_observed_teams_from_players(observed_players)
    if not observed_players and not observed_teams:
        logger.warning(
            "Skipping identity resolution for match_id=%s map_partition=%s: no observed identities",
            match_id,
            map_partition,
        )
        return None

    try:
        repository = _build_identity_repository()
        _ensure_identity_schema(repository)
        identity_context = repository.load_match_context(
            match_id, map_partition, map_name
        )
        if (
            not identity_context.expected_players
            and not identity_context.expected_teams
            and not identity_context.known_steam_mappings
        ):
            logger.warning(
                "Identity resolution match context is empty for match_id=%s map_partition=%s; "
                "continuing so manual overrides and audit evidence can still be persisted",
                match_id,
                map_partition,
            )

        result = repository.run_and_persist(
            identity_context,
            observed_players,
            observed_teams,
            source_layer=IDENTITY_RESOLUTION_SOURCE_LAYER,
            resolver_version=IDENTITY_RESOLUTION_RESOLVER_VERSION,
        )
        logger.info(
            "Identity resolution completed for match_id=%s map_partition=%s: %s",
            match_id,
            map_partition,
            dict(result.summary_counts),
        )
        return result
    except Exception as exc:
        if strict:
            raise IdentityResolutionIntegrationError(
                f"Identity resolution failed for match_id={match_id} map_partition={map_partition}: {exc}"
            ) from exc
        logger.warning(
            "Identity resolution failed for match_id=%s map_partition=%s; falling back to legacy nickname lookup: %s",
            match_id,
            map_partition,
            exc,
            exc_info=True,
        )
        return None


def _normalize_inventory_columns(df: pd.DataFrame, table_name: str) -> pd.DataFrame:
    """Normalize inventory_snapshot columns to map<string,int64> compatible dicts."""
    inventory_columns = [col for col in df.columns if 'inventory_snapshot' in col]
    if not inventory_columns:
        return df

    def normalize_inventory(val):
        if val is None or (isinstance(val, float) and pd.isna(val)):
            return {}
        def _merge_kv(target: Dict[str, int], key: Any, value: Any) -> None:
            key_str = str(key)
            try:
                count = int(value)
                if count > 0:
                    target[key_str] = count
            except (ValueError, TypeError):
                return

        def _normalize_object(obj: Any) -> Dict[str, int]:
            normalized: Dict[str, int] = {}
            if isinstance(obj, dict):
                if "item_id" in obj and "count" in obj:
                    _merge_kv(normalized, obj.get("item_id"), obj.get("count"))
                    return normalized
                if "itemId" in obj and "count" in obj:
                    _merge_kv(normalized, obj.get("itemId"), obj.get("count"))
                    return normalized
                for k, v in obj.items():
                    _merge_kv(normalized, k, v)
                return normalized
            if isinstance(obj, (list, tuple)):
                for entry in obj:
                    if isinstance(entry, dict):
                        for k, v in _normalize_object(entry).items():
                            normalized[k] = v
                    elif isinstance(entry, (list, tuple)) and len(entry) == 2:
                        _merge_kv(normalized, entry[0], entry[1])
                return normalized
            return normalized

        if isinstance(val, (dict, list, tuple)):
            return _normalize_object(val)
        if isinstance(val, (bytes, bytearray)):
            try:
                val = val.decode("utf-8")
            except Exception:
                return {}
        if isinstance(val, str) and val.strip():
            try:
                import json
                parsed = json.loads(val)
                return _normalize_object(parsed)
            except (json.JSONDecodeError, TypeError, ValueError):
                pass
        return {}

    for inv_col in inventory_columns:
        df[inv_col] = df[inv_col].apply(normalize_inventory)
        df[inv_col] = df[inv_col].astype('object')
        logger.info("Normalized %s column for %s", inv_col, table_name)

    return df


PLAYER_STATE_INVENTORY_TABLES = {"player_states", "player_event_states"}


def _player_states_inventory_struct_type():
    """Return Arrow type for bronze player-state `inventory` contract."""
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


def _normalize_player_states_inventory(
    df: pd.DataFrame,
    *,
    table_name: str = "player_states",
    strict: bool = True,
) -> pd.DataFrame:
    """Normalize player-state `inventory` to strict struct-compatible Python objects."""
    if "inventory" not in df.columns:
        df["inventory"] = None
        return df

    def _coerce_bool(value: Any) -> bool:
        if value is None:
            return False
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            if isinstance(value, float) and pd.isna(value):
                return False
            return bool(int(value))
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in {"true", "t", "1", "yes", "y"}:
                return True
            if lowered in {"false", "f", "0", "no", "n", ""}:
                return False
        raise ValueError(f"invalid boolean value: {value!r}")

    def _normalize_weapon(entry: Any) -> Dict[str, Any]:
        import json

        if isinstance(entry, (bytes, bytearray)):
            try:
                entry = entry.decode("utf-8")
            except Exception as exc:
                raise ValueError(f"cannot decode weapon payload: {entry!r}") from exc

        if isinstance(entry, str):
            stripped = entry.strip()
            if not stripped:
                return {
                    "ammo_in_clip": 0,
                    "ammo_reserve": 0,
                    "name": "",
                    "type": "",
                }
            try:
                entry = json.loads(stripped)
            except (TypeError, ValueError, json.JSONDecodeError) as exc:
                raise ValueError(f"invalid weapon JSON payload: {entry!r}") from exc

        if not isinstance(entry, dict):
            raise ValueError(f"weapon entry must be object, got {type(entry).__name__}")

        try:
            ammo_in_clip = int(entry.get("ammo_in_clip", 0) or 0)
            ammo_reserve = int(entry.get("ammo_reserve", 0) or 0)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"weapon ammo fields must be integers: {entry!r}") from exc

        return {
            "ammo_in_clip": ammo_in_clip,
            "ammo_reserve": ammo_reserve,
            "name": str(entry.get("name", "") or ""),
            "type": str(entry.get("type", "") or ""),
        }

    def _normalize_inventory(value: Any) -> Dict[str, Any]:
        import json

        if value is None or (isinstance(value, float) and pd.isna(value)):
            return {"has_defuse": False, "weapons": []}

        if isinstance(value, (bytes, bytearray)):
            try:
                value = value.decode("utf-8")
            except Exception as exc:
                raise ValueError("cannot decode inventory bytes payload") from exc

        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                return {"has_defuse": False, "weapons": []}
            try:
                value = json.loads(stripped)
            except (TypeError, ValueError, json.JSONDecodeError) as exc:
                raise ValueError(f"invalid inventory JSON payload: {value!r}") from exc

        if isinstance(value, list):
            return {
                "has_defuse": False,
                "weapons": [_normalize_weapon(item) for item in value if item is not None],
            }

        if not isinstance(value, dict):
            raise ValueError(f"inventory must be object/list, got {type(value).__name__}")

        weapons_raw = value.get("weapons", [])
        if weapons_raw is None:
            weapons_raw = []
        if not isinstance(weapons_raw, list):
            raise ValueError("inventory.weapons must be a list")

        return {
            "has_defuse": _coerce_bool(value.get("has_defuse", value.get("hasDefuse", False))),
            "weapons": [_normalize_weapon(item) for item in weapons_raw if item is not None],
        }

    normalized_values: List[Dict[str, Any]] = []
    for row_index, raw_value in enumerate(df["inventory"].tolist()):
        try:
            normalized_values.append(_normalize_inventory(raw_value))
        except ValueError as exc:
            if strict:
                raise ValueError(
                    f"schema contract violation: {table_name}.inventory parse failed "
                    f"at row {row_index}: {exc}"
                ) from exc
            normalized_values.append({"has_defuse": False, "weapons": []})

    df["inventory"] = normalized_values
    df["inventory"] = df["inventory"].astype("object")
    logger.info("Normalized inventory column for %s", table_name)
    return df


def _is_steam_id_column(column_name: str) -> bool:
    normalized = str(column_name or "").strip().lower()
    return normalized == "steam_id_64" or normalized.endswith("_steam_id")


def _restore_steam_id_columns_from_parquet(
    df: pd.DataFrame,
    parquet_path: "Path",
) -> pd.DataFrame:
    """Restore SteamID columns from source parquet before pandas rewrites them."""
    steam_cols = [col for col in df.columns if _is_steam_id_column(col)]
    if not steam_cols:
        return df

    import pyarrow.parquet as pq

    table = pq.read_table(
        parquet_path,
        columns=steam_cols,
        memory_map=False,
    )
    if table.num_rows != len(df):
        raise ValueError(
            f"SteamID restore row-count mismatch for {parquet_path}: parquet={table.num_rows} df={len(df)}"
        )

    for col_name in steam_cols:
        if col_name not in table.column_names:
            continue
        df[col_name] = pd.array(table.column(col_name).to_pylist(), dtype="Int64")

    return df


def _build_arrow_table_with_inventory_types(
    df: pd.DataFrame,
    table_name: str,
):
    """Create a PyArrow table with explicit MAP types for inventory_snapshot columns."""
    import pyarrow as pa

    int32_columns = {
        "match_date_key",
        "player_hltv_id",
        "team1_hltv_id",
        "team2_hltv_id",
    }
    int64_columns_by_table = {
        "bomb_events": {"bomb_plant_tick", "start_tick", "end_tick"},
    }

    def _get_arrow_schema_with_inventory_types(input_df: pd.DataFrame) -> pa.Schema:
        temp_table = pa.Table.from_pandas(input_df, preserve_index=False)
        fields = []
        for field in temp_table.schema:
            field_name = field.name
            if 'inventory_snapshot' in field_name:
                map_type = pa.map_(pa.string(), pa.int64())
                fields.append(pa.field(field_name, map_type))
            elif _is_steam_id_column(field_name):
                fields.append(pa.field(field_name, pa.int64()))
            elif table_name in PLAYER_STATE_INVENTORY_TABLES and field_name == "inventory":
                fields.append(pa.field(field_name, _player_states_inventory_struct_type()))
            elif field_name in int32_columns:
                fields.append(pa.field(field_name, pa.int32()))
            elif field_name == "match_datetime":
                fields.append(pa.field(field_name, pa.timestamp("us", tz="UTC")))
            elif field_name in int64_columns_by_table.get(table_name, set()):
                fields.append(pa.field(field_name, pa.int64()))
            else:
                fields.append(field)
        return pa.schema(fields)

    try:
        explicit_schema = _get_arrow_schema_with_inventory_types(df)
        arrow_table = pa.Table.from_pandas(
            df,
            schema=explicit_schema,
            preserve_index=False
        )
        logger.info("Created Arrow table with explicit schema for %s", table_name)
        return arrow_table, df
    except (pa.ArrowInvalid, pa.ArrowTypeError) as e:
        logger.warning(
            "Arrow conversion with explicit schema failed for %s: %s",
            table_name,
            e,
        )
        logger.info("Attempting fallback type coercion...")

        for col_name in df.columns:
            if (
                df[col_name].dtype == 'object'
                and 'inventory_snapshot' not in col_name
                and not (table_name in PLAYER_STATE_INVENTORY_TABLES and col_name == "inventory")
            ):
                df[col_name] = df[col_name].astype('str')

        try:
            explicit_schema = _get_arrow_schema_with_inventory_types(df)
            arrow_table = pa.Table.from_pandas(
                df,
                schema=explicit_schema,
                preserve_index=False
            )
            return arrow_table, df
        except Exception as e2:
            logger.error("Failed to convert %s even with fallback: %s", table_name, e2)
            inv_cols = [col for col in df.columns if 'inventory_snapshot' in col]
            if inv_cols:
                logger.warning("Dropping problematic inventory_snapshot columns: %s", inv_cols)
                df = df.drop(columns=inv_cols)
                arrow_table = pa.Table.from_pandas(df, preserve_index=False)
                return arrow_table, df
            raise


def _is_coach_value(series: pd.Series) -> pd.Series:
    """Return boolean mask where values start with coach prefix (case-insensitive)."""
    return (
        series.fillna("")
        .astype(str)
        .str.strip()
        .str.lower()
        .str.startswith(_COACH_PREFIXES)
    )


def _read_parquet_safe(parquet_path: "Path") -> pd.DataFrame:
    """Read parquet with a pyarrow fallback and clearer error context."""
    try:
        return pd.read_parquet(parquet_path, engine="pyarrow")
    except Exception as exc:
        logger.warning(
            "read_parquet failed for %s (%s). Trying pyarrow fallback.",
            parquet_path,
            type(exc).__name__,
        )
        try:
            import pyarrow.parquet as pq

            table = pq.read_table(
                parquet_path,
                use_legacy_dataset=True,
                memory_map=False,
            )
            return table.to_pandas()
        except Exception as exc2:
            file_size = None
            try:
                file_size = parquet_path.stat().st_size
            except Exception:
                pass
            logger.error(
                "Failed to read parquet %s (size=%s bytes): %s",
                parquet_path,
                file_size,
                exc2,
            )
            raise


def _log_player_count_anomaly(
    *,
    match_id: int,
    match_key: Optional[int],
    dem_file_key: Optional[str],
    distinct_players: List[str],
    explicit_map_partition: Optional[int] = None,
) -> None:
    """Persist player count anomalies when a cleaned map contains >10 unique players."""
    distinct_count = len(distinct_players)
    if distinct_count <= 10:
        return

    try:
        hook = get_postgres_hook()
        insert_query = """
            INSERT INTO hltv_metadata_bronze.match_player_count_anomalies (
                hltv_match_id,
                match_key,
                dem_file_s3_key,
                map_partition,
                map_name,
                source_table,
                distinct_player_count,
                player_nicknames
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """
        map_partition = None
        map_name = None
        if dem_file_key:
            # HLTV's map list names the map only for a given partition; without one the file name alone does.
            map_info = _extract_map_info_from_filename(
                dem_file_key,
                maps_played=(
                    None if explicit_map_partition is None else _load_maps_played_for_match(match_id)
                ),
                explicit_map_partition=explicit_map_partition,
            )
            map_partition = map_info.get("map_partition")
            map_name = map_info.get("map_name")
        hook.run(
            insert_query,
            parameters=(
                match_id,
                match_key,
                dem_file_key,
                map_partition,
                map_name,
                "player_states",
                distinct_count,
                distinct_players,
            ),
        )
        logger.warning(
            "Logged player count anomaly: match_id=%s distinct_players=%s",
            match_id,
            distinct_count,
        )
    except Exception as exc:
        logger.error(
            "Failed to log player count anomaly for match_id=%s: %s",
            match_id,
            exc,
        )

def _extract_map_info_from_filename(
    dem_file_s3_key: str,
    maps_played: Optional[Any] = None,
    explicit_map_partition: Optional[int] = None,
) -> Dict[str, Any]:
    """Extract map information from .dem filename.

    Expected format: {match_id}-{team1}-vs-{team2}-m{map_num}-{map_name}.dem
    Example: 2388080-arcred-vs-fire-flux-m1-dust2.dem
    Handles cases with additional info: 2388080-arcred-vs-fire-flux-m1-dust2_102900.dem

    Args:
        dem_file_s3_key: Filename of .dem file
        maps_played: HLTV's map list, for a name without a readable map
        explicit_map_partition: partition given in the run conf; replaces the file name's map number

    Returns:
        Dict with map_name and map_partition
    """
    resolved = resolve_demo_map_info(
        dem_file_s3_key,
        maps_played=maps_played,
        explicit_map_partition=explicit_map_partition,
    )
    if resolved.source == "hltv_maps_played":
        logger.warning(
            "Resolved demo map_name via HLTV maps_played fallback: file=%s extracted_token=%s "
            "map_partition=%s fallback_token=%s map_name=%s",
            dem_file_s3_key,
            resolved.extracted_token,
            resolved.map_partition,
            resolved.fallback_token,
            resolved.map_name,
        )
    elif resolved.source == "unresolved":
        logger.warning(
            "Could not resolve demo map_name: file=%s extracted_token=%s map_partition=%s reason=%s",
            dem_file_s3_key,
            resolved.extracted_token,
            resolved.map_partition,
            resolved.reason,
        )

    return {
        "map_name": resolved.map_name,
        "map_partition": resolved.map_partition,
        "map_name_source": resolved.source,
        "map_name_extracted_token": resolved.extracted_token,
        "map_name_fallback_token": resolved.fallback_token,
        "map_name_resolution_reason": resolved.reason,
    }


@task
def check_s3_already_processed(**context) -> int:
    """Check PostgreSQL fact_demo_processing_ops to see if demo is already processed.

    Queries PostgreSQL metadata database to prevent duplicate processing.

    Args:
        **context: Airflow context

    Returns:
        match_id (int)

    Raises:
        AirflowSkipException: If demo is already successfully processed
    """
    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run else {}
    if not isinstance(conf, dict):
        conf = {}
    reprocess = conf.get("reprocess") if isinstance(conf, dict) else {}
    force_reprocess = bool(conf.get("force_reprocess")) or (
        isinstance(reprocess, dict)
        and bool(reprocess.get("enabled"))
        and str(reprocess.get("mode") or "").strip().lower()
        in {"missing_delta_outputs", "backfill_missing_delta_outputs"}
    )
    match_id = conf.get("match_id")
    s3_key = str(conf.get("s3_key") or "").strip()
    demo_local_path = str(conf.get("demo_local_path") or "").strip()
    ti = context.get("ti") or context.get("task_instance")

    if not demo_local_path and not s3_key:
        raise ValueError("Either demo_local_path or s3_key is required in dag_run.conf for demo processing")

    if not match_id:
        from tasks.demo_processing_tasks import extract_match_id_from_filename
        source_key = s3_key or demo_local_path
        match_id = extract_match_id_from_filename(source_key)

    if not match_id:
        raise ValueError(
            f"Unable to determine match_id from trigger payload: s3_key={s3_key!r} "
            f"demo_local_path={demo_local_path!r}"
        )

    # Extract filename from s3_key when available, otherwise from the local path.
    from tasks.demo_processing_tasks import get_dem_file_key_from_s3_path
    dem_file_key = (
        get_dem_file_key_from_s3_path(s3_key)
        if s3_key
        else os.path.basename(demo_local_path)
    )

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

    if existing_records and not force_reprocess:
        record = existing_records[0]
        raise AirflowSkipException(
            f"Demo file {dem_file_key} (match {match_id}) already parsed successfully "
            f"at {record[2]}. Skipping downstream tasks."
        )
    if existing_records and force_reprocess:
        logger.warning(
            "Force reprocess requested; proceeding despite existing successful parser row for %s (match %s)",
            dem_file_key,
            match_id,
        )

    # Not processed yet - push dem_file_key to XCom for downstream tasks
    if ti:
        if s3_key:
            ti.xcom_push(key="s3_key", value=s3_key)
        ti.xcom_push(key="dem_file_key", value=dem_file_key)
    if demo_local_path:
        if "\\" in demo_local_path or (
            len(demo_local_path) >= 3
            and demo_local_path[1] == ":"
            and demo_local_path[0].isalpha()
        ):
            raise ValueError(
                "demo_local_path must be a Linux container path, not a Windows path"
            )
        if ti:
            ti.xcom_push(key="demo_local_path", value=demo_local_path)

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

    logger.error(
        "No match_key found for hltv_match_id=%s. match_key is required by schema.",
        match_id,
    )
    raise ValueError(f"match_key not found for hltv_match_id={match_id}")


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


@task
def enrich_parquet_with_postgres(
    conversion_result,
    match_id: Optional[int] = None,
    **context
) -> Dict[str, Any]:
    """Enrich local parquet files with PostgreSQL metadata."""
    from pathlib import Path

    if hasattr(conversion_result, 'result'):
        actual_conversion_result = conversion_result.result
    else:
        actual_conversion_result = conversion_result

    local_parquet_dir = Path(actual_conversion_result.get("local_parquet_dir", ""))
    parquet_files = actual_conversion_result.get("parquet_files", [])

    if not parquet_files:
        logger.warning("No Parquet files to enrich")
        return actual_conversion_result

    ti = context.get("ti") or context.get("task_instance")
    if match_id is None:
        match_id = actual_conversion_result.get("match_id")
    if match_id is None and ti:
        match_id = ti.xcom_pull(task_ids="check_s3_already_processed")
    if match_id is None:
        raise ValueError("match_id not provided and not available in XCom")
    dem_file_key = str(actual_conversion_result.get("dem_file_key") or "").strip()
    if not dem_file_key and ti:
        dem_file_key = str(
            ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed") or ""
        ).strip()
    match_metadata = _load_match_metadata(match_id)
    map_name = (
        _extract_map_info_from_filename(
            dem_file_key,
            maps_played=_maps_played_from_match_metadata(match_metadata),
        ).get("map_name")
        if dem_file_key
        else None
    ) or "unknown"
    player_lookup = _load_player_lookup()

    logical_date = context.get("logical_date")
    if logical_date is None:
        logical_date = datetime.utcnow()
    ingest_date = logical_date.date()
    resolved_match_date = _resolve_match_date(match_metadata, logical_date)

    enriched_dir = local_parquet_dir / "enriched"
    enriched_dir.mkdir(parents=True, exist_ok=True)

    enriched_files: List[str] = []

    for parquet_file_path in parquet_files:
        local_file = Path(parquet_file_path)
        table_name = local_file.stem

        if not local_file.exists():
            logger.error("Local file not found for enrichment: %s", local_file)
            continue

        df = _read_parquet_safe(local_file)
        df = _restore_steam_id_columns_from_parquet(df, local_file)
        df = _apply_match_metadata(df, match_metadata, ingest_date, resolved_match_date)
        df = _apply_player_metadata(df, table_name, player_lookup)
        df["map_name"] = str(map_name)

        if table_name == "player_states" and match_metadata:
            try:
                log_match_nickname_mismatches(match_id, match_metadata, df)
            except Exception as exc:
                logger.warning("Nickname audit failed for match_id=%s: %s", match_id, exc)

        if table_name in PLAYER_STATE_INVENTORY_TABLES:
            df = _normalize_player_states_inventory(df, table_name=table_name, strict=True)

        if 'match_date' in df.columns:
            df['match_date'] = pd.to_datetime(df['match_date'], errors='coerce').dt.date
        if 'ingest_date' in df.columns:
            df['ingest_date'] = pd.to_datetime(df['ingest_date'], errors='coerce').dt.date

        df = _normalize_inventory_columns(df, table_name)
        arrow_table, df = _build_arrow_table_with_inventory_types(df, table_name)

        output_path = enriched_dir / local_file.name
        import pyarrow.parquet as pq
        pq.write_table(arrow_table, output_path)
        enriched_files.append(str(output_path))

    return {
        **actual_conversion_result,
        "local_parquet_dir": str(enriched_dir),
        "parquet_files": enriched_files,
        "resolved_match_date": resolved_match_date.isoformat(),
        "inventory_schema_normalized": True,
    }


@task(multiple_outputs=False)
def enrich_and_clean_parquet_with_postgres(
    conversion_result,
    match_id: Optional[int] = None,
    match_key: Optional[int] = None,
    **context
) -> Dict[str, Any]:
    """Single-pass transform: enrich parquet files and remove coach records."""
    from pathlib import Path
    import pyarrow.parquet as pq

    if hasattr(conversion_result, "result"):
        actual_conversion_result = conversion_result.result
    else:
        actual_conversion_result = conversion_result

    ti = context.get("ti") or context.get("task_instance")
    if match_id is None:
        match_id = actual_conversion_result.get("match_id")
    if match_id is None and ti:
        match_id = ti.xcom_pull(task_ids="check_s3_already_processed")
    if match_id is None:
        raise ValueError("match_id not provided and not available in XCom")

    dem_file_key = str(actual_conversion_result.get("dem_file_key") or "").strip()
    if match_key is None:
        match_key = actual_conversion_result.get("match_key")
    if match_key is None and ti:
        match_key = ti.xcom_pull(task_ids="lookup_match_key")
    if not dem_file_key and ti:
        dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed")

    map_partition_raw = actual_conversion_result.get("map_partition")
    if map_partition_raw in (None, ""):
        map_partition = 0
    else:
        map_partition = int(map_partition_raw)
    if map_partition == 0 and dem_file_key:
        map_partition = _extract_map_partition(_clean_dem_file_key(dem_file_key))

    local_parquet_dir_value = str(
        actual_conversion_result.get("local_parquet_dir")
        or actual_conversion_result.get("local_parquet_path")
        or ""
    ).strip()
    local_parquet_dir = Path(local_parquet_dir_value) if local_parquet_dir_value else Path("")
    parquet_files = actual_conversion_result.get("parquet_files", [])
    if not parquet_files and local_parquet_dir_value and local_parquet_dir.exists():
        parquet_files = [str(path) for path in sorted(local_parquet_dir.glob("*.parquet"))]

    def _result_contract(
        *,
        success: bool,
        parquet_dir: str,
        files: List[str],
        resolved_match_date: Optional[str],
        error_message: Optional[str],
        inventory_schema_normalized: bool = False,
    ) -> Dict[str, Any]:
        return {
            **actual_conversion_result,
            "success": success,
            "match_id": int(match_id),
            "dem_file_key": dem_file_key,
            "map_partition": map_partition if map_partition != 0 else None,
            "local_parquet_dir": parquet_dir,
            "parquet_files": files,
            "resolved_match_date": resolved_match_date,
            "inventory_schema_normalized": bool(inventory_schema_normalized),
            "error_message": error_message,
        }

    if not bool(actual_conversion_result.get("success", True)):
        error_message = str(
            actual_conversion_result.get("error_message")
            or actual_conversion_result.get("error")
            or "Parser stage failed for this map"
        ).strip()
        logger.warning(
            "Skipping enrich/clean for failed map dem_file_key=%s: %s",
            dem_file_key,
            error_message,
        )
        return _result_contract(
            success=False,
            parquet_dir=local_parquet_dir_value,
            files=[],
            resolved_match_date=None,
            error_message=error_message,
            inventory_schema_normalized=False,
        )

    if not parquet_files:
        logger.warning(
            "No Parquet files to enrich and clean for dem_file_key=%s",
            dem_file_key,
        )
        return _result_contract(
            success=False,
            parquet_dir=local_parquet_dir_value,
            files=[],
            resolved_match_date=None,
            error_message="No parquet files to enrich",
            inventory_schema_normalized=False,
        )

    match_metadata = _load_match_metadata(match_id)
    logical_date = context.get("logical_date")
    if logical_date is None:
        logical_date = datetime.utcnow()
    ingest_date = logical_date.date()
    resolved_match_date = _resolve_match_date(match_metadata, logical_date)
    explicit_map_partition = actual_conversion_result.get("explicit_map_partition")
    map_name = (
        _extract_map_info_from_filename(
            dem_file_key,
            maps_played=_maps_played_from_match_metadata(match_metadata),
            explicit_map_partition=explicit_map_partition,
        ).get("map_name")
        if dem_file_key
        else None
    ) or "unknown"

    processed_dir = local_parquet_dir / "enriched_cleaned"
    processed_dir.mkdir(parents=True, exist_ok=True)

    processed_files: List[str] = []
    removal_stats: Dict[str, int] = {}
    cleaned_player_states_df: Optional[pd.DataFrame] = None

    try:
        frames_by_table: Dict[str, pd.DataFrame] = {}
        parquet_file_order = []
        for parquet_file_path in parquet_files:
            local_file = Path(parquet_file_path)
            table_name = local_file.stem

            if not local_file.exists():
                logger.error("Local file not found for enrich/clean: %s", local_file)
                continue

            df = _read_parquet_safe(local_file)
            df = _restore_steam_id_columns_from_parquet(df, local_file)
            df = _apply_match_metadata(df, match_metadata, ingest_date, resolved_match_date)
            # Stamp partition predicates upstream so upload can stream parquet without table materialization.
            df["match_id"] = int(match_id)
            df["map_partition"] = int(map_partition)
            # Stamp map_name for bronze schema compatibility across all event tables.
            df["map_name"] = str(map_name)
            frames_by_table[table_name] = df
            parquet_file_order.append((local_file, table_name))

        strict_identity = _identity_resolution_strict()
        identity_result = _run_identity_resolution_for_map(
            match_id=int(match_id),
            map_partition=int(map_partition) if map_partition else None,
            frames_by_table=frames_by_table,
            strict=strict_identity,
            map_name=None if map_name == "unknown" else map_name,
        )
        player_resolution_map = _player_resolution_map(identity_result)
        player_lookup: Optional[Dict[str, int]] = None

        for local_file, table_name in parquet_file_order:
            df = frames_by_table[table_name]
            if identity_result is not None:
                df = _apply_identity_resolution_metadata(df, table_name, player_resolution_map)
            else:
                if player_lookup is None:
                    player_lookup = _load_player_lookup()
                df = _apply_player_metadata(df, table_name, player_lookup)

            if table_name == "player_states" and match_metadata:
                try:
                    log_match_nickname_mismatches(match_id, match_metadata, df)
                except Exception as exc:
                    logger.warning("Nickname audit failed for match_id=%s: %s", match_id, exc)

            player_columns = [c for c in PLAYER_COLUMNS_CONFIG.get(table_name, []) if c in df.columns]
            if table_name in _COACH_EXCLUDED_TABLES or not player_columns:
                removal_stats[table_name] = 0
            else:
                mask = pd.Series(False, index=df.index)
                for col_name in player_columns:
                    mask = mask | _is_coach_value(df[col_name])

                removed = int(mask.sum())
                removal_stats[table_name] = removed
                if removed:
                    logger.info("Removing %s coach rows from %s", removed, table_name)
                    df = df[~mask].copy()

            if "match_date" in df.columns:
                df["match_date"] = pd.to_datetime(df["match_date"], errors="coerce").dt.date
            if "ingest_date" in df.columns:
                df["ingest_date"] = pd.to_datetime(df["ingest_date"], errors="coerce").dt.date

            if table_name in PLAYER_STATE_INVENTORY_TABLES:
                df = _normalize_player_states_inventory(df, table_name=table_name, strict=True)
                cleaned_player_states_df = df.copy()

            df = _normalize_inventory_columns(df, table_name)
            arrow_table, df = _build_arrow_table_with_inventory_types(df, table_name)

            output_path = processed_dir / local_file.name
            pq.write_table(arrow_table, output_path)
            processed_files.append(str(output_path))
    except Exception as exc:
        if isinstance(exc, IdentityResolutionIntegrationError):
            raise
        logger.error("Enrich/clean parquet failed for match_id=%s dem_file_key=%s: %s", match_id, dem_file_key, exc)
        for output_file in processed_files:
            try:
                Path(output_file).unlink()
            except Exception:
                pass
        return _result_contract(
            success=False,
            parquet_dir=str(processed_dir),
            files=[],
            resolved_match_date=resolved_match_date.isoformat(),
            error_message=str(exc),
            inventory_schema_normalized=False,
        )

    if cleaned_player_states_df is not None:
        player_col = PLAYER_COLUMNS_CONFIG.get("player_states", ["player_name"])[0]
        if player_col in cleaned_player_states_df.columns:
            distinct_players = (
                cleaned_player_states_df[player_col]
                .fillna("")
                .astype(str)
                .str.strip()
            )
            distinct_players = distinct_players[distinct_players != ""].unique().tolist()
            _log_player_count_anomaly(
                match_id=match_id,
                match_key=match_key,
                dem_file_key=dem_file_key,
                distinct_players=distinct_players,
                explicit_map_partition=explicit_map_partition,
            )

    logger.info("Coach cleanup summary: %s", removal_stats)

    return {
        **_result_contract(
            success=True,
            parquet_dir=str(processed_dir),
            files=processed_files,
            resolved_match_date=resolved_match_date.isoformat(),
            error_message=None,
            inventory_schema_normalized=True,
        ),
    }


@task
def remove_coach_records_and_log_anomalies(
    conversion_result,
    match_id: Optional[int] = None,
    **context
) -> Dict[str, Any]:
    """Remove coach-prefixed player records and log matches with >10 players after cleanup."""
    from pathlib import Path
    import pyarrow.parquet as pq

    if hasattr(conversion_result, 'result'):
        actual_conversion_result = conversion_result.result
    else:
        actual_conversion_result = conversion_result

    local_parquet_dir = Path(actual_conversion_result.get("local_parquet_dir", ""))
    parquet_files = actual_conversion_result.get("parquet_files", [])

    if not parquet_files:
        logger.warning("No Parquet files to clean for coach records")
        return actual_conversion_result

    ti = context.get("ti") or context.get("task_instance")
    if match_id is None:
        match_id = actual_conversion_result.get("match_id")
    if match_id is None and ti:
        match_id = ti.xcom_pull(task_ids="check_s3_already_processed")
    if match_id is None:
        raise ValueError("match_id not provided and not available in XCom")

    match_key = None
    dem_file_key = None
    if ti:
        match_key = ti.xcom_pull(task_ids="lookup_match_key")
        dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed")

    cleaned_dir = local_parquet_dir / "coach_cleaned"
    cleaned_dir.mkdir(parents=True, exist_ok=True)

    cleaned_files: List[str] = []
    removal_stats: Dict[str, int] = {}

    for parquet_file_path in parquet_files:
        local_file = Path(parquet_file_path)
        table_name = local_file.stem

        if not local_file.exists():
            logger.error("Local file not found for coach cleanup: %s", local_file)
            continue

        output_path = cleaned_dir / local_file.name

        if table_name not in PLAYER_COLUMNS_CONFIG or table_name in _COACH_EXCLUDED_TABLES:
            try:
                output_path.write_bytes(local_file.read_bytes())
                cleaned_files.append(str(output_path))
            except Exception as exc:
                logger.error("Failed to copy %s: %s", local_file, exc)
            continue

        df = _read_parquet_safe(local_file)
        df = _restore_steam_id_columns_from_parquet(df, local_file)
        player_columns = [c for c in PLAYER_COLUMNS_CONFIG.get(table_name, []) if c in df.columns]
        if not player_columns:
            output_path.write_bytes(local_file.read_bytes())
            cleaned_files.append(str(output_path))
            continue

        mask = pd.Series(False, index=df.index)
        for col_name in player_columns:
            mask = mask | _is_coach_value(df[col_name])

        removed = int(mask.sum())
        if removed:
            logger.info("Removing %s coach rows from %s", removed, table_name)
        removal_stats[table_name] = removed
        df = df[~mask].copy()

        df = _normalize_inventory_columns(df, table_name)
        arrow_table, df = _build_arrow_table_with_inventory_types(df, table_name)
        pq.write_table(arrow_table, output_path)
        cleaned_files.append(str(output_path))

    # Log matches with >10 distinct players after cleanup (player_states only)
    player_states_path = cleaned_dir / "player_states.parquet"
    if player_states_path.exists():
        df_players = _read_parquet_safe(player_states_path)
        player_col = PLAYER_COLUMNS_CONFIG.get("player_states", ["player_name"])[0]
        if player_col in df_players.columns:
            distinct_players = (
                df_players[player_col]
                .fillna("")
                .astype(str)
                .str.strip()
            )
            distinct_players = distinct_players[distinct_players != ""].unique().tolist()
            _log_player_count_anomaly(
                match_id=match_id,
                match_key=match_key,
                dem_file_key=dem_file_key,
                distinct_players=distinct_players,
            )

    logger.info("Coach cleanup summary: %s", removal_stats)

    return {
        **actual_conversion_result,
        "local_parquet_dir": str(cleaned_dir),
        "parquet_files": cleaned_files,
        "inventory_schema_normalized": True,
    }


@task
def load_parquet_to_delta(
    conversion_result,
    match_id: Optional[int] = None,
    **context
) -> Dict[str, int]:
    """Load Parquet files as Delta tables to AWS S3 with three-level partitioning.

    Writes Delta tables to AWS S3 using delta-rs library with the following structure:
    s3://example-legacy-lake-bucket/bronze/{table_name}/ (partitioned by match_date, match_id, map_partition)

    Delta Lake provides:
    - ACID transactions (no partial writes)
    - Time travel (query historical versions)
    - Schema evolution (add columns later)
    - Efficient upserts and deletes
    - Compatible with Databricks, Spark, and other Delta readers

    Uses Airflow AWS connection for authentication and reads configuration
    from Airflow variables for S3 base URL and bronze layer path.

    Args:
        conversion_result: Output from convert_json_to_parquet task
        match_id: HLTV match ID

    Returns:
        Dict with row counts per table
    """
    from pathlib import Path

    # Handle Airflow 3.x XCom objects
    if hasattr(conversion_result, 'result'):
        # Airflow 3.x PlainXComArg object
        actual_conversion_result = conversion_result.result
    else:
        # Direct dictionary (for testing or older versions)
        actual_conversion_result = conversion_result

    local_parquet_dir = Path(actual_conversion_result.get("local_parquet_dir", ""))
    parquet_files = actual_conversion_result.get("parquet_files", [])

    if not parquet_files:
        logger.warning("No Parquet files to write as Delta tables")
        return {}

    # Get dem_file_key from XCom
    ti = context.get("ti") or context.get("task_instance")
    if match_id is None:
        match_id = actual_conversion_result.get("match_id")
    if match_id is None and ti:
        match_id = ti.xcom_pull(task_ids="check_s3_already_processed")
    if match_id is None:
        raise ValueError("match_id not provided and not available in XCom")
    dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed")

    if not dem_file_key:
        raise ValueError("dem_file_key not found in XCom")

    # Clean dem_file_key and extract map info
    clean_dem_key = _clean_dem_file_key(dem_file_key)
    map_partition = _extract_map_partition(clean_dem_key)

    # Extract map name from the dem_file_key
    map_info = _extract_map_info_from_filename(
        dem_file_key,
        maps_played=_load_maps_played_for_match(match_id),
    )
    map_name = map_info.get("map_name") or "unknown"

    logger.info(f"Using cleaned dem_file_key for partitioning: {clean_dem_key}")
    logger.info(f"Extracted map_partition: {map_partition}")
    logger.info(f"Extracted map_name: {map_name}")
    logger.info(f"Original dem_file_key: {dem_file_key} -> Cleaned: {clean_dem_key}")

    logical_date = context.get("logical_date")
    if logical_date is None:
        logical_date = datetime.utcnow()
    match_date_label = logical_date.date()

    # Get cloud storage configuration (AWS or Azure)
    cloud_config = _get_cloud_storage_config()
    storage_options = cloud_config["storage_options"]
    provider = cloud_config["provider"]

    # Get Delta write mode (default: append, or overwrite for one-time table recreation)
    # Set DELTA_WRITE_MODE=overwrite to recreate tables without DeletionVectors
    delta_write_mode = os.getenv("DELTA_WRITE_MODE", "append").lower()
    if delta_write_mode not in ["append", "overwrite"]:
        logger.warning(f"Invalid DELTA_WRITE_MODE: {delta_write_mode}, defaulting to 'append'")
        delta_write_mode = "append"

    logger.info(f"Using cloud provider: {provider.upper()}")
    logger.info(f"Bronze layer path: {cloud_config['bronze_layer']}")
    logger.info(f"Delta write mode: {delta_write_mode}")

    if provider == "azure":
        logger.info(f"Azure Storage Account: {cloud_config['storage_account']}")
        logger.info(f"Azure Container: {cloud_config['container_name']}")
    else:
        logger.info(f"AWS S3 Bucket: {cloud_config['bucket_name']}")
        logger.info(f"AWS Region: {cloud_config['region']}")

    row_counts = {}
    failed_files = []
    delta_locations = {}

    logger.info(f"Writing {len(parquet_files)} tables as Delta format to S3")
    logger.info(
        "Three-level partitioning: match_date=%s, match_id=%s, map_partition=%s",
        match_date_label,
        match_id,
        map_partition,
    )

    for parquet_file_path in parquet_files:
        local_file = Path(parquet_file_path)
        table_name = local_file.stem

        try:
            # Skip tables not in our mapping
            if table_name not in JSON_TO_TABLE_MAPPING.values():
                logger.info(f"Skipping {table_name} (not in schema mapping)")
                continue

            if not local_file.exists():
                logger.error(f"Local file not found: {local_file}")
                failed_files.append(table_name)
                continue

            # Read parquet file as pandas DataFrame
            try:
                df = pd.read_parquet(local_file, engine='pyarrow')
                row_count = len(df)

                # Add partition columns to DataFrame
                df['match_id'] = match_id
                df['map_partition'] = map_partition
                df['map_name'] = map_name
                if 'match_date' not in df.columns:
                    if 'match_datetime' in df.columns:
                        match_dt = pd.to_datetime(df['match_datetime'], errors='coerce')
                        df['match_date'] = match_dt.dt.date
                        df['match_date'] = df['match_date'].fillna(match_date_label)
                    else:
                        df['match_date'] = match_date_label
                if 'match_date_key' not in df.columns:
                    df['match_date_key'] = int(match_date_label.strftime("%Y%m%d"))

                row_counts[table_name] = row_count
                logger.info(f"Loaded {table_name}: {row_count} rows")

            except Exception as e:
                logger.error(f"Failed to read parquet file {local_file}: {e}")
                failed_files.append(table_name)
                continue

            # Construct Delta table URI (S3 or Azure ABFS)
            delta_table_uri = _build_delta_table_uri(cloud_config, table_name)
            delta_locations[table_name] = delta_table_uri

            logger.info(f"Writing {table_name} to Delta table: {delta_table_uri}")
            logger.info("Unpartitioned Delta write at table root (match_date/match_id/map_partition kept as columns)")

            # Write Delta table using delta-rs
            try:
                import pyarrow as pa
                from pyarrow import Table as ArrowTable

                # Ensure partition columns are the correct type
                df = df.copy()
                df['match_id'] = df['match_id'].astype('int64')
                df['map_partition'] = df['map_partition'].astype('int64')
                df['map_name'] = df['map_name'].astype('str')
                if 'match_date' in df.columns:
                    df['match_date'] = pd.to_datetime(df['match_date'], errors='coerce').dt.date
                if 'ingest_date' in df.columns:
                    df['ingest_date'] = pd.to_datetime(df['ingest_date'], errors='coerce').dt.date

                df = _normalize_inventory_columns(df, table_name)
                arrow_table, df = _build_arrow_table_with_inventory_types(df, table_name)

                write_deltalake(
                    table_or_uri=delta_table_uri,
                    data=arrow_table,
                    mode="append",  # Append new data (idempotent if same data)
                    storage_options=storage_options,
                    schema_mode="merge",  # Allow schema evolution
                    post_commithook_properties=writer_post_commit_properties(),
                    configuration={
                        "delta.enableDeletionVectors": "false",  # Disable DeletionVectors for delta-rs compatibility
                    },
                )

                logger.info(f"✓ Successfully wrote {table_name} to Delta: {row_count} rows")
                logger.info(f"  Location: {delta_table_uri}")

            except Exception as e:
                logger.error(f"Failed to write Delta table {table_name}: {e}", exc_info=True)
                failed_files.append(table_name)
                continue

        except Exception as e:
            logger.error(f"Failed to process {table_name}: {e}", exc_info=True)
            failed_files.append(table_name)
            continue

    if not row_counts:
        raise ValueError("No Delta tables were successfully written to S3")

    if failed_files:
        logger.warning(f"Failed to write {len(failed_files)} tables: {failed_files}")

    total_rows = sum(row_counts.values())
    logger.info(f"✓ Delta write completed: {len(row_counts)} tables, {total_rows} total rows")
    logger.info("✓ Unpartitioned Delta table writes completed")
    logger.info(f"✓ Example Delta table: {delta_locations.get('kill_events', 'N/A')}")
    logger.info(f"✓ Delta features: ACID transactions, time travel, schema evolution enabled")

    # Store Delta table locations in XCom for downstream use
    if ti:
        ti.xcom_push(key="delta_table_locations", value=delta_locations)
        ti.xcom_push(key="cloud_provider", value=provider)
        ti.xcom_push(key="map_partition", value=map_partition)
        ti.xcom_push(key="map_name", value=map_name)
        ti.xcom_push(key="partition_structure", value=f"match_date={match_date_label}/match_id={match_id}/map_partition={map_partition}")

        # Store provider-specific info for backward compatibility
        if provider == "azure":
            ti.xcom_push(key="azure_storage_account", value=cloud_config["storage_account"])
            ti.xcom_push(key="azure_container", value=cloud_config["container_name"])
        else:
            ti.xcom_push(key="s3_bucket", value=cloud_config["bucket_name"])

    return row_counts


def _coerce_parse_timestamp(value: Any) -> Optional[datetime]:
    """Coerce an upstream parse timestamp (ISO str or datetime) to a datetime.

    Returns ``None`` for missing/unparseable values so callers can fall back
    to the legacy ``datetime.now()`` convention for these timestamptz columns.
    """
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            return None
    return None


@task
def update_processing_ops_success_s3(
    parse_result: Dict[str, Any],
    load_results: Optional[Dict[str, Any]] = None,
    match_id: Optional[int] = None,
    match_key: Optional[int] = None,
    **context
) -> None:
    """Update PostgreSQL fact_demo_processing_ops with success status.

    This marks the demo as successfully processed to prevent re-parsing.

    Args:
        match_id: HLTV match ID
        match_key: Surrogate key from dim_matches (can be None)
        parse_result: Parser output from parse_parser_output task
        load_results: Row counts from load_parquet_to_s3 task
    """
    ti = context.get("ti") or context.get("task_instance")
    if match_id is None and isinstance(parse_result, dict):
        match_id = parse_result.get("match_id")
    if match_key is None and isinstance(parse_result, dict):
        match_key = parse_result.get("match_key")
    if match_key is None and isinstance(load_results, dict):
        match_key = load_results.get("match_key")
    if match_id is None and ti:
        match_id = ti.xcom_pull(task_ids="check_s3_already_processed")
    if match_key is None and ti:
        match_key = ti.xcom_pull(task_ids="lookup_match_key")
    if match_id is None:
        raise ValueError("match_id not provided and not available in XCom")
    if match_key is None:
        raise ValueError("match_key not provided and not available in XCom")

    dem_file_key = str(parse_result.get("dem_file_key") or "").strip()
    s3_key = str(parse_result.get("s3_key") or "").strip()
    if not dem_file_key and isinstance(load_results, dict):
        dem_file_key = str(load_results.get("dem_file_key") or "").strip()
    if not s3_key and isinstance(load_results, dict):
        s3_key = str(load_results.get("s3_key") or "").strip()
    if not dem_file_key and ti:
        dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed")

    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run else {}
    if not s3_key:
        s3_key = str(conf.get("s3_key") or "").strip()

    if not dem_file_key:
        raise ValueError("dem_file_key not found in XCom")

    # Extract map info from filename, with HLTV maps_played fallback when available.
    map_info = _extract_map_info_from_filename(
        dem_file_key,
        maps_played=_load_maps_played_for_match(match_id),
        explicit_map_partition=parse_result.get("explicit_map_partition"),
    )

    # Prepare upsert data
    demo_s3_path = None
    if s3_key:
        if str(s3_key).startswith("s3://"):
            demo_s3_path = str(s3_key)
        else:
            demo_s3_path = f"s3://{require_env('S3_BUCKET_DEMOS')}/{s3_key}"

    # UPSERT to PostgreSQL - update existing record or insert new one
    hook = _resolve_postgres_hook("update_processing_ops_success_s3")
    _ensure_demo_processing_ops_parser_identity_columns(hook)
    _ensure_demo_processing_ops_natural_key_guard(hook)

    parser_version = (
        _normalize_optional_text(parse_result.get("parser_version"))
        or PARSER_IDENTITY_UNKNOWN
    )
    parser_commit = (
        _normalize_optional_text(parse_result.get("parser_commit"))
        or PARSER_IDENTITY_UNKNOWN
    )

    # Prefer real parse timing carried through parse_result (start
    # recorded when the parser fired, completion when its outputs validated)
    # so run-health duration stats reflect actual parse times. Callers without
    # timing info keep the legacy now() behavior; never write NULL timestamps.
    parse_started_at = _coerce_parse_timestamp(parse_result.get("parse_started_at"))
    parse_completed_at = _coerce_parse_timestamp(parse_result.get("parse_completed_at"))

    upsert_query = """
        INSERT INTO hltv_metadata_bronze.fact_demo_processing_ops (
            match_key, hltv_match_id, dem_file_s3_key, demo_s3_path,
            map_name, map_number, parser_status, demo_parsed_at,
            parser_output_s3_path, parser_executor,
            data_source, created_at, updated_at,
            parser_version, parser_commit
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
            parser_version = COALESCE(NULLIF(EXCLUDED.parser_version, 'unknown'), fact_demo_processing_ops.parser_version),
            parser_commit = COALESCE(NULLIF(EXCLUDED.parser_commit, 'unknown'), fact_demo_processing_ops.parser_commit),
            created_at = EXCLUDED.created_at,
            updated_at = EXCLUDED.updated_at
    """

    params = (
        match_key,
        match_id,
        dem_file_key,
        demo_s3_path,
        map_info.get("map_name"),
        map_info.get("map_partition"),
        "success",  # parser_status
        parse_completed_at or datetime.now(),  # demo_parsed_at
        parse_result.get("s3_output_path")
        or parse_result.get("local_parquet_path")
        or parse_result.get("local_parquet_dir")
        or parse_result.get("local_json_path"),
        "bash_local",  # parser_executor
        "cs2_demo_processing_s3",  # data_source
        parse_started_at or datetime.now(),  # created_at
        datetime.now(),  # updated_at
        parser_version,
        parser_commit,
    )

    _run_demo_processing_insert_with_sequence_repair(
        hook,
        upsert_query,
        params,
    )

    total_rows = 0
    if isinstance(load_results, dict):
        for value in load_results.values():
            if isinstance(value, (int, float)):
                total_rows += int(value)

    logger.info(
        f"✓ Updated PostgreSQL fact_demo_processing_ops for match {match_id}, dem_file {dem_file_key} "
        f"(parser_status=success, parser_version={parser_version}, {total_rows} total rows written to Delta tables)"
    )


@task(trigger_rule="one_failed")
def update_processing_ops_failure_s3(
    failed_demo: Optional[Dict[str, Any]] = None,
    match_id: Optional[int] = None,
    match_key: Optional[int] = None,
    **context
) -> None:
    """Update PostgreSQL fact_demo_processing_ops with failure status.

    This marks the demo as failed to track parsing errors.

    Args:
        failed_demo: Optional mapped demo payload from parser context
        match_id: HLTV match ID
        match_key: Surrogate key from dim_matches (can be None)
    """
    if hasattr(failed_demo, "result"):
        failed_demo = failed_demo.result

    ti = context.get("ti") or context.get("task_instance")
    if match_id is None and isinstance(failed_demo, dict):
        match_id = failed_demo.get("match_id")
    if match_key is None and isinstance(failed_demo, dict):
        match_key = failed_demo.get("match_key")
    if match_id is None and ti:
        match_id = ti.xcom_pull(task_ids="check_s3_already_processed")
    if match_key is None and ti:
        match_key = ti.xcom_pull(task_ids="lookup_match_key")
    if match_id is None:
        raise ValueError("match_id not provided and not available in XCom")
    if match_key is None:
        raise ValueError("match_key not provided and not available in XCom")

    dem_file_key = ""
    demo_local_path = ""
    s3_key = ""
    if isinstance(failed_demo, dict):
        dem_file_key = str(failed_demo.get("dem_file_key") or "").strip()
        demo_local_path = str(failed_demo.get("demo_local_path") or "").strip()
        s3_key = str(failed_demo.get("s3_key") or "").strip()

    if ti and not dem_file_key:
        dem_file_key = ti.xcom_pull(key="dem_file_key", task_ids="check_s3_already_processed")
    if ti and not demo_local_path:
        demo_local_path = ti.xcom_pull(key="demo_local_path", task_ids="check_s3_already_processed")

    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run else {}
    if not s3_key:
        s3_key = str(conf.get("s3_key") or "").strip()

    if not dem_file_key:
        # Try to extract from dag_run.conf as fallback
        s3_key_fallback = conf.get("s3_key")
        if s3_key_fallback:
            from tasks.demo_processing_tasks import get_dem_file_key_from_s3_path
            dem_file_key = get_dem_file_key_from_s3_path(s3_key_fallback)
            s3_key = s3_key_fallback
        else:
            demo_local_path = str(conf.get("demo_local_path") or demo_local_path or "")
            dem_file_key = os.path.basename(demo_local_path) if demo_local_path else None

    if not dem_file_key:
        logger.warning(
            "Skipping failure status update because dem_file_key is unavailable (match_id=%s)",
            match_id,
        )
        return

    def _select_parse_payload_for_demo(parse_result_value: Any) -> Optional[Dict[str, Any]]:
        """Select parse payload for this mapped demo from dict or list XCom shapes."""
        if isinstance(parse_result_value, dict):
            return parse_result_value

        if isinstance(parse_result_value, list):
            candidate_items = [
                item for item in parse_result_value
                if isinstance(item, dict)
            ]
            if not candidate_items:
                return None
            if dem_file_key:
                for item in candidate_items:
                    candidate_dem_key = str(item.get("dem_file_key") or "").strip()
                    if candidate_dem_key == dem_file_key:
                        return item
            if len(candidate_items) == 1:
                return candidate_items[0]
        return None

    parse_payload: Optional[Dict[str, Any]] = None
    if ti:
        try:
            parse_result = ti.xcom_pull(task_ids="parse_parser_output")
            parse_payload = _select_parse_payload_for_demo(parse_result)
        except Exception:
            parse_payload = None

    # Extract map info from filename, with HLTV maps_played fallback when available.
    map_info = _extract_map_info_from_filename(
        dem_file_key,
        maps_played=_load_maps_played_for_match(match_id),
        explicit_map_partition=(
            failed_demo.get("explicit_map_partition") if isinstance(failed_demo, dict) else None
        ),
    )

    # Prepare error message
    error_message = "Pipeline failed before final load"
    parser_output_s3_path = None
    failed_demo_error = ""
    if isinstance(failed_demo, dict):
        failed_demo_error = str(failed_demo.get("error_message") or "").strip()
        if failed_demo_error:
            error_message = failed_demo_error
        parser_output_s3_path = (
            failed_demo.get("s3_output_path")
            or failed_demo.get("local_parquet_path")
            or failed_demo.get("local_parquet_dir")
            or failed_demo.get("local_json_path")
        )
    if parse_payload:
        parse_success = bool(parse_payload.get("success", True))
        if parse_success and not failed_demo_error:
            error_message = "Match-level load phase failed before final write"
        elif not parse_success and not failed_demo_error:
            error_message = str(
                parse_payload.get("error_message")
                or parse_payload.get("error")
                or failed_demo_error
                or "Parser output validation failed"
            )
        parser_output_s3_path = parser_output_s3_path or (
            parse_payload.get("s3_output_path")
            or parse_payload.get("local_parquet_path")
            or parse_payload.get("local_parquet_dir")
            or parse_payload.get("local_json_path")
        )

    if error_message == "Pipeline failed before final load" and parser_output_s3_path:
        error_message = "Match-level load phase failed before final write"

    # Parser identity: prefer the parse-result payload (per-parse, from the
    # parser manifest or the --version probe), fall back to the mapped demo
    # payload; unresolved identity becomes the 'unknown' sentinel so new rows
    # never insert NULL into the NOT NULL ops columns.
    parser_version = None
    parser_commit = None
    for identity_source in (parse_payload, failed_demo):
        if not isinstance(identity_source, dict):
            continue
        parser_version = parser_version or _normalize_optional_text(
            identity_source.get("parser_version")
        )
        parser_commit = parser_commit or _normalize_optional_text(
            identity_source.get("parser_commit")
        )
    parser_version = parser_version or PARSER_IDENTITY_UNKNOWN
    parser_commit = parser_commit or PARSER_IDENTITY_UNKNOWN

    demo_s3_path = None
    if s3_key:
        if str(s3_key).startswith("s3://"):
            demo_s3_path = str(s3_key)
        else:
            demo_s3_path = f"s3://{require_env('S3_BUCKET_DEMOS')}/{s3_key}"

    # UPSERT to PostgreSQL - update existing record or insert new one
    hook = _resolve_postgres_hook("update_processing_ops_failure_s3")
    _ensure_demo_processing_ops_parser_identity_columns(hook)
    _ensure_demo_processing_ops_natural_key_guard(hook)

    upsert_query = """
        INSERT INTO hltv_metadata_bronze.fact_demo_processing_ops (
            match_key, hltv_match_id, dem_file_s3_key, demo_s3_path,
            map_name, map_number, parser_status, demo_parse_error,
            parser_output_s3_path, parser_executor, data_source, created_at, updated_at,
            parser_version, parser_commit
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
            parser_version = COALESCE(NULLIF(EXCLUDED.parser_version, 'unknown'), fact_demo_processing_ops.parser_version),
            parser_commit = COALESCE(NULLIF(EXCLUDED.parser_commit, 'unknown'), fact_demo_processing_ops.parser_commit),
            updated_at = EXCLUDED.updated_at
    """

    params = (
        match_key,
        match_id,
        dem_file_key,
        demo_s3_path,
        map_info.get("map_name"),
        map_info.get("map_partition"),
        "failed",  # parser_status
        error_message,  # demo_parse_error
        parser_output_s3_path,
        "bash_local",  # parser_executor
        "cs2_demo_processing_s3",  # data_source
        datetime.now(),  # created_at
        datetime.now(),  # updated_at
        parser_version,
        parser_commit,
    )

    _run_demo_processing_insert_with_sequence_repair(
        hook,
        upsert_query,
        params,
    )

    logger.info(
        f"✓ Updated PostgreSQL fact_demo_processing_ops for match {match_id}, dem_file {dem_file_key} "
        f"(parser_status=failed, parser_version={parser_version}, error={error_message})"
    )
