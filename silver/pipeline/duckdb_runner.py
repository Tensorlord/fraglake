"""
DuckDB runner behind the ``local_runner.py`` CLI.

Entry point: ``run_pipeline_duckdb()``

Typical usage:
    python -m pipeline.local_runner --engine duckdb --entities kill_events --no-write

Or directly:
    from pipeline.duckdb_runner import run_pipeline_duckdb
    run_pipeline_duckdb("pipeline/config_local.yaml", entity_names=["kill_events"])

Dependencies:
    duckdb >= 0.10
    deltalake >= 0.17
    pyarrow >= 14
"""

from __future__ import annotations

import contextlib
import logging
import sys
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from typing import Dict, List, Optional

# Ensure the package root is on sys.path so relative imports resolve
_silver_dir = Path(__file__).resolve().parent.parent
if str(_silver_dir) not in sys.path:
    sys.path.insert(0, str(_silver_dir))
if str(_silver_dir.parent) not in sys.path:
    sys.path.insert(0, str(_silver_dir.parent))

import duckdb
from cs_platform_common.lake_access import LakeSettings, scan_path
from cs_platform_common.lake_access import connect as connect_lake
from cs_platform_common.lake_access import storage_options as lake_storage_options

from .config_loader import load_config
from .delta_snapshots import run_with_open_tables
from .duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY
from .identity_resolution import initialize_duckdb_identity_resolution
from .owned_date_clearing import OwnedDateClearing

logger = logging.getLogger(__name__)

# Bucket-relative prefix of the silver layer; the bucket comes from the lake settings.
SILVER_PREFIX = "silver"

# Entity that must run FIRST (dimension feeding every other entity's enrichment).
FORCE_FIRST_ENTITY = "match_metadata"

# Entity that must run LAST. dq_rejected_maps reads the SILVER outputs of every
# event entity, so it must execute after all of them. Run order follows config
# insertion order — which does NOT guarantee this — so the runner re-positions it.
FORCE_LAST_ENTITY = "dq_rejected_maps"


def _resolve_entity_run_order(
    entity_names: List[str],
    enabled_entities: List[str],
    *,
    write_output: bool,
) -> List[str]:
    """Resolve the final, ordered entity run list.

    Run order otherwise follows config insertion order. Two positional guarantees
    are enforced here, independent of where the entities sit in config.yaml:

      * ``match_metadata`` is force-PREPENDED (when writing, enabled, and not the
        sole requested entity) because every other entity enriches from it.
      * ``dq_rejected_maps`` is force-APPENDED to the very end because it reads the
        SILVER outputs of every event entity and must run after they are written.

    Pure function (no I/O) so the ordering contract is unit-testable.
    """
    ordered = list(entity_names)

    if (
        write_output
        and FORCE_FIRST_ENTITY in enabled_entities
        and any(entity_name != FORCE_FIRST_ENTITY for entity_name in ordered)
        and FORCE_FIRST_ENTITY not in ordered
    ):
        ordered = [FORCE_FIRST_ENTITY, *ordered]

    # Move dq_rejected_maps to the end (only meaningful when other entities run too).
    if FORCE_LAST_ENTITY in ordered and len(ordered) > 1:
        ordered = [e for e in ordered if e != FORCE_LAST_ENTITY] + [FORCE_LAST_ENTITY]

    return ordered


def _output_table_paths(
    entity_names: List[str],
    *,
    config,
    con,
    lake_settings: LakeSettings,
    start_date: Optional[str],
    end_date: Optional[str],
    steam_id_authority_source: str,
    steam_id_authority_layer: str,
    output_path: Optional[str],
) -> List[str]:
    """Silver table paths the entities of this run write (the paths the owned-date clearing uses).

    An entity whose pipeline cannot be built here is skipped; the run loop builds it again
    and reports the failure for that entity as before.
    """
    paths: List[str] = []
    for entity_name in entity_names:
        pipeline_class = DUCKDB_PIPELINE_REGISTRY.get(entity_name)
        if pipeline_class is None:
            continue
        try:
            pipeline = pipeline_class(
                con=con,
                config=config,
                lake_settings=lake_settings,
                match_date_start=start_date,
                match_date_end=end_date,
                steam_id_authority_source=steam_id_authority_source,
                steam_id_authority_layer=steam_id_authority_layer,
            )
            base = (output_path or config.delta.silver_base_path or "").rstrip("/")
            paths.extend(pipeline._normalize_path(f"{base}/{table}/") for table in pipeline.output_table_names)
        except Exception as exc:  # noqa: BLE001 - reported by the run loop
            logger.warning("Cannot list output tables of %s up front: %s", entity_name, exc)
    return paths


def _parse_iso_date(value: Optional[str], field_name: str) -> Optional[str]:
    if value is None:
        return None
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise ValueError(
            f"Invalid {field_name}='{value}'. Expected YYYY-MM-DD."
        ) from exc


def _resolve_date_window(
    match_date: Optional[str] = None,
    match_date_from: Optional[str] = None,
    match_date_to: Optional[str] = None,
) -> tuple[Optional[str], Optional[str]]:
    if match_date is not None and (match_date_from is not None or match_date_to is not None):
        raise ValueError(
            "Use either match_date or match_date_from/match_date_to, not both."
        )

    if match_date is not None:
        single_date = _parse_iso_date(match_date, "match_date")
        return single_date, single_date

    start_date = _parse_iso_date(match_date_from, "match_date_from")
    end_date = _parse_iso_date(match_date_to, "match_date_to")

    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError(
            f"Invalid date window: match_date_from ({start_date}) > match_date_to ({end_date})"
        )

    return start_date, end_date


def _apply_silver_engine_settings(con: duckdb.DuckDBPyConnection) -> None:
    """Silver-only DuckDB engine settings, applied after the shared lake connection.

    ``lake_access.connect`` carries the lake-wide settings (S3 secret, httpfs
    retries, back-off, keep-alive, timeout). These two are tuning of the silver
    rebuild workload, not of lake access, so they stay here:

    * ``preserve_insertion_order=false`` lets DuckDB stream large bronze scans
      and writes without buffering to keep row order (silver output order is
      defined by the SQL, not by scan order).
    * ``enable_external_file_cache=false`` keeps cached range reads of remote
      parquet files off. The reason recorded when it was added was a
      local-MinIO misbehaviour; the setting is kept unchanged so silver's
      runtime behaviour does not change with the storage move. Dropping it is a
      measured-performance decision for a later task.
    """
    con.execute("SET preserve_insertion_order=false")
    try:
        con.execute("SET enable_external_file_cache=false")
    except duckdb.Error:
        # Older DuckDB versions do not expose this setting.
        pass


# ---------------------------------------------------------------------------
# DuckDB connection factory
# ---------------------------------------------------------------------------

def create_duckdb_connection(
    settings: LakeSettings,
    threads: int = 4,
    memory_limit: Optional[str] = None,
    temp_directory: Optional[str] = None,
) -> duckdb.DuckDBPyConnection:
    """Create and configure a DuckDB in-memory connection for the OVH lake.

    The shared ``lake_access.connect`` installs and loads ``httpfs`` and
    ``delta``, registers the S3 secret (TLS always on) and sets the httpfs
    retry/back-off/timeout settings, then ``threads``, ``memory_limit`` and
    ``temp_directory``. Pipeline bronze reads go through DuckDB ``delta_scan``
    (the delta extension), NOT delta-rs; read-retry is provided by those httpfs
    retries, which is why reads are not wrapped by retry_with_backoff.
    The one exception is the whole-table read of bronze
    ``kill_events`` for the duplicate-recording check of ``dq_rejected_maps``,
    which goes through delta-rs for speed. Silver's own engine settings are applied afterwards
    (``_apply_silver_engine_settings``).

    Args:
        settings: validated lake settings (``LakeSettings.from_environment()``).
        threads: DuckDB thread count.
        memory_limit: Optional DuckDB memory limit, e.g. ``4GB``.
        temp_directory: Optional DuckDB temp spill directory.

    Returns:
        Configured ``duckdb.DuckDBPyConnection``.
    """
    con = connect_lake(
        settings,
        extensions=("delta",),
        threads=threads,
        memory_limit=memory_limit,
        temp_directory=temp_directory,
    )
    _apply_silver_engine_settings(con)

    logger.info("OK DuckDB connection ready (threads=%s)", threads)
    logger.info("  Lake endpoint host: %s", settings.endpoint_host)
    if memory_limit:
        logger.info("  Memory limit: %s", memory_limit)
    if temp_directory:
        logger.info("  Temp directory: %s", temp_directory)
    return con


# ---------------------------------------------------------------------------
# Main runner
# ---------------------------------------------------------------------------

def run_pipeline_duckdb(
    config_path: str,
    settings: LakeSettings,
    entity_names: Optional[List[str]] = None,
    write_output: bool = True,
    output_path: Optional[str] = None,
    threads: int = 4,
    memory_limit: Optional[str] = None,
    temp_directory: Optional[str] = None,
    match_date: Optional[str] = None,
    match_date_from: Optional[str] = None,
    match_date_to: Optional[str] = None,
    steam_id_authority_source: str = "player_states",
    steam_id_authority_layer: str = "bronze",
) -> Dict[str, dict]:
    """Run the bronze→silver pipeline using DuckDB.

    Args:
        config_path: Path to ``config_local.yaml`` (reuses existing Spark config).
        settings: Validated lake settings (``LakeSettings.from_environment()``);
            there is no default endpoint, credential or region.
        entity_names: Entities to process; defaults to all enabled entities.
        write_output: Whether to write silver Delta files.
        output_path: Base output path. ``None`` writes to ``s3://<settings.bucket>/silver``,
            so the output follows ``OVH_S3_BUCKET`` and not a name compiled into the code.
        threads: DuckDB thread count.
        memory_limit: Optional DuckDB memory limit, e.g. ``4GB``.
        temp_directory: Optional DuckDB temp spill directory.
        match_date: Single ISO date string (YYYY-MM-DD).
        match_date_from: Inclusive ISO lower bound (YYYY-MM-DD).
        match_date_to: Inclusive ISO upper bound (YYYY-MM-DD).
        steam_id_authority_source: Authoritative SteamID repair source for DuckDB runs.
        steam_id_authority_layer: Authority table layer, ``bronze`` or ``silver``.

    Returns:
        Dict mapping entity name → ``{"status": "success"|"failed", "stats": ...}``.
    """
    logger.info("=" * 80)
    logger.info("CS2 BRONZE-TO-SILVER PIPELINE - DuckDB ENGINE")
    logger.info("=" * 80)
    logger.info("Started at: %s", datetime.now().isoformat())
    logger.info("=" * 80)

    if output_path is None:
        output_path = scan_path(settings, SILVER_PREFIX)

    start_date, end_date = _resolve_date_window(
        match_date=match_date,
        match_date_from=match_date_from,
        match_date_to=match_date_to,
    )

    # Load config (shared with Spark runner)
    logger.info("Loading configuration from: %s", config_path)
    config = load_config(config_path)
    # PostgreSQL enrichment is not supported in DuckDB mode
    if config.postgres.enabled:
        logger.warning("PostgreSQL enrichment is not supported in DuckDB mode - skipping")
        config = replace(config, postgres=replace(config.postgres, enabled=False))

    # Resolve entities
    enabled_entities = config.get_enabled_entities()
    if entity_names is None:
        entity_names = list(enabled_entities)
    else:
        entity_names = [e for e in entity_names if e in enabled_entities]

    # Enforce positional guarantees: match_metadata first, dq_rejected_maps last.
    # Run order otherwise follows config insertion order, which does NOT guarantee
    # dq_rejected_maps runs after its silver sources — so we re-position it here.
    entity_names = _resolve_entity_run_order(
        entity_names,
        enabled_entities,
        write_output=write_output,
    )

    logger.info("DuckDB engine - entities: %s", ', '.join(entity_names))
    if start_date or end_date:
        logger.info("  Date window: %s -> %s", start_date or 'earliest', end_date or 'latest')
    else:
        logger.info("  Date window: full snapshot")
    logger.info("  SteamID authority: %s.%s", steam_id_authority_layer, steam_id_authority_source)

    # Create DuckDB connection (shared across all entities)
    con = create_duckdb_connection(
        settings,
        threads=threads,
        memory_limit=memory_limit,
        temp_directory=temp_directory,
    )

    logger.info("Identity resolution:")
    identity_resolution_stats = initialize_duckdb_identity_resolution(
        con=con,
        config=config,
        match_date_start=start_date,
        match_date_end=end_date,
    )
    if identity_resolution_stats.get("skipped"):
        logger.info("  Skipped: %s", identity_resolution_stats.get('reason', 'unknown'))
    else:
        logger.info(
            "  Registered maps: %d player rows, %d team alias rows",
            identity_resolution_stats.get('player_map_rows', 0),
            identity_resolution_stats.get('team_alias_map_rows', 0),
        )

    results: Dict[str, dict] = {}

    # A window run that writes owns the output tables of every entity it runs. Open them all
    # once, in parallel: the clearing and the writes then reuse the open tables instead of
    # loading each snapshot again (seconds per load over S3).
    with contextlib.ExitStack() as run_stack:
        if write_output and (start_date or end_date):
            run_stack.enter_context(
                run_with_open_tables(
                    _output_table_paths(
                        entity_names,
                        config=config,
                        con=con,
                        lake_settings=settings,
                        start_date=start_date,
                        end_date=end_date,
                        steam_id_authority_source=steam_id_authority_source,
                        steam_id_authority_layer=steam_id_authority_layer,
                        output_path=output_path,
                    ),
                    # The pipelines' own delta-rs options (no unsafe rename): one snapshot
                    # per table serves the clearing and the write of that table.
                    lake_storage_options(settings, allow_unsafe_rename=False),
                )
            )
        for entity_name in entity_names:
            logger.info("=" * 80)
            logger.info("PROCESSING: %s", entity_name)
            logger.info("=" * 80)

            pipeline_class = DUCKDB_PIPELINE_REGISTRY.get(entity_name)
            if pipeline_class is None:
                logger.error("No DuckDB pipeline registered for: %s", entity_name)
                results[entity_name] = {"status": "skipped"}
                continue

            try:
                pipeline = pipeline_class(
                    con=con,
                    config=config,
                    lake_settings=settings,
                    match_date_start=start_date,
                    match_date_end=end_date,
                    steam_id_authority_source=steam_id_authority_source,
                    steam_id_authority_layer=steam_id_authority_layer,
                )

                # A window run owns every match_date in its window: dates this
                # entity no longer produces (zero rows, map moved away) are cleared
                # after a successful run so no stale rows stay behind.
                clearing = None
                if write_output and (start_date or end_date):
                    clearing = OwnedDateClearing.begin(
                        [
                            pipeline._normalize_path(
                                (output_path or config.delta.silver_base_path or "").rstrip("/")
                                + f"/{table}/"
                            )
                            for table in pipeline.output_table_names
                        ],
                        start_date,
                        end_date,
                        pipeline._get_storage_options(),
                    )

                logger.info("Running DuckDB transformations...")
                silver_table = pipeline.run(
                    write_output=write_output,
                    output_path=output_path,
                )
                cleared_dates = clearing.finish() if clearing else {}

                stats = pipeline.get_statistics()
                stats["cleared_dates"] = {
                    path: [d.isoformat() for d in days] for path, days in cleared_dates.items()
                }
                stats["identity_resolution_run"] = identity_resolution_stats
                results[entity_name] = {"status": "success", "stats": stats}

                logger.info("Silver schema (%s):", entity_name)
                logger.info(
                    "  Columns (%d): %s%s",
                    len(silver_table.schema),
                    ', '.join(silver_table.schema.names[:12]),
                    " ..." if len(silver_table.schema.names) > 12 else "",
                )

                bronze_count = stats.get("bronze_record_count", "N/A")
                silver_count = stats.get("silver_record_count", "N/A")
                fmt = lambda n: f"{n:,}" if isinstance(n, int) else str(n)
                logger.info("Statistics:")
                logger.info("  Bronze rows: %s", fmt(bronze_count))
                logger.info("  Silver rows: %s", fmt(silver_count))
                if "chunks_processed" in stats:
                    logger.info("  Chunks:      %s", fmt(stats['chunks_processed']))
                logger.info("  Duration:    %.1fs", stats.get('duration_seconds', 0))
                logger.info("OK %s completed successfully!", entity_name)

            except Exception as exc:
                logger.error("%s FAILED: %s", entity_name, exc)
                import traceback
                traceback.print_exc()
                results[entity_name] = {"status": "failed", "error": str(exc)}


    # Summary
    logger.info("=" * 80)
    logger.info("PIPELINE EXECUTION SUMMARY - DuckDB")
    logger.info("=" * 80)
    successful = sum(1 for r in results.values() if r.get("status") == "success")
    failed = sum(1 for r in results.values() if r.get("status") == "failed")
    logger.info("Total entities: %d", len(results))
    logger.info("OK Successful: %d", successful)
    logger.info("ERROR Failed:  %d", failed)
    for ename, result in results.items():
        icon = "OK" if result.get("status") == "success" else "ERROR"
        logger.info("  %s %s: %s", icon, ename, result.get('status'))
    logger.info("=" * 80)
    logger.info("Completed at: %s", datetime.now().isoformat())
    logger.info("=" * 80)

    return results
