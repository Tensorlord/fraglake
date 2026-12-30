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
    deltalake >= 1.5.1
    pyarrow >= 14
"""

from __future__ import annotations

import contextlib
import logging
import sys
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from typing import Dict, Iterable, List, Mapping, Optional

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
from .duckdb_base_pipeline import (
    STEAM_ID_AUTHORITY_LAYERS,
    STEAM_ID_AUTHORITY_SOURCE_SPECS,
    _normalize_s3_path,
    _resolve_output_path,
)
from .delta_snapshots import limit_delta_writes_to_one_stream, run_with_open_tables
from .demo_team_names import fill_demo_team_names
from .duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY
from .identity_resolution import initialize_duckdb_identity_resolution
from .retry_utils import retry_with_backoff
from .run_outputs import RunOutputs, open_run_outputs
from .unfinished_windows import UNFINISHED_DATES_TABLE, UnfinishedWindow
from .window_selection import BRONZE_TABLE, read_bronze_files
from .window_sources import open_window_sources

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
    authority_producer: Optional[str] = None,
) -> List[str]:
    """Resolve the final, ordered entity run list.

    Run order otherwise follows config insertion order. These positional guarantees
    are enforced here, independent of where the entities sit in config.yaml:

      * ``match_metadata`` is force-PREPENDED (when writing, enabled, and not the
        sole requested entity) because every other entity enriches from it.
      * ``authority_producer`` (the entity whose silver table the other entities read as
        their SteamID authority, when this run writes it) is moved right behind
        ``match_metadata``, so the entities that read it find this run's rows.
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

    if authority_producer is not None and authority_producer in ordered:
        others = [e for e in ordered if e != authority_producer]
        position = 1 if others and others[0] == FORCE_FIRST_ENTITY else 0
        ordered = [*others[:position], authority_producer, *others[position:]]

    # Move dq_rejected_maps to the end (only meaningful when other entities run too).
    if FORCE_LAST_ENTITY in ordered and len(ordered) > 1:
        ordered = [e for e in ordered if e != FORCE_LAST_ENTITY] + [FORCE_LAST_ENTITY]

    return ordered


def _validate_authority_layer_overrides(overrides: Mapping[str, str]) -> Dict[str, str]:
    """The per-entity SteamID authority layers, checked: known entities, known layers."""
    checked: Dict[str, str] = {}
    for entity_name, layer in overrides.items():
        if entity_name not in DUCKDB_PIPELINE_REGISTRY:
            raise ValueError(
                f"Authority layer given for unknown entity '{entity_name}'. "
                f"Expected one of: {', '.join(sorted(DUCKDB_PIPELINE_REGISTRY))}"
            )
        if layer not in STEAM_ID_AUTHORITY_LAYERS:
            raise ValueError(
                f"Unsupported steam id authority layer '{layer}' for '{entity_name}'. "
                f"Expected one of: {', '.join(sorted(STEAM_ID_AUTHORITY_LAYERS))}"
            )
        checked[entity_name] = layer
    return checked


def _authority_producer(
    entity_names: List[str],
    *,
    steam_id_authority_source: str,
    layer_of: Mapping[str, str],
) -> Optional[str]:
    """The entity this run builds first because later entities of the run read its silver table.

    That is the SteamID authority source entity, when it reads the bronze authority itself
    and at least one other entity of the run reads the silver one. ``None`` otherwise: a run
    where every entity uses one layer keeps its order.
    """
    producer = STEAM_ID_AUTHORITY_SOURCE_SPECS[steam_id_authority_source]["entity_name"]
    if producer not in entity_names or layer_of[producer] != "bronze":
        return None
    if any(layer_of[name] == "silver" for name in entity_names if name != producer):
        return producer
    return None


def _output_table_paths(
    entity_names: List[str],
    *,
    config,
    con,
    lake_settings: LakeSettings,
    start_date: Optional[str],
    end_date: Optional[str],
    steam_id_authority_source: str,
    authority_layer_of: Mapping[str, str],
    output_path: Optional[str],
) -> List[str]:
    """Silver table paths the entities of this run write.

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
                steam_id_authority_layer=authority_layer_of[entity_name],
            )
            base = (output_path or config.delta.silver_base_path or "").rstrip("/")
            paths.extend(pipeline._normalize_path(f"{base}/{table}/") for table in pipeline.output_table_names)
        except Exception as exc:  # noqa: BLE001 - reported by the run loop
            logger.warning("Cannot list output tables of %s up front: %s", entity_name, exc)
    return paths


# Bronze tables that several entities read besides their own: the round-instance registry and the round numbering
# (round_events, event_index, freeze_events, kill_events), the identity reference and the non-player detection
# (player_states, player_event_states, kill_events).
_SHARED_BRONZE_SOURCES = (
    "round_events",
    "event_index",
    "freeze_events",
    "kill_events",
    "player_states",
    "player_event_states",
)


def _window_source_paths(
    entity_names: List[str],
    *,
    config,
    steam_id_authority_source: str,
    authority_layers: Iterable[str],
) -> List[str]:
    """Normalized paths of the bronze tables the entities of a window run read.

    The window sources read them together at the start, so their reads overlap; a table the list leaves out
    is read when its first reader asks for it. ``authority_layers`` are the SteamID authority layers of the
    entities of the run: the bronze authority table is read when any entity reads that layer.
    """
    sources: List[str] = list(_SHARED_BRONZE_SOURCES)
    if "bronze" in authority_layers:
        sources.append(STEAM_ID_AUTHORITY_SOURCE_SPECS[steam_id_authority_source]["entity_name"])
    for entity_name in entity_names:
        pipeline_class = DUCKDB_PIPELINE_REGISTRY.get(entity_name)
        if pipeline_class is not None:
            sources.extend(pipeline_class.bronze_source_entities(entity_name))
    return _window_source_paths_of(config, sources)


def _window_source_paths_of(config, table_names: Iterable[str]) -> List[str]:
    """The paths of the bronze tables ``table_names`` as the window sources know them, each once."""
    return list(dict.fromkeys(config.get_bronze_table_path(name).replace("s3a://", "s3://") for name in table_names))


def _require_run_registries(
    *,
    con,
    config,
    lake_settings: LakeSettings,
    start_date: Optional[str],
    end_date: Optional[str],
) -> None:
    """Build the identity and round registries of the window; raise when one cannot be built in full.

    player_states asks for them: its bronze rows are the side evidence, and it is round numbered.
    """
    DUCKDB_PIPELINE_REGISTRY["player_states"](
        con=con,
        config=config,
        lake_settings=lake_settings,
        match_date_start=start_date,
        match_date_end=end_date,
    ).require_run_registries()


def _commit_outputs(outputs: RunOutputs, results: Dict[str, dict]) -> None:
    """Commit what the entities handed over, once per table, and put the outcome into ``results``.

    An entity whose table was not committed, or whose step after the commits did not finish, is
    ``failed``.
    """
    logger.info("=" * 80)
    logger.info("COMMITTING silver tables")
    logger.info("=" * 80)
    report = outputs.commit()
    for owner, cleared in report.cleared_dates.items():
        results[owner]["stats"]["cleared_dates"] = cleared
    for failure in report.failures:
        result = results[failure.owner]
        if result["status"] != "failed":
            result.update(status="failed", error=str(failure.error))


def _bronze_dates(config, storage_options: Optional[Dict[str, str]]) -> Iterable[date]:
    """The match_dates of the bronze table the window selection reads, from its log (no data file is read)."""
    path = _normalize_s3_path(config.get_bronze_table_path(BRONZE_TABLE))
    return retry_with_backoff()(read_bronze_files)(path, storage_options) or {}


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
    retries, back-off, keep-alive, timeout, connection reuse). These two are tuning of the silver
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
    retry/back-off/timeout/connection-reuse settings, then ``threads``, ``memory_limit`` and
    ``temp_directory``. Pipeline bronze reads go through DuckDB ``delta_scan``
    (the delta extension), NOT delta-rs; read-retry is provided by those httpfs
    retries, which is why reads are not wrapped by retry_with_backoff.
    The one exception is the bronze ``kill_events``
    read of the map signatures (``dq_rejected_maps``) for the dates outside the
    run's window, or for all dates when the signature table is built, which goes
    through delta-rs for speed. Silver's own engine settings are applied afterwards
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
    steam_id_authority_layer_by_entity: Optional[Mapping[str, str]] = None,
    window_copy_directory: Optional[str] = None,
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
        steam_id_authority_layer_by_entity: Entity name -> authority layer, for entities that
            differ from ``steam_id_authority_layer``. With the authority source entity on
            ``bronze`` and the rest on ``silver``, one run builds the authority table first and
            the other entities then read the rows this run wrote.
        window_copy_directory: Local directory that gets the written window too, one Delta table
            per output table (``run_outputs``); window runs only.

    Returns:
        Dict mapping entity name → ``{"status": "success"|"failed", "stats": ...}``.

    Raises:
        RunRegistryError: a run that writes a date window cannot build an identity or round registry
            in full. No entity has run and no silver table is written.
    """
    # First of all: the memory of the run's writes is bounded only if this precedes every other use of delta-rs.
    limit_delta_writes_to_one_stream()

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
    layer_by_entity = _validate_authority_layer_overrides(steam_id_authority_layer_by_entity or {})
    layer_of = {
        name: layer_by_entity.get(name, steam_id_authority_layer) for name in entity_names
    }
    authority_producer = _authority_producer(
        entity_names,
        steam_id_authority_source=steam_id_authority_source,
        layer_of=layer_of,
    )
    entity_names = _resolve_entity_run_order(
        entity_names,
        enabled_entities,
        write_output=write_output,
        authority_producer=authority_producer,
    )
    layer_of = {
        name: layer_by_entity.get(name, steam_id_authority_layer) for name in entity_names
    }

    logger.info("DuckDB engine - entities: %s", ', '.join(entity_names))
    if start_date or end_date:
        logger.info("  Date window: %s -> %s", start_date or 'earliest', end_date or 'latest')
    else:
        logger.info("  Date window: full snapshot")
    logger.info("  SteamID authority: %s.%s", steam_id_authority_layer, steam_id_authority_source)
    for name, layer in layer_by_entity.items():
        if name in layer_of:
            logger.info("    %s reads the %s authority", name, layer)

    storage_options = lake_storage_options(settings, allow_unsafe_rename=False)

    # Before anything that can fail or get the process killed: a window run records its dates, so that the window
    # selection takes them again unless the run finishes.
    unfinished = None
    if write_output and (start_date or end_date) and entity_names:
        unfinished = UnfinishedWindow(
            _resolve_output_path(config, UNFINISHED_DATES_TABLE, output_path=output_path),
            match_date_start=start_date,
            match_date_end=end_date,
            storage_options=storage_options,
        )
        unfinished.record(lambda: _bronze_dates(config, storage_options))

    # Create DuckDB connection (shared across all entities)
    con = create_duckdb_connection(
        settings,
        threads=threads,
        memory_limit=memory_limit,
        temp_directory=temp_directory,
    )

    results: Dict[str, dict] = {}

    with contextlib.ExitStack() as run_stack:
        # The entities hand their rows to the run's outputs; the tables are committed after the last one.
        outputs = run_stack.enter_context(
            open_run_outputs(
                match_date_start=start_date,
                match_date_end=end_date,
                storage_options=storage_options,
                staging_directory=temp_directory,
                window_copy_directory=window_copy_directory,
            )
        )

        # A window run reads each bronze table of the window from the lake once, up front and concurrently;
        # identity resolution, the registries and every entity then read that copy. Without a date window
        # (a whole-table run) the readers scan the lake themselves.
        demo_team_name_stats: Dict[str, object] = {"skipped": True, "reason": "no_date_window"}
        if start_date or end_date:
            run_stack.enter_context(
                open_window_sources(
                    con,
                    match_date_start=start_date,
                    match_date_end=end_date,
                    paths=_window_source_paths(
                        entity_names,
                        config=config,
                        steam_id_authority_source=steam_id_authority_source,
                        authority_layers=list(layer_of.values()),
                    ),
                    spill_directory=temp_directory,
                    # The rejected-maps entity stores which kill files its map signatures came from.
                    snapshot_paths=(
                        _window_source_paths_of(config, ["kill_events"])
                        if FORCE_LAST_ENTITY in entity_names
                        else ()
                    ),
                    storage_options=storage_options,
                )
            )
            # Before any reader of the copy: maps whose demo has no team names get them from the lineups.
            demo_team_name_stats = fill_demo_team_names(
                con, config, match_date_start=start_date, match_date_end=end_date
            )
            # Before anything is written: an entity would go on with weaker rules where a registry is
            # missing, and the run's dates would count as built.
            if write_output and entity_names:
                _require_run_registries(
                    con=con,
                    config=config,
                    lake_settings=settings,
                    start_date=start_date,
                    end_date=end_date,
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

        # A window run that writes owns the output tables of every entity it runs. Open them all
        # once, in parallel: the commits then reuse the open tables instead of loading each
        # snapshot again (seconds per load over S3).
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
                        authority_layer_of=layer_of,
                        output_path=output_path,
                    ),
                    # The pipelines' own delta-rs options (no unsafe rename).
                    storage_options,
                    match_date_window=(start_date, end_date),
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

            if (
                authority_producer is not None
                and results.get(authority_producer, {}).get("status") == "failed"
                and layer_of[entity_name] == "silver"
            ):
                # This entity repairs from the silver table the failed entity was to write;
                # running it would read an older or partial table.
                logger.error(
                    "Skipping %s: %s failed, so its silver table is not this run's",
                    entity_name,
                    authority_producer,
                )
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
                    steam_id_authority_layer=layer_of[entity_name],
                    run_outputs=outputs,
                )

                logger.info("Running DuckDB transformations...")
                silver_table = pipeline.run(
                    write_output=write_output,
                    output_path=output_path,
                )

                stats = pipeline.get_statistics()
                stats["cleared_dates"] = {}
                stats["identity_resolution_run"] = identity_resolution_stats
                stats["demo_team_names"] = demo_team_name_stats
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
                logger.info(
                    "OK %s transformed%s",
                    entity_name,
                    "; its tables are committed at the end of the run" if write_output else "",
                )

            except Exception as exc:
                logger.error("%s FAILED: %s", entity_name, exc)
                import traceback
                traceback.print_exc()
                results[entity_name] = {"status": "failed", "error": str(exc)}
                # Nothing of a failed entity is committed.
                outputs.discard(entity_name)

        if write_output:
            _commit_outputs(outputs, results)
            # Every commit and every step after them succeeded: the dates are built.
            if unfinished is not None and all(result["status"] == "success" for result in results.values()):
                unfinished.clear(every_run=set(enabled_entities) <= set(entity_names))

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
