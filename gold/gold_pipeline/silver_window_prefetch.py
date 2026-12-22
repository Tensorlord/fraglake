"""Silver window prefetch: read each silver table the gold_v2 int models use once per window.

A gold window run used to scan the lake once per model and source: a ``delta_scan`` of a silver
table costs the Delta snapshot load (log listing, checkpoint, commits) in sequential requests,
whatever the data size, and the same table was scanned by several models. This module reads every
silver table of ``SILVER_WINDOW_COLUMNS`` exactly once, limited to the window's ``match_date`` range
and to the columns the int models use, all tables at the same time, into the run's DuckDB file.
The int models read those tables through the dbt source ``silver_window``
(``models/sources/silver_window.yml``), which renders as the local relation
``silver_window.<table>``. The gold_v2 data tests that read silver (``tests/gold``) read the same
relations, so no gold_v2 node scans the lake on its own. The one exception is the ``held_maps``
model: it lists every date and reads at write time (``gold_pipeline.held_maps``).

The source of the silver tables is either the lake (the silver path of ``duckdb_paths``) or a
local directory that holds the tables as Delta tables (``<directory>/<table>``). A run that has
just written the silver window itself passes its own directory.

``tests/test_silver_window_prefetch.py`` pins the table list against the dbt source and the column
lists against the compiled int models and gold_v2 tests, so a node that starts to use another
column fails there until ``SILVER_WINDOW_COLUMNS`` follows.
"""

from __future__ import annotations

import datetime
import os
import re
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cs_platform_common.lake_access import LakeSettings, sql_string_literal
from cs_platform_common.lake_access import connect as connect_lake

from .duckdb_paths import silver_delta_path

# The schema of the dbt source ``silver_window``.
SILVER_WINDOW_SCHEMA = "silver_window"

# Alias of the run's DuckDB file while it is attached to the prefetch connection.
_TARGET_ALIAS = "prefetch_target"

DATABASE_PATH_ENV = "DBT_DUCKDB_PATH"
MEMORY_LIMIT_ENV = "DUCKDB_MEMORY_LIMIT"
TEMP_DIRECTORY_ENV = "DUCKDB_TEMP_DIR"

_IDENTIFIER_RE = re.compile(r"[a-z][a-z0-9_]*")

# The silver tables the gold_v2 int models and the gold_v2 data tests read and, per table, the
# columns they use. Every table has ``match_date``: the window filter runs on it.
SILVER_WINDOW_COLUMNS: dict[str, tuple[str, ...]] = {
    "match_metadata": (
        "match_id", "map_partition", "match_date", "event_key", "event_name", "map_name", "match_datetime",
        "live_start_tick", "match_key", "tick_base_reset", "team1_hltv_id", "team1_key", "team1_name",
        "team2_hltv_id", "team2_key", "team2_name"
    ),
    "round_events": (
        "match_id", "map_partition", "round_num", "match_date", "ct_clan_name", "ct_score", "end_tick",
        "map_incomplete", "objective", "round_duration_seconds", "round_end_reason", "round_end_reason_name",
        "start_tick", "t_clan_name", "t_score", "winner_clan_name", "winner_team", "winner_team_id"
    ),
    "freeze_events": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "is_aborted_instance",
        "is_post_round", "new_is_freezetime", "old_is_freezetime"
    ),
    "kill_events": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "assisted_flash",
        "assister_hltv_id", "assister_last_place_name", "assister_name", "assister_steam_id",
        "attacker_blind", "bomb_plant_tick", "bomb_time_remaining", "bomb_time_since_plant", "distance",
        "game_time", "is_aborted_instance", "is_bomb_planted", "is_headshot", "is_knife_kill", "is_suicide",
        "is_team_kill", "is_wallbang", "kill_type", "killer_armor", "killer_armor_type", "killer_clan_name",
        "killer_has_defuse_kit", "killer_has_helmet", "killer_hltv_id", "killer_inventory_snapshot",
        "killer_inventory_snapshot_name", "killer_last_place_name", "killer_name", "killer_pos",
        "killer_steam_id", "killer_team", "killer_team_id", "killer_view_x", "killer_view_y", "no_scope",
        "penetrated_objects", "round_start_tick", "round_time_from_freeze_end",
        "round_time_from_freeze_end_source", "round_time_from_freeze_start", "through_smoke",
        "victim_armor", "victim_armor_type", "victim_clan_name", "victim_has_defuse_kit",
        "victim_has_helmet", "victim_hltv_id", "victim_inventory_snapshot",
        "victim_inventory_snapshot_name", "victim_last_place_name", "victim_name", "victim_pos",
        "victim_steam_id", "victim_team", "victim_team_id", "victim_view_x", "victim_view_y", "weapon",
        "weapon_class", "weapon_class_id", "weapon_type_id"
    ),
    "damage_events": (
        "match_id", "map_partition", "round_num", "match_date", "attacker_clan_name", "attacker_hltv_id",
        "attacker_name", "attacker_steam_id", "attacker_team", "attacker_team_id", "health_damage",
        "is_team_damage", "victim_clan_name", "victim_hltv_id", "victim_name", "victim_steam_id",
        "victim_team", "victim_team_id", "weapon_class_name"
    ),
    "flash_events": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "flash_duration_raw",
        "flash_duration_seconds", "flashed_clan_name", "flashed_hltv_id", "flashed_name",
        "flashed_steam_id", "flashed_team", "flashed_team_id", "flasher_clan_name", "flasher_hltv_id",
        "flasher_name", "flasher_steam_id", "flasher_team", "flasher_team_id"
    ),
    "economy_events": (
        "match_id", "map_partition", "round_num", "match_date", "player_clan_name", "player_hltv_id",
        "player_name", "player_steam_id", "player_team", "player_team_id"
    ),
    "team_states": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "clan_name", "equipment_value",
        "is_aborted_instance", "is_post_round", "money", "team", "team_canonical_name", "team_hltv_id",
        "team_id", "team_identity_status"
    ),
    "player_states": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "active_weapon", "clan_name",
        "game_time", "is_aborted_instance", "is_alive", "is_post_round", "player_canonical_name",
        "player_hltv_id", "player_identity_status", "player_last_place_name", "player_team_hltv_id",
        "round_time_from_freeze_end", "round_time_from_freeze_end_source", "steam_id_64", "team", "team_id"
    ),
    "team_event_states": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "alive_players", "clan_name",
        "equipment_value", "event_id", "event_subtype", "event_type", "is_aborted_instance",
        "is_post_round", "money", "team", "team_canonical_name", "team_hltv_id", "team_id",
        "team_identity_status"
    ),
    "player_event_states": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "equipment_value", "event_id",
        "event_subtype", "event_type", "is_aborted_instance", "is_alive", "is_non_player", "is_post_round",
        "money", "steam_id_64"
    ),
    "event_state_availability": (
        "match_id", "map_partition", "match_date", "event_state_capture_status", "has_player_event_states",
        "has_team_event_states"
    ),
    "grenade_events": (
        "match_id", "map_partition", "round_num", "match_date", "grenade_name", "thrower_steam_id"
    ),
    "weapon_fire_events": (
        "match_id", "map_partition", "round_num", "match_date", "shooter_clan_name", "shooter_hltv_id",
        "shooter_name", "shooter_steam_id", "shooter_team", "shooter_team_id", "weapon", "weapon_class_name"
    ),
    "bomb_plant_events": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "event_type", "player_steam_id",
        "player_team", "player_team_id", "start_tick"
    ),
    "bomb_defuses": (
        "match_id", "map_partition", "round_num", "match_date", "tick", "event_type", "player_steam_id",
        "player_team", "player_team_id", "start_tick"
    ),
    "dq_rejected_maps": ("match_id", "map_partition", "match_date", "rejection_reason"),
}

# One worker, and one DuckDB thread, per table of the prefetch: the reads wait for the object
# store, they do not compute, so every table is read at the same time.
PREFETCH_CONCURRENCY = len(SILVER_WINDOW_COLUMNS)


class PrefetchError(RuntimeError):
    """The prefetch could not finish; the message names the tables or the setting at fault."""


@dataclass(frozen=True)
class SilverWindowSource:
    """Where the silver tables are read from: the lake, or a local directory of Delta tables."""

    local_directory: Path | None = None

    @classmethod
    def lake(cls) -> SilverWindowSource:
        return cls(None)

    @classmethod
    def directory(cls, path: str | os.PathLike[str]) -> SilverWindowSource:
        return cls(Path(path))

    def table_path(self, table: str) -> str:
        """The location handed to ``delta_scan`` for ``table``."""
        if self.local_directory is None:
            return silver_delta_path(table)
        return (self.local_directory / table).as_posix()

    def describe(self) -> str:
        """Where the tables come from, for the run's log (no credential in it)."""
        if self.local_directory is None:
            return "the lake (the silver path of the run)"
        return self.local_directory.as_posix()


@dataclass(frozen=True)
class PrefetchedTable:
    table: str
    rows: int
    seconds: float


def prefetch_select_sql(table: str, source: SilverWindowSource, window_start: str, window_end: str) -> str:
    """The statement that creates ``silver_window.<table>`` for the window (one scan of the table)."""
    columns = SILVER_WINDOW_COLUMNS[table]
    projection = ", ".join(f'"{column}"' for column in columns)
    start = datetime.date.fromisoformat(window_start).isoformat()
    end = datetime.date.fromisoformat(window_end).isoformat()
    return (
        f'SELECT {projection} FROM delta_scan({sql_string_literal(source.table_path(table))}) '
        f"WHERE match_date >= DATE '{start}' AND match_date <= DATE '{end}'"
    )


def prefetch_silver_window(
    connection: Any,
    source: SilverWindowSource,
    window_start: str,
    window_end: str,
    *,
    catalog: str | None = None,
    concurrency: int = PREFETCH_CONCURRENCY,
) -> list[PrefetchedTable]:
    """Create ``silver_window.<table>`` for every table of ``SILVER_WINDOW_COLUMNS``.

    ``connection`` is a DuckDB connection with the ``delta`` extension loaded (and, for a lake
    source, the S3 secret); the tables are created in ``catalog`` (the connection's default
    catalog when ``None``). Every table is replaced, so a rerun of a window starts clean. The
    tables are read concurrently, one cursor per table; when any read fails, the others finish and
    the error names every table that failed.
    """
    for table in SILVER_WINDOW_COLUMNS:
        if not _IDENTIFIER_RE.fullmatch(table):
            raise ValueError(f"not a table name: {table!r}")
    if catalog is not None and not _IDENTIFIER_RE.fullmatch(catalog):
        raise ValueError(f"not a catalog name: {catalog!r}")
    statements = {
        table: prefetch_select_sql(table, source, window_start, window_end)
        for table in SILVER_WINDOW_COLUMNS
    }
    _check_local_tables(source)
    schema = SILVER_WINDOW_SCHEMA if catalog is None else f"{catalog}.{SILVER_WINDOW_SCHEMA}"
    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

    def read(table: str) -> PrefetchedTable:
        started = time.monotonic()
        cursor = connection.cursor()
        cursor.execute(f"CREATE OR REPLACE TABLE {schema}.{table} AS {statements[table]}")
        rows = cursor.execute(f"SELECT count(*) FROM {schema}.{table}").fetchone()[0]
        return PrefetchedTable(table, rows, time.monotonic() - started)

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = {table: pool.submit(read, table) for table in statements}
    failures = {}
    results = []
    for table, future in futures.items():
        try:
            results.append(future.result())
        except Exception as exc:
            failures[table] = f"{type(exc).__name__}: {exc}"
    if failures:
        details = "; ".join(f"{table}: {message}" for table, message in failures.items())
        raise PrefetchError(
            f"silver window prefetch failed for {len(failures)} of {len(statements)} tables ({details})"
        )
    return results


def _check_local_tables(source: SilverWindowSource) -> None:
    if source.local_directory is None:
        return
    missing = [
        table
        for table in SILVER_WINDOW_COLUMNS
        if not (source.local_directory / table / "_delta_log").is_dir()
    ]
    if missing:
        raise PrefetchError(
            f"no Delta table in {source.local_directory.as_posix()} for: {', '.join(missing)}"
        )


def prefetch_into_database(
    database_path: str,
    source: SilverWindowSource,
    window_start: str,
    window_end: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> list[PrefetchedTable]:
    """Prefetch the window into the DuckDB file of the dbt run, then release the file.

    The lake source needs the shared lake settings in ``environ`` (the process environment by
    default); a local directory needs none. ``DUCKDB_MEMORY_LIMIT`` and ``DUCKDB_TEMP_DIR`` of the
    run apply to the prefetch too.
    """
    env = os.environ if environ is None else environ
    memory_limit = env.get(MEMORY_LIMIT_ENV) or None
    temp_directory = env.get(TEMP_DIRECTORY_ENV) or None
    if source.local_directory is None:
        connection = connect_lake(
            LakeSettings.from_environment(env),
            extensions=("delta",),
            threads=PREFETCH_CONCURRENCY,
            memory_limit=memory_limit,
            temp_directory=temp_directory,
        )
    else:
        connection = _local_connection(memory_limit, temp_directory)
    try:
        connection.execute(f"ATTACH {sql_string_literal(database_path)} AS {_TARGET_ALIAS}")
        try:
            return prefetch_silver_window(
                connection, source, window_start, window_end, catalog=_TARGET_ALIAS
            )
        finally:
            connection.execute(f"DETACH {_TARGET_ALIAS}")
    finally:
        connection.close()


def _local_connection(memory_limit: str | None, temp_directory: str | None) -> Any:
    import duckdb

    connection = duckdb.connect(":memory:")
    connection.execute("INSTALL delta; LOAD delta")
    connection.execute(f"SET threads = {PREFETCH_CONCURRENCY}")
    if memory_limit is not None:
        connection.execute(f"SET memory_limit = {sql_string_literal(memory_limit)}")
    if temp_directory is not None:
        connection.execute(f"SET temp_directory = {sql_string_literal(Path(temp_directory).as_posix())}")
    return connection


def database_path_from_environment(environ: Mapping[str, str] | None = None) -> str:
    """The DuckDB file of the dbt run (``DBT_DUCKDB_PATH``); the prefetch writes into the same file."""
    value = (os.environ if environ is None else environ).get(DATABASE_PATH_ENV, "").strip()
    if not value:
        raise PrefetchError(f"{DATABASE_PATH_ENV} is not set: the prefetch needs the DuckDB file of the dbt run")
    return value
