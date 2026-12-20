"""Registration of the silver tables and the HLTV ground-truth tables as read-only views."""

from __future__ import annotations

from typing import Dict, Tuple

from .config import ReplayConfig
from .session import ReadOnlySession, escape_literal

KILL_EVENTS_COLUMNS = (
    "match_id",
    "map_partition",
    "round_num",
    "tick",
    "event_id",
    "round_start_tick",
    "killer_steam_id",
    "victim_steam_id",
    "killer_hltv_id",
    "victim_hltv_id",
    "weapon",
    "is_suicide",
    "is_team_kill",
)

# Columns every silver event table in the pre-live check must carry.
EVENT_PLACEMENT_COLUMNS = ("match_id", "map_partition", "round_num", "tick", "round_start_tick")

SILVER_COLUMNS: Dict[str, Tuple[str, ...]] = {
    "kill_events": KILL_EVENTS_COLUMNS,
    "round_events": (
        "match_id",
        "map_partition",
        "round_num",
        "start_tick",
        "end_tick",
        "ct_score",
        "t_score",
        "winner_team_id",
        "round_end_reason_name",
        "event_id",
        "map_incomplete",
        "map_incomplete_reason",
        "winner_source",
    ),
    "match_metadata": ("match_id", "map_partition", "map_name", "team1_hltv_id", "team2_hltv_id"),
    "dq_rejected_maps": ("match_id", "map_partition"),
    "player_event_states": (
        "match_id",
        "map_partition",
        "round_num",
        "steam_id_64",
        "team_id",
        "player_team_hltv_id",
    ),
}

HLTV_COLUMNS: Dict[str, Tuple[str, ...]] = {
    "hltv_player_map_performances": ("match_hltv_id", "map_order", "map_name", "player_hltv_id", "kd"),
    "hltv_matches": ("hltv_match_id", "best_of", "team1_score", "team2_score"),
    "hltv_steam_identities": ("steam_id_64", "hltv_player_id"),
}


class SourceSchemaError(ValueError):
    """A configured source lacks a column the replay needs."""


def _silver_scan(session: ReadOnlySession, config: ReplayConfig, table: str) -> str:
    location = escape_literal(f"{session.silver_base_uri}/{table}")
    if config.silver.format == "delta":
        return f"delta_scan('{location}')"
    return f"read_parquet('{location}/**/*.parquet', union_by_name = true)"


def _hltv_scan(location: str) -> str:
    lowered = location.lower()
    if lowered.endswith(".parquet"):
        return f"read_parquet('{escape_literal(location)}')"
    if lowered.endswith(".csv"):
        return f"read_csv('{escape_literal(location)}', header = true)"
    raise SourceSchemaError(f"HLTV source '{location}' must be a .csv or .parquet file")


def _check_columns(session: ReadOnlySession, view: str, required: Tuple[str, ...]) -> None:
    present = {row[0] for row in session.rows(f"DESCRIBE SELECT * FROM {view}")}
    missing = [column for column in required if column not in present]
    if missing:
        raise SourceSchemaError(f"source '{view}' lacks required columns: {', '.join(missing)}")


def register_sources(session: ReadOnlySession, config: ReplayConfig) -> None:
    """Create one temporary view per source; nothing is read until a check queries it."""

    if config.silver.format == "delta":
        session.execute("LOAD delta")

    silver_tables = dict(SILVER_COLUMNS)
    for table in config.prelive_check_tables:
        if table not in silver_tables:
            silver_tables[table] = EVENT_PLACEMENT_COLUMNS
    for table, required in silver_tables.items():
        session.execute(f"CREATE OR REPLACE TEMP VIEW {table} AS SELECT * FROM {_silver_scan(session, config, table)}")
        _check_columns(session, table, required)

    hltv_locations = {
        "hltv_player_map_performances": config.hltv.player_map_performances,
        "hltv_matches": config.hltv.matches,
    }
    if config.hltv.steam_identities is not None:
        hltv_locations["hltv_steam_identities"] = config.hltv.steam_identities
    for view, location in hltv_locations.items():
        session.execute(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM {_hltv_scan(location)}")
        _check_columns(session, view, HLTV_COLUMNS[view])
    if config.hltv.steam_identities is None:
        session.execute(
            "CREATE OR REPLACE TEMP VIEW hltv_steam_identities AS "
            "SELECT CAST(NULL AS BIGINT) AS steam_id_64, CAST(NULL AS BIGINT) AS hltv_player_id WHERE false"
        )
