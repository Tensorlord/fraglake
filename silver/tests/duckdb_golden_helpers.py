"""Shared helpers for the DuckDB-path characterization ("golden") tests.

These build TINY, fully-synthetic local Delta bronze fixtures (a handful of
rows) and drive the real ``silver/pipeline/duckdb_entity_pipelines.py``
pipeline classes against them, entirely offline (no Spark, no live MinIO, no
live Postgres, no Docker, no Trino -- everything reads/writes the local
filesystem via the ``deltalake`` package and an in-memory DuckDB connection).

NOTE ON NAMESPACES: this module is under ``silver/pipeline`` -- the ACTIVE
DuckDB path -- and must never be confused with the unrelated
``cs-platform/pipeline`` (Airflow) project that happens to share the bare
name ``pipeline``.
"""

from __future__ import annotations

import copy
import hashlib
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from silver.pipeline.config_loader import PipelineConfig, load_config

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"

# MAP<VARCHAR, BIGINT> -- the DuckDB/Arrow representation of weapon-id inventory
# snapshots used by kill_events / economy_events.
INVENTORY_MAP_TYPE = pa.map_(pa.string(), pa.int64())


def make_local_config(bronze_root: Path, silver_root: Optional[Path] = None) -> PipelineConfig:
    """Load the real ``config_local.yaml`` and repoint it at a local tmp fixture.

    Deliberate offline-safety overrides (documented, not source edits):
      * ``bronze.base_path`` -> the tmp bronze root (local filesystem, no MinIO).
      * ``delta.silver_base_path`` -> None (silver-layer SteamID authority is
        never exercised by these tests; only the default bronze-layer
        authority is used, backed by a tiny local player_states fixture).
      * ``identity_resolution.defer_unresolved_matches`` -> False. These tests run no identity
        resolution, and with deferral on the rejected-maps entity fails without its results.
      * ``map_name_repair.enabled`` -> False. The real implementation resolves
        a Postgres DSN and attempts ``psycopg2.connect`` when enabled
        (``silver/pipeline/map_name_repair.py::register_map_name_repair_reference``);
        disabling it is required to keep match_metadata characterization
        fully offline and deterministic.
    """
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config = replace(
        config,
        bronze=replace(config.bronze, base_path=bronze_root.as_posix()),
        delta=replace(
            config.delta,
            silver_base_path=silver_root.as_posix() if silver_root else None,
        ),
        identity_resolution=replace(config.identity_resolution, defer_unresolved_matches=False),
    )
    config.map_name_repair.enabled = False
    return config


def write_bronze_table(bronze_root: Path, table_name: str, table: pa.Table) -> Path:
    """Write a tiny pyarrow Table as a local Delta table under bronze_root/table_name."""
    path = bronze_root / table_name
    partition_by = ["match_date"] if "match_date" in table.column_names else None
    write_deltalake(str(path), table, mode="overwrite", partition_by=partition_by)
    return path


def write_authoritative_player_states(
    bronze_root: Path,
    rows: Sequence[Dict[str, Any]],
) -> Path:
    """Write the tiny bronze-layer player_states fixture used as the SteamID
    repair authority source for kill_events / damage_events / bomb_events.

    Required by ``DuckDBBaseEntityPipeline._ensure_authoritative_player_states_view``
    (default ``steam_id_authority_layer="bronze"``): the authority DeltaTable
    must exist on disk (an absent path raises, it is not treated as
    gracefully-disabled for the day-chunked/day-batch read path).
    """
    table = pa.table(
        {
            "match_id": pa.array([r["match_id"] for r in rows], type=pa.int64()),
            "map_partition": pa.array([r["map_partition"] for r in rows], type=pa.int64()),
            "match_date": pa.array([r["match_date"] for r in rows], type=pa.date32()),
            "player_name": pa.array([r["player_name"] for r in rows], type=pa.string()),
            "clan_name": pa.array([r["clan_name"] for r in rows], type=pa.string()),
            "steam_id_64": pa.array([r["steam_id_64"] for r in rows], type=pa.int64()),
        }
    )
    return write_bronze_table(bronze_root, "player_states", table)


def arrow_table(columns: Dict[str, Sequence[Any]], types: Dict[str, pa.DataType]) -> pa.Table:
    """Build a pyarrow Table with explicit per-column types (avoids pyarrow's
    all-None -> null-type inference, which delta-rs rejects on write)."""
    arrays = {}
    for name, values in columns.items():
        arrays[name] = pa.array(values, type=types.get(name))
    return pa.table(arrays)


def content_hash(rows: List[tuple]) -> str:
    """Deterministic sha256 over a list of row tuples (already sorted by caller).

    MAINTAINER NOTE -- IMPLICIT DEPENDENCY-VERSION PINNING: the content-hash
    goldens asserted by the T0.1/T0.2 characterization tests are implicitly
    pinned to the CURRENT installed versions of ``duckdb``, ``pyarrow`` and
    ``deltalake``. These hashes are taken over the Python ``repr`` of rows read
    back out of a Delta table, so a library upgrade that changes float
    formatting, map/struct round-trip representation, or the Delta write layout
    can flip a golden hash with ZERO pipeline-code change. If a golden hash
    breaks right after a dependency bump, FIRST confirm ``silver/pipeline/*`` is
    unchanged (e.g. ``git diff`` / ``git log`` on that tree); only then
    re-baseline the hash constants. Do NOT assume a real pipeline regression.
    """
    return hashlib.sha256(repr(rows).encode("utf-8")).hexdigest()


def read_back_sorted_rows(delta_path: Path, sort_columns: Sequence[str]) -> List[tuple]:
    """Read a written Delta table back and return rows sorted for a stable hash.

    DETERMINISM ASSUMPTION -- UNIQUE SORT KEYS PER ROW: row-order stability here
    relies on every fixture having sort-column values that are UNIQUE per row,
    because ``pyarrow.Table.sort_by`` (used below) is NOT guaranteed to be a
    stable sort on ties. If two rows share the same ``sort_columns`` tuple, the
    tie-break order is unspecified and can differ across processes/versions,
    making the downstream ``content_hash`` order-sensitive and flaky. When
    adding or editing a synthetic fixture, ensure its sort columns are unique
    per row (or extend ``sort_columns`` until they are).
    """
    if not DeltaTable.is_deltatable(str(delta_path)):
        return []
    table = DeltaTable(str(delta_path)).to_pyarrow_table()
    if table.num_rows == 0:
        return []
    order = [(col, "ascending") for col in sort_columns if col in table.column_names]
    if order:
        table = table.sort_by(order)
    return table.to_pylist()


def clone_config(config: PipelineConfig) -> PipelineConfig:
    """Deep-copy a PipelineConfig so two pipeline instances never share mutable
    entity_config dicts/lists (defensive; keeps each run() call hermetic)."""
    return copy.deepcopy(config)


# ---------------------------------------------------------------------------
# Canonical tiny synthetic bronze fixtures, one builder per entity under test.
#
# These are the single source of truth for the "golden" fixture inputs shared
# by the run()-characterization tests and the bronze-helper-parity tests, so
# both suites exercise the exact same synthetic rows.
# ---------------------------------------------------------------------------

INVENTORY_STRUCT_TYPE = pa.struct(
    [("has_defuse", pa.bool_()), ("weapons", pa.list_(pa.struct([("name", pa.string())])))]
)

_CENTRALIZED_METADATA_COLUMNS = {
    "map_name": pa.string(),
    "match_key": pa.int64(),
    "match_date_key": pa.int64(),
    "match_datetime": pa.timestamp("us"),
    "event_key": pa.int64(),
    "event_name": pa.string(),
    "team1_key": pa.int64(),
    "team2_key": pa.int64(),
    "team1_name": pa.string(),
    "team2_name": pa.string(),
    "team1_hltv_id": pa.int64(),
    "team2_hltv_id": pa.int64(),
    "ingest_date": pa.date32(),
}


def _with_metadata_columns(rows: Dict[str, Any], types: Dict[str, pa.DataType], n: int) -> None:
    rows.update(
        {
            "map_name": ["de_dust2"] * n,
            "match_key": [9001] * n,
            "match_date_key": [20260411] * n,
            "match_datetime": [datetime(2026, 4, 11, 10, 0, 0)] * n,
            "event_key": [77] * n,
            "event_name": ["Major"] * n,
            "team1_key": [11] * n,
            "team2_key": [22] * n,
            "team1_name": ["Team One"] * n,
            "team2_name": ["Team Two"] * n,
            "team1_hltv_id": [1001] * n,
            "team2_hltv_id": [1002] * n,
            "ingest_date": [date(2026, 4, 12)] * n,
        }
    )
    types.update(_CENTRALIZED_METADATA_COLUMNS)


def build_player_states_bronze_table() -> pa.Table:
    """2-row single-map player_states bronze fixture.

    Deliberately single-map / two distinct players (per project memory: identity
    columns can flicker across MAPS of a multi-map series -- kept out of scope
    here by using exactly one map_partition).
    """
    n = 2
    rows: Dict[str, Any] = {
        "match_id": [1, 1],
        "map_partition": [1, 1],
        "match_date": [date(2026, 4, 11)] * n,
        "round_num": [1, 1],
        "tick": [100, 200],
        "game_time": [10.0, 20.0],
        "steam_id_64": [111, 222],
        "player_name": ["killerA", "killerB"],
        "clan_name": ["ClanA", "ClanB"],
        "team": [2, 3],
        "health": [100, 80],
        "armor": [100, 50],
        "money": [800, 1600],
        "equipment_value": [1000, 2000],
        "view_x": [0.0, 10.0],
        "view_y": [0.0, -5.0],
        "is_alive": [True, True],
        "is_ducking": [False, False],
        "is_scoped": [False, False],
        "is_planting": [False, False],
        "is_defusing": [False, False],
        "inventory": [
            {"has_defuse": False, "weapons": [{"name": "AK-47"}, {"name": "Knife"}]},
            {"has_defuse": True, "weapons": [{"name": "M4A4"}]},
        ],
        "action_status": ["idle", "idle"],
        "source_system": ["parser", "parser"],
        "pipeline_version": ["1.0.0", "1.0.0"],
        "pipeline_environment": ["test", "test"],
    }
    types: Dict[str, pa.DataType] = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "round_num": pa.int64(), "tick": pa.int64(), "game_time": pa.float64(),
        "steam_id_64": pa.int64(), "player_name": pa.string(), "clan_name": pa.string(),
        "team": pa.int64(), "health": pa.int64(), "armor": pa.int64(), "money": pa.int64(),
        "equipment_value": pa.int64(), "view_x": pa.float64(), "view_y": pa.float64(),
        "is_alive": pa.bool_(), "is_ducking": pa.bool_(), "is_scoped": pa.bool_(),
        "is_planting": pa.bool_(), "is_defusing": pa.bool_(), "inventory": INVENTORY_STRUCT_TYPE,
        "action_status": pa.string(), "source_system": pa.string(),
        "pipeline_version": pa.string(), "pipeline_environment": pa.string(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def build_round_events_bronze_table() -> pa.Table:
    """2-row round_events bronze fixture (bronze source for match_metadata);
    same match_id/map_partition on both rows so the dedup CTE has something to
    collapse (round_num 1 vs 2 -> higher round_num should win the tiebreak)."""
    n = 2
    rows: Dict[str, Any] = {
        "match_id": [1, 1],
        "map_partition": [1, 1],
        "match_date": [date(2026, 4, 11)] * n,
        "round_num": [1, 2],
    }
    types: Dict[str, pa.DataType] = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "round_num": pa.int64(),
    }
    rows["map_name"] = ["de_inferno"] * n
    _with_metadata_columns(rows, types, n)
    types["map_name"] = pa.string()
    return arrow_table(rows, types)


def build_kill_events_bronze_table() -> pa.Table:
    """2-row kill_events bronze fixture: a headshot AK-47 kill and a knife kill,
    each from a different killer/victim pair (same two players, roles swapped)."""
    n = 2
    inv_a = [("405", 1), ("303", 1)]
    inv_b = [("405", 1)]
    rows: Dict[str, Any] = {
        "tick": [1000, 2000],
        "match_id": [1, 1],
        "map_partition": [1, 1],
        "match_date": [date(2026, 4, 11)] * n,
        "round_num": [1, 1],
        # Legacy-style single round instance (backfilled rsc=1).
        "round_start_count": [1, 1],
        "game_time": [10.0, 20.0],
        "round_start_tick": [0, 0],
        "is_bomb_planted": [False, False],
        "bomb_plant_tick": [None, None],
        "bomb_time_remaining": [None, None],
        "bomb_time_since_plant": [None, None],
        "killer_steam_id": [111, 222],
        "killer_name": ["killerA", "killerB"],
        "killer_team": [2, 3],
        "killer_clan_name": ["ClanA", "ClanB"],
        "killer_view_x": [0.0, 0.0],
        "killer_view_y": [0.0, 0.0],
        "victim_steam_id": [222, 111],
        "victim_name": ["killerB", "killerA"],
        "victim_team": [3, 2],
        "victim_clan_name": ["ClanB", "ClanA"],
        "victim_view_x": [0.0, 0.0],
        "victim_view_y": [0.0, 0.0],
        "assister_steam_id": [None, None],
        "assister_name": [None, None],
        "killer_inventory_snapshot": [inv_a, inv_b],
        "victim_inventory_snapshot": [inv_b, inv_b],
        "weapon_type": [303, 405],
        "weapon_class": [4, 5],
        "is_headshot": [True, False],
        "no_scope": [False, False],
        "through_smoke": [False, False],
        "assisted_flash": [False, False],
        "attacker_blind": [False, False],
        "penetrated_objects": [0, 0],
        "distance": [100.0, 1.5],
    }
    types: Dict[str, pa.DataType] = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(),
        "match_date": pa.date32(), "round_num": pa.int64(), "round_start_count": pa.int64(),
        "game_time": pa.float64(), "round_start_tick": pa.int64(), "is_bomb_planted": pa.bool_(),
        "bomb_plant_tick": pa.int64(), "bomb_time_remaining": pa.float64(),
        "bomb_time_since_plant": pa.float64(), "killer_steam_id": pa.int64(),
        "killer_name": pa.string(), "killer_team": pa.int64(), "killer_clan_name": pa.string(),
        "killer_view_x": pa.float64(), "killer_view_y": pa.float64(),
        "victim_steam_id": pa.int64(), "victim_name": pa.string(), "victim_team": pa.int64(),
        "victim_clan_name": pa.string(), "victim_view_x": pa.float64(), "victim_view_y": pa.float64(),
        "assister_steam_id": pa.int64(), "assister_name": pa.string(),
        "killer_inventory_snapshot": INVENTORY_MAP_TYPE, "victim_inventory_snapshot": INVENTORY_MAP_TYPE,
        "weapon_type": pa.int64(), "weapon_class": pa.int64(), "is_headshot": pa.bool_(),
        "no_scope": pa.bool_(), "through_smoke": pa.bool_(), "assisted_flash": pa.bool_(),
        "attacker_blind": pa.bool_(), "penetrated_objects": pa.int64(), "distance": pa.float64(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def build_damage_events_bronze_table() -> pa.Table:
    """2-row damage_events bronze fixture: two hits between the same pair of
    players, opposite directions."""
    n = 2
    rows: Dict[str, Any] = {
        "tick": [10, 11],
        "match_id": [1, 1],
        "map_partition": [1, 1],
        "match_date": [date(2026, 4, 11)] * n,
        "round_num": [1, 1],
        # Legacy-style single round instance (backfilled rsc=1).
        "round_start_count": [1, 1],
        "game_time": [5.0, 6.0],
        "round_start_tick": [0, 0],
        "attacker_steam_id": [111, 222],
        "attacker_name": ["killerA", "killerB"],
        "attacker_clan_name": ["ClanA", "ClanB"],
        "attacker_team": [2, 3],
        "victim_steam_id": [222, 111],
        "victim_name": ["killerB", "killerA"],
        "victim_clan_name": ["ClanB", "ClanA"],
        "victim_team": [3, 2],
        "weapon_type": [303, 303],
        "weapon_class": [4, 4],
        "hit_group": [1, 1],
        "health_damage": [20, 30],
        "armor_damage": [0, 0],
        "health_remaining": [80, 70],
        "armor_remaining": [50, 50],
        "is_bomb_planted": [False, False],
        "bomb_plant_tick": [None, None],
        "bomb_time_remaining": [None, None],
        "bomb_time_since_plant": [None, None],
    }
    types: Dict[str, pa.DataType] = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(),
        "match_date": pa.date32(), "round_num": pa.int64(), "round_start_count": pa.int64(),
        "game_time": pa.float64(), "round_start_tick": pa.int64(), "attacker_steam_id": pa.int64(),
        "attacker_name": pa.string(), "attacker_clan_name": pa.string(), "attacker_team": pa.int64(),
        "victim_steam_id": pa.int64(), "victim_name": pa.string(), "victim_clan_name": pa.string(),
        "victim_team": pa.int64(), "weapon_type": pa.int64(), "weapon_class": pa.int64(),
        "hit_group": pa.int64(), "health_damage": pa.int64(), "armor_damage": pa.int64(),
        "health_remaining": pa.int64(), "armor_remaining": pa.int64(),
        "is_bomb_planted": pa.bool_(), "bomb_plant_tick": pa.int64(),
        "bomb_time_remaining": pa.float64(), "bomb_time_since_plant": pa.float64(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def build_bomb_events_bronze_table() -> pa.Table:
    """3-row bomb_events bronze fixture spanning all 3 silver splits:
    plant_start + plant (-> bomb_plant_events) and defuse (-> bomb_defuses).
    No pickup/drop rows, so bomb_pickup_drop_events is exercised as the
    genuinely-empty-split case."""
    n = 3
    rows: Dict[str, Any] = {
        "tick": [90, 100, 260],
        "match_id": [1, 1, 1],
        "map_partition": [1, 1, 1],
        "match_date": [date(2026, 4, 11)] * n,
        "round_num": [1, 1, 1],
        # Legacy-style single round instance (backfilled rsc=1).
        "round_start_count": [1, 1, 1],
        "game_time": [10.0, 10.0, 10.0],
        "round_start_tick": [0, 0, 0],
        "is_bomb_planted": [False, False, True],
        "bomb_plant_tick": [None, None, 200],
        "bomb_time_remaining": [None, None, 30.0],
        "bomb_time_since_plant": [None, None, 10.0],
        "event_type": ["plant_start", "plant", "defuse"],
        "plant_attempt_id": ["plant_1", "plant_1", "plant_1"],
        "player_steam_id": [111, 111, 222],
        "player_name": ["killerA", "killerA", "killerB"],
        "player_team": [2, 2, 3],
        "player_clan_name": ["ClanA", "ClanA", "ClanB"],
        "bomb_site_code": [65, 65, 65],
        "start_tick": [80, 90, 250],
        "end_tick": [95, 100, 260],
    }
    types: Dict[str, pa.DataType] = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(),
        "match_date": pa.date32(), "round_num": pa.int64(), "round_start_count": pa.int64(),
        "game_time": pa.float64(), "round_start_tick": pa.int64(), "is_bomb_planted": pa.bool_(),
        "bomb_plant_tick": pa.int64(), "bomb_time_remaining": pa.float64(),
        "bomb_time_since_plant": pa.float64(), "event_type": pa.string(),
        "plant_attempt_id": pa.string(), "player_steam_id": pa.int64(),
        "player_name": pa.string(), "player_team": pa.int64(), "player_clan_name": pa.string(),
        "bomb_site_code": pa.int64(), "start_tick": pa.int64(), "end_tick": pa.int64(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def build_authoritative_player_states_rows() -> List[Dict[str, Any]]:
    """Authority rows matching the killer/victim identities used by the
    kill_events / damage_events / bomb_events fixtures above (SteamID repair
    authority source, bronze layer)."""
    return [
        {
            "match_id": 1, "map_partition": 1, "match_date": date(2026, 4, 11),
            "player_name": "killerA", "clan_name": "ClanA", "steam_id_64": 111,
        },
        {
            "match_id": 1, "map_partition": 1, "match_date": date(2026, 4, 11),
            "player_name": "killerB", "clan_name": "ClanB", "steam_id_64": 222,
        },
    ]


# Item types of the economy_events fixture: every id of the silver weapon table, plus one id the
# table does not know (9999 -> item_name "Unknown"). 404, 405 and 407 are dropped by the
# ``valid_items`` quality filter, so they never reach silver.
ECONOMY_FIXTURE_UNMAPPED_ITEM_TYPE = 9999


def build_economy_events_bronze_table() -> pa.Table:
    """One bronze economy_events row per silver weapon id (see above), single map, one player."""
    from silver.enum_mappings import WEAPON_TYPE_MAP

    item_types = sorted(WEAPON_TYPE_MAP) + [ECONOMY_FIXTURE_UNMAPPED_ITEM_TYPE]
    n = len(item_types)
    rows: Dict[str, Any] = {
        "tick": [1000 + i for i in range(n)],
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [date(2026, 4, 11)] * n,
        "round_num": [1] * n,
        "round_start_count": [1] * n,
        "game_time": [10.0] * n,
        "round_start_tick": [0] * n,
        "player_steam_id": [111] * n,
        "player_name": ["killerA"] * n,
        "player_team": [2] * n,
        "player_clan_name": ["ClanA"] * n,
        "event_type": ["buy"] * n,
        "item_type": item_types,
        "item_class": [1] * n,
        "inventory_snapshot": [[("303", 1)]] * n,
    }
    types: Dict[str, pa.DataType] = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(),
        "match_date": pa.date32(), "round_num": pa.int64(), "round_start_count": pa.int64(),
        "game_time": pa.float64(), "round_start_tick": pa.int64(),
        "player_steam_id": pa.int64(), "player_name": pa.string(), "player_team": pa.int64(),
        "player_clan_name": pa.string(), "event_type": pa.string(), "item_type": pa.int64(),
        "item_class": pa.int64(), "inventory_snapshot": INVENTORY_MAP_TYPE,
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)
