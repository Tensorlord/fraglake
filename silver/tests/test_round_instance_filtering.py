"""Round-instance filtering across the silver tables.

Model under test (spec ``silver-data-integrity-spec.md``, "Round instances"): a round
instance is one RoundStart, identified by ``(match_id, map_partition, round_start_tick)``.
Rows of pre-live instances (warm-up, restarts before the live start) and rows at or before
the last restore burst (five or more World self-kills at one tick) of their instance are
removed. Rows of undecided instances of later rounds are kept and flagged aborted, rows
after the end of the decided instance are kept and flagged post-round.

Every expected value below is written down from the model's definition for the synthetic
map in ``_scenario_rows`` and is independent of the code under test. Fixtures are tiny
synthetic local Delta tables (``duckdb_golden_helpers`` pattern).

Map 1 (match 1, map_partition 1), instances by ``round_start_tick`` (rst):

    rst     label  role
    0       0      warm-up                                -> pre-live
    35      1      restart of round 1 before live start   -> pre-live
    500     1      decided round 1, ends 3000, restore burst at tick 600
    3200    2      decided round 2, ends 6000
    6100    3      undecided attempt of round 3           -> aborted
    7000    3      decided round 3, ends 9000

Map 2 (map_partition 2) is built from two demo parts: round 4 starts at tick 33 although
round 3 starts at tick 700 (tick base reset).
"""

from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Sequence

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import (
    INVENTORY_MAP_TYPE,
    _with_metadata_columns,
    arrow_table,
    build_authoritative_player_states_rows,
    build_damage_events_bronze_table,
    build_kill_events_bronze_table,
    build_player_states_bronze_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)

_MATCH_DATE = date(2026, 4, 11)

# (tick, round_start_tick, round label in the bronze row) of the ordinary rows of map 1.
# The row at tick 700 carries label 0 on purpose: live rows labelled round 0 exist in bronze.
_SCENARIO = [
    (10, 0, 0),       # warm-up
    (100, 35, 1),     # restart of round 1 before the live start
    (550, 500, 1),    # live instance, before the restore burst at tick 600
    (700, 500, 0),    # live instance, after the burst, mislabelled round 0
    (3100, 500, 1),   # after the end (3000) of the decided round 1
    (3300, 3200, 2),  # decided round 2
    (6200, 6100, 3),  # undecided attempt of round 3
    (7100, 7000, 3),  # decided round 3
]
# (tick, round_start_tick, round label, map_partition) of kills that probe the live-start rule.
# Map 3 is a single-part map (live start 500): an instance of round 2 that starts at 40 is
# pre-live. Map 2 is a tick-base-reset map (live start 100): an undecided instance of round 3
# that starts at 20 is a mid-match attempt of another demo part and is kept as aborted.
_LIVE_START_PROBES = [
    (60, 40, 2, 3),
    (550, 500, 1, 3),
    (3300, 3200, 2, 3),
    (60, 20, 3, 2),
]
_BURST_TICK = 600
_BURST_RST = 500

# Rows that must survive for map 1, as (tick, round_num, ordinal, aborted, post_round).
_EXPECTED_KEPT = [
    (700, 1, 1, False, False),
    (3100, 1, 1, False, True),
    (3300, 2, 1, False, False),
    (6200, 3, 1, True, False),
    (7100, 3, 2, False, False),
]


def _expand(table: pa.Table, n: int) -> pa.Table:
    return table.take(pa.array([i % table.num_rows for i in range(n)]))


def _set(table: pa.Table, **columns: Sequence[Any]) -> pa.Table:
    for name, values in columns.items():
        idx = table.column_names.index(name)
        table = table.set_column(idx, name, pa.array(list(values), type=table.schema.field(name).type))
    return table


def round_events_table() -> pa.Table:
    """Decided instances of maps 1 and 2 (the score sum equals the round number)."""
    #          map round start  end
    spec = [
        (1, 1, 500, 3000),
        (1, 2, 3200, 6000),
        (1, 3, 7000, 9000),
        (2, 1, 100, 300),
        (2, 2, 400, 600),
        (2, 3, 700, 900),
        (2, 4, 33, 200),
        (3, 1, 500, 3000),
        (3, 2, 3200, 6000),
    ]
    n = len(spec)
    rows: Dict[str, Any] = {
        "match_id": [1] * n,
        "map_partition": [s[0] for s in spec],
        "match_date": [_MATCH_DATE] * n,
        "round_num": [s[1] for s in spec],
        "round_start_count": [1] * n,
        "start_tick": [s[2] for s in spec],
        "end_tick": [s[3] for s in spec],
        "winner_team": [2] * n,
        "ct_score": [s[1] for s in spec],
        "t_score": [0] * n,
        "round_end_reason": [1] * n,
        "t_clan_name": ["ClanA"] * n,
        "ct_clan_name": ["ClanB"] * n,
    }
    types: Dict[str, pa.DataType] = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "round_num": pa.int64(), "round_start_count": pa.int64(),
        "start_tick": pa.int64(), "end_tick": pa.int64(), "winner_team": pa.int64(),
        "ct_score": pa.int64(), "t_score": pa.int64(),
        "round_end_reason": pa.int64(), "t_clan_name": pa.string(), "ct_clan_name": pa.string(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def kill_events_table() -> pa.Table:
    """Scenario kills of map 1, the restore burst, and the kills of map 2."""
    map2 = [(150, 100, 1), (450, 400, 2), (750, 700, 3), (100, 33, 4)]
    scenario = _SCENARIO + [(t, r, lab) for t, r, lab in map2] + [p[:3] for p in _LIVE_START_PROBES]
    partitions = [1] * len(_SCENARIO) + [2] * len(map2) + [p[3] for p in _LIVE_START_PROBES]
    n_ordinary = len(scenario)
    n_burst = 10
    n = n_ordinary + n_burst
    table = _expand(build_kill_events_bronze_table(), n)
    ticks = [s[0] for s in scenario] + [_BURST_TICK] * n_burst
    rsts = [s[1] for s in scenario] + [_BURST_RST] * n_burst
    labels = [s[2] for s in scenario] + [1] * n_burst
    killer_ids = [111, 222] * (n_ordinary // 2 + 1)
    killer_ids = killer_ids[:n_ordinary] + [9000 + i for i in range(n_burst)]
    victim_ids = [222, 111] * (n_ordinary // 2 + 1)
    victim_ids = victim_ids[:n_ordinary] + [9000 + i for i in range(n_burst)]
    killer_names = ["killerA", "killerB"] * (n_ordinary // 2 + 1)
    killer_names = killer_names[:n_ordinary] + [f"world{i}" for i in range(n_burst)]
    victim_names = ["killerB", "killerA"] * (n_ordinary // 2 + 1)
    victim_names = victim_names[:n_ordinary] + [f"world{i}" for i in range(n_burst)]
    return _set(
        table,
        tick=ticks,
        map_partition=partitions + [1] * n_burst,
        round_start_tick=rsts,
        round_num=labels,
        killer_steam_id=killer_ids,
        victim_steam_id=victim_ids,
        killer_name=killer_names,
        victim_name=victim_names,
        weapon_type=[303] * n_ordinary + [407] * n_burst,
    )


def damage_events_table() -> pa.Table:
    n = len(_SCENARIO)
    table = _expand(build_damage_events_bronze_table(), n)
    return _set(
        table,
        tick=[s[0] for s in _SCENARIO],
        round_start_tick=[s[1] for s in _SCENARIO],
        round_num=[s[2] for s in _SCENARIO],
    )


def economy_events_table(extra_unplaced: Sequence[tuple] = ()) -> pa.Table:
    scenario = list(_SCENARIO) + list(extra_unplaced)
    n = len(scenario)
    inv = [("405", 1), ("303", 1)]
    rows: Dict[str, object] = {
        "tick": [s[0] for s in scenario],
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [_MATCH_DATE] * n,
        "round_num": [s[2] for s in scenario],
        "round_start_count": [1] * n,
        "round_start_tick": [s[1] for s in scenario],
        "player_steam_id": [111] * n,
        "player_name": ["player"] * n,
        "player_team": [2] * n,
        "player_clan_name": ["ClanA"] * n,
        "event_type": ["buy"] * n,
        "item_type": [303] * n,
        "item_class": [4] * n,
        "inventory_snapshot": [inv] * n,
    }
    types: Dict[str, pa.DataType] = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(),
        "match_date": pa.date32(), "round_num": pa.int64(), "round_start_count": pa.int64(),
        "round_start_tick": pa.int64(), "player_steam_id": pa.int64(),
        "player_name": pa.string(), "player_team": pa.int64(), "player_clan_name": pa.string(),
        "event_type": pa.string(), "item_type": pa.int64(), "item_class": pa.int64(),
        "inventory_snapshot": INVENTORY_MAP_TYPE,
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def freeze_events_table() -> pa.Table:
    n = len(_SCENARIO)
    rows: Dict[str, object] = {
        "tick": [s[0] for s in _SCENARIO],
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [_MATCH_DATE] * n,
        "round_num": [s[2] for s in _SCENARIO],
        "round_start_count": [1] * n,
        "round_start_tick": [s[1] for s in _SCENARIO],
        "old_is_freezetime": [False] * n,
        "new_is_freezetime": [True] * n,
        "round_time_from_freeze_end": [None] * n,
        "is_tactical_pause": [False] * n,
    }
    types: Dict[str, pa.DataType] = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(),
        "match_date": pa.date32(), "round_num": pa.int64(), "round_start_count": pa.int64(),
        "round_start_tick": pa.int64(), "old_is_freezetime": pa.bool_(),
        "new_is_freezetime": pa.bool_(), "round_time_from_freeze_end": pa.float64(),
        "is_tactical_pause": pa.bool_(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


# player_states rows: (map_partition, tick, round label). Instance by tick: the last rst
# strictly before the tick; a tick equal to an rst belongs to the earlier instance.
_PLAYER_STATE_ROWS = [
    (1, 5, 0),      # after rst 0 (warm-up)                       -> pre-live
    (1, 36, 1),     # after rst 35 (pre-live restart)             -> pre-live
    (1, 520, 1),    # instance 500, before the restore burst      -> voided
    (1, 650, 0),    # instance 500 after the burst, labelled 0
    (1, 3100, 1),   # instance 500, after its end                 -> post-round
    (1, 3200, 1),   # tick equals rst 3200 -> earlier instance 500 -> post-round
    (1, 3250, 2),   # instance 3200
    (1, 6150, 3),   # instance 6100                               -> aborted
    (2, 120, 4),    # tick base reset: placed by round 4 -> rst 33 (not by tick -> rst 100)
]


def player_states_table() -> pa.Table:
    n = len(_PLAYER_STATE_ROWS)
    table = _expand(build_player_states_bronze_table(), n)
    return _set(
        table,
        map_partition=[r[0] for r in _PLAYER_STATE_ROWS],
        tick=[r[1] for r in _PLAYER_STATE_ROWS],
        round_num=[r[2] for r in _PLAYER_STATE_ROWS],
        steam_id_64=[111] * n,
        player_name=["killerA"] * n,
        clan_name=["ClanA"] * n,
    )


# player_event_states rows: (event_id, tick, label); event_index carries their instance.
_EVENT_ROWS = [
    (1, 10, 0, 0),
    (2, 100, 1, 35),
    (3, 550, 1, 500),
    (4, 700, 0, 500),
    (5, 3100, 1, 500),
    (6, 6200, 3, 6100),
    (7, 7100, 3, 7000),
]


def event_index_table() -> pa.Table:
    n = len(_EVENT_ROWS)
    rows: Dict[str, object] = {
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [_MATCH_DATE] * n,
        "event_id": [e[0] for e in _EVENT_ROWS],
        "tick": [e[1] for e in _EVENT_ROWS],
        "round_num": [e[2] for e in _EVENT_ROWS],
        "round_start_count": [1] * n,
        "round_start_tick": [e[3] for e in _EVENT_ROWS],
        "source_table": ["kill_events"] * n,
        "event_type": ["kill"] * n,
        "event_subtype": ["normal"] * n,
    }
    types: Dict[str, pa.DataType] = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "event_id": pa.int64(), "tick": pa.int64(), "round_num": pa.int64(),
        "round_start_count": pa.int64(), "round_start_tick": pa.int64(),
        "source_table": pa.string(), "event_type": pa.string(), "event_subtype": pa.string(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def player_event_states_table() -> pa.Table:
    # No round_start_tick column: the instance comes from event_index through event_id.
    n = len(_EVENT_ROWS)
    rows: Dict[str, object] = {
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [_MATCH_DATE] * n,
        "event_id": [e[0] for e in _EVENT_ROWS],
        "steam_id_64": [111] * n,
        "round_num": [e[2] for e in _EVENT_ROWS],
        "tick": [e[1] for e in _EVENT_ROWS],
        "game_time": [1.0] * n,
        "event_type": ["kill"] * n,
        "event_subtype": ["normal"] * n,
        "source_table": ["kill_events"] * n,
        "player_name": ["killerA"] * n,
        "team": [2] * n,
        "inventory": ["[]"] * n,
        "health": [100] * n,
        "armor": [100] * n,
        "money": [800] * n,
        "equipment_value": [1000] * n,
    }
    types: Dict[str, pa.DataType] = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "event_id": pa.int64(), "steam_id_64": pa.int64(), "round_num": pa.int64(),
        "tick": pa.int64(), "game_time": pa.float64(), "event_type": pa.string(),
        "event_subtype": pa.string(), "source_table": pa.string(), "player_name": pa.string(),
        "team": pa.int64(), "inventory": pa.string(), "health": pa.int64(), "armor": pa.int64(),
        "money": pa.int64(), "equipment_value": pa.int64(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


ENTITY_TABLES = {
    "kill_events": ("kill_events", kill_events_table),
    "damage_events": ("damage_events", damage_events_table),
    "economy_events": ("economy_events", economy_events_table),
    "freeze_events": ("freeze_time_changed_events", freeze_events_table),
    "player_states": ("player_states", player_states_table),
    "player_event_states": ("player_event_states", player_event_states_table),
}


def _write_registry_sources(bronze_root, *, skip: Sequence[str] = (), authority: bool = True) -> None:
    """Bronze sources the registry reads, except the entity under test's own table."""
    sources = {
        "round_events": round_events_table,
        "kill_events": kill_events_table,
        "event_index": event_index_table,
        "freeze_time_changed_events": freeze_events_table,
    }
    for name, builder in sources.items():
        if name not in skip:
            write_bronze_table(bronze_root, name, builder())
    if authority:
        write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())


def _run(entity_name: str, config, output_root):
    con = duckdb.connect(":memory:")
    pipeline = DUCKDB_PIPELINE_REGISTRY[entity_name](con, config)
    pipeline.run(write_output=True, output_path=str(output_root))
    return pipeline


def _config(bronze_root):
    config = make_local_config(bronze_root)
    config.data_quality.clan_name_cleaning["enabled"] = False
    config.monitoring.track_metrics = True
    return config


def _read(output_root, table: str) -> List[Dict[str, Any]]:
    rows = DeltaTable(str(output_root / table)).to_pyarrow_table().to_pylist()
    return sorted(rows, key=lambda r: (r["map_partition"], r.get("tick", 0)))


def _map1(rows):
    return [r for r in rows if r["map_partition"] == 1]


def _flags(rows):
    return [
        (r["tick"], r["round_num"], r["round_instance_ordinal"], r["is_aborted_instance"], r["is_post_round"])
        for r in rows
    ]


@pytest.mark.parametrize(
    "entity_name", ["kill_events", "damage_events", "economy_events", "freeze_events"]
)
def test_keyed_tables_drop_prelive_and_voided_and_flag_aborted_and_post_round(tmp_path, entity_name):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    bronze_name, builder = ENTITY_TABLES[entity_name]
    write_bronze_table(bronze_root, bronze_name, builder())

    output_root = tmp_path / "silver"
    _run(entity_name, _config(bronze_root), output_root)
    out_table = "freeze_events" if entity_name == "freeze_events" else entity_name
    rows = _map1(_read(output_root, out_table))

    kept = [r for r in rows if r["tick"] not in (_BURST_TICK,)]
    assert _flags(kept) == _EXPECTED_KEPT
    # no row before the live start (tick 500) other than flagged aborted instances
    assert not [r for r in rows if r["tick"] < 500 and not r["is_aborted_instance"]]
    # the burst rows themselves are gone (kill_events only holds them in bronze)
    assert not [r for r in rows if r["tick"] == _BURST_TICK]
    # the instance key stays on the row
    assert [r["round_start_tick"] for r in kept] == [500, 500, 3200, 6100, 7000]


def test_second_demo_part_keeps_round_that_starts_below_the_live_start_tick(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    output_root = tmp_path / "silver"
    _run("kill_events", _config(bronze_root), output_root)
    rows = [r for r in _read(output_root, "kill_events") if r["map_partition"] == 2]
    # round 4 starts at tick 33 < round 3 and < the live start 100, and is not pre-live; the
    # undecided round-3 instance at 20 is below the live start too, but ticks of two demo
    # parts are never compared, so it stays as an aborted attempt
    assert [(r["tick"], r["round_num"], r["round_start_tick"], r["is_aborted_instance"]) for r in rows] == [
        (60, 3, 20, True), (100, 4, 33, False), (150, 1, 100, False), (450, 2, 400, False),
        (750, 3, 700, False),
    ]
    assert not any(r["is_post_round"] for r in rows)


def test_single_part_map_removes_every_instance_that_starts_before_the_live_start(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    output_root = tmp_path / "silver"
    _run("kill_events", _config(bronze_root), output_root)
    rows = [r for r in _read(output_root, "kill_events") if r["map_partition"] == 3]
    # the round-2 instance at rst 40 (tick 60) is pre-live, not an aborted instance
    assert [(r["tick"], r["round_num"], r["round_start_tick"], r["is_aborted_instance"]) for r in rows] == [
        (550, 1, 500, False), (3300, 2, 3200, False),
    ]


def test_player_states_are_placed_by_tick_and_by_round_on_tick_base_reset_maps(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root, authority=False)
    write_bronze_table(bronze_root, "player_states", player_states_table())
    output_root = tmp_path / "silver"
    _run("player_states", _config(bronze_root), output_root)
    rows = _read(output_root, "player_states")

    map1 = _map1(rows)
    assert [
        (r["tick"], r["round_start_tick"], r["round_num"], r["is_aborted_instance"], r["is_post_round"])
        for r in map1
    ] == [
        (650, 500, 1, False, False),
        (3100, 500, 1, False, True),
        (3200, 500, 1, False, True),   # tick on the boundary belongs to the earlier instance
        (3250, 3200, 2, False, False),
        (6150, 6100, 3, True, False),
    ]
    map2 = [r for r in rows if r["map_partition"] == 2]
    assert [(r["tick"], r["round_start_tick"], r["round_num"], r["is_post_round"]) for r in map2] == [
        (120, 33, 4, False)
    ]


def test_player_event_states_inherit_the_instance_of_their_event(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    write_bronze_table(bronze_root, "player_event_states", player_event_states_table())
    output_root = tmp_path / "silver"
    _run("player_event_states", _config(bronze_root), output_root)
    rows = _read(output_root, "player_event_states")
    assert [
        (r["event_id"], r["round_start_tick"], r["round_num"], r["round_instance_ordinal"],
         r["is_aborted_instance"], r["is_post_round"])
        for r in sorted(rows, key=lambda r: r["event_id"])
    ] == [
        (4, 500, 1, 1, False, False),
        (5, 500, 1, 1, False, True),
        (6, 6100, 3, 1, True, False),
        (7, 7000, 3, 2, False, False),
    ]


def test_round_events_get_ordinal_and_never_the_aborted_flag(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    output_root = tmp_path / "silver"
    _run("round_events", _config(bronze_root), output_root)
    rows = sorted(
        (r for r in _read(output_root, "round_events") if r["map_partition"] == 1),
        key=lambda r: r["round_num"],
    )
    assert [(r["round_num"], r["round_instance_ordinal"], r["is_aborted_instance"]) for r in rows] == [
        (1, 1, False), (2, 1, False), (3, 2, False),
    ]


def test_match_metadata_carries_live_start_and_tick_base_reset(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    output_root = tmp_path / "silver"
    _run("match_metadata", _config(bronze_root), output_root)
    rows = {r["map_partition"]: r for r in _read(output_root, "match_metadata")}
    assert (rows[1]["live_start_tick"], rows[1]["tick_base_reset"]) == (500, False)
    assert (rows[2]["live_start_tick"], rows[2]["tick_base_reset"]) == (100, True)


def test_output_does_not_depend_on_input_row_order(tmp_path):
    outputs = []
    for reverse in (False, True):
        bronze_root = tmp_path / f"bronze_{reverse}"
        _write_registry_sources(bronze_root, skip=("kill_events",))
        kills = kill_events_table()
        if reverse:
            kills = kills.take(pa.array(list(reversed(range(kills.num_rows)))))
        write_bronze_table(bronze_root, "kill_events", kills)
        output_root = tmp_path / f"silver_{reverse}"
        _run("kill_events", _config(bronze_root), output_root)
        outputs.append(
            [
                (r["map_partition"], r["tick"], r["round_num"], r["round_instance_ordinal"],
                 r["is_aborted_instance"], r["is_post_round"])
                for r in _read(output_root, "kill_events")
            ]
        )
    assert outputs[0] == outputs[1]
    assert outputs[0]


@pytest.mark.parametrize(
    ("self_kills", "expected_ticks"),
    [
        # Spec: a restore burst is five or more World self-kills at one tick. Four are single
        # suicides: nothing is voided (the kill at 550 and the four suicides stay).
        (4, [550, 600, 600, 600, 600, 700]),
        # Exactly five is a burst: the rows at or before it (tick 550, the burst itself) are
        # voided, only the live kill after it stays.
        (5, [700]),
    ],
)
def test_restore_burst_boundary_is_five_distinct_self_kills(tmp_path, self_kills, expected_ticks):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root, skip=("kill_events",))
    kills = kill_events_table()
    keep = [i for i in range(kills.num_rows) if not (kills["tick"][i].as_py() == _BURST_TICK
                                                    and kills["killer_steam_id"][i].as_py() >= 9000 + self_kills)]
    write_bronze_table(bronze_root, "kill_events", kills.take(pa.array(keep)))
    output_root = tmp_path / "silver"
    _run("kill_events", _config(bronze_root), output_root)
    rows = _map1(_read(output_root, "kill_events"))
    assert [r["tick"] for r in rows if r["tick"] < 3000] == expected_ticks


def test_unplaced_rows_are_kept_when_labelled_and_reported(tmp_path):
    """A row whose instance is unknown to the registry keeps the former round_num > 0 rule."""
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    extra = [(9100, 9000, 5), (9200, 9000, 0)]  # rst 9000 is in no registry source
    write_bronze_table(bronze_root, "economy_events", economy_events_table(extra))
    output_root = tmp_path / "silver"
    pipeline = _run("economy_events", _config(bronze_root), output_root)
    rows = _map1(_read(output_root, "economy_events"))
    assert [r["tick"] for r in rows if r["tick"] > 9000] == [9100]
    assert pipeline.stats["round_instances"]["unplaced_rows"] == 2


def test_registry_unavailable_falls_back_to_positive_round_label(tmp_path):
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "damage_events", damage_events_table())  # no round_events
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    output_root = tmp_path / "silver"
    pipeline = _run("damage_events", _config(bronze_root), output_root)
    rows = _read(output_root, "damage_events")
    # labels 0 dropped (ticks 10 and 700), the rest kept with neutral instance columns
    assert [r["tick"] for r in rows] == [100, 550, 3100, 3300, 6200, 7100]
    assert all(
        r["round_instance_ordinal"] == 1 and not r["is_aborted_instance"] and not r["is_post_round"]
        for r in rows
    )
    assert pipeline.stats["round_instances"]["enabled"] is False


def test_statistics_report_removed_and_kept_classes(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    write_bronze_table(bronze_root, "damage_events", damage_events_table())
    output_root = tmp_path / "silver"
    pipeline = _run("damage_events", _config(bronze_root), output_root)
    stats = pipeline.stats["round_instances"]
    assert stats["rows_checked"] == len(_SCENARIO)
    assert stats["removed_pre_live"] == 2          # ticks 10 and 100
    assert stats["removed_voided"] == 1            # tick 550
    assert stats["aborted_rows"] == 1              # tick 6200
    assert stats["post_round_rows"] == 1           # tick 3100
    assert stats["relabelled_rows"] == 1           # tick 700, label 0 -> round 1
    assert stats["unplaced_rows"] == 0


def test_unplaced_row_below_the_live_start_of_a_single_part_map_is_removed(tmp_path):
    bronze_root = tmp_path / "bronze"
    _write_registry_sources(bronze_root)
    extra = [(200, 40, 5), (9100, 9000, 5)]  # rst 40 < live start 500; both unknown to the registry
    write_bronze_table(bronze_root, "economy_events", economy_events_table(extra))
    output_root = tmp_path / "silver"
    pipeline = _run("economy_events", _config(bronze_root), output_root)
    rows = _map1(_read(output_root, "economy_events"))
    assert 200 not in [r["tick"] for r in rows]
    assert 9100 in [r["tick"] for r in rows]
    assert pipeline.stats["round_instances"]["removed_pre_live"] == 3  # ticks 10, 100 and 200
