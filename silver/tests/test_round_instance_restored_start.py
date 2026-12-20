"""Start rows survive a technical restore (spec ``silver-boundary-rows-spec.md`` S2).

A restore burst (five or more World self-kills at one tick) voids every row of its round
instance up to the burst. The round's own start rows are not voided: the ``round_start`` and
``freeze_time_start`` rows at the instance's ``round_start_tick`` and the ``freeze_time_start``
emitted at the burst tick stay in the live instance, flagged ``is_restored_start``. Rows
between the start and the burst stay voided, and an undecided (aborted) instance keeps no
start row through its voiding.

Expected values are written down from that rule for the synthetic map below, not taken from
the code under test. Map 1 (match 1, map_partition 1), instances by ``round_start_tick``:

    rst    round  decided  restore burst   note
    500    1      yes      tick 1000       live start; the burst follows a first freeze end (700)
    3200   2      yes      tick 3500       negative control: not decided, an aborted attempt
    7000   3      yes      none

Events of the map (id, tick, instance, event type) and what the rule does with them:

    e01  500  500   round_start         restored start row
    e02  500  500   freeze_time_start   restored start row
    e03  700  500   freeze_time_end     between start and burst: voided
    e04  800  500   kill                between start and burst: voided
    e05  1000 500   freeze_time_start   at the burst tick: restored
    e06  1200 500   freeze_time_end     after the burst: live
    e07  2000 500   kill                live
    e08  3100 500   freeze_time_start   after the end (3000): post-round, not restored
    e09  3200 3200  round_start         restored when instance 3200 is decided
    e10  3200 3200  freeze_time_start   restored when decided
    e11  3400 3200  freeze_time_end     voided
    e12  3500 3200  freeze_time_start   at the burst tick: restored when decided
    e13  3600 3200  freeze_time_end     live (aborted when undecided)
    e14  7000 7000  round_start         no burst: live, not restored
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Sequence, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import (
    _with_metadata_columns,
    arrow_table,
    make_local_config,
    write_bronze_table,
)

_MATCH_DATE = date(2026, 3, 21)
_T, _CT = 2, 3

# (event_id, tick, round_start_tick, round label, event_type)
_EVENTS: List[Tuple[str, int, int, int, str]] = [
    ("e01", 500, 500, 1, "round_start"),
    ("e02", 500, 500, 1, "freeze_time_start"),
    ("e03", 700, 500, 1, "freeze_time_end"),
    ("e04", 800, 500, 1, "kill"),
    ("e05", 1000, 500, 1, "freeze_time_start"),
    ("e06", 1200, 500, 1, "freeze_time_end"),
    ("e07", 2000, 500, 1, "kill"),
    ("e08", 3100, 500, 1, "freeze_time_start"),
    ("e09", 3200, 3200, 2, "round_start"),
    ("e10", 3200, 3200, 2, "freeze_time_start"),
    ("e11", 3400, 3200, 2, "freeze_time_end"),
    ("e12", 3500, 3200, 2, "freeze_time_start"),
    ("e13", 3600, 3200, 2, "freeze_time_end"),
    ("e14", 7000, 7000, 3, "round_start"),
]
# (tick, round_start_tick, round label, old_is_freezetime, new_is_freezetime)
_FREEZE_CHANGES = [
    (500, 500, 1, False, True),    # freeze start of the round: restored
    (700, 500, 1, True, False),    # first freeze end, before the burst: voided
    (1000, 500, 1, False, True),   # freeze start emitted by the restore: restored
    (1200, 500, 1, True, False),   # live freeze end
    (3100, 500, 1, False, True),   # end-of-round freeze after round end: post-round
    (3200, 3200, 2, False, True),
    (3400, 3200, 2, True, False),
    (3500, 3200, 2, False, True),
    (3600, 3200, 2, True, False),
    (7000, 7000, 3, False, True),
]
_BURSTS = [(500, 1000), (3200, 3500)]  # (round_start_tick, tick)

# What the rule keeps for map 1 when instance 3200 is decided / undecided:
# event_id -> is_restored_start.
_KEPT_DECIDED = {
    "e01": True, "e02": True, "e05": True, "e06": False, "e07": False, "e08": False,
    "e09": True, "e10": True, "e12": True, "e13": False, "e14": False,
}
_KEPT_ROUND_2_UNDECIDED = {
    "e01": True, "e02": True, "e05": True, "e06": False, "e07": False, "e08": False,
    "e13": False, "e14": False,
}


def _round_events_table(round_2_start: int, round_1_end: int) -> pa.Table:
    spec = [(1, 500, round_1_end), (2, round_2_start, 6000), (3, 7000, 9000)]
    n = len(spec)
    rows: Dict[str, Any] = {
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [_MATCH_DATE] * n,
        "round_num": [s[0] for s in spec],
        "round_start_count": [1] * n,
        "start_tick": [s[1] for s in spec],
        "end_tick": [s[2] for s in spec],
        "winner_team": [_T] * n,
        "ct_score": [s[0] for s in spec],
        "t_score": [0] * n,
        "round_end_reason": [1] * n,
        "t_clan_name": ["ClanA"] * n,
        "ct_clan_name": ["ClanB"] * n,
    }
    types: Dict[str, pa.DataType] = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "round_num": pa.int64(), "round_start_count": pa.int64(), "start_tick": pa.int64(),
        "end_tick": pa.int64(), "winner_team": pa.int64(), "ct_score": pa.int64(),
        "t_score": pa.int64(), "round_end_reason": pa.int64(), "t_clan_name": pa.string(),
        "ct_clan_name": pa.string(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def _kill_events_table() -> pa.Table:
    """Ten World self-kills (distinct ids) at each burst tick, plus one ordinary kill per round."""
    ordinary = [(800, 500, 1), (2000, 500, 1), (3450, 3200, 2), (7100, 7000, 3)]
    rows: List[Dict[str, Any]] = [
        {"tick": t, "rst": rst, "label": label, "killer": 111, "victim": 222,
         "killer_name": "killerA", "victim_name": "killerB", "weapon": 303}
        for t, rst, label in ordinary
    ]
    for rst, tick in _BURSTS:
        for i in range(10):
            rows.append(
                {"tick": tick, "rst": rst, "label": 1 if rst == 500 else 2, "killer": 9000 + i,
                 "victim": 9000 + i, "killer_name": f"world{i}", "victim_name": f"world{i}",
                 "weapon": 407}
            )
    n = len(rows)
    data: Dict[str, Any] = {
        "tick": [r["tick"] for r in rows],
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [_MATCH_DATE] * n,
        "round_num": [r["label"] for r in rows],
        "round_start_tick": [r["rst"] for r in rows],
        "killer_steam_id": [r["killer"] for r in rows],
        "victim_steam_id": [r["victim"] for r in rows],
        "killer_name": [r["killer_name"] for r in rows],
        "victim_name": [r["victim_name"] for r in rows],
        "weapon_type": [r["weapon"] for r in rows],
    }
    types: Dict[str, pa.DataType] = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(),
        "match_date": pa.date32(), "round_num": pa.int64(), "round_start_tick": pa.int64(),
        "killer_steam_id": pa.int64(), "victim_steam_id": pa.int64(),
        "killer_name": pa.string(), "victim_name": pa.string(), "weapon_type": pa.int64(),
    }
    _with_metadata_columns(data, types, n)
    return arrow_table(data, types)


def _event_columns(events: Sequence[Tuple[str, int, int, int, str]], repeat: int = 1):
    """Common columns of an event table with ``repeat`` rows per event (one per team or player)."""
    rep = [e for e in events for _ in range(repeat)]
    n = len(rep)
    rows: Dict[str, Any] = {
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [_MATCH_DATE] * n,
        "event_id": [e[0] for e in rep],
        "tick": [e[1] for e in rep],
        "round_num": [e[3] for e in rep],
        "round_start_count": [1] * n,
        "round_start_tick": [e[2] for e in rep],
        "game_time": [1.0] * n,
        "event_type": [e[4] for e in rep],
        "event_subtype": [e[4] for e in rep],
        "source_table": ["round_events"] * n,
    }
    types: Dict[str, pa.DataType] = {
        "match_id": pa.int64(), "map_partition": pa.int64(), "match_date": pa.date32(),
        "event_id": pa.string(), "tick": pa.int64(), "round_num": pa.int64(),
        "round_start_count": pa.int64(), "round_start_tick": pa.int64(),
        "game_time": pa.float64(), "event_type": pa.string(), "event_subtype": pa.string(),
        "source_table": pa.string(),
    }
    return rep, rows, types


def _event_index_table() -> pa.Table:
    rep, rows, types = _event_columns(_EVENTS)
    _with_metadata_columns(rows, types, len(rep))
    return arrow_table(rows, types)


def _money(event_type: str, team: int) -> int:
    # start snapshots carry the 4,000 start money, the live freeze end the spent money
    return 4000 if event_type != "freeze_time_end" else (550 if team == _T else 600)


def _team_event_states_table() -> pa.Table:
    rep, rows, types = _event_columns(_EVENTS, repeat=2)
    teams = [_T, _CT] * len(_EVENTS)
    n = len(rep)
    rows.update(
        {
            "team": teams,
            "score": [0] * n,
            "money": [_money(e[4], t) for e, t in zip(rep, teams)],
            "equipment_value": [1000] * n,
            "clan_name": ["ClanA" if t == _T else "ClanB" for t in teams],
            "alive_players": [5] * n,
        }
    )
    types.update(
        {"team": pa.int64(), "score": pa.int64(), "money": pa.int64(),
         "equipment_value": pa.int64(), "clan_name": pa.string(), "alive_players": pa.int64()}
    )
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def _player_event_states_table() -> pa.Table:
    rep, rows, types = _event_columns(_EVENTS)
    n = len(rep)
    # The instance of a player row comes from event_index through event_id.
    for name in ("round_start_count", "round_start_tick"):
        rows.pop(name)
        types.pop(name)
    rows.update(
        {
            "steam_id_64": [111] * n,
            "player_name": ["killerA"] * n,
            "team": [_T] * n,
            "inventory": ["[]"] * n,
            "health": [100] * n,
            "armor": [100] * n,
            "money": [4000] * n,
            "equipment_value": [1000] * n,
        }
    )
    types.update(
        {"steam_id_64": pa.int64(), "player_name": pa.string(), "team": pa.int64(),
         "inventory": pa.string(), "health": pa.int64(), "armor": pa.int64(),
         "money": pa.int64(), "equipment_value": pa.int64()}
    )
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def _freeze_events_table() -> pa.Table:
    n = len(_FREEZE_CHANGES)
    rows: Dict[str, Any] = {
        "tick": [c[0] for c in _FREEZE_CHANGES],
        "match_id": [1] * n,
        "map_partition": [1] * n,
        "match_date": [_MATCH_DATE] * n,
        "round_num": [c[2] for c in _FREEZE_CHANGES],
        "round_start_count": [1] * n,
        "round_start_tick": [c[1] for c in _FREEZE_CHANGES],
        "game_time": [1.0] * n,
        "old_is_freezetime": [c[3] for c in _FREEZE_CHANGES],
        "new_is_freezetime": [c[4] for c in _FREEZE_CHANGES],
        "round_time_from_freeze_end": [None] * n,
        "is_tactical_pause": [False] * n,
    }
    types: Dict[str, pa.DataType] = {
        "tick": pa.int64(), "match_id": pa.int64(), "map_partition": pa.int64(),
        "match_date": pa.date32(), "round_num": pa.int64(), "round_start_count": pa.int64(),
        "round_start_tick": pa.int64(), "game_time": pa.float64(),
        "old_is_freezetime": pa.bool_(), "new_is_freezetime": pa.bool_(),
        "round_time_from_freeze_end": pa.float64(), "is_tactical_pause": pa.bool_(),
    }
    _with_metadata_columns(rows, types, n)
    return arrow_table(rows, types)


def _write_bronze(bronze_root: Path, *, round_2_start: int, round_1_end: int) -> None:
    write_bronze_table(bronze_root, "round_events", _round_events_table(round_2_start, round_1_end))
    write_bronze_table(bronze_root, "kill_events", _kill_events_table())
    write_bronze_table(bronze_root, "event_index", _event_index_table())
    write_bronze_table(bronze_root, "freeze_time_changed_events", _freeze_events_table())
    write_bronze_table(bronze_root, "team_event_states", _team_event_states_table())
    write_bronze_table(bronze_root, "player_event_states", _player_event_states_table())


def _run_all(tmp_path: Path, *, round_2_start: int = 3200, round_1_end: int = 3000):
    """Run the four entities that hold start rows; returns (silver root, event_index stats)."""
    bronze_root = tmp_path / "bronze"
    _write_bronze(bronze_root, round_2_start=round_2_start, round_1_end=round_1_end)
    output_root = tmp_path / "silver"
    event_index_stats: Dict[str, Any] = {}
    for entity in ("event_index", "freeze_events", "team_event_states", "player_event_states"):
        config = make_local_config(bronze_root)
        config.data_quality.clan_name_cleaning["enabled"] = False
        config.monitoring.track_metrics = True
        pipeline = DUCKDB_PIPELINE_REGISTRY[entity](duckdb.connect(":memory:"), config)
        pipeline.run(write_output=True, output_path=str(output_root))
        if entity == "event_index":
            event_index_stats = pipeline.stats["round_instances"]
    return output_root, event_index_stats


def _read(output_root: Path, table: str) -> List[Dict[str, Any]]:
    return DeltaTable(str(output_root / table)).to_pyarrow_table().to_pylist()


def _flag_by_event(rows: List[Dict[str, Any]]) -> Dict[str, bool]:
    flags: Dict[str, bool] = {}
    for row in rows:
        flags.setdefault(row["event_id"], row["is_restored_start"])
        assert flags[row["event_id"]] == row["is_restored_start"]
    return flags


@pytest.fixture(scope="module")
def decided_run(tmp_path_factory):
    return _run_all(tmp_path_factory.mktemp("decided"))


@pytest.fixture(scope="module")
def undecided_round_2_run(tmp_path_factory):
    # One change from the valid case: round 2 is decided by an instance that starts at 3400, so
    # the instance at 3200 (same rows, same burst) is an aborted attempt.
    return _run_all(tmp_path_factory.mktemp("undecided"), round_2_start=3400)


@pytest.mark.parametrize("table", ["event_index", "team_event_states", "player_event_states"])
def test_start_rows_survive_the_restore_and_rows_between_stay_voided(decided_run, table):
    output_root, _ = decided_run
    assert _flag_by_event(_read(output_root, table)) == _KEPT_DECIDED


@pytest.mark.parametrize("table", ["event_index", "team_event_states", "player_event_states"])
def test_nothing_of_an_aborted_instance_is_restored(undecided_round_2_run, table):
    output_root, _ = undecided_round_2_run
    rows = _read(output_root, table)
    assert _flag_by_event(rows) == _KEPT_ROUND_2_UNDECIDED
    # the aborted attempt keeps only its live row, flagged aborted and not restored
    aborted = [r for r in rows if r["round_start_tick"] == 3200]
    assert {r["event_id"] for r in aborted} == {"e13"}
    assert all(r["is_aborted_instance"] and not r["is_restored_start"] for r in aborted)


def test_freeze_events_keep_the_freeze_starts_of_the_restored_round(decided_run):
    output_root, _ = decided_run
    kept = sorted(
        (r["tick"], r["new_is_freezetime"], r["is_restored_start"])
        for r in _read(output_root, "freeze_events")
    )
    assert kept == [
        (500, True, True),      # freeze start of the round
        (1000, True, True),     # freeze start emitted by the restore, at the burst tick
        (1200, False, False),   # live freeze end
        (3100, True, False),    # post-round freeze
        (3200, True, True),
        (3500, True, True),
        (3600, False, False),
        (7000, True, False),
    ]


def test_freeze_events_of_an_aborted_instance_stay_voided(undecided_round_2_run):
    output_root, _ = undecided_round_2_run
    rows = [r for r in _read(output_root, "freeze_events") if r["round_start_tick"] == 3200]
    assert [(r["tick"], r["is_aborted_instance"], r["is_restored_start"]) for r in rows] == [
        (3600, True, False)
    ]


def test_restored_start_rows_hold_the_start_money_and_the_live_freeze_end_the_spent_money(decided_run):
    output_root, _ = decided_run
    money: Dict[str, List[int]] = {}
    for r in _read(output_root, "team_event_states"):
        if r["round_start_tick"] == 500 and r["event_id"] in ("e01", "e02", "e05", "e06"):
            money.setdefault(r["event_id"], []).append(r["money"])
    # both teams hold 4,000 at the start; after buying they hold 550 and 600 (T, CT)
    assert {event: sorted(values) for event, values in money.items()} == {
        "e01": [4000, 4000], "e02": [4000, 4000], "e05": [4000, 4000], "e06": [550, 600],
    }


def test_statistics_count_the_restored_rows_and_the_remaining_voided_rows(decided_run):
    _, stats = decided_run
    # event_index: e01 e02 e05 e09 e10 e12 restored; e03 e04 e11 stay voided
    assert (stats["restored_start_rows"], stats["removed_voided"]) == (6, 3)


def test_a_burst_after_the_round_end_does_not_restore_a_post_round_freeze_start(tmp_path):
    # Round 1 ends at 900, before its burst at 1000: the freeze start at the burst tick lies
    # after the end of the decided instance (post-round) and stays removed; the start rows stay.
    output_root, _ = _run_all(tmp_path, round_1_end=900)
    rows = [r for r in _read(output_root, "event_index") if r["round_start_tick"] == 500]
    assert {r["event_id"]: r["is_restored_start"] for r in rows} == {
        "e01": True, "e02": True, "e06": False, "e07": False, "e08": False,
    }
