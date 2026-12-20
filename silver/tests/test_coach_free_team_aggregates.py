"""Silver team aggregates without non-players, end to end on local Delta fixtures.

Expected values come from the spec (S1) and the coach census section 3.2 / 5, worked out by
hand below:

* one CT side with five players (money 4,000, equipment 3,000 each) and an untagged coach
  that never kills or moves (money 16,000, equipment 8,000);
* a second CT-side member that is a tagged coach: no player rows at all, but the parser
  counted it in the team rows (alive 6 at start events);
* the team rows of the parser therefore read money 20,000 + 16,000 + 16,000 = 52,000 and
  alive 7 at round start; the DQ filter ``alive_players BETWEEN 0 AND 5`` dropped them.
  Silver must keep them with the five players' values: money 20,000, equipment 15,000,
  alive 5.

Two regressions of the trial (report 4.1 and 4.2):

* the parser's team equipment value counts alive members only, money counts every member: a
  T player that is dead at round end leaves money 20,000, equipment 12,000, alive 4;
* five CT players holding the money sentinel 2,147,483,647 sum beyond int32: the day must not
  abort and the CT row keeps the parser money.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import (
    PlayerEventStatesDuckDBPipeline,
    PlayerStatesDuckDBPipeline,
    TeamEventStatesDuckDBPipeline,
    TeamStatesDuckDBPipeline,
)

from duckdb_golden_helpers import make_local_config, write_bronze_table

MATCH = 2390001
DAY = date(2026, 7, 1)
T_SIDE, CT_SIDE = 2, 3
T_IDS = [76561198000000001 + i for i in range(5)]
CT_IDS = [76561198000000011 + i for i in range(5)]
COACH = 76561198000000099
PLAYER_MONEY, PLAYER_EQUIPMENT = 4000, 3000
COACH_MONEY, COACH_EQUIPMENT = 16000, 8000
TAGGED_COACH_MONEY, TAGGED_COACH_EQUIPMENT = 16000, 8000

# (event_id, event_type, tick, x offset of every id from its freeze-end position)
EVENTS = [
    ("E1", "round_start", 1000, 0.0),
    ("E2", "freeze_time_start", 1001, 0.0),
    ("E3", "freeze_time_end", 2000, 0.0),
    ("E4", "round_end", 3000, 100.0),
]

POSITION = pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])


def _position(x):
    return {"x": x, "y": 20.0, "z": 0.0}


def _player_event_rows(coach_present=True, ct_money=PLAYER_MONEY, dead_t_at_round_end=False):
    rows = []
    ids = [(i, T_SIDE) for i in T_IDS] + [(i, CT_SIDE) for i in CT_IDS]
    if coach_present:
        ids.append((COACH, CT_SIDE))
    for event_id, event_type, tick, offset in EVENTS:
        for steam_id, side in ids:
            is_coach = steam_id == COACH
            moves = offset if not is_coach else 0.0
            money = COACH_MONEY if is_coach else (ct_money if side == CT_SIDE else PLAYER_MONEY)
            dead = dead_t_at_round_end and event_id == "E4" and steam_id == T_IDS[4]
            rows.append(
                {
                    "event_id": event_id,
                    "event_type": event_type,
                    "event_subtype": "",
                    "source_table": "round_events",
                    "match_id": MATCH,
                    "map_partition": 0,  # bronze numbers a single-map demo 0
                    "match_date": DAY,
                    "round_num": 1,
                    "tick": tick,
                    "game_time": float(tick) / 64.0,
                    "steam_id_64": steam_id,
                    "player_name": f"p{steam_id % 1000}",
                    "team": side,
                    "is_alive": not dead,
                    "health": 0 if dead else 100,
                    "armor": 100,
                    "money": money,
                    "equipment_value": COACH_EQUIPMENT if is_coach else PLAYER_EQUIPMENT,
                    "position": _position(10.0 + moves),
                    "inventory": "[]",
                }
            )
    return rows


def _team_event_rows(t_alive_at_round_end=5):
    rows = []
    for event_id, event_type, tick, _ in EVENTS:
        t_alive = t_alive_at_round_end if event_id == "E4" else 5
        for side, money, equipment, alive in (
            (T_SIDE, 5 * PLAYER_MONEY, t_alive * PLAYER_EQUIPMENT, t_alive),
            # five players + untagged coach + tagged coach (no player rows)
            (
                CT_SIDE,
                5 * PLAYER_MONEY + COACH_MONEY + TAGGED_COACH_MONEY,
                5 * PLAYER_EQUIPMENT + COACH_EQUIPMENT + TAGGED_COACH_EQUIPMENT,
                7,
            ),
        ):
            rows.append(
                {
                    "event_id": event_id,
                    "event_type": event_type,
                    "event_subtype": "",
                    "source_table": "round_events",
                    "match_id": MATCH,
                    "map_partition": 0,
                    "match_date": DAY,
                    "round_num": 1,
                    "tick": tick,
                    "game_time": float(tick) / 64.0,
                    "team": side,
                    "money": money,
                    "equipment_value": equipment,
                    "alive_players": alive,
                    "clan_name": "Alpha" if side == T_SIDE else "Bravo",
                }
            )
    return rows


def _kill_rows():
    return [
        {
            "match_id": MATCH,
            "map_partition": 0,
            "match_date": DAY,
            "round_num": 1,
            "tick": 2500,
            "killer_steam_id": T_IDS[0],
            "victim_steam_id": CT_IDS[0],
            "weapon_type": 301,
            # the World also "kills" the coach: it is not a kill by the coach
        },
        {
            "match_id": MATCH,
            "map_partition": 0,
            "match_date": DAY,
            "round_num": 1,
            "tick": 2600,
            "killer_steam_id": COACH,
            "victim_steam_id": COACH,
            "weapon_type": 407,
        },
    ]


def _player_state_rows():
    """Periodic player/team snapshots of one tick (the team_states key is round, tick, side)."""
    players = []
    teams = []
    tick = 2100
    for steam_id, side in [(i, T_SIDE) for i in T_IDS] + [(i, CT_SIDE) for i in CT_IDS] + [(COACH, CT_SIDE)]:
        is_coach = steam_id == COACH
        players.append(
            {
                "match_id": MATCH,
                "map_partition": 0,
                "match_date": DAY,
                "round_num": 1,
                "tick": tick,
                "game_time": 33.0,
                "steam_id_64": steam_id,
                "player_name": f"p{steam_id % 1000}",
                "clan_name": "Alpha" if side == T_SIDE else "Bravo",
                "team": side,
                "health": 100,
                "armor": 100,
                "money": COACH_MONEY if is_coach else PLAYER_MONEY,
                "equipment_value": COACH_EQUIPMENT if is_coach else PLAYER_EQUIPMENT,
                "view_x": 0.0,
                "view_y": 0.0,
                "is_alive": True,
                "is_ducking": False,
                "is_walking": False,
                "is_scoped": False,
                "is_planting": False,
                "is_defusing": False,
                "inventory": {"has_defuse": False, "weapons": [{"name": "AK-47"}]},
            }
        )
    for side, money, equipment, alive in (
        (T_SIDE, 5 * PLAYER_MONEY, 5 * PLAYER_EQUIPMENT, 5),
        (
            CT_SIDE,
            5 * PLAYER_MONEY + COACH_MONEY + TAGGED_COACH_MONEY,
            5 * PLAYER_EQUIPMENT + COACH_EQUIPMENT + TAGGED_COACH_EQUIPMENT,
            7,
        ),
    ):
        teams.append(
            {
                "match_id": MATCH,
                "map_partition": 0,
                "match_date": DAY,
                "round_num": 1,
                "round_start_tick": 1000,
                "tick": tick,
                "game_time": 33.0,
                "team": side,
                "score": 0,
                "money": money,
                "equipment_value": equipment,
                "clan_name": "Alpha" if side == T_SIDE else "Bravo",
                "alive_players": alive,
            }
        )
    return players, teams


def _write(bronze_root: Path, name: str, rows, int32_columns=()):
    table = pa.Table.from_pylist(rows)
    for column in int32_columns:  # the parser writes money as int32
        table = table.set_column(
            table.schema.get_field_index(column), column, table[column].cast(pa.int32())
        )
    write_bronze_table(bronze_root, name, table)


def _fixture(
    tmp_path,
    *,
    with_kills=True,
    with_player_events=True,
    ct_player_money=PLAYER_MONEY,
    dead_t_at_round_end=False,
):
    bronze_root = tmp_path / "bronze"
    _write(
        bronze_root,
        "team_event_states",
        _team_event_rows(t_alive_at_round_end=4 if dead_t_at_round_end else 5),
        int32_columns=("money",),
    )
    if with_player_events:
        _write(
            bronze_root,
            "player_event_states",
            _player_event_rows(ct_money=ct_player_money, dead_t_at_round_end=dead_t_at_round_end),
            int32_columns=("money",),
        )
    if with_kills:
        _write(bronze_root, "kill_events", _kill_rows())
    players, teams = _player_state_rows()
    _write(bronze_root, "player_states", players)
    _write(bronze_root, "team_states", teams)
    return make_local_config(bronze_root)


def _run(pipeline_class, config, tmp_path, name):
    out = tmp_path / f"silver_{name}"
    pipeline = pipeline_class(duckdb.connect(":memory:"), config)
    pipeline.run(write_output=True, output_path=str(out))
    table = DeltaTable(str(out / name)).to_pyarrow_table()
    return table.to_pylist(), pipeline


def test_team_event_states_keep_the_start_rows_with_the_five_players_values(tmp_path):
    rows, pipeline = _run(TeamEventStatesDuckDBPipeline, _fixture(tmp_path), tmp_path, "team_event_states")
    by_key = {(r["event_id"], r["team_id"]): r for r in rows}

    # All four boundary rows of both sides survive (the CT rows had alive_players 7 before).
    assert sorted(by_key) == sorted((e[0], side) for e in EVENTS for side in (T_SIDE, CT_SIDE))
    for event_id, *_ in EVENTS:
        ct = by_key[(event_id, CT_SIDE)]
        assert (ct["money"], ct["equipment_value"], ct["alive_players"]) == (
            5 * PLAYER_MONEY,
            5 * PLAYER_EQUIPMENT,
            5,
        )
        t = by_key[(event_id, T_SIDE)]
        assert (t["money"], t["equipment_value"], t["alive_players"]) == (
            5 * PLAYER_MONEY,
            5 * PLAYER_EQUIPMENT,
            5,
        )
    assert pipeline.stats["non_player_detection"]["days"]["2026-07-01"]["non_players"] == 1


def test_without_player_rows_the_team_rows_keep_the_parser_values_and_the_guard_drops_them(tmp_path):
    config = _fixture(tmp_path, with_player_events=False)
    rows, pipeline = _run(TeamEventStatesDuckDBPipeline, config, tmp_path, "team_event_states")
    # CT rows have alive_players 7: the DQ guard (alive 0..5) still applies to the parser values.
    assert {r["team_id"] for r in rows} == {T_SIDE}
    day_stats = pipeline.stats["non_player_detection"]["days"]["2026-07-01"]
    assert day_stats["available"] is False
    assert day_stats["team_aggregates"].startswith("unchanged")


def test_without_kill_events_nobody_is_left_out_but_tagged_coaches_still_are(tmp_path):
    # Detection needs kills (precision first): unavailable, so the untagged coach's rows stay
    # in the sums; the five-player-rows recompute still removes the tagged coach's share.
    config = _fixture(tmp_path, with_kills=False)
    rows, pipeline = _run(TeamEventStatesDuckDBPipeline, config, tmp_path, "team_event_states")
    # CT: five players + the untagged coach = alive 6 > 5, so the guard drops the CT rows.
    assert {r["team_id"] for r in rows} == {T_SIDE}
    assert pipeline.stats["non_player_detection"]["days"]["2026-07-01"]["available"] is False


def test_team_states_use_the_same_aggregation(tmp_path):
    rows, _ = _run(TeamStatesDuckDBPipeline, _fixture(tmp_path), tmp_path, "team_states")
    by_side = {r["team_id"]: r for r in rows}
    assert set(by_side) == {T_SIDE, CT_SIDE}
    ct = by_side[CT_SIDE]
    assert (ct["money"], ct["equipment_value"], ct["alive_players"]) == (
        5 * PLAYER_MONEY,
        5 * PLAYER_EQUIPMENT,
        5,
    )


def test_player_event_states_keep_the_non_player_rows_and_flag_them(tmp_path):
    rows, _ = _run(PlayerEventStatesDuckDBPipeline, _fixture(tmp_path), tmp_path, "player_event_states")
    assert len(rows) == len(EVENTS) * 11
    flagged = {r["steam_id_64"] for r in rows if r["is_non_player"]}
    assert flagged == {COACH}
    assert all(r["is_non_player"] is False for r in rows if r["steam_id_64"] != COACH)


def test_player_states_flag_the_non_player_too(tmp_path):
    rows, _ = _run(PlayerStatesDuckDBPipeline, _fixture(tmp_path), tmp_path, "player_states")
    assert len(rows) == 11
    assert {r["steam_id_64"] for r in rows if r["is_non_player"]} == {COACH}


def test_flag_is_unknown_when_detection_is_unavailable(tmp_path):
    config = _fixture(tmp_path, with_kills=False)
    rows, _ = _run(PlayerEventStatesDuckDBPipeline, config, tmp_path, "player_event_states")
    assert {r["is_non_player"] for r in rows} == {None}


def test_team_event_states_equipment_counts_alive_players_only_and_money_counts_all(tmp_path):
    # Parser rule (report 4.1): one T player is dead at round end.
    config = _fixture(tmp_path, dead_t_at_round_end=True)
    rows, _ = _run(TeamEventStatesDuckDBPipeline, config, tmp_path, "team_event_states")
    by_key = {(r["event_id"], r["team_id"]): r for r in rows}
    t_round_end = by_key[("E4", T_SIDE)]
    assert (t_round_end["money"], t_round_end["equipment_value"], t_round_end["alive_players"]) == (
        5 * PLAYER_MONEY,
        4 * PLAYER_EQUIPMENT,
        4,
    )
    t_round_start = by_key[("E1", T_SIDE)]
    assert t_round_start["equipment_value"] == 5 * PLAYER_EQUIPMENT


def test_money_sentinel_on_every_player_does_not_abort_the_day_and_keeps_the_parser_money(tmp_path):
    # Five CT players hold 2,147,483,647: their sum does not fit int32 (report 4.2).
    config = _fixture(tmp_path, ct_player_money=2147483647)
    rows, _ = _run(TeamEventStatesDuckDBPipeline, config, tmp_path, "team_event_states")
    by_key = {(r["event_id"], r["team_id"]): r for r in rows}
    for event_id, *_ in EVENTS:
        ct = by_key[(event_id, CT_SIDE)]
        # parser money 5 * 4,000 + 16,000 + 16,000; equipment and alive are still recomputed
        assert ct["money"] == 5 * PLAYER_MONEY + COACH_MONEY + TAGGED_COACH_MONEY
        assert (ct["equipment_value"], ct["alive_players"]) == (5 * PLAYER_EQUIPMENT, 5)
        t = by_key[(event_id, T_SIDE)]
        assert t["money"] == 5 * PLAYER_MONEY
