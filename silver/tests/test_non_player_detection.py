"""Non-player detection and coach-free team aggregates (spec S1).

Expected values come from the spec (``docs/planning/silver-boundary-rows-spec.md`` S1) and
the coach census (``coach-census.md`` section 5), written down here independently
of the code:

* a steam id is a non-player for the map when it has no kill (World self-kills, weapon 407,
  excluded) and never moves more than 64 units between freeze end and round end in any
  round of the map;
* team ``money``, ``equipment_value`` and ``alive_players`` are the sums over the player
  rows of the same event and side without non-players;
* a player with kills stays a player even when registered as a coach elsewhere.

Every negative case is the valid case (a 5+5 map in which everybody moves) with one change.
"""

from __future__ import annotations

import duckdb
import pyarrow as pa
import pytest

from silver.pipeline import non_player_detection as npd

MATCH = 2390001
MAP = 1
T_SIDE, CT_SIDE = 2, 3
T_IDS = [76561198000000001, 76561198000000002, 76561198000000003, 76561198000000004, 76561198000000005]
CT_IDS = [76561198000000011, 76561198000000012, 76561198000000013, 76561198000000014, 76561198000000015]
COACH = 76561198000000099
ROUNDS = (1, 2, 3)

MONEY = 1000
EQUIPMENT = 2000
COACH_MONEY = 16000
COACH_EQUIPMENT = 8000
INT32_MAX = 2147483647

POSITION_TYPE = pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])
BOUNDARY_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("round_num", pa.int64()),
        ("event_type", pa.string()),
        ("tick", pa.int64()),
        ("steam_id_64", pa.int64()),
        ("team", pa.int64()),
        ("position", POSITION_TYPE),
    ]
)
KILL_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("killer_steam_id", pa.int64()),
        ("weapon_type", pa.int64()),
    ]
)
RIFLE = 301


def _boundary_rows(steam_id, side, *, match=MATCH, map_partition=MAP, rounds=ROUNDS, moved=100.0):
    """Freeze-end and round-end rows of one id; ``moved`` units of x between the two."""
    rows = []
    for round_num in rounds:
        tick = round_num * 1000
        rows.append((match, map_partition, round_num, "freeze_time_end", tick, steam_id, side, (10.0, 20.0, 0.0)))
        rows.append((match, map_partition, round_num, "round_end", tick + 500, steam_id, side, (10.0 + moved, 20.0, 0.0)))
    return rows


def _valid_map_boundary_rows():
    rows = []
    for steam_id in T_IDS:
        rows += _boundary_rows(steam_id, T_SIDE)
    for steam_id in CT_IDS:
        rows += _boundary_rows(steam_id, CT_SIDE)
    return rows


def _boundary_table(rows):
    return pa.Table.from_pylist(
        [
            dict(zip(BOUNDARY_SCHEMA.names, row[:-1] + ({"x": row[-1][0], "y": row[-1][1], "z": row[-1][2]},)))
            for row in rows
        ],
        schema=BOUNDARY_SCHEMA,
    )


def _kill_table(kills):
    return pa.Table.from_pylist(
        [dict(zip(KILL_SCHEMA.names, (MATCH, MAP, killer, weapon))) for killer, weapon in kills],
        schema=KILL_SCHEMA,
    )


def _valid_map_kills():
    return [(T_IDS[0], RIFLE), (CT_IDS[0], RIFLE)]


def _non_players(boundary_rows, kills):
    con = duckdb.connect(":memory:")
    con.register("boundary_rows", _boundary_table(boundary_rows))
    con.register("kill_rows", _kill_table(kills))
    sql = npd.non_player_ids_sql("boundary_rows", "kill_rows")
    return sorted(row[2] for row in con.execute(sql).fetchall())


# ---------------------------------------------------------------------------
# Detection rule
# ---------------------------------------------------------------------------


def test_map_where_every_id_is_active_has_no_non_player():
    assert _non_players(_valid_map_boundary_rows(), _valid_map_kills()) == []


def test_sixth_id_without_kills_or_movement_is_a_non_player():
    rows = _valid_map_boundary_rows() + _boundary_rows(COACH, CT_SIDE, moved=0.0)
    assert _non_players(rows, _valid_map_kills()) == [COACH]


def test_sixth_id_with_a_kill_stays_a_player():
    # Player-coach (nikitea in the census): registered as a coach elsewhere, plays here.
    rows = _valid_map_boundary_rows() + _boundary_rows(COACH, CT_SIDE, moved=0.0)
    assert _non_players(rows, _valid_map_kills() + [(COACH, RIFLE)]) == []


def test_world_self_kill_does_not_count_as_a_kill():
    rows = _valid_map_boundary_rows() + _boundary_rows(COACH, CT_SIDE, moved=0.0)
    assert _non_players(rows, _valid_map_kills() + [(COACH, npd.WORLD_WEAPON_TYPE)]) == [COACH]


def test_kill_with_unknown_weapon_counts_as_a_kill():
    rows = _valid_map_boundary_rows() + _boundary_rows(COACH, CT_SIDE, moved=0.0)
    con = duckdb.connect(":memory:")
    con.register("boundary_rows", _boundary_table(rows))
    kills = pa.Table.from_pylist(
        [{"match_id": MATCH, "map_partition": MAP, "killer_steam_id": COACH, "weapon_type": None}],
        schema=KILL_SCHEMA,
    )
    con.register("kill_rows", kills)
    assert con.execute(npd.non_player_ids_sql("boundary_rows", "kill_rows")).fetchall() == []


@pytest.mark.parametrize(
    "moved, expected",
    [
        (64.0, [COACH]),  # "more than 64 units": exactly 64 is idle
        (64.5, []),
        (65.0, []),
        (63.0, [COACH]),
    ],
)
def test_movement_threshold_is_more_than_64_units(moved, expected):
    rows = _valid_map_boundary_rows() + _boundary_rows(COACH, CT_SIDE, moved=moved)
    assert _non_players(rows, _valid_map_kills()) == expected


def test_movement_in_a_single_round_is_enough():
    rows = _valid_map_boundary_rows()
    rows += _boundary_rows(COACH, CT_SIDE, rounds=(1, 2), moved=0.0)
    rows += _boundary_rows(COACH, CT_SIDE, rounds=(3,), moved=200.0)
    assert _non_players(rows, _valid_map_kills()) == []


def test_movement_is_measured_in_the_horizontal_plane():
    rows = _valid_map_boundary_rows()
    for round_num in ROUNDS:
        tick = round_num * 1000
        rows.append((MATCH, MAP, round_num, "freeze_time_end", tick, COACH, CT_SIDE, (10.0, 20.0, 0.0)))
        rows.append((MATCH, MAP, round_num, "round_end", tick + 500, COACH, CT_SIDE, (10.0, 20.0, 500.0)))
    assert _non_players(rows, _valid_map_kills()) == [COACH]


def test_short_idle_id_is_excluded_without_removing_a_real_player():
    bot = 0
    rows = _valid_map_boundary_rows() + _boundary_rows(bot, T_SIDE, rounds=(1,), moved=0.0)
    assert _non_players(rows, _valid_map_kills()) == [bot]


def test_id_that_never_reaches_a_round_end_has_no_movement_and_is_a_non_player():
    rows = _valid_map_boundary_rows()
    rows.append((MATCH, MAP, 1, "freeze_time_end", 1000, COACH, CT_SIDE, (10.0, 20.0, 0.0)))
    assert _non_players(rows, _valid_map_kills()) == [COACH]


def test_the_rule_works_per_map():
    # The same id idles on map 1 and plays on map 2.
    rows = _valid_map_boundary_rows() + _boundary_rows(COACH, CT_SIDE, moved=0.0)
    rows += _boundary_rows(COACH, CT_SIDE, map_partition=2, moved=150.0)
    result = duckdb.connect(":memory:")
    result.register("boundary_rows", _boundary_table(rows))
    result.register("kill_rows", _kill_table(_valid_map_kills()))
    found = result.execute(npd.non_player_ids_sql("boundary_rows", "kill_rows")).fetchall()
    assert found == [(MATCH, MAP, COACH)]


def test_a_kill_on_another_map_does_not_count():
    rows = _valid_map_boundary_rows() + _boundary_rows(COACH, CT_SIDE, moved=0.0)
    con = duckdb.connect(":memory:")
    con.register("boundary_rows", _boundary_table(rows))
    other_map_kill = pa.Table.from_pylist(
        [{"match_id": MATCH, "map_partition": 2, "killer_steam_id": COACH, "weapon_type": RIFLE}],
        schema=KILL_SCHEMA,
    )
    con.register("kill_rows", pa.concat_tables([_kill_table(_valid_map_kills()), other_map_kill]))
    assert con.execute(npd.non_player_ids_sql("boundary_rows", "kill_rows")).fetchall() == [(MATCH, MAP, COACH)]


# ---------------------------------------------------------------------------
# Team aggregates at the one seam shared by team_event_states and team_states
# ---------------------------------------------------------------------------


def _player_rows(*, with_coach=False, coach_alive=True, duplicate_player=False, ct_money=MONEY):
    """Player rows of one event (``event_id`` E1), 5 players per side, plus an optional sixth id."""
    rows = []
    for side, ids in ((T_SIDE, T_IDS), (CT_SIDE, CT_IDS)):
        for steam_id in ids:
            money = ct_money if side == CT_SIDE else MONEY
            rows.append((MATCH, MAP, "E1", 1, 1000, steam_id, side, money, EQUIPMENT, True))
    if with_coach:
        rows.append((MATCH, MAP, "E1", 1, 1000, COACH, CT_SIDE, COACH_MONEY, COACH_EQUIPMENT, coach_alive))
    if duplicate_player:
        rows.append((MATCH, MAP, "E1", 1, 1000, T_IDS[0], T_SIDE, MONEY, EQUIPMENT, True))
    return rows


def _schemas(money_type):
    player = pa.schema(
        [
            ("match_id", pa.int64()),
            ("map_partition", pa.int64()),
            ("event_id", pa.string()),
            ("round_num", pa.int64()),
            ("tick", pa.int64()),
            ("steam_id_64", pa.int64()),
            ("team", pa.int64()),
            ("money", money_type),
            ("equipment_value", pa.int64()),
            ("is_alive", pa.bool_()),
        ]
    )
    team = pa.schema(
        [
            ("match_id", pa.int64()),
            ("map_partition", pa.int64()),
            ("event_id", pa.string()),
            ("round_num", pa.int64()),
            ("tick", pa.int64()),
            ("team", pa.int64()),
            ("money", money_type),
            ("equipment_value", pa.int64()),
            ("alive_players", pa.int64()),
        ]
    )
    return player, team


def _team_rows(*, ct_money=5 * MONEY, ct_equipment=5 * EQUIPMENT, ct_alive=5, map_partition=MAP, event_id="E1"):
    return [
        (MATCH, map_partition, event_id, 1, 1000, T_SIDE, 5 * MONEY, 5 * EQUIPMENT, 5),
        (MATCH, map_partition, event_id, 1, 1000, CT_SIDE, ct_money, ct_equipment, ct_alive),
    ]


def _recompute(team_rows, player_rows, non_player_ids, key=("event_id", "team"), money_type=pa.int64()):
    player_schema, team_schema = _schemas(money_type)
    con = duckdb.connect(":memory:")
    con.register("team_rows", pa.Table.from_pylist([dict(zip(team_schema.names, r)) for r in team_rows], schema=team_schema))
    con.register(
        "player_rows",
        pa.Table.from_pylist([dict(zip(player_schema.names, r)) for r in player_rows], schema=player_schema),
    )
    con.execute("CREATE TEMP TABLE non_players (match_id BIGINT, map_partition BIGINT, steam_id_64 BIGINT)")
    for steam_id in non_player_ids:
        con.execute("INSERT INTO non_players VALUES (?, ?, ?)", [MATCH, MAP, steam_id])
    sql = npd.recompute_team_aggregates_sql("team_rows", key, "player_rows", "non_players")
    result = con.execute(sql).fetch_arrow_table()
    assert result.schema.names == team_schema.names  # same columns, same order
    # The pipeline casts the result back to the bronze schema (duckdb_entity_pipelines.py).
    result = result.cast(team_schema)
    return {
        (row["event_id"], row["team"]): (row["money"], row["equipment_value"], row["alive_players"])
        for row in result.to_pylist()
    }


def test_team_with_five_players_keeps_its_values():
    values = _recompute(_team_rows(), _player_rows(), [])
    assert values[("E1", CT_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)
    assert values[("E1", T_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)


def test_untagged_sixth_id_is_left_out_of_the_sums():
    # coach-census.md 3.2: 6 ids on the side, the coach's money counted by the parser.
    team = _team_rows(ct_money=5 * MONEY + COACH_MONEY, ct_equipment=5 * EQUIPMENT + COACH_EQUIPMENT, ct_alive=6)
    values = _recompute(team, _player_rows(with_coach=True), [COACH])
    assert values[("E1", CT_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)
    assert values[("E1", T_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)


def test_dead_untagged_sixth_id_does_not_change_the_alive_count_but_not_the_money_either():
    team = _team_rows(ct_money=5 * MONEY + COACH_MONEY, ct_equipment=5 * EQUIPMENT + COACH_EQUIPMENT, ct_alive=5)
    values = _recompute(team, _player_rows(with_coach=True, coach_alive=False), [COACH])
    assert values[("E1", CT_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)


def test_sixth_id_with_a_kill_stays_in_the_sums():
    team = _team_rows(ct_money=5 * MONEY + COACH_MONEY, ct_equipment=5 * EQUIPMENT + COACH_EQUIPMENT, ct_alive=6)
    values = _recompute(team, _player_rows(with_coach=True), [])
    assert values[("E1", CT_SIDE)] == (5 * MONEY + COACH_MONEY, 5 * EQUIPMENT + COACH_EQUIPMENT, 6)


def test_tagged_coach_without_player_rows_is_left_out():
    # coach-census.md 3.2 (tagged coach): the team row counts a sixth member whose
    # player rows were removed in bronze; the five player rows give the values.
    team = _team_rows(ct_money=5 * MONEY + COACH_MONEY, ct_equipment=5 * EQUIPMENT + COACH_EQUIPMENT, ct_alive=6)
    values = _recompute(team, _player_rows(), [])
    assert values[("E1", CT_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)


def test_team_row_without_any_player_row_keeps_the_parser_values():
    team = _team_rows(event_id="E2")
    values = _recompute(team, _player_rows(), [])
    assert values[("E2", CT_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)
    assert values[("E2", T_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)


def test_duplicate_player_rows_are_counted_once():
    values = _recompute(_team_rows(), _player_rows(duplicate_player=True), [])
    assert values[("E1", T_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)


def test_dead_players_count_for_money_but_not_for_equipment_or_alive_players():
    # The parser's team money counts all members, its equipment value and alive count only
    # the alive ones (report 4.1: round 13 round_end, nobody alive, equipment 0).
    players = _player_rows()
    players[0] = players[0][:-1] + (False,)
    values = _recompute(_team_rows(), players, [])
    assert values[("E1", T_SIDE)] == (5 * MONEY, 4 * EQUIPMENT, 4)


def test_team_without_alive_players_has_equipment_value_zero():
    players = [row[:-1] + (False,) for row in _player_rows() if row[6] == T_SIDE]
    values = _recompute(_team_rows(), players, [])
    assert values[("E1", T_SIDE)] == (5 * MONEY, 0, 0)


def test_dead_untagged_sixth_id_with_equipment_does_not_change_the_equipment_value():
    team = _team_rows(ct_money=5 * MONEY + COACH_MONEY, ct_alive=5)
    values = _recompute(team, _player_rows(with_coach=True, coach_alive=False), [])
    # No flag: the dead sixth id counts for money (16000) but not for equipment or alive.
    assert values[("E1", CT_SIDE)] == (5 * MONEY + COACH_MONEY, 5 * EQUIPMENT, 5)


def test_money_sum_beyond_int32_keeps_the_parser_money_instead_of_aborting():
    # Five players hold the sentinel 2147483647; the sum does not fit
    # int32. The row keeps the parser's money (the money filter removes it as before);
    # equipment and alive players are still recomputed.
    parser_money = 5 * MONEY
    team = _team_rows(ct_money=parser_money)
    values = _recompute(team, _player_rows(ct_money=INT32_MAX), [], money_type=pa.int32())
    assert values[("E1", CT_SIDE)] == (parser_money, 5 * EQUIPMENT, 5)
    assert values[("E1", T_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)


def test_money_sum_beyond_int32_keeps_a_wrapped_negative_parser_money():
    wrapped = -2147479649
    team = _team_rows(ct_money=wrapped)
    values = _recompute(team, _player_rows(ct_money=INT32_MAX), [], money_type=pa.int32())
    assert values[("E1", CT_SIDE)][0] == wrapped


def test_money_sum_exactly_at_the_int32_bounds_is_recomputed():
    # Four players hold 0 and one holds the int32 maximum: the sum fits and replaces the parser value.
    players = _player_rows(ct_money=0)
    ct_index = next(i for i, row in enumerate(players) if row[6] == CT_SIDE)
    players[ct_index] = players[ct_index][:7] + (INT32_MAX,) + players[ct_index][8:]
    values = _recompute(_team_rows(ct_money=123), players, [], money_type=pa.int32())
    assert values[("E1", CT_SIDE)][0] == INT32_MAX


def test_single_map_partition_zero_joins_the_normalised_partition_one():
    # Bronze numbers a single-map demo 0; the player rows are loaded with the silver key (1).
    values = _recompute(_team_rows(map_partition=0), _player_rows(), [])
    assert values[("E1", T_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)


def test_team_states_key_joins_on_round_tick_and_side():
    team = _team_rows(ct_money=5 * MONEY + COACH_MONEY, ct_alive=6)
    values = _recompute(team, _player_rows(), [], key=("round_num", "tick", "team"))
    assert values[("E1", CT_SIDE)] == (5 * MONEY, 5 * EQUIPMENT, 5)
