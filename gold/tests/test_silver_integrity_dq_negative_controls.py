"""Each story-35 DQ query must accept its valid case and catch one change to it.

Every case is a small builder of the valid tables (expected: zero rows). Each negative
case is that valid case with one change (expected: exactly one offending row). The
exemptions named in the SQL comments (aborted instances, tied votes, split demo parts,
rejected maps) are part of the valid case, so removing one from the SQL makes the valid
case fail.
"""

from copy import deepcopy
from pathlib import Path
import re

import duckdb
from jinja2 import Environment
from window_macros import install_window, macro_source
import pytest

from gold_pipeline.freeze_spend import ROUND_ONE_START_MONEY

TESTS = Path(__file__).resolve().parent / "gold"
SCOPE_MACROS = ("gold_scope_predicate.sql", "gold_scope_predicate_optional.sql")

TEAM_ROUND = "match_id VARCHAR, map_partition INT, round_num INT, team_id INT, team_hltv_id INT"
PLAYER_ROUND = "match_id VARCHAR, map_partition INT, round_num INT, player_team_id INT, player_team_hltv_id INT"
ROUND_BASE = "match_id VARCHAR, map_partition INT, round_num INT, team1_hltv_id INT, team2_hltv_id INT"
MAP_METADATA = "match_id INT, map_partition INT, live_start_tick INT, tick_base_reset BOOLEAN"
KILLS = "match_id INT, map_partition INT, round_num INT, tick INT, round_start_tick INT, is_aborted_instance BOOLEAN"
MAP_KEYS = "match_id INT, map_partition INT"
PLAYER_FREEZE = "match_id INT, map_partition INT, round_num INT, player_steam_id BIGINT, freeze_spend BIGINT"
PLAYER_STATE = (
    "match_id INT, map_partition INT, round_num INT, player_steam_id BIGINT, freeze_start_money BIGINT, "
    "freeze_end_money BIGINT, freeze_start_event_id VARCHAR, freeze_end_event_id VARCHAR, "
    "freeze_start_tick BIGINT, freeze_end_tick BIGINT"
)
TEAM_FREEZE = (
    "match_id INT, map_partition INT, round_num INT, team_id INT, start_state_source VARCHAR, "
    "end_state_source VARCHAR, freeze_start_money INT, freeze_end_money INT, freeze_spend BIGINT"
)
TEAM_STATE_ALIVE = (
    "match_id INT, map_partition INT, round_num INT, team_id INT, fs_exact_alive_players INT, "
    "fe_exact_alive_players INT"
)

# The queries that read the window slice of silver (silver_window) and require the window, and the
# relations they scope: a valid case builds these tables without match_date and the harness gives
# them one inside the window (a table of the case that carries its own match_date keeps it).
WINDOW_REQUIRED_QUERIES = ("dq_kills_before_live_start.sql", "dq_map_partition_within_best_of.sql")
WINDOW_SCOPED_TABLES = ("match_metadata", "kill_events")

RELATIONS = {
    "{{ ref('fact_team_round') }}": "fact_team_round",
    "{{ ref('int_round_base') }}": "int_round_base",
    "{{ ref('fact_player_round') }}": "fact_player_round",
    "{{ source('silver_window', 'match_metadata') }}": "match_metadata",
    "{{ source('silver_window', 'kill_events') }}": "kill_events",
    "{{ ref('platform_pg_dim_matches') }}": "platform_pg_dim_matches",
    "{{ ref('int_player_round_state') }}": "int_player_round_state",
    "{{ ref('fact_economy_round') }}": "fact_economy_round",
    "{{ ref('int_team_round_state') }}": "int_team_round_state",
    "{{ ref('int_rejected_map_keys') }}": "int_rejected_map_keys",
}


def _sql(name: str, window: dict | None = None) -> str:
    """The query with relations as table names and the window macros rendered.

    Without ``window`` the scope macro renders ``true`` (a run without a window).
    """
    sql = (TESTS / name).read_text(encoding="utf-8")
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    for token, relation in RELATIONS.items():
        sql = sql.replace(token, relation)
    macros = macro_source(*SCOPE_MACROS)
    env = Environment()
    env.globals["var"] = lambda var_name, default=None: (window or {}).get(var_name, default)
    install_window(env, window)
    return env.from_string(macros + "\n" + sql).render()


def _offending_rows(sql_name: str, tables: dict, window: dict | None = None) -> int:
    return len(_query_rows(sql_name, tables, window))


def _query_rows(sql_name: str, tables: dict, window: dict | None = None) -> list:
    requires_window = sql_name in WINDOW_REQUIRED_QUERIES
    if requires_window and window is None:
        window = WINDOW
    con = duckdb.connect(":memory:")
    try:
        for table, (columns, rows) in tables.items():
            names = [column.split()[0] for column in columns.split(",")]
            if requires_window and table in WINDOW_SCOPED_TABLES and "match_date" not in names:
                columns = f"{columns}, match_date DATE DEFAULT DATE '{IN_WINDOW}'"
            con.execute(f"CREATE TABLE {table} ({columns})")
            if rows:
                marks = ", ".join("?" for _ in rows[0])
                con.executemany(f"INSERT INTO {table} ({', '.join(names)}) VALUES ({marks})", rows)
        return con.execute(_sql(sql_name, window)).fetchall()
    finally:
        con.close()


# Valid cases: tables as {name: (columns, rows)}.


def _team_id_in_match_pair():
    return {
        "fact_team_round": (TEAM_ROUND, [["m", 1, 1, 2, 10], ["m", 1, 1, 3, 20]]),
        "int_round_base": (ROUND_BASE, [["m", 1, 1, 10, 20]]),
    }


def _distinct_round_team_ids():
    return {"fact_team_round": (TEAM_ROUND, [["m", 1, 1, 2, 10], ["m", 1, 1, 3, 20]])}


def _team_id_agrees_with_player_majority():
    return {
        "fact_player_round": (PLAYER_ROUND, [["m", 1, 1, 2, 10]] * 3),
        "fact_team_round": (TEAM_ROUND, [["m", 1, 1, 2, 10]]),
    }


def _team_id_disagrees_with_tied_player_vote():
    # two players vote 10, two vote 20: no strict majority, so the round id 30 is not flagged
    return {
        "fact_player_round": (PLAYER_ROUND, [["m", 1, 1, 2, 10]] * 2 + [["m", 1, 1, 2, 20]] * 2),
        "fact_team_round": (TEAM_ROUND, [["m", 1, 1, 2, 30]]),
    }


def _map_partition_within_best_of():
    return {
        "match_metadata": ("match_id INT, map_partition INT", [[42, 3]]),
        "platform_pg_dim_matches": ("hltv_match_id INT, best_of INT", [[42, 3]]),
    }


def _two_matches_within_best_of():
    # Two maps, both within the best_of of their match: the case the window run starts from.
    return {
        "match_metadata": ("match_id INT, map_partition INT", [[42, 3]]),
        "platform_pg_dim_matches": ("hltv_match_id INT, best_of INT", [[42, 3], [43, 3]]),
    }


def _kills_at_or_after_live_start():
    # map 42: kill exactly at live start. map 43: split demo, kill below the map live start
    # but at its own round start. map 44: pre-live kill on a rejected map. map 45: pre-live
    # kill of an aborted instance.
    return {
        "match_metadata": (
            MAP_METADATA,
            [[42, 1, 100, False], [43, 1, 1000, True], [44, 1, 100, False], [45, 1, 100, False]],
        ),
        "kill_events": (
            KILLS,
            [
                [42, 1, 1, 100, 90, False],
                [43, 1, 5, 400, 400, False],
                [44, 1, 1, 50, 40, False],
                [45, 1, 1, 50, 40, True],
            ],
        ),
        "int_rejected_map_keys": (MAP_KEYS, [[44, 1]]),
    }


def _player_freeze_spend_follows_boundaries():
    # player 10 has both boundaries (4000 - 3200); player 11 has no end event, so NULL.
    # Player 12 starts at 150 (recorded after his purchases), NULL; player 13
    # starts at the 800 start money, 800 - 150 = 650; player 14 starts round 2 at 150, 150 - 150 = 0.
    return {
        "fact_player_round": (
            PLAYER_FREEZE,
            [[1, 1, 1, 10, 800], [1, 1, 1, 11, None], [1, 1, 1, 12, None], [1, 1, 1, 13, 650], [1, 1, 2, 14, 0]],
        ),
        "int_player_round_state": (
            PLAYER_STATE,
            [
                [1, 1, 1, 10, 4000, 3200, "a", "b", 100, 200],
                [1, 1, 1, 11, 4000, 3500, "a", None, 100, None],
                [1, 1, 1, 12, 150, 200, "a", "b", 35, 349],
                [1, 1, 1, 13, 800, 150, "a", "b", 35, 352],
                [1, 1, 2, 14, 150, 150, "a", "b", 9000, 10280],
            ],
        ),
    }


FTS, FTE = "team_event_states.freeze_time_start", "team_event_states.freeze_time_end"


def _team_freeze_spend_follows_boundaries_and_counts():
    # Team 2 round 2: 5 -> 5 alive, 4000 - 3200 = 800. team 3 round 2: 4 -> 5 alive,
    # NULL. team 2 round 1: round_start fallback start, 5 -> 5, 650 -> 700 (start recorded after
    # purchases), NULL. team 3 round 1: 600 -> 600, start below 5 x 800, NULL.
    # Map 2: round 1 team 2 five at 4000 -> 600, 3400; team 3 four at exactly
    # 4 x 800 = 3200 -> 400, 2800; round 2 team 2 600 -> 650 with 5 -> 5 (negative), NULL;
    # round 2 team 3 starts at 600 after round 1 (no start-money bound), 600 -> 600, 0.
    rsf = "team_event_states.round_start_fallback"
    return {
        "fact_economy_round": (
            TEAM_FREEZE,
            [
                [1, 1, 2, 2, FTS, FTE, 4000, 3200, 800],
                [1, 1, 2, 3, FTS, FTE, 6350, 13100, None],
                [1, 1, 1, 2, rsf, FTE, 650, 700, None],
                [1, 1, 1, 3, FTS, FTE, 600, 600, None],
                [1, 2, 1, 2, FTS, FTE, 4000, 600, 3400],
                [1, 2, 1, 3, FTS, FTE, 3200, 400, 2800],
                [1, 2, 2, 2, FTS, FTE, 600, 650, None],
                [1, 2, 2, 3, FTS, FTE, 600, 600, 0],
            ],
        ),
        "int_team_round_state": (
            TEAM_STATE_ALIVE,
            [
                [1, 1, 2, 2, 5, 5],
                [1, 1, 2, 3, 4, 5],
                [1, 1, 1, 2, 5, 5],
                [1, 1, 1, 3, 5, 5],
                [1, 2, 1, 2, 5, 5],
                [1, 2, 1, 3, 4, 4],
                [1, 2, 2, 2, 5, 5],
                [1, 2, 2, 3, 5, 5],
            ],
        ),
    }


def _team_freeze_spend_non_negative():
    return {"fact_economy_round": (TEAM_FREEZE, [[1, 1, 2, 2, FTS, FTE, 4000, 3200, 800], [1, 1, 2, 3, FTS, FTE, 600, 600, 0]])}


# Negative changes: each mutates a copy of the valid case in one place.


def _set(table, row, column, value):
    def change(tables):
        tables[table][1][row][column] = value

    return change


def _drop_rows(table):
    def change(tables):
        tables[table] = (tables[table][0], [])

    return change


def _add_player_vote(tables):
    columns, rows = tables["fact_player_round"]
    tables["fact_player_round"] = (columns, rows + [["m", 1, 1, 2, 10]])


CASES = {
    "team_id_outside_match_pair": (
        "dq_team_id_in_match_teams.sql",
        _team_id_in_match_pair,
        _set("fact_team_round", 0, 4, 99),
    ),
    "equal_ids_in_round": (
        "dq_round_team_ids_distinct.sql",
        _distinct_round_team_ids,
        _set("fact_team_round", 1, 4, 10),
    ),
    "id_disagrees_with_strict_majority": (
        "dq_team_id_matches_teammate_majority.sql",
        _team_id_agrees_with_player_majority,
        _set("fact_team_round", 0, 4, 20),
    ),
    # one more player vote turns the 2-2 tie into a 3-2 majority for 10
    "id_disagrees_after_tie_becomes_majority": (
        "dq_team_id_matches_teammate_majority.sql",
        _team_id_disagrees_with_tied_player_vote,
        _add_player_vote,
    ),
    "partition_above_best_of": (
        "dq_map_partition_within_best_of.sql",
        _map_partition_within_best_of,
        _set("match_metadata", 0, 1, 4),
    ),
    "kill_before_live_start": (
        "dq_kills_before_live_start.sql",
        _kills_at_or_after_live_start,
        _set("kill_events", 0, 3, 99),
    ),
    "split_part_kill_before_its_round_start": (
        "dq_kills_before_live_start.sql",
        _kills_at_or_after_live_start,
        _set("kill_events", 1, 3, 399),
    ),
    "split_exemption_needs_tick_base_reset": (
        "dq_kills_before_live_start.sql",
        _kills_at_or_after_live_start,
        _set("match_metadata", 1, 3, False),
    ),
    "pre_live_kill_on_accepted_map": (
        "dq_kills_before_live_start.sql",
        _kills_at_or_after_live_start,
        _drop_rows("int_rejected_map_keys"),
    ),
    "pre_live_kill_in_live_instance": (
        "dq_kills_before_live_start.sql",
        _kills_at_or_after_live_start,
        _set("kill_events", 3, 5, False),
    ),
    "freeze_spend_without_end_boundary": (
        "dq_player_round_freeze_spend_exact_boundaries.sql",
        _player_freeze_spend_follows_boundaries,
        _set("fact_player_round", 1, 4, 500),
    ),
    # A round-1 start below 800 was recorded after the player's purchases
    "player_round_one_spend_after_purchases": (
        "dq_player_round_freeze_spend_exact_boundaries.sql",
        _player_freeze_spend_follows_boundaries,
        _set("fact_player_round", 2, 4, -50),
    ),
    "player_round_one_spend_missing_at_the_start_money": (
        "dq_player_round_freeze_spend_exact_boundaries.sql",
        _player_freeze_spend_follows_boundaries,
        _set("fact_player_round", 3, 4, None),
    ),
    "player_spend_missing_after_round_one_below_the_start_money": (
        "dq_player_round_freeze_spend_exact_boundaries.sql",
        _player_freeze_spend_follows_boundaries,
        _set("fact_player_round", 4, 4, None),
    ),
    # A freeze start after the freeze end is no boundary, the spend must be NULL
    "freeze_spend_with_start_after_end": (
        "dq_player_round_freeze_spend_exact_boundaries.sql",
        _player_freeze_spend_follows_boundaries,
        _set("int_player_round_state", 0, 8, 300),
    ),
    # The start side lacks a player, the spend must be NULL
    "team_freeze_spend_with_fewer_players_at_start": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("int_team_round_state", 0, 4, 4),
    ),
    "team_freeze_spend_with_fewer_players_at_end": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("int_team_round_state", 0, 5, 4),
    ),
    "team_freeze_spend_with_missing_alive_count": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("int_team_round_state", 0, 4, None),
    ),
    "team_freeze_spend_on_count_mismatch": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("fact_economy_round", 1, 8, -6750),
    ),
    "team_freeze_spend_below_zero_with_equal_counts": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("fact_economy_round", 6, 8, -50),
    ),
    "team_round_one_negative_spend_after_purchases": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("fact_economy_round", 2, 8, -50),
    ),
    # A round-1 start below the start money of its alive players has no spend
    "team_round_one_spend_after_purchases": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("fact_economy_round", 3, 8, 0),
    ),
    "team_round_one_spend_missing_at_the_start_money": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("fact_economy_round", 5, 8, None),
    ),
    "team_spend_missing_after_round_one_below_the_start_money": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("fact_economy_round", 7, 8, None),
    ),
    "team_freeze_spend_not_start_minus_end": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("fact_economy_round", 0, 8, 700),
    ),
    "team_freeze_spend_without_end_boundary": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        _set("fact_economy_round", 0, 5, "team_event_states.missing"),
    ),
    "team_freeze_spend_negative": (
        "dq_economy_round_freeze_spend_non_negative.sql",
        _team_freeze_spend_non_negative,
        _set("fact_economy_round", 1, 8, -50),
    ),
}


@pytest.mark.parametrize("case", sorted(CASES))
def test_valid_case_has_no_offending_rows(case):
    sql_name, build, _ = CASES[case]
    assert _offending_rows(sql_name, build()) == 0


@pytest.mark.parametrize("case", sorted(CASES))
def test_one_change_is_flagged(case):
    sql_name, build, change = CASES[case]
    tables = deepcopy(build())
    change(tables)
    assert _offending_rows(sql_name, tables) == 1


# Window scope: a window run checks only the mart rows of its window. The int models
# hold only the window, so a mart row of another week has no int row; the query must not report it.
WINDOW = {"window_start_date": "2026-03-30", "window_end_date": "2026-04-05"}
IN_WINDOW, BEFORE_WINDOW = "2026-04-01", "2026-03-29"


def _dated(tables: dict, mart: str, extra_row: list, extra_date: str) -> dict:
    """The valid case with every mart row in the window plus ``extra_row`` dated ``extra_date``."""
    columns, rows = tables[mart]
    tables[mart] = (
        columns + ", match_date DATE",
        [row + [IN_WINDOW] for row in rows] + [extra_row + [extra_date]],
    )
    return tables


# Each extra row breaks its query's rule (a spend without an int row, or a negative spend).
WINDOW_CASES = {
    "player_round_exact_boundaries": (
        "dq_player_round_freeze_spend_exact_boundaries.sql",
        _player_freeze_spend_follows_boundaries,
        "fact_player_round",
        [1, 1, 3, 20, 500],
    ),
    "economy_round_exact_boundaries": (
        "dq_economy_round_freeze_spend_exact_boundaries.sql",
        _team_freeze_spend_follows_boundaries_and_counts,
        "fact_economy_round",
        [1, 3, 2, 2, FTS, FTE, 4000, 3200, 800],
    ),
    # The kill precedes the live start of its map; the map is accepted.
    "kills_before_live_start": (
        "dq_kills_before_live_start.sql",
        _kills_at_or_after_live_start,
        "kill_events",
        [42, 1, 1, 99, 90, False],
    ),
    # The map's partition is above the best_of of its match (the second map of a best of 3 is 5).
    "map_partition_within_best_of": (
        "dq_map_partition_within_best_of.sql",
        _two_matches_within_best_of,
        "match_metadata",
        [43, 5],
    ),
    "economy_round_non_negative": (
        "dq_economy_round_freeze_spend_non_negative.sql",
        _team_freeze_spend_non_negative,
        "fact_economy_round",
        [1, 3, 2, 2, FTS, FTE, 4000, 4050, -50],
    ),
}


@pytest.mark.parametrize("case", sorted(WINDOW_CASES))
def test_window_run_ignores_a_mart_row_outside_the_window(case):
    sql_name, build, mart, extra_row = WINDOW_CASES[case]
    tables = _dated(build(), mart, extra_row, BEFORE_WINDOW)
    assert _offending_rows(sql_name, tables, WINDOW) == 0


@pytest.mark.parametrize("case", sorted(WINDOW_CASES))
def test_window_run_flags_the_same_row_inside_the_window(case):
    sql_name, build, mart, extra_row = WINDOW_CASES[case]
    tables = _dated(build(), mart, extra_row, IN_WINDOW)
    assert _offending_rows(sql_name, tables, WINDOW) == 1


# The guard that fired and the variables it names, not the wording of its message.
MISSING_WINDOW_ERROR = r"gold_scope_predicate\b.*DBT_WINDOW_START_DATE.*DBT_WINDOW_END_DATE"


@pytest.mark.parametrize("sql_name", WINDOW_REQUIRED_QUERIES)
def test_query_over_the_window_slice_of_silver_fails_without_a_window(sql_name):
    # The gold_v2 chain always runs with a window, like the key model these queries read next to
    # (int_rejected_map_keys): a run without one fails at compile instead of reading a slice that
    # belongs to another window.
    with pytest.raises(RuntimeError, match=MISSING_WINDOW_ERROR):
        _sql(sql_name)
    with pytest.raises(RuntimeError, match=MISSING_WINDOW_ERROR):
        _sql(sql_name, {"window_start_date": "2026-03-30", "window_end_date": ""})


def _dated_team_and_player_votes(extra_date: str) -> dict:
    """Round 1 (in the window) agrees with its players; round 2, dated ``extra_date``, has a team
    id 20 against three player votes for 10. Both marts carry match_date, as in the gold tables."""
    tables = _team_id_agrees_with_player_majority()
    team_columns, team_rows = tables["fact_team_round"]
    player_columns, player_rows = tables["fact_player_round"]
    tables["fact_team_round"] = (
        team_columns + ", match_date DATE",
        [row + [IN_WINDOW] for row in team_rows] + [["m", 1, 2, 2, 20, extra_date]],
    )
    tables["fact_player_round"] = (
        player_columns + ", match_date DATE",
        [row + [IN_WINDOW] for row in player_rows] + [["m", 1, 2, 2, 10, extra_date]] * 3,
    )
    return tables


def test_window_run_ignores_a_team_round_outside_the_window_in_the_majority_check():
    tables = _dated_team_and_player_votes(BEFORE_WINDOW)
    assert _offending_rows("dq_team_id_matches_teammate_majority.sql", tables, WINDOW) == 0


def test_window_run_flags_the_same_team_round_inside_the_window_in_the_majority_check():
    tables = _dated_team_and_player_votes(IN_WINDOW)
    assert _offending_rows("dq_team_id_matches_teammate_majority.sql", tables, WINDOW) == 1


@pytest.mark.parametrize(
    "sql_name",
    ["dq_economy_round_freeze_spend_exact_boundaries.sql", "dq_player_round_freeze_spend_exact_boundaries.sql"],
)
def test_round_one_start_money_matches_the_python_constant(sql_name):
    # A SQL test cannot import ROUND_ONE_START_MONEY, so it repeats the number; this pins the copy.
    sql = (TESTS / sql_name).read_text(encoding="utf-8")
    assert re.findall(r"round_num = 1 AND [^)]*?(\d+)\)", sql) == [str(ROUND_ONE_START_MONEY)]


# A foreign demo resolves to foreign or NULL ids on both sides. The map has two rounds; the
# expected rows are (match_id, round_num, team_hltv_id, failure), a map-level row having no round and no id.


def _two_rounds_of(ids_per_round):
    team_rows = [
        ["m", 1, round_num, team_id, hltv_id]
        for round_num in (1, 2)
        for team_id, hltv_id in zip((2, 3), ids_per_round[round_num - 1])
    ]
    return {
        "fact_team_round": (TEAM_ROUND, team_rows),
        "int_round_base": (ROUND_BASE, [["m", 1, 1, 10, 20], ["m", 1, 2, 10, 20]]),
    }


NO_MATCH_TEAM = ("m", None, None, "no_match_team_on_map")


@pytest.mark.parametrize(
    "ids_per_round, expected",
    [
        pytest.param([(10, 20), (20, 10)], [], id="both_match_teams"),
        pytest.param([(None, 20), (None, None)], [], id="one_match_team_in_one_round_is_enough"),
        pytest.param([(None, None), (None, None)], [NO_MATCH_TEAM], id="both_teams_null"),
        pytest.param(
            [(98, 99), (None, None)],
            [("m", 1, 98, "team_outside_match"), ("m", 1, 99, "team_outside_match"), NO_MATCH_TEAM],
            id="both_teams_foreign",
        ),
        pytest.param(
            [(None, 99), (None, None)],
            [("m", 1, 99, "team_outside_match"), NO_MATCH_TEAM],
            id="one_foreign_one_null",
        ),
    ],
)
def test_map_without_a_match_team_is_flagged(ids_per_round, expected):
    rows = _query_rows("dq_team_id_in_match_teams.sql", _two_rounds_of(ids_per_round))
    flagged = [(row[0], row[2], row[4], row[7]) for row in rows]
    assert sorted(flagged, key=repr) == sorted(expected, key=repr)


def test_only_the_map_without_a_match_team_is_flagged():
    tables = _team_id_in_match_pair()
    tables["fact_team_round"][1].extend([["m", 2, 1, 2, None], ["m", 2, 1, 3, None]])
    tables["int_round_base"][1].append(["m", 2, 1, 10, 20])
    rows = _query_rows("dq_team_id_in_match_teams.sql", tables)
    assert [(row[0], row[1], row[7]) for row in rows] == [("m", 2, "no_match_team_on_map")]
