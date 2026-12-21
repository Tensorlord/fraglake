"""fact_position_sample picks one sample per player x round x offset, deterministically.

Spec (gold/models/marts/gold_v2/specs/fact_position_sample.md section 3):

  * a sample is the tick whose ``round_time_from_freeze_end`` is nearest at or
    after the target offset (10, 25, 40 s after freeze end), else the nearest
    tick before it, inside a +/-2 s band;
  * the clock must be measured from freeze end: a player_states row whose
    ``round_time_from_freeze_end_source`` is ``round_start`` counts seconds from
    the round start (the freeze time included), so its value is not
    comparable to the target and the row is not a candidate;
  * the choice must not depend on the order silver rows are read: ticks that tie
    on the clock are resolved by the lower tick.

The spot-check rebuilt one window twice and 8,159 of 153,521 rows
differed in sampled_tick: a ``round_start``-sourced tick and a ``freeze_end``-sourced
tick of the same player and round carried the same clock value (10.10958336) and
the arg_min picked whichever the scan returned first.

Everything runs on a scratch in-memory DuckDB: the REAL
``int_position_sample_player_states_scoped.sql`` rendered with jinja2, then the
REAL ``fact_position_sample`` ``model(dbt, con)`` entry point (``write_gold_delta``
and the OVH credential lookup stubbed). Expected values are written down by hand
from the rules above.
"""

from __future__ import annotations

import datetime
import importlib.util
import random
import sys
from pathlib import Path

import duckdb
import pytest
from jinja2 import Environment
from window_macros import install_window, macro_source

pytestmark = pytest.mark.usefixtures("scratch_gold_v2_bucket")

GOLD_ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

MATCH_ID = 2395002
MAP_PARTITION = 2
ROUND_NUM = 20
PLAYER = 76561198990000001
MATCH_DATE = "2026-06-20"
WINDOW = {"window_start_date": "2026-06-17", "window_end_date": "2026-06-24"}

PLAYER_STATES_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "steam_id_64": "BIGINT",
    "team_id": "INTEGER",
    "team": "VARCHAR",
    "tick": "BIGINT",
    "game_time": "DOUBLE",
    "round_time_from_freeze_end": "DOUBLE",
    "round_time_from_freeze_end_source": "VARCHAR",
    "player_last_place_name": "VARCHAR",
    # Read by int_player_round_identity (the roster rule).
    "player_hltv_id": "INTEGER",
    "player_canonical_name": "VARCHAR",
    "player_team_hltv_id": "INTEGER",
    "player_identity_status": "VARCHAR",
    "clan_name": "VARCHAR",
    "active_weapon": "VARCHAR",
    "is_alive": "BOOLEAN",
    "is_post_round": "BOOLEAN",
    "is_aborted_instance": "BOOLEAN",
}

# Columns of silver player_event_states that int_map_non_players reads.
PLAYER_EVENT_STATES_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "steam_id_64": "BIGINT",
    "is_non_player": "BOOLEAN",
}


def _state(
    tick, round_time, source, place, *, player=PLAYER, round_num=ROUND_NUM, alive=True, weapon="Knife"
):
    """``alive`` / ``weapon`` describe the pawn at the tick: a coach is never alive,
    or alive without a weapon in hand (``weapon=""``)."""
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
        "steam_id_64": player,
        "team_id": 2,
        "team": "T",
        "tick": tick,
        "game_time": tick / 64.0,
        "round_time_from_freeze_end": round_time,
        "round_time_from_freeze_end_source": source,
        "player_last_place_name": place,
        "player_hltv_id": None,
        "player_canonical_name": None,
        "player_team_hltv_id": None,
        "player_identity_status": None,
        "clan_name": None,
        "active_weapon": weapon,
        "is_alive": alive,
        "is_post_round": False,
        "is_aborted_instance": False,
    }


def _event_state(player, is_non_player, *, round_num=ROUND_NUM) -> dict:
    """A silver player_event_states row of ``player`` with the given flag."""
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
        "steam_id_64": player,
        "is_non_player": is_non_player,
    }


def _render(model: str) -> str:
    macros = macro_source("gold_scope_predicate.sql")
    body = (MODELS_DIR / f"{model}.sql").read_text(encoding="utf-8")
    env = Environment()
    env.globals["config"] = lambda **_kw: ""
    env.globals["source"] = lambda _schema, table: f"silver_{table}"
    env.globals["ref"] = lambda name: name
    env.globals["var"] = lambda name, default=None: WINDOW.get(name, default)
    install_window(env, WINDOW)
    return env.from_string(macros + "\n" + body).render()


class _StubDbt:
    def __init__(self, con):
        self._con = con

    def config(self, **_kwargs) -> None:
        return None

    def ref(self, name: str):
        return self._con.table(name)


def _create(con, table: str, types: dict[str, str], rows: list[dict]) -> None:
    ddl = ", ".join(f'"{n}" {t}' for n, t in types.items())
    con.execute(f"CREATE TABLE {table} ({ddl})")
    names = ", ".join(f'"{n}"' for n in types)
    marks = ", ".join("?" for _ in types)
    for row in rows:
        con.execute(f"INSERT INTO {table} ({names}) VALUES ({marks})", [row[n] for n in types])


def _samples(
    states: list[dict], monkeypatch, *, threads: int = 1, event_states: list[dict] | None = None
) -> list[dict]:
    """Run the real ints and the real mart over silver fixture rows.

    ``event_states`` are the silver player_event_states rows of the map; none (the
    default) is a map without player_event_states rows, where silver has no flag."""
    monkeypatch.setenv("DBT_WINDOW_START_DATE", WINDOW["window_start_date"])
    monkeypatch.setenv("DBT_WINDOW_END_DATE", WINDOW["window_end_date"])
    monkeypatch.setenv("FACT_POSITION_SAMPLE_DELTA_PATH", "unused://scratch")
    path = MODELS_DIR / "fact_position_sample.py"
    spec = importlib.util.spec_from_file_location("_gold_v2_fact_position_sample", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kw: None)

    con = duckdb.connect(":memory:")
    try:
        con.execute(f"SET threads TO {threads}")
        _create(con, "silver_player_states", PLAYER_STATES_TYPES, states)
        _create(con, "silver_player_event_states", PLAYER_EVENT_STATES_TYPES, event_states or [])
        con.execute(
            "CREATE TABLE int_run_scope (match_id BIGINT, map_partition BIGINT, round_num INTEGER, "
            "match_date DATE)"
        )
        # Every round of the fixture is in scope (int_round_base holds all rounds).
        scope = sorted(
            {(r["match_id"], r["map_partition"], r["round_num"]) for r in [*states, *(event_states or [])]}
        )
        for key in scope:
            con.execute("INSERT INTO int_run_scope VALUES (?, ?, ?, ?)", [*key, MATCH_DATE])
        for model in (
            "int_player_round_identity",
            "int_map_non_players",
            "int_position_sample_player_states_scoped",
        ):
            con.execute(f"CREATE TABLE {model} AS " + _render(model))
        con.execute(
            "CREATE TABLE int_round_base (match_id BIGINT, map_partition BIGINT, "
            "round_num INTEGER, match_date DATE)"
        )
        for match_id, map_partition, round_num in scope:
            con.execute(
                "INSERT INTO int_round_base VALUES (?, ?, ?, ?)",
                [match_id, map_partition, round_num, MATCH_DATE],
            )
        return module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()


def _sample_at(rows: list[dict], offset: int, player: int = PLAYER) -> dict:
    found = [r for r in rows if r["sample_offset_seconds"] == offset and r["player_steam_id"] == player]
    assert len(found) == 1, f"expected one sample at offset {offset}, got {found}"
    return found[0]


def _orderings(states: list[dict]) -> list[list[dict]]:
    """The fixture rows in several read orders (forward, reversed, seeded shuffles)."""
    orders = [list(states), list(reversed(states))]
    for seed in range(6):
        shuffled = list(states)
        random.Random(seed).shuffle(shuffled)
        orders.append(shuffled)
    return orders


def _sample_key(row: dict) -> tuple[int, int]:
    return row["player_steam_id"], row["sample_offset_seconds"]


# The two ticks of the evidence (match 2395002, map 2, round 20): the same
# clock value from two sources, 1280 ticks (20 s) apart, in different places.
ROUND_START_TICK = _state(174848, 10.10958336, "round_start", "TSpawn")
FREEZE_END_TICK = _state(176128, 10.10958336, "freeze_end", "Ruins")


def test_round_start_sourced_clock_is_not_a_candidate(monkeypatch):
    for order in _orderings([ROUND_START_TICK, FREEZE_END_TICK]):
        row = _sample_at(_samples(order, monkeypatch), 10)
        assert row["sampled_tick"] == 176128
        assert row["player_last_place_name"] == "Ruins"
        assert row["sampled_round_time_from_freeze_end"] == pytest.approx(10.10958336)


def test_round_without_a_freeze_end_clock_has_no_sample(monkeypatch):
    # Only round_start-sourced values exist (freeze end never observed): their clock
    # starts at the round start, so no post-freeze sample can be taken from them.
    states = [_state(174848, 10.0, "round_start", "TSpawn"), _state(174976, 11.0, "round_start", "TSpawn")]
    assert _samples(states, monkeypatch) == []


def test_equal_clock_ticks_resolve_to_the_lower_tick_in_any_read_order(monkeypatch):
    # Two freeze_end ticks with an identical clock value and different places: the
    # rank ties, so only a total tie-break makes the pick independent of row order.
    states = [_state(176128, 10.5, "freeze_end", "Ruins"), _state(176000, 10.5, "freeze_end", "Canal")]
    for threads in (1, 4):
        for order in _orderings(states):
            row = _sample_at(_samples(order, monkeypatch, threads=threads), 10)
            assert row["sampled_tick"] == 176000
            assert row["player_last_place_name"] == "Canal"
            assert row["sampled_game_time"] == pytest.approx(176000 / 64.0)


def test_nearest_at_or_after_beats_a_nearer_tick_before(monkeypatch):
    # Selection rank is unchanged: a tick at or after the target wins over a closer
    # tick before it; the previous tick is only the fallback.
    states = [
        _state(1000, 9.9, "freeze_end", "A"),
        _state(1100, 10.8, "freeze_end", "B"),
        _state(1200, 11.9, "freeze_end", "C"),
    ]
    row = _sample_at(_samples(states, monkeypatch), 10)
    assert (row["sampled_tick"], row["sample_selection_method"]) == (1100, "nearest_at_or_after")
    only_before = _sample_at(_samples(states[:1], monkeypatch), 10)
    assert (only_before["sampled_tick"], only_before["sample_selection_method"]) == (1000, "nearest_before")


def test_whole_table_is_identical_across_read_orders(monkeypatch):
    # Several players and offsets with deliberate ties at every offset.
    states = []
    for player in (PLAYER, PLAYER + 1):
        for offset, base_tick in ((10, 1000), (25, 5000), (40, 9000)):
            states += [
                _state(base_tick + 128, offset + 0.5, "freeze_end", "X", player=player),
                _state(base_tick + 64, offset + 0.5, "freeze_end", "Y", player=player),
                _state(base_tick, offset + 0.5, "round_start", "Z", player=player),
            ]
    results = [
        sorted(_samples(order, monkeypatch, threads=4), key=_sample_key) for order in _orderings(states)
    ]
    assert len(results[0]) == 6
    assert all(result == results[0] for result in results)
    assert {r["sampled_tick"] for r in results[0]} == {1064, 5064, 9064}


# --------------------------------------------------------------------------
# Players only (spec C): silver non-players and the roster rule
# --------------------------------------------------------------------------

FLAGGED = PLAYER + 10
UNKNOWN = PLAYER + 11
UNFLAGGED = PLAYER + 12


def _one_tick_each(players) -> list[dict]:
    """One freeze_end tick at the 10 s offset per player, alive and armed."""
    return [_state(1000 + i, 10.5, "freeze_end", "Mid", player=p) for i, p in enumerate(players)]


def _sampled_players(rows: list[dict]) -> set[int]:
    return {r["player_steam_id"] for r in rows}


def test_an_id_flagged_non_player_has_no_samples_while_null_and_false_keep_theirs(monkeypatch):
    # Spec C: only is_non_player = true flags an id; NULL is unknown, never "player"
    # and never "non-player"; false is a player.
    event_states = [
        _event_state(FLAGGED, True),
        _event_state(UNKNOWN, None),
        _event_state(UNFLAGGED, False),
    ]
    rows = _samples(_one_tick_each([FLAGGED, UNKNOWN, UNFLAGGED]), monkeypatch, event_states=event_states)
    assert _sampled_players(rows) == {UNKNOWN, UNFLAGGED}


def test_a_flag_on_one_row_of_the_map_flags_the_id_on_every_round_of_the_map(monkeypatch):
    # The flag belongs to the map and the id: a true row in another round of the map
    # removes the id's samples in this round too.
    event_states = [_event_state(FLAGGED, True, round_num=ROUND_NUM + 1)]
    rows = _samples(_one_tick_each([FLAGGED, UNFLAGGED]), monkeypatch, event_states=event_states)
    assert _sampled_players(rows) == {UNFLAGGED}


def test_a_map_without_player_event_states_rows_keeps_every_armed_alive_player(monkeypatch):
    # No player_event_states rows: silver has no flag for the map, nobody is removed by it.
    rows = _samples(_one_tick_each([FLAGGED, UNKNOWN, UNFLAGGED]), monkeypatch)
    assert _sampled_players(rows) == {FLAGGED, UNKNOWN, UNFLAGGED}


def test_coach_like_rows_on_an_unflagged_map_are_removed_by_the_roster_rule(monkeypatch):
    # Spec C: on every map a sample is kept only for an id alive with a weapon in hand
    # at a live sample somewhere on the map. The map has no flag (no
    # player_event_states rows), as on the Jan-Mar maps.
    never_alive, unarmed = PLAYER + 20, PLAYER + 21
    states = [
        _state(1000, 10.5, "freeze_end", "Mid"),
        _state(1001, 10.5, "freeze_end", "CTSpawn", player=never_alive, alive=False),
        _state(1002, 10.5, "freeze_end", "CTSpawn", player=unarmed, weapon=""),
    ]
    assert _sampled_players(_samples(states, monkeypatch)) == {PLAYER}


def test_a_player_dead_at_the_sample_but_armed_and_alive_elsewhere_on_the_map_keeps_the_sample(monkeypatch):
    # The roster rule is per map: dead at this round's tick (killed early), alive and
    # armed in another round, so his position at the offset is still sampled.
    dead_here = PLAYER + 30
    states = [
        _state(1000, 10.5, "freeze_end", "Mid", player=dead_here, alive=False, weapon=""),
        _state(9000, 30.0, "freeze_end", "Mid", player=dead_here, round_num=ROUND_NUM + 1),
    ]
    rows = _samples(states, monkeypatch)
    assert [(r["round_num"], r["sample_offset_seconds"]) for r in rows] == [(ROUND_NUM, 10)]


def test_non_player_keys_list_only_true_flags_once_per_map_and_id(monkeypatch):
    # int_map_non_players on mixed rows: true in any row lists the id once per map;
    # NULL-only and false-only ids are not listed.
    con = duckdb.connect(":memory:")
    try:
        other_map = {**_event_state(FLAGGED, True), "map_partition": MAP_PARTITION + 1}
        rows = [
            _event_state(FLAGGED, True),
            _event_state(FLAGGED, True, round_num=ROUND_NUM + 1),
            _event_state(FLAGGED, None, round_num=ROUND_NUM + 2),
            _event_state(UNKNOWN, None),
            _event_state(UNFLAGGED, False),
            other_map,
        ]
        _create(con, "silver_player_event_states", PLAYER_EVENT_STATES_TYPES, rows)
        con.execute(
            "CREATE TABLE int_run_scope (match_id BIGINT, map_partition BIGINT, round_num INTEGER, "
            "match_date DATE)"
        )
        for key in sorted({(r["match_id"], r["map_partition"], r["round_num"]) for r in rows}):
            con.execute("INSERT INTO int_run_scope VALUES (?, ?, ?, ?)", [*key, MATCH_DATE])
        got = sorted(con.execute(_render("int_map_non_players")).fetchall())
    finally:
        con.close()
    day = datetime.date.fromisoformat(MATCH_DATE)
    assert got == [
        (MATCH_ID, MAP_PARTITION, FLAGGED, day),
        (MATCH_ID, MAP_PARTITION + 1, FLAGGED, day),
    ]


def test_model_source_compiles_under_jinja():
    # dbt renders every python model file through Jinja before running it; a brace
    # literal such as {'a': 1} in the SQL text breaks the compile ("expected token
    # 'end of print statement'"). The tests above bypass dbt, so pin it here.
    source = (MODELS_DIR / "fact_position_sample.py").read_text(encoding="utf-8")
    Environment().from_string(source).render()
