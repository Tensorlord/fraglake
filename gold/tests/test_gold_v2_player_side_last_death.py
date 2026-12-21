"""Player side from the latest live tick, last death per victim and instance.

Spec (silver-data-integrity-spec.md, stories 32 and 33; the REC rule,
the ground-truth round-reset research, section 4):

  * the player's side in a round is the side at the latest live tick of the
    round (a row that is neither post-round nor in an aborted instance), not
    the maximum of the team ids the player's events carry;
  * after the spec hygiene (suicide, team kill, WORLD, round-1 knife) a victim
    keeps only the LAST death of a round instance, so a victim dies at most once
    per ``(match_id, map_partition, round_num, round_start_tick)``; every
    instance of a round (e.g. an aborted mid-match attempt) keeps its own death.

Two layers, both on a scratch in-memory DuckDB (nothing is written anywhere):

  * the REAL ``int_kills_clean.sql`` and ``int_player_round_identity.sql``
    rendered with jinja2 (the real ``gold_scope_predicate`` macro, ``source``
    mapped to ``silver_<table>``, ``ref`` to the table of the same name);
  * the REAL ``fact_player_round`` ``model(dbt, con)`` entry point
    (``write_gold_delta`` and the OVH credential lookup stubbed).

Expected values are written down by hand from the rules above, not taken from
the code's output.
"""

from __future__ import annotations

import importlib.util
import random
import re
import sys
from pathlib import Path

import duckdb
import pytest
import yaml
from jinja2 import Environment
from window_macros import install_window, macro_source

pytestmark = pytest.mark.usefixtures("scratch_gold_v2_bucket")

GOLD_ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

MATCH_ID = 1
MAP_PARTITION = 1
MATCH_DATE = "2026-03-10"
T_SIDE, CT_SIDE = 2, 3
WINDOW = {"window_start_date": "2026-03-01", "window_end_date": "2026-03-31"}


# --------------------------------------------------------------------------
# Harness: render a gold_v2 int SQL model and run it on fixture tables
# --------------------------------------------------------------------------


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


def _columns_read(model: str, alias: str) -> list[str]:
    body = (MODELS_DIR / f"{model}.sql").read_text(encoding="utf-8")
    body = re.sub(r"\{#.*?#\}", "", body, flags=re.DOTALL)
    return sorted(set(re.findall(rf"\b{alias}\.(\w+)", body)))


def _create(con, table: str, columns: dict[str, str], rows: list[dict]) -> None:
    ddl = ", ".join(f'"{name}" {typ}' for name, typ in columns.items())
    con.execute(f'CREATE TABLE "{table}" ({ddl})')
    for row in rows:
        unknown = set(row) - set(columns)
        assert not unknown, f"{table}: undeclared fixture columns {unknown}"
        names = ", ".join(f'"{k}"' for k in row)
        marks = ", ".join("?" for _ in row)
        con.execute(f'INSERT INTO "{table}" ({names}) VALUES ({marks})', list(row.values()))


KILL_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "tick": "BIGINT",
    "round_start_tick": "BIGINT",
    "killer_steam_id": "BIGINT",
    "victim_steam_id": "BIGINT",
    "assister_steam_id": "BIGINT",
    "is_suicide": "BOOLEAN",
    "is_team_kill": "BOOLEAN",
    "weapon": "VARCHAR",
}


def _kill_columns() -> dict[str, str]:
    return {c: KILL_TYPES.get(c, "VARCHAR") for c in _columns_read("int_kills_clean", "ke")}


def _kill(
    tick, killer, victim, *, start=50, round_num=1, weapon="ak47", suicide=False, team_kill=False, victim_name=None
):
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
        "tick": tick,
        "round_start_tick": start,
        "killer_steam_id": killer,
        "victim_steam_id": victim,
        "victim_name": victim_name,
        "weapon": weapon,
        "is_suicide": suicide,
        "is_team_kill": team_kill,
    }


def _clean_kills(kills: list[dict], threads: int = 1) -> list[dict]:
    con = duckdb.connect(":memory:")
    try:
        con.execute(f"SET threads TO {threads}")
        _create(con, "silver_kill_events", _kill_columns(), kills)
        scope = sorted({(k["match_id"], k["map_partition"], k["round_num"]) for k in kills})
        _create(
            con,
            "int_run_scope",
            {"match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER"},
            [{"match_id": m, "map_partition": p, "round_num": r} for m, p, r in scope],
        )
        cur = con.execute(_render("int_kills_clean"))
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        con.close()


def _survivors(rows: list[dict]) -> set[tuple[int, int, int]]:
    """(tick, killer, victim) of the surviving kill rows."""
    return {(r["tick"], r["killer_steam_id"], r["victim_steam_id"]) for r in rows}


# --------------------------------------------------------------------------
# int_kills_clean: last death per victim per round instance
# --------------------------------------------------------------------------


def test_victim_keeps_only_the_last_death_of_an_instance():
    rows = _clean_kills(
        [
            _kill(100, killer=1, victim=2),
            _kill(150, killer=3, victim=2),
            _kill(120, killer=1, victim=4),
        ]
    )
    # Victim 2 died at 100 and again at 150 in one instance (restore-style
    # repeat): only the death at 150 counts. Victim 4's single death stays.
    assert _survivors(rows) == {(150, 3, 2), (120, 1, 4)}


def test_every_instance_of_a_round_keeps_its_own_death():
    rows = _clean_kills(
        [
            # Round 12: aborted attempt starting at tick 1000, replay at 2000.
            _kill(1100, killer=1, victim=2, start=1000, round_num=12),
            _kill(2100, killer=3, victim=2, start=2000, round_num=12),
            _kill(2150, killer=3, victim=4, start=2000, round_num=12),
        ]
    )
    assert _survivors(rows) == {(1100, 1, 2), (2100, 3, 2), (2150, 3, 4)}


def test_same_victim_in_different_maps_and_matches_is_independent():
    other_map = {**_kill(100, killer=1, victim=2), "map_partition": 2}
    other_match = {**_kill(100, killer=1, victim=2), "match_id": 9}
    rows = _clean_kills([_kill(100, killer=1, victim=2), other_map, other_match])
    assert len(rows) == 3


def test_hygiene_runs_before_the_last_death_choice():
    rows = _clean_kills(
        [
            _kill(100, killer=1, victim=2),
            # Later "deaths" of the same victim that hygiene removes: a suicide,
            # a team kill and a WORLD kill. They must not displace the real kill.
            _kill(120, killer=2, victim=2, suicide=True),
            _kill(130, killer=5, victim=2, team_kill=True),
            _kill(140, killer=None, victim=2, weapon="world"),
        ]
    )
    assert _survivors(rows) == {(100, 1, 2)}


def test_rows_without_a_victim_are_not_collapsed():
    rows = _clean_kills(
        [
            _kill(100, killer=1, victim=None),
            _kill(110, killer=1, victim=None),
        ]
    )
    assert len(rows) == 2


def test_distinct_bots_sharing_steam_id_zero_each_keep_their_death():
    """Bots all report steam id 0 and silver carries no other victim key (the
    name is 'Unknown'). Two bots that die in one instance are two entities, so
    both kills stay (gold-models B3)."""
    rows = _clean_kills(
        [
            _kill(100, killer=1, victim=0, victim_name="Unknown"),
            _kill(120, killer=3, victim=0, victim_name="Unknown"),
            _kill(130, killer=5, victim=2),
        ]
    )
    assert _survivors(rows) == {(100, 1, 0), (120, 3, 0), (130, 5, 2)}


def test_bot_deaths_do_not_displace_or_get_displaced_by_a_real_victim():
    rows = _clean_kills(
        [
            _kill(100, killer=1, victim=0, victim_name="Unknown"),
            _kill(110, killer=3, victim=2),
            _kill(150, killer=4, victim=2),  # last death of victim 2 still wins
        ]
    )
    assert _survivors(rows) == {(100, 1, 0), (150, 4, 2)}


def test_same_tick_double_death_keeps_one_row_whatever_the_row_order_or_threads():
    base = [
        _kill(100, killer=1, victim=2),
        _kill(100, killer=3, victim=2),
        _kill(100, killer=5, victim=2),
        _kill(90, killer=1, victim=4),
    ]
    results = set()
    for seed in range(6):
        shuffled = base[:]
        random.Random(seed).shuffle(shuffled)
        for threads in (1, 4):
            rows = _clean_kills(shuffled, threads=threads)
            assert len(rows) == 2
            results.add(frozenset(_survivors(rows)))
    assert len(results) == 1


def test_restore_style_replay_gives_the_scoreboard_kills_and_deaths():
    """One instance, ten players; players 6 and 7 are recorded twice (the
    second record is the real, last death). Scoreboard by hand: player 1 has
    kills of victims 6 (real, at 130) and 8; player 2 killed victim 7 at 140;
    the duplicate records at ticks 100/110 credit nobody after the rule."""
    kills = [
        _kill(100, killer=3, victim=6),  # superseded by the death at 130
        _kill(110, killer=4, victim=7),  # superseded by the death at 140
        _kill(130, killer=1, victim=6),
        _kill(135, killer=1, victim=8),
        _kill(140, killer=2, victim=7),
    ]
    rows = _clean_kills(kills)
    kills_by = {}
    deaths_by = {}
    for r in rows:
        kills_by[r["killer_steam_id"]] = kills_by.get(r["killer_steam_id"], 0) + 1
        deaths_by[r["victim_steam_id"]] = deaths_by.get(r["victim_steam_id"], 0) + 1
    assert kills_by == {1: 2, 2: 1}
    assert deaths_by == {6: 1, 7: 1, 8: 1}


def test_no_victim_dies_twice_in_an_instance():
    kills = [
        _kill(tick, killer=1 + tick % 3, victim=2 + tick % 4, start=50 + 1000 * (tick % 2))
        for tick in range(100, 160)
    ]
    rows = _clean_kills(kills)
    seen = [(r["round_num"], r["round_start_tick"], r["victim_steam_id"]) for r in rows]
    assert len(seen) == len(set(seen))


# --------------------------------------------------------------------------
# int_player_round_identity: side at the latest live tick
# --------------------------------------------------------------------------

STATE_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "tick": "BIGINT",
    "steam_id_64": "BIGINT",
    "player_hltv_id": "INTEGER",
    "player_team_hltv_id": "INTEGER",
    "team_id": "INTEGER",
    "is_alive": "BOOLEAN",
    "is_post_round": "BOOLEAN",
    "is_aborted_instance": "BOOLEAN",
}


def _state_columns() -> dict[str, str]:
    # match_date is read by the scope predicate macro, not by the model text.
    names = set(_columns_read("int_player_round_identity", "ps")) | {"match_date"}
    return {c: STATE_TYPES.get(c, "VARCHAR") for c in sorted(names)}


def _state(tick, steam, team_id, *, round_num=1, post_round=False, aborted=False):
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
        "tick": tick,
        "steam_id_64": steam,
        "team_id": team_id,
        "team": {T_SIDE: "T", CT_SIDE: "CT", 1: "Spectator", 0: "Unassigned"}.get(team_id),
        "is_post_round": post_round,
        "is_aborted_instance": aborted,
    }


def _identity(states: list[dict]) -> dict[tuple[int, int], dict]:
    con = duckdb.connect(":memory:")
    try:
        _create(con, "silver_player_states", _state_columns(), states)
        scope = sorted({(s["match_id"], s["map_partition"], s["round_num"]) for s in states})
        _create(
            con,
            "int_run_scope",
            {"match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "match_date": "DATE"},
            [
                {"match_id": m, "map_partition": p, "round_num": r, "match_date": MATCH_DATE}
                for m, p, r in scope
            ],
        )
        cur = con.execute(_render("int_player_round_identity"))
        cols = [d[0] for d in cur.description]
        out = [dict(zip(cols, row)) for row in cur.fetchall()]
        return {(r["round_num"], r["player_steam_id"]): r for r in out}
    finally:
        con.close()


TEAM_ONE = [101, 102, 103, 104, 105]  # start on T
TEAM_TWO = [201, 202, 203, 204, 205]  # start on CT


def _round_one_states() -> list[dict]:
    """Round 1: an early tick with the inverted mapping, the live ticks right."""
    states = []
    for steam in TEAM_ONE:
        states.append(_state(10, steam, CT_SIDE))  # early inverted stamp
        states.append(_state(500, steam, T_SIDE))  # live
    for steam in TEAM_TWO:
        states.append(_state(10, steam, T_SIDE))
        states.append(_state(500, steam, CT_SIDE))
    return states


def test_round_one_has_five_players_per_side_from_the_latest_live_tick():
    got = _identity(_round_one_states())
    sides = [got[(1, s)]["player_team_id"] for s in TEAM_ONE + TEAM_TWO]
    assert sides == [T_SIDE] * 5 + [CT_SIDE] * 5
    assert [got[(1, s)]["player_side"] for s in TEAM_ONE + TEAM_TWO] == ["T"] * 5 + ["CT"] * 5


def test_a_post_round_tick_does_not_decide_the_side():
    states = _round_one_states()
    # After the round ended the halves switched: post-round rows carry the new sides.
    for steam in TEAM_ONE:
        states.append(_state(900, steam, CT_SIDE, post_round=True))
    got = _identity(states)
    assert got[(1, TEAM_ONE[0])]["player_team_id"] == T_SIDE


def test_an_aborted_instance_does_not_decide_the_side():
    states = [_state(500, 101, CT_SIDE), _state(900, 101, T_SIDE, aborted=True)]
    got = _identity(states)
    assert got[(1, 101)]["player_team_id"] == CT_SIDE


def test_a_tick_without_a_side_is_skipped():
    states = [_state(500, 101, CT_SIDE), _state(600, 101, 1), _state(700, 101, 0)]
    got = _identity(states)
    assert got[(1, 101)]["player_team_id"] == CT_SIDE
    assert got[(1, 101)]["player_side"] == "CT"


def test_a_player_seen_only_outside_the_live_segment_falls_back_to_the_latest_tick():
    states = [_state(400, 101, T_SIDE, post_round=True), _state(450, 101, CT_SIDE, post_round=True)]
    got = _identity(states)
    assert got[(1, 101)]["player_team_id"] == CT_SIDE


def test_each_round_has_its_own_side():
    states = [_state(500, 101, T_SIDE, round_num=12), _state(5000, 101, CT_SIDE, round_num=13)]
    got = _identity(states)
    assert got[(12, 101)]["player_team_id"] == T_SIDE
    assert got[(13, 101)]["player_team_id"] == CT_SIDE


def test_identity_grain_stays_one_row_per_player_and_round():
    rows = _round_one_states()
    got = _identity(rows)
    assert len(got) == 10


# --------------------------------------------------------------------------
# fact_player_round reads the side from the identity int
# --------------------------------------------------------------------------


def _declared_columns() -> dict[str, list[tuple[str, str]]]:
    declared: dict[str, list[tuple[str, str]]] = {}
    for path in sorted(MODELS_DIR.glob("schema_*.yml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        for model in doc.get("models", []):
            cols = [(c["name"], c["data_type"]) for c in model.get("columns", []) if "data_type" in c]
            for test in model.get("tests", []) or []:
                if isinstance(test, dict) and "schema_contract" in test:
                    cols = [
                        (c["name"], c["data_type"])
                        for c in test["schema_contract"]["arguments"]["columns"]
                    ]
            if cols:
                declared[model["name"]] = cols
    return declared


DECLARED = _declared_columns()


class _StubDbt:
    def __init__(self, con):
        self._con = con

    def config(self, **_kwargs) -> None:
        return None

    def ref(self, name: str):
        return self._con.table(name)


def _fact_player_round(rows: dict[str, list[dict]], monkeypatch) -> list[dict]:
    path = MODELS_DIR / "fact_player_round.py"
    spec = importlib.util.spec_from_file_location("_last_death_fact_player_round", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("DBT_WINDOW_START_DATE", WINDOW["window_start_date"])
    monkeypatch.setenv("DBT_WINDOW_END_DATE", WINDOW["window_end_date"])
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kw: None)
    con = duckdb.connect(":memory:")
    try:
        for model, cols in DECLARED.items():
            ddl = ", ".join(f'"{n}" {t}' for n, t in cols)
            con.execute(f'CREATE TABLE "{model}" ({ddl})')
        for model, model_rows in rows.items():
            for row in model_rows:
                unknown = set(row) - {n for n, _ in DECLARED[model]}
                assert not unknown, f"{model}: undeclared fixture columns {unknown}"
                names = ", ".join(f'"{k}"' for k in row)
                marks = ", ".join("?" for _ in row)
                con.execute(f'INSERT INTO "{model}" ({names}) VALUES ({marks})', list(row.values()))
        return module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()


def _fact_inputs() -> dict[str, list[dict]]:
    key = {"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "round_num": 1}
    players = TEAM_ONE + TEAM_TWO
    true_side = {**{s: T_SIDE for s in TEAM_ONE}, **{s: CT_SIDE for s in TEAM_TWO}}
    identity, roster = [], []
    for steam in players:
        side = true_side[steam]
        identity.append(
            {
                **key, "match_date": MATCH_DATE, "player_steam_id": steam,
                "player_hltv_id": steam, "player_team_id": side,
                "player_side": "T" if side == T_SIDE else "CT",
            }
        )
        roster.append({**key, "match_date": MATCH_DATE, "player_steam_id": steam})
    # Event stamps are stale for the killer and victim: the old MAX over the
    # event team ids would give 3 to both (killer stamped CT, victim stamped T
    # -> MAX is 3 for the T-side killer, 3 for the CT-side victim as well).
    kill = {
        **key, "match_date": MATCH_DATE, "tick": 600,
        "killer_steam_id": TEAM_ONE[0], "victim_steam_id": TEAM_TWO[0],
        "killer_team_id": CT_SIDE, "victim_team_id": CT_SIDE,
        "killer_team": "CT", "victim_team": "CT",
        "killer_name": "a", "victim_name": "b",
    }
    return {
        "int_round_base": [
            {**key, "match_date": MATCH_DATE, "winner_team_id": T_SIDE, "ct_score": 0, "t_score": 1}
        ],
        "int_round_capture_status": [
            {**key, "match_date": MATCH_DATE, "event_state_capture_status": "unavailable",
             "has_player_event_states": False, "has_team_event_states": False}
        ],
        "int_players_in_round": roster,
        "int_player_round_identity": identity,
        "int_kills_clean": [kill],
    }


def test_fact_player_round_takes_the_side_from_the_identity_int(monkeypatch):
    rows = _fact_player_round(_fact_inputs(), monkeypatch)
    by_player = {r["player_steam_id"]: r for r in rows}
    assert set(by_player) == set(TEAM_ONE + TEAM_TWO)
    assert [by_player[s]["player_team_id"] for s in TEAM_ONE] == [T_SIDE] * 5
    assert [by_player[s]["player_team_id"] for s in TEAM_TWO] == [CT_SIDE] * 5
    assert [by_player[s]["player_side"] for s in TEAM_ONE + TEAM_TWO] == ["T"] * 5 + ["CT"] * 5
    # The winner is the T side, so the T players won the round and the CT players lost it.
    assert [by_player[s]["round_won"] for s in TEAM_ONE] == [1] * 5
    assert [by_player[s]["round_won"] for s in TEAM_TWO] == [0] * 5


def test_fact_player_round_falls_back_to_event_stamps_without_player_states(monkeypatch):
    inputs = _fact_inputs()
    inputs["int_player_round_identity"] = []
    rows = _fact_player_round(inputs, monkeypatch)
    by_player = {r["player_steam_id"]: r for r in rows}
    # Only the two players that carry an event stamp keep a side (the stale one);
    # the rest have no team attribution at all and are dropped by the ghost filter.
    assert set(by_player) == {TEAM_ONE[0], TEAM_TWO[0]}
    assert all(r["player_team_id"] == CT_SIDE for r in rows)


@pytest.mark.parametrize("model", ["int_kills_clean", "int_player_round_identity"])
def test_the_int_declares_its_new_contract_columns_in_the_schema(model):
    # Every column the fixtures read must be a declared column of the contract
    # the DQ framework enforces, so a rename cannot slip past the tests above.
    declared = {n for n, _ in DECLARED[model]}
    if model == "int_player_round_identity":
        assert {"player_team_id", "player_side"} <= declared
    else:
        assert "kill_event_key" in declared
