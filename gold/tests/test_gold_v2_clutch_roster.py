"""Silver non-players are not clutchers of fact_clutch.

In a gold_v2 smoke run, 58 fact_clutch rows of one week had a silver
non-player (a coach or observer, ``int_map_non_players``) as the clutch player.
Silver writes economy rows for a coach in every round, so he sat in the clutch
roster of his side and was an alive candidate (never killed) of every clutch of
that side; ranked by steam id he could be the one picked.

Rule (spec C, user decision 2026-12-03, the fact_player_round rule): a flagged id
is in the clutch roster of a round only when he acts there - a kill, a death, an
assist, or non-zero damage dealt to or taken from another player. Clutch starts
and ``opponents_alive`` come from the kill stream alone (a side's death count
reaching 4; opponents alive = 5 - opponent deaths), so the rule removes no clutch
row and does not change the 1vX count: it changes who the alive candidates and
the team default are. Unflagged ids are unaffected.

The REAL ``int_map_non_players.sql`` is rendered with jinja2 (real
``gold_scope_predicate`` macro, ``source`` -> ``silver_<table>``) over fixture
silver ``player_event_states`` rows, and feeds the REAL ``fact_clutch``
``model(dbt, con)`` on a scratch in-memory DuckDB whose other refs are fixture
tables with the columns of the dbt schema ymls (``write_gold_delta`` and the OVH
credential lookup stubbed; nothing is written). Expected clutchers are written by
hand from the rule above and the clutch definition of specs/fact_clutch.md.
"""

from __future__ import annotations

import importlib.util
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
SIDE_NAME = {T_SIDE: "T", CT_SIDE: "CT"}
WINDOW = {"window_start_date": "2026-03-01", "window_end_date": "2026-03-31"}

TEAM_T = [101, 102, 103, 104, 105]
LAST_T = TEAM_T[4]  # the T player left alive after four T deaths
TEAM_CT = [201, 202, 203, 204, 205]
# A coach on the T side. His steam id sorts below every player's, so among the
# alive candidates he is ranked first (the smoke case: the coach was the pick).
COACH = 99


# --------------------------------------------------------------------------
# Harness
# --------------------------------------------------------------------------


def _declared_columns() -> dict[str, list[tuple[str, str]]]:
    declared: dict[str, list[tuple[str, str]]] = {}
    for path in sorted(MODELS_DIR.glob("schema_*.yml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        for model in doc.get("models", []):
            cols = [(c["name"], c["data_type"]) for c in model.get("columns", []) if "data_type" in c]
            for test in model.get("tests", []) or []:
                if isinstance(test, dict) and "schema_contract" in test:
                    cols = [(c["name"], c["data_type"]) for c in test["schema_contract"]["arguments"]["columns"]]
            if cols:
                declared[model["name"]] = cols
    return declared


DECLARED = _declared_columns()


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


def _key(round_num: int) -> dict:
    return {"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "round_num": round_num, "match_date": MATCH_DATE}


def _side(steam: int) -> int:
    return CT_SIDE if steam in TEAM_CT else T_SIDE


def _kill(round_num: int, n: int, killer: int, victim: int, assister=None) -> dict:
    return {
        **_key(round_num),
        "kill_event_key": f"k-{round_num}-{n}",
        "tick": 100 + 10 * n,
        "round_time_from_freeze_end": float(n),
        "killer_steam_id": killer,
        "killer_team_id": _side(killer),
        "killer_team": SIDE_NAME[_side(killer)],
        "killer_name": f"p{killer}",
        "victim_steam_id": victim,
        "victim_team_id": _side(victim),
        "victim_team": SIDE_NAME[_side(victim)],
        "victim_name": f"p{victim}",
        "assister_steam_id": assister,
    }


def _t_clutch_kills(round_num: int) -> list[dict]:
    """CT kills four T players; the fourth death starts a T clutch (1v5: no CT died)."""
    return [_kill(round_num, n, TEAM_CT[0], TEAM_T[n]) for n in range(4)]


def _economy(round_num: int, steam: int) -> dict:
    """A spawn pickup / equip row (silver writes them for a coach in every round)."""
    return {
        **_key(round_num),
        "player_steam_id": steam,
        "player_name": f"p{steam}",
        "player_team_id": _side(steam),
        "player_team": SIDE_NAME[_side(steam)],
    }


def _damage(round_num: int, attacker, victim, health_damage: int) -> dict:
    row = {**_key(round_num), "health_damage": health_damage}
    for role, steam in (("attacker", attacker), ("victim", victim)):
        if steam is not None:
            row[f"{role}_steam_id"] = steam
            row[f"{role}_team_id"] = _side(steam)
            row[f"{role}_team"] = SIDE_NAME[_side(steam)]
    return row


def _event_state(steam: int, is_non_player) -> dict:
    return {**_key(1), "steam_id_64": steam, "is_non_player": is_non_player}


def _flags(coach_flag) -> list[dict]:
    """Every player unflagged; the coach carries ``coach_flag`` (None = unknown)."""
    return [*(_event_state(s, False) for s in [*TEAM_T, *TEAM_CT]), _event_state(COACH, coach_flag)]


def _run_clutch(
    *,
    event_states: list[dict],
    kills: list[dict] | None = None,
    economy_players: list[int] | None = None,
    damage: list[dict] | None = None,
    monkeypatch,
) -> list[dict]:
    """Run the real int_map_non_players and fact_clutch on one round of fixture data.

    Valid case: CT kills T 101..104 (a T clutch of LAST_T, 1v5), every player and
    the coach has an economy row of the round. ``economy_players`` replaces the
    ids with an economy row; ``damage`` adds int_clutch_damage_events_scoped rows.
    """
    path = MODELS_DIR / "fact_clutch.py"
    spec = importlib.util.spec_from_file_location("_clutch_roster_fact_clutch", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("DBT_WINDOW_START_DATE", WINDOW["window_start_date"])
    monkeypatch.setenv("DBT_WINDOW_END_DATE", WINDOW["window_end_date"])
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kw: None)

    if economy_players is None:
        economy_players = [*TEAM_T, *TEAM_CT, COACH]
    rows = {
        "int_kills_clean": _t_clutch_kills(1) if kills is None else kills,
        "int_clutch_economy_events_scoped": [_economy(1, s) for s in economy_players],
        "int_clutch_damage_events_scoped": damage or [],
        "int_round_base": [{**_key(1), "winner_team_id": CT_SIDE, "ct_score": 1, "t_score": 0}],
    }
    con = duckdb.connect(":memory:")
    try:
        for model, cols in DECLARED.items():
            if model in ("int_map_non_players", "int_run_scope"):
                continue
            ddl = ", ".join(f'"{n}" {t}' for n, t in cols)
            con.execute(f'CREATE TABLE "{model}" ({ddl})')
        for model, model_rows in rows.items():
            for row in model_rows:
                unknown = set(row) - {n for n, _ in DECLARED[model]}
                assert not unknown, f"{model}: undeclared fixture columns {unknown}"
                names = ", ".join(f'"{k}"' for k in row)
                marks = ", ".join("?" for _ in row)
                con.execute(f'INSERT INTO "{model}" ({names}) VALUES ({marks})', list(row.values()))
        con.execute(
            'CREATE TABLE silver_player_event_states (match_id BIGINT, map_partition BIGINT, '
            'round_num INTEGER, match_date DATE, steam_id_64 BIGINT, is_non_player BOOLEAN)'
        )
        for row in event_states:
            con.execute(
                "INSERT INTO silver_player_event_states VALUES (?, ?, ?, ?, ?, ?)",
                [row["match_id"], row["map_partition"], row["round_num"], row["match_date"],
                 row["steam_id_64"], row["is_non_player"]],
            )
        con.execute(
            "CREATE TABLE int_run_scope AS SELECT * FROM (VALUES "
            f"({MATCH_ID}::BIGINT, {MAP_PARTITION}::BIGINT, 1::INTEGER, DATE '{MATCH_DATE}')) "
            "AS t(match_id, map_partition, round_num, match_date)"
        )
        con.execute(f'CREATE TABLE "int_map_non_players" AS {_render("int_map_non_players")}')
        return module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()


def _clutch_of(rows: list[dict], side: int) -> dict:
    found = [r for r in rows if r["clutch_team_id"] == side]
    assert len(found) == 1, found
    return found[0]


def _keys(rows: list[dict]) -> list[tuple]:
    return sorted((r["match_id"], r["map_partition"], r["round_num"], r["clutch_team_id"]) for r in rows)


EXPECTED_KEYS = [(MATCH_ID, MAP_PARTITION, 1, T_SIDE)]


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "damage",
    [
        [],
        [_damage(1, COACH, COACH, 100)],
        [_damage(1, None, COACH, 100)],
        [_damage(1, COACH, TEAM_CT[1], 0)],
    ],
    ids=["economy_rows_only", "self_damage", "world_damage_taken", "zero_damage_dealt"],
)
def test_a_flagged_coach_who_does_not_act_is_not_the_clutcher(monkeypatch, damage):
    # The coach is not a candidate: the last T player alive is the only one.
    rows = _run_clutch(event_states=_flags(True), damage=damage, monkeypatch=monkeypatch)
    assert _keys(rows) == EXPECTED_KEYS
    clutch = _clutch_of(rows, T_SIDE)
    assert clutch["player_steam_id"] == LAST_T
    assert clutch["clutcher_player_resolved"] == 1
    assert COACH not in {r["player_steam_id"] for r in rows}


def test_the_coach_does_not_change_the_1vx_count(monkeypatch):
    # opponents_alive = 5 - opponent deaths: no CT died, so 1v5 with or without the coach.
    flagged = _clutch_of(_run_clutch(event_states=_flags(True), monkeypatch=monkeypatch), T_SIDE)
    unflagged = _clutch_of(_run_clutch(event_states=_flags(False), monkeypatch=monkeypatch), T_SIDE)
    assert (flagged["opponents_alive"], flagged["clutch_state_label"]) == (5, "1v5")
    assert (unflagged["opponents_alive"], unflagged["clutch_state_label"]) == (5, "1v5")


def test_a_flagged_coach_is_not_the_team_default_when_no_player_is_left_in_the_roster(monkeypatch):
    # The last T player has no event in the round, so only the coach looks alive.
    # Without him there is no alive candidate: the team default (lowest steam id of
    # the T roster) is the clutcher, unresolved.
    economy = [s for s in [*TEAM_T, *TEAM_CT, COACH] if s != LAST_T]
    rows = _run_clutch(event_states=_flags(True), economy_players=economy, monkeypatch=monkeypatch)
    assert _keys(rows) == EXPECTED_KEYS
    clutch = _clutch_of(rows, T_SIDE)
    assert clutch["player_steam_id"] == TEAM_T[0]
    assert clutch["clutcher_player_resolved"] == 0


@pytest.mark.parametrize(
    "damage",
    [[_damage(1, COACH, TEAM_CT[1], 12)], [_damage(1, TEAM_CT[1], COACH, 12)]],
    ids=["damage_dealt_to_another_player", "damage_taken_from_another_player"],
)
def test_a_flagged_coach_who_acts_in_the_round_stays_a_candidate(monkeypatch, damage):
    # He has a fact_player_round row in this round, so he is in the clutch roster:
    # two alive candidates, the lowest steam id (the coach) picked, unresolved.
    rows = _run_clutch(event_states=_flags(True), damage=damage, monkeypatch=monkeypatch)
    clutch = _clutch_of(rows, T_SIDE)
    assert clutch["player_steam_id"] == COACH
    assert clutch["clutcher_player_resolved"] == 0


@pytest.mark.parametrize("flag", [None, False], ids=["null_is_unknown", "false_is_player"])
def test_an_unflagged_coach_stays_a_candidate(monkeypatch, flag):
    # The rule reads the flag only: the old behaviour (two candidates, lowest picked).
    rows = _run_clutch(event_states=_flags(flag), monkeypatch=monkeypatch)
    assert _keys(rows) == EXPECTED_KEYS
    clutch = _clutch_of(rows, T_SIDE)
    assert clutch["player_steam_id"] == COACH
    assert clutch["clutcher_player_resolved"] == 0


def test_clutches_without_a_flagged_candidate_are_unchanged(monkeypatch):
    # Both sides clutch; the flagged coach sits on T but takes no part. The CT
    # clutch (no flagged id among its candidates) is identical to the run where
    # nobody is flagged; the T clutch changes only its clutcher columns.
    kills = [
        *_t_clutch_kills(1),
        *(_kill(1, 10 + n, LAST_T, TEAM_CT[n]) for n in range(4)),
    ]
    flagged = _run_clutch(event_states=_flags(True), kills=kills, monkeypatch=monkeypatch)
    unflagged = _run_clutch(event_states=_flags(False), kills=kills, monkeypatch=monkeypatch)
    assert _keys(flagged) == _keys(unflagged) == sorted([*EXPECTED_KEYS, (MATCH_ID, MAP_PARTITION, 1, CT_SIDE)])
    assert _clutch_of(flagged, CT_SIDE) == _clutch_of(unflagged, CT_SIDE)
    assert _clutch_of(flagged, CT_SIDE)["player_steam_id"] == TEAM_CT[4]
    clutcher_columns = {"player_steam_id", "player_name", "clutcher_player_resolved"}
    t_flagged, t_unflagged = _clutch_of(flagged, T_SIDE), _clutch_of(unflagged, T_SIDE)
    assert {c for c in t_flagged if t_flagged[c] != t_unflagged[c]} <= clutcher_columns
    assert (t_flagged["player_steam_id"], t_unflagged["player_steam_id"]) == (LAST_T, COACH)


def test_a_map_without_player_event_states_rows_keeps_its_clutcher(monkeypatch):
    # No flag exists on the map: nobody is listed, the old behaviour holds.
    rows = _run_clutch(event_states=[], monkeypatch=monkeypatch)
    assert _clutch_of(rows, T_SIDE)["player_steam_id"] == COACH
