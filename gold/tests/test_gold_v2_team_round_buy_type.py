"""Team-round buy type (C3 equipment-state axis B) on the player/event facts.

Runs the REAL gold_v2 ``model(dbt, con)`` entry points against a scratch
in-memory DuckDB whose ``dbt.ref`` relations are small fixture tables (columns
taken from the dbt schema ymls, so a column a model reads but the contract does
not declare fails loudly). ``write_gold_delta`` and the OVH credential lookup
are stubbed: nothing is written anywhere.

Expected outcomes are written down independently of the model code, from the C3
definition in ``gold/catalog/policies.yaml`` (``own_buy_type_equipment_state``,
``buy_type_eco_max_equipment_value``, ``buy_type_force_max_equipment_value``)
and the D2 design note (team_id is the in-round SIDE id, 2 = T / 3 = CT; a
round-only join doubles rows):

  * start equipment value < eco max -> 'eco'; < force max -> 'force'; else
    'full'; NULL equipment -> 'unknown' (fact_team_round.own_buy_type);
  * the player/event facts carry the same value of the participant's own team,
    joined on (match_id, map_partition, round_num, team_id); the opponent is the
    other side (5 - side);
  * axis B is never NULL: no team-round row, or a side id outside {2, 3}, gives
    'unknown' (single-team round: opponent 'unknown');
  * fact_economy_round.opponent_buy_type is axis A: NULL stays NULL.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import duckdb
import pytest
import yaml

pytestmark = pytest.mark.usefixtures("scratch_gold_v2_bucket")

GOLD_ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

POLICIES = yaml.safe_load((GOLD_ROOT / "catalog" / "policies.yaml").read_text(encoding="utf-8"))
CONSTANTS = POLICIES["constants"] if "constants" in POLICIES else POLICIES
ECO_MAX = CONSTANTS["buy_type_eco_max_equipment_value"]["value"]
FORCE_MAX = CONSTANTS["buy_type_force_max_equipment_value"]["value"]

# Equipment values chosen from the C3 thresholds (policies.yaml), not from code.
ECO_VALUE = ECO_MAX - 1  # -> 'eco'
FORCE_VALUE = ECO_MAX  # lower boundary of 'force'
FORCE_TOP_VALUE = FORCE_MAX - 1  # -> 'force'
FULL_VALUE = FORCE_MAX  # lower boundary of 'full'

AXIS_B_VALUES = ["eco", "force", "full", "unknown"]

MATCH_ID = 1
MAP_PARTITION = 1
MATCH_DATE = "2026-03-10"
SIDE_T = 2
SIDE_CT = 3
SIDE_NAME = {SIDE_T: "T", SIDE_CT: "CT", 0: "Unassigned"}
PLAYER_A = 100  # side T: opening killer, original killer of the trade
PLAYER_B = 200  # side CT: opening victim, traded player
PLAYER_C = 300  # side CT: trade killer


# --------------------------------------------------------------------------
# Harness (same shape as test_gold_v2_round_attributes.py)
# --------------------------------------------------------------------------


def _declared_columns() -> dict[str, list[tuple[str, str]]]:
    declared: dict[str, list[tuple[str, str]]] = {}
    for path in sorted(MODELS_DIR.glob("schema_*.yml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        for model in doc.get("models", []):
            cols = [
                (c["name"], c["data_type"])
                for c in model.get("columns", [])
                if "data_type" in c
            ]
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


def _model_node(model: str) -> dict:
    doc = yaml.safe_load(
        (MODELS_DIR / f"schema_{model}.yml").read_text(encoding="utf-8")
    )
    return next(m for m in doc["models"] if m["name"] == model)


def _load_model_module(name: str):
    path = MODELS_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_team_round_buy_type_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _StubDbt:
    def __init__(self, con: duckdb.DuckDBPyConnection):
        self._con = con

    def config(self, **_kwargs) -> None:
        return None

    def ref(self, name: str):
        return self._con.table(name)


def _make_tables(con: duckdb.DuckDBPyConnection, rows: dict[str, list[dict]]) -> None:
    for model, cols in DECLARED.items():
        ddl = ", ".join(f'"{n}" {t}' for n, t in cols)
        con.execute(f'CREATE TABLE "{model}" ({ddl})')
    for model, model_rows in rows.items():
        for row in model_rows:
            unknown = set(row) - {n for n, _ in DECLARED[model]}
            assert not unknown, f"{model}: undeclared fixture columns {unknown}"
            names = ", ".join(f'"{k}"' for k in row)
            marks = ", ".join("?" for _ in row)
            con.execute(
                f'INSERT INTO "{model}" ({names}) VALUES ({marks})', list(row.values())
            )


def _run_model(model_name: str, rows: dict[str, list[dict]], monkeypatch, probe_sql=None):
    """Run the real model; with ``probe_sql`` also return that query's rows over the fixture."""
    module = _load_model_module(model_name)
    monkeypatch.setenv("DBT_WINDOW_START_DATE", "2026-03-01")
    monkeypatch.setenv("DBT_WINDOW_END_DATE", "2026-03-31")
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kwargs: None)
    con = duckdb.connect(":memory:")
    try:
        _make_tables(con, rows)
        out = module.model(_StubDbt(con), con).to_pylist()
        if probe_sql is None:
            return out
        return out, con.sql(probe_sql).fetchall()
    finally:
        con.close()


# --------------------------------------------------------------------------
# Fixture builders: a valid case, negative cases change one thing
# --------------------------------------------------------------------------


def _key(round_num: int) -> dict:
    return {"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "round_num": round_num}


def _team_state(round_num: int, side: int, equipment: int | None) -> dict:
    """int_team_round_state row on the exact freeze-end route."""
    return {
        **_key(round_num),
        "match_date": MATCH_DATE,
        "team_id": side,
        "team": SIDE_NAME[side],
        "event_state_capture_status": "captured",
        "fs_exact_source": "team_event_states.freeze_time_start",
        "fs_exact_equipment_value": equipment,
        "fe_exact_source": "team_event_states.freeze_time_end",
        "fe_exact_equipment_value": equipment,
    }


def _kill(round_num, n, tick, killer, killer_side, victim, victim_side) -> dict:
    return {
        **_key(round_num),
        "match_date": MATCH_DATE,
        "kill_event_key": f"k-{round_num}-{n}",
        "tick": tick,
        "round_time_from_freeze_end": tick / 100.0,
        "killer_steam_id": killer,
        "killer_team_id": killer_side,
        "killer_team": SIDE_NAME[killer_side],
        "killer_name": f"p{killer}",
        "victim_steam_id": victim,
        "victim_team_id": victim_side,
        "victim_team": SIDE_NAME[victim_side],
        "victim_name": f"p{victim}",
        "weapon": "ak47",
        "is_headshot": False,
    }


def _round_kills(round_num: int, a_side: int = SIDE_T, b_side: int = SIDE_CT) -> list[dict]:
    """A kills B (opening, t=1.0s), then C (B's teammate) kills A 1.0s later (trade)."""
    return [
        _kill(round_num, 1, 100, PLAYER_A, a_side, PLAYER_B, b_side),
        _kill(round_num, 2, 200, PLAYER_C, b_side, PLAYER_A, a_side),
    ]


def _fixture(
    equipment: dict[int, dict[int, int | None]],
    *,
    winners: dict[int, int | None] | None = None,
    a_side: int = SIDE_T,
    b_side: int = SIDE_CT,
) -> dict[str, list[dict]]:
    """Valid fixture: per round A (T) kills B (CT), C (CT) trades; two team rows per round.

    ``equipment`` maps round_num -> {side id: start equipment value}; a side that
    is absent from the inner dict has NO team-round row (single-team round).
    """
    winners = winners or {}
    base, capture, roster, kills, team_state = [], [], [], [], []
    for round_num, by_side in equipment.items():
        key = _key(round_num)
        base.append(
            {**key, "match_date": MATCH_DATE, "winner_team_id": winners.get(round_num, SIDE_T),
             "ct_score": 0, "t_score": 0, "team1_hltv_id": 1, "team2_hltv_id": 2}
        )
        capture.append(
            {**key, "match_date": MATCH_DATE, "event_state_capture_status": "captured",
             "has_player_event_states": False, "has_team_event_states": True}
        )
        for steam in (PLAYER_A, PLAYER_B, PLAYER_C):
            roster.append({**key, "match_date": MATCH_DATE, "player_steam_id": steam})
        kills.extend(_round_kills(round_num, a_side, b_side))
        for side, value in by_side.items():
            team_state.append(_team_state(round_num, side, value))
    return {
        "int_round_base": base,
        "int_round_capture_status": capture,
        "int_players_in_round": roster,
        "int_kills_clean": kills,
        "int_team_round_state": team_state,
    }


def _clutch_fixture(equipment: dict[int, int | None]) -> dict[str, list[dict]]:
    """Round 1: both teams lose 4 players (T first, then CT), so each side starts a clutch."""
    kills = []
    for n in range(4):
        kills.append(_kill(1, 10 + n, 10 + 20 * n, 101, SIDE_CT, 201 + n, SIDE_T))
        kills.append(_kill(1, 20 + n, 20 + 20 * n, 205, SIDE_T, 102 + n, SIDE_CT))
    fixture = _fixture({1: {}})
    fixture["int_kills_clean"] = kills
    fixture["int_team_round_state"] = [_team_state(1, s, v) for s, v in equipment.items()]
    return fixture


# Round -> equipment of {T, CT}: every cell a different bucket combination.
TWO_TEAM_ROUNDS = {
    1: {SIDE_T: ECO_VALUE, SIDE_CT: FORCE_VALUE},
    2: {SIDE_T: FULL_VALUE, SIDE_CT: ECO_VALUE},
    3: {SIDE_T: FORCE_TOP_VALUE, SIDE_CT: FULL_VALUE},
}
# What the C3 definition gives for those values.
EXPECTED_BUY = {
    1: {SIDE_T: "eco", SIDE_CT: "force"},
    2: {SIDE_T: "full", SIDE_CT: "eco"},
    3: {SIDE_T: "force", SIDE_CT: "full"},
}


def _opponent(side: int) -> int:
    return SIDE_CT if side == SIDE_T else SIDE_T


def _by(rows: list[dict], *cols: str) -> dict:
    return {tuple(r[c] for c in cols): r for r in rows}


# --------------------------------------------------------------------------
# (a) own / opponent buy type of a player
# --------------------------------------------------------------------------


def test_player_own_buy_type_is_its_team_row_and_opponent_is_the_other_side(monkeypatch):
    rows = _run_model("fact_player_round", _fixture(TWO_TEAM_ROUNDS), monkeypatch)
    got = _by(rows, "round_num", "player_steam_id")
    assert len(got) == 3 * len(TWO_TEAM_ROUNDS)
    for round_num, expected in EXPECTED_BUY.items():
        for steam, side in ((PLAYER_A, SIDE_T), (PLAYER_B, SIDE_CT), (PLAYER_C, SIDE_CT)):
            row = got[(round_num, steam)]
            assert row["player_team_id"] == side
            assert row["own_buy_type"] == expected[side], (round_num, steam)
            assert row["opponent_own_buy_type"] == expected[_opponent(side)], (round_num, steam)


def test_player_buy_type_matches_the_team_round_fact_on_the_same_side(monkeypatch):
    fixture = _fixture(TWO_TEAM_ROUNDS)
    player = _by(_run_model("fact_player_round", fixture, monkeypatch), "round_num", "player_steam_id")
    team = _by(_run_model("fact_team_round", fixture, monkeypatch), "round_num", "team_id")
    for (round_num, _steam), row in player.items():
        assert row["own_buy_type"] == team[(round_num, row["player_team_id"])]["own_buy_type"]
        assert (
            row["opponent_own_buy_type"]
            == team[(round_num, _opponent(row["player_team_id"]))]["own_buy_type"]
        )


# --------------------------------------------------------------------------
# (b) single-team round, (c) missing team-state row
# --------------------------------------------------------------------------


def test_single_team_round_gives_unknown_opponent_for_the_player_with_a_row(monkeypatch):
    # Round 1 has no T row: the CT players have no opponent row.
    rows = _run_model(
        "fact_player_round", _fixture({1: {SIDE_CT: FULL_VALUE}}), monkeypatch
    )
    got = _by(rows, "player_steam_id")
    assert got[(PLAYER_B,)]["own_buy_type"] == "full"
    assert got[(PLAYER_B,)]["opponent_own_buy_type"] == "unknown"
    assert got[(PLAYER_C,)]["opponent_own_buy_type"] == "unknown"
    # (c) The T player has no team row of its own: unknown, never NULL.
    assert got[(PLAYER_A,)]["own_buy_type"] == "unknown"
    assert got[(PLAYER_A,)]["opponent_own_buy_type"] == "full"


def test_missing_team_state_rows_give_unknown_not_null(monkeypatch):
    rows = _run_model("fact_player_round", _fixture({1: {}}), monkeypatch)
    assert len(rows) == 3
    for row in rows:
        assert row["own_buy_type"] == "unknown"
        assert row["opponent_own_buy_type"] == "unknown"


def test_null_equipment_value_gives_unknown_own_buy_type(monkeypatch):
    rows = _run_model(
        "fact_player_round",
        _fixture({1: {SIDE_T: None, SIDE_CT: FORCE_VALUE}}),
        monkeypatch,
    )
    got = _by(rows, "player_steam_id")
    assert got[(PLAYER_A,)]["own_buy_type"] == "unknown"
    assert got[(PLAYER_A,)]["opponent_own_buy_type"] == "force"
    assert got[(PLAYER_B,)]["own_buy_type"] == "force"
    assert got[(PLAYER_B,)]["opponent_own_buy_type"] == "unknown"


def test_side_id_outside_two_and_three_is_unknown_and_has_no_opponent(monkeypatch):
    # Both players carry side id 0 although both team rows exist.
    rows = _run_model(
        "fact_player_round",
        _fixture({1: {SIDE_T: ECO_VALUE, SIDE_CT: FULL_VALUE}}, a_side=0, b_side=0),
        monkeypatch,
    )
    assert len(rows) == 3
    for row in rows:
        assert row["player_team_id"] == 0
        assert row["own_buy_type"] == "unknown"
        assert row["opponent_own_buy_type"] == "unknown"


# --------------------------------------------------------------------------
# (d) row count unchanged: the join key includes team_id
# --------------------------------------------------------------------------

ROW_COUNT_MODELS = {
    # model -> rows per round for the fixture (A, B, C players / one opening / one trade)
    "fact_player_round": 3,
    "fact_opening_duel": 1,
    "fact_trade": 1,
    "fact_weapon_usage": 2,  # A and C killed with ak47; B did not
}


@pytest.mark.parametrize("model", sorted(ROW_COUNT_MODELS))
def test_row_count_is_unchanged_with_two_team_rows_per_round(model, monkeypatch):
    with_teams = _run_model(model, _fixture(TWO_TEAM_ROUNDS), monkeypatch)
    without_teams = _run_model(model, _fixture({n: {} for n in TWO_TEAM_ROUNDS}), monkeypatch)
    assert len(with_teams) == len(without_teams)
    assert len(with_teams) == ROW_COUNT_MODELS[model] * len(TWO_TEAM_ROUNDS)


def test_clutch_row_count_is_unchanged_with_two_team_rows(monkeypatch):
    with_teams = _run_model(
        "fact_clutch", _clutch_fixture({SIDE_T: ECO_VALUE, SIDE_CT: FULL_VALUE}), monkeypatch
    )
    without_teams = _run_model("fact_clutch", _clutch_fixture({}), monkeypatch)
    assert len(with_teams) == len(without_teams) == 2  # one clutch per side


def test_economy_row_count_is_one_per_team_row_and_keys_stay_unique(monkeypatch):
    rows = _run_model("fact_economy_round", _fixture(TWO_TEAM_ROUNDS), monkeypatch)
    assert len(rows) == 2 * len(TWO_TEAM_ROUNDS)
    assert len(_by(rows, "round_num", "team_id")) == len(rows)


# --------------------------------------------------------------------------
# (e) role columns pick their own side
# --------------------------------------------------------------------------


def test_opening_roles_pick_their_own_team(monkeypatch):
    rows = _run_model("fact_opening_duel", _fixture(TWO_TEAM_ROUNDS), monkeypatch)
    got = _by(rows, "round_num")
    for round_num, expected in EXPECTED_BUY.items():
        row = got[(round_num,)]
        assert row["opening_killer_team_id"] == SIDE_T
        assert row["opening_killer_own_buy_type"] == expected[SIDE_T]
        assert row["opening_victim_team_id"] == SIDE_CT
        assert row["opening_victim_own_buy_type"] == expected[SIDE_CT]


def test_opening_roles_follow_the_sides_when_the_killer_is_ct(monkeypatch):
    rows = _run_model(
        "fact_opening_duel",
        _fixture(TWO_TEAM_ROUNDS, a_side=SIDE_CT, b_side=SIDE_T),
        monkeypatch,
    )
    got = _by(rows, "round_num")
    for round_num, expected in EXPECTED_BUY.items():
        row = got[(round_num,)]
        assert row["opening_killer_team_id"] == SIDE_CT
        assert row["opening_killer_own_buy_type"] == expected[SIDE_CT]
        assert row["opening_victim_own_buy_type"] == expected[SIDE_T]


def test_trade_roles_pick_their_own_team(monkeypatch):
    rows = _run_model("fact_trade", _fixture(TWO_TEAM_ROUNDS), monkeypatch)
    got = _by(rows, "round_num")
    assert len(got) == len(TWO_TEAM_ROUNDS)
    for round_num, expected in EXPECTED_BUY.items():
        row = got[(round_num,)]
        # C (CT) avenges B (CT), who was killed by A (T).
        assert row["trade_killer_team_id"] == row["traded_player_team_id"] == SIDE_CT
        assert row["original_killer_team_id"] == SIDE_T
        assert row["trade_killer_own_buy_type"] == expected[SIDE_CT]
        assert row["original_killer_own_buy_type"] == expected[SIDE_T]


def test_trade_role_with_a_missing_team_row_is_unknown(monkeypatch):
    rows = _run_model("fact_trade", _fixture({1: {SIDE_CT: FULL_VALUE}}), monkeypatch)
    assert len(rows) == 1
    assert rows[0]["trade_killer_own_buy_type"] == "full"
    assert rows[0]["original_killer_own_buy_type"] == "unknown"


def test_clutch_team_own_buy_type_follows_the_clutching_side(monkeypatch):
    rows = _run_model(
        "fact_clutch",
        _clutch_fixture({SIDE_T: ECO_VALUE, SIDE_CT: FULL_VALUE}),
        monkeypatch,
    )
    got = _by(rows, "clutch_team_id")
    assert got[(SIDE_T,)]["clutch_team_own_buy_type"] == "eco"
    assert got[(SIDE_CT,)]["clutch_team_own_buy_type"] == "full"


def test_clutch_team_with_no_team_row_is_unknown(monkeypatch):
    rows = _run_model("fact_clutch", _clutch_fixture({SIDE_CT: FORCE_VALUE}), monkeypatch)
    got = _by(rows, "clutch_team_id")
    assert got[(SIDE_CT,)]["clutch_team_own_buy_type"] == "force"
    assert got[(SIDE_T,)]["clutch_team_own_buy_type"] == "unknown"


def test_weapon_usage_own_buy_type_is_the_players_team(monkeypatch):
    rows = _run_model("fact_weapon_usage", _fixture(TWO_TEAM_ROUNDS), monkeypatch)
    got = _by(rows, "round_num", "player_steam_id")
    for round_num, expected in EXPECTED_BUY.items():
        assert got[(round_num, PLAYER_A)]["own_buy_type"] == expected[SIDE_T]
        assert got[(round_num, PLAYER_C)]["own_buy_type"] == expected[SIDE_CT]


# --------------------------------------------------------------------------
# fact_economy_round: opponent_buy_type (axis A, NULL stays NULL) and round_won
# --------------------------------------------------------------------------


def test_economy_opponent_buy_type_is_the_other_sides_economy_buy_type(monkeypatch):
    rows = _run_model("fact_economy_round", _fixture(TWO_TEAM_ROUNDS), monkeypatch)
    got = _by(rows, "round_num", "team_id")
    for round_num, expected in EXPECTED_BUY.items():
        for side in (SIDE_T, SIDE_CT):
            row = got[(round_num, side)]
            assert row["buy_type"] == expected[side]
            assert row["opponent_buy_type"] == expected[_opponent(side)]


def test_economy_opponent_buy_type_is_null_for_a_single_team_round(monkeypatch):
    rows = _run_model("fact_economy_round", _fixture({1: {SIDE_CT: FULL_VALUE}}), monkeypatch)
    assert len(rows) == 1
    assert rows[0]["buy_type"] == "full"
    assert rows[0]["opponent_buy_type"] is None  # axis A: NULL, never 'unknown'


def test_economy_opponent_buy_type_null_stays_null(monkeypatch):
    # The T row has NULL equipment (axis A buy_type NULL): its opponent's
    # opponent_buy_type is NULL, and the T row still sees the CT value.
    rows = _run_model(
        "fact_economy_round",
        _fixture({1: {SIDE_T: None, SIDE_CT: FORCE_VALUE}}),
        monkeypatch,
    )
    got = _by(rows, "team_id")
    assert got[(SIDE_T,)]["buy_type"] is None
    assert got[(SIDE_CT,)]["opponent_buy_type"] is None
    assert got[(SIDE_T,)]["opponent_buy_type"] == "force"


def test_economy_round_won_is_one_zero_or_null_by_winner(monkeypatch):
    equipment = {n: {SIDE_T: ECO_VALUE, SIDE_CT: FULL_VALUE} for n in (1, 2, 3)}
    rows = _run_model(
        "fact_economy_round",
        _fixture(equipment, winners={1: SIDE_T, 2: SIDE_CT, 3: None}),
        monkeypatch,
    )
    got = _by(rows, "round_num", "team_id")
    assert (got[(1, SIDE_T)]["round_won"], got[(1, SIDE_CT)]["round_won"]) == (1, 0)
    assert (got[(2, SIDE_T)]["round_won"], got[(2, SIDE_CT)]["round_won"]) == (0, 1)
    # DD22: unknown winner is NULL for both teams, never 0.
    assert got[(3, SIDE_T)]["round_won"] is None
    assert got[(3, SIDE_CT)]["round_won"] is None


# --------------------------------------------------------------------------
# (f) fact_team_round output unchanged by the refactor
# --------------------------------------------------------------------------

# (route fixture columns, expected start_equipment_value, expected own_buy_type)
# Routes of the freeze-END tactical start (policies.yaml
# own_buy_type_equipment_state; fact_team_round card section 4):
#   exact freeze_time_end            -> fe_exact_equipment_value
#   round_start_fallback / missing   -> fe_sampled_round_start_equipment_value
#   anything else (unavailable)      -> fe_sampled_freeze_equipment_value
ROUTE_CASES = [
    ({"fe_exact_source": "team_event_states.freeze_time_end", "fe_exact_equipment_value": ECO_VALUE,
      "fe_sampled_round_start_equipment_value": FULL_VALUE, "fe_sampled_freeze_equipment_value": FULL_VALUE},
     ECO_VALUE, "eco"),
    ({"fe_exact_source": "team_event_states.freeze_time_end", "fe_exact_equipment_value": FORCE_VALUE},
     FORCE_VALUE, "force"),
    ({"fe_exact_source": "team_event_states.freeze_time_end", "fe_exact_equipment_value": FORCE_TOP_VALUE},
     FORCE_TOP_VALUE, "force"),
    ({"fe_exact_source": "team_event_states.freeze_time_end", "fe_exact_equipment_value": FULL_VALUE},
     FULL_VALUE, "full"),
    ({"fe_exact_source": "team_event_states.freeze_time_end", "fe_exact_equipment_value": None,
      "fe_sampled_round_start_equipment_value": FULL_VALUE},
     None, "unknown"),
    ({"fe_exact_source": "team_event_states.round_start_fallback", "fe_exact_equipment_value": FULL_VALUE,
      "fe_sampled_round_start_equipment_value": ECO_VALUE, "fe_sampled_freeze_equipment_value": FULL_VALUE},
     ECO_VALUE, "eco"),
    ({"fe_exact_source": "team_event_states.missing", "fe_exact_equipment_value": FULL_VALUE,
      "fe_sampled_round_start_equipment_value": FORCE_VALUE, "fe_sampled_freeze_equipment_value": FULL_VALUE},
     FORCE_VALUE, "force"),
    ({"fe_exact_source": "team_event_states.missing", "fe_sampled_round_start_equipment_value": None,
      "fe_sampled_freeze_equipment_value": FULL_VALUE},
     None, "unknown"),
    ({"fe_exact_source": "unavailable", "fe_exact_equipment_value": FULL_VALUE,
      "fe_sampled_round_start_equipment_value": FULL_VALUE, "fe_sampled_freeze_equipment_value": ECO_VALUE},
     ECO_VALUE, "eco"),
    ({"fe_exact_source": "unavailable", "fe_sampled_freeze_equipment_value": None,
      "fe_sampled_round_start_equipment_value": FULL_VALUE},
     None, "unknown"),
]

# fact_team_round's CASEs before the refactor (verbatim, with the
# then-current literal thresholds from policies.yaml), evaluated by the test on
# the same fixture table: the refactored model must give the same two columns.
LEGACY_TEAM_ROUND_SQL = f"""
    SELECT round_num, team_id,
        CASE
            WHEN trs.fe_exact_source = 'team_event_states.freeze_time_end' THEN trs.fe_exact_equipment_value
            WHEN trs.fe_exact_source IN ('team_event_states.round_start_fallback', 'team_event_states.missing')
                THEN trs.fe_sampled_round_start_equipment_value
            ELSE trs.fe_sampled_freeze_equipment_value
        END AS start_equipment_value,
        CASE
            WHEN start_equipment_value IS NULL THEN 'unknown'
            WHEN start_equipment_value < {ECO_MAX} THEN 'eco'
            WHEN start_equipment_value < {FORCE_MAX} THEN 'force'
            ELSE 'full'
        END AS own_buy_type
    FROM int_team_round_state AS trs
"""


def _route_fixture() -> dict[str, list[dict]]:
    fixture = _fixture({n + 1: {} for n in range(len(ROUTE_CASES))})
    # One T row per round carrying the route columns.
    fixture["int_team_round_state"] = [
        {**_team_state(n + 1, SIDE_T, None), "fe_exact_equipment_value": None, **columns}
        for n, (columns, _value, _buy) in enumerate(ROUTE_CASES)
    ]
    return fixture


def test_team_round_buy_type_by_route_follows_the_c3_definition(monkeypatch):
    rows = _run_model("fact_team_round", _route_fixture(), monkeypatch)
    got = _by(rows, "round_num", "team_id")
    for n, (_columns, value, buy) in enumerate(ROUTE_CASES):
        row = got[(n + 1, SIDE_T)]
        assert row["start_equipment_value"] == value, n
        assert row["own_buy_type"] == buy, n


def test_team_round_columns_are_identical_to_the_pre_refactor_case(monkeypatch):
    rows, legacy = _run_model(
        "fact_team_round", _route_fixture(), monkeypatch, probe_sql=LEGACY_TEAM_ROUND_SQL
    )
    assert len(legacy) == len(rows) == len(ROUTE_CASES)
    got = _by(rows, "round_num", "team_id")
    for round_num, team_id, start_value, buy in legacy:
        row = got[(round_num, team_id)]
        assert (row["start_equipment_value"], row["own_buy_type"]) == (start_value, buy)


def test_team_round_output_has_no_new_columns():
    declared = [name for name, _ in DECLARED["fact_team_round"]]
    assert "opponent_own_buy_type" not in declared
    assert declared.count("own_buy_type") == 1


# --------------------------------------------------------------------------
# (g) constants match policies; declarations (contract, DQ, catalog, lint)
# --------------------------------------------------------------------------


def test_buy_type_constants_match_catalog_policies():
    from gold_pipeline import buy_type

    assert buy_type.BUY_TYPE_ECO_MAX_EQUIPMENT_VALUE == ECO_MAX
    assert buy_type.BUY_TYPE_FORCE_MAX_EQUIPMENT_VALUE == FORCE_MAX
    assert list(buy_type.OWN_BUY_TYPE_VALUES) == AXIS_B_VALUES
    # The economy axis shares the same thresholds.
    module = _load_model_module("fact_economy_round")
    assert module.BUY_TYPE_ECO_MAX_EQUIPMENT_VALUE == ECO_MAX
    assert module.BUY_TYPE_FORCE_MAX_EQUIPMENT_VALUE == FORCE_MAX


def test_team_round_model_has_no_private_copy_of_the_thresholds():
    source = (MODELS_DIR / "fact_team_round.py").read_text(encoding="utf-8")
    assert "10_000" not in source and "20_000" not in source
    assert "gold_pipeline.buy_type" in source


# model -> new axis-B columns; economy handled separately (axis A).
AXIS_B_COLUMNS = {
    "fact_player_round": ["own_buy_type", "opponent_own_buy_type"],
    "fact_clutch": ["clutch_team_own_buy_type"],
    "fact_opening_duel": ["opening_killer_own_buy_type", "opening_victim_own_buy_type"],
    "fact_trade": ["trade_killer_own_buy_type", "original_killer_own_buy_type"],
    "fact_weapon_usage": ["own_buy_type"],
}


@pytest.mark.parametrize("model", sorted(AXIS_B_COLUMNS))
def test_schema_contract_and_accepted_values_declare_the_axis_b_columns(model):
    contract = dict(DECLARED[model])
    columns = {c["name"]: c for c in _model_node(model)["columns"]}
    for name in AXIS_B_COLUMNS[model]:
        assert contract[name] == "VARCHAR"
        tests = columns[name]["tests"]
        accepted = [t for t in tests if "accepted_values_windowed" in t]
        assert accepted[0]["accepted_values_windowed"]["arguments"]["values"] == AXIS_B_VALUES


def test_schema_contract_and_accepted_values_declare_the_economy_columns():
    contract = dict(DECLARED["fact_economy_round"])
    assert contract["opponent_buy_type"] == "VARCHAR"
    assert contract["round_won"] == "INTEGER"
    columns = {c["name"]: c for c in _model_node("fact_economy_round")["columns"]}
    accepted = columns["opponent_buy_type"]["tests"][0]["accepted_values_windowed"]
    assert accepted["arguments"]["values"] == ["eco", "force", "full"]  # no 'unknown' on axis A


def _dq_predicates(model: str, description_marker: str) -> list[str]:
    return [
        t["no_rows_where_windowed"]["arguments"]["predicate"]
        for t in _model_node(model)["tests"]
        if "no_rows_where_windowed" in t
        and description_marker in t["no_rows_where_windowed"]["description"]
    ]


@pytest.mark.parametrize("model", sorted(AXIS_B_COLUMNS))
def test_never_null_dq_predicate_holds_on_output_and_trips_on_a_null(model, monkeypatch):
    import pyarrow as pa

    predicates = _dq_predicates(model, "own_buy_type (equipment-state axis B) is never NULL")
    assert len(predicates) == 1
    if model == "fact_clutch":
        rows = _run_model(model, _clutch_fixture({SIDE_T: ECO_VALUE}), monkeypatch)
    else:
        rows = _run_model(
            model, _fixture({1: {SIDE_CT: FULL_VALUE}, 2: TWO_TEAM_ROUNDS[1]}), monkeypatch
        )
    assert rows
    con = duckdb.connect(":memory:")
    try:
        con.register("out", pa.Table.from_pylist(rows))
        assert con.sql(f"SELECT count(*) FROM out WHERE {predicates[0]}").fetchone()[0] == 0
        column = AXIS_B_COLUMNS[model][0]
        con.sql(f"CREATE TABLE bad AS SELECT * REPLACE (CAST(NULL AS VARCHAR) AS {column}) FROM out")
        assert con.sql(f"SELECT count(*) FROM bad WHERE {predicates[0]}").fetchone()[0] > 0
    finally:
        con.close()


def _catalog(target: str) -> dict:
    path = GOLD_ROOT / "catalog" / f"{target}.yaml"
    return yaml.safe_load(path.read_text(encoding="utf-8"))


# model -> {catalog dimension name: column}
CATALOG_AXIS_B_DIMENSIONS = {
    "fact_player_round": {
        "own_buy_type": "own_buy_type",
        "opponent_own_buy_type": "opponent_own_buy_type",
    },
    "fact_clutch": {"clutch_team_own_buy_type": "clutch_team_own_buy_type"},
    "fact_opening_duel": {
        "killer_own_buy_type": "opening_killer_own_buy_type",
        "victim_own_buy_type": "opening_victim_own_buy_type",
    },
    "fact_trade": {
        "trade_killer_own_buy_type": "trade_killer_own_buy_type",
        "original_killer_own_buy_type": "original_killer_own_buy_type",
    },
    "fact_weapon_usage": {"own_buy_type": "own_buy_type"},
}


@pytest.mark.parametrize("model", sorted(CATALOG_AXIS_B_DIMENSIONS))
def test_catalog_declares_axis_b_dimensions_with_provenance(model):
    dims = {d["name"]: d for d in _catalog(model)["dimensions"]}
    for name, column in CATALOG_AXIS_B_DIMENSIONS[model].items():
        dim = dims[name]
        assert dim["column"] == column
        assert dim["type"] == "categorical"
        assert dim["filter_key_allowed"] is True
        assert dim["provenance"] == "own_buy_type_equipment_state"
        assert dim["values"] == AXIS_B_VALUES


def test_catalog_declares_economy_opponent_dimension_and_won_measure():
    catalog = _catalog("fact_economy_round")
    dims = {d["name"]: d for d in catalog["dimensions"]}
    dim = dims["opponent_buy_type_economy"]
    assert dim["column"] == "opponent_buy_type"
    assert dim["filter_key_allowed"] is True
    assert dim["provenance"] == "buy_type_equipment_value_case"
    assert dim["values"] == ["eco", "force", "full"]
    measure = {m["name"]: m for m in catalog["measures"]}["round_won_rounds"]
    assert (measure["column"], measure["agg"], measure["additivity"]) == ("round_won", "sum", "additive")
    assert [d["ref"] for d in measure["deviations"]] == ["DD22"]


def test_lint_requires_provenance_on_every_catalog_buy_type_column():
    sys.path.insert(0, str(GOLD_ROOT / "catalog"))
    try:
        import lint
    finally:
        sys.path.remove(str(GOLD_ROOT / "catalog"))
    buy_columns = set()
    for path in (GOLD_ROOT / "catalog").glob("fact_*.yaml"):
        for dim in yaml.safe_load(path.read_text(encoding="utf-8")).get("dimensions", []):
            column = dim.get("column", "")
            if column.endswith("buy_type") and column != "pistol_buy_type":
                buy_columns.add(column)
    assert buy_columns, "catalog declares no buy-type dimension"
    assert buy_columns <= lint.C3_DUAL_SOURCE_COLUMNS


def test_policies_provenance_lists_the_new_carriers():
    provenance = POLICIES["provenance"]
    own = provenance["own_buy_type_equipment_state"]["description"]
    for column in (
        "fact_player_round.own_buy_type",
        "opponent_own_buy_type",
        "clutch_team_own_buy_type",
        "opening_killer_own_buy_type",
        "opening_victim_own_buy_type",
        "trade_killer_own_buy_type",
        "original_killer_own_buy_type",
        "fact_weapon_usage.own_buy_type",
    ):
        assert column in own, column
    assert "opponent_buy_type" in provenance["buy_type_equipment_value_case"]["description"]
