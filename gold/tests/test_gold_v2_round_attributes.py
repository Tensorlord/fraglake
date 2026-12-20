"""round_won / is_pistol_round / half_number on the round facts.

Runs the REAL fact_player_round / fact_team_round ``model(dbt, con)`` entry
points against a scratch in-memory DuckDB whose ``dbt.ref`` relations are
small fixture tables (columns taken from the dbt schema ymls, so a column the
model reads but the contract does not declare fails loudly). ``write_gold_delta``
and the OVH credential lookup are stubbed: nothing is written anywhere.

Expected outcomes are written down independently of the model code, from the
spec and the legacy Evidence view arithmetic
(dashboards/sql/evidence_views_duckdb/v_player_round_combat.sql):

  * is_pistol_round = 1 for round_num in (1, 13), else 0
  * half_number     = 1 for 1..12, 2 for 13..24, 3 (overtime) for > 24;
                      NO extended OT numbering; NULL for round_num < 1
  * fact_player_round.round_won = 1 / 0 by winner_team_id vs the player's team,
    NULL when winner_team_id is NULL (DD22, never 0)
  * fact_team_round.round_won keeps its ELSE-0 semantics (documented divergence)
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

MATCH_ID = 1
MAP_PARTITION = 1
TEAM_A = 10
TEAM_B = 20
PLAYER_A = 100
PLAYER_B = 200

# round_num -> (is_pistol_round, half_number), per the spec / legacy view.
EXPECTED_ROUND_ATTRIBUTES = {
    1: (1, 1),
    2: (0, 1),
    12: (0, 1),
    13: (1, 2),
    14: (0, 2),
    24: (0, 2),
    25: (0, 3),
    30: (0, 3),
    31: (0, 3),
}


# --------------------------------------------------------------------------
# Harness
# --------------------------------------------------------------------------


def _declared_columns() -> dict[str, list[tuple[str, str]]]:
    """model name -> [(column, duckdb type)] from every gold_v2 schema yml.

    Contracted models list ``columns[].data_type``; the python facts declare
    theirs in the ``schema_contract`` test arguments.
    """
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


def _load_model_module(name: str):
    path = MODELS_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_round_attributes_{name}", path)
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


def _run_model(model_name: str, rows: dict[str, list[dict]], monkeypatch):
    module = _load_model_module(model_name)
    monkeypatch.setenv("DBT_WINDOW_START_DATE", "2026-03-01")
    monkeypatch.setenv("DBT_WINDOW_END_DATE", "2026-03-31")
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kwargs: None)
    con = duckdb.connect(":memory:")
    try:
        _make_tables(con, rows)
        table = module.model(_StubDbt(con), con)
        return table.to_pylist()
    finally:
        con.close()


def _round_rows(rounds: dict[int, int | None]) -> dict[str, list[dict]]:
    """Valid fixture: one match/map, for each round_num a kill A->B.

    ``rounds`` maps round_num -> winner_team_id (None = unknown winner).
    """
    date = "2026-03-10"
    base, capture, roster, kills, team_state = [], [], [], [], []
    for round_num, winner in rounds.items():
        key = {"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "round_num": round_num}
        base.append(
            {**key, "match_date": date, "winner_team_id": winner, "ct_score": 0, "t_score": 0,
             "team1_hltv_id": 1, "team2_hltv_id": 2}
        )
        capture.append(
            {**key, "match_date": date, "event_state_capture_status": "unavailable",
             "has_player_event_states": False, "has_team_event_states": False}
        )
        for steam in (PLAYER_A, PLAYER_B):
            roster.append({**key, "match_date": date, "player_steam_id": steam})
        kills.append(
            {**key, "match_date": date, "killer_steam_id": PLAYER_A, "victim_steam_id": PLAYER_B,
             "killer_team_id": TEAM_A, "victim_team_id": TEAM_B,
             "killer_team": "CT", "victim_team": "T", "killer_name": "a", "victim_name": "b"}
        )
        for team_id, side in ((TEAM_A, "CT"), (TEAM_B, "T")):
            team_state.append(
                {**key, "match_date": date, "team_id": team_id, "team": side}
            )
    return {
        "int_round_base": base,
        "int_round_capture_status": capture,
        "int_players_in_round": roster,
        "int_kills_clean": kills,
        "int_team_round_state": team_state,
    }


def _by_round_player(rows: list[dict]) -> dict[tuple[int, int], dict]:
    return {(r["round_num"], r["player_steam_id"]): r for r in rows}


def _by_round_team(rows: list[dict]) -> dict[tuple[int, int], dict]:
    return {(r["round_num"], r["team_id"]): r for r in rows}


# --------------------------------------------------------------------------
# fact_player_round
# --------------------------------------------------------------------------


def test_player_round_pistol_and_half_follow_legacy_arithmetic(monkeypatch):
    rows = _run_model(
        "fact_player_round",
        _round_rows({n: TEAM_A for n in EXPECTED_ROUND_ATTRIBUTES}),
        monkeypatch,
    )
    got = _by_round_player(rows)
    assert len(got) == 2 * len(EXPECTED_ROUND_ATTRIBUTES)
    for (round_num, _steam), row in got.items():
        pistol, half = EXPECTED_ROUND_ATTRIBUTES[round_num]
        assert (row["is_pistol_round"], row["half_number"]) == (pistol, half), round_num


def test_player_round_won_is_one_zero_or_null_by_winner(monkeypatch):
    # Round 1: A's team wins; round 2: B's team wins; round 3: winner unknown.
    rows = _run_model(
        "fact_player_round",
        _round_rows({1: TEAM_A, 2: TEAM_B, 3: None}),
        monkeypatch,
    )
    got = _by_round_player(rows)
    assert got[(1, PLAYER_A)]["round_won"] == 1
    assert got[(1, PLAYER_B)]["round_won"] == 0
    assert got[(2, PLAYER_A)]["round_won"] == 0
    assert got[(2, PLAYER_B)]["round_won"] == 1
    # DD22 decision (d): unknown winner is NULL for BOTH players, never 0.
    assert got[(3, PLAYER_A)]["round_won"] is None
    assert got[(3, PLAYER_B)]["round_won"] is None


def test_player_round_won_denominator_excludes_unknown_outcome_rounds(monkeypatch):
    rows = _run_model(
        "fact_player_round",
        _round_rows({1: TEAM_A, 2: TEAM_B, 3: None}),
        monkeypatch,
    )
    a_rows = [r for r in rows if r["player_steam_id"] == PLAYER_A]
    known = [r for r in a_rows if r["round_won"] is not None]
    assert len(a_rows) == 3 and len(known) == 2
    assert sum(r["round_won"] for r in known) / len(known) == 0.5


# --------------------------------------------------------------------------
# fact_team_round
# --------------------------------------------------------------------------


def test_team_round_pistol_and_half_follow_legacy_arithmetic(monkeypatch):
    rows = _run_model(
        "fact_team_round",
        _round_rows({n: TEAM_A for n in EXPECTED_ROUND_ATTRIBUTES}),
        monkeypatch,
    )
    got = _by_round_team(rows)
    assert len(got) == 2 * len(EXPECTED_ROUND_ATTRIBUTES)
    for (round_num, _team), row in got.items():
        pistol, half = EXPECTED_ROUND_ATTRIBUTES[round_num]
        assert (row["is_pistol_round"], row["half_number"]) == (pistol, half), round_num


def test_team_round_won_semantics_unchanged_else_zero(monkeypatch):
    rows = _run_model("fact_team_round", _round_rows({1: TEAM_A, 3: None}), monkeypatch)
    got = _by_round_team(rows)
    assert got[(1, TEAM_A)]["round_won"] == 1
    assert got[(1, TEAM_B)]["round_won"] == 0
    # Documented DD22 divergence: team side keeps ELSE-0 for an unknown winner.
    assert got[(3, TEAM_A)]["round_won"] == 0
    assert got[(3, TEAM_B)]["round_won"] == 0


def test_team_and_player_facts_agree_on_pistol_and_half(monkeypatch):
    fixture = _round_rows({n: TEAM_A for n in EXPECTED_ROUND_ATTRIBUTES})
    player = _run_model("fact_player_round", fixture, monkeypatch)
    team = _run_model("fact_team_round", fixture, monkeypatch)
    player_attrs = {r["round_num"]: (r["is_pistol_round"], r["half_number"]) for r in player}
    team_attrs = {r["round_num"]: (r["is_pistol_round"], r["half_number"]) for r in team}
    assert player_attrs == team_attrs == EXPECTED_ROUND_ATTRIBUTES


# --------------------------------------------------------------------------
# Declarations: dbt schema contract + catalog manifests
# --------------------------------------------------------------------------


def _contract_columns(model: str) -> dict[str, str]:
    return dict(DECLARED[model])


def test_schema_contracts_declare_new_columns():
    player = _contract_columns("fact_player_round")
    team = _contract_columns("fact_team_round")
    assert player["round_won"] == "INTEGER"
    assert player["is_pistol_round"] == "INTEGER"
    assert player["half_number"] == "INTEGER"
    assert team["is_pistol_round"] == "INTEGER"
    assert team["half_number"] == "INTEGER"
    # Existing team-side column untouched.
    assert team["round_won"] == "INTEGER"


def _catalog(target: str) -> dict:
    path = GOLD_ROOT / "catalog" / f"{target}.yaml"
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("target", ["fact_player_round", "fact_team_round"])
def test_catalog_declares_pistol_and_half_dimensions(target):
    dims = {d["name"]: d for d in _catalog(target)["dimensions"]}
    assert dims["is_pistol_round"]["column"] == "is_pistol_round"
    assert dims["is_pistol_round"]["type"] == "categorical"
    assert dims["is_pistol_round"]["values"] == [0, 1]
    assert dims["half_number"]["column"] == "half_number"
    assert dims["half_number"]["type"] == "categorical"
    assert dims["half_number"]["values"] == [1, 2, 3]


def test_catalog_player_round_won_measure_and_deviation():
    measures = {m["name"]: m for m in _catalog("fact_player_round")["measures"]}
    measure = measures["round_won_rounds"]
    assert (measure["column"], measure["agg"], measure["additivity"]) == (
        "round_won", "sum", "additive",
    )
    assert [d["ref"] for d in measure["deviations"]] == ["DD22"]


def test_team_round_won_measure_still_defined_and_not_re_added():
    measures = {m["name"] for m in _catalog("fact_team_round")["measures"]}
    assert "rounds_won" in measures
    assert "round_won_rounds" not in measures


def test_round_constants_match_catalog_policies():
    from gold_pipeline import round_attributes

    policies = yaml.safe_load(
        (GOLD_ROOT / "catalog" / "policies.yaml").read_text(encoding="utf-8")
    )
    constants = policies["constants"] if "constants" in policies else policies
    assert list(round_attributes.PISTOL_ROUND_NUMS) == constants["pistol_round_nums"]["value"]
    assert (
        round_attributes.REGULATION_HALF_LENGTH_ROUNDS
        == constants["regulation_half_length_rounds"]["value"]
    )


@pytest.mark.parametrize("model", ["fact_player_round", "fact_team_round"])
def test_wp11_dq_predicates_hold_on_model_output(model, monkeypatch):
    """The dbt no_rows_where_windowed WP1.1 predicates parse and match no row of real output."""
    import pyarrow as pa

    doc = yaml.safe_load(
        (MODELS_DIR / f"schema_{model}.yml").read_text(encoding="utf-8")
    )
    node = next(m for m in doc["models"] if m["name"] == model)
    predicates = [
        t["no_rows_where_windowed"]["arguments"]["predicate"]
        for t in node["tests"]
        if "no_rows_where_windowed" in t
        and t["no_rows_where_windowed"]["description"].startswith("WP1.1")
    ]
    assert len(predicates) >= 2
    rows = _run_model(
        model, _round_rows({**{n: TEAM_A for n in EXPECTED_ROUND_ATTRIBUTES}, 40: None}),
        monkeypatch,
    )
    con = duckdb.connect(":memory:")
    try:
        con.register("out", pa.Table.from_pylist(rows))
        for predicate in predicates:
            assert con.sql(f"SELECT count(*) FROM out WHERE {predicate}").fetchone()[0] == 0
        # Non-vacuous: a corrupted copy trips the half_number predicate.
        con.sql("CREATE TABLE bad AS SELECT * REPLACE (2 AS half_number) FROM out")
        tripped = [
            con.sql(f"SELECT count(*) FROM bad WHERE {p}").fetchone()[0] for p in predicates
        ]
        assert any(tripped)
    finally:
        con.close()
