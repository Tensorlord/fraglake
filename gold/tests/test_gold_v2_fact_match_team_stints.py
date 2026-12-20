"""Side-stint construction in fact_match_team is deterministic.

Runs the REAL fact_match_team ``model(dbt, con)`` entry point against a scratch
in-memory DuckDB whose ``dbt.ref`` relations are small tables (columns taken from
the dbt schema ymls, as in test_gold_v2_round_attributes.py). ``write_gold_delta``
and the OVH credential lookup are stubbed: nothing is written anywhere.

Defect being pinned: the stint window functions (LAG of team_side, running SUM of
the side-change flag) partition by (match_id, map_partition, team_identity_key)
and used to order by round_num alone. When both team rows of one round carry the
same team_identity_key (at the time: both unresolved -> the literal key 'hltv:',
or both resolving to one HLTV id) the order inside the round was arbitrary, so
side_stint_number, and with it the row count of the fact, depended on the
physical row order / thread scheduling of the input. The windows must be total
orders: (round_num, team_id), unique per fact_team_round's grain.

fact_team_round no longer emits the literal 'hltv:' (one key per
team per map, see test_gold_v2_team_identity_key.py). The windows still must be
total orders, so this test keeps feeding a shared key as arbitrary tie-prone
input (UNRESOLVED_KEY is just such a key), independent of how keys are built.

Expected outcomes below are derived by hand from the stint definition (a stint is
a maximal run of consecutive rows of one identity key with the same team_side,
rows taken in (round_num, team_id) order), not from the model's output.
"""

from __future__ import annotations

import importlib.util
import random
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
UNRESOLVED_KEY = "hltv:"  # an arbitrary key shared by both teams of a round (tie-prone input)
THREAD_COUNTS = (1, 4)
SHUFFLE_SEEDS = range(25)


# --------------------------------------------------------------------------
# Harness
# --------------------------------------------------------------------------


def _declared_columns() -> dict[str, list[tuple[str, str]]]:
    """model name -> [(column, duckdb type)] from every gold_v2 schema yml."""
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


def _load_model_module():
    path = MODELS_DIR / "fact_match_team.py"
    spec = importlib.util.spec_from_file_location("_team_stints_fact_match_team", path)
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
    for model in (
        "fact_team_round",
        "dim_team_identity",
        "fact_opening_duel",
        "int_match_team_bomb_plant_events_scoped",
        "platform_pg_team_rank_asof",
    ):
        ddl = ", ".join(f'"{n}" {t}' for n, t in DECLARED[model])
        con.execute(f'CREATE TABLE "{model}" ({ddl})')
        for row in rows.get(model, []):
            unknown = set(row) - {n for n, _ in DECLARED[model]}
            assert not unknown, f"{model}: undeclared fixture columns {unknown}"
            names = ", ".join(f'"{k}"' for k in row)
            marks = ", ".join("?" for _ in row)
            con.execute(
                f'INSERT INTO "{model}" ({names}) VALUES ({marks})', list(row.values())
            )


def _run_stints(
    rows: dict[str, list[dict]], monkeypatch, threads: int = 1
) -> list[dict]:
    module = _load_model_module()
    monkeypatch.setenv("DBT_WINDOW_START_DATE", "2026-03-01")
    monkeypatch.setenv("DBT_WINDOW_END_DATE", "2026-03-31")
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kwargs: None)
    con = duckdb.connect(":memory:")
    try:
        con.execute(f"SET threads TO {threads}")
        _make_tables(con, rows)
        return module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()


def _stint_summary(rows: list[dict]) -> list[tuple]:
    """Order-independent view of the output: one tuple per stint row."""
    return sorted(
        (
            r["team_identity_key"],
            r["team_side"],
            r["side_stint_number"],
            r["start_round_num"],
            r["end_round_num"],
            r["rounds_played"],
            r["kills"],
        )
        for r in rows
    )


# --------------------------------------------------------------------------
# Builders
# --------------------------------------------------------------------------


def _team_round_row(round_num: int, team_id: int, side: str, key: str, kills: int) -> dict:
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "team_id": team_id,
        "match_date": "2026-03-10",
        "team_side": side,
        "team_identity_key": key,
        "kills": kills,
        "deaths": 0,
        "trade_kills": 0,
        "traded_deaths": 0,
        "damage_dealt": 0,
        "team_damage": 0,
        "plants": 0,
        "defuse_attempts": 0,
        "successful_defuses": 0,
        "multikill_players": 0,
        "round_won": 0,
        "opening_kill_for_team": 0,
        "own_buy_type": "unknown",
    }


def _identity_row(key: str) -> dict:
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "team_identity_key": key,
        "match_date": "2026-03-10",
    }


def _side_of(team_id: int, round_num: int) -> str:
    """Team A starts CT, team B starts T; sides swap after round 12 (half-time)."""
    first_half_ct = team_id == TEAM_A
    in_first_half = round_num <= 12
    return "CT" if first_half_ct == in_first_half else "T"


def _shared_key_input(rounds: range) -> list[dict]:
    """Both teams of every round carry the same (unresolved) identity key."""
    return [
        _team_round_row(r, t, _side_of(t, r), UNRESOLVED_KEY, kills=t // 10)
        for r in rounds
        for t in (TEAM_A, TEAM_B)
    ]


def _distinct_key_input(rounds: range) -> list[dict]:
    keys = {TEAM_A: "hltv:1", TEAM_B: "hltv:2"}
    return [
        _team_round_row(r, t, _side_of(t, r), keys[t], kills=t // 10)
        for r in rounds
        for t in (TEAM_A, TEAM_B)
    ]


# --------------------------------------------------------------------------
# Determinism with a shared identity key (the defect)
# --------------------------------------------------------------------------

# Rounds 11..14 straddle the half-time swap. Rows of key 'hltv:' in the
# (round_num, team_id) order, with team A (10) before team B (20):
#   idx side   team round
#    1  CT      A    11
#    2  T       B    11
#    3  CT      A    12
#    4  T       B    12
#    5  T       A    13      (same side as idx 4 -> no new stint)
#    6  CT      B    13
#    7  T       A    14
#    8  CT      B    14
# side_change_flag = 1,1,1,1,0,1,1,1 -> running stint number 1,2,3,4,4,5,6,7.
# Stints (side, number): CT1{r11} T2{r11} CT3{r12} T4{r12,r13} CT5{r13} T6{r14} CT7{r14}.
# kills per round row: A = 1, B = 2.
EXPECTED_SHARED_KEY_STINTS = sorted(
    [
        (UNRESOLVED_KEY, "CT", 1, 11, 11, 1, 1),
        (UNRESOLVED_KEY, "T", 2, 11, 11, 1, 2),
        (UNRESOLVED_KEY, "CT", 3, 12, 12, 1, 1),
        (UNRESOLVED_KEY, "T", 4, 12, 13, 2, 3),
        (UNRESOLVED_KEY, "CT", 5, 13, 13, 1, 2),
        (UNRESOLVED_KEY, "T", 6, 14, 14, 1, 1),
        (UNRESOLVED_KEY, "CT", 7, 14, 14, 1, 2),
    ]
)


def _permutations(rows: list[dict]) -> list[tuple[str, list[dict]]]:
    orders = [("as_built", list(rows)), ("reversed", list(reversed(rows)))]
    for seed in SHUFFLE_SEEDS:
        shuffled = list(rows)
        random.Random(seed).shuffle(shuffled)
        orders.append((f"shuffle_{seed}", shuffled))
    return orders


def test_shared_identity_key_stints_do_not_depend_on_input_row_order(monkeypatch):
    base = _shared_key_input(range(11, 15))
    dim = [_identity_row(UNRESOLVED_KEY)]
    results: dict[tuple[str, int], list[tuple]] = {}
    for threads in THREAD_COUNTS:
        for label, ordered in _permutations(base):
            rows = _run_stints(
                {"fact_team_round": ordered, "dim_team_identity": dim},
                monkeypatch,
                threads=threads,
            )
            results[(label, threads)] = _stint_summary(rows)

    distinct = {tuple(v) for v in results.values()}
    assert len(distinct) == 1, (
        f"{len(distinct)} different stint outputs across {len(results)} "
        f"(row order x threads) runs; row counts "
        f"{sorted({len(v) for v in results.values()})}"
    )
    assert next(iter(results.values())) == EXPECTED_SHARED_KEY_STINTS


# --------------------------------------------------------------------------
# No ties: the ordering change must not move any stint
# --------------------------------------------------------------------------


@pytest.mark.parametrize("threads", THREAD_COUNTS)
def test_distinct_identity_keys_keep_half_time_stints(monkeypatch, threads):
    """Ordinary map: each key has one row per round, so the tiebreaker is inert.

    Team A (hltv:1): CT rounds 1-12, T rounds 13-24; team B (hltv:2) the mirror.
    """
    dim = [_identity_row("hltv:1"), _identity_row("hltv:2")]
    expected = sorted(
        [
            ("hltv:1", "CT", 1, 1, 12, 12, 12),
            ("hltv:1", "T", 2, 13, 24, 12, 12),
            ("hltv:2", "T", 1, 1, 12, 12, 24),
            ("hltv:2", "CT", 2, 13, 24, 12, 24),
        ]
    )
    for label, ordered in _permutations(_distinct_key_input(range(1, 25)))[:6]:
        rows = _run_stints(
            {"fact_team_round": ordered, "dim_team_identity": dim},
            monkeypatch,
            threads=threads,
        )
        assert _stint_summary(rows) == expected, label
