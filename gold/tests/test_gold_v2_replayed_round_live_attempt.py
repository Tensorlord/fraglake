"""A replayed round reads the live attempt in the player boundary states and
the economy team vote; freeze_spend is tested through the models.

Epic review findings gold-models B1 and B2, gold-rest B2. Silver keeps the
aborted attempt of a replayed round under the same ``round_num`` with ``is_aborted_instance``
true, and that attempt comes first by tick. The live-row rule (``int_team_round_state``):
picks read live rows (neither ``is_aborted_instance`` nor ``is_post_round``; NULL counts as
live) and fall back to non-live rows only for a key that has no live row.

  * B1: ``int_player_round_state`` took the lowest-tick boundary row of any instance, so
    ``end_*`` and the freeze boundaries came from the voided attempt (rows ending before they
    start, negative ``freeze_spend``).
  * B2: ``fact_economy_round`` counted the ticks of the aborted attempt in the team identity
    vote, so a replayed swap round could carry the opponent's HLTV id.
  * gold-rest B2: ``freeze_spend`` of both marts is run on built rows, not on a formula written
    in the test. Expected values come from the user decision of T23: start 4000 and end 3200
    give 800; a missing end event or a missing money value gives NULL.

The REAL ``int_player_round_state.sql`` is rendered with jinja2 (the real
``gold_scope_predicate`` macro, ``source`` mapped to ``silver_<table>``, ``ref`` to the table of
the same name) and the REAL ``fact_economy_round`` / ``fact_player_round`` ``model(dbt, con)``
entry points run on a scratch in-memory DuckDB; nothing is written anywhere. Ticks follow
2396390/2 round 13 (real silver: aborted freeze_time_end 105,375 and round_end 110,155, live
start 110,699; live CT = Arcade 12363, T = Time Waves 13543).
"""

from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path

import duckdb
import pytest
import yaml
from jinja2 import Environment
from window_macros import install_window, macro_source

GOLD_ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

MATCH_ID = 1
MAP_PARTITION = 1
MATCH_DATE = "2026-03-10"
WINDOW = {"window_start_date": "2026-03-01", "window_end_date": "2026-03-31"}
CT, T = 3, 2
ARCADE, WAVES = (12363, "Arcade"), (13543, "Time Waves")
PLAYER = 7001


def _create(con, table: str, columns: dict[str, str], rows: list[dict]) -> None:
    ddl = ", ".join(f'"{name}" {typ}' for name, typ in columns.items())
    con.execute(f'CREATE TABLE "{table}" ({ddl})')
    _insert(con, table, set(columns), rows)


def _insert(con, table: str, known: set[str], rows: list[dict]) -> None:
    for row in rows:
        unknown = set(row) - known
        assert not unknown, f"{table}: undeclared fixture columns {unknown}"
        names = ", ".join(f'"{k}"' for k in row)
        marks = ", ".join("?" for _ in row)
        con.execute(f'INSERT INTO "{table}" ({names}) VALUES ({marks})', list(row.values()))


def _declared_columns() -> dict[str, dict[str, str]]:
    declared: dict[str, dict[str, str]] = {}
    for path in sorted(MODELS_DIR.glob("schema_*.yml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        for model in doc.get("models", []):
            cols = {c["name"]: c["data_type"] for c in model.get("columns", []) if "data_type" in c}
            for test in model.get("tests", []) or []:
                if isinstance(test, dict) and "schema_contract" in test:
                    cols = {
                        c["name"]: c["data_type"] for c in test["schema_contract"]["arguments"]["columns"]
                    }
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


def _columns_read(model: str, alias: str) -> set[str]:
    body = (MODELS_DIR / f"{model}.sql").read_text(encoding="utf-8")
    body = re.sub(r"\{#.*?#\}", "", body, flags=re.DOTALL)
    return set(re.findall(rf"\b{alias}\.(\w+)", body))


def _load_model(name: str, monkeypatch):
    spec = importlib.util.spec_from_file_location(f"_replayed_round_live_attempt_{name}", MODELS_DIR / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("DBT_WINDOW_START_DATE", WINDOW["window_start_date"])
    monkeypatch.setenv("DBT_WINDOW_END_DATE", WINDOW["window_end_date"])
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kw: None)
    monkeypatch.setattr(module, "gold_v2_delta_path", lambda table: f"scratch://{table}")
    return module


def _declared_tables(con) -> None:
    for model, cols in DECLARED.items():
        ddl = ", ".join(f'"{n}" {t}' for n, t in cols.items())
        con.execute(f'CREATE TABLE "{model}" ({ddl})')


# --------------------------------------------------------------------------
# B1: int_player_round_state boundary picks
# --------------------------------------------------------------------------

PES_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "steam_id_64": "BIGINT",
    "event_type": "VARCHAR",
    "event_subtype": "VARCHAR",
    "event_id": "BIGINT",
    "tick": "BIGINT",
    "money": "INTEGER",
    "equipment_value": "INTEGER",
    "is_alive": "BOOLEAN",
    "is_aborted_instance": "BOOLEAN",
    "is_post_round": "BOOLEAN",
}
SCOPE_TYPES = {"match_id": "BIGINT", "map_partition": "BIGINT", "round_num": "INTEGER", "match_date": "DATE"}
CAPTURE_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "has_player_event_states": "BOOLEAN",
}


def _state(event_id, event_type, round_num, tick, money, *, steam=PLAYER, equipment=0, alive=True, aborted=False, post_round=False):
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
        "steam_id_64": steam,
        "event_type": event_type,
        "event_subtype": None,
        "event_id": event_id,
        "tick": tick,
        "money": money,
        "equipment_value": equipment,
        "is_alive": alive,
        "is_aborted_instance": aborted,
        "is_post_round": post_round,
    }


def _player_round_state(states: list[dict]) -> dict[tuple[int, int], dict]:
    """Run the REAL int_player_round_state SQL; result keyed by (round_num, player)."""
    rounds = sorted({s["round_num"] for s in states})
    con = duckdb.connect(":memory:")
    try:
        _create(con, "silver_player_event_states", PES_TYPES, states)
        _create(
            con,
            "int_run_scope",
            SCOPE_TYPES,
            [
                {"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "round_num": n, "match_date": MATCH_DATE}
                for n in rounds
            ],
        )
        _create(
            con,
            "int_round_capture_status",
            CAPTURE_TYPES,
            [
                {
                    "match_id": MATCH_ID,
                    "map_partition": MAP_PARTITION,
                    "round_num": n,
                    "has_player_event_states": True,
                }
                for n in rounds
            ],
        )
        cur = con.execute(_render("int_player_round_state"))
        cols = [d[0] for d in cur.description]
        out = [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        con.close()
    keyed = {(r["round_num"], r["player_steam_id"]): r for r in out}
    assert len(keyed) == len(out), "int_player_round_state must stay unique on its grain"
    return keyed


def _replayed_round_13_states(*, steam=PLAYER) -> list[dict]:
    """Round 13 of 2396390/2 for one player: an aborted attempt, then the replay.

    Aborted: freeze_time_start 104,000 (money 1,000), freeze_time_end 105,375 (money 6,000),
    round_end 110,155 (money 6,000, dead). Live replay: freeze_time_start 110,699 (money
    5,000), round_start 110,699, freeze_time_end 112,075 (money 1,800), round_end 120,000
    (money 2,000, equipment 4,000, alive).
    """
    return [
        _state(1, "freeze_time_start", 13, 104_000, 1_000, steam=steam, aborted=True),
        _state(2, "freeze_time_end", 13, 105_375, 6_000, steam=steam, aborted=True),
        _state(3, "round_end", 13, 110_155, 6_000, steam=steam, alive=False, aborted=True),
        _state(4, "freeze_time_start", 13, 110_699, 5_000, steam=steam),
        _state(5, "round_start", 13, 110_699, 5_000, steam=steam, equipment=200),
        _state(6, "freeze_time_end", 13, 112_075, 1_800, steam=steam),
        _state(7, "round_end", 13, 120_000, 2_000, steam=steam, equipment=4_000, alive=True),
    ]


def test_fixture_declares_every_column_the_player_state_model_reads() -> None:
    assert _columns_read("int_player_round_state", "pes") <= set(PES_TYPES)
    assert set(DECLARED["int_player_round_state"]) >= {"freeze_start_money", "freeze_end_money", "end_state_tick"}


def test_replayed_round_player_boundaries_come_from_the_live_attempt() -> None:
    row = _player_round_state(_replayed_round_13_states())[(13, PLAYER)]

    assert row["start_state_tick"] == 110_699
    assert row["end_state_tick"] == 120_000
    assert row["end_state_tick"] > row["start_state_tick"]
    assert (row["end_money"], row["end_equipment_value"], row["is_alive_end"]) == (2_000, 4_000, True)
    assert (row["freeze_start_tick"], row["freeze_start_money"]) == (110_699, 5_000)
    assert (row["freeze_end_tick"], row["freeze_end_money"]) == (112_075, 1_800)
    assert row["freeze_start_event_id"] == "4"
    assert row["freeze_end_event_id"] == "6"


def test_aborted_attempt_listed_after_the_live_one_still_loses() -> None:
    """On a split demo the aborted attempt can carry higher ticks than the live one."""
    states = [
        {**s, "tick": s["tick"] + 500_000} if s["is_aborted_instance"] else s
        for s in _replayed_round_13_states()
    ]
    row = _player_round_state(states)[(13, PLAYER)]

    assert (row["freeze_start_money"], row["freeze_end_money"]) == (5_000, 1_800)
    assert (row["end_money"], row["end_state_tick"]) == (2_000, 120_000)


def test_live_round_without_a_boundary_row_is_missing_not_the_aborted_row() -> None:
    """The live (round, player) has event rows but no round_end row: the end is missing,
    never the aborted attempt's round_end."""
    states = [s for s in _replayed_round_13_states() if s["event_id"] != 7]
    row = _player_round_state(states)[(13, PLAYER)]

    assert row["end_state_source"] == "player_event_states.round_end_missing"
    assert row["end_money"] is None
    assert row["end_state_tick"] is None
    assert row["start_state_tick"] == 110_699


def test_round_with_only_aborted_rows_keeps_them_as_the_fallback() -> None:
    states = [s for s in _replayed_round_13_states() if s["is_aborted_instance"]]
    row = _player_round_state(states)[(13, PLAYER)]

    assert (row["freeze_start_money"], row["freeze_end_money"]) == (1_000, 6_000)
    assert (row["end_state_tick"], row["end_money"], row["is_alive_end"]) == (110_155, 6_000, False)
    assert row["start_state_source"] == "player_event_states.round_start_missing"


def test_a_live_player_is_not_mixed_with_another_players_aborted_rows() -> None:
    """The fallback is decided per (round, player): a player who only has aborted rows keeps
    them while a teammate with live rows reads live rows."""
    other = 7002
    states = _replayed_round_13_states() + [
        _state(11, "freeze_time_start", 13, 104_000, 900, steam=other, aborted=True),
        _state(12, "freeze_time_end", 13, 105_375, 300, steam=other, aborted=True),
    ]
    got = _player_round_state(states)

    assert (got[(13, PLAYER)]["freeze_start_money"], got[(13, PLAYER)]["freeze_end_money"]) == (5_000, 1_800)
    assert (got[(13, other)]["freeze_start_money"], got[(13, other)]["freeze_end_money"]) == (900, 300)


def test_round_one_freeze_start_falls_back_to_the_live_round_start() -> None:
    """Round 1 has no freeze_time_start row: the round_start row is the freeze start, the live one."""
    states = [
        _state(1, "round_start", 1, 5_000, 800, aborted=True),
        _state(2, "freeze_time_end", 1, 5_500, 100, aborted=True),
        _state(3, "round_start", 1, 9_000, 800),
        _state(4, "freeze_time_end", 1, 9_800, 200),
    ]
    row = _player_round_state(states)[(1, PLAYER)]

    assert (row["freeze_start_tick"], row["freeze_start_money"]) == (9_000, 800)
    assert (row["freeze_end_tick"], row["freeze_end_money"]) == (9_800, 200)


@pytest.mark.parametrize("flag", ["is_aborted_instance", "is_post_round"])
def test_null_flags_count_as_live(flag: str) -> None:
    """Silver rows from before the instance columns carry NULL flags; NULL is live."""
    states = [
        {**_state(1, "freeze_time_start", 2, 100, 4_000), flag: None},
        {**_state(2, "freeze_time_end", 2, 200, 3_200), flag: None},
        _state(3, "freeze_time_end", 2, 50, 9_999, aborted=True),
    ]
    row = _player_round_state(states)[(2, PLAYER)]

    assert (row["freeze_start_money"], row["freeze_end_money"]) == (4_000, 3_200)


def test_a_post_round_row_does_not_decide_the_boundary() -> None:
    states = [
        _state(1, "freeze_time_start", 3, 100, 4_000),
        _state(2, "freeze_time_end", 3, 200, 3_200),
        _state(3, "freeze_time_end", 3, 150, 123, post_round=True),
    ]
    row = _player_round_state(states)[(3, PLAYER)]

    assert row["freeze_end_money"] == 3_200


# --------------------------------------------------------------------------
# B2: fact_economy_round team identity vote
# --------------------------------------------------------------------------

CLEAN_TS = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "team_id": "INTEGER",
    "team": "VARCHAR",
    "team_hltv_id": "INTEGER",
    "team_canonical_name": "VARCHAR",
    "team_identity_status": "VARCHAR",
    "tick": "BIGINT",
    "is_live_row": "BOOLEAN",
}


def _tick(round_num, team_id, who, tick, *, aborted=False):
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
        "team_id": team_id,
        "team": "CT" if team_id == CT else "T",
        "team_hltv_id": who[0],
        "team_canonical_name": who[1],
        "team_identity_status": "resolved",
        "tick": tick,
        "is_live_row": not aborted,
    }


def _trs_row(round_num, team_id, who, **extra):
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "team_id": team_id,
        "match_date": MATCH_DATE,
        "team": "CT" if team_id == CT else "T",
        "clan_name": who[1],
        "team_hltv_id": who[0],
        "event_state_capture_status": "captured",
        **extra,
    }


def _boundaries(
    start_money=4_000, end_money=3_200, start="freeze_time_start", end="freeze_time_end", start_alive=5, end_alive=5
):
    return {
        "fs_exact_source": f"team_event_states.{start}",
        "fs_exact_event_id": "1",
        "fs_exact_tick": 100,
        "fs_exact_money": start_money,
        "fs_exact_alive_players": start_alive,
        "fe_exact_source": f"team_event_states.{end}",
        "fe_exact_event_id": "2",
        "fe_exact_tick": 200,
        "fe_exact_money": end_money,
        "fe_exact_alive_players": end_alive,
    }


def _fact_economy_round(*, trs: list[dict], ticks: list[dict], monkeypatch) -> dict[tuple[int, int], dict]:
    module = _load_model("fact_economy_round", monkeypatch)
    rounds = sorted({r["round_num"] for r in trs})
    con = duckdb.connect(":memory:")
    try:
        _declared_tables(con)
        _insert(con, "int_team_round_state", set(DECLARED["int_team_round_state"]), trs)
        _insert(con, "int_economy_round_team_states_scoped", set(DECLARED["int_economy_round_team_states_scoped"]), ticks)
        _insert(
            con,
            "int_round_base",
            set(DECLARED["int_round_base"]),
            [
                {"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "round_num": n, "match_date": MATCH_DATE}
                for n in rounds
            ],
        )
        rows = module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()
    keyed = {(r["round_num"], r["team_id"]): r for r in rows}
    assert len(keyed) == len(rows), "fact_economy_round must stay unique on its grain"
    return keyed


def test_economy_vote_fixture_matches_the_declared_scoped_int() -> None:
    assert set(CLEAN_TS) == set(DECLARED["int_economy_round_team_states_scoped"])


def _replayed_round_ticks() -> list[dict]:
    """Round 13 replay: the aborted unswapped attempt is LONGER than the live replay, so a vote
    over every tick makes the opponent win."""
    return [
        # aborted, unswapped: CT = Time Waves, T = Arcade, 40 ticks each
        *[_tick(13, CT, WAVES, 104_000 + i, aborted=True) for i in range(40)],
        *[_tick(13, T, ARCADE, 104_000 + i, aborted=True) for i in range(40)],
        # live replay, swapped: CT = Arcade, T = Time Waves, 10 ticks each
        *[_tick(13, CT, ARCADE, 111_000 + i) for i in range(10)],
        *[_tick(13, T, WAVES, 111_000 + i) for i in range(10)],
    ]


def _replayed_round_trs() -> list[dict]:
    return [_trs_row(13, CT, ARCADE, **_boundaries()), _trs_row(13, T, WAVES, **_boundaries())]


def test_replayed_swap_round_stamps_the_live_attempts_team_ids(monkeypatch) -> None:
    got = _fact_economy_round(trs=_replayed_round_trs(), ticks=_replayed_round_ticks(), monkeypatch=monkeypatch)

    assert got[(13, CT)]["team_hltv_id"] == ARCADE[0]
    assert got[(13, T)]["team_hltv_id"] == WAVES[0]
    # one id per side among the live rows: no conflict is reported
    assert got[(13, CT)]["team_identity_status"] == "resolved"
    assert got[(13, T)]["team_identity_status"] == "resolved"


def test_a_conflict_among_live_rows_is_still_reported(monkeypatch) -> None:
    """Negative control: the live attempt itself carries two ids for one side."""
    ticks = [_tick(5, CT, ARCADE, 100 + i) for i in range(6)] + [_tick(5, CT, WAVES, 200 + i) for i in range(2)]
    got = _fact_economy_round(trs=[_trs_row(5, CT, ARCADE, **_boundaries())], ticks=ticks, monkeypatch=monkeypatch)

    assert got[(5, CT)]["team_hltv_id"] == ARCADE[0]
    assert got[(5, CT)]["team_identity_status"] == "conflict_tick_mode"


def test_a_side_with_only_aborted_ticks_keeps_them_as_the_fallback(monkeypatch) -> None:
    ticks = [_tick(14, CT, ARCADE, 100 + i, aborted=True) for i in range(3)]
    got = _fact_economy_round(trs=[_trs_row(14, CT, ARCADE, **_boundaries())], ticks=ticks, monkeypatch=monkeypatch)

    assert got[(14, CT)]["team_hltv_id"] == ARCADE[0]


def test_a_live_side_is_not_mixed_with_the_other_sides_aborted_rows(monkeypatch) -> None:
    """The fallback is decided per (round, team_id): CT has live ticks, T only aborted ones."""
    ticks = [
        *[_tick(15, CT, ARCADE, 100 + i, aborted=True) for i in range(9)],
        *[_tick(15, CT, WAVES, 300 + i) for i in range(2)],
        *[_tick(15, T, ARCADE, 100 + i, aborted=True) for i in range(3)],
    ]
    trs = [_trs_row(15, CT, WAVES, **_boundaries()), _trs_row(15, T, ARCADE, **_boundaries())]
    got = _fact_economy_round(trs=trs, ticks=ticks, monkeypatch=monkeypatch)

    assert got[(15, CT)]["team_hltv_id"] == WAVES[0]
    assert got[(15, T)]["team_hltv_id"] == ARCADE[0]


# --------------------------------------------------------------------------
# gold-rest B2: freeze_spend through the models (T23 user decision)
# --------------------------------------------------------------------------


def test_team_freeze_spend_is_start_minus_end_money_from_exact_boundaries(monkeypatch) -> None:
    trs = [
        _trs_row(2, CT, ARCADE, **_boundaries(4_000, 3_200)),
        # missing end boundary event
        _trs_row(3, CT, ARCADE, **{**_boundaries(4_000, None), "fe_exact_source": "team_event_states.missing"}),
        # missing money value at an existing end boundary
        _trs_row(4, CT, ARCADE, **_boundaries(4_000, None)),
        # missing start boundary
        _trs_row(5, CT, ARCADE, **{**_boundaries(None, 3_200), "fs_exact_source": "team_event_states.missing"}),
        # sampled (non-exact) boundaries never feed the measure
        _trs_row(
            6,
            CT,
            ARCADE,
            **{**_boundaries(), "fs_exact_source": "unavailable", "fe_exact_source": "unavailable"},
        ),
        # round 1: round_start fallback stands in for freeze_time_start (five players at the
        # 800 start money each: a buy-phase start)
        _trs_row(1, CT, ARCADE, **_boundaries(4_000, 3_400, start="round_start_fallback")),
        # later round: a round_start fallback is not an exact freeze start
        _trs_row(7, CT, ARCADE, **_boundaries(800, 200, start="round_start_fallback")),
    ]
    got = _fact_economy_round(trs=trs, ticks=[], monkeypatch=monkeypatch)

    spend = {rnd: got[(rnd, CT)]["freeze_spend"] for rnd in range(1, 8)}
    assert spend == {1: 600, 2: 800, 3: None, 4: None, 5: None, 6: None, 7: None}


def _player_round_inputs(boundary: dict, *, round_num: int = 2) -> dict[str, list[dict]]:
    key = {"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "round_num": round_num}
    return {
        "int_round_base": [
            {**key, "match_date": MATCH_DATE, "winner_team_id": T, "ct_score": 0, "t_score": 1}
        ],
        "int_round_capture_status": [
            {
                **key,
                "match_date": MATCH_DATE,
                "event_state_capture_status": "captured",
                "has_player_event_states": True,
                "has_team_event_states": False,
            }
        ],
        "int_players_in_round": [{**key, "match_date": MATCH_DATE, "player_steam_id": PLAYER}],
        "int_player_round_identity": [
            {
                **key,
                "match_date": MATCH_DATE,
                "player_steam_id": PLAYER,
                "player_hltv_id": PLAYER,
                "player_team_id": T,
                "player_side": "T",
            }
        ],
        "int_player_round_state": [
            {**key, "match_date": MATCH_DATE, "player_steam_id": PLAYER, **boundary}
        ],
    }


def _fact_player_round_freeze_spend(boundary: dict, monkeypatch, *, round_num: int = 2) -> int | None:
    module = _load_model("fact_player_round", monkeypatch)
    inputs = _player_round_inputs(boundary, round_num=round_num)
    con = duckdb.connect(":memory:")
    try:
        _declared_tables(con)
        for model, rows in inputs.items():
            _insert(con, model, set(DECLARED[model]), rows)
        rows = module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()
    assert len(rows) == 1
    return rows[0]["freeze_spend"]


PLAYER_BOUNDARY = {
    "freeze_start_money": 4_000,
    "freeze_end_money": 3_200,
    "freeze_start_event_id": "10",
    "freeze_end_event_id": "11",
}


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({}, 800),
        ({"freeze_end_event_id": None}, None),
        ({"freeze_start_event_id": None}, None),
        ({"freeze_end_money": None}, None),
        ({"freeze_start_money": None}, None),
        ({"freeze_start_money": 3_000, "freeze_end_money": 3_000}, 0),
    ],
    ids=["exact", "missing_end_event", "missing_start_event", "missing_end_money", "missing_start_money", "no_spend"],
)
def test_player_freeze_spend_is_start_minus_end_money_from_exact_boundaries(change, expected, monkeypatch) -> None:
    assert _fact_player_round_freeze_spend({**PLAYER_BOUNDARY, **change}, monkeypatch) == expected


def test_player_freeze_spend_of_a_replayed_round_is_not_negative(monkeypatch) -> None:
    """End to end for B1: the player int on a replayed round feeds a non-negative spend."""
    row = _player_round_state(_replayed_round_13_states())[(13, PLAYER)]
    boundary = {
        k: row[k] for k in ("freeze_start_money", "freeze_end_money", "freeze_start_event_id", "freeze_end_event_id")
    }

    assert _fact_player_round_freeze_spend(boundary, monkeypatch) == 3_200


def test_retired_purchase_columns_stay_out_of_the_economy_models() -> None:
    team_model = (MODELS_DIR / "fact_economy_round.py").read_text(encoding="utf-8")
    assert "total_item_value" not in team_model
    assert "purchase_events" not in team_model
