"""Stable per-map team_identity_key (slot-based) in fact_team_round / dim_team_identity.

Defect being pinned: fact_team_round built the key per row as
COALESCE(CONCAT('hltv:', CAST(id AS varchar)), NULLIF(TRIM(clan), '')).
DuckDB CONCAT turns a NULL id into '' so the key became the literal 'hltv:'
and the clan fallback never fired; stale round-1 stamps then split one team
over several keys and could give both teams of a round the same key.

Two layers:

  * the key CTE chain (``gold_pipeline.team_identity_key``) over small
    ``team_round`` / ``player_round`` tables, one crafted map per rule;
  * the REAL fact_team_round and dim_team_identity ``model(dbt, con)`` entry
    points on a scratch in-memory DuckDB (write_gold_delta and the OVH
    credential lookup stubbed, nothing is written anywhere).

Expected keys are derived by hand from the rules in the module docstring of
``team_identity_key.py`` and the side-swap schedule (swaps before rounds 13,
28, 34, 40, ...), not from the code's output. The swap schedule used to build
the fixtures below is written down independently as an explicit list.

Every invariant also runs against the OLD per-row expression to show it is red
there (``test_old_expression_violates_...``).
"""

from __future__ import annotations

import importlib.util
import random
import sys
from fractions import Fraction
from pathlib import Path

import duckdb
import pytest
import yaml

GOLD_ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
if str(GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(GOLD_ROOT))

from gold_pipeline import round_attributes, team_identity_key  # noqa: E402

pytestmark = pytest.mark.usefixtures("scratch_gold_v2_bucket")

T_SIDE, CT_SIDE = 2, 3
THREAD_COUNTS = (1, 4)
SHUFFLE_SEEDS = range(5)

# Independent statement of the schedule: sides swap before these rounds.
SWAP_ROUNDS = [13] + list(range(28, 200, 6))


def _swaps_before(round_num: int) -> int:
    return sum(1 for r in SWAP_ROUNDS if r <= round_num)


def _side_id(start_side: int, round_num: int) -> int:
    if _swaps_before(round_num) % 2 == 0:
        return start_side
    return CT_SIDE if start_side == T_SIDE else T_SIDE


# --------------------------------------------------------------------------
# Crafted maps: one per rule / edge from the design
# --------------------------------------------------------------------------


class CraftedMap:
    """One map. Slot index 0 = team that starts on T (2), 1 = starts on CT (3)."""

    def __init__(
        self,
        match_id,
        rounds,
        stamp,
        clan,
        expected,
        *,
        pair=(None, None),
        names=(None, None),
        roster=None,
    ):
        self.match_id = match_id
        self.rounds = rounds
        self.stamp = stamp  # (slot_idx, round) -> id | None
        self.clan = clan  # (slot_idx, round) -> clan | None
        self.expected = expected  # slot_idx -> key
        self.pair = pair
        self.names = names
        self.roster = roster  # (slot_idx, round) -> id | None

    def team_rows(self):
        rows = []
        for r in range(1, self.rounds + 1):
            for s in (0, 1):
                start = T_SIDE if s == 0 else CT_SIDE
                rows.append(
                    {
                        "match_id": self.match_id,
                        "map_partition": 1,
                        "round_num": r,
                        "team_id": _side_id(start, r),
                        "team_clan_name": self.clan(s, r),
                        "team_hltv_id": self.stamp(s, r),
                        "team1_hltv_id": self.pair[0],
                        "team2_hltv_id": self.pair[1],
                        "team1_name": self.names[0],
                        "team2_name": self.names[1],
                        "_slot_idx": s,
                    }
                )
        return rows

    def player_rows(self):
        rows = []
        if self.roster is None:
            return rows
        for r in range(1, self.rounds + 1):
            for s in (0, 1):
                start = T_SIDE if s == 0 else CT_SIDE
                for _player in range(5):
                    rows.append(
                        {
                            "match_id": self.match_id,
                            "map_partition": 1,
                            "round_num": r,
                            "player_team_id": _side_id(start, r),
                            "player_team_hltv_id": self.roster(s, r),
                        }
                    )
        return rows


def _const(a, b):
    return lambda s, r: a if s == 0 else b


def _ids(a, b):
    return _const(a, b)


def _crafted_maps() -> dict[str, CraftedMap]:
    maps: dict[str, CraftedMap] = {}

    # Ordinary map; round 1 carries the two stale stamps swapped (silver
    # stamps round 1 from a pre-live segment with an inverted side->clan map).
    maps["stale_round_one_stamps"] = CraftedMap(
        1, 26,
        stamp=lambda s, r: ([10, 20][s] if r > 1 else [20, 10][s]),
        clan=_const("A", "B"),
        expected={0: "hltv:10", 1: "hltv:20"},
        pair=(10, 20), names=("A", "B"),
    )
    # Both ids NULL for the whole map: old key was the literal 'hltv:' twice.
    maps["both_ids_null"] = CraftedMap(
        2, 24, stamp=_ids(None, None), clan=_const("Alpha", "Beta"),
        expected={0: "Alpha", 1: "Beta"},
    )
    # One-sided: slot 0 never stamped, slot 1 stamped 20; map pair (10, 20)
    # -> the unstamped slot is the other team.
    maps["one_sided_stamps_pair_completes"] = CraftedMap(
        3, 20, stamp=_ids(None, 20), clan=_const("Alpha", "Beta"),
        expected={0: "hltv:10", 1: "hltv:20"},
        pair=(10, 20), names=("Alpha FC", "Beta"),
    )
    # One-sided, no usable pair (pair ids missing): the stamped slot keeps it,
    # the other falls back to its clan (rule C).
    maps["one_sided_stamps_no_pair"] = CraftedMap(
        12, 20, stamp=_ids(10, None), clan=_const("Alpha", "Beta"),
        expected={0: "hltv:10", 1: "Beta"},
    )
    # Same real id stamped on both slots; the roster stamps decide
    # (slot 0 roster 9000102 throughout; slot 1 roster 9000101 in 12 of 18 rounds).
    maps["same_id_both_slots_roster_decides"] = CraftedMap(
        4, 18, stamp=_ids(9000102, 9000102), clan=_const("cellar crew", "Marlowe"),
        expected={0: "hltv:9000102", 1: "hltv:9000101"},
        pair=(9000101, 9000102), names=("Marlowe", "Cellar Crew"),
        roster=lambda s, r: 9000102 if s == 0 else (9000101 if r % 3 else 9000102),
    )
    # Same id both slots, no roster; clan-to-name containment decides.
    maps["same_id_both_slots_names_decide"] = CraftedMap(
        5, 18, stamp=_ids(9000103, 9000103), clan=_const("QUILL 1XBET", "Pelham"),
        expected={0: "hltv:9000103", 1: "hltv:9000104"},
        pair=(9000103, 9000104), names=("QUILL", "ZENO"),
    )
    # Same id both slots and nothing decides: stay clan keys, still distinct.
    maps["same_id_both_slots_nothing_decides"] = CraftedMap(
        6, 18, stamp=_ids(7, 7), clan=_const("X1", "Y1"),
        expected={0: "X1", 1: "Y1"},
        pair=(7, 8), names=("Foo", "Bar"),
    )
    # No ids and identical clans: the slot suffix keeps the keys apart.
    maps["equal_clans_no_ids"] = CraftedMap(
        7, 16, stamp=_ids(None, None), clan=_const("SAME", "SAME"),
        expected={0: "SAME#2", 1: "SAME#3"},
    )
    # No ids and blank clans (empty string / NULL): slot labels.
    maps["blank_clans_no_ids"] = CraftedMap(
        8, 16, stamp=_ids(None, None), clan=_const("", None),
        expected={0: "slot:2", 1: "slot:3"},
    )
    # Clan renamed mid-map, no ids: one key per team, the latest clan.
    maps["mid_map_clan_rename"] = CraftedMap(
        9, 24, stamp=_ids(None, None),
        clan=lambda s, r: (("Alder Academy" if r < 10 else "ALDER Academy") if s == 0 else "TXC"),
        expected={0: "ALDER Academy", 1: "TXC"},
    )
    # 45-round overtime map; the stamp is stale (other team's id) in the round
    # right after each swap that is NOT a slot boundary of the stamper
    # (13, 28, 34, 40). Still two stable keys.
    maps["overtime_45_rounds_stale_stamps"] = CraftedMap(
        10, 45,
        stamp=lambda s, r: ([20, 10][s] if r in (13, 28, 34, 40) else [10, 20][s]),
        clan=_const("A", "B"),
        expected={0: "hltv:10", 1: "hltv:20"},
        pair=(10, 20), names=("A", "B"),
    )
    # 2393598 shape: both slots stamped 9000105; slot 0 misses round 1, so the
    # round-stamp pairing votes are 20 vs 21 (a plain majority would pair
    # wrongly). Roster stamps (slot 0 all 9000105) are decisive.
    maps["twenty_vs_twenty_one_vote_skew"] = CraftedMap(
        11, 21,
        stamp=lambda s, r: None if (s == 0 and r == 1) else 9000105,
        clan=_const("TARN", "VESK HOLDINGS"),
        expected={0: "hltv:9000105", 1: "hltv:9000106"},
        pair=(9000105, 9000106), names=("TARN", "VESK"),
        roster=lambda s, r: 9000105 if s == 0 else None,
    )
    # Plain case: distinct majorities, stale round 1, no pair needed (rule A).
    maps["distinct_majorities_without_pair"] = CraftedMap(
        13, 24,
        stamp=lambda s, r: ([5, 6][s] if r > 1 else [6, 5][s]),
        clan=_const("P", "Q"),
        expected={0: "hltv:5", 1: "hltv:6"},
    )
    return maps


CRAFTED = _crafted_maps()

# Cases where the OLD per-row expression breaks at least one invariant.
OLD_EXPRESSION_BREAKS = sorted(set(CRAFTED) - {"distinct_majorities_without_pair"})


# --------------------------------------------------------------------------
# Harness: key chain over tables
# --------------------------------------------------------------------------

TEAM_ROUND_DDL = (
    "match_id BIGINT, map_partition BIGINT, round_num INTEGER, team_id INTEGER, "
    "team_clan_name VARCHAR, team_hltv_id INTEGER, team1_hltv_id INTEGER, "
    "team2_hltv_id INTEGER, team1_name VARCHAR, team2_name VARCHAR, _slot_idx INTEGER"
)
PLAYER_ROUND_DDL = (
    "match_id BIGINT, map_partition BIGINT, round_num INTEGER, "
    "player_team_id INTEGER, player_team_hltv_id INTEGER"
)
TEAM_ROUND_COLS = [c.split()[0] for c in TEAM_ROUND_DDL.split(", ")]
PLAYER_ROUND_COLS = [c.split()[0] for c in PLAYER_ROUND_DDL.split(", ")]

OLD_KEY_SQL = (
    "COALESCE(CONCAT('hltv:', CAST(team_hltv_id AS varchar)), NULLIF(TRIM(team_clan_name), ''))"
)


def _load(con, table, ddl, cols, rows):
    con.execute(f"CREATE TABLE {table} ({ddl})")
    if rows:
        con.executemany(
            f"INSERT INTO {table} VALUES ({', '.join('?' for _ in cols)})",
            [[row[c] for c in cols] for row in rows],
        )


def _make_con(team_rows, player_rows, threads=1) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute(f"SET threads TO {threads}")
    _load(con, "team_round", TEAM_ROUND_DDL, TEAM_ROUND_COLS, team_rows)
    _load(con, "player_round", PLAYER_ROUND_DDL, PLAYER_ROUND_COLS, player_rows)
    return con


def _new_keys(con) -> list[tuple]:
    """(match_id, round_num, team_id, key) per team-round row, new slot keys."""
    slot = team_identity_key.starting_side_slot_sql("a.team_id", "a.round_num")
    ctes = team_identity_key.team_identity_key_ctes("team_round", "player_round")
    return con.sql(
        f"""
        WITH {ctes}
        SELECT a.match_id, a.round_num, a.team_id, k.team_identity_key
        FROM team_round AS a
        LEFT JOIN team_identity_keys AS k
            ON a.match_id = k.match_id AND a.map_partition = k.map_partition
            AND k.slot = {slot}
        ORDER BY 1, 2, 3
        """
    ).fetchall()


def _old_keys(con) -> list[tuple]:
    return con.sql(
        f"SELECT match_id, round_num, team_id, {OLD_KEY_SQL} FROM team_round ORDER BY 1, 2, 3"
    ).fetchall()


def _invariant_violations(keys: list[tuple], slot_of: dict) -> set[str]:
    """Names of the broken invariants. ``slot_of[(match, round, team_id)]`` = slot idx."""
    broken: set[str] = set()
    per_map: dict = {}
    per_round: dict = {}
    per_slot: dict = {}
    for match_id, round_num, team_id, key in keys:
        if key is None or key == "hltv:":
            broken.add("literal_or_null_key")
        per_map.setdefault(match_id, set()).add(key)
        per_round.setdefault((match_id, round_num), []).append(key)
        per_slot.setdefault((match_id, slot_of[(match_id, round_num, team_id)]), set()).add(key)
    if any(len(v) != 2 for v in per_map.values()):
        broken.add("not_two_keys_per_map")
    if any(len(set(v)) != 2 for v in per_round.values()):
        broken.add("round_level_collision")
    if any(len(v) != 1 for v in per_slot.values()):
        broken.add("key_not_stable_per_team")
    return broken


def _slot_of(maps) -> dict:
    return {
        (row["match_id"], row["round_num"], row["team_id"]): row["_slot_idx"]
        for m in maps
        for row in m.team_rows()
    }


def _rows_of(maps):
    team = [row for m in maps for row in m.team_rows()]
    players = [row for m in maps for row in m.player_rows()]
    return team, players


# --------------------------------------------------------------------------
# Rule tests (one crafted map each)
# --------------------------------------------------------------------------


@pytest.mark.parametrize("name", sorted(CRAFTED))
def test_crafted_map_gets_expected_stable_keys(name):
    crafted = CRAFTED[name]
    team, players = _rows_of([crafted])
    con = _make_con(team, players)
    try:
        got = _new_keys(con)
    finally:
        con.close()
    slot_of = _slot_of([crafted])
    for match_id, round_num, team_id, key in got:
        slot_idx = slot_of[(match_id, round_num, team_id)]
        assert key == crafted.expected[slot_idx], (name, round_num, team_id)
    assert _invariant_violations(got, slot_of) == set()
    assert len(got) == 2 * crafted.rounds


@pytest.mark.parametrize("name", OLD_EXPRESSION_BREAKS)
def test_old_expression_violates_invariants_on_crafted_map(name):
    """Red on the old per-row CONCAT expression: the same data breaks an invariant."""
    crafted = CRAFTED[name]
    team, players = _rows_of([crafted])
    con = _make_con(team, players)
    try:
        old = _old_keys(con)
    finally:
        con.close()
    assert _invariant_violations(old, _slot_of([crafted])), name


def test_old_expression_holds_when_stamps_are_clean():
    """Control: the one clean-majority map with a stale round 1 breaks only stability."""
    crafted = CRAFTED["distinct_majorities_without_pair"]
    team, players = _rows_of([crafted])
    con = _make_con(team, players)
    try:
        old = _old_keys(con)
    finally:
        con.close()
    assert _invariant_violations(old, _slot_of([crafted])) == {"key_not_stable_per_team"}


def _keys_by_row(team, players):
    con = _make_con(team, players)
    try:
        return {(m, r, t): k for m, r, t, k in _new_keys(con)}
    finally:
        con.close()


def test_vote_margin_pins_the_twenty_vs_twenty_one_case(monkeypatch):
    """Round stamps pair 20 vs 21 votes: only the margin lets the roster decide."""
    crafted = CRAFTED["twenty_vs_twenty_one_vote_skew"]
    team, players = _rows_of([crafted])
    slot_of = _slot_of([crafted])

    monkeypatch.setattr(team_identity_key, "PAIRING_VOTE_MARGIN", Fraction(1, 5))
    with_margin = _keys_by_row(team, players)
    assert all(with_margin[k] == crafted.expected[slot_of[k]] for k in with_margin)

    # Plain more-votes-wins (margin 0): the 21-vote pairing wins and is wrong.
    monkeypatch.setattr(team_identity_key, "PAIRING_VOTE_MARGIN", Fraction(0, 1))
    without_margin = _keys_by_row(team, players)
    assert any(without_margin[k] != crafted.expected[slot_of[k]] for k in without_margin)


def test_margin_constant_is_one_fifth_with_integer_sql():
    assert team_identity_key.PAIRING_VOTE_MARGIN == Fraction(1, 5)
    sql = team_identity_key._decisive_sql("x", "y")
    assert "* 5 >= 1 *" in sql  # integer arithmetic: no float rounding at the edge


@pytest.mark.parametrize(
    ("ab", "ba", "decisive"),
    # |ab - ba| / (ab + ba) >= 0.2 decides; hand-computed ratios in the comments.
    [
        (21, 20, False),  # 1/41
        (6, 4, True),  # 2/10 = exactly 0.2
        (5, 4, False),  # 1/9
        (3, 2, True),  # 1/5 = exactly 0.2
        (0, 0, False),  # no evidence
        (1, 0, True),  # 1/1
        (15, 12, False),  # 3/27
        (4, 3, False),  # 1/7
        (9, 6, True),  # 3/15 = exactly 0.2 (a float 0.2 * 15 would miss it)
    ],
)
def test_margin_boundary_is_exact(ab, ba, decisive):
    con = duckdb.connect(":memory:")
    try:
        got = con.sql(f"SELECT {team_identity_key._decisive_sql(str(ab), str(ba))}").fetchone()[0]
    finally:
        con.close()
    assert got == decisive


# --------------------------------------------------------------------------
# Swap schedule
# --------------------------------------------------------------------------

EXPECTED_SWAP_COUNTS = {
    1: 0, 12: 0, 13: 1, 24: 1, 25: 1, 27: 1, 28: 2, 33: 2, 34: 3, 39: 3, 40: 4, 45: 4, 46: 5, 52: 6, 58: 7,
}


def test_swap_count_sql_matches_the_written_down_schedule():
    con = duckdb.connect(":memory:")
    try:
        for round_num, swaps in EXPECTED_SWAP_COUNTS.items():
            sql = round_attributes.side_swap_count_sql(str(round_num))
            assert con.sql(f"SELECT {sql}").fetchone()[0] == swaps, round_num
        for round_num in range(1, 120):
            sql = round_attributes.side_swap_count_sql(str(round_num))
            assert con.sql(f"SELECT {sql}").fetchone()[0] == _swaps_before(round_num)
    finally:
        con.close()


def test_swap_constants_are_pinned():
    assert round_attributes.HALF_TIME_SWAP_ROUND == 13
    assert round_attributes.OVERTIME_FIRST_SWAP_ROUND == 28
    assert round_attributes.OVERTIME_SWAP_INTERVAL_ROUNDS == 6
    # Halves arithmetic is a different thing: round 25 starts overtime (half 3)
    # but is NOT a side swap.
    assert round_attributes.REGULATION_HALF_LENGTH_ROUNDS + 1 == round_attributes.HALF_TIME_SWAP_ROUND


@pytest.mark.parametrize("round_num", [1, 12, 13, 24, 25, 27, 28, 33, 34, 40])
def test_slot_is_the_starting_side(round_num):
    con = duckdb.connect(":memory:")
    try:
        for start in (T_SIDE, CT_SIDE):
            side = _side_id(start, round_num)
            sql = team_identity_key.starting_side_slot_sql(str(side), str(round_num))
            assert con.sql(f"SELECT {sql}").fetchone()[0] == start
    finally:
        con.close()


# --------------------------------------------------------------------------
# All maps together + determinism
# --------------------------------------------------------------------------


def test_all_maps_in_one_table_keep_their_own_keys_and_invariants():
    maps = list(CRAFTED.values())
    team, players = _rows_of(maps)
    con = _make_con(team, players)
    try:
        got = _new_keys(con)
    finally:
        con.close()
    slot_of = _slot_of(maps)
    by_match = {m.match_id: m for m in maps}
    assert len(got) == len(team)
    for match_id, round_num, team_id, key in got:
        assert key == by_match[match_id].expected[slot_of[(match_id, round_num, team_id)]]
    assert _invariant_violations(got, slot_of) == set()


def test_keys_do_not_depend_on_row_order_or_threads():
    maps = list(CRAFTED.values())
    team, players = _rows_of(maps)
    results = {}
    for threads in THREAD_COUNTS:
        orders = [("as_built", team, players), ("reversed", team[::-1], players[::-1])]
        for seed in SHUFFLE_SEEDS:
            t, p = list(team), list(players)
            random.Random(seed).shuffle(t)
            random.Random(seed + 1000).shuffle(p)
            orders.append((f"shuffle_{seed}", t, p))
        for label, t, p in orders:
            con = _make_con(t, p, threads=threads)
            try:
                results[(label, threads)] = _new_keys(con)
            finally:
                con.close()
    distinct = {tuple(v) for v in results.values()}
    assert len(distinct) == 1, f"{len(distinct)} different key outputs over {len(results)} runs"


def test_chain_has_no_correlated_vote_subqueries():
    sql = team_identity_key.team_identity_key_ctes("t", "p")
    assert "(SELECT SUM" not in sql
    assert "ROW_NUMBER() OVER (\n                    PARTITION BY match_id, map_partition, slot\n                    ORDER BY votes DESC, id ASC" in sql


# --------------------------------------------------------------------------
# End-to-end: the real fact_team_round and dim_team_identity models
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


def _load_model_module(name: str):
    path = MODELS_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_team_identity_key_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _StubDbt:
    def __init__(self, con):
        self._con = con

    def config(self, **_kwargs) -> None:
        return None

    def ref(self, name: str):
        return self._con.table(name)


def _make_model_tables(con, rows: dict[str, list[dict]]) -> None:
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


def _run_model(name: str, rows: dict[str, list[dict]], monkeypatch, threads: int = 1):
    module = _load_model_module(name)
    monkeypatch.setenv("DBT_WINDOW_START_DATE", "2026-03-01")
    monkeypatch.setenv("DBT_WINDOW_END_DATE", "2026-03-31")
    monkeypatch.setattr(module, "get_storage_options", lambda: {})
    monkeypatch.setattr(module, "write_gold_delta", lambda **_kwargs: None)
    con = duckdb.connect(":memory:")
    try:
        con.execute(f"SET threads TO {threads}")
        _make_model_tables(con, rows)
        return module.model(_StubDbt(con), con).to_pylist()
    finally:
        con.close()


MATCH_DATE = "2026-03-10"


def _model_inputs(crafted: CraftedMap) -> dict[str, list[dict]]:
    """fact_team_round inputs for one crafted map (silver-shaped stamps)."""
    base, state, roster = [], [], []
    for r in range(1, crafted.rounds + 1):
        key = {"match_id": crafted.match_id, "map_partition": 1, "round_num": r}
        base.append(
            {
                **key, "match_date": MATCH_DATE, "winner_team_id": T_SIDE,
                "ct_score": 0, "t_score": 0,
                "team1_hltv_id": crafted.pair[0], "team2_hltv_id": crafted.pair[1],
                "team1_name": crafted.names[0], "team2_name": crafted.names[1],
            }
        )
        for s in (0, 1):
            start = T_SIDE if s == 0 else CT_SIDE
            side = _side_id(start, r)
            state.append(
                {
                    **key, "match_date": MATCH_DATE, "team_id": side,
                    "team": "T" if side == T_SIDE else "CT",
                    "clan_name": crafted.clan(s, r),
                    "team_hltv_id": crafted.stamp(s, r),
                    "team_identity_status": "confirmed",
                }
            )
            if crafted.roster is not None:
                for player in range(5):
                    roster.append(
                        {
                            **key, "match_date": MATCH_DATE,
                            "player_steam_id": 1000 * (s + 1) + player,
                            "player_team_id": side,
                            "player_team_hltv_id": crafted.roster(s, r),
                        }
                    )
    return {"int_round_base": base, "int_team_round_state": state, "fact_player_round": roster}


E2E_CASES = [
    "stale_round_one_stamps",
    "both_ids_null",
    "same_id_both_slots_roster_decides",
    "overtime_45_rounds_stale_stamps",
]


@pytest.mark.parametrize("name", E2E_CASES)
def test_fact_team_round_model_writes_the_slot_keys(name, monkeypatch):
    crafted = CRAFTED[name]
    rows = _run_model("fact_team_round", _model_inputs(crafted), monkeypatch)
    assert len(rows) == 2 * crafted.rounds
    assert "_slot" not in rows[0]  # helper column never leaks
    for row in rows:
        idx = 0 if _start_side_of(row["round_num"], row["team_id"]) == T_SIDE else 1
        assert row["team_identity_key"] == crafted.expected[idx], (name, row["round_num"])
    keys = {r["team_identity_key"] for r in rows}
    assert len(keys) == 2 and "hltv:" not in keys


def _start_side_of(round_num: int, side_id: int) -> int:
    """Invert _side_id: the starting side of the team that has `side_id` in the round."""
    return side_id if _swaps_before(round_num) % 2 == 0 else (CT_SIDE if side_id == T_SIDE else T_SIDE)


def test_fact_team_round_schema_and_row_count_are_unchanged(monkeypatch):
    crafted = CRAFTED["stale_round_one_stamps"]
    table = _run_model("fact_team_round", _model_inputs(crafted), monkeypatch)
    assert list(table[0]) == [n for n, _ in DECLARED["fact_team_round"]]
    assert len(table) == 2 * crafted.rounds
    # team_hltv_id / team_identity_status are NOT propagated from the key:
    # the stale round-1 stamp stays on the round-level column (parity).
    round_one = {r["team_id"]: r["team_hltv_id"] for r in table if r["round_num"] == 1}
    assert round_one == {T_SIDE: 20, CT_SIDE: 10}


def test_fact_team_round_keeps_a_row_whose_team_id_is_not_a_side(monkeypatch):
    crafted = CRAFTED["both_ids_null"]
    inputs = _model_inputs(crafted)
    inputs["int_team_round_state"][0]["team_id"] = 7
    rows = _run_model("fact_team_round", inputs, monkeypatch)
    assert len(rows) == 2 * crafted.rounds
    odd = [r for r in rows if r["team_id"] == 7]
    assert [r["team_identity_key"] for r in odd] == ["slot:7"]


def test_fact_team_round_keys_do_not_depend_on_row_order_or_threads(monkeypatch):
    crafted = CRAFTED["same_id_both_slots_roster_decides"]
    base = _model_inputs(crafted)
    seen = set()
    for threads in THREAD_COUNTS:
        for seed in range(4):
            shuffled = {k: list(v) for k, v in base.items()}
            for v in shuffled.values():
                random.Random(seed).shuffle(v)
            rows = _run_model("fact_team_round", shuffled, monkeypatch, threads=threads)
            seen.add(tuple(sorted((r["round_num"], r["team_id"], r["team_identity_key"]) for r in rows)))
    assert len(seen) == 1


def _fact_rows_as_dim_input(rows: list[dict]) -> dict[str, list[dict]]:
    return {"fact_team_round": rows}


def test_dim_team_identity_reads_team_hltv_id_from_the_key(monkeypatch):
    crafted = CRAFTED["stale_round_one_stamps"]
    fact = _run_model("fact_team_round", _model_inputs(crafted), monkeypatch)
    dim = _run_model("dim_team_identity", _fact_rows_as_dim_input(fact), monkeypatch)
    by_key = {r["team_identity_key"]: r for r in dim}
    # Two rows per map. The round-1 stale stamp (hltv 20 on the team keyed
    # hltv:10) must not leak into the dim: MAX(team_hltv_id) would give 20.
    assert sorted(by_key) == ["hltv:10", "hltv:20"]
    assert len(dim) == 2
    assert by_key["hltv:10"]["team_hltv_id"] == 10
    assert by_key["hltv:20"]["team_hltv_id"] == 20
    assert by_key["hltv:10"]["team_clan_name"] == "A"
    # arg_min(team_id, round_num): the starting side.
    assert by_key["hltv:10"]["team_id"] == T_SIDE and by_key["hltv:20"]["team_id"] == CT_SIDE


def test_dim_team_identity_clan_keys_have_null_hltv_id_and_latest_clan(monkeypatch):
    crafted = CRAFTED["mid_map_clan_rename"]
    fact = _run_model("fact_team_round", _model_inputs(crafted), monkeypatch)
    dim = _run_model("dim_team_identity", _fact_rows_as_dim_input(fact), monkeypatch)
    by_key = {r["team_identity_key"]: r for r in dim}
    assert sorted(by_key) == ["ALDER Academy", "TXC"]
    assert all(r["team_hltv_id"] is None for r in dim)
    assert by_key["ALDER Academy"]["team_clan_name"] == "ALDER Academy"
    assert by_key["ALDER Academy"]["team_id"] == T_SIDE


def test_dim_team_identity_unresolvable_key_text_gives_null_id(monkeypatch):
    rows = [
        {
            "match_id": 1, "map_partition": 1, "round_num": 1, "team_id": 2,
            "match_date": MATCH_DATE, "team_identity_key": "hltv:", "team_clan_name": "Z",
            "team_identity_status": "unresolved",
        }
    ]
    dim = _run_model("dim_team_identity", {"fact_team_round": rows}, monkeypatch)
    assert dim[0]["team_hltv_id"] is None


# --------------------------------------------------------------------------
# DQ predicates (schema ymls + the generic group test)
# --------------------------------------------------------------------------


def _model_node(model: str) -> dict:
    doc = yaml.safe_load((MODELS_DIR / f"schema_{model}.yml").read_text(encoding="utf-8"))
    return next(m for m in doc["models"] if m["name"] == model)


def _render_distinct_per_group_test(model_sql: str, column: str, group_by: list[str], expected: int | None) -> str:
    """Render the dbt generic test ``distinct_values_per_group_windowed`` with jinja2."""
    import re

    from jinja2 import Environment

    text = (GOLD_ROOT / "macros" / "test_gold_v2_windowed.sql").read_text(encoding="utf-8")
    match = re.search(
        r"\{% test distinct_values_per_group_windowed\(.*?%\}(.*?)\{% endtest %\}", text, re.DOTALL
    )
    assert match, "generic test distinct_values_per_group_windowed is missing"
    body = re.sub(r"\{#.*?#\}", "", match.group(1), flags=re.DOTALL)
    env = Environment()
    env.globals["gold_scope_predicate_optional"] = lambda: "true"
    return env.from_string(body).render(
        model=model_sql, column_name=column, group_by=group_by, expected_count=expected
    )


def _distinct_per_group_tests(model: str) -> list[dict]:
    node = _model_node(model)
    return [
        t["distinct_values_per_group_windowed"]
        for t in node["tests"]
        if isinstance(t, dict) and "distinct_values_per_group_windowed" in t
    ]


@pytest.mark.parametrize("model", ["fact_team_round", "dim_team_identity"])
def test_schema_declares_two_keys_per_map(model):
    args = [t["arguments"] for t in _distinct_per_group_tests(model)]
    assert {
        "column_name": "team_identity_key",
        "group_by": ["match_id", "map_partition"],
        "expected_count": 2,
    } in args


def test_schema_declares_no_key_collision_per_round_on_the_round_fact():
    args = [t["arguments"] for t in _distinct_per_group_tests("fact_team_round")]
    assert {
        "column_name": "team_identity_key",
        "group_by": ["match_id", "map_partition", "round_num"],
    } in args


def _dq_rows(sql: str, table_rows: list[dict]) -> list[tuple]:
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            "CREATE TABLE t (match_id BIGINT, map_partition BIGINT, round_num INTEGER, "
            "team_id INTEGER, team_identity_key VARCHAR)"
        )
        for row in table_rows:
            con.execute("INSERT INTO t VALUES (?, ?, ?, ?, ?)", list(row.values()))
        return con.sql(sql).fetchall()
    finally:
        con.close()


def _t(match_id, round_num, team_id, key):
    return {"m": match_id, "p": 1, "r": round_num, "t": team_id, "k": key}


def test_distinct_per_group_test_flags_phantom_third_key_and_collisions():
    good = [_t(1, 1, 2, "a"), _t(1, 1, 3, "b"), _t(1, 2, 2, "a"), _t(1, 2, 3, "b")]
    phantom = [_t(2, 1, 2, "hltv:"), _t(2, 1, 3, "b"), _t(2, 2, 2, "a"), _t(2, 2, 3, "b")]
    collide = [_t(3, 1, 2, "a"), _t(3, 1, 3, "a"), _t(3, 2, 2, "a"), _t(3, 2, 3, "b")]
    # Source gap: round 2 has a single team row. Not a collision.
    single_row_round = [_t(4, 1, 2, "a"), _t(4, 1, 3, "b"), _t(4, 2, 2, "a")]
    rows = good + phantom + collide + single_row_round
    per_map = _render_distinct_per_group_test("t", "team_identity_key", ["match_id", "map_partition"], 2)
    per_round = _render_distinct_per_group_test(
        "t", "team_identity_key", ["match_id", "map_partition", "round_num"], None
    )
    assert sorted(r[0] for r in _dq_rows(per_map, rows)) == [2]
    assert sorted({r[0] for r in _dq_rows(per_round, rows)}) == [3]
    assert _dq_rows(per_map, good) == [] and _dq_rows(per_round, good) == []
    # The old per-row expression's phantom key would also trip the map test.
    old_collision = [_t(5, 1, 2, "hltv:"), _t(5, 1, 3, "hltv:")]
    assert sorted({r[0] for r in _dq_rows(per_round, old_collision)}) == [5]


def test_dim_key_validity_predicate_flags_inconsistent_ids():
    node = _model_node("dim_team_identity")
    predicates = [
        t["no_rows_where_windowed"]["arguments"]["predicate"]
        for t in node["tests"]
        if isinstance(t, dict) and "no_rows_where_windowed" in t
        and "team_identity_key" in t["no_rows_where_windowed"]["arguments"]["predicate"]
    ]
    assert len(predicates) == 1
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE d (team_identity_key VARCHAR, team_hltv_id INTEGER, team_clan_name VARCHAR)")
        valid = [("hltv:10", 10, "A"), ("Alpha", None, "Alpha"), ("slot:2", None, None), ("SAME#3", None, "SAME")]
        invalid = [("hltv:", None, "A"), ("hltv:10", 11, "A"), ("hltv:10", None, "A"), ("Alpha", 10, "Alpha")]
        con.executemany("INSERT INTO d VALUES (?, ?, ?)", valid + invalid)
        flagged = con.sql(f"SELECT team_identity_key, team_hltv_id FROM d WHERE {predicates[0]}").fetchall()
    finally:
        con.close()
    assert sorted(flagged, key=str) == sorted([(k, i) for k, i, _ in invalid], key=str)
