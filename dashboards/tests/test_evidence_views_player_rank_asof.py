"""Committed test for the as-of rank join semantics (offline, in-memory).

An earlier change added an own-team tier bridge to the player evidence surface: a LEFT
JOIN onto ``gold.agent_team_rank_asof`` with as-of interval semantics
(``rnk.valid_from <= match_date < rnk.valid_to``) that adds ``team_tier`` /
``team_world_rank`` and must never drop rows. This test executes the REAL
committed ported DDL (``v_team_round_combat.sql`` then
``v_player_round_combat.sql``) against hand-written fixture tables in an
in-memory DuckDB and asserts the four as-of behaviors verified ad hoc in
``agent/docs/reports/golden_top_n_teams_ovh.md`` section 7:

1. inside-band as-of resolution (team A: world_rank 8 covering its match_date);
2. interval boundary semantics -- valid_from inclusive, valid_to exclusive
   (team B: 2026-03-08 -> rank 21, 2026-03-09 -> rank 18);
3. unranked fallback -- team C has an HLTV identity but no covering interval;
   team E has a rank snapshot but no resolvable identity (NULL team_hltv_id
   filtered out of the team view) -- both rows must survive as 'unranked';
4. leakage negative control -- team D is rank 40 in March and rank 3 in the
   NEXT interval ("currently top-20"): a ``team_world_rank <= 20`` filter must
   not see it, and the unfiltered row must show the as-of rank 40.

The fixture is plain base TABLES under ``gold`` (no network, no MinIO, no
delta extension) containing only the columns the two ported DDLs reference.
Expectations are derived from the fixture rows themselves, not hardcoded.
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import duckdb
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DUCKDB_SQL_DIR = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb"
TEAM_ROUND_COMBAT_SQL = DUCKDB_SQL_DIR / "v_team_round_combat.sql"
PLAYER_ROUND_COMBAT_SQL = DUCKDB_SQL_DIR / "v_player_round_combat.sql"

PLAYER_VIEW = "evidence_views.v_player_round_combat"

# --- fixture team identities -------------------------------------------------
# team_id is the internal key joining gold_team_round_stats to
# gold_player_round_stats; hltv_id is the HLTV identity the rank join resolves.
TEAM_A_TEAM_ID = 1001
TEAM_A_HLTV_ID = 10001
TEAM_B_TEAM_ID = 1002
TEAM_B_HLTV_ID = 10002
TEAM_C_TEAM_ID = 1003
TEAM_C_HLTV_ID = 10003
TEAM_D_TEAM_ID = 1004
TEAM_D_HLTV_ID = 10004
TEAM_E_TEAM_ID = 1005
TEAM_F_TEAM_ID = 1006
TEAM_F_HLTV_ID = 10006

MATCH_ID = "match-1"
MATCH_KEY = "match-key-1"
MAP_PARTITION = 1
MATCH_DATETIME = datetime(2026, 3, 3, 18, 0, 0)

# --- fixture tables ----------------------------------------------------------
# Column lists are EXACTLY the columns the two committed ported DDLs reference
# (derived from v_player_round_combat.sql / v_team_round_combat.sql), so the
# fixture stays honest about what the views can see.

PLAYER_COLUMNS = [
    "match_id",
    "match_key",
    "map_partition",
    "round_num",
    "match_date",
    "match_datetime",
    "map_name",
    "event_key",
    "event_name",
    "player_steam_id",
    "player_hltv_id",
    "player_canonical_name",
    "player_name",
    "player_identity_status",
    "player_team_id",
    "player_team_hltv_id",
    "player_clan_name",
    "clan_name",
    "player_side",
    "kills",
    "deaths",
    "assists",
    "damage_dealt",
    "damage_taken",
    "team_damage_dealt",
    "team_damage_taken",
    "grenade_damage",
    "enemy_flashes",
    "enemy_flash_duration_seconds",
    "has_kill",
    "has_assist",
    "survived",
    "got_traded",
    "kast_round",
    "opening_kill",
    "opening_death",
    "multikill_class",
]

TEAM_COLUMNS = [
    "match_id",
    "match_key",
    "map_partition",
    "round_num",
    "match_date",
    "match_datetime",
    "map_name",
    "event_key",
    "event_name",
    "team1_key",
    "team2_key",
    "team1_name",
    "team2_name",
    "team1_hltv_id",
    "team2_hltv_id",
    "team_id",
    "team_hltv_id",
    "team_canonical_name",
    "team_clan_name",
    "clan_name",
    "team_name",
    "team_identity_status",
    "team_side",
    "kills",
    "deaths",
    "trade_kills",
    "damage_dealt",
    "team_damage",
    "plants",
    "defuse_attempts",
    "successful_defuses",
    "winner_team_id",
    "round_won",
    "round_end_reason_name",
    "objective",
    "ct_score",
    "t_score",
    "opening_kill_team_id",
    "opening_kill_for_team",
    "buy_type",
]

RANK_COLUMNS = ["hltv_team_id", "valid_from", "valid_to", "world_rank", "rank_tier"]

# Non-VARCHAR column types per table (everything else is VARCHAR). Keep these
# in sync with PLAYER_COLUMNS / TEAM_COLUMNS / RANK_COLUMNS above.
_PLAYER_TYPE_OVERRIDES = {
    "map_partition": "INTEGER",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "match_datetime": "TIMESTAMP",
    "player_hltv_id": "BIGINT",
    "player_team_id": "BIGINT",
    "player_team_hltv_id": "BIGINT",
    "kills": "INTEGER",
    "deaths": "INTEGER",
    "assists": "INTEGER",
    "damage_dealt": "DOUBLE",
    "damage_taken": "DOUBLE",
    "team_damage_dealt": "DOUBLE",
    "team_damage_taken": "DOUBLE",
    "grenade_damage": "DOUBLE",
    "enemy_flashes": "INTEGER",
    "enemy_flash_duration_seconds": "DOUBLE",
    "has_kill": "INTEGER",
    "has_assist": "INTEGER",
    "survived": "INTEGER",
    "got_traded": "INTEGER",
    "kast_round": "DOUBLE",
    "opening_kill": "INTEGER",
    "opening_death": "INTEGER",
}

_TEAM_TYPE_OVERRIDES = {
    "map_partition": "INTEGER",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "match_datetime": "TIMESTAMP",
    "team1_hltv_id": "BIGINT",
    "team2_hltv_id": "BIGINT",
    "team_id": "BIGINT",
    "team_hltv_id": "BIGINT",
    "kills": "INTEGER",
    "deaths": "INTEGER",
    "trade_kills": "INTEGER",
    "damage_dealt": "DOUBLE",
    "team_damage": "DOUBLE",
    "plants": "INTEGER",
    "defuse_attempts": "INTEGER",
    "successful_defuses": "INTEGER",
    "winner_team_id": "BIGINT",
    "round_won": "INTEGER",
    "ct_score": "INTEGER",
    "t_score": "INTEGER",
    "opening_kill_team_id": "BIGINT",
    "opening_kill_for_team": "INTEGER",
}

_RANK_TYPE_OVERRIDES = {
    "hltv_team_id": "BIGINT",
    "valid_from": "DATE",
    "valid_to": "DATE",
    "world_rank": "INTEGER",
}


def _row(defaults: dict, **overrides: object) -> dict:
    merged = dict(defaults)
    merged.update(overrides)
    return merged


_DEFAULT_PLAYER: dict = {
    "match_id": MATCH_ID,
    "match_key": MATCH_KEY,
    "map_partition": MAP_PARTITION,
    "round_num": 1,
    "match_date": date(2026, 3, 3),
    "match_datetime": MATCH_DATETIME,
    "map_name": "Mirage",
    "event_key": "evt-1",
    "event_name": "Test Event",
    "player_steam_id": "76561198000000000",
    "player_hltv_id": 900001,
    "player_canonical_name": None,
    "player_name": "player-a",
    "player_identity_status": "resolved",
    "player_team_id": TEAM_A_TEAM_ID,
    "player_team_hltv_id": None,
    "player_clan_name": None,
    "clan_name": None,
    "player_side": "CT",
    "kills": 1,
    "deaths": 0,
    "assists": 0,
    "damage_dealt": 80.0,
    "damage_taken": 20.0,
    "team_damage_dealt": 0.0,
    "team_damage_taken": 0.0,
    "grenade_damage": 0.0,
    "enemy_flashes": 0,
    "enemy_flash_duration_seconds": 0.0,
    "has_kill": 1,
    "has_assist": 0,
    "survived": 1,
    "got_traded": 0,
    "kast_round": 1.0,
    "opening_kill": 0,
    "opening_death": 0,
    "multikill_class": None,
}

_DEFAULT_TEAM: dict = {
    "match_id": MATCH_ID,
    "match_key": MATCH_KEY,
    "map_partition": MAP_PARTITION,
    "round_num": 1,
    "match_date": date(2026, 3, 3),
    "match_datetime": MATCH_DATETIME,
    "map_name": "Mirage",
    "event_key": "evt-1",
    "event_name": "Test Event",
    "team1_key": "team-a",
    "team2_key": "team-x",
    "team1_name": "Team A",
    "team2_name": "Team X",
    "team1_hltv_id": 10001,
    "team2_hltv_id": 99999,
    "team_id": TEAM_A_TEAM_ID,
    "team_hltv_id": TEAM_A_HLTV_ID,
    "team_canonical_name": None,
    "team_clan_name": None,
    "clan_name": None,
    "team_name": "Team A",
    "team_identity_status": "resolved",
    "team_side": "CT",
    "kills": 5,
    "deaths": 3,
    "trade_kills": 0,
    "damage_dealt": 400.0,
    "team_damage": 0.0,
    "plants": 0,
    "defuse_attempts": 0,
    "successful_defuses": 0,
    "winner_team_id": TEAM_A_TEAM_ID,
    "round_won": 1,
    "round_end_reason_name": "bomb_detonated",
    "objective": "bomb",
    "ct_score": 1,
    "t_score": 0,
    "opening_kill_team_id": TEAM_A_TEAM_ID,
    "opening_kill_for_team": 1,
    "buy_type": "full",
}

# Scenario 1: team A inside its [03-01, 03-08) rank-8 band.
# Scenario 2: team B interval switch at 03-09 (rounds 2 and 3).
# Scenario 3a: team C (HLTV id resolvable) has only a LATER interval [03-20, 03-27).
# Scenario 3b: team E has a rank snapshot but a NULL player_team_hltv_id and a
#   NULL team_hltv_id (the team view's WHERE team_hltv_id > 0 drops its team
#   row entirely) -> identity unresolvable -> 'unranked'.
# Scenario 4: team D rank 40 in [03-01, 03-08) then rank 3 in [03-08, 03-15)
#   ("currently top-20" leakage control).
# Identity fallback: team F's player row has player_team_hltv_id NULL and
#   resolves through the team view's team_hltv_id instead (COALESCE branch 2).
PLAYER_ROWS: list[dict] = [
    _row(_DEFAULT_PLAYER, round_num=1, player_team_id=TEAM_A_TEAM_ID,
         player_team_hltv_id=TEAM_A_HLTV_ID, player_name="player-a1",
         player_clan_name="Team A"),
    _row(_DEFAULT_PLAYER, round_num=2, match_date=date(2026, 3, 8),
         player_team_id=TEAM_B_TEAM_ID, player_team_hltv_id=TEAM_B_HLTV_ID,
         player_name="player-b1", player_clan_name="Team B"),
    _row(_DEFAULT_PLAYER, round_num=3, match_date=date(2026, 3, 9),
         player_team_id=TEAM_B_TEAM_ID, player_team_hltv_id=TEAM_B_HLTV_ID,
         player_name="player-b2", player_clan_name="Team B"),
    _row(_DEFAULT_PLAYER, round_num=4, player_team_id=TEAM_C_TEAM_ID,
         player_team_hltv_id=TEAM_C_HLTV_ID, player_name="player-c1",
         player_clan_name="Team C"),
    _row(_DEFAULT_PLAYER, round_num=5, player_team_id=TEAM_D_TEAM_ID,
         player_team_hltv_id=TEAM_D_HLTV_ID, player_name="player-d1",
         player_clan_name="Team D"),
    _row(_DEFAULT_PLAYER, round_num=6, player_team_id=TEAM_E_TEAM_ID,
         player_team_hltv_id=None, player_name="player-e1",
         player_clan_name="Team E"),
    _row(_DEFAULT_PLAYER, round_num=7, player_team_id=TEAM_F_TEAM_ID,
         player_team_hltv_id=None, player_name="player-f1",
         player_clan_name="Team F"),
]

TEAM_ROWS: list[dict] = [
    _row(_DEFAULT_TEAM, round_num=1, team_id=TEAM_A_TEAM_ID,
         team_hltv_id=TEAM_A_HLTV_ID, team_name="Team A"),
    _row(_DEFAULT_TEAM, round_num=2, match_date=date(2026, 3, 8),
         team_id=TEAM_B_TEAM_ID, team_hltv_id=TEAM_B_HLTV_ID, team_name="Team B"),
    _row(_DEFAULT_TEAM, round_num=3, match_date=date(2026, 3, 9),
         team_id=TEAM_B_TEAM_ID, team_hltv_id=TEAM_B_HLTV_ID, team_name="Team B"),
    _row(_DEFAULT_TEAM, round_num=4, team_id=TEAM_C_TEAM_ID,
         team_hltv_id=TEAM_C_HLTV_ID, team_name="Team C"),
    _row(_DEFAULT_TEAM, round_num=5, team_id=TEAM_D_TEAM_ID,
         team_hltv_id=TEAM_D_HLTV_ID, team_name="Team D"),
    # team E: NULL team_hltv_id -> filtered out of v_team_round_combat
    # (WHERE team_hltv_id > 0); the player row must still survive.
    _row(_DEFAULT_TEAM, round_num=6, team_id=TEAM_E_TEAM_ID, team_hltv_id=None,
         team_name="Team E"),
    _row(_DEFAULT_TEAM, round_num=7, team_id=TEAM_F_TEAM_ID,
         team_hltv_id=TEAM_F_HLTV_ID, team_name="Team F"),
]

# gold.agent_team_rank_asof (hltv_team_id, valid_from, valid_to, world_rank, rank_tier).
RANK_ROWS: list[dict] = [
    # team A: rank 8 throughout 03-01..03-08.
    {"hltv_team_id": TEAM_A_HLTV_ID, "valid_from": date(2026, 3, 1),
     "valid_to": date(2026, 3, 8), "world_rank": 8, "rank_tier": "top10"},
    # team B: the boundary pair -- [03-02, 03-09) rank 21, [03-09, 03-16) rank 18.
    {"hltv_team_id": TEAM_B_HLTV_ID, "valid_from": date(2026, 3, 2),
     "valid_to": date(2026, 3, 9), "world_rank": 21, "rank_tier": "top30"},
    {"hltv_team_id": TEAM_B_HLTV_ID, "valid_from": date(2026, 3, 9),
     "valid_to": date(2026, 3, 16), "world_rank": 18, "rank_tier": "top20"},
    # team C: only a LATER interval -- no coverage for its 03-03 match_date.
    {"hltv_team_id": TEAM_C_HLTV_ID, "valid_from": date(2026, 3, 20),
     "valid_to": date(2026, 3, 27), "world_rank": 60, "rank_tier": "top100"},
    # team D: rank 40 during its match_date, rank 3 in the NEXT interval --
    # the leakage negative control ("currently top-20").
    {"hltv_team_id": TEAM_D_HLTV_ID, "valid_from": date(2026, 3, 1),
     "valid_to": date(2026, 3, 8), "world_rank": 40, "rank_tier": "top50"},
    {"hltv_team_id": TEAM_D_HLTV_ID, "valid_from": date(2026, 3, 8),
     "valid_to": date(2026, 3, 15), "world_rank": 3, "rank_tier": "top10"},
    # team E: a rank snapshot EXISTS, but the row's identity is unresolvable
    # (NULL player_team_hltv_id AND NULL team_hltv_id) -> must stay 'unranked'.
    {"hltv_team_id": 10005, "valid_from": date(2026, 3, 1),
     "valid_to": date(2026, 3, 8), "world_rank": 5, "rank_tier": "top10"},
    # team F: resolves via the team view's team_hltv_id (COALESCE branch 2).
    {"hltv_team_id": TEAM_F_HLTV_ID, "valid_from": date(2026, 3, 1),
     "valid_to": date(2026, 3, 8), "world_rank": 12, "rank_tier": "top20"},
]


def _column_types(columns: list[str], overrides: dict[str, str]) -> dict[str, str]:
    unknown = set(overrides) - set(columns)
    assert not unknown, f"type overrides for columns not in the table: {unknown}"
    return {c: overrides.get(c, "VARCHAR") for c in columns}


def _create_table(db: duckdb.DuckDBPyConnection, table: str, columns: list[str],
                  types: dict[str, str]) -> None:
    col_sql = ", ".join(f"{c} {types[c]}" for c in columns)
    db.execute(f"CREATE TABLE {table} ({col_sql})")


def _insert_rows(db: duckdb.DuckDBPyConnection, table: str, columns: list[str],
                 rows: list[dict]) -> None:
    col_sql = ", ".join(columns)
    placeholders = ", ".join("?" for _ in columns)
    db.executemany(
        f"INSERT INTO {table} ({col_sql}) VALUES ({placeholders})",
        [tuple(r[c] for c in columns) for r in rows],
    )


@pytest.fixture()
def con() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB with the fixture base tables + the REAL committed DDL."""
    db = duckdb.connect()
    try:
        db.execute("create schema gold")
        _create_table(
            db, "gold.gold_player_round_stats", PLAYER_COLUMNS,
            _column_types(PLAYER_COLUMNS, _PLAYER_TYPE_OVERRIDES),
        )
        _create_table(
            db, "gold.gold_team_round_stats", TEAM_COLUMNS,
            _column_types(TEAM_COLUMNS, _TEAM_TYPE_OVERRIDES),
        )
        _create_table(
            db, "gold.agent_team_rank_asof", RANK_COLUMNS,
            _column_types(RANK_COLUMNS, _RANK_TYPE_OVERRIDES),
        )
        _insert_rows(db, "gold.gold_player_round_stats", PLAYER_COLUMNS, PLAYER_ROWS)
        _insert_rows(db, "gold.gold_team_round_stats", TEAM_COLUMNS, TEAM_ROWS)
        _insert_rows(db, "gold.agent_team_rank_asof", RANK_COLUMNS, RANK_ROWS)
        # Dependency order, exactly as the committed files require.
        db.execute(TEAM_ROUND_COMBAT_SQL.read_text(encoding="utf-8"))
        db.execute(PLAYER_ROUND_COMBAT_SQL.read_text(encoding="utf-8"))
        yield db
    finally:
        db.close()


# --- expectation derivation from the fixture itself --------------------------

def _covering_interval(identity: int | None, match_date: date) -> dict | None:
    """The fixture interval covering ``match_date`` (valid_from <= d < valid_to),
    or None. Mirrors the view's as-of predicate exactly."""
    if identity is None:
        return None
    hits = [
        r
        for r in RANK_ROWS
        if r["hltv_team_id"] == identity and r["valid_from"] <= match_date < r["valid_to"]
    ]
    assert len(hits) <= 1, (
        f"fixture has overlapping rank intervals for {identity} @ {match_date}"
    )
    return hits[0] if hits else None


def _team_row_for(player_row: dict) -> dict | None:
    """The gold_team_round_stats row matching the player view's join keys."""
    matches = [
        t
        for t in TEAM_ROWS
        if (
            t["match_id"] == player_row["match_id"]
            and t["map_partition"] == player_row["map_partition"]
            and t["round_num"] == player_row["round_num"]
            and t["team_id"] == player_row["player_team_id"]
        )
    ]
    assert len(matches) <= 1, f"duplicate fixture team rows for {player_row}"
    return matches[0] if matches else None


def _resolved_identity(player_row: dict) -> int | None:
    """Mirror of the view's COALESCE(prs.player_team_hltv_id, tr.team_hltv_id),
    including the team view's WHERE team_hltv_id > 0 gate (a filtered-out team
    row contributes no identity)."""
    identity = player_row["player_team_hltv_id"]
    if identity is None:
        team_row = _team_row_for(player_row)
        if team_row is not None and team_row["team_hltv_id"] is not None and team_row["team_hltv_id"] > 0:
            identity = team_row["team_hltv_id"]
    return identity


def _expected_for(player_row: dict) -> tuple[str, int | None]:
    """(team_tier, team_world_rank) the view must produce for this fixture row."""
    interval = _covering_interval(_resolved_identity(player_row), player_row["match_date"])
    if interval is None:
        return "unranked", None
    return interval["rank_tier"], interval["world_rank"]


def _fetch_view(db: duckdb.DuckDBPyConnection) -> list[dict]:
    rows = db.execute(
        f"SELECT match_id, round_num, team_id, match_date, team_tier, team_world_rank"
        f" FROM {PLAYER_VIEW} ORDER BY match_id, round_num, team_id"
    ).fetchall()
    return [
        {
            "match_id": r[0],
            "round_num": r[1],
            "team_id": r[2],
            "match_date": r[3],
            "team_tier": r[4],
            "team_world_rank": r[5],
        }
        for r in rows
    ]


def _view_row(view_rows: list[dict], player_row: dict) -> dict | None:
    key = (player_row["match_id"], player_row["round_num"], player_row["player_team_id"])
    return next(
        (r for r in view_rows if (r["match_id"], r["round_num"], r["team_id"]) == key),
        None,
    )


# --- the four scenarios + row-survival invariant -----------------------------

def test_every_fixture_row_resolves_to_covering_asof_interval_or_unranked(con) -> None:
    """Scenarios 1, 2, 3a, 3b and the team-view identity fallback in one sweep:
    every player row must resolve to exactly the interval covering its
    match_date -- or to ('unranked', NULL) when none exists."""
    view_rows = _fetch_view(con)
    violations = []
    for pr in PLAYER_ROWS:
        vr = _view_row(view_rows, pr)
        if vr is None:
            violations.append(
                f"round {pr['round_num']} team {pr['player_team_id']}: row missing"
                f" from {PLAYER_VIEW}"
            )
            continue
        expected_tier, expected_rank = _expected_for(pr)
        if (vr["team_tier"], vr["team_world_rank"]) != (expected_tier, expected_rank):
            violations.append(
                f"round {vr['round_num']} team {vr['team_id']} (match_date="
                f"{pr['match_date']}): got team_tier={vr['team_tier']!r}, "
                f"team_world_rank={vr['team_world_rank']!r}, expected "
                f"team_tier={expected_tier!r}, team_world_rank={expected_rank!r}"
            )
    assert not violations, "as-of rank resolution violations:\n" + "\n".join(violations)


def test_interval_boundary_valid_from_inclusive_valid_to_exclusive(con) -> None:
    """Team B: a 03-08 row resolves inside [03-02, 03-09) (rank 21) and a 03-09
    row resolves inside [03-09, 03-16) (rank 18) -- the day the interval
    changes belongs to the NEW interval (valid_from inclusive, valid_to
    exclusive), exactly the report section-7 boundary control."""
    b_rows = sorted(
        (r for r in _fetch_view(con) if r["team_id"] == TEAM_B_TEAM_ID),
        key=lambda r: r["match_date"],
    )
    assert [r["match_date"] for r in b_rows] == [date(2026, 3, 8), date(2026, 3, 9)], (
        f"unexpected team B rows in view: {[(r['match_date'], r['round_num']) for r in b_rows]}"
    )

    pre_switch = _covering_interval(TEAM_B_HLTV_ID, date(2026, 3, 8))
    post_switch = _covering_interval(TEAM_B_HLTV_ID, date(2026, 3, 9))
    assert pre_switch is not None and post_switch is not None
    # The whole point: the two fixture intervals must carry DIFFERENT ranks, so
    # the boundary is actually being tested (a wrong `<= valid_to` or missing
    # as-of predicate would resolve both rows identically).
    assert pre_switch["world_rank"] != post_switch["world_rank"], (
        f"fixture lost its boundary contrast: {pre_switch['world_rank']} vs "
        f"{post_switch['world_rank']}"
    )

    violations = []
    for vr in b_rows:
        pr = next(
            p for p in PLAYER_ROWS
            if p["player_team_id"] == vr["team_id"] and p["round_num"] == vr["round_num"]
        )
        expected_tier, expected_rank = _expected_for(pr)
        if (vr["team_tier"], vr["team_world_rank"]) != (expected_tier, expected_rank):
            violations.append(
                f"match_date {vr['match_date']}: got rank {vr['team_world_rank']}, "
                f"expected {expected_rank}"
            )
    assert not violations, "interval boundary violations:\n" + "\n".join(violations)


def test_unranked_fallback_rows_survive_with_null_rank(con) -> None:
    """Scenario 3: team C has a resolvable hltv_team_id but NO covering interval
    -> 'unranked', NULL rank, row survives. Team E has a rank snapshot but an
    unresolvable identity (NULL team_hltv_id filtered out of the team view) ->
    still 'unranked', row survives."""
    # Guard the guard: the fixture must actually contain C's non-covering
    # interval and E's rank snapshot, or this test would be vacuous.
    assert _covering_interval(TEAM_C_HLTV_ID, date(2026, 3, 3)) is None, (
        "fixture bug: team C unexpectedly has a covering interval"
    )
    assert _covering_interval(10005, date(2026, 3, 3)) is not None, (
        "fixture bug: team E's rank snapshot is missing"
    )

    view_rows = _fetch_view(con)
    violations = []
    for pr in PLAYER_ROWS:
        if pr["player_team_id"] not in (TEAM_C_TEAM_ID, TEAM_E_TEAM_ID):
            continue
        vr = _view_row(view_rows, pr)
        if vr is None:
            violations.append(
                f"round {pr['round_num']} team {pr['player_team_id']}: row dropped"
                f" (LEFT JOIN must never drop unranked rows)"
            )
            continue
        if vr["team_tier"] != "unranked" or vr["team_world_rank"] is not None:
            violations.append(
                f"round {vr['round_num']} team {vr['team_id']}: expected "
                f"('unranked', NULL), got ({vr['team_tier']!r}, {vr['team_world_rank']!r})"
            )
    assert not violations, "unranked fallback violations:\n" + "\n".join(violations)


def test_asof_join_does_not_leak_later_current_rank(con) -> None:
    """Scenario 4 (leakage negative control): team D is rank 40 during its
    match_date and rank 3 in the NEXT interval. The view must resolve the
    rank-40 interval as-of, so a `team_world_rank <= 20` filter returns zero
    team D rows while the unfiltered row still shows team_world_rank = 40."""
    covering = _covering_interval(TEAM_D_HLTV_ID, date(2026, 3, 3))
    later = _covering_interval(TEAM_D_HLTV_ID, date(2026, 3, 10))
    assert covering is not None and later is not None
    # Fixture contrast sanity: the "current" interval (rank 3) would leak under
    # a `<= 20` filter; the covering interval (rank 40) must not.
    assert covering["world_rank"] == 40 and later["world_rank"] == 3, (
        f"fixture lost its leakage contrast: covering={covering['world_rank']}, "
        f"later={later['world_rank']}"
    )

    d_rows = [r for r in _fetch_view(con) if r["team_id"] == TEAM_D_TEAM_ID]
    assert d_rows, "fixture bug: team D rows missing from the view"
    wrong_rank = [
        (r["round_num"], r["team_world_rank"])
        for r in d_rows
        if r["team_world_rank"] != covering["world_rank"]
    ]
    assert not wrong_rank, (
        f"team D unfiltered rows resolved to a rank other than the covering "
        f"as-of rank {covering['world_rank']}: {wrong_rank}"
    )

    filtered = con.execute(
        f"SELECT team_id, round_num, team_world_rank FROM {PLAYER_VIEW}"
        f" WHERE team_world_rank <= 20"
    ).fetchall()
    leaked = [r for r in filtered if r[0] == TEAM_D_TEAM_ID]
    assert not leaked, (
        f"current-rank leak: team D rows matched team_world_rank <= 20: {leaked}"
    )
    # The filter is doing its job for the other teams: the only fixture rows
    # whose covering interval is <= 20 are A (8), B round 3 (18), F (12).
    expected_inside = sorted(
        (pr["round_num"], pr["player_team_id"])
        for pr in PLAYER_ROWS
        if _expected_for(pr)[1] is not None and _expected_for(pr)[1] <= 20
    )
    actual_inside = sorted((r[1], r[0]) for r in filtered)
    assert actual_inside == expected_inside, (
        f"team_world_rank <= 20 membership mismatch: got {actual_inside}, "
        f"expected {expected_inside}"
    )


def test_player_view_row_count_equals_fixture_row_count(con) -> None:
    """Row-survival invariant: the LEFT JOIN chain must never drop a player
    row, even when the team view filters the team row out (team E) or no rank
    snapshot exists. Count derived from the fixture's own length."""
    count = con.execute(f"SELECT count(*) FROM {PLAYER_VIEW}").fetchone()[0]
    assert count == len(PLAYER_ROWS), (
        f"{PLAYER_VIEW} has {count} rows but the fixture inserted "
        f"{len(PLAYER_ROWS)} rows -- the LEFT JOIN dropped some"
    )
