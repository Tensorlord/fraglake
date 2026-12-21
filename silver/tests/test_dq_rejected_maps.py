"""
Unit tests for silver.dq_rejected_maps (silver producer slice).

Coverage:
  (a) A map with a blank clan name in any source column is flagged.
  (b) A clean map (no blank clan names) is NOT flagged.
  (c) Grain/partitioning: output is DISTINCT (match_id, map_partition, match_date),
      and rejection_reason is always 'blank_clan_identity'.
  (d) The ported column-set covers every (table, column) entry in the canonical
      definition from gold_pipeline/rejected_maps.py  (drift guard).
  (e) Registry and config sanity checks.
  (f) Sources are read from SILVER (not bronze): the producer resolves
      get_silver_table_path(...) and the eligibility-predicate columns that are
      DERIVED only in silver (is_suicide, is_team_kill, is_world_damage,
      is_self_damage, is_team_damage, plus winner_team_id / round_end_reason_name)
      are honored.
  (g) A window run judges the rows it holds, before any table is written.

Fixtures model the SILVER schema: each synthetic source view includes the
silver-derived columns (e.g. is_suicide / is_team_kill on kill_events,
is_world_damage / is_self_damage / is_team_damage on damage_events) exactly as the
real silver transform materializes them — because the detection reads silver, those
columns must be present.

These tests use DuckDB in-memory and, for (g), local Delta tables (no MinIO / PySpark).
"""

from __future__ import annotations

import sys
from pathlib import Path
from datetime import date
from typing import Dict, List, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

# ---------------------------------------------------------------------------
# Path setup — ensure the `silver` package resolves even if this file is run
# directly (conftest.py already does this for a normal pytest collection run).
# _WORKTREE_DIR (the `silver` package directory itself) is also kept around
# below to locate pipeline/config_local.yaml on disk.
# ---------------------------------------------------------------------------
_WORKTREE_DIR = Path(__file__).resolve().parent.parent
_ROOT_DIR = _WORKTREE_DIR.parent
if str(_ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(_ROOT_DIR))

# ---------------------------------------------------------------------------
# Imports under test
# ---------------------------------------------------------------------------
from silver.pipeline.rejected_maps_dq import (
    CLAN_IDENTITY_SOURCE_COLUMNS,
    SOURCE_TABLE_NAMES,
    ClanIdentitySourceColumn,
    build_dq_rejected_maps_select_sql,
    _EXPECTED_CANONICAL_COUNT,
)
from silver.pipeline.duckdb_entity_pipelines import (
    DUCKDB_PIPELINE_REGISTRY,
    DuckDBRejectedMapsPipeline,
)
from silver.pipeline.config_loader import load_config
from silver.pipeline.run_outputs import open_run_outputs
from duckdb_golden_helpers import make_local_config
from silver.pipeline.duckdb_runner import (
    _resolve_entity_run_order,
    FORCE_FIRST_ENTITY,
    FORCE_LAST_ENTITY,
)

_PIPELINE_DIR = _WORKTREE_DIR / "pipeline"

# The event entities that produce the 10 silver source tables read by
# dq_rejected_maps. Note bomb_events produces 3 of them (bomb_plant_events,
# bomb_defuses, bomb_pickup_drop_events), so the producing-entity set differs
# from SOURCE_TABLE_NAMES.
_DQ_SOURCE_PRODUCING_ENTITIES = (
    "round_events",
    "kill_events",
    "damage_events",
    "flash_events",
    "economy_events",
    "grenade_events",
    "weapon_fire_events",
    "bomb_events",  # → bomb_plant_events, bomb_defuses, bomb_pickup_drop_events
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _con() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(":memory:")


def _config():
    return load_config(str(_PIPELINE_DIR / "config_local.yaml"))


def _register_empty_source(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    extra_columns: List[str],
) -> None:
    """Register a zero-row DuckDB temp view with the minimal columns for a source table."""
    base_cols = (
        "CAST(NULL AS VARCHAR) AS match_id, "
        "CAST(NULL AS BIGINT) AS map_partition, "
        "CAST(NULL AS DATE) AS match_date"
    )
    extra = ", ".join(f"CAST(NULL AS VARCHAR) AS {c}" for c in extra_columns)
    cols = f"{base_cols}, {extra}" if extra else base_cols
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT {cols} WHERE 1 = 0"
    )


def _run_detection(
    con: duckdb.DuckDBPyConnection,
    source_views: Dict[str, str],
    run_predicate: str | None = None,
) -> List[Tuple]:
    """Execute the detection SQL and return sorted rows."""
    sql = build_dq_rejected_maps_select_sql(
        source_views=source_views,
        run_predicate=run_predicate,
    )
    return con.execute(
        f"""
SELECT match_id, map_partition, match_date, rejection_reason
FROM ({sql}) AS dq
ORDER BY match_id, map_partition
"""
    ).fetchall()


# ---------------------------------------------------------------------------
# (d) Drift guard — ported column-set must cover canonical definition exactly
# ---------------------------------------------------------------------------

class TestColumnSetDriftGuard:
    """Test (d): ported CLAN_IDENTITY_SOURCE_COLUMNS covers the canonical gold definition."""

    def test_canonical_count_matches_expected(self):
        """Module-level assert already fires on import; this makes it a named test."""
        assert len(CLAN_IDENTITY_SOURCE_COLUMNS) == _EXPECTED_CANONICAL_COUNT, (
            f"Expected {_EXPECTED_CANONICAL_COUNT} entries, got {len(CLAN_IDENTITY_SOURCE_COLUMNS)}"
        )

    def test_all_canonical_table_column_pairs_present(self):
        """Every (table_name, column_name) from gold_pipeline/rejected_maps.py is present."""
        # This is the ground-truth set from the canonical file as of when this test was written.
        # If this test fails, someone edited CLAN_IDENTITY_SOURCE_COLUMNS without updating it.
        expected_pairs = {
            ("round_events", "ct_clan_name"),
            ("round_events", "t_clan_name"),
            ("round_events", "winner_clan_name"),
            ("kill_events", "killer_clan_name"),
            ("kill_events", "victim_clan_name"),
            ("damage_events", "attacker_clan_name"),
            ("damage_events", "victim_clan_name"),
            ("flash_events", "flasher_clan_name"),
            ("flash_events", "flashed_clan_name"),
            ("economy_events", "player_clan_name"),
            ("grenade_events", "thrower_clan_name"),
            ("weapon_fire_events", "shooter_clan_name"),
            ("bomb_plant_events", "player_clan_name"),
            ("bomb_defuses", "player_clan_name"),
            ("bomb_pickup_drop_events", "player_clan_name"),
        }
        actual_pairs = {
            (col.table_name, col.column_name)
            for col in CLAN_IDENTITY_SOURCE_COLUMNS
        }
        assert actual_pairs == expected_pairs, (
            f"Column set drift detected!\n"
            f"  Missing from silver: {expected_pairs - actual_pairs}\n"
            f"  Extra in silver:     {actual_pairs - expected_pairs}"
        )

    def test_source_table_names_covers_all_unique_tables(self):
        expected_tables = {
            "round_events", "kill_events", "damage_events", "flash_events",
            "economy_events", "grenade_events", "weapon_fire_events",
            "bomb_plant_events", "bomb_defuses", "bomb_pickup_drop_events",
        }
        assert set(SOURCE_TABLE_NAMES) == expected_tables

    def test_eligibility_predicates_match_canonical_for_round_events(self):
        """Spot-check: round_events eligibility predicate exactly matches canonical."""
        round_cols = [
            col for col in CLAN_IDENTITY_SOURCE_COLUMNS
            if col.table_name == "round_events"
        ]
        assert len(round_cols) == 3
        expected_pred = (
            "winner_team_id IN (2, 3) "
            "AND round_end_reason_name NOT IN ('StillInProgress', 'Draw')"
        )
        for col in round_cols:
            assert col.required_when_sql == expected_pred, (
                f"round_events/{col.column_name} eligibility predicate mismatch"
            )

    def test_eligibility_predicates_match_canonical_for_kill_events(self):
        """Spot-check: kill_events eligibility predicate exactly matches canonical."""
        kill_cols = [
            col for col in CLAN_IDENTITY_SOURCE_COLUMNS
            if col.table_name == "kill_events"
        ]
        assert len(kill_cols) == 2
        expected_pred = (
            "killer_steam_id IS NOT NULL "
            "AND victim_steam_id IS NOT NULL "
            "AND killer_team_id IN (2, 3) "
            "AND victim_team_id IN (2, 3) "
            "AND killer_steam_id <> victim_steam_id "
            "AND killer_team_id <> victim_team_id "
            "AND COALESCE(is_suicide, false) = false "
            "AND COALESCE(is_team_kill, false) = false "
            "AND UPPER(TRIM(COALESCE(weapon, ''))) NOT IN ('WORLD', 'C4')"
        )
        for col in kill_cols:
            assert col.required_when_sql == expected_pred


# ---------------------------------------------------------------------------
# (b) Clean map — should NOT be flagged
# ---------------------------------------------------------------------------

class TestCleanMapNotFlagged:
    """Test (b): a map with valid, non-blank clan names in all columns is not flagged."""

    def test_clean_round_events_not_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW clean_round_events AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    'ClanA' AS ct_clan_name,
    'ClanB' AS t_clan_name,
    'ClanA' AS winner_clan_name,
    3 AS winner_team_id,
    'CTWin' AS round_end_reason_name
"""
        )
        rows = _run_detection(con, {"round_events": "clean_round_events"})
        assert rows == [], f"Expected no flagged maps, got: {rows}"

    def test_clean_kill_events_not_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW clean_kill_events AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    'ClanA' AS killer_clan_name,
    'ClanB' AS victim_clan_name,
    76561190000000001::BIGINT AS killer_steam_id,
    76561190000000002::BIGINT AS victim_steam_id,
    2 AS killer_team_id,
    3 AS victim_team_id,
    false AS is_suicide,
    false AS is_team_kill,
    'AK-47' AS weapon
"""
        )
        rows = _run_detection(con, {"kill_events": "clean_kill_events"})
        assert rows == []

    def test_no_sources_returns_empty(self):
        con = _con()
        rows = _run_detection(con, {})
        assert rows == []


# ---------------------------------------------------------------------------
# (a) Blank clan name → map is flagged
# ---------------------------------------------------------------------------

class TestBlankClanFlagged:
    """Test (a): a map with a blank/NULL clan name in any source is flagged."""

    def _check_flagged(
        self,
        con: duckdb.DuckDBPyConnection,
        source_views: Dict[str, str],
        expected_match_id: str = "MATCH001",
        expected_map_partition: int = 1,
        expected_date: date = date(2026, 6, 1),
    ) -> None:
        rows = _run_detection(con, source_views)
        assert len(rows) == 1, f"Expected 1 flagged map, got: {rows}"
        row = rows[0]
        assert row[0] == expected_match_id
        assert row[1] == expected_map_partition
        assert row[2] == expected_date
        assert row[3] == "blank_clan_identity"

    def test_null_ct_clan_name_in_round_events_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name,
    'ClanB' AS t_clan_name,
    'ClanB' AS winner_clan_name,
    2 AS winner_team_id,
    'TWin' AS round_end_reason_name
"""
        )
        self._check_flagged(con, {"round_events": "round_events_src"})

    def test_empty_string_t_clan_name_in_round_events_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    'ClanA' AS ct_clan_name,
    '' AS t_clan_name,
    'ClanA' AS winner_clan_name,
    3 AS winner_team_id,
    'CTWin' AS round_end_reason_name
"""
        )
        self._check_flagged(con, {"round_events": "round_events_src"})

    def test_whitespace_only_winner_clan_name_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    'ClanA' AS ct_clan_name,
    'ClanB' AS t_clan_name,
    '   ' AS winner_clan_name,
    3 AS winner_team_id,
    'CTWin' AS round_end_reason_name
"""
        )
        self._check_flagged(con, {"round_events": "round_events_src"})

    def test_null_killer_clan_name_in_kill_events_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW kill_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS killer_clan_name,
    'ClanB' AS victim_clan_name,
    76561190000000001::BIGINT AS killer_steam_id,
    76561190000000002::BIGINT AS victim_steam_id,
    2 AS killer_team_id,
    3 AS victim_team_id,
    false AS is_suicide,
    false AS is_team_kill,
    'AK-47' AS weapon
"""
        )
        self._check_flagged(con, {"kill_events": "kill_events_src"})

    def test_null_attacker_clan_name_in_damage_events_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW damage_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS attacker_clan_name,
    'ClanB' AS victim_clan_name,
    76561190000000001::BIGINT AS attacker_steam_id,
    76561190000000002::BIGINT AS victim_steam_id,
    2 AS attacker_team_id,
    3 AS victim_team_id,
    false AS is_world_damage,
    false AS is_self_damage,
    false AS is_team_damage
"""
        )
        self._check_flagged(con, {"damage_events": "damage_events_src"})

    def test_null_flasher_clan_name_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW flash_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS flasher_clan_name,
    'ClanB' AS flashed_clan_name,
    76561190000000001::BIGINT AS flasher_steam_id,
    2 AS flasher_team_id,
    76561190000000002::BIGINT AS flashed_steam_id,
    3 AS flashed_team_id
"""
        )
        self._check_flagged(con, {"flash_events": "flash_events_src"})

    def test_null_player_clan_name_in_economy_events_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW economy_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS player_clan_name,
    76561190000000001::BIGINT AS player_steam_id,
    2 AS player_team_id
"""
        )
        self._check_flagged(con, {"economy_events": "economy_events_src"})

    def test_null_thrower_clan_name_in_grenade_events_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW grenade_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS thrower_clan_name,
    76561190000000001::BIGINT AS thrower_steam_id,
    2 AS thrower_team_id
"""
        )
        self._check_flagged(con, {"grenade_events": "grenade_events_src"})

    def test_null_shooter_clan_name_in_weapon_fire_events_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW weapon_fire_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS shooter_clan_name,
    76561190000000001::BIGINT AS shooter_steam_id,
    2 AS shooter_team_id
"""
        )
        self._check_flagged(con, {"weapon_fire_events": "weapon_fire_events_src"})

    def test_null_player_clan_name_in_bomb_plant_events_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW bomb_plant_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS player_clan_name,
    76561190000000001::BIGINT AS player_steam_id,
    2 AS player_team_id,
    'plant' AS event_type
"""
        )
        self._check_flagged(con, {"bomb_plant_events": "bomb_plant_events_src"})

    def test_null_player_clan_name_in_bomb_defuses_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW bomb_defuses_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS player_clan_name,
    76561190000000001::BIGINT AS player_steam_id,
    2 AS player_team_id,
    'defuse' AS event_type
"""
        )
        self._check_flagged(con, {"bomb_defuses": "bomb_defuses_src"})

    def test_null_player_clan_name_in_bomb_pickup_drop_is_flagged(self):
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW bomb_pickup_drop_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS player_clan_name,
    76561190000000001::BIGINT AS player_steam_id,
    2 AS player_team_id,
    'pickup' AS event_type
"""
        )
        self._check_flagged(con, {"bomb_pickup_drop_events": "bomb_pickup_drop_src"})


# ---------------------------------------------------------------------------
# (a) Eligibility predicate enforcement
# ---------------------------------------------------------------------------

class TestEligibilityPredicates:
    """Blank values outside the eligibility window must NOT trigger flags."""

    def test_round_events_blank_not_flagged_when_eligibility_fails(self):
        """ct_clan_name blank but winner_team_id = 0 (Draw) → not required → not flagged."""
        con = _con()
        # winner_team_id NOT IN (2, 3) → eligibility fails → blank ct_clan_name ignored
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name,
    NULL AS t_clan_name,
    NULL AS winner_clan_name,
    0 AS winner_team_id,
    'Draw' AS round_end_reason_name
"""
        )
        rows = _run_detection(con, {"round_events": "round_events_src"})
        assert rows == [], f"Expected no flags when eligibility fails, got: {rows}"

    def test_kill_events_blank_not_flagged_when_is_suicide(self):
        """Blank killer_clan_name when is_suicide=true → eligibility fails → not flagged."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW kill_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS killer_clan_name,
    NULL AS victim_clan_name,
    76561190000000001::BIGINT AS killer_steam_id,
    76561190000000001::BIGINT AS victim_steam_id,
    2 AS killer_team_id,
    2 AS victim_team_id,
    true AS is_suicide,
    false AS is_team_kill,
    'AK-47' AS weapon
"""
        )
        rows = _run_detection(con, {"kill_events": "kill_events_src"})
        assert rows == []

    def test_bomb_plant_events_blank_not_flagged_for_wrong_event_type(self):
        """Blank clan_name in bomb_plant_events but event_type='defuse' → not flagged."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW bomb_plant_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS player_clan_name,
    76561190000000001::BIGINT AS player_steam_id,
    2 AS player_team_id,
    'defuse' AS event_type
"""
        )
        rows = _run_detection(con, {"bomb_plant_events": "bomb_plant_events_src"})
        assert rows == []


# ---------------------------------------------------------------------------
# (c) Grain and partitioning
# ---------------------------------------------------------------------------

class TestGrainAndPartitioning:
    """Test (c): output grain is DISTINCT (match_id, map_partition, match_date),
    rejection_reason always = 'blank_clan_identity', and multiple blank columns
    in the same map produce exactly ONE output row."""

    def test_multiple_blank_columns_same_map_yield_one_row(self):
        """Blank ct_clan_name AND t_clan_name in same map → single output row."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name,
    '' AS t_clan_name,
    'ClanX' AS winner_clan_name,
    3 AS winner_team_id,
    'CTWin' AS round_end_reason_name
"""
        )
        rows = _run_detection(con, {"round_events": "round_events_src"})
        assert len(rows) == 1
        assert rows[0][3] == "blank_clan_identity"

    def test_multiple_maps_each_flagged_independently(self):
        """Two maps with blank clan names → two output rows."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT 'MATCH001' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name, 'ClanB' AS t_clan_name, 'ClanB' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
UNION ALL
SELECT 'MATCH002' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-02' AS match_date,
    'ClanC' AS ct_clan_name, NULL AS t_clan_name, 'ClanC' AS winner_clan_name,
    3 AS winner_team_id, 'CTWin' AS round_end_reason_name
"""
        )
        rows = _run_detection(con, {"round_events": "round_events_src"})
        assert len(rows) == 2
        match_ids = {row[0] for row in rows}
        assert match_ids == {"MATCH001", "MATCH002"}
        assert all(row[3] == "blank_clan_identity" for row in rows)

    def test_clean_and_dirty_maps_only_dirty_flagged(self):
        """One clean map and one dirty map → only dirty map appears in output."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT 'CLEAN001' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    'ClanA' AS ct_clan_name, 'ClanB' AS t_clan_name, 'ClanA' AS winner_clan_name,
    3 AS winner_team_id, 'CTWin' AS round_end_reason_name
UNION ALL
SELECT 'DIRTY001' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name, 'ClanB' AS t_clan_name, 'ClanB' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
"""
        )
        rows = _run_detection(con, {"round_events": "round_events_src"})
        assert len(rows) == 1
        assert rows[0][0] == "DIRTY001"

    def test_date_window_predicate_limits_detection_scope(self):
        """Detection with a date-window predicate only flags maps within that window."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT 'MATCH_IN' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-15' AS match_date,
    NULL AS ct_clan_name, 'ClanB' AS t_clan_name, 'ClanB' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
UNION ALL
SELECT 'MATCH_OUT' AS match_id, 1::BIGINT AS map_partition, DATE '2026-05-01' AS match_date,
    NULL AS ct_clan_name, 'ClanZ' AS t_clan_name, 'ClanZ' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
"""
        )
        rows = _run_detection(
            con,
            {"round_events": "round_events_src"},
            run_predicate="match_date >= '2026-06-01' AND match_date <= '2026-06-30'",
        )
        assert len(rows) == 1
        assert rows[0][0] == "MATCH_IN"

    def test_multiple_rounds_same_map_produce_one_row(self):
        """Multiple rounds (rows) in the same map with blank clan names → 1 output row."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT 'MATCH001' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name, 'ClanB' AS t_clan_name, 'ClanB' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
UNION ALL
SELECT 'MATCH001' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name, 'ClanB' AS t_clan_name, 'ClanB' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
UNION ALL
SELECT 'MATCH001' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name, 'ClanB' AS t_clan_name, 'ClanB' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
"""
        )
        rows = _run_detection(con, {"round_events": "round_events_src"})
        assert len(rows) == 1

    def test_flagged_across_multiple_source_tables_still_one_row_per_map(self):
        """Blank clan in round_events AND kill_events for the same map → 1 row (DISTINCT)."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT 'MATCH001' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name, 'ClanB' AS t_clan_name, 'ClanB' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
"""
        )
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW kill_events_src AS
SELECT 'MATCH001' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS killer_clan_name, 'ClanB' AS victim_clan_name,
    76561190000000001::BIGINT AS killer_steam_id, 76561190000000002::BIGINT AS victim_steam_id,
    2 AS killer_team_id, 3 AS victim_team_id,
    false AS is_suicide, false AS is_team_kill, 'AK-47' AS weapon
"""
        )
        rows = _run_detection(
            con,
            {
                "round_events": "round_events_src",
                "kill_events": "kill_events_src",
            },
        )
        assert len(rows) == 1
        assert rows[0][0] == "MATCH001"
        assert rows[0][3] == "blank_clan_identity"

    def test_output_schema_has_correct_columns(self):
        """Output has exactly: match_id, map_partition, match_date, rejection_reason."""
        con = _con()
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW round_events_src AS
SELECT 'M' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name, 'X' AS t_clan_name, 'X' AS winner_clan_name,
    2 AS winner_team_id, 'TWin' AS round_end_reason_name
"""
        )
        sql = build_dq_rejected_maps_select_sql(
            source_views={"round_events": "round_events_src"},
        )
        result = con.execute(sql)
        # DuckDB's own column metadata: a DataFrame would need numpy and pandas,
        # which the silver image does not install.
        columns = [column[0] for column in result.description]
        result.fetchall()
        assert set(columns) == {
            "match_id",
            "map_partition",
            "match_date",
            "rejection_reason",
        }


# ---------------------------------------------------------------------------
# (e) Registry and config sanity
# ---------------------------------------------------------------------------

class TestRegistryAndConfig:
    """Test (e): pipeline is registered and config is wired correctly."""

    def test_dq_rejected_maps_in_pipeline_registry(self):
        assert "dq_rejected_maps" in DUCKDB_PIPELINE_REGISTRY
        assert DUCKDB_PIPELINE_REGISTRY["dq_rejected_maps"] is DuckDBRejectedMapsPipeline

    def test_dq_rejected_maps_enabled_in_config_local(self):
        config = _config()
        entity_config = config.get_entity_config("dq_rejected_maps")
        assert entity_config.enabled is True

    def test_dq_rejected_maps_partition_columns_in_config(self):
        config = _config()
        entity_config = config.get_entity_config("dq_rejected_maps")
        assert entity_config.partition_columns == ["match_date"]

    def test_dq_rejected_maps_in_enabled_entities(self):
        config = _config()
        enabled = config.get_enabled_entities()
        assert "dq_rejected_maps" in enabled

    def test_dq_rejected_maps_pipeline_instantiates(self):
        con = _con()
        config = _config()
        pipeline = DuckDBRejectedMapsPipeline(con, config)
        assert pipeline.entity_name == "dq_rejected_maps"

    def test_dq_rejected_maps_build_run_predicate_date_window(self):
        con = _con()
        config = _config()
        pipeline = DuckDBRejectedMapsPipeline(
            con, config,
            match_date_start="2026-06-01",
            match_date_end="2026-06-30",
        )
        predicate = pipeline._build_run_predicate()
        assert predicate == "match_date >= '2026-06-01' AND match_date <= '2026-06-30'"

    def test_dq_rejected_maps_build_run_predicate_no_window(self):
        con = _con()
        config = _config()
        pipeline = DuckDBRejectedMapsPipeline(con, config)
        assert pipeline._build_run_predicate() is None

    def test_dq_rejected_maps_sql_generation_with_registered_views(self):
        """_build_transform_sql produces valid SQL when source views are registered."""
        con = _con()
        config = _config()
        pipeline = DuckDBRejectedMapsPipeline(
            con, config,
            match_date_start="2026-06-01",
            match_date_end="2026-06-30",
        )

        # Register a minimal round_events source view manually
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW test_round_events AS
SELECT
    'MATCH001' AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-06-01' AS match_date,
    NULL AS ct_clan_name,
    'ClanB' AS t_clan_name,
    'ClanB' AS winner_clan_name,
    2 AS winner_team_id,
    'TWin' AS round_end_reason_name
"""
        )
        pipeline._source_views = {"round_events": "test_round_events"}

        sql = pipeline._build_transform_sql("")
        rows = con.execute(sql).fetchall()
        assert len(rows) == 1
        assert rows[0][3] == "blank_clan_identity"

    def test_dq_rejected_maps_source_table_names_matches_module(self):
        from silver.pipeline.rejected_maps_dq import SOURCE_TABLE_NAMES
        assert DuckDBRejectedMapsPipeline._SOURCE_TABLE_NAMES == SOURCE_TABLE_NAMES


# ---------------------------------------------------------------------------
# (f) Sources are read from SILVER, not bronze (parity defect regression guard)
# ---------------------------------------------------------------------------

class TestSilverSourceReads:
    """Test (f): the producer resolves SILVER paths and honors silver-derived
    eligibility columns. Reading bronze would lose those derived columns and
    diverge from the canonical definition (AC#2 parity)."""

    def test_resolve_silver_source_path_uses_silver_base_not_bronze(self):
        """_resolve_silver_source_path returns the silver base path, never bronze."""
        con = _con()
        config = _config()
        pipeline = DuckDBRejectedMapsPipeline(con, config)
        for table_name in DuckDBRejectedMapsPipeline._SOURCE_TABLE_NAMES:
            resolved = pipeline._resolve_silver_source_path(table_name)
            expected_silver = config.get_silver_table_path(table_name)
            # Path is the silver path (modulo _normalize_path scheme rewrites).
            assert resolved.rstrip("/").endswith(f"silver/{table_name}")
            assert expected_silver is not None
            # Must NOT be the bronze path.
            bronze_path = config.get_bronze_table_path(table_name)
            assert resolved != pipeline._normalize_path(bronze_path)
            assert "/bronze/" not in resolved

    def test_register_source_entity_reads_from_silver_path(self, monkeypatch):
        """_register_source_entity resolves via get_silver_table_path, not get_bronze_table_path."""
        con = _con()
        config = _config()
        pipeline = DuckDBRejectedMapsPipeline(con, config)

        called_paths = {}

        def fake_get_source_columns(path):
            called_paths["path"] = path
            return ["match_id", "map_partition", "match_date", "ct_clan_name"]

        def fake_build_source_select_sql(path, source_columns):
            # Return a synthetic SILVER-shaped relation.
            return (
                "SELECT 'M' AS match_id, 1::BIGINT AS map_partition, "
                "DATE '2026-06-01' AS match_date, 'ClanA' AS ct_clan_name"
            )

        bronze_calls = []
        original_bronze = config.get_bronze_table_path

        def spy_bronze(table_name):
            bronze_calls.append(table_name)
            return original_bronze(table_name)

        monkeypatch.setattr(pipeline, "_get_source_columns", fake_get_source_columns)
        monkeypatch.setattr(pipeline, "_build_source_select_sql", fake_build_source_select_sql)
        # PipelineConfig is now a frozen dataclass, so ``monkeypatch.setattr(config, ...)``
        # would raise FrozenInstanceError. Install the spy as an instance-level shadow via
        # ``object.__setattr__`` (bypasses the frozen guard); ``config`` is a fresh
        # test-local instance from ``_config()`` that is discarded at test end, so no
        # teardown is needed. Semantics are identical to the prior instance-level patch:
        # ``spy_bronze`` is a plain single-arg function called as ``spy_bronze(table_name)``.
        object.__setattr__(config, "get_bronze_table_path", spy_bronze)

        view_name = pipeline._register_source_entity("round_events")

        # The resolved path must be the SILVER path.
        assert called_paths["path"].rstrip("/").endswith("silver/round_events")
        assert "/bronze/" not in called_paths["path"]
        # The bronze resolver must NOT have been used.
        assert bronze_calls == []
        # View is queryable.
        assert con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0] == 1

    def test_read_bronze_registers_all_silver_sources(self, monkeypatch):
        """read_bronze() registers every source table from the SILVER path and
        records counts; method name is legacy but reads are silver."""
        con = _con()
        config = _config()
        pipeline = DuckDBRejectedMapsPipeline(con, config)

        resolved_paths = []

        def fake_get_source_columns(path):
            resolved_paths.append(path)
            return ["match_id", "map_partition", "match_date", "ct_clan_name"]

        def fake_build_source_select_sql(path, source_columns):
            return (
                "SELECT 'M' AS match_id, 1::BIGINT AS map_partition, "
                "DATE '2026-06-01' AS match_date, 'ClanA' AS ct_clan_name"
            )

        monkeypatch.setattr(pipeline, "_get_source_columns", fake_get_source_columns)
        monkeypatch.setattr(pipeline, "_build_source_select_sql", fake_build_source_select_sql)

        pipeline.read_bronze()

        # Every source table resolved to a SILVER path.
        assert len(resolved_paths) == len(DuckDBRejectedMapsPipeline._SOURCE_TABLE_NAMES)
        for path in resolved_paths:
            assert "silver/" in path
            assert "/bronze/" not in path
        # All sources registered, none skipped.
        assert set(pipeline._source_views.keys()) == set(
            DuckDBRejectedMapsPipeline._SOURCE_TABLE_NAMES
        )
        assert pipeline.stats["skipped_sources"] == []

    def test_missing_silver_source_is_skipped_with_warning_not_fatal(self, monkeypatch, caplog):
        """A silver source that fails to read is skipped (logged WARNING), not fatal."""
        import logging

        con = _con()
        config = _config()
        pipeline = DuckDBRejectedMapsPipeline(con, config)

        def fake_get_source_columns(path):
            if "kill_events" in path:
                raise RuntimeError("simulated: silver kill_events not written yet")
            return ["match_id", "map_partition", "match_date", "ct_clan_name"]

        def fake_build_source_select_sql(path, source_columns):
            return (
                "SELECT 'M' AS match_id, 1::BIGINT AS map_partition, "
                "DATE '2026-06-01' AS match_date, 'ClanA' AS ct_clan_name"
            )

        monkeypatch.setattr(pipeline, "_get_source_columns", fake_get_source_columns)
        monkeypatch.setattr(pipeline, "_build_source_select_sql", fake_build_source_select_sql)

        with caplog.at_level(logging.WARNING):
            pipeline.read_bronze()

        # kill_events skipped, recorded, and surfaced as a WARNING.
        assert "kill_events" in pipeline.stats["skipped_sources"]
        assert "kill_events" not in pipeline._source_views
        assert any("kill_events" in rec.message for rec in caplog.records)
        # Other sources still registered.
        assert "round_events" in pipeline._source_views

    def test_silver_derived_eligibility_columns_are_honored(self):
        """Eligibility predicates over DERIVED silver columns (is_suicide, is_team_kill,
        is_world_damage, is_self_damage, is_team_damage) filter correctly.

        These columns exist ONLY in silver. A blank clan name on a suicide /
        team-kill / world-damage row must NOT be flagged (eligibility fails),
        proving the detection reads the silver-derived columns."""
        con = _con()

        # SILVER kill_events fixture: row1 is a suicide (blank killer_clan_name,
        # must be ignored); row2 is a valid kill with blank killer_clan_name (flagged).
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW kill_events_silver AS
SELECT 'M_SUICIDE' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS killer_clan_name, 'ClanB' AS victim_clan_name,
    76561190000000001::BIGINT AS killer_steam_id, 76561190000000001::BIGINT AS victim_steam_id,
    2 AS killer_team_id, 2 AS victim_team_id,
    true AS is_suicide, false AS is_team_kill, 'AK-47' AS weapon
UNION ALL
SELECT 'M_VALID' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS killer_clan_name, 'ClanB' AS victim_clan_name,
    76561190000000002::BIGINT AS killer_steam_id, 76561190000000003::BIGINT AS victim_steam_id,
    2 AS killer_team_id, 3 AS victim_team_id,
    false AS is_suicide, false AS is_team_kill, 'AK-47' AS weapon
"""
        )
        rows = _run_detection(con, {"kill_events": "kill_events_silver"})
        match_ids = {r[0] for r in rows}
        assert match_ids == {"M_VALID"}, (
            f"Only the valid kill should be flagged; suicide row must be filtered "
            f"by the silver-derived is_suicide column. Got: {rows}"
        )

        # SILVER damage_events fixture: world-damage row (blank attacker_clan_name)
        # must be ignored; valid damage row flagged.
        con2 = _con()
        con2.execute(
            """
CREATE OR REPLACE TEMP VIEW damage_events_silver AS
SELECT 'M_WORLD' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS attacker_clan_name, 'ClanB' AS victim_clan_name,
    76561190000000001::BIGINT AS attacker_steam_id, 76561190000000002::BIGINT AS victim_steam_id,
    2 AS attacker_team_id, 3 AS victim_team_id,
    true AS is_world_damage, false AS is_self_damage, false AS is_team_damage
UNION ALL
SELECT 'M_VALID' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS attacker_clan_name, 'ClanB' AS victim_clan_name,
    76561190000000003::BIGINT AS attacker_steam_id, 76561190000000004::BIGINT AS victim_steam_id,
    2 AS attacker_team_id, 3 AS victim_team_id,
    false AS is_world_damage, false AS is_self_damage, false AS is_team_damage
"""
        )
        rows2 = _run_detection(con2, {"damage_events": "damage_events_silver"})
        match_ids2 = {r[0] for r in rows2}
        assert match_ids2 == {"M_VALID"}, (
            f"World-damage row must be filtered by silver-derived is_world_damage. "
            f"Got: {rows2}"
        )

    def test_bronze_shaped_source_missing_derived_columns_errors(self):
        """A BRONZE-shaped kill_events source (no is_suicide / is_team_kill columns)
        makes the canonical eligibility predicate error — demonstrating WHY the
        producer must read silver, where these derived columns exist."""
        con = _con()
        # Bronze kill_events lacks is_suicide / is_team_kill (derived in silver).
        con.execute(
            """
CREATE OR REPLACE TEMP VIEW kill_events_bronze AS
SELECT 'M' AS match_id, 1::BIGINT AS map_partition, DATE '2026-06-01' AS match_date,
    NULL AS killer_clan_name, 'ClanB' AS victim_clan_name,
    76561190000000001::BIGINT AS killer_steam_id, 76561190000000002::BIGINT AS victim_steam_id,
    2 AS killer_team_id, 3 AS victim_team_id, 'AK-47' AS weapon
"""
        )
        sql = build_dq_rejected_maps_select_sql(
            source_views={"kill_events": "kill_events_bronze"},
        )
        with pytest.raises(duckdb.Error):
            con.execute(sql).fetchall()


# ---------------------------------------------------------------------------
# (g) Run ordering — dq_rejected_maps MUST execute after all its silver sources
# ---------------------------------------------------------------------------

class TestRunOrdering:
    """Test (g): the resolved run order places dq_rejected_maps LAST (strictly
    after every event entity that produces its silver sources).

    Run order follows config INSERTION order, not registry order. The runner
    force-appends dq_rejected_maps; these tests pin that contract on the pure
    _resolve_entity_run_order helper used by run_pipeline_duckdb."""

    def test_force_last_entity_constant_is_dq_rejected_maps(self):
        assert FORCE_LAST_ENTITY == "dq_rejected_maps"
        assert FORCE_FIRST_ENTITY == "match_metadata"

    def test_dq_rejected_maps_resolved_last_for_all_enabled_entities(self):
        """With every config entity enabled, dq_rejected_maps resolves to the end."""
        config = _config()
        enabled = config.get_enabled_entities()
        assert "dq_rejected_maps" in enabled, "dq_rejected_maps must be enabled in config"

        resolved = _resolve_entity_run_order(list(enabled), enabled, write_output=True)
        assert resolved[-1] == "dq_rejected_maps", (
            f"dq_rejected_maps must run LAST; resolved order tail: {resolved[-3:]}"
        )

    def test_dq_rejected_maps_runs_after_every_source_producing_entity(self):
        """dq_rejected_maps is strictly after each entity that produces one of its
        silver source tables (round/kill/damage/flash/economy/grenade/weapon_fire/
        bomb_events)."""
        config = _config()
        enabled = config.get_enabled_entities()
        resolved = _resolve_entity_run_order(list(enabled), enabled, write_output=True)

        dq_idx = resolved.index("dq_rejected_maps")
        for producing_entity in _DQ_SOURCE_PRODUCING_ENTITIES:
            if producing_entity in resolved:
                assert resolved.index(producing_entity) < dq_idx, (
                    f"{producing_entity} (produces a dq_rejected_maps silver source) "
                    f"must run BEFORE dq_rejected_maps"
                )

    def test_force_append_works_even_when_config_lists_dq_first(self):
        """Robustness: even if config insertion order puts dq_rejected_maps FIRST,
        the resolver moves it to the end. This is the exact P0 regression guard."""
        # Simulate a pathological config order: dq_rejected_maps before its sources.
        pathological = [
            "dq_rejected_maps",
            "kill_events",
            "damage_events",
            "round_events",
            "bomb_events",
        ]
        resolved = _resolve_entity_run_order(
            list(pathological), pathological, write_output=True
        )
        assert resolved[-1] == "dq_rejected_maps"
        assert resolved.index("kill_events") < resolved.index("dq_rejected_maps")
        assert resolved.index("bomb_events") < resolved.index("dq_rejected_maps")

    def test_match_metadata_force_prepended_when_omitted_but_enabled(self):
        """The pre-existing match_metadata-first guarantee is preserved: when
        match_metadata is enabled but absent from the requested list, it is
        force-prepended; dq_rejected_maps is still appended last."""
        requested = ["kill_events", "dq_rejected_maps", "round_events"]
        enabled = ["match_metadata", *requested]
        resolved = _resolve_entity_run_order(list(requested), enabled, write_output=True)
        assert resolved[0] == "match_metadata"
        assert resolved[-1] == "dq_rejected_maps"

    def test_match_metadata_position_unchanged_when_already_present(self):
        """When match_metadata is already in the requested list, it is NOT
        re-prepended (existing behavior); dq_rejected_maps is still appended last."""
        entities = ["kill_events", "dq_rejected_maps", "match_metadata", "round_events"]
        resolved = _resolve_entity_run_order(list(entities), entities, write_output=True)
        # match_metadata stays where it was (no re-prepend); only dq moves to end.
        assert resolved[-1] == "dq_rejected_maps"
        assert resolved == ["kill_events", "match_metadata", "round_events", "dq_rejected_maps"]

    def test_dq_only_request_is_left_in_place(self):
        """If dq_rejected_maps is the ONLY requested entity, it is not reordered
        away (nothing to run after, and force-prepend of match_metadata does not
        apply since it isn't requested and reordering needs >1 entity)."""
        resolved = _resolve_entity_run_order(
            ["dq_rejected_maps"],
            ["dq_rejected_maps", "kill_events"],
            write_output=True,
        )
        assert resolved == ["dq_rejected_maps"]

    def test_ordering_stable_for_non_dq_entities(self):
        """Entities other than the two forced ones keep their relative order."""
        entities = ["kill_events", "damage_events", "flash_events"]
        resolved = _resolve_entity_run_order(list(entities), entities, write_output=True)
        # No forced entity present (match_metadata not enabled in this list, no dq)
        assert resolved == entities


# ---------------------------------------------------------------------------
# (h) Config grain — dedup/merge keys include rejection_reason
# ---------------------------------------------------------------------------

class TestConfigGrainKeys:
    """Test (h): deduplication_keys and merge_keys include rejection_reason, so a
    future second rejection_reason cannot collapse two distinct rejections for the
    same map into one row (silent dataloss guard)."""

    _EXPECTED_KEYS = ["match_id", "map_partition", "match_date", "rejection_reason"]

    def _entity_config(self, config_filename: str):
        config = load_config(str(_PIPELINE_DIR / config_filename))
        return config.get_entity_config("dq_rejected_maps")

    def test_deduplication_keys_include_rejection_reason_config_local(self):
        ec = self._entity_config("config_local.yaml")
        assert ec.deduplication_keys == self._EXPECTED_KEYS

    def test_merge_keys_include_rejection_reason_config_local(self):
        ec = self._entity_config("config_local.yaml")
        assert ec.merge_keys == self._EXPECTED_KEYS

    def test_deduplication_keys_include_rejection_reason_config(self):
        ec = self._entity_config("config.yaml")
        assert ec.deduplication_keys == self._EXPECTED_KEYS

    def test_merge_keys_include_rejection_reason_config(self):
        ec = self._entity_config("config.yaml")
        assert ec.merge_keys == self._EXPECTED_KEYS

    def test_grain_keys_match_output_schema_grain(self):
        """The dedup/merge grain matches the declared output grain
        (match_id, map_partition, match_date, rejection_reason)."""
        for config_filename in ("config.yaml", "config_local.yaml"):
            ec = self._entity_config(config_filename)
            assert set(ec.deduplication_keys) == set(self._EXPECTED_KEYS)
            assert set(ec.merge_keys) == set(self._EXPECTED_KEYS)


# ---------------------------------------------------------------------------
# (g) Verdicts before the write
# ---------------------------------------------------------------------------

class TestVerdictsBeforeTheWrite:
    def test_a_window_run_judges_its_held_rows_before_any_table_is_written(self, tmp_path):
        day = date(2026, 6, 1)
        window = {"match_date_start": day.isoformat(), "match_date_end": day.isoformat()}
        config = make_local_config(tmp_path / "bronze", tmp_path / "silver")
        rounds = pa.table(
            {
                "match_id": pa.array([1, 2, 3], pa.int64()),
                "map_partition": pa.array([1, 1, 80], pa.int64()),
                "match_date": pa.array([day] * 3, pa.date32()),
                "ct_clan_name": ["ClanA", "", "ClanA"],
                "t_clan_name": ["ClanB"] * 3,
                "winner_clan_name": ["ClanB"] * 3,
                "winner_team_id": pa.array([3] * 3, pa.int64()),
                "round_end_reason_name": ["CTWin"] * 3,
            }
        )
        round_events = tmp_path / "silver" / "round_events"

        with open_run_outputs(**window) as outputs:
            outputs.table(
                config.get_silver_table_path("round_events"), owner="round_events", partition_by=["match_date"]
            ).append(rounds)
            DuckDBRejectedMapsPipeline(_con(), config, run_outputs=outputs, **window).run(write_output=True)
            assert not DeltaTable.is_deltatable(str(round_events))  # judged, nothing written yet
            outputs.commit().raise_first()

        verdicts = DeltaTable(str(tmp_path / "silver" / "dq_rejected_maps")).to_pyarrow_table().to_pylist()
        assert {(int(r["match_id"]), r["map_partition"], r["rejection_reason"]) for r in verdicts} == {
            (2, 1, "blank_clan_identity"),
            (3, 80, "partition_out_of_range"),
        }
        written = DeltaTable(str(round_events))
        assert written.version() == 0
        # the blank-clan map keeps its rows, the out-of-range map is not written
        assert {(r["match_id"], r["map_partition"]) for r in written.to_pyarrow_table().to_pylist()} == {
            (1, 1),
            (2, 1),
        }
