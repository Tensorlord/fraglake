"""This module's assertions are text/regex checks over raw SQL file text, not executed
SQL -- a deliberate CI-safe tradeoff whose ceiling is that it cannot catch
semantic/behavioral SQL errors, since exercising the SQL against a live engine is out
of scope here; see gold/tests/test_gold_incremental_contract.py:1-39 for the fuller
rationale.
"""

from __future__ import annotations

from pathlib import Path
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]


def _read_sql(path: str) -> str:
    return (REPO_ROOT / path).read_text(encoding="utf-8")


def _read_py_model(model_name: str) -> str:
    """Read a DuckDB Python model's source (models/marts/gold/<name>.py)."""
    return (REPO_ROOT / "models" / "marts" / "gold" / f"{model_name}.py").read_text(encoding="utf-8")


class MatchSummarySqlContractTests(unittest.TestCase):
    def test_gold_composite_unique_keys_declares_match_team_identity_stint_grain(self) -> None:
        sql = _read_sql("tests/gold/gold_composite_unique_keys.sql")

        self.assertIn(
            "{'model': 'gold_match_team_summary', 'columns': ['match_id', 'map_partition', "
            "'team_identity_key', 'side_stint_number', 'team_side']}",
            sql,
        )
        self.assertNotIn(
            "{'model': 'gold_match_team_summary', 'columns': ['match_id', 'map_partition', 'team_id']}",
            sql,
        )

    def test_match_team_summary_schema_documents_identity_stint_grain(self) -> None:
        schema_text = _read_sql("models/marts/gold/schema_match_summary.yml")

        self.assertIn(
            "Grain is one row per match_id, map_partition, team_identity_key, "
            "side_stint_number, and team_side.",
            schema_text,
        )
        self.assertIn(
            "Observed parser side-slot/team identifier retained for compatibility; "
            "this is not the gold_match_team_summary uniqueness contract.",
            schema_text,
        )

    def test_match_player_summary_dbt_model_uses_gold_refs_and_select_only_sql(self) -> None:
        sql = _read_py_model("gold_match_player_summary")
        upper_sql = sql.upper()

        # Converted to a dbt Python model. materialized="table" +
        # write_gold_delta() window-overwrite (via DBT_WINDOW_*_DATE env vars) replaces
        # the earlier incremental-append + is_incremental()-guarded pre_hook DELETE +
        # exceptions.raise_compiler_error date-only guard. Upstream gold marts are now
        # declared via dbt.ref(...) Python calls, not Jinja {{ ref() }} tags.
        self.assertIn('dbt.config(materialized="table"', sql)
        self.assertIn("gold_match_player_summary", sql)
        self.assertIn('dbt.ref("gold_player_round_stats")', sql)
        self.assertIn('dbt.ref("gold_team_round_stats")', sql)
        self.assertIn('dbt.ref("gold_utility_impact")', sql)
        self.assertIn("prl.player_steam_id", sql)
        self.assertNotIn("MAX(pr.player_team) AS player_team", sql)
        self.assertNotIn("MAX(pr.player_side) AS player_side", sql)
        self.assertNotIn("prl.player_side", sql)
        self.assertIn("MAX(pr.player_hltv_id) AS player_hltv_id", sql)
        self.assertIn("MAX(pr.player_canonical_name) AS player_canonical_name", sql)
        self.assertIn("MAX(pr.player_team_hltv_id) AS player_team_hltv_id", sql)
        self.assertIn("MAX(pr.player_identity_status) AS player_identity_status", sql)
        self.assertIn("prl.player_hltv_id", sql)
        self.assertIn("prl.player_canonical_name", sql)
        self.assertIn("MAX(pr.player_clan_name) AS player_clan_name", sql)
        self.assertIn("team_damage_taken", sql)
        # DuckDB dialect: aggregate is now explicitly cast (CAST(SUM(...) AS BIGINT))
        # for stable output schema; the summed-from-player-rounds intent is unchanged.
        self.assertIn("CAST(SUM(pr.team_damage_taken) AS BIGINT) AS team_damage_taken", sql)
        self.assertIn("opening_duel_success_rate", sql)
        self.assertIn("multikill_round_rate", sql)
        self.assertIn("CAST(prl.damage_dealt AS DOUBLE)", sql)
        self.assertIn("CAST(prl.kast_rounds AS DOUBLE)", sql)
        self.assertIn("CAST(prl.kills AS DOUBLE)", sql)
        self.assertIn("CAST(prl.opening_kills AS DOUBLE)", sql)
        self.assertIn("CAST(0.0 AS DOUBLE)", sql)
        self.assertNotIn("* 1.0", sql)
        self.assertNotIn("CREATE OR REPLACE", upper_sql)
        self.assertNotIn("CREATE TABLE", upper_sql)
        self.assertNotIn("USING DELTA", upper_sql)
        self.assertNotIn("MERGE INTO", upper_sql)
        self.assertNotIn("ASSERT_TRUE", upper_sql)
        self.assertNotIn("MAIN.GOLD.", upper_sql)
        self.assertNotIn("MAIN.SILVER.", upper_sql)

    def test_match_team_summary_dbt_model_uses_gold_refs_and_select_only_sql(self) -> None:
        sql = _read_py_model("gold_match_team_summary")
        upper_sql = sql.upper()

        # Converted to a dbt Python model. materialized="table" +
        # write_gold_delta() window-overwrite (via DBT_WINDOW_*_DATE env vars) replaces
        # the earlier incremental-append + is_incremental()-guarded pre_hook DELETE +
        # exceptions.raise_compiler_error date-only guard. Upstream gold marts are now
        # declared via dbt.ref(...) Python calls, not Jinja {{ ref() }} tags.
        self.assertIn('dbt.config(materialized="table"', sql)
        self.assertIn("gold_match_team_summary", sql)
        self.assertIn('dbt.ref("gold_team_round_stats")', sql)
        self.assertIn('dbt.ref("gold_opening_duels")', sql)
        self.assertIn('dbt.ref("gold_objective_events")', sql)
        self.assertIn("LAG(tr.team_side) OVER", sql)
        self.assertIn("SUM(scr.side_change_flag) OVER", sql)
        self.assertIn("trl.team_identity_key", sql)
        self.assertIn("trl.team_hltv_id", sql)
        self.assertIn("trl.team_canonical_name", sql)
        self.assertIn("trl.team_identity_status", sql)
        self.assertIn("objective_rounds AS (", sql)
        self.assertIn("WHEN COALESCE(obj.successful_plants, 0) > 0 THEN sr.plants", sql)
        self.assertIn("WHEN COALESCE(obj.defuse_attempts, 0) > 0 THEN sr.defuse_attempts", sql)
        self.assertIn("WHEN COALESCE(obj.successful_defuses, 0) > 0 THEN sr.successful_defuses", sql)
        self.assertIn("trl.team_id", sql)
        self.assertIn("trl.team_side", sql)
        self.assertIn("trl.team_clan_name", sql)
        self.assertIn("trl.side_stint_number", sql)
        self.assertIn("trl.start_round_num", sql)
        self.assertIn("trl.end_round_num", sql)
        self.assertIn("opening_kills_from_events", sql)
        self.assertIn("opening_kill_conversion_rate", sql)
        self.assertIn("defuse_success_rate", sql)
        self.assertIn("CAST(trl.rounds_won AS DOUBLE)", sql)
        self.assertIn("CAST(trl.trade_kills AS DOUBLE)", sql)
        self.assertIn("CAST(trl.rounds_won_after_opening_kill AS DOUBLE)", sql)
        self.assertIn("CAST(trl.successful_defuses AS DOUBLE)", sql)
        self.assertIn("CAST(0.0 AS DOUBLE)", sql)
        self.assertNotIn("* 1.0", sql)
        self.assertNotIn("MAX(tr.team_clan_name)", sql)
        self.assertIn("MAX(sr.team_clan_name) AS team_clan_name", sql)
        self.assertIn("CONCAT('hltv:', CAST(tr.team_hltv_id AS varchar))", sql)
        self.assertNotIn("THEN team1_hltv_id", sql)
        self.assertNotIn("THEN team2_hltv_id", sql)
        self.assertNotIn("CREATE OR REPLACE", upper_sql)
        self.assertNotIn("CREATE TABLE", upper_sql)
        self.assertNotIn("USING DELTA", upper_sql)
        self.assertNotIn("MERGE INTO", upper_sql)
        self.assertNotIn("ASSERT_TRUE", upper_sql)
        self.assertNotIn("MAIN.GOLD.", upper_sql)
        self.assertNotIn("MAIN.SILVER.", upper_sql)


if __name__ == "__main__":
    unittest.main()
