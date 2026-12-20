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


def _read(path: str) -> str:
    return (REPO_ROOT / path).read_text(encoding="utf-8")


class IdentityQualityProfilingSqlTests(unittest.TestCase):
    def test_identity_quality_sql_defines_non_blocking_audit_views(self) -> None:
        sql = _read("pipeline/sql/gold_identity_quality_profiling.sql")

        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_quality_summary AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_alias_fragmentation AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_status_distribution AS", sql)
        self.assertIn("'needs_review'", sql)
        self.assertIn("'audit' AS check_mode", sql)
        self.assertNotIn("assert_true(", sql.lower())
        self.assertNotIn("'fail'", sql.lower())

    def test_quality_summary_covers_core_player_and_team_identity_fields(self) -> None:
        sql = _read("pipeline/sql/gold_identity_quality_profiling.sql")

        for table_name in (
            "gold_player_round_stats",
            "gold_match_player_summary",
            "gold_team_round_stats",
            "gold_match_team_summary",
        ):
            self.assertIn(f"main.gold.{table_name}", sql)
            self.assertIn(f"'{table_name}'", sql)

        for field_name in (
            "player_name",
            "player_clan_name",
            "clan_name",
            "player_hltv_id",
            "player_canonical_name",
            "player_team_hltv_id",
            "player_identity_status",
            "team_clan_name",
            "team_hltv_id",
            "team_canonical_name",
            "team_identity_status",
        ):
            self.assertIn(f"'{field_name}'", sql)

        self.assertIn("CONCAT(field_name, '_blank_or_null') AS metric_name", sql)
        self.assertIn("CONCAT(field_name, '_missing') AS metric_name", sql)

    def test_quality_summary_covers_event_combat_and_utility_clan_fields(self) -> None:
        sql = _read("pipeline/sql/gold_identity_quality_profiling.sql")

        for table_name in (
            "gold_objective_events",
            "gold_trades",
            "gold_opening_duels",
            "gold_damage_sources",
            "gold_utility_impact",
            "gold_weapon_usage",
        ):
            self.assertIn(f"main.gold.{table_name}", sql)
            self.assertIn(f"'{table_name}'", sql)

        for field_name in (
            "planting_clan_name_when_plant_attempted",
            "defusing_clan_name_when_defuse_attempted",
            "traded_player_clan_name",
            "original_killer_clan_name",
            "trade_killer_clan_name",
            "opening_killer_clan_name",
            "opening_victim_clan_name",
            "player_clan_name",
            "opening_killer_hltv_id",
            "opening_victim_hltv_id",
            "player_hltv_id",
        ):
            self.assertIn(f"'{field_name}'", sql)

        self.assertIn("COALESCE(plant_attempts, 0) > 0", sql)
        self.assertIn("COALESCE(defuse_attempts, 0) > 0", sql)

    def test_quality_summary_flags_side_clan_mismatch_risk_without_blocking(self) -> None:
        sql = _read("pipeline/sql/gold_identity_quality_profiling.sql")

        self.assertIn("CONCAT(field_name, '_contains_side_label') AS metric_name", sql)
        self.assertIn("CONCAT(field_name, '_side_has_multiple_clans_per_map') AS metric_name", sql)
        self.assertIn("side_clan_groups AS (", sql)
        self.assertIn("COUNT(DISTINCT NULLIF(TRIM(field_value), '')) AS distinct_clan_names", sql)
        for side_label in ("'T'", "'CT'", "'TERRORIST'", "'COUNTER-TERRORIST'"):
            self.assertIn(side_label, sql)

    def test_alias_fragmentation_profiles_canonical_ids_and_unresolved_rows(self) -> None:
        sql = _read("pipeline/sql/gold_identity_quality_profiling.sql")
        fragment_sql = sql.split(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_alias_fragmentation AS",
            1,
        )[1].split(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_status_distribution AS",
            1,
        )[0]

        self.assertIn("CAST(player_hltv_id AS varchar) AS canonical_id", fragment_sql)
        self.assertIn("CAST(team_hltv_id AS varchar), CAST(team_canonical_name AS varchar)", fragment_sql)
        self.assertIn("COUNT(DISTINCT raw_name) AS raw_name_alias_count", fragment_sql)
        self.assertIn("COUNT(DISTINCT raw_clan_name) AS raw_clan_alias_count", fragment_sql)
        self.assertIn("SUM(CASE WHEN canonical_id IS NULL THEN 1 ELSE 0 END) AS unresolved_rows", fragment_sql)
        self.assertIn("'needs_resolution'", fragment_sql)
        self.assertIn("raw_name_example_min", fragment_sql)
        self.assertIn("raw_clan_example_max", fragment_sql)

    def test_identity_status_distribution_covers_core_player_and_team_marts(self) -> None:
        sql = _read("pipeline/sql/gold_identity_quality_profiling.sql")
        status_sql = sql.split(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_status_distribution AS",
            1,
        )[1]

        for table_name in (
            "gold_player_round_stats",
            "gold_match_player_summary",
            "gold_team_round_stats",
            "gold_match_team_summary",
        ):
            self.assertIn(f"'{table_name}'", status_sql)

        self.assertIn("player_identity_status", status_sql)
        self.assertIn("team_identity_status", status_sql)
        self.assertIn("'missing_identity_status'", status_sql)
        self.assertIn("status_rate", status_sql)

    def test_powerbi_identity_views_keep_raw_audit_aliases(self) -> None:
        sql = _read("gold_powerbi_views.sql")

        self.assertIn("CAST(COALESCE(player_canonical_name, player_name) AS varchar) AS player_name", sql)
        self.assertIn("CAST(player_name AS varchar) AS player_raw_name", sql)
        self.assertIn("CAST(COALESCE(team_canonical_name, team_clan_name) AS varchar) AS team_name", sql)
        self.assertIn("CAST(team_clan_name AS varchar) AS team_raw_clan_name", sql)

    def test_runbooks_document_identity_quality_profiling_workflow(self) -> None:
        telemetry_doc = _read("pipeline/RUN_TELEMETRY_QUERIES.md")
        contract_doc = _read("pipeline/POWERBI_SEMANTIC_CONTRACTS.md")

        for doc in (telemetry_doc, contract_doc):
            self.assertIn("gold_identity_quality_profiling.sql", doc)
            self.assertIn("v_identity_quality_summary", doc)
            self.assertIn("v_identity_alias_fragmentation", doc)
            self.assertIn("v_identity_status_distribution", doc)


if __name__ == "__main__":
    unittest.main()
