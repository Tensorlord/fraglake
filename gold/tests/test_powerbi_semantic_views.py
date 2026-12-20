"""This module's assertions are text/regex checks over raw SQL file text, not executed
SQL -- a deliberate CI-safe tradeoff whose ceiling is that it cannot catch
semantic/behavioral SQL errors, since exercising the SQL against a live engine is out
of scope here; see gold/tests/test_gold_incremental_contract.py:1-39 for the fuller
rationale.
"""

from __future__ import annotations

from pathlib import Path
import re
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]


def _read(path: str) -> str:
    return (REPO_ROOT / path).read_text(encoding="utf-8")


class PowerBiSemanticViewContractTests(unittest.TestCase):
    def test_powerbi_views_are_thin_and_governed_schema_only(self) -> None:
        sql = _read("gold_powerbi_views.sql")

        self.assertIn("CREATE SCHEMA IF NOT EXISTS main.gold_powerbi", sql)
        self.assertNotRegex(sql, r"(?i)\bmain\.silver\.")
        self.assertNotRegex(sql, r"(?i)\bSELECT\s+\*")
        self.assertNotRegex(sql, r"(?i)\bmain\.gold_ml\.")

        for view_name in (
            "v_dim_match",
            "v_match_team_summary",
            "v_match_player_summary",
            "v_team_round_stats",
            "v_player_round_stats",
            "v_player_position_samples",
            "v_player_position_samples_wide",
            "v_player_position_tendencies",
            "v_opening_duels",
            "v_objective_events",
            "v_economy_round",
            "v_utility_impact",
        ):
            self.assertIn(f"CREATE OR REPLACE VIEW main.gold_powerbi.{view_name} AS", sql)

        self.assertNotIn("v_sniper_player_map_features", sql)
        self.assertNotIn("v_sniper_feature_freshness", sql)

    def test_optional_sniper_views_are_split_from_core_powerbi_deploy(self) -> None:
        sql = _read("gold_powerbi_sniper_views.sql")

        self.assertRegex(sql, r"(?i)\bmain\.gold_ml\.")
        self.assertIn(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_player_map_features AS",
            sql,
        )
        self.assertIn(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_feature_freshness AS",
            sql,
        )

    def test_contract_columns_are_explicitly_aliased(self) -> None:
        sql = _read("gold_powerbi_views.sql")

        required_aliases = (
            "match_id",
            "map_partition",
            "match_date",
            "match_datetime",
            "map_name",
            "team_name",
            "team_raw_clan_name",
            "team_canonical_name",
            "team_identity_status",
            "team_id",
            "player_steam_id",
            "player_hltv_id",
            "player_raw_name",
            "player_canonical_name",
            "player_identity_status",
            "round_num",
            "buy_type",
            "round_win_rate",
            "opening_duel_success_rate",
            "objective_outcome",
            "total_utility_actions",
            "sample_offset_seconds",
            "player_last_place_name",
            "place_10s",
            "place_25s",
            "place_40s",
            "path_label",
            "place_sample_share",
            "opening_killer_last_place_name",
            "opening_victim_last_place_name",
        )

        for alias in required_aliases:
            self.assertRegex(
                sql,
                rf"(?i)\bAS\s+{re.escape(alias)}\b",
                msg=f"Expected explicit alias `{alias}` in gold_powerbi_views.sql",
            )

        optional_sql = _read("gold_powerbi_sniper_views.sql")
        for alias in ("has_recent_form_features", "feature_view"):
            self.assertRegex(
                optional_sql,
                rf"(?i)\bAS\s+{re.escape(alias)}\b",
                msg=f"Expected explicit alias `{alias}` in gold_powerbi_sniper_views.sql",
            )

    def test_identity_views_prefer_canonical_display_names_and_keep_raw_aliases(self) -> None:
        sql = _read("gold_powerbi_views.sql")

        self.assertIn("CAST(COALESCE(player_canonical_name, player_name) AS varchar) AS player_name", sql)
        self.assertIn("CAST(player_name AS varchar) AS player_raw_name", sql)
        self.assertIn("CAST(player_hltv_id AS INT) AS player_hltv_id", sql)
        self.assertIn("CAST(player_team_hltv_id AS INT) AS player_team_hltv_id", sql)
        self.assertIn("CAST(player_identity_status AS varchar) AS player_identity_status", sql)
        self.assertIn("CAST(COALESCE(team_canonical_name, team_clan_name) AS varchar) AS team_name", sql)
        self.assertIn("CAST(team_clan_name AS varchar) AS team_raw_clan_name", sql)
        self.assertIn("CAST(team_hltv_id AS INT) AS team_hltv_id", sql)
        self.assertIn("CAST(team_identity_status AS varchar) AS team_identity_status", sql)

    def test_position_views_use_gold_facts_and_expose_path_shapes(self) -> None:
        sql = _read("gold_powerbi_views.sql")

        self.assertIn("FROM main.gold.gold_player_position_samples pos", sql)
        self.assertIn("LEFT JOIN main.gold.gold_player_round_stats prs", sql)
        self.assertIn("LEFT JOIN main.gold.gold_team_round_stats trs", sql)
        self.assertNotIn("main.silver.player_states", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_player_position_samples AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_player_position_samples_wide AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_player_position_tendencies AS", sql)
        self.assertIn("MAX(CASE WHEN sample_offset_seconds = 10 THEN player_last_place_name END) AS place_10s", sql)
        self.assertIn("MAX(CASE WHEN sample_offset_seconds = 25 THEN player_last_place_name END) AS place_25s", sql)
        self.assertIn("MAX(CASE WHEN sample_offset_seconds = 40 THEN player_last_place_name END) AS place_40s", sql)
        self.assertIn("CAST(opening_killer_last_place_name AS varchar) AS opening_killer_last_place_name", sql)
        self.assertIn("CAST(opening_victim_last_place_name AS varchar) AS opening_victim_last_place_name", sql)

    def test_contract_validation_sql_detects_schema_drift_categories(self) -> None:
        sql = _read("pipeline/sql/powerbi_semantic_contract_validation.sql")

        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_contract_column_drift AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_rejected_map_leakage AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_position_sample_quality AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_coverage_report AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_contract_validation_summary AS", sql)
        self.assertIn("main.information_schema.columns", sql)
        self.assertIn("main.logs.gold_rejected_maps", sql)
        self.assertIn("main.gold_v2.fact_position_sample", sql)
        self.assertIn("'rejected_map_leakage'", sql)
        self.assertIn("TRIM(COALESCE(player_last_place_name, '')) = ''", sql)
        self.assertIn("sample_offset_seconds NOT IN (10, 25, 40)", sql)
        self.assertIn("COUNT(*) - 1 AS issue_count", sql)
        self.assertIn("avm.match_id = rm.match_id", sql)
        self.assertIn("avm.map_partition = rm.map_partition", sql)
        self.assertNotIn("main.silver.player_states", sql)
        self.assertNotIn("main.gold_ml", sql)
        self.assertNotIn("v_sniper_player_map_features", sql)
        self.assertNotIn("v_sniper_feature_freshness", sql)

        for drift_type in (
            "missing_expected_column",
            "unexpected_column",
            "data_type_mismatch",
            "rejected_map_leakage",
            "blank_player_last_place_name",
            "duplicate_position_sample_grain",
            "invalid_position_sample_offset",
        ):
            self.assertIn(f"'{drift_type}'", sql)

        for view_name in (
            "fact_opening_duel",
            "fact_clutch",
            "fact_pistol_followup",
            "fact_position_sample",
            "fact_trade",
            "fact_map_outcome",
            "fact_match_player",
            "fact_match_team",
            "fact_economy_round",
            "dim_team_identity",
            "dim_player_identity",
        ):
            self.assertIn(f"'{view_name}'", sql)

        # Tables whose schema is owned by the catalog manifests are not contracted here.
        for retired in ("fact_weapon_usage", "fact_team_round", "fact_player_round"):
            self.assertNotIn(f"'{retired}'", sql)
            self.assertNotIn(f"main.gold_v2.{retired}", sql)

    def test_core_rejected_map_validation_has_no_optional_sniper_dependency(self) -> None:
        validation_sql = _read("pipeline/sql/powerbi_semantic_contract_validation.sql")
        leakage_sql = validation_sql.split(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_rejected_map_leakage AS",
            1,
        )[1].split(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_contract_validation_summary AS",
            1,
        )[0]

        self.assertNotRegex(leakage_sql, r"(?i)\bmain\.gold_ml\.")
        self.assertNotIn("v_sniper_player_map_features", leakage_sql)
        self.assertIn("main.gold_v2.fact_match_team", leakage_sql)
        self.assertIn("main.gold_v2.fact_position_sample", leakage_sql)
        self.assertIn("main.gold_v2.fact_match_player", leakage_sql)
        self.assertIn("main.gold_v2.dim_team_identity", leakage_sql)
        self.assertIn("main.gold_v2.dim_player_identity", leakage_sql)

    def test_powerbi_sql_uses_trino_string_type(self) -> None:
        for path in (
            "gold_powerbi_views.sql",
            "gold_powerbi_sniper_views.sql",
            "pipeline/sql/powerbi_semantic_contract_validation.sql",
        ):
            with self.subTest(path=path):
                sql = _read(path)
                self.assertNotRegex(sql, r"(?i)\bCAST\([^)]*\s+AS\s+STRING\b")
                self.assertNotRegex(sql, r"'STRING'")
                self.assertRegex(sql, r"(?i)\bAS\s+varchar\b")

    def test_representative_queries_use_gold_powerbi_views(self) -> None:
        sql = _read("pipeline/sql/powerbi_representative_queries.sql")

        self.assertNotRegex(sql, r"(?i)\bmain\.silver\.")
        self.assertNotRegex(sql, r"(?i)\bmain\.gold\.")
        self.assertIn("team_kpi_board", sql)
        self.assertIn("player_performance_page", sql)
        self.assertIn("economy_outcome_trend", sql)
        self.assertIn("opening_duel_impact", sql)
        self.assertIn("position_side_occupancy", sql)
        self.assertIn("position_path_strings", sql)
        self.assertIn("objective_outcome_trend", sql)
        self.assertIn("Rejected-map leakage monitor", sql)
        self.assertIn("scoped_matches", sql)
        self.assertIn("v_semantic_rejected_map_leakage", sql)
        self.assertIn("mps.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'", sql)
        self.assertIn("od.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'", sql)
        self.assertIn("pps.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'", sql)
        self.assertIn("pps.player_team IN ('CT', 'T')", sql)
        self.assertIn("pps.sample_offset_seconds IN (10, 25, 40)", sql)
        self.assertIn("ppsw.match_date = DATE '2026-03-15'", sql)
        self.assertIn("ppsw.map_name = 'dust'", sql)
        self.assertIn("oe.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'", sql)

        for view_name in (
            "v_dim_match",
            "v_match_team_summary",
            "v_match_player_summary",
            "v_team_round_stats",
            "v_economy_round",
            "v_opening_duels",
            "v_player_position_samples",
            "v_player_position_samples_wide",
            "v_objective_events",
            "v_sniper_player_map_features",
            "v_sniper_feature_freshness",
        ):
            self.assertIn(f"main.gold_powerbi.{view_name}", sql)

    def test_performance_slo_sql_defines_query_and_regression_views(self) -> None:
        sql = _read("pipeline/sql/powerbi_performance_slo_validation.sql")

        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_powerbi_query_performance_slo AS", sql)
        self.assertIn(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_powerbi_model_performance_regressions AS",
            sql,
        )
        self.assertIn("main.logs.gold_powerbi_query_benchmarks", sql)
        self.assertIn("main.logs.gold_pipeline_model_runs", sql)
        self.assertIn("0.70", sql)
        self.assertIn("0.95", sql)
        self.assertIn("'gold_match_team_summary'", sql)
        self.assertIn("'gold_match_player_summary'", sql)

    def test_performance_slo_sql_no_longer_defines_retired_freshness_view(self) -> None:
        # v_powerbi_freshness_slo_status read main.logs.gold_pipeline_runs,
        # a Trino control-plane table retired when the build moved to dbt + DuckDB, with no
        # live replacement table. Deploying the old CREATE VIEW would fail
        # (source table does not exist), so the view was dropped outright.
        sql = _read("pipeline/sql/powerbi_performance_slo_validation.sql")

        self.assertNotIn(
            "CREATE OR REPLACE VIEW main.gold_powerbi.v_powerbi_freshness_slo_status", sql
        )
        self.assertNotIn("FROM main.logs.gold_pipeline_runs", sql)

    def test_performance_runbook_contains_slo_and_incident_guidance(self) -> None:
        doc = _read("pipeline/POWERBI_PERFORMANCE_SLO.md")

        self.assertIn("## SLO Definitions", doc)
        self.assertIn("## Benchmark Workflow", doc)
        self.assertIn("## Operational Incident Playbook", doc)
        self.assertIn("Freshness SLO", doc)
        self.assertIn("Query performance SLO", doc)
        self.assertIn("Tradeoffs", doc)
        self.assertIn("120", doc)
        self.assertIn("95%", doc)

    def test_contract_doc_defines_deprecation_policy_and_ownership(self) -> None:
        doc = _read("pipeline/POWERBI_SEMANTIC_CONTRACTS.md")

        self.assertIn("## Ownership", doc)
        self.assertIn("## Refresh Assumptions", doc)
        self.assertIn("## Deprecation Policy", doc)
        self.assertIn("two release cycles", doc)
        self.assertIn("backward compatibility", doc.lower())
        self.assertIn("powerbi_performance_slo_validation.sql", doc)
        self.assertIn("POWERBI_PERFORMANCE_SLO.md", doc)
        self.assertIn("## Sniper-Derived Semantics", doc)
        self.assertIn("## Sniper Refresh and Freshness Expectations", doc)
        self.assertIn("## Rollback Strategy", doc)

    def test_sniper_semantic_validation_sql_defines_join_and_performance_checks(self) -> None:
        sql = _read("pipeline/sql/powerbi_sniper_semantic_validation.sql")

        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_semantic_join_integrity AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_semantic_feature_coverage AS", sql)
        self.assertIn("CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_semantic_validation_summary AS", sql)
        self.assertIn("row_multiplier", sql)
        self.assertIn("duplicate_key_rows", sql)
        self.assertIn("<= 1.02", sql)


if __name__ == "__main__":
    unittest.main()
