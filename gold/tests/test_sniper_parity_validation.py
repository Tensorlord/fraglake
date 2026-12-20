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


class SniperParityValidationTests(unittest.TestCase):
    def test_parity_sql_defines_expected_views_and_legacy_governed_sources(self) -> None:
        sql = _read("pipeline/sql/sniper_feature_parity_validation.sql")

        self.assertIn(
            "CREATE OR REPLACE VIEW main.gold_ml.v_sniper_schema_parity_checks AS",
            sql,
        )
        self.assertIn(
            "CREATE OR REPLACE VIEW main.gold_ml.v_sniper_metric_parity_checks AS",
            sql,
        )
        self.assertIn(
            "CREATE OR REPLACE VIEW main.gold_ml.v_sniper_parity_validation_summary AS",
            sql,
        )
        self.assertIn("main.information_schema.columns", sql)
        self.assertIn("main.silver.gold_sniper_recent_form_l5_maps", sql)
        self.assertIn("main.gold_ml.gold_sniper_recent_form_l5_maps", sql)
        self.assertIn("DATE '2026-02-01' AS validation_start_date", sql)
        self.assertIn("DATE '2026-02-29' AS validation_end_date", sql)

        for view_name in (
            "gold_sniper_awp_acquired_in_or_after_freeze",
            "gold_sniper_had_awp_round_start",
            "gold_sniper_map_specific_form_prev_maps",
            "gold_sniper_recent_form_l5_maps",
            "gold_sniper_role_share_prev_maps",
            "gold_sniper_team_economy_prev_maps",
        ):
            self.assertIn(f"'{view_name}'", sql)

    def test_reconciliation_doc_includes_signoff_drift_categories_and_timeline(self) -> None:
        doc = _read("pipeline/SNIPER_PARITY_RECONCILIATION.md")

        self.assertIn("## Sign-Off Criteria", doc)
        self.assertIn("## Drift Triage Categories", doc)
        self.assertIn("bug", doc)
        self.assertIn("expected correction", doc)
        self.assertIn("source data issue", doc)
        self.assertIn("March 15, 2026", doc)
        self.assertIn("April 15, 2026", doc)
        self.assertIn("May 31, 2026", doc)

    def test_sniper_consumer_contract_columns_exist_in_governed_sql_assets(self) -> None:
        contracts = {
            "gold_tables/sniper_features/gold_sniper_recent_form_l5_maps.sql": (
                "match_id",
                "map_partition",
                "player_steam_id",
                "recent_awp_kills_per_opportunity_prev_maps",
                "awp_kills_prev_maps",
                "awp_opportunity_rounds_prev_maps",
            ),
            "gold_tables/sniper_features/gold_sniper_map_specific_form_prev_maps.sql": (
                "match_id",
                "map_partition",
                "player_steam_id",
                "global_awp_kpo_prev_maps",
                "player_awp_kpo_same_map_prev_maps",
                "effective_map_specific_awp_kpo_prev_maps",
                "awp_kills_map",
                "awp_opportunity_rounds_map",
            ),
            "gold_tables/sniper_features/gold_sniper_team_economy_prev_maps.sql": (
                "match_id",
                "map_partition",
                "player_steam_id",
                "avg_equipment_delta_prev_maps",
                "own_full_buy_rate_prev_maps",
                "enemy_full_buy_rate_prev_maps",
                "econ_advantage_rate_prev_maps",
            ),
            "gold_tables/sniper_features/gold_sniper_role_share_prev_maps.sql": (
                "match_id",
                "map_partition",
                "player_steam_id",
                "player_awp_opportunity_share_prev_maps",
                "player_awp_kill_share_prev_maps",
            ),
        }

        for path, required_columns in contracts.items():
            sql = _read(path)
            for col in required_columns:
                self.assertRegex(
                    sql,
                    rf"(?i)\b{re.escape(col)}\b",
                    msg=f"Missing compatibility column `{col}` in {path}",
                )

    def test_legacy_notebook_still_references_canonical_governed_view_names(self) -> None:
        """Contract for a LEGACY, non-executing reference notebook.

        `notebooks/sniper_simple_poisson_nb_experiments.py` is a legacy
        Databricks/Spark notebook (see its top-of-file banner) that cannot
        run today — the active stack is DuckDB/Trino and there is no
        surviving Databricks workspace. This test does NOT assert that the
        notebook is a live consumer of these views; it only guards that the
        governed view names documented in the legacy reference file stay in
        sync with the current names defined under
        gold/gold_tables/sniper_features/, so the archived notebook remains
        useful as historical documentation instead of silently drifting.
        """
        notebook_text = _read("notebooks/sniper_simple_poisson_nb_experiments.py")

        for view_name in (
            "gold_sniper_recent_form_l5_maps",
            "gold_sniper_team_economy_prev_maps",
            "gold_sniper_role_share_prev_maps",
            "gold_sniper_map_specific_form_prev_maps",
        ):
            self.assertIn(view_name, notebook_text)

        self.assertNotIn("gold_sniper_map_specific_form_prev_maps_silver", notebook_text)


if __name__ == "__main__":
    unittest.main()

