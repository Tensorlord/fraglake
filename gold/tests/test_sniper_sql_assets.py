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
SNIPER_SQL_DIR = REPO_ROOT / "gold_tables/sniper_features"


class SniperSqlAssetTests(unittest.TestCase):
    def test_sniper_sql_assets_use_governed_schema_and_standard_sources(self) -> None:
        sql_files = sorted(SNIPER_SQL_DIR.glob("*.sql"))
        self.assertGreaterEqual(len(sql_files), 6)

        for sql_file in sql_files:
            sql = sql_file.read_text(encoding="utf-8")
            normalized = sql.lower()

            self.assertRegex(
                sql,
                r"(?im)^CREATE\s+OR\s+REPLACE\s+VIEW\s+main\.gold_ml\.gold_sniper_[a-z0-9_]+\s+AS",
                msg=f"Expected governed target view in {sql_file}",
            )
            self.assertNotRegex(sql, r"(?i)\bTEMP\s+VIEW\b", msg=f"TEMP VIEW found in {sql_file}")
            self.assertNotIn("delta.silver", normalized, msg=f"delta.silver reference found in {sql_file}")
            self.assertIn("main.silver", normalized, msg=f"main.silver reference missing in {sql_file}")
            self.assertNotRegex(
                sql,
                r"(?i)\b(from|join)\s+gold_sniper_[a-z0-9_]+\b",
                msg=f"Unqualified sniper dependency found in {sql_file}",
            )

    def test_map_specific_asset_uses_canonical_name(self) -> None:
        sql = (
            SNIPER_SQL_DIR / "gold_sniper_map_specific_form_prev_maps.sql"
        ).read_text(encoding="utf-8")

        self.assertIn(
            "CREATE OR REPLACE VIEW main.gold_ml.gold_sniper_map_specific_form_prev_maps AS",
            sql,
        )
        self.assertNotIn("gold_sniper_map_specific_form_prev_maps_silver AS", sql)

    def test_pipeline_registry_uses_canonical_map_specific_model_name(self) -> None:
        config_text = (REPO_ROOT / "pipeline/config_local.yaml").read_text(encoding="utf-8")

        self.assertIn("name: gold_sniper_map_specific_form_prev_maps", config_text)
        self.assertNotIn("name: gold_sniper_map_specific_form_prev_maps_silver", config_text)


if __name__ == "__main__":
    unittest.main()
