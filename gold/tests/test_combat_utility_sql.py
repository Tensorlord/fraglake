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
    """Read a DuckDB Python model's source (the whole .py file).

    Terminal gold marts were converted from dbt-native Jinja .sql models to dbt
    Python models (models/marts/gold/<name>.py) during the migration; the
    original .sql files are preserved as <name>.sql.disabled for reference.
    Content assertions that used to run against the .sql text now run against
    the .py source, which embeds the same SQL body in an f-string and uses
    dbt.ref(...) Python calls instead of Jinja {{ ref(...) }} tags.
    """
    return (REPO_ROOT / "models" / "marts" / "gold" / f"{model_name}.py").read_text(encoding="utf-8")


class CombatUtilitySqlContractTests(unittest.TestCase):
    def _assert_py_mart_contract(self, sql: str, *, allow_intermediate_round_ref: bool = False) -> None:
        # Terminal marts are now dbt Python models (materialized="table"
        # via dbt.config(...)) that build an Arrow table and write it to Delta. They are
        # inherently SELECT-only (no CREATE/MERGE DDL) — the write is delegated to
        # write_gold_delta(). Dependencies are declared with dbt.ref(...) Python calls.
        self.assertIn('dbt.config(materialized="table"', sql)
        # Gold marts must reference stg_silver_round_events directly OR via an intermediate helper
        # model that carries the round-scope/rejected-maps contract (e.g. gold_clutch_events_base_rounds).
        if not allow_intermediate_round_ref:
            self.assertIn('dbt.ref("stg_silver_round_events")', sql)
        # No Jinja source() reads and no raw main.silver.* table references — everything
        # comes through dbt.ref(...) staged relations registered as DuckDB views.
        self.assertNotIn("source(", sql)
        self.assertNotIn("main.silver", sql)
        # No Trino incremental-merge DDL survives in the Python model body.
        self.assertNotIn("CREATE OR REPLACE", sql)
        self.assertNotIn("CREATE TABLE", sql)
        self.assertNotIn("MERGE INTO", sql)
        self.assertNotIn("LEFT ANTI JOIN", sql)
        self.assertNotIn("assert_true(", sql)
        self.assertNotIn("INITCAP", sql.upper())

    def test_dbt_damage_sources_uses_staged_refs_and_select_only_sql(self) -> None:
        sql = _read_py_model("gold_damage_sources")

        self._assert_py_mart_contract(sql)
        self.assertIn('dbt.ref("stg_silver_damage_events")', sql)
        self.assertIn("damage_rank", sql)
        self.assertIn("weapon_class_name", sql)
        self.assertIn("de.attacker_clan_name AS player_clan_name", sql)
        self.assertIn("pp.player_team AS player_side", sql)
        self.assertNotIn("pp.player_team,\n", sql)

    def test_dbt_utility_impact_uses_staged_refs_and_preserves_metrics(self) -> None:
        sql = _read_py_model("gold_utility_impact")

        self._assert_py_mart_contract(sql)
        self.assertIn('dbt.ref("stg_silver_flash_events")', sql)
        self.assertIn('dbt.ref("stg_silver_grenade_events")', sql)
        self.assertIn('dbt.ref("stg_silver_damage_events")', sql)
        self.assertIn('dbt.ref("stg_silver_kill_events")', sql)
        self.assertIn("flash_assists", sql)
        self.assertIn("fe.flasher_clan_name AS player_clan_name", sql)
        self.assertIn("ge.thrower_clan_name AS player_clan_name", sql)
        self.assertIn("MAX(de.attacker_clan_name) AS player_clan_name", sql)
        self.assertIn("CAST(NULL AS varchar) AS player_clan_name", sql)
        self.assertIn("pp.player_team AS player_side", sql)
        self.assertNotIn("pp.player_team,\n", sql)
        self.assertIn("total_utility_actions", sql)
        self.assertIn("flash_instances AS (", sql)
        self.assertIn("enemy_flash_rows AS (", sql)
        self.assertIn("flasher_team_id <> flashed_team_id", sql)
        self.assertNotIn("is_team_flash = false", sql)

    def test_dbt_weapon_usage_uses_staged_refs_and_preserves_rates(self) -> None:
        sql = _read_py_model("gold_weapon_usage")

        self._assert_py_mart_contract(sql)
        self.assertIn('dbt.ref("stg_silver_weapon_fire_events")', sql)
        self.assertIn('dbt.ref("stg_silver_kill_events")', sql)
        self.assertIn("CAST(COALESCE(kbw.kills, 0) AS DOUBLE)", sql)
        self.assertIn("CAST(COALESCE(sbw.shots_fired, 0) AS DOUBLE)", sql)
        self.assertIn("CAST(COALESCE(kbw.headshot_kills, 0) AS DOUBLE)", sql)
        self.assertIn("CAST(0.0 AS DOUBLE)", sql)
        self.assertIn("pp.player_team AS player_side", sql)
        self.assertNotIn("pp.player_team,\n", sql)
        self.assertIn("pp.clan_name AS player_clan_name", sql)

    def test_dbt_clutch_events_uses_staged_refs_and_safe_anti_join(self) -> None:
        sql = _read_py_model("gold_clutch_events")

        # gold_clutch_events delegates round-scope/rejected-maps to gold_clutch_events_base_rounds
        # and player-roster to gold_clutch_events_roster (both TABLE intermediates that remain
        # dbt-native .sql models; a refactor to eliminate Trino QUERY_HAS_TOO_MANY_STAGES).
        self._assert_py_mart_contract(sql, allow_intermediate_round_ref=True)
        # Must still directly ref kill events for the kills_clean CTE (kill sequence logic)
        self.assertIn('dbt.ref("stg_silver_kill_events")', sql)
        # Source refs for economy/damage/flash are still in the intermediate roster .sql model
        roster_sql = _read_sql("models/marts/gold/gold_clutch_events_roster.sql")
        self.assertIn("ref('stg_silver_economy_events')", roster_sql)
        self.assertIn("ref('stg_silver_damage_events')", roster_sql)
        self.assertIn("ref('stg_silver_flash_events')", roster_sql)
        # The intermediate base_rounds model carries the round-scope contract
        base_sql = _read_sql("models/marts/gold/gold_clutch_events_base_rounds.sql")
        self.assertIn("ref('stg_silver_round_events')", base_sql)
        self.assertIn("{{ gold_rejected_maps_cte() }}", base_sql)
        # Main mart still must have the intermediate refs and kill sequence logic
        self.assertIn('dbt.ref("gold_clutch_events_base_rounds")', sql)
        self.assertIn('dbt.ref("gold_clutch_events_roster")', sql)
        self.assertIn("ke.round_time_from_freeze_end AS kill_round_time_from_freeze_end", sql)
        self.assertIn("ke.kill_event_key", sql)
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("clutcher_player_resolved", sql)
        self.assertIn("clutch_stage_number", sql)
        self.assertIn("cer.player_team AS player_side", sql)
        self.assertNotIn("cer.player_team,\n", sql)
        self.assertIn("cer.clan_name AS player_clan_name", sql)
        self.assertIn("END AS opponent_side", sql)


if __name__ == "__main__":
    unittest.main()
