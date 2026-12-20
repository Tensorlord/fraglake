from __future__ import annotations

from pathlib import Path
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]

# These terminal marts are now dbt Python models (.py) that embed
# their SQL in an f-string and declare deps via dbt.ref(...); the old dbt Jinja .sql
# files are preserved as <name>.sql.disabled for reference.
EVENT_OBJECTIVE_DBT_MODELS = (
    "gold_opening_duels",
    "gold_trades",
    "gold_objective_events",
)

# Every event mart whose identity resolution reads
# stg_silver_player_states must do so window-pruned and GROUP BY-aggregated to one
# row per join key. gold_player_round_stats (the pattern source) is guarded in
# test_round_grain_sql.py; these 6 event marts share the identical CTE shape.
IDENTITY_READ_MODELS = (
    "gold_opening_duels",
    "gold_trades",
    "gold_objective_events",
    "gold_utility_impact",
    "gold_weapon_usage",
    "gold_clutch_events",
)


def _read_py_model(model_name: str) -> str:
    """Read a DuckDB Python model's source (models/marts/gold/<name>.py)."""
    return (REPO_ROOT / "models" / "marts" / "gold" / f"{model_name}.py").read_text(encoding="utf-8")


class EventGrainSqlContractTests(unittest.TestCase):
    def test_event_objective_dbt_models_are_select_only_and_use_refs(self) -> None:
        # Python models are inherently SELECT-only (they build an Arrow
        # table and delegate the Delta write to write_gold_delta()); no incremental-merge
        # DDL survives. Deps are declared via dbt.ref(...) Python calls, not Jinja tags.
        banned_patterns = (
            "CREATE OR REPLACE TEMP VIEW",
            "CREATE TABLE",
            "USING delta",
            "MERGE INTO",
            "assert_true",
            "main.silver.",
            "main.gold.",
        )

        for model_name in EVENT_OBJECTIVE_DBT_MODELS:
            with self.subTest(model=model_name):
                sql = _read_py_model(model_name)
                upper_sql = sql.upper()

                self.assertIn('dbt.ref("stg_silver_', sql)
                self.assertIn('dbt.config(materialized="table"', sql)
                for pattern in banned_patterns:
                    self.assertNotIn(pattern.upper(), upper_sql)

    def test_opening_duels_dbt_model_exposes_nonblank_last_place_context_from_kills(self) -> None:
        sql = _read_py_model("gold_opening_duels")

        self.assertIn("kills.killer_last_place_name", sql)
        self.assertIn("kills.victim_last_place_name", sql)
        self.assertIn("ok.killer_last_place_name AS opening_killer_last_place_name", sql)
        self.assertIn("ok.victim_last_place_name AS opening_victim_last_place_name", sql)
        self.assertIn("WHERE ok.killer_last_place_name IS NOT NULL", sql)
        self.assertIn("AND ok.victim_last_place_name IS NOT NULL", sql)
        self.assertIn("kills.is_suicide = false", sql)
        self.assertIn("kills.is_team_kill = false", sql)
        self.assertIn("UPPER(COALESCE(kills.weapon, '')) NOT IN ('WORLD', 'C4')", sql)
        self.assertIn("NOT (kills.round_num = 1 AND UPPER(COALESCE(kills.weapon, '')) = 'KNIFE')", sql)
        # The model now references stg_silver_player_states for IDENTITY
        # resolution only (canonical name fallback + identity_status, window-scoped),
        # mirroring gold_player_round_stats. Last-place context must remain
        # kill-event-derived — the identity read must be window-pruned, never a
        # full-scan last-place source.
        # The generic window-prune / grain-safety assertions for this read now live
        # in test_identity_reads_from_stg_silver_player_states_are_window_pruned_and_grain_safe
        # (loop over IDENTITY_READ_MODELS).
        self.assertIn('"stg_player_states": dbt.ref("stg_silver_player_states")', sql)
        self.assertIn("MAX(ps.player_identity_status) AS player_identity_status", sql)
        self.assertIn("ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'", sql)

    def test_identity_reads_from_stg_silver_player_states_are_window_pruned_and_grain_safe(self) -> None:
        # Every event mart's stg_silver_player_states
        # identity read (canonical fallback + identity_status + player_team_hltv_id)
        # must be:
        #   * window-pruned on ps.match_date — never a full silver scan;
        #   * GROUP BY-aggregated at (match, map, round, steam) — one row per join
        #     key, never row multiplication;
        #   * MAX()-aggregated for canonical/status so conflicting per-tick
        #     resolution rows collapse deterministically.
        for model_name in IDENTITY_READ_MODELS:
            with self.subTest(model=model_name):
                sql = _read_py_model(model_name)
                self.assertIn('"stg_player_states": dbt.ref("stg_silver_player_states")', sql)
                self.assertIn(
                    "ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'",
                    sql,
                )
                self.assertIn(
                    "GROUP BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64",
                    sql,
                )
                self.assertIn("MAX(ps.player_canonical_name) AS player_canonical_name", sql)
                self.assertIn("MAX(ps.player_identity_status) AS player_identity_status", sql)

    def test_trades_dbt_model_exposes_explicit_role_clan_aliases(self) -> None:
        sql = _read_py_model("gold_trades")

        self.assertIn("k1.victim_clan_name AS traded_player_clan_name", sql)
        self.assertIn("k1.killer_clan_name AS original_killer_clan_name", sql)
        self.assertIn("k2.killer_clan_name AS trade_killer_clan_name", sql)
        self.assertIn("tp.traded_player_clan_name", sql)
        self.assertIn("tp.original_killer_clan_name", sql)
        self.assertIn("tp.trade_killer_clan_name", sql)
        self.assertNotIn("tp.traded_player_team,", sql)
        self.assertNotIn("tp.original_killer_team,", sql)
        self.assertNotIn("tp.trade_killer_team,", sql)

    def test_objective_events_dbt_model_uses_current_bomb_lifecycle_semantics(self) -> None:
        sql = _read_py_model("gold_objective_events")

        self.assertIn('dbt.ref("stg_silver_bomb_plant_events")', sql)
        self.assertIn('dbt.ref("stg_silver_bomb_defuses")', sql)
        self.assertNotIn("main.silver.bomb_plants", sql)
        self.assertIn("COUNT(DISTINCT CONCAT_WS(", sql)
        self.assertIn("CAST(bpe.bomb_plant_start_tick AS varchar)", sql)
        self.assertIn("COALESCE(CAST(bpe.actor_steam_id AS varchar), 'unknown_actor')", sql)
        self.assertIn("COALESCE(CAST(bpe.actor_team_id AS varchar), 'unknown_team_id')", sql)
        self.assertIn("COALESCE(CAST(bpe.actor_team AS varchar), 'unknown_team')", sql)
        self.assertIn("WHERE bp.event_type = 'plant'", sql)
        self.assertIn("CAST(bd.defuse_start_tick AS varchar)", sql)
        self.assertIn("COALESCE(CAST(bd.actor_steam_id AS varchar), 'unknown_actor')", sql)
        self.assertIn("COALESCE(CAST(bd.actor_team_id AS varchar), 'unknown_team_id')", sql)
        self.assertIn("COALESCE(CAST(bd.actor_team AS varchar), 'unknown_team')", sql)
        self.assertIn("SUM(CASE WHEN bd.event_type = 'defuse' THEN 1 ELSE 0 END)", sql)


if __name__ == "__main__":
    unittest.main()
