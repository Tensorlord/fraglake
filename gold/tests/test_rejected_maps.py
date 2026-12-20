from __future__ import annotations

from pathlib import Path
import re
import unittest

import duckdb

from gold_pipeline.rejected_maps import CLAN_IDENTITY_SOURCE_COLUMNS

REPO_ROOT = Path(__file__).resolve().parents[1]

DBT_GOLD_MODELS = (
    "gold_clutch_events",
    "gold_damage_sources",
    "gold_economy_round",
    "gold_match_player_summary",
    "gold_match_team_summary",
    "gold_objective_events",
    "gold_opening_duels",
    "gold_player_round_stats",
    "gold_round_timeline_summary",
    "gold_team_round_stats",
    "gold_trades",
    "gold_utility_impact",
    "gold_weapon_usage",
)


class RejectedMapsTests(unittest.TestCase):
    def test_default_source_set_uses_only_event_and_round_sources(self) -> None:
        observed = {
            (source_column.table_name, source_column.column_name)
            for source_column in CLAN_IDENTITY_SOURCE_COLUMNS
        }

        self.assertEqual(
            observed,
            {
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
            },
        )
        self.assertNotIn("team_states", {source.table_name for source in CLAN_IDENTITY_SOURCE_COLUMNS})
        self.assertNotIn(
            "player_states",
            {source.table_name for source in CLAN_IDENTITY_SOURCE_COLUMNS},
        )

    def test_dbt_gold_models_filter_rejected_maps(self) -> None:
        # Every gold mart must exclude rejected (blank-clan-identity) maps. After the
        # migration all terminal marts are dbt Python models (.py) and
        # apply the anti-join in one of two ways:
        #
        # (A) DELEGATED to a dbt-native .sql base_rounds intermediate
        #     (stage-limit refactor). The .py mart refs the intermediate; the .sql
        #     intermediate carries the {{ gold_rejected_maps_cte() }} Jinja macro.
        #     Marts: economy_round, player_round_stats, team_round_stats, clutch_events.
        #
        # (B) INLINE in the .py mart's embedded SQL. The mart registers
        #     dbt.ref("gold_rejected_maps_keys") and NOT EXISTS-joins a rejected_maps CTE.
        #     (The keys model reads the silver.dq_rejected_maps SSOT.)
        #     All other marts.
        #
        # For (A) the Jinja macro lives in the .sql intermediate; for (B) the Python
        # model refs the keys model directly (no Jinja macro — Python models can't use it).
        delegated_to_intermediate = {
            "gold_economy_round": "gold_economy_round_base_rounds",
            "gold_player_round_stats": "gold_player_round_stats_base_rounds",
            "gold_team_round_stats": "gold_team_round_stats_base_rounds",
            "gold_clutch_events": "gold_clutch_events_base_rounds",
        }
        for model_name in DBT_GOLD_MODELS:
            with self.subTest(model_name=model_name):
                py_mart = (
                    REPO_ROOT / "models" / "marts" / "gold" / f"{model_name}.py"
                ).read_text(encoding="utf-8")

                if model_name in delegated_to_intermediate:
                    helper_name = delegated_to_intermediate[model_name]
                    # (A) The .py mart must reach the base_rounds intermediate through its
                    # dbt.ref lineage — either directly (clutch_events) or transitively via
                    # an intermediate .sql that itself refs base_rounds (economy/player/team
                    # round stats ref run_scope/team_round_keys, which ref base_rounds).
                    gold_dir = REPO_ROOT / "models" / "marts" / "gold"
                    py_refs = set(re.findall(r'dbt\.ref\("([a-z0-9_]+)"\)', py_mart))
                    reaches_base_rounds = helper_name in py_refs or any(
                        (gold_dir / f"{ref}.sql").exists()
                        and f"ref('{helper_name}')"
                        in (gold_dir / f"{ref}.sql").read_text(encoding="utf-8")
                        for ref in py_refs
                    )
                    self.assertTrue(
                        reaches_base_rounds,
                        msg=(
                            f"{model_name}.py must reach {helper_name} via its dbt.ref lineage "
                            "(directly or through an intermediate that refs it)."
                        ),
                    )
                    # Verify the .sql intermediate itself satisfies the rejected_maps contract.
                    helper_sql = (gold_dir / f"{helper_name}.sql").read_text(encoding="utf-8")
                    self.assertIn("rejected_maps AS (", helper_sql)
                    self.assertIn("{{ gold_rejected_maps_cte() }}", helper_sql)
                    self.assertIn("FROM rejected_maps AS rm", helper_sql)
                    self.assertIn("match_id = rm.match_id", helper_sql)
                    self.assertIn("map_partition = rm.map_partition", helper_sql)
                else:
                    # (B) The .py mart filters inline off the gold_rejected_maps_keys SSOT reader.
                    self.assertIn('dbt.ref("gold_rejected_maps_keys")', py_mart)
                    self.assertIn("rejected_maps AS (", py_mart)
                    self.assertIn("FROM rejected_maps AS rm", py_mart)
                    self.assertIn("match_id = rm.match_id", py_mart)
                    self.assertIn("map_partition = rm.map_partition", py_mart)

    def test_dbt_rejected_map_and_blank_identity_tests_exist(self) -> None:
        # --- (a) generic test macro exists and wires to the keys model ---
        macro_sql = (
            REPO_ROOT / "macros" / "test_no_rejected_map_leakage.sql"
        ).read_text(encoding="utf-8")
        self.assertIn("gold_rejected_maps_keys", macro_sql)

        # --- (b) keys model exists and reads from silver.dq_rejected_maps SSOT ---
        # Model reads silver.dq_rejected_maps (SSOT) instead of
        # main.logs.gold_rejected_maps (Trino control table).
        keys_sql = (
            REPO_ROOT / "models" / "marts" / "gold" / "gold_rejected_maps_keys.sql"
        ).read_text(encoding="utf-8")
        self.assertIn("dq_rejected_maps", keys_sql)
        self.assertIn("rejection_reason IN (", keys_sql)
        self.assertIn("'blank_clan_identity'", keys_sql)
        self.assertIn("'partition_out_of_range'", keys_sql)
        self.assertIn("'no_usable_round'", keys_sql)
        self.assertIn("'foreign_demo'", keys_sql)
        self.assertIn("'overlapping_recordings'", keys_sql)
        self.assertIn("'no_state_tables'", keys_sql)
        self.assertIn("'duplicate_recording'", keys_sql)
        self.assertIn("'mislabelled_map_name'", keys_sql)
        self.assertIn("'mislabelled_player_side'", keys_sql)
        self.assertIn("'unresolved_player'", keys_sql)
        self.assertIn("COALESCE(re.map_incomplete, FALSE)", keys_sql)
        self.assertIn("source('silver', 'round_events')", keys_sql)
        self.assertNotIn("rejection_reason =", keys_sql)
        # Must use dbt source() ref for lineage tracking, not a raw table ref
        self.assertIn("source('silver', 'dq_rejected_maps')", keys_sql)
        # Must NOT still reference the old Trino control table
        self.assertNotIn("main.logs.gold_rejected_maps", keys_sql)

        # SQL consumers use one reason-list-backed key relation.
        rejected_macro = (
            REPO_ROOT / "macros" / "gold_rejected_maps.sql"
        ).read_text(encoding="utf-8")
        int_round_base = (
            REPO_ROOT / "models" / "marts" / "gold_v2" / "int_round_base.sql"
        ).read_text(encoding="utf-8")
        self.assertIn("ref('gold_rejected_maps_keys')", rejected_macro)
        self.assertIn("ref('gold_rejected_maps_keys')", int_round_base)
        self.assertNotIn("rejection_reason", rejected_macro)
        self.assertNotIn("rejection_reason", int_round_base)

        ml_reader = (
            REPO_ROOT.parent
            / "ml"
            / "player_strength_rating"
            / "duckdb_access.py"
        ).read_text(encoding="utf-8")
        self.assertIn("WHERE rejection_reason IS NOT NULL", ml_reader)
        self.assertNotIn("rejection_reason = 'blank_clan_identity'", ml_reader)

    def test_shared_keys_exclude_rejected_and_incomplete_maps(self) -> None:
        keys_model = (
            REPO_ROOT / "models" / "marts" / "gold" / "gold_rejected_maps_keys.sql"
        ).read_text(encoding="utf-8")
        query = keys_model.split("#}", maxsplit=1)[1]
        query = re.sub(r"\{\{\s*config\([^}]+\)\s*\}\}", "", query)
        query = query.replace(
            "{{ source('silver', 'dq_rejected_maps') }}", "dq_rejected_maps"
        )
        query = query.replace(
            "{{ source('silver', 'round_events') }}", "round_events"
        )

        con = duckdb.connect(":memory:")
        try:
            con.execute(
                "CREATE TABLE dq_rejected_maps "
                "(match_id BIGINT, map_partition BIGINT, rejection_reason VARCHAR)"
            )
            con.executemany(
                "INSERT INTO dq_rejected_maps VALUES (?, ?, ?)",
                [
                    (101, 80, "partition_out_of_range"),
                    (102, 1, "blank_clan_identity"),
                    (105, 1, "no_usable_round"),
                    (106, 1, "foreign_demo"),
                    (107, 1, "duplicate_recording"),
                    # Silver keeps the rows of a map whose name the kill layout rejects; gold drops it.
                    (108, 1, "mislabelled_map_name"),
                    # Silver keeps the rows of a map whose bronze puts a player on the wrong side; gold drops it.
                    (109, 1, "mislabelled_player_side"),
                    # A match held back for a player without identity.
                    (110, 1, "unresolved_player"),
                ],
            )
            con.execute(
                "CREATE TABLE round_events "
                "(match_id BIGINT, map_partition BIGINT, map_incomplete BOOLEAN)"
            )
            con.executemany(
                "INSERT INTO round_events VALUES (?, ?, ?)",
                [(103, 1, False), (104, 1, True)],
            )
            con.execute("CREATE TABLE built_rounds (match_id BIGINT, map_partition BIGINT)")
            con.executemany(
                "INSERT INTO built_rounds VALUES (?, ?)",
                [(101, 80), (102, 1), (103, 1), (104, 1), (105, 1), (106, 1), (107, 1), (108, 1), (109, 1), (110, 1)],
            )
            con.execute(f"CREATE TEMP TABLE rejected_keys AS {query}")
            kept = con.execute(
                "SELECT r.match_id, r.map_partition FROM built_rounds r "
                "WHERE NOT EXISTS (SELECT 1 FROM rejected_keys k "
                "WHERE k.match_id = r.match_id AND k.map_partition = r.map_partition) "
                "ORDER BY r.match_id"
            ).fetchall()
            self.assertEqual(kept, [(103, 1)])

            count_model = (
                REPO_ROOT / "models" / "marts" / "gold" /
                "gold_map_incomplete_exclusion_count.sql"
            ).read_text(encoding="utf-8")
            count_model = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", count_model, flags=re.S)
            count_model = re.sub(r"\{#.*?#\}", "", count_model, flags=re.S)
            count_model = count_model.replace(
                "{{ source('silver', 'round_events') }}", "round_events"
            ).replace("{{ ref('gold_rejected_maps_keys') }}", "rejected_keys")
            self.assertEqual(
                con.execute(count_model).fetchall(), [("map_incomplete", 1)]
            )

            # Both direct readers apply the shared key set, so their complete-map
            # control survives while the flagged map is removed.
            staging = (
                REPO_ROOT / "models" / "staging" / "silver" /
                "stg_silver_round_events.sql"
            ).read_text(encoding="utf-8")
            int_round_base = (
                REPO_ROOT / "models" / "marts" / "gold_v2" /
                "int_round_base.sql"
            ).read_text(encoding="utf-8")
            self.assertIn("ref('gold_rejected_maps_keys')", staging)
            self.assertIn("NOT EXISTS", staging)
            self.assertIn("ref('gold_rejected_maps_keys')", int_round_base)
            self.assertIn("WHERE NOT EXISTS", int_round_base)
        finally:
            con.close()

        # --- (c) each of the 13 gold marts carries a no_rejected_map_leakage test entry ---
        # The tests are attached via 4 schema YAMLs; concatenate them all and assert coverage.
        import yaml  # noqa: PLC0415 — lazy import; yaml is stdlib-adjacent (PyYAML)

        schema_ymls = [
            REPO_ROOT / "models" / "marts" / "gold" / "schema_combat_utility.yml",
            REPO_ROOT / "models" / "marts" / "gold" / "schema_event_objective.yml",
            REPO_ROOT / "models" / "marts" / "gold" / "schema_match_summary.yml",
            REPO_ROOT / "models" / "marts" / "gold" / "schema_round_grain.yml",
        ]

        models_with_leakage_test: set[str] = set()
        for yml_path in schema_ymls:
            schema = yaml.safe_load(yml_path.read_text(encoding="utf-8"))
            for model in schema.get("models", []):
                model_name = model.get("name", "")
                for test_entry in model.get("tests", []):
                    if isinstance(test_entry, dict) and "no_rejected_map_leakage" in test_entry:
                        models_with_leakage_test.add(model_name)
                    elif test_entry == "no_rejected_map_leakage":
                        models_with_leakage_test.add(model_name)

        for model_name in DBT_GOLD_MODELS:
            with self.subTest(model_name=model_name):
                self.assertIn(
                    model_name,
                    models_with_leakage_test,
                    f"{model_name} is missing a no_rejected_map_leakage test entry in schema YAMLs",
                )

        # --- blank_identity SQL test (unchanged from original intent) ---
        blank_identity_sql = (
            REPO_ROOT / "tests" / "gold" / "gold_required_clan_identity_not_blank.sql"
        ).read_text(encoding="utf-8")

        for model_name, column_name in (
            ("gold_team_round_stats", "team_clan_name"),
            ("gold_player_round_stats", "player_clan_name"),
            ("gold_economy_round", "team_clan_name"),
            ("gold_match_team_summary", "team_clan_name"),
            ("gold_match_player_summary", "player_clan_name"),
        ):
            self.assertIn(model_name, blank_identity_sql)
            self.assertIn(column_name, blank_identity_sql)


if __name__ == "__main__":
    unittest.main()
