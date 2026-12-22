from __future__ import annotations

from pathlib import Path
import re
import unittest

import duckdb
from window_macros import install_window, macro_source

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
        # A held match is published: its reason excludes no map.
        self.assertNotIn("'unresolved_player'", keys_sql)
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
        self.assertIn("ref('int_rejected_map_keys')", int_round_base)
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
                    # A held match (a player without identity) is published.
                    (110, 1, "unresolved_player"),
                    # A held map that has another reason stays excluded.
                    (111, 1, "unresolved_player"),
                    (111, 1, "foreign_demo"),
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
                [(101, 80), (102, 1), (103, 1), (104, 1), (105, 1), (106, 1), (107, 1), (108, 1), (109, 1), (110, 1), (111, 1)],
            )
            con.execute(f"CREATE TEMP TABLE rejected_keys AS {query}")
            kept = con.execute(
                "SELECT r.match_id, r.map_partition FROM built_rounds r "
                "WHERE NOT EXISTS (SELECT 1 FROM rejected_keys k "
                "WHERE k.match_id = r.match_id AND k.map_partition = r.map_partition) "
                "ORDER BY r.match_id"
            ).fetchall()
            self.assertEqual(kept, [(103, 1), (110, 1)])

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
            self.assertIn("ref('int_rejected_map_keys')", int_round_base)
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


# ---------------------------------------------------------------------------
# Window-scoped key set of the gold_v2 models (int_rejected_map_keys).
# ---------------------------------------------------------------------------

GOLD_V2_DIR = REPO_ROOT / "models" / "marts" / "gold_v2"
LEGACY_KEYS_MODEL = REPO_ROOT / "models" / "marts" / "gold" / "gold_rejected_maps_keys.sql"
WINDOWED_KEYS_MODEL = GOLD_V2_DIR / "int_rejected_map_keys.sql"
SCOPE_MACRO = REPO_ROOT / "macros" / "gold_scope_predicate.sql"

# Two maps per date on two dates (2026-03-01 and 2026-03-02); every map has one match_date.
DATE_ONE, DATE_TWO = "2026-03-01", "2026-03-02"
REJECTION_ROWS = [
    # (match_id, map_partition, match_date, rejection_reason)
    (201, 1, DATE_ONE, "blank_clan_identity"),
    # A held match: map 1 is held only (published), map 2 has another reason too (excluded).
    (202, 1, DATE_ONE, "unresolved_player"),
    (202, 2, DATE_ONE, "unresolved_player"),
    (202, 2, DATE_ONE, "foreign_demo"),
    (203, 1, DATE_TWO, "duplicate_recording"),
    (204, 1, DATE_TWO, "no_usable_round"),
    (204, 1, DATE_TWO, "foreign_demo"),
    # A reason outside the configured list rejects nothing in gold.
    (205, 1, DATE_ONE, "reason_outside_the_list"),
    (206, 1, DATE_TWO, "reason_outside_the_list"),
]
ROUND_EVENT_ROWS = [
    # (match_id, map_partition, match_date, map_incomplete)
    (207, 1, DATE_ONE, True),
    (207, 1, DATE_ONE, True),
    (208, 1, DATE_ONE, False),
    (209, 1, DATE_TWO, True),
    (210, 1, DATE_TWO, None),
    (210, 1, DATE_TWO, False),
    # Also rejected by reason: the key appears once in the result.
    (203, 1, DATE_TWO, True),
]


def _rejection_reasons(model_sql: str) -> set[str]:
    """The quoted reasons of the model's ``rejection_reason IN (...)`` list."""
    match = re.search(r"rejection_reason\s+IN\s*\((.*?)\)", model_sql, flags=re.S)
    assert match is not None, "no rejection_reason IN (...) list"
    return set(re.findall(r"'([a-z_]+)'", match.group(1)))


def _render_windowed_keys_sql(window: dict[str, str]) -> str:
    """The model SQL with dbt's source/var/config calls replaced by test stand-ins.

    ``window`` holds ``window_start_date`` / ``window_end_date`` (handed to the macros through
    the environment, as dbt gets them from the driver) and may hold ``match_id`` /
    ``map_partition`` (the single-map vars of ``gold_scope_predicate``).
    """
    from jinja2 import Environment  # noqa: PLC0415 — dbt dependency, used only here

    env = Environment()
    env.globals["config"] = lambda **_kwargs: ""
    env.globals["source"] = lambda _schema, table: table
    install_window(env, window)
    env.globals["var"] = lambda name, default=None: window.get(name, default)
    macros = macro_source(SCOPE_MACRO.name)
    body = WINDOWED_KEYS_MODEL.read_text(encoding="utf-8")
    return env.from_string(macros + "\n" + body).render()


def _unwindowed_keys_sql() -> str:
    """The legacy model's query (unchanged by this work) with its sources as table names."""
    keys_model = LEGACY_KEYS_MODEL.read_text(encoding="utf-8")
    query = keys_model.split("#}", maxsplit=1)[1]
    query = re.sub(r"\{\{\s*config\([^}]+\)\s*\}\}", "", query)
    return query.replace(
        "{{ source('silver', 'dq_rejected_maps') }}", "dq_rejected_maps"
    ).replace("{{ source('silver', 'round_events') }}", "round_events")


def _silver_fixture() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute(
        "CREATE TABLE dq_rejected_maps (match_id BIGINT, map_partition BIGINT, "
        "match_date DATE, rejection_reason VARCHAR)"
    )
    con.executemany("INSERT INTO dq_rejected_maps VALUES (?, ?, ?, ?)", REJECTION_ROWS)
    con.execute(
        "CREATE TABLE round_events (match_id BIGINT, map_partition BIGINT, "
        "match_date DATE, map_incomplete BOOLEAN)"
    )
    con.executemany("INSERT INTO round_events VALUES (?, ?, ?, ?)", ROUND_EVENT_ROWS)
    return con


class WindowedRejectedMapKeysTests(unittest.TestCase):
    def _windowed(self, con: duckdb.DuckDBPyConnection, start: str, end: str) -> set[tuple]:
        sql = _render_windowed_keys_sql({"window_start_date": start, "window_end_date": end})
        return set(con.execute(sql).fetchall())

    def test_window_keys_equal_the_unwindowed_keys_restricted_to_the_window(self) -> None:
        con = _silver_fixture()
        try:
            unwindowed = con.execute(
                "SELECT k.match_id, k.map_partition, d.match_date FROM ("
                + _unwindowed_keys_sql()
                + ") AS k INNER JOIN ("
                "SELECT match_id, map_partition, match_date FROM dq_rejected_maps "
                "UNION SELECT match_id, map_partition, match_date FROM round_events"
                ") AS d ON d.match_id = k.match_id AND d.map_partition = k.map_partition"
            ).fetchall()
            # The unwindowed set is all six keys of the fixture (one per rejected or incomplete map).
            self.assertEqual(
                {(match_id, partition) for match_id, partition, _ in unwindowed},
                {(201, 1), (202, 2), (203, 1), (204, 1), (207, 1), (209, 1)},
            )
            by_date = {
                DATE_ONE: {(201, 1), (202, 2), (207, 1)},
                DATE_TWO: {(203, 1), (204, 1), (209, 1)},
            }
            for start, end, expected_dates in (
                (DATE_ONE, DATE_ONE, [DATE_ONE]),
                (DATE_TWO, DATE_TWO, [DATE_TWO]),
                (DATE_ONE, DATE_TWO, [DATE_ONE, DATE_TWO]),
                ("2026-02-01", "2026-02-28", []),
            ):
                with self.subTest(window=(start, end)):
                    expected = set().union(*(by_date[d] for d in expected_dates)) if expected_dates else set()
                    windowed = {(m, p) for m, p, _ in self._windowed(con, start, end)}
                    self.assertEqual(windowed, expected)
                    restricted = {
                        (m, p) for m, p, d in unwindowed if start <= str(d) <= end
                    }
                    self.assertEqual(windowed, restricted)
        finally:
            con.close()

    def test_every_key_carries_its_match_date_once(self) -> None:
        con = _silver_fixture()
        try:
            rows = sorted(self._windowed(con, DATE_ONE, DATE_TWO), key=lambda r: (r[0], r[1]))
        finally:
            con.close()
        self.assertEqual(
            [(m, p, str(d)) for m, p, d in rows],
            [
                (201, 1, DATE_ONE),
                (202, 2, DATE_ONE),
                (203, 1, DATE_TWO),
                (204, 1, DATE_TWO),
                (207, 1, DATE_ONE),
                (209, 1, DATE_TWO),
            ],
        )

    def test_a_single_map_run_keeps_only_that_map(self) -> None:
        con = _silver_fixture()
        try:
            sql = _render_windowed_keys_sql(
                {
                    "window_start_date": DATE_ONE,
                    "window_end_date": DATE_TWO,
                    "match_id": 202,
                    "map_partition": 2,
                }
            )
            self.assertEqual({(m, p) for m, p, _ in con.execute(sql).fetchall()}, {(202, 2)})
        finally:
            con.close()

    def test_both_reads_of_the_model_carry_the_window_predicate(self) -> None:
        # No read of a silver table in the model is unscoped; a window is required (no optional form).
        # The reads are those of the window slice the run prefetched (silver_window), never the lake.
        sql = WINDOWED_KEYS_MODEL.read_text(encoding="utf-8")
        sources = re.findall(r"source\('silver_window', '([a-z_]+)'\)", sql)
        self.assertEqual(sorted(sources), ["dq_rejected_maps", "round_events"])
        self.assertNotIn("source('silver',", sql)
        self.assertNotIn("delta_scan(", sql)
        self.assertEqual(sql.count("gold_scope_predicate("), len(sources))
        self.assertNotIn("gold_scope_predicate_optional", sql)

    def test_reason_list_equals_the_legacy_model_list(self) -> None:
        legacy = _rejection_reasons(LEGACY_KEYS_MODEL.read_text(encoding="utf-8"))
        windowed = _rejection_reasons(WINDOWED_KEYS_MODEL.read_text(encoding="utf-8"))
        self.assertEqual(windowed, legacy)
        # And the list is the one of the spec: nine reasons, unresolved_player is not one of them.
        self.assertEqual(
            windowed,
            {
                "blank_clan_identity",
                "partition_out_of_range",
                "no_usable_round",
                "foreign_demo",
                "overlapping_recordings",
                "no_state_tables",
                "duplicate_recording",
                "mislabelled_map_name",
                "mislabelled_player_side",
            },
        )

    def test_incomplete_maps_are_read_from_round_events(self) -> None:
        sql = WINDOWED_KEYS_MODEL.read_text(encoding="utf-8")
        self.assertIn("COALESCE(re.map_incomplete, FALSE)", sql)


class GoldV2ReadsTheWindowedKeysTests(unittest.TestCase):
    """Every gold_v2 consumer of the rejected-map key set reads int_rejected_map_keys."""

    def test_no_gold_v2_model_reads_the_unwindowed_keys(self) -> None:
        needles = ("ref('gold_rejected_maps_keys')", 'dbt.ref("gold_rejected_maps_keys")')
        offenders = [
            path.name
            for path in sorted(GOLD_V2_DIR.glob("*"))
            if path.suffix in (".sql", ".py")
            and any(needle in path.read_text(encoding="utf-8") for needle in needles)
        ]
        self.assertEqual(offenders, [])

    def test_gold_v2_models_use_the_windowed_leakage_test(self) -> None:
        import yaml  # noqa: PLC0415

        for path in sorted(GOLD_V2_DIR.glob("schema_*.yml")):
            doc = yaml.safe_load(path.read_text(encoding="utf-8"))
            for model in doc.get("models", []):
                for test_entry in model.get("tests", []):
                    with self.subTest(model=model["name"]):
                        self.assertNotIn("no_rejected_map_leakage", _test_names(test_entry))

    def test_windowed_leakage_test_reads_the_windowed_keys_on_both_sides(self) -> None:
        macro = (
            REPO_ROOT / "macros" / "test_no_rejected_map_leakage_windowed.sql"
        ).read_text(encoding="utf-8")
        self.assertIn("{% test no_rejected_map_leakage_windowed(", macro)
        self.assertIn("ref('int_rejected_map_keys')", macro)
        self.assertNotIn("gold_rejected_maps_keys')", macro)
        self.assertIn("gold_scope_predicate('g')", macro)

    def test_legacy_leakage_test_keeps_the_unwindowed_keys(self) -> None:
        macro = (REPO_ROOT / "macros" / "test_no_rejected_map_leakage.sql").read_text(encoding="utf-8")
        self.assertIn("ref('gold_rejected_maps_keys')", macro)
        self.assertNotIn("int_rejected_map_keys", macro)

    def test_the_kill_timing_query_reads_the_windowed_keys(self) -> None:
        sql = (REPO_ROOT / "tests" / "gold" / "dq_kills_before_live_start.sql").read_text(encoding="utf-8")
        self.assertIn("ref('int_rejected_map_keys')", sql)
        self.assertNotIn("ref('gold_rejected_maps_keys')", sql)
        # The chain always runs with a window: the query requires it, like the model it reads.
        self.assertIn("gold_scope_predicate('kills')", sql)
        self.assertNotIn("gold_scope_predicate_optional", sql)
        self.assertNotIn("source('silver',", sql)


def _test_names(test_entry: object) -> set[str]:
    """The names of a schema-yaml test entry: a bare name or a one-key mapping."""
    if isinstance(test_entry, dict):
        return set(test_entry)
    return {str(test_entry)}


if __name__ == "__main__":
    unittest.main()
