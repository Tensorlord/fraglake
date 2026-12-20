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


def _read_mart_lineage_sql(model_name: str) -> str:
    """Concatenate a gold mart with its extracted TABLE intermediates.

    An earlier change split each heavy event-state round mart into the mart plus
    ``gold_<mart>_*`` table intermediates to stay under the Trino 300-stage limit.
    The scoped-source / event-state-preference SQL contract is preserved across that
    lineage rather than inside a single file, so these source-text contract tests read
    the mart together with its intermediate models.

    The terminal mart itself is now a dbt Python model (<name>.py) that
    embeds its SQL body in an f-string and declares deps via dbt.ref(...); the extracted
    intermediates remain dbt-native .sql (Jinja {{ ref() }}). This concatenation therefore
    mixes both forms, which is exactly what the lineage contract tests below account for.
    """

    gold_dir = REPO_ROOT / "models" / "marts" / "gold"
    mart_path = gold_dir / f"{model_name}.py"
    if not mart_path.exists():
        mart_path = gold_dir / f"{model_name}.sql"
    parts = [mart_path.read_text(encoding="utf-8")]
    for intermediate in sorted(gold_dir.glob(f"{model_name}_*.sql")):
        parts.append(intermediate.read_text(encoding="utf-8"))
    return "\n".join(parts)


class RoundGrainSqlContractTests(unittest.TestCase):
    def _assert_scoped_cte_present(self, lineage_sql: str, model_name: str, cte_name: str) -> None:
        """Assert a scoped source exists as an inline CTE or as an extracted intermediate.

        An earlier change extracted several scoped-source CTEs into ``gold_<mart>_<cte>``
        TABLE intermediates. Either form satisfies the source contract: the inline CTE
        definition ``<cte> AS (`` or a reference to the intermediate.

        The extracted intermediate may be referenced by the .py mart via
        ``dbt.ref("gold_<mart>_<cte>")`` or by another .sql model via Jinja
        ``ref('gold_<mart>_<cte>')`` — both count.
        """

        intermediate = f"{model_name}_{cte_name}"
        self.assertTrue(
            f"{cte_name} AS (" in lineage_sql
            or f"ref('{intermediate}')" in lineage_sql
            or f'dbt.ref("{intermediate}")' in lineage_sql,
            msg=(
                f"Expected scoped source {cte_name} either as an inline CTE or as the "
                f"extracted intermediate {intermediate}."
            ),
        )

    def _assert_stg_ref(self, lineage_sql: str, stg_model: str) -> None:
        """Assert a staging model is referenced somewhere in the mart lineage.

        The .py terminal mart declares deps as dbt.ref("<stg>") while the
        dbt-native .sql intermediates use Jinja {{ ref('<stg>') }}. Either form (in the
        concatenated lineage) satisfies the dependency contract.
        """
        self.assertTrue(
            f"ref('{stg_model}')" in lineage_sql or f'dbt.ref("{stg_model}")' in lineage_sql,
            msg=f"Expected staging ref {stg_model!r} somewhere in the mart lineage (Jinja or Python form).",
        )

    def test_player_round_dbt_model_prefers_event_state_snapshots_and_keeps_identity_fallbacks(self) -> None:
        sql = _read_mart_lineage_sql("gold_player_round_stats")
        upper_sql = sql.upper()

        self._assert_stg_ref(sql, "stg_silver_event_state_availability")
        self._assert_stg_ref(sql, "stg_silver_player_event_states")
        self._assert_stg_ref(sql, "stg_silver_player_states")
        self._assert_scoped_cte_present(sql, "gold_player_round_stats", "event_state_availability_scoped")
        self._assert_scoped_cte_present(sql, "gold_player_round_stats", "player_event_states_scoped")
        self._assert_scoped_cte_present(sql, "gold_player_round_stats", "player_states_scoped")
        self.assertIn("player_identity_scoped AS (", sql)
        self.assertIn("MAX(player_hltv_id) AS player_hltv_id", sql)
        self.assertIn("MAX(player_canonical_name) AS player_canonical_name", sql)
        self.assertIn("COALESCE(pis.player_hltv_id, pp.player_hltv_id) AS player_hltv_id", sql)
        # gold_layer canonical-identity integration: player_canonical_name now prefers the
        # dim_players.canonical_nickname (joined by hltv id) before the per-round identity
        # fallback. The identity-fallback intent is unchanged; the derivation gained a
        # dim_players preference source ahead of pis.player_canonical_name.
        self.assertIn("dpr.canonical_nickname", sql)
        self.assertIn("pis.player_canonical_name,", sql)
        self.assertIn(") AS player_canonical_name", sql)
        self.assertIn('dbt.ref("dim_players")', sql)
        self.assertIn("COALESCE(esa.has_player_event_states, false) AS has_player_event_states", sql)
        self.assertIn("LOWER(COALESCE(pes.event_type, '')) = 'round_start'", sql)
        self.assertIn("LOWER(COALESCE(pes.event_subtype, '')) = 'round_start'", sql)
        self.assertIn("LOWER(COALESCE(pes.event_type, '')) = 'round_end'", sql)
        self.assertIn("LOWER(COALESCE(pes.event_subtype, '')) = 'round_end'", sql)
        self.assertIn("player_round_state AS (", sql)
        self.assertIn("THEN 'player_event_states.round_start'", sql)
        self.assertIn("THEN 'player_event_states.round_end'", sql)
        self.assertIn("ELSE 'unavailable'", sql)
        self.assertIn("prs.start_money", sql)
        self.assertIn("prs.start_equipment_value", sql)
        self.assertIn("prs.end_money", sql)
        self.assertIn("prs.end_equipment_value", sql)
        self.assertIn("prs.is_alive_end", sql)
        self.assertIn("prs.event_state_capture_status", sql)
        self.assertIn("prs.start_state_source", sql)
        self.assertIn("prs.start_state_event_id", sql)
        self.assertIn("prs.start_state_tick", sql)
        self.assertIn("prs.start_state_tick_delta", sql)
        self.assertIn("prs.end_state_source", sql)
        self.assertIn("prs.end_state_event_id", sql)
        self.assertIn("prs.end_state_tick", sql)
        self.assertIn("prs.end_state_tick_delta", sql)
        self.assertNotIn("CAST(NULL AS DOUBLE) AS start_money", sql)
        self.assertNotIn("CAST(NULL AS DOUBLE) AS start_equipment_value", sql)
        self.assertNotIn("CAST(NULL AS DOUBLE) AS end_money", sql)
        self.assertNotIn("CAST(NULL AS DOUBLE) AS end_equipment_value", sql)
        self.assertNotIn("CAST(NULL AS BOOLEAN) AS is_alive_end", sql)
        self.assertNotIn("MAIN.SILVER.PLAYER_EVENT_STATES", upper_sql)
        self.assertNotIn("MAIN.SILVER.EVENT_STATE_AVAILABILITY", upper_sql)

    def test_team_round_identity_collision_guardrail_is_warning_scoped_probe(self) -> None:
        sql = _read_sql("tests/gold/gold_team_round_identity_collision_guardrail.sql")

        self.assertIn("{{ config(severity='warn') }}", sql)
        self.assertIn("FROM {{ ref('gold_team_round_stats') }} AS grs", sql)
        self.assertIn("WHERE {{ gold_scope_predicate_optional('grs') }}", sql)
        self.assertIn("COALESCE(", sql)
        self.assertIn("CONCAT('hltv:', CAST(grs.team_hltv_id AS varchar))", sql)
        self.assertIn("NULLIF(TRIM(grs.team_clan_name), '')", sql)
        self.assertIn("COUNT(DISTINCT team_id) AS distinct_team_slots", sql)
        # DuckDB dialect: the Trino sorted-distinct-join idiom
        # array_join(array_sort(array_distinct(array_agg(x)))) became the DuckDB
        # equivalent array_to_string(list_sort(list_distinct(list(x)))). Same probe:
        # collect the distinct values colliding on one identity key, sorted, comma-joined.
        self.assertIn("array_to_string(list_sort(list_distinct(list(CAST(team_id AS varchar))))", sql)
        self.assertIn("array_to_string(list_sort(list_distinct(list(CAST(team_side AS varchar))))", sql)
        self.assertIn("array_to_string(list_sort(list_distinct(list(CAST(team_clan_name AS varchar))))", sql)
        self.assertIn(
            "array_to_string(list_sort(list_distinct(list(CAST(team_identity_status AS varchar))))",
            sql,
        )
        self.assertIn("round_num", sql)
        self.assertIn("team_identity_key", sql)
        self.assertIn("HAVING COUNT(DISTINCT team_id) > 1", sql)

    def test_team_round_dbt_model_prefers_event_state_team_snapshots_with_sampled_fallback(self) -> None:
        mart_py = _read_py_model("gold_team_round_stats")
        sql = _read_mart_lineage_sql("gold_team_round_stats")
        upper_sql = sql.upper()

        # The mart is a dbt Python model that builds its result from an
        # embedded SQL f-string and writes it to Delta. (dbt.config(...) may be single- or
        # multi-line, so match materialized="table" whitespace-insensitively.)
        self.assertIn('materialized="table"', mart_py)
        self.assertIn("write_gold_delta", mart_py)
        self._assert_stg_ref(sql, "stg_silver_event_state_availability")
        self._assert_stg_ref(sql, "stg_silver_team_event_states")
        self._assert_scoped_cte_present(sql, "gold_team_round_stats", "event_state_availability_scoped")
        self._assert_scoped_cte_present(sql, "gold_team_round_stats", "team_event_states_scoped")
        self.assertIn("exact_team_round_base AS (", sql)
        self.assertIn("captured_fallback_team_round_base AS (", sql)
        self.assertIn("unavailable_fallback_team_round_base AS (", sql)
        self.assertIn("LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'", sql)
        self.assertIn("LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'", sql)
        self.assertIn("OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'", sql)
        self.assertIn("'team_event_states.freeze_time_end' AS start_state_source", sql)
        self.assertIn("'team_states.sampled_round_start' AS start_state_source", sql)
        self.assertIn("'team_states.sampled_freeze_end' AS start_state_source", sql)
        self.assertNotIn("'team_event_states.round_start_fallback'", sql)
        self.assertIn("CAST(NULL AS varchar) AS start_state_event_id", sql)
        self.assertIn("ORDER BY ts.tick ASC", sql)
        # The team_states ranking carries tick + freeze_end_tick and derives a
        # freeze_priority (freeze-end-preferred), then dedups by ROW_NUMBER over that
        # priority. Assert the structural intent (whitespace-insensitive) rather than the
        # exact former indentation.
        self.assertIn("tick, freeze_end_tick,", sql)
        self.assertIn("WHEN freeze_end_tick IS NOT NULL AND tick >= freeze_end_tick THEN 0", sql)
        self.assertIn("END AS freeze_priority", sql)
        self.assertIn("ORDER BY freeze_priority ASC, tick ASC", sql)
        self.assertIn("COALESCE(esa.has_team_event_states, false) AS has_team_event_states", sql)
        self.assertIn("AND rcs.has_team_event_states = true", sql)
        self.assertIn("AND rcs.has_team_event_states = false", sql)
        self.assertIn("trb.event_state_capture_status", sql)
        self.assertIn("trb.start_state_source", sql)
        self.assertIn("trb.start_state_event_id", sql)
        self.assertIn("trb.start_state_tick", sql)
        self.assertIn("trb.start_state_tick_delta", sql)
        self.assertIn("trb.start_money", sql)
        self.assertIn("trb.start_equipment_value", sql)
        self.assertNotIn("MAIN.SILVER.TEAM_EVENT_STATES", upper_sql)
        self.assertNotIn("MAIN.SILVER.EVENT_STATE_AVAILABILITY", upper_sql)

    def test_economy_round_dbt_model_prefers_event_state_snapshots_with_bounded_sampled_fallback(self) -> None:
        mart_py = _read_py_model("gold_economy_round")
        sql = _read_mart_lineage_sql("gold_economy_round")
        upper_sql = sql.upper()

        # The mart is a dbt Python model that builds its result from an
        # embedded SQL f-string and writes it to Delta. (dbt.config(...) may be single- or
        # multi-line, so match materialized="table" whitespace-insensitively.)
        self.assertIn('materialized="table"', mart_py)
        self.assertIn("write_gold_delta", mart_py)
        self._assert_stg_ref(sql, "stg_silver_event_state_availability")
        self._assert_stg_ref(sql, "stg_silver_team_event_states")
        self._assert_stg_ref(sql, "stg_silver_team_states")
        self._assert_stg_ref(sql, "stg_silver_economy_events")
        self._assert_scoped_cte_present(sql, "gold_economy_round", "event_state_availability_scoped")
        self.assertIn("captured_start_state AS (", sql)
        self.assertIn("captured_end_state AS (", sql)
        self.assertIn("unavailable_start_state AS (", sql)
        self.assertIn("unavailable_end_state AS (", sql)
        self.assertIn("'team_event_states.freeze_time_start'", sql)
        self.assertIn("'team_event_states.freeze_time_end'", sql)
        self.assertIn("'team_event_states.missing'", sql)
        self.assertIn("'team_event_states.round_start_fallback'", sql)
        self.assertIn("'team_states.sampled_freeze_start' AS start_state_source", sql)
        self.assertIn("'team_states.sampled_freeze_end' AS end_state_source", sql)
        self.assertIn("ts.tick BETWEEN utr.freeze_start_tick - 32 AND utr.freeze_start_tick + 128", sql)
        self.assertIn("ts.tick BETWEEN utr.freeze_end_tick - 32 AND utr.freeze_end_tick + 128", sql)
        self.assertIn("min_by(ts.tick, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_start_tick)", sql)
        self.assertIn("max_by(ts.tick, ts.tick) FILTER (WHERE ts.tick < utr.freeze_start_tick)", sql)
        self.assertIn("min_by(ts.tick, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_end_tick)", sql)
        self.assertIn("max_by(ts.tick, ts.tick) FILTER (WHERE ts.tick < utr.freeze_end_tick)", sql)
        self.assertIn("fs.event_state_capture_status", sql)
        self.assertIn("fs.start_state_source", sql)
        self.assertIn("fs.start_state_event_id", sql)
        self.assertIn("fs.start_state_tick", sql)
        self.assertIn("fs.start_state_tick_delta", sql)
        self.assertIn("fe.end_state_source", sql)
        self.assertIn("fe.end_state_event_id", sql)
        self.assertIn("fe.end_state_tick", sql)
        self.assertIn("fe.end_state_tick_delta", sql)
        self.assertIn("fs.event_state_capture_status <> 'unavailable'", sql)
        self.assertIn("fs.start_state_source = 'team_event_states.missing'", sql)
        self.assertIn("fe.end_state_source = 'team_event_states.missing'", sql)
        self.assertIn(
            "WHEN COALESCE(fe.freeze_end_equipment_value, fs.freeze_start_equipment_value) IS NULL",
            sql,
        )
        self.assertIn("THEN CAST(NULL AS varchar)", sql)
        self.assertNotIn("PARTITION BY fb.match_id, fb.map_partition, fb.round_num, ts.team_id", sql)
        self.assertNotIn("MAIN.SILVER.EVENT_STATE_AVAILABILITY", upper_sql)
        self.assertNotIn("MAIN.SILVER.TEAM_EVENT_STATES", upper_sql)
        self.assertNotIn("MAIN.SILVER.TEAM_STATES", upper_sql)

    def test_round_timeline_summary_dbt_model_uses_refs_and_successful_plants_only(self) -> None:
        # Now a dbt Python model that embeds its SQL and refs staging via
        # dbt.ref(...); it is inherently SELECT-only (write delegated to write_gold_delta()).
        sql = _read_py_model("gold_round_timeline_summary")
        upper_sql = sql.upper()

        self.assertIn('materialized="table"', sql)
        self.assertIn('dbt.ref("stg_silver_round_events")', sql)
        self.assertIn('dbt.ref("stg_silver_freeze_events")', sql)
        self.assertIn('dbt.ref("stg_silver_bomb_plant_events")', sql)
        self.assertIn('dbt.ref("stg_silver_damage_events")', sql)
        self.assertIn('dbt.ref("stg_silver_kill_events")', sql)
        self.assertIn("WHERE pe.event_type = 'plant'", sql)
        self.assertIn("MIN(pe.bomb_plant_end_tick) AS bomb_plant_tick", sql)
        self.assertNotIn("CREATE OR REPLACE TEMP VIEW", upper_sql)
        self.assertNotIn("CREATE TABLE", upper_sql)
        self.assertNotIn("USING DELTA", upper_sql)
        self.assertNotIn("MERGE INTO", upper_sql)
        self.assertNotIn("ASSERT_TRUE", upper_sql)
        self.assertNotIn("MAIN.SILVER.", upper_sql)

    def test_player_position_samples_dbt_uses_scoped_bounded_player_state_lookup(self) -> None:
        # Now a dbt Python model. Staging deps via dbt.ref(...); rejected
        # maps excluded inline via a NOT EXISTS join on gold_rejected_maps_keys (no Jinja
        # macro); window scope applied inline off the DBT_WINDOW_*_DATE env vars (no
        # gold_scope_predicate macro); DuckDB arg_min replaces Trino min_by for selection.
        sql = _read_py_model("gold_player_position_samples")

        self.assertIn('materialized="table"', sql)
        self.assertIn('dbt.ref("stg_silver_round_events")', sql)
        self.assertIn('dbt.ref("stg_silver_player_states")', sql)
        self.assertIn('dbt.ref("gold_rejected_maps_keys")', sql)
        self.assertIn("rejected_maps AS (", sql)
        self.assertIn("FROM rejected_maps AS rm", sql)
        # Window scope: applied inline off the env-var window on both round_events and player_states.
        self.assertIn("r.match_date >= DATE '{window_start}'", sql)
        self.assertIn("ps.match_date >= DATE '{window_start}'", sql)
        self.assertIn("sample_offsets AS (", sql)
        self.assertIn("FROM (VALUES (10), (25), (40)) AS offsets(sample_offset_seconds)", sql)
        self.assertIn("round_targets AS (", sql)
        self.assertIn("player_state_candidates AS (", sql)
        self.assertIn("rt.match_id = ps.match_id", sql)
        self.assertIn("rt.map_partition = ps.map_partition", sql)
        self.assertIn("rt.round_num = ps.round_num", sql)
        self.assertIn(
            "AND ps.round_time_from_freeze_end BETWEEN rt.target_round_time_from_freeze_end - 2.0",
            sql,
        )
        self.assertIn("AND rt.target_round_time_from_freeze_end + 2.0", sql)
        self.assertIn("ps.steam_id_64 IS NOT NULL", sql)
        self.assertIn("TRIM(COALESCE(ps.player_last_place_name, '')) <> ''", sql)
        self.assertIn("THEN 'nearest_at_or_after'", sql)
        self.assertIn("ELSE 'nearest_before'", sql)
        self.assertIn("1000000.0 + rt.target_round_time_from_freeze_end - ps.round_time_from_freeze_end", sql)
        # DuckDB arg_min is the dialect equivalent of Trino min_by (min-by-key selection).
        self.assertIn("arg_min(tick, sample_selection_rank) AS sampled_tick", sql)
        self.assertIn("arg_min(sample_time_delta_seconds, sample_selection_rank) AS sample_time_delta_seconds", sql)
        self.assertNotIn("ROW_NUMBER()", sql)
        self.assertNotIn("CREATE TABLE", sql.upper())
        self.assertNotIn("MERGE INTO", sql.upper())
        self.assertNotIn("opening_kill", sql)
        self.assertNotIn("opening_death", sql)
        self.assertNotIn("round_won", sql)

    def test_round_reference_integrity_test_uses_canonical_silver_rounds(self) -> None:
        sql = _read_sql("tests/gold/gold_round_marts_reference_stg_silver_round_events.sql")

        # The reference-integrity singular test resolves the canonical
        # round set through the dbt source() macro (DuckDB delta_scan lineage) rather than a
        # hard-coded main.silver.round_events table, and joins each round-grain gold mart
        # via {{ ref(model_name) }} to surface any gold round absent from silver.
        self.assertIn("source('silver', 'round_events')", sql)
        self.assertIn("{{ ref(model_name) }}", sql)
        self.assertNotIn("FROM main.silver.round_events", sql)
        self.assertNotIn("window_start_date", sql)
        self.assertNotIn("window_end_date", sql)
        self.assertIn("WHERE r.match_id IS NULL", sql)


if __name__ == "__main__":
    unittest.main()
