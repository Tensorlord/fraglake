"""Tests for v2 scoring SQL contracts."""

from __future__ import annotations

from pathlib import Path
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from feature_contract import load_returns_table_schema


def _read_sql(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_v2_unordered_team_pick_scoring_function_exists() -> None:
    """V2 unordered team-pick scoring function should be defined."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_unordered_v2_scoring_features" in sql_text


def test_v2_unordered_team_pick_scoring_function_signature() -> None:
    """V2 unordered team-pick scoring function should have correct parameters."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Check function signature
    assert "p_match_datetime TIMESTAMP" in sql_text
    assert "p_best_of INTEGER" in sql_text
    assert "p_match_format TEXT" in sql_text
    assert "p_team_x_hltv_id INTEGER" in sql_text
    assert "p_team_y_hltv_id INTEGER" in sql_text


def test_v2_unordered_team_pick_scoring_returns_team_role() -> None:
    """V2 unordered team-pick scoring should return team_role column."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Check for team_role in RETURNS TABLE
    assert "team_role TEXT" in sql_text


def test_v2_unordered_team_pick_scoring_uses_v2_active_pool() -> None:
    """V2 unordered team-pick scoring should filter to v2 active map pool."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find the function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_unordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should reference v2 active map pool in map_grid CTE
    assert "hltv_ml.v_map_prediction_v2_active_map_pool" in func_section


def test_v2_unordered_team_pick_scoring_generates_team_grid() -> None:
    """V2 unordered team-pick scoring should generate team_x and team_y rows."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find the function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_unordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should have team_grid CTE with UNION ALL
    assert "team_grid AS" in func_section
    assert "UNION ALL" in func_section
    assert "'team_x' AS team_role" in func_section
    assert "'team_y' AS team_role" in func_section


def test_v2_unordered_team_pick_scoring_outputs_expected_columns() -> None:
    """V2 unordered team-pick scoring should output expected feature columns."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Check for key output columns
    required_columns = [
        "team_role",
        "match_datetime",
        "best_of",
        "match_format",
        "team_hltv_id",
        "opponent_hltv_id",
        "candidate_map",
        "team_ban_rate_all NUMERIC",
        "team_pick_rate_all NUMERIC",
        "opponent_ban_rate_all NUMERIC",
        "opponent_pick_rate_all NUMERIC",
        "h2h_match_count_all BIGINT",
    ]

    for col in required_columns:
        assert col in sql_text


def test_v2_unordered_team_pick_scoring_no_starter_conditioning() -> None:
    """V2 unordered team-pick scoring should NOT include starter conditioning."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find the function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_unordered_v2_scoring_features")
    func_end = sql_text.find("$$;", func_start)
    func_section = sql_text[func_start:func_end]

    # Should NOT have starter-related columns or CTEs
    assert "starting_team_hltv_id" not in func_section
    assert "starting_team_side" not in func_section


def test_v2_unordered_team_pick_scoring_leakage_safe() -> None:
    """V2 unordered team-pick scoring should filter by match_datetime for data leakage safety."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find the function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_unordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should have match_datetime filters in feature joins
    assert "AND ve.match_datetime < p_match_datetime" in func_section
    assert "AND tmr.match_datetime < p_match_datetime" in func_section


def test_v2_helper_uses_materialized_opportunity_history() -> None:
    """Shared v2 helper should use the materialized opportunity source for inference."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")
    helper_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_v2_team_matchup_feature_frame")
    helper_end = sql_text.find("CREATE OR REPLACE FUNCTION", helper_start + 100)
    helper_section = sql_text[helper_start:helper_end]

    assert "mv_map_prediction_v2_team_map_opportunities" in helper_section


def test_v2_inference_materialization_migration_exists() -> None:
    """The repo should include the migration that materializes v2 inference sources."""
    migration_text = _read_sql(
        ROOT_DIR / "migrations" / "20260417_materialize_v2_inference_sources.sql"
    )

    assert "CREATE MATERIALIZED VIEW hltv_ml.mv_map_prediction_v2_match_map_outcomes AS" in migration_text
    assert "CREATE MATERIALIZED VIEW hltv_ml.mv_map_prediction_v2_team_map_opportunities AS" in migration_text
    assert "f_refresh_v2_inference_materialized_views" in migration_text


def test_v2_global_priors_asof_migration_leakage_boundary_strict() -> None:
    """Change D1: the migration's as-of running-window `global_priors` lookup must
    bound the history with a STRICT `< p_match_datetime` (never `<=`).

    D1 replaced the correlated re-aggregation (asserted `< p_match_datetime` in the
    other leakage tests against 03) with an as-of LATERAL lookup into
    mv_map_prediction_v2_global_priors_running. This static guard extends the
    leakage-safety contract to that migration so a future edit that introduces an
    equal-timestamp boundary (`<=`, which would leak the match-time row into its own
    prior) is caught at parse time -- no DB required.
    """
    migration_text = _read_sql(
        ROOT_DIR / "migrations" / "20260709_v2_global_priors_asof_running.sql"
    )

    # Isolate the as-of global_priors CTE (its LATERAL subquery is aliased `asof`).
    gp_start = migration_text.find("global_priors AS (")
    assert gp_start >= 0, "global_priors CTE not found in the D1 migration."
    gp_end = migration_text.find(") asof", gp_start)
    assert gp_end > gp_start, "Could not delimit the global_priors as-of CTE."
    gp_section = migration_text[gp_start:gp_end]

    # The as-of boundary must be strictly less-than (leakage-safe).
    assert "r.match_datetime < p_match_datetime" in gp_section, (
        "D1 migration global_priors must bound the as-of lookup with "
        "`r.match_datetime < p_match_datetime` (strict, leakage-safe)."
    )
    # A `<=` boundary would admit equal-timestamp leakage; forbid it statically.
    assert "match_datetime <= p_match_datetime" not in gp_section, (
        "D1 migration global_priors uses `<=` on the as-of boundary; this admits "
        "equal-timestamp leakage. It must be strictly `<`."
    )


def test_v2_alias_schema_matches_base_schema() -> None:
    """Alias SQL schema should stay in lockstep with the real v2 function contracts."""
    base_path = ROOT_DIR / "03_upcoming_match_scoring_function.sql"
    alias_path = ROOT_DIR / "05_map_prediction_scoring_function_alias.sql"
    function_names = [
        "hltv_ml.f_team_pick_unordered_v2_scoring_features",
        "hltv_ml.f_team_pick_ordered_v2_scoring_features",
        "hltv_ml.f_leftover_v2_scoring_features",
    ]

    for function_name in function_names:
        base_schema = load_returns_table_schema(base_path, function_name=function_name)
        alias_schema = load_returns_table_schema(alias_path, function_name=function_name)
        assert alias_schema == base_schema


def test_v2_unordered_team_pick_scoring_alias_exists() -> None:
    """V2 unordered team-pick scoring function alias should exist."""
    sql_text = _read_sql(ROOT_DIR / "05_map_prediction_scoring_function_alias.sql")

    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_unordered_v2_scoring_features" in sql_text


def test_v2_unordered_team_pick_scoring_alias_delegates_to_base() -> None:
    """V2 unordered team-pick scoring alias should delegate to base function."""
    sql_text = _read_sql(ROOT_DIR / "05_map_prediction_scoring_function_alias.sql")

    # Should SELECT * FROM base function
    assert "SELECT *" in sql_text
    assert "FROM hltv_ml.f_team_pick_unordered_v2_scoring_features" in sql_text


def test_v2_unordered_team_pick_scoring_function_documentation() -> None:
    """V2 unordered team-pick scoring function should have documentation."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find: function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_unordered_v2_scoring_features")

    # Check for documentation comment before function
    doc_section = sql_text[max(0, func_start - 500):func_start]
    assert "V2 Unordered Team-Pick Scoring Features" in doc_section or "Grain: one row per (team_role, candidate_map)" in doc_section


# ============================================================================
# Ordered Team-Pick V2 Scoring Function Tests
# ============================================================================


def test_v2_ordered_team_pick_scoring_function_exists() -> None:
    """V2 ordered team-pick scoring function should be defined."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features" in sql_text


def test_v2_ordered_team_pick_scoring_function_signature() -> None:
    """V2 ordered team-pick scoring function should have correct parameters."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Check function signature
    assert "p_match_datetime TIMESTAMP" in sql_text
    assert "p_best_of INTEGER" in sql_text
    assert "p_match_format TEXT" in sql_text
    assert "p_team_x_hltv_id INTEGER" in sql_text
    assert "p_team_y_hltv_id INTEGER" in sql_text
    assert "p_starting_team_hltv_id INTEGER" in sql_text


def test_v2_ordered_team_pick_scoring_has_starter_columns() -> None:
    """V2 ordered team-pick scoring should return starter context columns."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Check for starter context columns in RETURNS TABLE
    assert "starting_team_hltv_id INTEGER" in func_section
    assert "starting_team_side TEXT" in func_section


def test_v2_ordered_team_pick_scoring_uses_v2_active_pool() -> None:
    """V2 ordered team-pick scoring should filter to v2 active map pool."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should reference v2 active map pool in map_grid CTE
    assert "hltv_ml.v_map_prediction_v2_active_map_pool" in func_section


def test_v2_ordered_team_pick_scoring_has_starter_context_cte() -> None:
    """V2 ordered team-pick scoring should have starter_context CTE."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should have starter_context CTE
    assert "starter_context AS" in func_section
    assert "starting_team_hltv_id" in func_section
    assert "starting_team_side" in func_section


def test_v2_ordered_team_pick_scoring_generates_team_grid() -> None:
    """V2 ordered team-pick scoring should generate team_x and team_y rows."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should have team_grid CTE with UNION ALL
    assert "team_grid AS" in func_section
    assert "UNION ALL" in func_section
    assert "'team_x' AS team_role" in func_section
    assert "'team_y' AS team_role" in func_section


def test_v2_ordered_team_pick_scoring_outputs_expected_columns() -> None:
    """V2 ordered team-pick scoring should output expected feature columns."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Check for key output columns
    required_columns = [
        "team_role TEXT",
        "starting_team_hltv_id INTEGER",
        "starting_team_side TEXT",
        "match_datetime",
        "best_of",
        "match_format",
        "team_hltv_id",
        "opponent_hltv_id",
        "candidate_map",
        "team_ban_rate_all NUMERIC",
        "team_pick_rate_all NUMERIC",
        "opponent_ban_rate_all NUMERIC",
        "opponent_pick_rate_all NUMERIC",
        "h2h_match_count_all BIGINT",
    ]

    for col in required_columns:
        assert col in func_section


def test_v2_ordered_team_pick_scoring_leakage_safe() -> None:
    """V2 ordered team-pick scoring should filter by match_datetime for data leakage safety."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should have match_datetime filters in feature joins
    assert "AND ve.match_datetime < p_match_datetime" in func_section
    assert "AND tmr.match_datetime < p_match_datetime" in func_section


def test_v2_ordered_team_pick_scoring_alias_exists() -> None:
    """V2 ordered team-pick scoring function alias should exist."""
    sql_text = _read_sql(ROOT_DIR / "05_map_prediction_scoring_function_alias.sql")

    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features" in sql_text


def test_v2_ordered_team_pick_scoring_alias_delegates_to_base() -> None:
    """V2 ordered team-pick scoring alias should delegate to base function."""
    sql_text = _read_sql(ROOT_DIR / "05_map_prediction_scoring_function_alias.sql")

    # Should SELECT * FROM base function
    assert "SELECT *" in sql_text
    assert "FROM hltv_ml.f_team_pick_ordered_v2_scoring_features" in sql_text


def test_v2_ordered_team_pick_scoring_function_documentation() -> None:
    """V2 ordered team-pick scoring function should have documentation."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features")

    # Check for documentation comment before function
    doc_section = sql_text[max(0, func_start - 500):func_start]
    assert "V2 Ordered Team-Pick Scoring Features" in doc_section or "Starter-Conditioned" in doc_section or "starter conditioning" in doc_section.lower()


# ============================================================================
# Leftover V2 Scoring Function Tests
# ============================================================================


def test_v2_leftover_scoring_function_exists() -> None:
    """V2 leftover scoring function should be defined."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features" in sql_text


def test_v2_leftover_scoring_function_signature() -> None:
    """V2 leftover scoring function should have correct parameters."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Check function signature
    assert "p_match_datetime TIMESTAMP" in sql_text
    assert "p_best_of INTEGER" in sql_text
    assert "p_match_format TEXT" in sql_text
    assert "p_team_x_hltv_id INTEGER" in sql_text
    assert "p_team_y_hltv_id INTEGER" in sql_text


def test_v2_leftover_scoring_uses_v2_active_pool() -> None:
    """V2 leftover scoring should filter to v2 active map pool."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should reference v2 active map pool in map_grid CTE
    assert "hltv_ml.v_map_prediction_v2_active_map_pool" in func_section


def test_v2_leftover_scoring_no_team_role() -> None:
    """V2 leftover scoring should NOT include team_role column (grain is per candidate_map only)."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features")
    func_end = sql_text.find("$$;", func_start)
    func_section = sql_text[func_start:func_end]

    # Should NOT have team_role
    assert "team_role" not in func_section


def test_v2_leftover_scoring_no_starter_conditioning() -> None:
    """V2 leftover scoring should NOT include starter conditioning."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features")
    func_end = sql_text.find("$$;", func_start)
    func_section = sql_text[func_start:func_end]

    # Should NOT have starter-related columns or CTEs
    assert "starting_team_hltv_id" not in func_section
    assert "starting_team_side" not in func_section
    assert "starter_context AS" not in func_section


def test_v2_leftover_scoring_outputs_expected_columns() -> None:
    """V2 leftover scoring should output expected feature columns."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Check for key output columns
    required_columns = [
        "match_datetime",
        "best_of",
        "match_format",
        "team_x_hltv_id",
        "team_y_hltv_id",
        "candidate_map",
        "x_ban_rate_all NUMERIC",
        "x_pick_rate_all NUMERIC",
        "y_ban_rate_all NUMERIC",
        "y_pick_rate_all NUMERIC",
        "h2h_match_count_all BIGINT",
    ]

    for col in required_columns:
        assert col in func_section


def test_v2_leftover_scoring_leakage_safe() -> None:
    """V2 leftover scoring should filter by match_datetime for data leakage safety."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features")
    func_section = sql_text[func_start:]

    # Should have match_datetime filters in feature joins
    assert "AND ve.match_datetime < p_match_datetime" in func_section
    assert "AND tmr.match_datetime < p_match_datetime" in func_section


def test_v2_leftover_scoring_alias_exists() -> None:
    """V2 leftover scoring function alias should exist."""
    sql_text = _read_sql(ROOT_DIR / "05_map_prediction_scoring_function_alias.sql")

    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features" in sql_text


def test_v2_leftover_scoring_alias_delegates_to_base() -> None:
    """V2 leftover scoring alias should delegate to base function."""
    sql_text = _read_sql(ROOT_DIR / "05_map_prediction_scoring_function_alias.sql")

    # Should SELECT * FROM base function
    assert "SELECT *" in sql_text
    assert "FROM hltv_ml.f_leftover_v2_scoring_features" in sql_text


def test_v2_leftover_scoring_function_documentation() -> None:
    """V2 leftover scoring function should have documentation."""
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    # Find function definition
    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features")

    # Check for documentation comment before function
    doc_section = sql_text[max(0, func_start - 500):func_start]
    assert "V2 Leftover Scoring Features" in doc_section or "pre-veto scoring for predicting final leftover map" in doc_section


# ============================================================================
# Pool Versioning / Time-Aware Pool Tests
# ============================================================================


def test_v2_active_map_pool_view_not_static_values_list() -> None:
    """AC1: v_map_prediction_v2_active_map_pool must not use a hardcoded VALUES list.

    The view must resolve from map_pool_version_history instead of a literal
    VALUES clause so that historical matches resolve the pool active on their
    match date and the view stays correct after a Valve rotation without a
    code change.
    """
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    # Find the view definition
    view_start = sql_text.find("CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_active_map_pool")
    assert view_start >= 0, "v_map_prediction_v2_active_map_pool view not found"

    # Find the end of the view (next CREATE statement)
    view_end = sql_text.find("CREATE OR REPLACE", view_start + 100)
    view_section = sql_text[view_start:view_end]

    # Must NOT be a VALUES list (the old static form)
    assert "FROM (VALUES" not in view_section, (
        "v_map_prediction_v2_active_map_pool still uses a hardcoded VALUES list. "
        "It must read from map_pool_version_history for time-aware resolution."
    )


def test_v2_active_map_pool_view_reads_from_version_history() -> None:
    """AC1: v_map_prediction_v2_active_map_pool must read from map_pool_version_history.

    This ensures the pool is version-controlled and not a hardcoded constant.
    """
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    view_start = sql_text.find("CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_active_map_pool")
    view_end = sql_text.find("CREATE OR REPLACE", view_start + 100)
    view_section = sql_text[view_start:view_end]

    assert "map_pool_version_history" in view_section, (
        "v_map_prediction_v2_active_map_pool does not reference map_pool_version_history."
    )


def test_v2_pool_as_of_function_exists() -> None:
    """AC1: f_v2_active_map_pool_as_of(match_date) must exist for training-time resolution.

    Training pipelines resolve the pool for a historical match date using this
    function, not the view (which is current-date scoped for inference).
    """
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_v2_active_map_pool_as_of" in sql_text, (
        "f_v2_active_map_pool_as_of function not found. "
        "Training must resolve the as-of pool via this function."
    )


def test_v2_pool_as_of_function_takes_date_parameter() -> None:
    """AC1: f_v2_active_map_pool_as_of must accept a DATE parameter (p_match_date)."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    func_start = sql_text.find("CREATE OR REPLACE FUNCTION hltv_ml.f_v2_active_map_pool_as_of")
    assert func_start >= 0
    func_end = sql_text.find("$$;", func_start)
    func_section = sql_text[func_start:func_end]

    assert "p_match_date DATE" in func_section, (
        "f_v2_active_map_pool_as_of must accept a DATE parameter named p_match_date."
    )
    assert "map_pool_version_history" in func_section, (
        "f_v2_active_map_pool_as_of must read from map_pool_version_history."
    )


def test_v2_pool_versioning_migration_exists() -> None:
    """AC1: A migration adding map_pool_version_history must exist."""
    migration_text = _read_sql(
        ROOT_DIR / "migrations" / "20260531_v2_pool_versioning.sql"
    )

    assert "map_pool_version_history" in migration_text, (
        "Migration 20260531_v2_pool_versioning.sql must define map_pool_version_history."
    )
    assert "CREATE TABLE IF NOT EXISTS hltv_ml.map_pool_version_history" in migration_text


def test_v2_pool_versioning_migration_seeds_initial_pool() -> None:
    """AC1: Migration must seed the initial 7-map pool with an effective_from date."""
    migration_text = _read_sql(
        ROOT_DIR / "migrations" / "20260531_v2_pool_versioning.sql"
    )

    # Verify all 7 maps are seeded
    for expected_map in ["ancient", "anubis", "dust", "inferno", "mirage", "nuke", "overpass"]:
        assert expected_map in migration_text, (
            f"Migration must seed map '{expected_map}' in map_pool_version_history."
        )

    # Verify effective_from is set (not NULL)
    assert "effective_from" in migration_text
    assert "INSERT INTO hltv_ml.map_pool_version_history" in migration_text


def test_v2_pool_versioning_migration_has_assertion_views() -> None:
    """AC2/AC3: Migration must create both assertion views."""
    migration_text = _read_sql(
        ROOT_DIR / "migrations" / "20260531_v2_pool_versioning.sql"
    )

    assert "v_map_prediction_v2_out_of_pool_assertion" in migration_text, (
        "Migration must create v_map_prediction_v2_out_of_pool_assertion."
    )
    assert "v_map_prediction_v2_pool_row_count_check" in migration_text, (
        "Migration must create v_map_prediction_v2_pool_row_count_check."
    )


def test_v2_out_of_pool_assertion_view_exists_in_feature_helpers() -> None:
    """AC2: v_map_prediction_v2_out_of_pool_assertion must exist in 01_feature_helpers.sql.

    Non-empty result from this view means a trainable match has a picked map
    outside the as-of pool — a loud failure instead of silent row loss.
    """
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_out_of_pool_assertion" in sql_text, (
        "v_map_prediction_v2_out_of_pool_assertion not found in 01_feature_helpers.sql. "
        "This view provides the loud-failure contract for out-of-pool picks."
    )


def test_v2_out_of_pool_assertion_view_references_trainable_matches() -> None:
    """AC2: The assertion view must join to trainable veto matches (not all matches)."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    view_start = sql_text.find(
        "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_out_of_pool_assertion"
    )
    assert view_start >= 0
    view_end = sql_text.find("CREATE OR REPLACE", view_start + 100)
    view_section = sql_text[view_start:view_end]

    assert "v_map_prediction_trainable_veto_matches" in view_section, (
        "Out-of-pool assertion view must restrict to trainable veto matches."
    )
    assert "map_pool_version_history" in view_section, (
        "Out-of-pool assertion view must resolve pool from map_pool_version_history."
    )


def test_v2_out_of_pool_assertion_view_has_loud_message() -> None:
    """AC2: The assertion view must include a descriptive assertion_message column."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    view_start = sql_text.find(
        "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_out_of_pool_assertion"
    )
    assert view_start >= 0
    view_end = sql_text.find("CREATE OR REPLACE", view_start + 100)
    view_section = sql_text[view_start:view_end]

    assert "assertion_message" in view_section
    assert "OUT_OF_POOL_PICK" in view_section, (
        "Out-of-pool assertion view must label violations as OUT_OF_POOL_PICK."
    )


def test_v2_pool_row_count_check_view_exists() -> None:
    """AC3: v_map_prediction_v2_pool_row_count_check must exist for DQ gate.

    Non-empty result means a (match,team) pair does not have exactly pool_size
    rows in v2_team_map_opportunities — the invariant is violated.
    """
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_pool_row_count_check" in sql_text, (
        "v_map_prediction_v2_pool_row_count_check not found in 01_feature_helpers.sql."
    )


def test_v2_pool_row_count_check_asserts_per_match_team_grain() -> None:
    """AC3: Row count check view must group by (match_key, team_role)."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    view_start = sql_text.find(
        "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_pool_row_count_check"
    )
    assert view_start >= 0
    view_end = sql_text.find("CREATE OR REPLACE", view_start + 100)
    # Allow view to be the last definition (no following CREATE OR REPLACE)
    if view_end == -1:
        view_section = sql_text[view_start:]
    else:
        view_section = sql_text[view_start:view_end]

    assert "match_key" in view_section
    assert "team_role" in view_section
    assert "GROUP BY" in view_section, (
        "Row count check view must GROUP BY (match_key, team_role)."
    )
    assert "v_map_prediction_v2_team_map_opportunities" in view_section, (
        "Row count check view must read from v2_team_map_opportunities."
    )


def test_v2_pool_row_count_check_compares_to_pool_size() -> None:
    """AC3: Row count check view must compare actual count to expected pool_size."""
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    view_start = sql_text.find(
        "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_pool_row_count_check"
    )
    assert view_start >= 0
    if view_start == -1:
        return
    view_end = sql_text.find("CREATE OR REPLACE", view_start + 100)
    view_section = sql_text[view_start:] if view_end == -1 else sql_text[view_start:view_end]

    assert "pool_size" in view_section, (
        "Row count check view must reference pool_size for comparison."
    )
    assert "ROW_COUNT_MISMATCH" in view_section, (
        "Row count check view must label violations as ROW_COUNT_MISMATCH."
    )


def test_v2_dq_thresholds_yaml_has_assertion_view_references() -> None:
    """AC3: data_quality_thresholds.yaml must reference the assertion views."""
    import yaml  # noqa: PLC0415

    config_path = ROOT_DIR / "config" / "data_quality_thresholds.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))

    v2_pool_cfg = config.get("v2_active_pool", {})
    assert "out_of_pool_assertion_view" in v2_pool_cfg, (
        "data_quality_thresholds.yaml v2_active_pool must name the out_of_pool_assertion_view."
    )
    assert "pool_row_count_check_view" in v2_pool_cfg, (
        "data_quality_thresholds.yaml v2_active_pool must name the pool_row_count_check_view."
    )
    assert (
        v2_pool_cfg["out_of_pool_assertion_view"]
        == "hltv_ml.v_map_prediction_v2_out_of_pool_assertion"
    )
    assert (
        v2_pool_cfg["pool_row_count_check_view"]
        == "hltv_ml.v_map_prediction_v2_pool_row_count_check"
    )


def test_v2_dq_thresholds_yaml_has_row_count_invariant_gate() -> None:
    """AC3: data_quality_thresholds.yaml must have v2_pool_row_count_invariant gate."""
    import yaml  # noqa: PLC0415

    config_path = ROOT_DIR / "config" / "data_quality_thresholds.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))

    assert "v2_pool_row_count_invariant" in config, (
        "data_quality_thresholds.yaml must have v2_pool_row_count_invariant gate."
    )
    invariant_cfg = config["v2_pool_row_count_invariant"]
    assert invariant_cfg.get("max_row_count_mismatch_rate") == 0.0, (
        "max_row_count_mismatch_rate must be 0.0 (zero tolerance)."
    )
    assert invariant_cfg.get("expected_rows_per_team_per_match") == 7, (
        "expected_rows_per_team_per_match must be 7 (current pool size)."
    )


if __name__ == "__main__":
    # Run all unordered team-pick tests
    test_v2_unordered_team_pick_scoring_function_exists()
    test_v2_unordered_team_pick_scoring_function_signature()
    test_v2_unordered_team_pick_scoring_returns_team_role()
    test_v2_unordered_team_pick_scoring_uses_v2_active_pool()
    test_v2_unordered_team_pick_scoring_generates_team_grid()
    test_v2_unordered_team_pick_scoring_outputs_expected_columns()
    test_v2_unordered_team_pick_scoring_no_starter_conditioning()
    test_v2_unordered_team_pick_scoring_leakage_safe()
    test_v2_unordered_team_pick_scoring_alias_exists()
    test_v2_unordered_team_pick_scoring_alias_delegates_to_base()
    test_v2_unordered_team_pick_scoring_function_documentation()

    # Run all ordered team-pick tests
    test_v2_ordered_team_pick_scoring_function_exists()
    test_v2_ordered_team_pick_scoring_function_signature()
    test_v2_ordered_team_pick_scoring_has_starter_columns()
    test_v2_ordered_team_pick_scoring_uses_v2_active_pool()
    test_v2_ordered_team_pick_scoring_has_starter_context_cte()
    test_v2_ordered_team_pick_scoring_generates_team_grid()
    test_v2_ordered_team_pick_scoring_outputs_expected_columns()
    test_v2_ordered_team_pick_scoring_leakage_safe()
    test_v2_ordered_team_pick_scoring_alias_exists()
    test_v2_ordered_team_pick_scoring_alias_delegates_to_base()
    test_v2_ordered_team_pick_scoring_function_documentation()

    # Run all leftover tests
    test_v2_leftover_scoring_function_exists()
    test_v2_leftover_scoring_function_signature()
    test_v2_leftover_scoring_uses_v2_active_pool()
    test_v2_leftover_scoring_no_team_role()
    test_v2_leftover_scoring_no_starter_conditioning()
    test_v2_leftover_scoring_outputs_expected_columns()
    test_v2_leftover_scoring_leakage_safe()
    test_v2_leftover_scoring_alias_exists()
    test_v2_leftover_scoring_alias_delegates_to_base()
    test_v2_leftover_scoring_function_documentation()

    # Run pool versioning / time-aware pool tests
    test_v2_active_map_pool_view_not_static_values_list()
    test_v2_active_map_pool_view_reads_from_version_history()
    test_v2_pool_as_of_function_exists()
    test_v2_pool_as_of_function_takes_date_parameter()
    test_v2_pool_versioning_migration_exists()
    test_v2_pool_versioning_migration_seeds_initial_pool()
    test_v2_pool_versioning_migration_has_assertion_views()
    test_v2_out_of_pool_assertion_view_exists_in_feature_helpers()
    test_v2_out_of_pool_assertion_view_references_trainable_matches()
    test_v2_out_of_pool_assertion_view_has_loud_message()
    test_v2_pool_row_count_check_view_exists()
    test_v2_pool_row_count_check_asserts_per_match_team_grain()
    test_v2_pool_row_count_check_compares_to_pool_size()
    test_v2_dq_thresholds_yaml_has_assertion_view_references()
    test_v2_dq_thresholds_yaml_has_row_count_invariant_gate()

    print("All v2 scoring SQL contracts tests passed!")
