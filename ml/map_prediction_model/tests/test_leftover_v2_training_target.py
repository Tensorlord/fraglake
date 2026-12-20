"""Tests for v2 leftover training target."""

from __future__ import annotations

from pathlib import Path
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


def _read_sql(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _extract_view(sql_text: str, view_name: str) -> str:
    view_start = sql_text.find(f"CREATE OR REPLACE VIEW {view_name} AS")
    assert view_start != -1
    view_end = sql_text.find("CREATE OR REPLACE VIEW", view_start + 100)
    if view_end == -1:
        view_end = len(sql_text)
    return sql_text[view_start:view_end]


def _extract_function(sql_text: str, function_name: str) -> str:
    function_start = sql_text.find(f"CREATE OR REPLACE FUNCTION {function_name}(")
    assert function_start != -1
    function_end = sql_text.find("CREATE OR REPLACE FUNCTION", function_start + 100)
    if function_end == -1:
        function_end = len(sql_text)
    return sql_text[function_start:function_end]


def test_leftover_v2_training_view_exists() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_leftover_v2_training_features AS" in sql_text


def test_leftover_v2_filters_to_active_pool() -> None:
    target_sql = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    scoring_sql = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    view_section = _extract_view(
        target_sql,
        "hltv_ml.v_map_prediction_leftover_v2_training_features",
    )
    function_section = _extract_function(
        scoring_sql,
        "hltv_ml.f_leftover_v2_scoring_features",
    )

    assert "f_leftover_v2_scoring_features" in view_section
    assert "v_map_prediction_v2_match_map_outcomes" in view_section
    assert "v_map_prediction_v2_active_map_pool" in function_section
    assert "v_map_prediction_v2_active_map_pool" in helper_sql


def test_leftover_v2_correct_grain() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_leftover_v2_training_features",
    )

    assert "match_key" in view_section
    assert "candidate_map" in view_section
    assert "'team_x'" not in view_section
    assert "'team_y'" not in view_section


def test_leftover_v2_has_correct_label() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_leftover_v2_training_features",
    )

    assert "is_leftover_label" in view_section


def test_leftover_v2_uses_veto_leftover_events() -> None:
    target_sql = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    view_section = _extract_view(
        target_sql,
        "hltv_ml.v_map_prediction_leftover_v2_training_features",
    )
    helper_section = _extract_view(
        helper_sql,
        "hltv_ml.v_map_prediction_v2_match_map_outcomes",
    )

    assert "v_map_prediction_v2_match_map_outcomes" in view_section
    assert "v_map_prediction_team_veto_events" in helper_section
    assert "leftover_map_by_match AS (" in helper_section
    assert "is_leftover_map" in helper_section


def test_leftover_v2_filters_leftover_to_active_pool() -> None:
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    helper_section = _extract_view(
        helper_sql,
        "hltv_ml.v_map_prediction_v2_match_map_outcomes",
    )

    assert "CROSS JOIN hltv_ml.v_map_prediction_v2_active_map_pool pool" in helper_section
    assert "IN (SELECT map_name FROM hltv_ml.v_map_prediction_v2_active_map_pool)" in helper_section


def test_veto_format_audit_views_exist_with_expected_templates() -> None:
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_veto_format_audit AS" in sql_text
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_veto_format_audit_summary AS" in sql_text
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_trainable_veto_matches AS" in sql_text
    assert "ban,ban,ban,ban,ban,ban,leftover" in sql_text
    assert "ban,ban,pick,pick,ban,ban,leftover" in sql_text
    assert "ban,ban,pick,pick,pick,pick,leftover" in sql_text
    assert "WHEN mt.veto_step_count <> 7 THEN 'invalid_step_count'" in sql_text


def test_leftover_v2_excludes_non_trainable_veto_matches() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_leftover_v2_training_features",
    )

    assert "v_map_prediction_trainable_veto_matches" in view_section


def test_leftover_v2_excludes_legacy_maps() -> None:
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    helper_section = _extract_view(
        helper_sql,
        "hltv_ml.v_map_prediction_v2_active_map_pool",
    )

    # Active pool is sourced from the versioned
    # map_pool_version_history table; map membership lives in the migration seed.
    assert "map_pool_version_history" in helper_section
    assert "'train'" not in helper_section

    pool_seed = _read_sql(ROOT_DIR / "migrations" / "20260531_v2_pool_versioning.sql")
    seed_array = pool_seed.split("ARRAY[", 1)[1].split("]", 1)[0]
    assert "'dust'" in seed_array
    assert "'train'" not in seed_array


def test_leftover_v2_works_for_all_formats() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_leftover_v2_training_features",
    )

    assert "slot_count" not in view_section
    assert "is_supported_best_of" not in view_section
    assert "IN (1, 3, 5)" not in view_section


def test_v1_decider_unchanged() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_training_features AS" in sql_text
    assert "is_decider_map_label" in sql_text


if __name__ == "__main__":
    test_leftover_v2_training_view_exists()
    test_leftover_v2_filters_to_active_pool()
    test_leftover_v2_correct_grain()
    test_leftover_v2_has_correct_label()
    test_leftover_v2_uses_veto_leftover_events()
    test_leftover_v2_filters_leftover_to_active_pool()
    test_leftover_v2_excludes_legacy_maps()
    test_leftover_v2_works_for_all_formats()
    test_v1_decider_unchanged()
    print("All leftover v2 training target tests passed!")
