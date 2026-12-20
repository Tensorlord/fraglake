"""Tests for v2 team-pick training targets."""

from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd
import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm
from v2_config import V2_TEAM_PICK_TARGETS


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


def test_team_pick_unordered_v2_training_view_exists() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features AS" in sql_text


def test_team_pick_unordered_v2_filters_to_active_pool() -> None:
    target_sql = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    scoring_sql = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    view_section = _extract_view(
        target_sql,
        "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features",
    )
    function_section = _extract_function(
        scoring_sql,
        "hltv_ml.f_team_pick_unordered_v2_scoring_features",
    )

    assert "f_team_pick_unordered_v2_scoring_features" in view_section
    assert "v_map_prediction_v2_team_map_opportunities" in view_section
    assert "v_map_prediction_v2_active_map_pool" in function_section
    assert "v_map_prediction_v2_active_map_pool" in helper_sql


def test_team_pick_unordered_v2_correct_grain() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features",
    )

    assert "team_role" in view_section
    assert "candidate_map" in view_section
    assert "match_key" in view_section


def test_team_pick_unordered_v2_has_correct_label() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features",
    )

    assert "is_team_pick_unordered_label" in view_section


def test_team_pick_unordered_v2_uses_veto_pick_events() -> None:
    target_sql = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    view_section = _extract_view(
        target_sql,
        "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features",
    )
    helper_section = _extract_view(
        helper_sql,
        "hltv_ml.v_map_prediction_v2_match_map_outcomes",
    )

    assert "v_map_prediction_v2_team_map_opportunities" in view_section
    assert "v_map_prediction_team_veto_events" in helper_section
    assert "ve.veto_action = 'pick'" in helper_section
    assert "pick_flag" in helper_section


def test_team_pick_unordered_v2_excludes_train() -> None:
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    helper_section = _extract_view(
        helper_sql,
        "hltv_ml.v_map_prediction_v2_active_map_pool",
    )

    # The active pool is now sourced from the versioned
    # map_pool_version_history table instead of a static VALUES list, so the
    # map names live in the versioning migration's seed rather than inline here.
    assert "map_pool_version_history" in helper_section
    assert "'train'" not in helper_section

    pool_seed = _read_sql(ROOT_DIR / "migrations" / "20260531_v2_pool_versioning.sql")
    seed_array = pool_seed.split("ARRAY[", 1)[1].split("]", 1)[0]
    assert "'ancient'" in seed_array
    assert "'overpass'" in seed_array
    assert "'train'" not in seed_array


def test_team_pick_unordered_v2_creates_team_grid() -> None:
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    scoring_sql = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    helper_section = _extract_view(
        helper_sql,
        "hltv_ml.v_map_prediction_v2_team_map_opportunities",
    )
    function_section = _extract_function(
        scoring_sql,
        "hltv_ml.f_team_pick_unordered_v2_scoring_features",
    )

    assert "UNION ALL" in helper_section
    assert "'team_x' AS team_role" in helper_section
    assert "'team_y' AS team_role" in helper_section
    assert "team_grid AS (" in function_section


def test_team_pick_unordered_v2_no_starter_conditioning() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features",
    )

    assert "starting_team_hltv_id" not in view_section
    assert "starting_team_side" not in view_section
    assert "v_map_prediction_ordered_starter_derivation" not in view_section


def test_team_pick_unordered_v2_excludes_non_trainable_veto_matches() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features",
    )

    assert "v_map_prediction_trainable_veto_matches" in view_section


def test_v1_targets_unchanged() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_training_features AS" in sql_text
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_training_features AS" in sql_text
    assert "is_map_occurrence_label" in sql_text
    assert "is_decider_map_label" in sql_text
    assert "is_order_slot_label" in sql_text


def test_team_pick_ordered_v2_training_view_exists() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features AS" in sql_text


def test_team_pick_ordered_v2_filters_to_active_pool() -> None:
    target_sql = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    helper_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    scoring_sql = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    view_section = _extract_view(
        target_sql,
        "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features",
    )
    function_section = _extract_function(
        scoring_sql,
        "hltv_ml.f_team_pick_ordered_v2_scoring_features",
    )

    assert "f_team_pick_ordered_v2_scoring_features" in view_section
    assert "v_map_prediction_v2_team_map_opportunities" in view_section
    assert "v_map_prediction_v2_active_map_pool" in function_section
    assert "v_map_prediction_v2_active_map_pool" in helper_sql


def test_team_pick_ordered_v2_correct_grain_with_starter() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features",
    )

    assert "team_role" in view_section
    assert "candidate_map" in view_section
    assert "starting_team_hltv_id" in view_section
    assert "starting_team_side" in view_section


def test_team_pick_ordered_v2_has_correct_label() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features",
    )

    assert "is_team_pick_ordered_label" in view_section


def test_team_pick_ordered_v2_uses_starter_derivation() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features",
    )

    assert "v_map_prediction_ordered_starter_derivation" in view_section
    assert "starter_derivation_status = 'ok'" in view_section


def test_team_pick_ordered_v2_excludes_invalid_starter() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features",
    )

    assert "starter_derivation_status = 'ok'" in view_section
    assert "valid_starter_matches" in view_section


def test_team_pick_ordered_v2_has_starter_columns() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features",
    )

    assert "starting_team_hltv_id" in view_section
    assert "starting_team_side" in view_section


def test_team_pick_ordered_v2_excludes_non_trainable_veto_matches() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")
    view_section = _extract_view(
        sql_text,
        "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features",
    )

    assert "v_map_prediction_trainable_veto_matches" in view_section


# ---------------------------------------------------------------------------
# Python-level tests: Bo1 exclusion from team-pick training frames
# ---------------------------------------------------------------------------

def _make_team_pick_frame(best_of_values: list[int], label_col: str) -> pd.DataFrame:
    """Build a minimal synthetic training frame with the given best_of values.

    Includes 'team_role' so that _validate_group_columns is satisfied for the
    team-pick TargetSpecs whose group_cols contain ('match_key', 'team_role').
    """
    n = len(best_of_values)
    return pd.DataFrame(
        {
            "match_key": [f"match_{i}" for i in range(n)],
            "team_role": ["team_x"] * n,
            "starting_team_side": ["team_x"] * n,
            "best_of": best_of_values,
            label_col: [1] * n,  # all rows have a non-null label
        }
    )


@pytest.mark.parametrize("target_name", sorted(V2_TEAM_PICK_TARGETS))
def test_build_target_frame_excludes_bo1_for_team_pick(target_name: str) -> None:
    """build_target_frame must drop Bo1 rows for team-pick targets."""
    target_spec = tmm.TARGET_SPECS[target_name]
    # Frame with 3 Bo1, 5 Bo3, 2 Bo5
    df = _make_team_pick_frame(
        best_of_values=[1, 1, 1, 3, 3, 3, 3, 3, 5, 5],
        label_col=target_spec.label_col,
    )
    result = tmm.build_target_frame(df, target_spec)

    bo1_rows = result[result["best_of"] == 1]
    assert len(bo1_rows) == 0, (
        f"build_target_frame left {len(bo1_rows)} Bo1 rows for {target_name}; "
        f"Bo1 has no team pick and must be excluded."
    )
    # Non-Bo1 rows must be preserved
    assert len(result) == 7


@pytest.mark.parametrize("target_name", sorted(V2_TEAM_PICK_TARGETS))
def test_build_target_frame_bo1_only_raises_for_team_pick(target_name: str) -> None:
    """build_target_frame must raise ValueError when only Bo1 rows exist for team-pick."""
    target_spec = tmm.TARGET_SPECS[target_name]
    df = _make_team_pick_frame(best_of_values=[1, 1, 1], label_col=target_spec.label_col)

    with pytest.raises(ValueError, match="No rows with non-null target"):
        tmm.build_target_frame(df, target_spec)


@pytest.mark.parametrize("target_name", sorted(V2_TEAM_PICK_TARGETS))
def test_build_target_frame_without_best_of_column_does_not_drop(target_name: str) -> None:
    """If best_of column is absent, no Bo1 filtering is applied (graceful fallback)."""
    target_spec = tmm.TARGET_SPECS[target_name]
    n = 5
    df = pd.DataFrame(
        {
            "match_key": [f"match_{i}" for i in range(n)],
            "team_role": ["team_x"] * n,
            "starting_team_side": ["team_x"] * n,
            target_spec.label_col: [1] * n,
            # intentionally no 'best_of' column
        }
    )
    result = tmm.build_target_frame(df, target_spec)
    assert len(result) == n


def test_build_target_frame_leftover_v2_retains_bo1() -> None:
    """build_target_frame must NOT drop Bo1 rows for leftover_v2."""
    target_spec = tmm.TARGET_SPECS["leftover_v2"]
    df = _make_team_pick_frame(
        best_of_values=[1, 1, 3, 3, 5],
        label_col=target_spec.label_col,
    )
    result = tmm.build_target_frame(df, target_spec)

    # All 5 rows must survive (Bo1 is valid for leftover)
    assert len(result) == 5
    assert (result["best_of"] == 1).sum() == 2


if __name__ == "__main__":
    test_team_pick_unordered_v2_training_view_exists()
    test_team_pick_unordered_v2_filters_to_active_pool()
    test_team_pick_unordered_v2_correct_grain()
    test_team_pick_unordered_v2_has_correct_label()
    test_team_pick_unordered_v2_uses_veto_pick_events()
    test_team_pick_unordered_v2_excludes_train()
    test_team_pick_unordered_v2_creates_team_grid()
    test_team_pick_unordered_v2_no_starter_conditioning()
    test_team_pick_ordered_v2_training_view_exists()
    test_team_pick_ordered_v2_filters_to_active_pool()
    test_team_pick_ordered_v2_correct_grain_with_starter()
    test_team_pick_ordered_v2_has_correct_label()
    test_team_pick_ordered_v2_uses_starter_derivation()
    test_team_pick_ordered_v2_excludes_invalid_starter()
    test_team_pick_ordered_v2_has_starter_columns()
    test_v1_targets_unchanged()
    print("All team pick v2 training target tests passed!")
