from __future__ import annotations

from pathlib import Path
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm


def test_target_specs_include_v2_registry_targets() -> None:
    unordered = tmm.TARGET_SPECS["team_pick_unordered_v2"]
    assert unordered.label_col == "is_team_pick_unordered_label"
    assert unordered.mode == "binary"
    assert unordered.group_cols == ("match_key", "team_role")

    ordered = tmm.TARGET_SPECS["team_pick_ordered_v2"]
    assert ordered.label_col == "is_team_pick_ordered_label"
    assert ordered.mode == "group_multiclass"
    assert ordered.group_cols == ("match_key", "team_role")

    leftover = tmm.TARGET_SPECS["leftover_v2"]
    assert leftover.label_col == "is_leftover_label"
    assert leftover.mode == "group_multiclass"
    assert leftover.group_cols == ("match_key",)


def test_resolve_runtime_defaults_for_single_v2_targets() -> None:
    unordered_view, unordered_fn = tmm.resolve_runtime_train_view_and_scoring_function(
        requested_targets=["team_pick_unordered_v2"],
        train_view=tmm.DEFAULT_VIEW,
        scoring_function_name=tmm.SCORING_FUNCTION_NAME,
    )
    ordered_view, ordered_fn = tmm.resolve_runtime_train_view_and_scoring_function(
        requested_targets=["team_pick_ordered_v2"],
        train_view=tmm.DEFAULT_VIEW,
        scoring_function_name=tmm.SCORING_FUNCTION_NAME,
    )
    leftover_view, leftover_fn = tmm.resolve_runtime_train_view_and_scoring_function(
        requested_targets=["leftover_v2"],
        train_view=tmm.DEFAULT_VIEW,
        scoring_function_name=tmm.SCORING_FUNCTION_NAME,
    )

    assert unordered_view == "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features"
    assert unordered_fn == "hltv_ml.f_team_pick_unordered_v2_scoring_features"
    assert ordered_view == "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features"
    assert ordered_fn == "hltv_ml.f_team_pick_ordered_v2_scoring_features"
    assert leftover_view == "hltv_ml.v_map_prediction_leftover_v2_training_features"
    assert leftover_fn == "hltv_ml.f_leftover_v2_scoring_features"
