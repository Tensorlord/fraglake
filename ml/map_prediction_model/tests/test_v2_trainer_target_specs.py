from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd
import pytest


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm


def test_v2_target_specs_include_ordered_and_leftover_targets() -> None:
    ordered = tmm.TARGET_SPECS["team_pick_ordered_v2"]
    leftover = tmm.TARGET_SPECS["leftover_v2"]

    assert ordered.label_col == "is_team_pick_ordered_label"
    assert ordered.mode == "group_multiclass"
    assert ordered.primary_metric == "multiclass_logloss"
    assert ordered.group_cols == ("match_key", "team_role")

    assert leftover.label_col == "is_leftover_label"
    assert leftover.mode == "group_multiclass"
    assert leftover.primary_metric == "multiclass_logloss"
    assert leftover.group_cols == ("match_key",)


def test_v1_target_specs_remain_unchanged() -> None:
    occurrence = tmm.TARGET_SPECS["occurrence"]
    decider = tmm.TARGET_SPECS["decider"]
    ordered_matrix = tmm.TARGET_SPECS["ordered_matrix"]

    assert occurrence.label_col == "is_map_occurrence_label"
    assert occurrence.mode == "binary"
    assert occurrence.primary_metric == "binary_logloss"
    assert occurrence.group_cols == ("match_key",)

    assert decider.label_col == "is_decider_map_label"
    assert decider.mode == "group_multiclass"
    assert decider.primary_metric == "multiclass_logloss"
    assert decider.group_cols == ("match_key",)

    assert ordered_matrix.label_col == "is_order_slot_label"
    assert ordered_matrix.mode == "group_multiclass"
    assert ordered_matrix.primary_metric == "multiclass_logloss"
    assert ordered_matrix.group_cols == ("match_key", "order_slot")


def test_build_target_frame_supports_v2_target_labels() -> None:
    ordered_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1"],
            "team_role": ["team_x", "team_y"],
            "candidate_map": ["ancient", "nuke"],
            "is_team_pick_ordered_label": [1, 0],
        }
    )
    leftover_df = pd.DataFrame(
        {
            "match_key": ["m2", "m2"],
            "candidate_map": ["ancient", "nuke"],
            "is_leftover_label": [0, 1],
        }
    )

    ordered_frame = tmm.build_target_frame(ordered_df, tmm.TARGET_SPECS["team_pick_ordered_v2"])
    leftover_frame = tmm.build_target_frame(leftover_df, tmm.TARGET_SPECS["leftover_v2"])

    assert ordered_frame["is_team_pick_ordered_label"].tolist() == [1, 0]
    assert leftover_frame["is_leftover_label"].tolist() == [0, 1]
    assert list(ordered_frame["team_role"]) == ["team_x", "team_y"]
    assert list(leftover_frame["candidate_map"]) == ["ancient", "nuke"]


def test_build_target_frame_requires_ordered_team_role_group_column() -> None:
    ordered_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1"],
            "candidate_map": ["ancient", "nuke"],
            "is_team_pick_ordered_label": [1, 0],
        }
    )

    with pytest.raises(ValueError, match="Missing group columns in dataframe"):
        tmm.build_target_frame(ordered_df, tmm.TARGET_SPECS["team_pick_ordered_v2"])


def test_build_target_frame_leftover_v2_rejects_all_null_labels() -> None:
    leftover_df = pd.DataFrame(
        {
            "match_key": ["m2", "m2"],
            "candidate_map": ["ancient", "nuke"],
            "is_leftover_label": [None, None],
        }
    )

    with pytest.raises(ValueError, match="No rows with non-null target for leftover_v2"):
        tmm.build_target_frame(leftover_df, tmm.TARGET_SPECS["leftover_v2"])


def test_resolve_runtime_defaults_for_v2_targets() -> None:
    unordered_view, unordered_function, unordered_sql = tmm.resolve_runtime_training_artifacts(
        requested_targets=["team_pick_unordered_v2"],
        train_view=tmm.DEFAULT_VIEW,
        scoring_function_name=tmm.SCORING_FUNCTION_NAME,
        scoring_sql_path=tmm.DEFAULT_SCORING_SQL_PATH,
    )
    ordered_view, ordered_function, ordered_sql = tmm.resolve_runtime_training_artifacts(
        requested_targets=["team_pick_ordered_v2"],
        train_view=tmm.DEFAULT_VIEW,
        scoring_function_name=tmm.SCORING_FUNCTION_NAME,
        scoring_sql_path=tmm.DEFAULT_SCORING_SQL_PATH,
    )
    leftover_view, leftover_function, leftover_sql = tmm.resolve_runtime_training_artifacts(
        requested_targets=["leftover_v2"],
        train_view=tmm.DEFAULT_VIEW,
        scoring_function_name=tmm.SCORING_FUNCTION_NAME,
        scoring_sql_path=tmm.DEFAULT_SCORING_SQL_PATH,
    )

    assert unordered_view == tmm.DEFAULT_TEAM_PICK_UNORDERED_V2_VIEW
    assert unordered_function == tmm.TEAM_PICK_UNORDERED_V2_SCORING_FUNCTION_NAME
    assert Path(unordered_sql).name == "03_upcoming_match_scoring_function.sql"

    assert ordered_view == tmm.DEFAULT_TEAM_PICK_ORDERED_V2_VIEW
    assert ordered_function == tmm.TEAM_PICK_ORDERED_V2_SCORING_FUNCTION_NAME
    assert Path(ordered_sql).name == "03_upcoming_match_scoring_function.sql"

    assert leftover_view == tmm.DEFAULT_LEFTOVER_V2_VIEW
    assert leftover_function == tmm.LEFTOVER_V2_SCORING_FUNCTION_NAME
    assert Path(leftover_sql).name == "03_upcoming_match_scoring_function.sql"


def test_v2_experiment_contracts_capture_optional_match_format_and_bo1_behavior() -> None:
    unordered_contract = tmm.resolve_target_experiment_contract("team_pick_unordered_v2")
    ordered_contract = tmm.resolve_target_experiment_contract("team_pick_ordered_v2")
    leftover_contract = tmm.resolve_target_experiment_contract("leftover_v2")

    for contract in (unordered_contract, ordered_contract, leftover_contract):
        assert contract["minimum_required_fields"] == ["team1_hltv_id", "team2_hltv_id", "best_of"]
        assert contract["optional_feature_fields"] == ["match_format"]

    assert unordered_contract["supported_best_of_values"] == [3, 5]
    assert unordered_contract["best_of_1_behavior"] == "not_applicable"
    assert ordered_contract["target_specific_required_fields"] == ["starting_team"]
    assert ordered_contract["best_of_1_behavior"] == "not_applicable"
    assert leftover_contract["supported_best_of_values"] == [1, 3, 5]
    assert leftover_contract["best_of_1_behavior"] == "supported"


def test_target_mode_enum_values_match_legacy_string_literals() -> None:
    # Enum values must equal the pre-existing string literals
    # byte-for-byte so `target_spec.mode == "binary"` comparisons keep working.
    assert tmm.TargetMode.BINARY.value == "binary"
    assert tmm.TargetMode.GROUP_MULTICLASS.value == "group_multiclass"
    assert tmm.TargetMode.BINARY == "binary"
    assert tmm.TargetMode.GROUP_MULTICLASS == "group_multiclass"


def test_target_spec_mode_is_validated_targetmode_enum_at_construction() -> None:
    valid_spec = tmm.TargetSpec(
        name="valid",
        label_col="some_label",
        mode="binary",
        primary_metric="binary_logloss",
        group_cols=("match_key",),
    )

    assert isinstance(valid_spec.mode, tmm.TargetMode)
    assert valid_spec.mode == tmm.TargetMode.BINARY
    assert valid_spec.mode == "binary"

    with pytest.raises(ValueError):
        tmm.TargetSpec(
            name="invalid",
            label_col="some_label",
            mode="not_a_real_mode",
            primary_metric="binary_logloss",
            group_cols=("match_key",),
        )

    with pytest.raises(ValueError):
        tmm.TargetMode("not_a_real_mode")


def test_target_spec_mode_idempotent_with_already_enum_value() -> None:
    # (a) Constructing TargetSpec from an already-TargetMode value is idempotent.
    enum_mode = tmm.TargetMode.GROUP_MULTICLASS
    spec_from_enum = tmm.TargetSpec(
        name="idempotent",
        label_col="some_label",
        mode=enum_mode,
        primary_metric="multiclass_logloss",
        group_cols=("match_key",),
    )

    assert spec_from_enum.mode is tmm.TargetMode.GROUP_MULTICLASS
    assert isinstance(spec_from_enum.mode, tmm.TargetMode)
    assert spec_from_enum.mode == "group_multiclass"


def test_target_mode_json_serialization() -> None:
    # (b) Mode serializes to plain string end-to-end via JSON dumps.
    # The str-mixin ensures json.dumps respects the .value, not the Enum repr.
    data = {"mode": tmm.TargetMode.BINARY}
    serialized = json.dumps(data)
    assert serialized == '{"mode": "binary"}'

    # Verify round-trip: deserialize and reconstruct enum.
    deserialized = json.loads(serialized)
    mode_from_json = tmm.TargetMode(deserialized["mode"])
    assert mode_from_json == tmm.TargetMode.BINARY


def test_experiment_matrix_scopes_training_to_v2_targets_and_match_format_toggle() -> None:
    cfg = json.loads((ROOT_DIR / "config" / "retraining_experiment_matrix.yaml").read_text(encoding="utf-8"))

    assert cfg["training"]["args"]["targets"] == "leftover_v2,team_pick_ordered_v2,team_pick_unordered_v2"
    assert cfg["training"]["args"]["models"] == "logit,rf,gbt"
    assert cfg["experiment_matrix"]["targets"] == [
        "leftover_v2",
        "team_pick_ordered_v2",
        "team_pick_unordered_v2",
    ]
    assert cfg["experiment_matrix"]["models"] == ["logit", "rf", "gbt"]
    assert [profile["feature_profile"] for profile in cfg["experiment_matrix"]["feature_profiles"]] == [
        "full",
        "no_match_format",
    ]
    assert cfg["experiment_matrix"]["weighting_regimes"] == ["uniform", "balanced_best_of"]

