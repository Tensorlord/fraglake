from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd
import pytest


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm


def test_parse_args_feature_profile_defaults_preserve_legacy_behavior(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["train_map1_model.py"])

    args = tmm.parse_args()

    assert args.feature_profile is None
    assert args.include_features == []
    assert args.exclude_features == []
    assert args.model_hyperparams_json == "{}"
    assert args.sample_weighting_regime == tmm.SAMPLE_WEIGHTING_UNIFORM
    assert args.training_frame_parquet is None


def test_resolve_feature_profile_defaults_to_full_contract() -> None:
    available = ["best_of", "match_format", "candidate_map", "x_ban_rate_all"]

    profile = tmm.resolve_feature_profile(
        available_feature_columns=available,
        requested_profile=None,
        include_features=[],
        exclude_features=[],
    )

    assert profile.base_profile == tmm.FEATURE_PROFILE_FULL
    assert profile.resolved_feature_columns == available


def test_resolve_feature_profile_no_match_format_excludes_match_format() -> None:
    available = ["best_of", "match_format", "candidate_map"]

    profile = tmm.resolve_feature_profile(
        available_feature_columns=available,
        requested_profile=tmm.FEATURE_PROFILE_NO_MATCH_FORMAT,
        include_features=[],
        exclude_features=[],
    )

    assert profile.resolved_feature_columns == ["best_of", "candidate_map"]


def test_resolve_feature_profile_include_exclude_compose_with_exclude_precedence() -> None:
    available = ["best_of", "candidate_map", "x_ban_rate_all", "x_pick_rate_all", "x_win_rate_30d"]

    profile = tmm.resolve_feature_profile(
        available_feature_columns=available,
        requested_profile=tmm.FEATURE_PROFILE_VETO_ONLY_CORE,
        include_features=["x_win_rate_30d"],
        exclude_features=["candidate_map", "x_win_rate_30d"],
    )

    assert profile.resolved_feature_columns == ["best_of", "x_ban_rate_all", "x_pick_rate_all"]


def test_resolve_feature_profile_veto_only_core_is_deterministic() -> None:
    available = [
        "best_of",
        "match_format",
        "candidate_map",
        "x_ban_rate_all",
        "y_pick_rate_90d",
        "x_win_rate_30d",
        "h2h_match_count_all",
    ]

    profile = tmm.resolve_feature_profile(
        available_feature_columns=available,
        requested_profile=tmm.FEATURE_PROFILE_VETO_ONLY_CORE,
        include_features=[],
        exclude_features=[],
    )

    assert profile.resolved_feature_columns == [
        "best_of",
        "candidate_map",
        "x_ban_rate_all",
        "y_pick_rate_90d",
    ]


def test_load_model_hyperparameters_rejects_unknown_models() -> None:
    with pytest.raises(ValueError, match="models not requested"):
        tmm._load_model_hyperparameters('{"rf":{"n_estimators":200}}', requested_models=["logit"])


def test_resolve_model_hyperparameters_merges_overrides() -> None:
    resolved = tmm.resolve_model_hyperparameters(
        "rf",
        random_state=42,
        model_hyperparameters={"n_estimators": 200, "max_depth": 8},
    )

    assert resolved["n_estimators"] == 200
    assert resolved["max_depth"] == 8
    assert resolved["random_state"] == 42
    assert resolved["min_samples_leaf"] == 3


def test_resolve_model_hyperparameters_supports_gbt_family() -> None:
    resolved = tmm.resolve_model_hyperparameters(
        "gbt",
        random_state=42,
        model_hyperparameters={"max_depth": 4},
    )

    assert resolved["max_depth"] == 4
    assert resolved["max_iter"] == 300
    assert resolved["random_state"] == 42


def test_resolve_feature_profile_rejects_unknown_include_column() -> None:
    with pytest.raises(ValueError, match="unknown feature columns"):
        tmm.resolve_feature_profile(
            available_feature_columns=["candidate_map", "x_ban_rate_all"],
            requested_profile=tmm.FEATURE_PROFILE_FULL,
            include_features=["missing_feature"],
            exclude_features=[],
        )


def test_compute_sample_weights_balanced_best_of_reduces_majority_format_domination() -> None:
    frame = pd.DataFrame({"best_of": [1, 3, 3, 3, 5, 5]})

    weights = tmm.compute_sample_weights(frame, regime=tmm.SAMPLE_WEIGHTING_BALANCED_BEST_OF)

    assert weights is not None
    assert pytest.approx(weights[0]) == 2.0
    assert pytest.approx(weights[1]) == pytest.approx(weights[2]) == pytest.approx(weights[3]) == 2.0 / 3.0
    assert pytest.approx(weights[4]) == pytest.approx(weights[5]) == 1.0


def test_enforce_temporal_feature_policy_rejects_raw_datetime_columns() -> None:
    schema = [
        tmm.ColumnSchema(name="candidate_map", sql_type="TEXT"),
        tmm.ColumnSchema(name="match_datetime_feature", sql_type="TIMESTAMP"),
    ]

    with pytest.raises(ValueError, match="Temporal feature policy violation"):
        tmm.enforce_temporal_feature_policy(
            scoring_schema=schema,
            feature_columns=["candidate_map", "match_datetime_feature"],
        )


def test_enforce_temporal_feature_policy_allows_approved_temporal_transforms() -> None:
    schema = [
        tmm.ColumnSchema(name="x_days_since_last_match", sql_type="NUMERIC"),
        tmm.ColumnSchema(name="x_win_rate_30d", sql_type="NUMERIC"),
        tmm.ColumnSchema(name="x_rank_asof", sql_type="NUMERIC"),
    ]

    policy = tmm.enforce_temporal_feature_policy(
        scoring_schema=schema,
        feature_columns=["x_days_since_last_match", "x_win_rate_30d", "x_rank_asof"],
    )

    assert policy["version"] == "temporal_policy_v1"
    assert [row["column"] for row in policy["approved_feature_columns"]] == [
        "x_days_since_last_match",
        "x_win_rate_30d",
        "x_rank_asof",
    ]
