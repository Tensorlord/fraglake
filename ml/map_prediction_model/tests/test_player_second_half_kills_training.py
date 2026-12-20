from __future__ import annotations

import sys
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pandas as pd
import pytest
from sklearn.base import BaseEstimator, RegressorMixin

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import player_second_half_kills_training as training


class _ConstantRegressor(BaseEstimator, RegressorMixin):
    def __init__(self, value: float = 10.0) -> None:
        self.value = value

    def fit(self, X: Any, y: Any, **kwargs: Any) -> "_ConstantRegressor":
        return self

    def predict(self, X: Any) -> np.ndarray:
        return np.full(getattr(X, "shape", [len(X)])[0], self.value, dtype=float)


class _ImportanceRegressor(_ConstantRegressor):
    def fit(self, X: Any, y: Any) -> "_ImportanceRegressor":
        feature_count = int(getattr(X, "shape", [0, 0])[1])
        self.feature_importances_ = np.arange(1, feature_count + 1, dtype=float)
        return self


def _minimal_feature_spec() -> training.FeatureSpec:
    contract = training.build_preprocessing_contract(
        feature_columns=["first_half_kills"],
        categorical_columns=[],
        numeric_columns=["first_half_kills"],
        forced_categorical_columns=[],
    )
    return training.FeatureSpec(
        model_family="test",
        identity_mode=training.IDENTITY_MODE_NONE,
        feature_columns=("first_half_kills",),
        categorical_columns=(),
        numeric_columns=("first_half_kills",),
        preprocessing_kind=training.PREPROCESSING_KIND_SKLEARN,
        preprocessing_contract=contract,
        preprocessing_contract_hash=training.preprocessing_contract_hash(contract),
    )


def _diagnostic_feature_spec(
    *,
    model_family: str,
    identity_mode: str = training.IDENTITY_MODE_NONE,
) -> training.FeatureSpec:
    feature_columns = ["first_half_kills"]
    categorical_columns: list[str] = []
    numeric_columns = ["first_half_kills"]
    preprocessing_kind = training.PREPROCESSING_KIND_SKLEARN
    if identity_mode == training.IDENTITY_MODE_CATBOOST_STEAM_ID:
        feature_columns.append(training.IDENTITY_FEATURE_COLUMN)
        categorical_columns.append(training.IDENTITY_FEATURE_COLUMN)
        preprocessing_kind = training.PREPROCESSING_KIND_CATBOOST_NATIVE
    contract = training.build_preprocessing_contract(
        feature_columns=feature_columns,
        categorical_columns=categorical_columns,
        numeric_columns=numeric_columns,
        forced_categorical_columns=categorical_columns,
    )
    if preprocessing_kind == training.PREPROCESSING_KIND_CATBOOST_NATIVE:
        contract = {
            **contract,
            "contract_kind": training.PREPROCESSING_KIND_CATBOOST_NATIVE,
        }
    return training.FeatureSpec(
        model_family=model_family,
        identity_mode=identity_mode,
        feature_columns=tuple(feature_columns),
        categorical_columns=tuple(categorical_columns),
        numeric_columns=tuple(numeric_columns),
        preprocessing_kind=preprocessing_kind,
        preprocessing_contract=contract,
        preprocessing_contract_hash=training.preprocessing_contract_hash(contract),
    )


def _constant_model_result() -> training.ModelResult:
    return training.ModelResult(
        name="constant",
        family="test",
        objective=None,
        estimator=_ConstantRegressor(value=5.0),
        metrics={},
        predictions=np.array([], dtype=float),
        effective_params={},
        library_versions={},
        device_mode="cpu",
        gpu_id=None,
        cpu_fallback_used=False,
        cpu_fallback_reason=None,
        gpu_runtime_evidence={},
        feature_spec=_minimal_feature_spec(),
    )


def _diagnostic_model_result(
    *,
    name: str,
    family: str,
    feature_spec: training.FeatureSpec,
    holdout_mae: float,
    predictions: list[float],
) -> training.ModelResult:
    return training.ModelResult(
        name=name,
        family=family,
        objective=None,
        estimator=_ConstantRegressor(value=0.0),
        metrics={"holdout_mae": holdout_mae},
        predictions=np.asarray(predictions, dtype=float),
        effective_params={},
        library_versions={},
        device_mode="cpu",
        gpu_id=None,
        cpu_fallback_used=False,
        cpu_fallback_reason=None,
        gpu_runtime_evidence={},
        feature_spec=feature_spec,
    )


def _fixture_frame(match_count: int = 6) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    base = pd.Timestamp("2025-01-01 12:00:00")
    for match_idx in range(match_count):
        label = 2 if match_idx < match_count - 2 else 10
        for player_idx in range(2):
            rows.append(
                {
                    "match_id": 1000 + match_idx,
                    "map_partition": 1,
                    "player_steam_id": f"7656119800000{match_idx}{player_idx}",
                    "target_name": training.TARGET_NAME,
                    "dataset_contract_version": "player_second_half_kills_v1.0",
                    "match_key": f"m_{match_idx:03d}",
                    "match_date": str((base + pd.Timedelta(days=match_idx)).date()),
                    "match_datetime": base + pd.Timedelta(days=match_idx),
                    "map_name": ["ancient", "mirage"][match_idx % 2],
                    "active_v1_map_pool_member": 1,
                    "contact_features_joined": 1,
                    "rolling_priors_joined": 1,
                    "halftime_ct_score": 6 + (match_idx % 2),
                    "halftime_t_score": 6 - (match_idx % 2),
                    "first_half_side": "CT" if player_idx == 0 else "T",
                    "second_half_side": "T" if player_idx == 0 else "CT",
                    "halftime_score_diff_ct": match_idx - 3,
                    "contact_history_depth_bucket": ["none", "low", "medium"][match_idx % 3],
                    "prior_history_depth_bucket": ["none", "low", "medium", "high"][match_idx % 4],
                    "player_recent_prior_match_count": match_idx,
                    "player_recent_kills_per_round_prior_3": None if match_idx == 0 else 0.55 + match_idx / 100.0,
                    "team_pace_prior_match_count": match_idx + 1,
                    "team_kills_per_round_prior_10": 4.2 + match_idx / 10.0,
                    "opponent_defense_prior_match_count": match_idx + 2,
                    "opponent_deaths_allowed_per_round_prior_10": 3.8 + match_idx / 10.0,
                    "first_half_player_rounds": 12,
                    "first_half_kills": match_idx + player_idx,
                    "first_half_weapon_kills": match_idx + player_idx,
                    "first_half_damage_dealt": 80.0 + match_idx,
                    "first_half_economy_source_rounds": 12,
                    "first_half_start_money_observed_rounds": 0,
                    "first_half_start_money_null_rounds": 12,
                    "first_half_start_equipment_value_observed_rounds": 0,
                    "first_half_start_equipment_value_null_rounds": 12,
                    "first_half_start_money_available_rate": 0.0,
                    "first_half_start_equipment_value_available_rate": 0.0,
                    "first_half_buy_type_observed_rounds": 0,
                    "first_half_buy_type_null_rounds": 12,
                    "first_half_buy_type_available_rate": 0.0,
                    "first_half_money_equipment_complete": 0,
                    "first_half_buy_type_complete": 0,
                    "first_half_avg_start_money": None,
                    "first_half_avg_start_equipment_value": None,
                    "first_half_eco_rounds": None,
                    "first_half_force_rounds": None,
                    "first_half_full_buy_rounds": None,
                    "player_contact_prior_event_count": match_idx * 2,
                    "future_round_count": 8,
                    "player_future_round_count": 8,
                    "future_kills_r13_plus": label + player_idx,
                }
            )
    return pd.DataFrame(rows)


def _seen_unseen_identity_frame() -> pd.DataFrame:
    df = _fixture_frame(match_count=4)
    player_ids_by_match = {
        "m_000": ["seen_player", "train_only_player"],
        "m_001": ["seen_player", "train_only_player"],
        "m_002": ["seen_player", "train_only_player"],
        "m_003": ["seen_player", "unseen_player"],
    }
    for match_key, player_ids in player_ids_by_match.items():
        match_rows = df.index[df["match_key"] == match_key].tolist()
        for row_index, player_id in zip(match_rows, player_ids):
            df.loc[row_index, "player_steam_id"] = player_id
    holdout_rows = df.index[df["match_key"] == "m_003"].tolist()
    df.loc[holdout_rows[0], "future_kills_r13_plus"] = 3.0
    df.loc[holdout_rows[1], "future_kills_r13_plus"] = 7.0
    return df


def test_parse_model_list_keeps_dummy_baseline_and_rejects_unknown() -> None:
    assert training.parse_model_list("xgb_poisson") == ("dummy", "xgb_poisson")
    with pytest.raises(ValueError, match="Unsupported"):
        training.parse_model_list("dummy,unknown")


def test_chronological_split_uses_latest_matches_for_holdout() -> None:
    df = _fixture_frame(match_count=5)

    split = training.chronological_train_holdout_split(df, holdout_fraction=0.4)

    assert split.summary["split_type"] == "chronological_holdout"
    assert split.summary["random_split_used"] is False
    assert split.train_df["match_datetime"].max() < split.holdout_df["match_datetime"].min()
    assert set(split.holdout_df["match_key"]) == {"m_003", "m_004"}


def test_gpu_model_params_are_explicit() -> None:
    expected_objectives = {
        "xgb_poisson": "count:poisson",
        "xgb_squarederror": "reg:squarederror",
        "xgb_pseudohuber": "reg:pseudohubererror",
    }
    assert training.XGBOOST_OBJECTIVES == expected_objectives

    for objective in expected_objectives.values():
        xgb_params = training.build_xgboost_params(
            objective=objective,
            device="cuda",
            gpu_id=1,
            random_state=7,
            n_estimators=25,
        )
        assert xgb_params["objective"] == objective
        assert xgb_params["tree_method"] == "hist"
        assert xgb_params["device"] == "cuda:1"
        assert "gpu_id" not in xgb_params

    cat_params = training.build_catboost_params(
        loss_function="Poisson",
        device="cuda",
        gpu_id=1,
        random_state=7,
        iterations=25,
    )
    assert cat_params["loss_function"] == "Poisson"
    assert cat_params["task_type"] == "GPU"
    assert cat_params["devices"] == "1"
    assert set(training.CATBOOST_LOSSES.values()) == {"Poisson", "RMSE"}


def test_non_negative_predictions_and_regression_slices() -> None:
    df = _fixture_frame(match_count=3)
    clipped = training.clip_non_negative([-5.0, 0.5, 3.0])
    assert clipped.tolist() == [0.0, 0.5, 3.0]

    metrics = training.regression_slice_metrics(
        df,
        predictions=np.linspace(-1.0, 5.0, len(df)),
        min_samples_per_slice=1,
    )

    assert set(metrics) == {
        "map",
        "second_half_side",
        "score_diff_bucket",
        "history_depth_bucket",
        "prior_history_depth_bucket",
    }
    assert metrics["map"]["slice_count"] == 2
    assert "mae" in next(iter(metrics["second_half_side"]["metrics"].values()))


def test_select_feature_columns_excludes_audit_constants_and_redundant_representations() -> None:
    df = _fixture_frame(match_count=3)
    df["player_steam_id_cat"] = df["player_steam_id"].astype("string")

    feature_columns = training.select_feature_columns(df)

    excluded = {
        "contact_features_joined",
        "rolling_priors_joined",
        "first_half_player_rounds",
        "first_half_weapon_kills",
        "halftime_ct_score",
        "halftime_t_score",
        "first_half_side",
        "first_half_avg_start_money",
        "first_half_avg_start_equipment_value",
        "first_half_eco_rounds",
        "first_half_force_rounds",
        "first_half_full_buy_rounds",
        "first_half_start_money_available_rate",
        "first_half_start_equipment_value_available_rate",
        "first_half_money_equipment_complete",
        "player_future_round_count",
    }
    assert excluded.isdisjoint(feature_columns)
    assert "player_steam_id" not in feature_columns
    assert "player_steam_id_cat" not in feature_columns
    assert "first_half_kills" in feature_columns
    assert "halftime_score_diff_ct" in feature_columns
    assert "second_half_side" in feature_columns

    categorical_columns, _ = training.infer_preprocessing_columns(
        df[feature_columns],
        forced_categorical_columns=training.CATEGORICAL_FEATURE_COLUMNS,
    )
    assert "first_half_side" not in categorical_columns
    assert "second_half_side" in categorical_columns
    assert "prior_history_depth_bucket" in categorical_columns


def test_training_config_identity_mode_defaults_off() -> None:
    config = training.TrainingConfig(output_dir=Path("unused"))

    assert config.identity_mode == training.IDENTITY_MODE_NONE


def test_identity_mode_feature_specs_are_catboost_only_and_string_typed() -> None:
    df = _fixture_frame(match_count=3)
    df["player_steam_id"] = pd.Series(
        [76561198000000000 + idx for idx in range(len(df))],
        dtype="int64",
    )

    default_specs = training.build_model_feature_specs(
        train_df=df,
        model_names=("dummy", "xgb_poisson", "catboost_poisson"),
        identity_mode=training.IDENTITY_MODE_NONE,
    )
    for spec in default_specs.values():
        assert "player_steam_id" not in spec.feature_columns
        assert "player_steam_id_cat" not in spec.feature_columns
        assert "player_steam_id" not in spec.numeric_columns

    identity_df = training.derive_identity_features(df, training.IDENTITY_MODE_CATBOOST_STEAM_ID)
    assert str(identity_df["player_steam_id_cat"].dtype) == "string"
    assert identity_df["player_steam_id_cat"].iloc[0] == str(df["player_steam_id"].iloc[0])

    identity_specs = training.build_model_feature_specs(
        train_df=identity_df,
        model_names=("dummy", "xgb_poisson", "catboost_poisson"),
        identity_mode=training.IDENTITY_MODE_CATBOOST_STEAM_ID,
    )

    assert "player_steam_id_cat" not in identity_specs["dummy"].feature_columns
    assert "player_steam_id_cat" not in identity_specs["xgb_poisson"].feature_columns
    assert "player_steam_id_cat" in identity_specs["catboost_poisson"].feature_columns
    assert "player_steam_id_cat" in identity_specs["catboost_poisson"].categorical_columns
    assert identity_specs["catboost_poisson"].preprocessing_kind == training.PREPROCESSING_KIND_CATBOOST_NATIVE
    catboost_contract = identity_specs["catboost_poisson"].preprocessing_contract
    assert catboost_contract["contract_kind"] == training.PREPROCESSING_KIND_CATBOOST_NATIVE
    assert "player_steam_id_cat" in catboost_contract["encoding"]["cat_features"]
    for spec in identity_specs.values():
        assert "player_steam_id" not in spec.feature_columns
        assert "player_steam_id" not in spec.numeric_columns
        assert "player_steam_id_cat" not in spec.numeric_columns
    assert identity_specs["dummy"].preprocessing_kind == training.PREPROCESSING_KIND_SKLEARN
    assert identity_specs["xgb_poisson"].preprocessing_kind == training.PREPROCESSING_KIND_SKLEARN


def test_catboost_identity_mode_uses_native_categorical_training(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    class _CapturingCatBoost(BaseEstimator, RegressorMixin):
        captures: list[dict[str, Any]] = []

        def fit(self, X: Any, y: Any, cat_features: list[str] | None = None) -> "_CapturingCatBoost":
            self.feature_importances_ = np.ones(getattr(X, "shape", [0, 0])[1], dtype=float)
            type(self).captures.append(
                {
                    "X": X.copy(),
                    "cat_features": list(cat_features or []),
                }
            )
            return self

        def predict(self, X: Any) -> np.ndarray:
            return np.full(getattr(X, "shape", [len(X)])[0], 10.5, dtype=float)

    monkeypatch.setattr(
        training,
        "_build_catboost_regressor",
        lambda params: _CapturingCatBoost(),
    )
    df = _fixture_frame()
    df["player_steam_id"] = pd.Series(
        [76561198000000000 + idx for idx in range(len(df))],
        dtype="int64",
    )

    outcome = training.train_player_second_half_kills_models(
        df,
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "catboost_poisson"),
            device="cpu",
            require_beat_baseline=False,
            catboost_iterations=5,
            identity_mode=training.IDENTITY_MODE_CATBOOST_STEAM_ID,
        ),
        dataset_source={"source_type": "fixture"},
    )

    initial_fit = _CapturingCatBoost.captures[0]
    fit_frame = initial_fit["X"]
    assert isinstance(outcome.models["catboost_poisson"].estimator, training.CatBoostNativeCategoricalEstimator)
    assert "player_steam_id_cat" in initial_fit["cat_features"]
    assert "player_steam_id" not in initial_fit["cat_features"]
    assert "player_steam_id_cat" in fit_frame.columns
    assert "player_steam_id" not in fit_frame.columns
    assert str(fit_frame["player_steam_id_cat"].dtype) == "string"
    assert not pd.api.types.is_numeric_dtype(fit_frame["player_steam_id_cat"])
    assert outcome.report["models"]["catboost_poisson"]["feature_spec"]["preprocessing_kind"] == (
        training.PREPROCESSING_KIND_CATBOOST_NATIVE
    )
    assert outcome.report["grouped_feature_importance"]["supported"] is True


def test_catboost_baseline_keeps_sklearn_preprocessing_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        training,
        "_build_catboost_regressor",
        lambda params: _ConstantRegressor(value=10.5),
    )

    outcome = training.train_player_second_half_kills_models(
        _fixture_frame(),
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "catboost_poisson"),
            device="cpu",
            require_beat_baseline=False,
            catboost_iterations=5,
            identity_mode=training.IDENTITY_MODE_NONE,
        ),
        dataset_source={"source_type": "fixture"},
    )

    result = outcome.models["catboost_poisson"]
    assert result.feature_spec.preprocessing_kind == training.PREPROCESSING_KIND_SKLEARN
    assert result.feature_spec.preprocessing_contract["contract_kind"] == training.PREPROCESSING_KIND_SKLEARN
    assert isinstance(result.estimator, training.Pipeline)
    assert "preprocessor" in result.estimator.named_steps
    assert "player_steam_id_cat" not in result.feature_spec.feature_columns


def test_select_feature_columns_excludes_preexisting_rate_target() -> None:
    df = pd.DataFrame(
        {
            training.RATE_LABEL_COLUMN: [0.5],
            "first_half_kills": [4],
            training.LABEL_COLUMN: [5],
            "future_round_count": [10],
            "player_future_round_count": [9],
        }
    )

    feature_columns = training.select_feature_columns(df)

    assert training.RATE_LABEL_COLUMN not in feature_columns
    assert training.LABEL_COLUMN not in feature_columns
    assert "future_round_count" not in feature_columns
    assert "player_future_round_count" not in feature_columns
    assert feature_columns == ["first_half_kills"]


def test_economy_readiness_handles_timezone_aware_cached_datetimes() -> None:
    df = _fixture_frame(match_count=3)
    df["match_datetime"] = pd.to_datetime(df["match_datetime"], utc=True)

    diagnostics = training.economy_readiness_diagnostics(
        df,
        training.select_feature_columns(df),
    )

    assert diagnostics["selected_economy_columns"] == []
    assert diagnostics["final_dataset_coverage"]["apr_may_plus_row_count"] == 0


def test_rolling_backtest_keeps_duplicate_boundary_timestamps_together() -> None:
    df = _fixture_frame(match_count=6)
    boundary_timestamp = pd.Timestamp("2025-01-02 12:00:00")
    df.loc[df["match_key"].isin(["m_001", "m_002"]), "match_datetime"] = boundary_timestamp

    summary = training.rolling_chronological_backtest_summary(
        df,
        _constant_model_result(),
        training.select_feature_columns(df),
        max_windows=3,
    )

    assert summary["supported"] is True
    assert summary["window_count"] >= 2
    saw_grouped_boundary_timestamp = False
    for window in summary["windows"]:
        assert window["train_test_match_overlap_count"] == 0
        assert window["train_end"] < window["test_start"]
        if window["test_start"] == boundary_timestamp.isoformat():
            saw_grouped_boundary_timestamp = True
            assert window["test_match_count"] == 2
    assert saw_grouped_boundary_timestamp


def test_rolling_backtest_is_unsupported_with_too_few_unique_timestamps() -> None:
    df = _fixture_frame(match_count=4)
    df["match_datetime"] = pd.Timestamp("2025-01-01 12:00:00")

    summary = training.rolling_chronological_backtest_summary(
        df,
        _constant_model_result(),
        training.select_feature_columns(df),
        max_windows=3,
    )

    assert summary["supported"] is False
    assert summary["window_count"] == 0
    assert "three unique chronological match_datetime values" in summary["reason"]


def test_training_frame_quality_gate_rejects_bad_row_eligibility() -> None:
    df = _fixture_frame(match_count=3)
    profile = training.validate_training_frame_quality(df, min_eligible_rows=1)

    assert profile["eligible_row_count"] == len(df)
    assert profile["duplicate_grain_count"] == 0
    assert profile["inactive_or_train_rows"] == 0
    assert profile["unstable_future_round_count_map_count"] == 0
    assert profile["bad_halftime_total_rows"] == 0
    assert all(rate == 0.0 for rate in profile["required_column_null_rates"].values())

    train_rows = df.copy()
    train_rows.loc[0, "map_name"] = "train"
    with pytest.raises(training.TrainingDataQualityError, match="inactive-map or train rows"):
        training.validate_training_frame_quality(train_rows)

    bad_halftime = df.copy()
    bad_halftime.loc[0, "halftime_t_score"] = 5
    with pytest.raises(training.TrainingDataQualityError, match="halftime CT\\+T score total is not 12"):
        training.validate_training_frame_quality(bad_halftime)

    duplicate = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    with pytest.raises(training.TrainingDataQualityError, match="duplicate rows"):
        training.validate_training_frame_quality(duplicate)

    missing_required_value = df.copy()
    missing_required_value.loc[0, "future_kills_r13_plus"] = None
    with pytest.raises(training.TrainingDataQualityError, match="required-column null rates"):
        training.validate_training_frame_quality(missing_required_value)

    missing_required_column = df.drop(columns=["halftime_ct_score"])
    with pytest.raises(training.TrainingDataQualityError, match="missing required"):
        training.validate_training_frame_quality(missing_required_column)


def test_training_frame_quality_rejects_unstable_map_future_round_count() -> None:
    df = _fixture_frame(match_count=3)
    unstable_map = df["match_id"] == 1001
    df.loc[unstable_map, "future_round_count"] = [8, 9]
    df.loc[unstable_map, "player_future_round_count"] = [8, 7]

    with pytest.raises(training.TrainingDataQualityError, match="map-level future_round_count"):
        training.validate_training_frame_quality(df)


def test_kill_rate_target_uses_map_future_round_denominator() -> None:
    df = pd.DataFrame(
        {
            training.LABEL_COLUMN: [4.0, 6.0],
            "future_round_count": [8.0, 10.0],
            "player_future_round_count": [4.0, 5.0],
        }
    )

    out = training.add_kill_rate_target(df)

    assert out[training.RATE_LABEL_COLUMN].tolist() == [0.5, 0.6]


def test_training_report_metadata_and_artifacts_include_gpu_evidence(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(
        training,
        "_build_xgboost_regressor",
        lambda params: _ConstantRegressor(value=10.5),
    )
    monkeypatch.setattr(
        training,
        "_nvidia_smi_evidence",
        lambda gpu_id: {
            "nvidia_smi_found": True,
            "gpu_name": "NVIDIA GeForce RTX 5070 Ti",
            "driver_version": "595.97",
            "probe_error": None,
        },
    )

    outcome = training.train_player_second_half_kills_models(
        _fixture_frame(),
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "xgb_poisson"),
            device="cuda",
            gpu_id=0,
            require_gpu=False,
            require_beat_baseline=True,
            xgb_n_estimators=5,
        ),
        dataset_source={"source_type": "fixture"},
    )
    written = training.write_training_artifacts(outcome, tmp_path)

    assert written.report["target_name"] == training.TARGET_NAME
    assert written.report["split_window"]["random_split_used"] is False
    assert written.report["data_quality"]["eligible_row_count"] == len(_fixture_frame())
    assert written.report["economy_readiness"]["enabled_for_v1_no_economy"] is False
    assert written.report["economy_readiness"]["selected_economy_columns"] == []
    assert written.report["baseline_comparison"]["best_gpu_beats_dummy"] is True
    assert written.report["models"]["xgb_poisson"]["effective_params"]["device"] == "cuda:0"
    assert written.report["models"]["xgb_poisson"]["device_mode"] == "cuda"
    assert written.report["models"]["xgb_poisson"]["gpu_id"] == 0
    assert "xgboost" in written.report["models"]["xgb_poisson"]["library_versions"]
    assert "xgboost" in written.report["package_versions"]
    assert written.report["runtime"]["allow_cpu_fallback"] is False
    assert written.report["runtime"]["cpu_fallback_used"] is False
    assert written.report["runtime"]["cpu_fallback_reasons"] == {}
    assert written.report["runtime"]["gpu_runtime_evidence"]["gpu_name"] == "NVIDIA GeForce RTX 5070 Ti"
    assert written.report["identity_mode"] == training.IDENTITY_MODE_NONE
    assert written.report["common_feature_spec"]["feature_columns"] == written.report["feature_columns"]
    assert written.report["model_feature_specs"]["dummy"]["feature_columns"] == written.report["feature_columns"]
    assert written.report["models"]["xgb_poisson"]["feature_spec"]["feature_columns"] == written.report["feature_columns"]
    assert written.report["winning_model_rationale"]
    assert Path(written.artifact_paths["best_model"]).exists()
    assert Path(written.artifact_paths["best_metadata"]).exists()
    assert Path(written.artifact_paths["training_report"]).exists()
    persisted_report = json.loads(Path(written.artifact_paths["training_report"]).read_text(encoding="utf-8"))
    expected_artifact_keys = {
        "best_model",
        "model_dummy",
        "model_xgb_poisson",
        "best_metadata",
        "holdout_predictions",
        "training_report",
    }
    assert expected_artifact_keys.issubset(set(persisted_report["artifacts"]))
    for artifact_key in expected_artifact_keys:
        assert Path(persisted_report["artifacts"][artifact_key]).exists()
    persisted_metadata = json.loads(Path(written.artifact_paths["best_metadata"]).read_text(encoding="utf-8"))
    assert persisted_metadata["runtime"]["gpu_id"] == 0
    assert persisted_metadata["identity_mode"] == training.IDENTITY_MODE_NONE
    assert persisted_metadata["best_model_feature_spec"]["feature_columns"] == persisted_metadata["feature_columns"]
    assert persisted_metadata["identity_diagnostics"]["models"]["best_identity_candidate"]["status"] == "unavailable"
    assert persisted_metadata["cpu_fallback_status"] == {"used": False, "reasons": {}}
    assert persisted_metadata["model_params"]["objective"] == "count:poisson"
    assert persisted_metadata["baseline_comparison"]["best_gpu_beats_dummy"] is True
    assert persisted_metadata["winning_model_rationale"]
    predictions = pd.read_csv(written.artifact_paths["holdout_predictions"])
    assert {
        "match_id",
        "match_key",
        "map_partition",
        "player_steam_id",
        "player_train_row_count",
        "identity_player_seen_in_train",
        "identity_holdout_bucket",
        f"actual_{training.LABEL_COLUMN}",
        "prediction",
        "prediction_dummy",
        "prediction_xgb_poisson",
    }.issubset(predictions.columns)
    assert len(predictions) == written.report["split_window"]["holdout_row_count"]


def test_identity_mode_report_and_metadata_record_per_model_feature_specs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        training,
        "_build_catboost_regressor",
        lambda params: _ConstantRegressor(value=10.5),
    )
    df = _fixture_frame()
    df["player_steam_id"] = pd.Series(
        [76561198000000000 + idx for idx in range(len(df))],
        dtype="int64",
    )

    outcome = training.train_player_second_half_kills_models(
        df,
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "catboost_poisson"),
            device="cpu",
            require_beat_baseline=False,
            catboost_iterations=5,
            identity_mode=training.IDENTITY_MODE_CATBOOST_STEAM_ID,
        ),
        dataset_source={"source_type": "fixture"},
    )
    written = training.write_training_artifacts(outcome, tmp_path)

    report = written.report
    catboost_spec = report["model_feature_specs"]["catboost_poisson"]
    dummy_spec = report["model_feature_specs"]["dummy"]
    assert report["identity_config"] == {
        "mode": training.IDENTITY_MODE_CATBOOST_STEAM_ID,
        "enabled": True,
        "source_column": "player_steam_id",
        "derived_column": "player_steam_id_cat",
        "catboost_only": True,
    }
    assert "player_steam_id_cat" not in report["feature_columns"]
    assert "player_steam_id_cat" not in dummy_spec["feature_columns"]
    assert "player_steam_id_cat" in catboost_spec["feature_columns"]
    assert "player_steam_id_cat" in catboost_spec["categorical_columns"]
    for spec in report["model_feature_specs"].values():
        assert "player_steam_id" not in spec["numeric_columns"]
        assert "player_steam_id_cat" not in spec["numeric_columns"]
    assert dummy_spec["preprocessing_kind"] == training.PREPROCESSING_KIND_SKLEARN
    assert catboost_spec["preprocessing_kind"] == training.PREPROCESSING_KIND_CATBOOST_NATIVE
    catboost_contract = catboost_spec["preprocessing_contract"]
    assert catboost_contract["contract_kind"] == training.PREPROCESSING_KIND_CATBOOST_NATIVE
    assert "player_steam_id_cat" in catboost_contract["encoding"]["cat_features"]
    assert report["models"]["catboost_poisson"]["feature_spec"] == catboost_spec
    assert report["identity_diagnostics"]["identity_feature"] == {
        "identity_mode": training.IDENTITY_MODE_CATBOOST_STEAM_ID,
        "source_column": "player_steam_id",
        "derived_feature_column": "player_steam_id_cat",
        "source_dtype": "int64",
        "derived_dtype": "string",
        "categorical_handling_kind": training.PREPROCESSING_KIND_CATBOOST_NATIVE,
    }

    persisted_metadata = json.loads(Path(written.artifact_paths["best_metadata"]).read_text(encoding="utf-8"))
    assert persisted_metadata["identity_mode"] == training.IDENTITY_MODE_CATBOOST_STEAM_ID
    assert persisted_metadata["model_feature_specs"]["catboost_poisson"] == catboost_spec
    assert persisted_metadata["best_model_feature_spec"] == report["models"][written.best_model_name]["feature_spec"]
    assert persisted_metadata["preprocessing_kind"] == persisted_metadata["best_model_feature_spec"]["preprocessing_kind"]


def test_identity_diagnostics_count_seen_unseen_players_and_metrics(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        training,
        "_build_catboost_regressor",
        lambda params: _ConstantRegressor(value=4.0),
    )

    outcome = training.train_player_second_half_kills_models(
        _seen_unseen_identity_frame(),
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "catboost_poisson"),
            device="cpu",
            holdout_fraction=0.25,
            require_beat_baseline=False,
            catboost_iterations=5,
            identity_mode=training.IDENTITY_MODE_CATBOOST_STEAM_ID,
        ),
        dataset_source={"source_type": "fixture"},
    )

    diagnostics = outcome.report["identity_diagnostics"]
    assert diagnostics["steam_id_cardinality"] == {
        "overall": 3,
        "train": 2,
        "holdout": 2,
    }
    assert diagnostics["overlap"] == {
        "train_players": 2,
        "holdout_players": 2,
        "seen_holdout_players": 1,
        "unseen_holdout_players": 1,
        "seen_rows": 1,
        "unseen_rows": 1,
    }
    candidate = diagnostics["models"]["best_identity_candidate"]
    assert candidate["status"] == "available"
    assert candidate["model"] == "catboost_poisson"
    assert candidate["seen_unseen_holdout_metrics"]["seen"] == {
        "row_count": 1,
        "player_count": 1,
        "mae": 1.0,
        "rmse": 1.0,
        "actual_mean": 3.0,
        "prediction_mean": 4.0,
    }
    assert candidate["seen_unseen_holdout_metrics"]["unseen"] == {
        "row_count": 1,
        "player_count": 1,
        "mae": 3.0,
        "rmse": 3.0,
        "actual_mean": 7.0,
        "prediction_mean": 4.0,
    }
    assert candidate["player_train_row_count_slices"]["metrics"]["train_rows_0"]["row_count"] == 1
    assert candidate["player_train_row_count_slices"]["metrics"]["train_rows_2_to_4"]["row_count"] == 1
    assert candidate["top_player_diagnostics"]["min_holdout_rows"] == 3
    assert "future_round_count_gt_12" in candidate["tail_metrics"]
    assert diagnostics["models"]["baseline"]["status"] == "available"

    written = training.write_training_artifacts(outcome, tmp_path)
    predictions = pd.read_csv(written.artifact_paths["holdout_predictions"])
    assert predictions["match_key"].tolist() == ["m_003", "m_003"]
    assert predictions["player_steam_id"].tolist() == ["seen_player", "unseen_player"]
    assert predictions["player_train_row_count"].tolist() == [3, 0]
    assert predictions["identity_holdout_bucket"].tolist() == ["seen", "unseen"]
    assert predictions[f"actual_{training.LABEL_COLUMN}"].tolist() == [3.0, 7.0]
    assert predictions["prediction_catboost_poisson"].tolist() == [4.0, 4.0]
    assert written.report["holdout_prediction_export"]["target_scope"] == "holdout_only_after_training"


def test_identity_diagnostics_baseline_uses_best_non_identity_challenger() -> None:
    frame = training.derive_identity_features(
        _seen_unseen_identity_frame(),
        training.IDENTITY_MODE_CATBOOST_STEAM_ID,
    )
    split = training.chronological_train_holdout_split(frame, holdout_fraction=0.25)
    results = {
        "dummy": _diagnostic_model_result(
            name="dummy",
            family="dummy",
            feature_spec=_diagnostic_feature_spec(model_family="dummy"),
            holdout_mae=0.01,
            predictions=[5.0, 5.0],
        ),
        "xgb_poisson": _diagnostic_model_result(
            name="xgb_poisson",
            family="xgboost",
            feature_spec=_diagnostic_feature_spec(model_family="xgboost"),
            holdout_mae=2.0,
            predictions=[6.0, 6.0],
        ),
        "xgb_squarederror": _diagnostic_model_result(
            name="xgb_squarederror",
            family="xgboost",
            feature_spec=_diagnostic_feature_spec(model_family="xgboost"),
            holdout_mae=1.0,
            predictions=[4.0, 4.0],
        ),
        "catboost_poisson": _diagnostic_model_result(
            name="catboost_poisson",
            family="catboost",
            feature_spec=_diagnostic_feature_spec(
                model_family="catboost",
                identity_mode=training.IDENTITY_MODE_CATBOOST_STEAM_ID,
            ),
            holdout_mae=0.5,
            predictions=[4.0, 4.0],
        ),
    }

    diagnostics = training.identity_diagnostics(
        full_df=frame,
        train_df=split.train_df,
        holdout_df=split.holdout_df,
        identity_mode=training.IDENTITY_MODE_CATBOOST_STEAM_ID,
        feature_specs={name: result.feature_spec for name, result in results.items()},
        results=results,
        min_samples_per_slice=1,
    )

    baseline = diagnostics["models"]["baseline"]
    assert baseline["status"] == "available"
    assert baseline["model"] != training.BASELINE_MODEL
    assert baseline["model"] == "xgb_squarederror"
    assert baseline["model_family"] == "xgboost"
    assert diagnostics["models"]["best_identity_candidate"]["model"] == "catboost_poisson"


def test_training_report_includes_feature_health_importance_tail_and_rolling_diagnostics(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        training,
        "_build_xgboost_regressor",
        lambda params: _ImportanceRegressor(value=10.5),
    )
    monkeypatch.setattr(
        training,
        "_nvidia_smi_evidence",
        lambda gpu_id: {
            "nvidia_smi_found": True,
            "gpu_name": "NVIDIA GeForce RTX 5070 Ti",
            "driver_version": "595.97",
            "probe_error": None,
        },
    )
    df = _fixture_frame(match_count=7)
    df["constant_feature"] = 0
    df["duplicate_first_half_kills"] = df["first_half_kills"]
    df["contact_null_filled_metric"] = 0.0
    tail_rows = df["match_key"].isin(["m_005", "m_006"])
    df.loc[tail_rows, "future_round_count"] = 13
    df.loc[df["match_key"] == "m_005", "future_kills_r13_plus"] = [13, 14]
    df.loc[df["match_key"] == "m_006", "future_kills_r13_plus"] = [16, 17]

    outcome = training.train_player_second_half_kills_models(
        df,
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "xgb_poisson"),
            device="cuda",
            gpu_id=0,
            require_gpu=False,
            require_beat_baseline=False,
            xgb_n_estimators=5,
        ),
        dataset_source={"source_type": "fixture"},
    )

    report = outcome.report
    assert report["feature_health"]["candidate_feature_count"] == len(report["feature_columns"])
    assert report["economy_readiness"]["final_dataset_coverage"][
        "first_half_avg_start_money_null_rate"
    ] == 1.0
    assert report["economy_readiness"]["final_dataset_coverage"][
        "first_half_start_money_available_rate_mean"
    ] == 0.0
    assert "economy-complete windows" in report["economy_readiness"]["evaluation_rule"]
    assert report["economy_readiness"]["selected_economy_columns"] == []
    assert report["feature_health"]["features"]["constant_feature"]["min"] == 0
    assert report["feature_health"]["features"]["constant_feature"]["max"] == 0
    assert "constant_feature" in {
        row["feature"] for row in report["feature_health"]["constant_features"]
    }
    duplicate_pairs = {
        (row["left"], row["right"])
        for row in report["feature_health"]["duplicate_feature_pairs"]
    }
    assert ("first_half_kills", "duplicate_first_half_kills") in duplicate_pairs
    assert "contact_null_filled_metric" in {
        row["feature"] for row in report["feature_health"]["source_null_to_zero_collapse_risks"]
    }
    assert report["feature_health"]["features"]["player_recent_kills_per_round_prior_3"]["group"] == "history_priors"
    assert report["feature_health"]["features"]["player_recent_kills_per_round_prior_3"]["null_rate"] > 0.0

    grouped_importance = report["grouped_feature_importance"]
    assert grouped_importance["supported"] is True
    assert grouped_importance["model"] == "xgb_poisson"
    assert grouped_importance["groups"]
    assert any(row["feature"] == "first_half_kills" for row in grouped_importance["features"])

    permutation = report["holdout_permutation_importance"]
    assert permutation["supported"] is True
    assert permutation["holdout_row_count"] == report["split_window"]["holdout_row_count"]
    assert any(row["feature"] == "first_half_kills" for row in permutation["features"])

    tails = report["tail_metrics"]
    assert tails["actual_kills_gte_10"]["row_count"] == 4
    assert tails["actual_kills_gte_13"]["row_count"] == 4
    assert tails["actual_kills_gte_16"]["row_count"] == 2
    assert tails["future_round_count_gt_12"]["row_count"] == 4
    assert {"row_count", "mae", "rmse", "prediction_mean", "actual_mean"}.issubset(
        tails["future_round_count_gt_12"]
    )

    rolling = report["rolling_backtest"]
    assert rolling["supported"] is True
    assert rolling["window_count"] >= 2
    previous_test_end = None
    for window in rolling["windows"]:
        assert window["random_split_used"] is False
        assert window["grouped_by"] == training.MATCH_GROUP_COLUMN
        assert window["train_test_match_overlap_count"] == 0
        assert window["train_end"] < window["test_start"]
        if previous_test_end is not None:
            assert previous_test_end <= window["test_start"]
        previous_test_end = window["test_end"]


def test_exposure_aware_total_prediction_math_uses_expected_rounds_only() -> None:
    exposure_predictions = pd.DataFrame(
        {
            "expected_remaining_rounds": [10.0, 14.0],
            "future_round_count": [1.0, 99.0],
        }
    )

    totals = training.build_exposure_aware_total_predictions(
        [0.5, 1.0],
        exposure_predictions,
    )

    assert totals.tolist() == [5.0, 14.0]
    with pytest.raises(ValueError, match="expected_remaining_rounds"):
        training.build_exposure_aware_total_predictions([0.5], pd.DataFrame({"future_round_count": [12]}))


def test_exposure_aware_candidate_report_and_metadata_record_exposure_artifact(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        training,
        "_build_xgboost_regressor",
        lambda params: _ConstantRegressor(value=0.8),
    )
    fake_artifact = SimpleNamespace(
        metadata={
            "artifact_type": "player_second_half_exposure_model",
            "target_name": "player_second_half_exposure_v1",
            "dataset_contract_version": "player_second_half_exposure_v1.0",
            "best_regression_model": "random_forest",
            "trained_at_utc": "2026-05-22T00:00:00+00:00",
            "preprocessing_contract_hash": "abc123",
            "bundle_path": str(tmp_path / "bundle.joblib"),
            "metrics": {"remaining_rounds": {"holdout_mae": 1.0}},
            "feature_columns": ["map_name", "halftime_score_diff_ct", "first_half_kills_map_sum"],
        },
        bundle={},
    )
    monkeypatch.setattr(
        training,
        "load_player_second_half_exposure_artifact",
        lambda path: fake_artifact,
    )

    def _fake_exposure_predict(frame: pd.DataFrame, artifact: Any) -> pd.DataFrame:
        assert "future_round_count" not in frame.columns
        assert {"map_name", "halftime_score_diff_ct", "first_half_kills_map_sum"}.issubset(frame.columns)
        return pd.DataFrame(
            {
                "expected_remaining_rounds": np.full(len(frame), 12.0),
                "long_map_probability": np.linspace(0.25, 0.75, len(frame)),
            },
            index=frame.index,
        )

    monkeypatch.setattr(training, "predict_player_second_half_exposure", _fake_exposure_predict)
    exposure_path = tmp_path / "exposure"
    df = _fixture_frame(match_count=7)
    df.loc[df["match_key"].isin(["m_005", "m_006"]), "future_round_count"] = 13
    outcome = training.train_player_second_half_kills_models(
        df,
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "xgb_poisson"),
            device="cpu",
            require_beat_baseline=False,
            xgb_n_estimators=5,
            exposure_artifact_path=exposure_path,
        ),
        dataset_source={"source_type": "fixture"},
    )
    written = training.write_training_artifacts(outcome, tmp_path)

    candidate = written.report["exposure_aware_candidate"]
    assert candidate["status"] == "evaluated"
    assert candidate["baseline_target"] == training.LABEL_COLUMN
    assert candidate["candidate_rate_target"] == training.RATE_LABEL_COLUMN
    assert candidate["inference_uses_actual_future_round_count"] is False
    assert candidate["same_holdout_rows"] is True
    assert "baseline" in candidate["tail_metrics"]
    assert "exposure_aware_candidate" in candidate["tail_metrics"]
    assert "actual_future_round_count_gt_12" in candidate["long_map_slices"]
    assert candidate["rolling_backtest"]["window_count"] >= 2
    assert candidate["exposure_artifact"]["target_name"] == "player_second_half_exposure_v1"
    assert candidate["exposure_artifact"]["preprocessing_contract_hash"] == "abc123"
    assert Path(written.artifact_paths["exposure_aware_rate_model"]).exists()
    assert Path(written.artifact_paths["exposure_aware_holdout_predictions"]).exists()

    persisted_metadata = json.loads(Path(written.artifact_paths["best_metadata"]).read_text(encoding="utf-8"))
    metadata_candidate = persisted_metadata["exposure_aware_candidate"]
    assert metadata_candidate["exposure_artifact"]["path"] == str(exposure_path.resolve())
    assert metadata_candidate["exposure_artifact"]["best_regression_model"] == "random_forest"


def test_catboost_missing_dependency_records_blocker_follow_up(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(
        training,
        "_build_xgboost_regressor",
        lambda params: _ConstantRegressor(value=10.5),
    )

    def _missing_catboost(params: dict[str, Any]) -> _ConstantRegressor:
        assert params["task_type"] == "GPU"
        assert params["devices"] == "0"
        raise ModuleNotFoundError("catboost is not installed; CatBoost GPU challenger will be skipped.")

    monkeypatch.setattr(training, "_build_catboost_regressor", _missing_catboost)

    outcome = training.train_player_second_half_kills_models(
        _fixture_frame(),
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "xgb_poisson", "catboost_poisson"),
            device="cuda",
            gpu_id=0,
            require_gpu=False,
            require_beat_baseline=False,
            xgb_n_estimators=5,
            identity_mode=training.IDENTITY_MODE_CATBOOST_STEAM_ID,
        ),
        dataset_source={"source_type": "fixture"},
    )

    blocker = outcome.report["skipped_models"]["catboost_poisson"]
    assert blocker["status"] == "skipped"
    assert "catboost is not installed" in blocker["reason"]
    assert "blocker must be tracked before task close" in blocker["follow_up_policy"]
    assert outcome.report["model_feature_specs"]["catboost_poisson"]["preprocessing_kind"] == (
        training.PREPROCESSING_KIND_CATBOOST_NATIVE
    )


def test_require_gpu_failure_does_not_write_cpu_artifacts(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    def _raise_gpu_failure(params: dict[str, Any]) -> _ConstantRegressor:
        raise RuntimeError("CUDA initialization failed")

    monkeypatch.setattr(training, "_build_xgboost_regressor", _raise_gpu_failure)

    with pytest.raises(training.GPUTrainingUnavailableError, match="GPU training failed"):
        training.train_player_second_half_kills_models(
            _fixture_frame(),
            config=training.TrainingConfig(
                output_dir=tmp_path,
                models=("dummy", "xgb_poisson"),
                device="cuda",
                gpu_id=0,
                require_gpu=True,
                allow_cpu_fallback=False,
                require_beat_baseline=False,
            ),
            dataset_source={"source_type": "fixture"},
        )

    assert not tmp_path.exists() or list(tmp_path.iterdir()) == []


def test_allow_cpu_fallback_is_recorded(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[str] = []

    def _builder(params: dict[str, Any]) -> _ConstantRegressor:
        calls.append(str(params["device"]))
        if str(params["device"]).startswith("cuda"):
            raise RuntimeError("CUDA initialization failed")
        return _ConstantRegressor(value=10.5)

    monkeypatch.setattr(training, "_build_xgboost_regressor", _builder)

    outcome = training.train_player_second_half_kills_models(
        _fixture_frame(),
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "xgb_poisson"),
            device="auto",
            gpu_id=0,
            require_gpu=False,
            allow_cpu_fallback=True,
            require_beat_baseline=False,
        ),
        dataset_source={"source_type": "fixture"},
    )

    assert calls == ["cuda:0", "cpu"]
    assert outcome.report["runtime"]["cpu_fallback_used"] is True
    assert "xgb_poisson" in outcome.report["runtime"]["cpu_fallback_reasons"]


def test_catboost_identity_native_path_preserves_cpu_fallback_reporting(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[str] = []

    class _FallbackCatBoost(BaseEstimator, RegressorMixin):
        def __init__(self, task_type: str) -> None:
            self.task_type = task_type

        def fit(self, X: Any, y: Any, cat_features: list[str] | None = None) -> "_FallbackCatBoost":
            calls.append(self.task_type)
            assert "player_steam_id_cat" in list(cat_features or [])
            if self.task_type == "GPU":
                raise RuntimeError("CUDA initialization failed")
            self.feature_importances_ = np.ones(getattr(X, "shape", [0, 0])[1], dtype=float)
            return self

        def predict(self, X: Any) -> np.ndarray:
            return np.full(getattr(X, "shape", [len(X)])[0], 10.5, dtype=float)

    monkeypatch.setattr(
        training,
        "_build_catboost_regressor",
        lambda params: _FallbackCatBoost(task_type=str(params["task_type"])),
    )

    outcome = training.train_player_second_half_kills_models(
        _fixture_frame(),
        config=training.TrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "catboost_poisson"),
            device="auto",
            gpu_id=0,
            require_gpu=False,
            allow_cpu_fallback=True,
            require_beat_baseline=False,
            catboost_iterations=5,
            identity_mode=training.IDENTITY_MODE_CATBOOST_STEAM_ID,
        ),
        dataset_source={"source_type": "fixture"},
    )

    result = outcome.models["catboost_poisson"]
    assert calls[:2] == ["GPU", "CPU"]
    assert result.device_mode == "cpu"
    assert result.cpu_fallback_used is True
    assert outcome.report["runtime"]["cpu_fallback_used"] is True
    assert "catboost_poisson" in outcome.report["runtime"]["cpu_fallback_reasons"]
    assert result.feature_spec.preprocessing_kind == training.PREPROCESSING_KIND_CATBOOST_NATIVE
