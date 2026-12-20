"""Regression tests for Phase 3.6: promote hardcoded XGBoost/CatBoost
hyperparameters to config without changing produced params when no override
is supplied.

These tests intentionally live in a separate module from
``test_player_second_half_kills_training.py`` so that file can remain
unedited per the task's acceptance criteria.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import player_second_half_kills_training as training  # noqa: E402

# The exact hardcoded values that existed in build_xgboost_params /
# build_catboost_params on origin/main before this change (verified by
# reading player_second_half_kills_training.py:1128-1177 prior to editing).
PRE_CHANGE_XGB_LEARNING_RATE = 0.05
PRE_CHANGE_XGB_MAX_DEPTH = 6
PRE_CHANGE_XGB_SUBSAMPLE = 0.9
PRE_CHANGE_XGB_COLSAMPLE_BYTREE = 0.9
PRE_CHANGE_CATBOOST_LEARNING_RATE = 0.05
PRE_CHANGE_CATBOOST_DEPTH = 6


def _expected_xgb_params(*, objective: str, device: str, gpu_id: int, random_state: int, n_estimators: int) -> dict:
    """Reconstructs exactly what build_xgboost_params produced pre-change."""
    params = {
        "objective": objective,
        "tree_method": "hist",
        "n_estimators": int(n_estimators),
        "learning_rate": PRE_CHANGE_XGB_LEARNING_RATE,
        "max_depth": PRE_CHANGE_XGB_MAX_DEPTH,
        "subsample": PRE_CHANGE_XGB_SUBSAMPLE,
        "colsample_bytree": PRE_CHANGE_XGB_COLSAMPLE_BYTREE,
        "random_state": int(random_state),
        "eval_metric": "mae",
        "n_jobs": 0,
    }
    params["device"] = f"cuda:{int(gpu_id)}" if device == "cuda" else "cpu"
    return params


def _expected_catboost_params(*, loss_function: str, device: str, gpu_id: int, random_state: int, iterations: int) -> dict:
    """Reconstructs exactly what build_catboost_params produced pre-change."""
    params = {
        "loss_function": loss_function,
        "iterations": int(iterations),
        "learning_rate": PRE_CHANGE_CATBOOST_LEARNING_RATE,
        "depth": PRE_CHANGE_CATBOOST_DEPTH,
        "random_seed": int(random_state),
        "verbose": False,
        "allow_writing_files": False,
    }
    if device == "cuda":
        params["task_type"] = "GPU"
        params["devices"] = str(int(gpu_id))
    else:
        params["task_type"] = "CPU"
    return params


def test_build_xgboost_params_no_override_is_byte_identical_to_pre_change() -> None:
    """With no override, build_xgboost_params must reproduce the exact
    pre-change hardcoded params dict (lr=0.05, max_depth=6, subsample=0.9,
    colsample_bytree=0.9)."""
    actual = training.build_xgboost_params(
        objective="reg:squarederror",
        device="cuda",
        gpu_id=1,
        random_state=7,
        n_estimators=25,
    )
    expected = _expected_xgb_params(
        objective="reg:squarederror",
        device="cuda",
        gpu_id=1,
        random_state=7,
        n_estimators=25,
    )
    assert actual == expected
    # Pin the literal values explicitly too, independent of the helper above.
    assert actual["learning_rate"] == 0.05
    assert actual["max_depth"] == 6
    assert actual["subsample"] == 0.9
    assert actual["colsample_bytree"] == 0.9


def test_build_catboost_params_no_override_is_byte_identical_to_pre_change() -> None:
    """With no override, build_catboost_params must reproduce the exact
    pre-change hardcoded params dict (lr=0.05, depth=6)."""
    actual = training.build_catboost_params(
        loss_function="Poisson",
        device="cuda",
        gpu_id=1,
        random_state=7,
        iterations=25,
    )
    expected = _expected_catboost_params(
        loss_function="Poisson",
        device="cuda",
        gpu_id=1,
        random_state=7,
        iterations=25,
    )
    assert actual == expected
    assert actual["learning_rate"] == 0.05
    assert actual["depth"] == 6


def test_training_config_default_hyperparameters_match_pre_change_values() -> None:
    """TrainingConfig's new fields must default to the exact pre-change
    hardcoded values so unconfigured callers are unaffected."""
    config = training.TrainingConfig(output_dir=Path("unused"))
    assert config.xgb_learning_rate == 0.05
    assert config.xgb_max_depth == 6
    assert config.xgb_subsample == 0.9
    assert config.xgb_colsample_bytree == 0.9
    assert config.catboost_learning_rate == 0.05
    assert config.catboost_depth == 6


def test_build_xgboost_params_override_changes_value() -> None:
    """Proves the config/CLI override path is actually wired: passing
    explicit overrides changes the resulting params dict, and omitting them
    still reproduces the default."""
    overridden = training.build_xgboost_params(
        objective="reg:squarederror",
        device="cpu",
        gpu_id=0,
        random_state=42,
        n_estimators=300,
        learning_rate=0.1,
        max_depth=8,
        subsample=0.75,
        colsample_bytree=0.6,
    )
    assert overridden["learning_rate"] == 0.1
    assert overridden["max_depth"] == 8
    assert overridden["subsample"] == 0.75
    assert overridden["colsample_bytree"] == 0.6

    default_again = training.build_xgboost_params(
        objective="reg:squarederror",
        device="cpu",
        gpu_id=0,
        random_state=42,
        n_estimators=300,
    )
    assert default_again["learning_rate"] == 0.05
    assert default_again["max_depth"] == 6
    assert default_again["subsample"] == 0.9
    assert default_again["colsample_bytree"] == 0.9


def test_build_catboost_params_override_changes_value() -> None:
    """Proves the CatBoost override path is wired, and that omitting
    overrides still reproduces the default."""
    overridden = training.build_catboost_params(
        loss_function="RMSE",
        device="cpu",
        gpu_id=0,
        random_state=42,
        iterations=300,
        learning_rate=0.2,
        depth=10,
    )
    assert overridden["learning_rate"] == 0.2
    assert overridden["depth"] == 10

    default_again = training.build_catboost_params(
        loss_function="RMSE",
        device="cpu",
        gpu_id=0,
        random_state=42,
        iterations=300,
    )
    assert default_again["learning_rate"] == 0.05
    assert default_again["depth"] == 6
