"""Training pipeline for player_second_half_exposure_v1 map-level models."""

from __future__ import annotations

import importlib.metadata
import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import joblib
import numpy as np
import pandas as pd
from sklearn.dummy import DummyClassifier, DummyRegressor
from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor
from sklearn.metrics import (
    accuracy_score,
    f1_score,
    mean_absolute_error,
    mean_squared_error,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline

from preprocessing import (
    build_preprocessing_contract,
    build_preprocessor,
    infer_preprocessing_columns,
    preprocessing_contract_hash,
)

TARGET_NAME = "player_second_half_exposure_v1"
DATASET_CONTRACT_VERSION = "player_second_half_exposure_v1.0"
ARTIFACT_TYPE = "player_second_half_exposure_model"
TIME_COLUMN = "match_datetime"
MAP_GROUP_COLUMN = "map_key"
REGRESSION_TARGET = "future_round_count"
OVERTIME_LABEL = "overtime_label"
LONG_MAP_LABEL = "long_map_label"
LONG_MAP_FUTURE_ROUND_THRESHOLD = 10

BASELINE_MODEL = "dummy"
RANDOM_FOREST_MODEL = "random_forest"
DEFAULT_MODELS: tuple[str, ...] = (BASELINE_MODEL, RANDOM_FOREST_MODEL)

CATEGORICAL_FEATURE_COLUMNS: tuple[str, ...] = (
    "map_name",
    "contact_history_depth_bucket_mode",
    "prior_history_depth_bucket_mode",
)

MAP_ID_COLUMNS: tuple[str, ...] = (
    "match_id",
    "map_partition",
    "map_key",
)

AUDIT_COLUMNS: tuple[str, ...] = (
    "target_name",
    "dataset_contract_version",
    "match_key",
    "match_date",
    "match_datetime",
    "event_key",
    "event_name",
    "raw_map_name",
    "team1_key",
    "team2_key",
    "team1_name",
    "team2_name",
    "team1_hltv_id",
    "team2_hltv_id",
    "prediction_cutoff_round",
    "active_map_pool_version",
    "active_v1_map_pool_member",
    "source_player_row_count",
    "source_unique_player_count",
    "long_map_future_round_threshold",
)

LABEL_COLUMNS: tuple[str, ...] = (
    REGRESSION_TARGET,
    OVERTIME_LABEL,
    LONG_MAP_LABEL,
)

NON_FEATURE_COLUMNS: set[str] = {
    *MAP_ID_COLUMNS,
    *AUDIT_COLUMNS,
    *LABEL_COLUMNS,
    "future_kills_r13_plus",
}

MAP_TAKE_FIRST_COLUMNS: tuple[str, ...] = (
    "match_key",
    "match_date",
    "match_datetime",
    "event_key",
    "event_name",
    "raw_map_name",
    "map_name",
    "team1_key",
    "team2_key",
    "team1_name",
    "team2_name",
    "team1_hltv_id",
    "team2_hltv_id",
    "prediction_cutoff_round",
    "active_map_pool_version",
    "active_v1_map_pool_member",
    "halftime_ct_score",
    "halftime_t_score",
    "halftime_score_diff_ct",
    REGRESSION_TARGET,
)

MAP_SUM_COLUMNS: tuple[str, ...] = (
    "first_half_kills",
    "first_half_assists",
    "first_half_deaths",
    "first_half_damage_dealt",
    "first_half_damage_taken",
    "first_half_rounds_with_kill",
    "first_half_rounds_with_assist",
    "first_half_kast_rounds",
    "first_half_survived_rounds",
    "first_half_opening_kills",
    "first_half_opening_deaths",
    "first_half_trade_deaths",
    "first_half_flashes_thrown",
    "first_half_enemy_flashes",
    "first_half_grenade_damage",
    "first_half_shots_fired",
    "first_half_headshot_kills",
    "first_half_flash_assists",
    "first_half_grenades_thrown",
    "first_half_flash_grenades_thrown",
    "first_half_he_grenades_thrown",
    "first_half_molotovs_thrown",
    "first_half_incendiary_grenades_thrown",
    "first_half_smokes_thrown",
    "first_half_total_utility_actions",
)

MAP_MEAN_COLUMNS: tuple[str, ...] = (
    "first_half_kast_rate",
    "first_half_survival_rate",
    "first_half_headshot_kill_rate",
    "player_contact_prior_event_count",
    "player_contact_prior_damage_sum",
    "player_contact_prior_match_count",
    "opponent_t_contact_prior_event_count",
    "opponent_t_attack_prior_event_count",
    "opponent_t_contact_prior_damage_sum",
    "opponent_t_contact_prior_match_count",
    "opponent_t_site_prior_event_count",
    "opponent_t_site_attack_prior_event_count",
    "player_opponent_t_place_overlap_score",
    "player_contact_places_covered_by_opponent_t_rate",
    "opponent_t_places_covered_by_player_rate",
    "player_opponent_t_site_overlap_score",
    "opponent_t_a_site_contact_share",
    "opponent_t_b_site_contact_share",
    "opponent_t_a_site_attack_share",
    "opponent_t_b_site_attack_share",
    "player_recent_prior_match_count",
    "player_recent_kills_per_round_prior_3",
    "player_recent_kills_per_round_prior_5",
    "player_recent_kills_per_round_prior_10",
    "player_map_side_prior_match_count",
    "player_map_side_kills_per_round_prior",
    "player_team_share_prior_match_count",
    "player_team_kill_share_prior_5",
    "player_team_kill_share_prior_10",
    "team_pace_prior_match_count",
    "team_kills_per_round_prior_10",
    "team_rounds_per_map_prior_10",
    "opponent_defense_prior_match_count",
    "opponent_deaths_allowed_per_round_prior_10",
    "opponent_kills_per_round_prior_10",
    "prior_history_min_match_count",
)

MAP_RATE_COLUMNS: tuple[str, ...] = (
    "contact_features_joined",
    "rolling_priors_joined",
    "player_contact_history_missing",
    "opponent_t_contact_history_missing",
    "contact_overlap_fallback_used",
    "player_recent_history_missing",
    "player_map_side_history_missing",
    "player_team_share_history_missing",
    "team_pace_history_missing",
    "opponent_defense_history_missing",
)


class ExposureTrainingError(RuntimeError):
    """Base error for player_second_half_exposure_v1 training failures."""


class ExposureDataQualityError(ExposureTrainingError):
    """Raised when exposure training data violates the map-level contract."""


@dataclass(frozen=True)
class ExposureTrainingConfig:
    output_dir: Path
    models: tuple[str, ...] = DEFAULT_MODELS
    holdout_fraction: float = 0.2
    random_state: int = 42
    rf_n_estimators: int = 200
    min_samples_leaf: int = 1
    slice_min_samples: int = 1
    long_map_future_round_threshold: int = LONG_MAP_FUTURE_ROUND_THRESHOLD


@dataclass(frozen=True)
class ExposureSplit:
    train_df: pd.DataFrame
    holdout_df: pd.DataFrame
    summary: dict[str, Any]


@dataclass(frozen=True)
class RegressionResult:
    name: str
    family: str
    estimator: Pipeline
    metrics: dict[str, float]
    predictions: np.ndarray
    effective_params: dict[str, Any]


@dataclass(frozen=True)
class ClassifierResult:
    label_name: str
    estimator: Pipeline
    metrics: dict[str, Any]
    probabilities: np.ndarray
    effective_params: dict[str, Any]


@dataclass(frozen=True)
class ExposureTrainingOutcome:
    report: dict[str, Any]
    regression_models: dict[str, RegressionResult]
    classifiers: dict[str, ClassifierResult]
    best_regression_model_name: str
    artifact_paths: dict[str, str]


@dataclass(frozen=True)
class LoadedExposureArtifact:
    metadata: dict[str, Any]
    bundle: dict[str, Any]


def parse_model_list(raw: str | Sequence[str] | None) -> tuple[str, ...]:
    if raw is None:
        requested = list(DEFAULT_MODELS)
    elif isinstance(raw, str):
        requested = [token.strip() for token in raw.split(",") if token.strip()]
    else:
        requested = []
        for value in raw:
            requested.extend(token.strip() for token in str(value).split(",") if token.strip())

    valid = {BASELINE_MODEL, RANDOM_FOREST_MODEL}
    unknown = sorted(set(requested) - valid)
    if unknown:
        raise ValueError(f"Unsupported player_second_half_exposure_v1 model(s): {unknown}")

    deduped: list[str] = []
    for model_name in requested:
        if model_name not in deduped:
            deduped.append(model_name)
    if BASELINE_MODEL not in deduped:
        deduped.insert(0, BASELINE_MODEL)
    return tuple(deduped)


def _package_version(package_name: str) -> str | None:
    try:
        return importlib.metadata.version(package_name)
    except importlib.metadata.PackageNotFoundError:
        return None


def collect_library_versions() -> dict[str, str | None]:
    return {
        "python": ".".join(map(str, __import__("sys").version_info[:3])),
        "numpy": _package_version("numpy"),
        "pandas": _package_version("pandas"),
        "scikit-learn": _package_version("scikit-learn"),
        "joblib": _package_version("joblib"),
    }


def _map_key_values(df: pd.DataFrame) -> pd.Series:
    return df["match_id"].astype(str) + ":" + df["map_partition"].astype(str)


def _first_stable_value(group: pd.DataFrame, column: str) -> Any:
    values = group[column].dropna().drop_duplicates()
    if values.empty:
        return None
    if len(values) > 1:
        raise ExposureDataQualityError(
            f"Column {column} is not stable within match_id + map_partition."
        )
    return values.iloc[0]


def _mode_value(series: pd.Series) -> Any:
    non_null = series.dropna()
    if non_null.empty:
        return None
    modes = non_null.astype(str).mode(dropna=True)
    if modes.empty:
        return None
    return modes.sort_values().iloc[0]


def _numeric_sum(group: pd.DataFrame, column: str) -> float | None:
    if column not in group.columns:
        return None
    values = pd.to_numeric(group[column], errors="coerce")
    if values.notna().sum() == 0:
        return None
    return float(values.sum())


def _numeric_mean(group: pd.DataFrame, column: str) -> float | None:
    if column not in group.columns:
        return None
    values = pd.to_numeric(group[column], errors="coerce")
    if values.notna().sum() == 0:
        return None
    return float(values.mean())


def _numeric_rate(group: pd.DataFrame, column: str) -> float | None:
    return _numeric_mean(group, column)


def derive_exposure_training_frame(
    player_df: pd.DataFrame,
    *,
    long_map_future_round_threshold: int = LONG_MAP_FUTURE_ROUND_THRESHOLD,
) -> pd.DataFrame:
    """Collapse a player-grain second-half-kills frame to one halftime row per map."""

    required = {
        "match_id",
        "map_partition",
        "player_steam_id",
        "match_datetime",
        "map_name",
        "halftime_ct_score",
        "halftime_t_score",
        "halftime_score_diff_ct",
        REGRESSION_TARGET,
    }
    missing = required - set(player_df.columns)
    if missing:
        raise ExposureDataQualityError(
            f"Cannot derive exposure frame; player frame missing required columns: {sorted(missing)}"
        )

    rows: list[dict[str, Any]] = []
    unstable_future_round_count_map_count = 0
    unstable_future_round_count_player_row_count = 0
    for (match_id, map_partition), group in player_df.groupby(["match_id", "map_partition"], dropna=False):
        future_round_values = pd.to_numeric(group[REGRESSION_TARGET], errors="coerce")
        invalid_future_round_rows = future_round_values.isna() | (future_round_values <= 0)
        if invalid_future_round_rows.any() or future_round_values.nunique(dropna=True) > 1:
            unstable_future_round_count_map_count += 1
            unstable_future_round_count_player_row_count += int(len(group))
            continue

        row: dict[str, Any] = {
            "match_id": match_id,
            "map_partition": map_partition,
            "target_name": TARGET_NAME,
            "dataset_contract_version": DATASET_CONTRACT_VERSION,
            "map_key": f"{match_id}:{map_partition}",
            "source_player_row_count": int(len(group)),
            "source_unique_player_count": int(group["player_steam_id"].nunique(dropna=True)),
            "long_map_future_round_threshold": int(long_map_future_round_threshold),
        }
        for column in MAP_TAKE_FIRST_COLUMNS:
            if column in group.columns:
                if column == REGRESSION_TARGET:
                    row[column] = float(future_round_values.iloc[0])
                    row["min_future_round_count"] = float(future_round_values.min())
                    row["max_future_round_count"] = float(future_round_values.max())
                    continue
                row[column] = _first_stable_value(group, column)
        for column in MAP_SUM_COLUMNS:
            value = _numeric_sum(group, column)
            if value is not None:
                row[f"{column}_map_sum"] = value
        for column in MAP_MEAN_COLUMNS:
            value = _numeric_mean(group, column)
            if value is not None:
                row[f"{column}_map_mean"] = value
        for column in MAP_RATE_COLUMNS:
            value = _numeric_rate(group, column)
            if value is not None:
                row[f"{column}_map_rate"] = value
        if "contact_history_depth_bucket" in group.columns:
            row["contact_history_depth_bucket_mode"] = _mode_value(group["contact_history_depth_bucket"])
        if "prior_history_depth_bucket" in group.columns:
            row["prior_history_depth_bucket_mode"] = _mode_value(group["prior_history_depth_bucket"])

        future_rounds = float(row[REGRESSION_TARGET])
        row[OVERTIME_LABEL] = int(future_rounds > 12.0)
        row[LONG_MAP_LABEL] = int(future_rounds >= int(long_map_future_round_threshold))
        rows.append(row)

    out = pd.DataFrame(rows)
    if not out.empty:
        out[TIME_COLUMN] = pd.to_datetime(out[TIME_COLUMN], errors="coerce", utc=False)
        out = out.sort_values([TIME_COLUMN, "match_id", "map_partition"]).reset_index(drop=True)
    out.attrs["source_unstable_future_round_count_map_count"] = int(
        unstable_future_round_count_map_count
    )
    out.attrs["source_unstable_future_round_count_player_row_count"] = int(
        unstable_future_round_count_player_row_count
    )
    return out


def ensure_exposure_training_frame(
    df: pd.DataFrame,
    *,
    long_map_future_round_threshold: int = LONG_MAP_FUTURE_ROUND_THRESHOLD,
) -> pd.DataFrame:
    """Return an exposure map-grain frame, deriving it from player grain when needed."""

    has_labels = {REGRESSION_TARGET, OVERTIME_LABEL, LONG_MAP_LABEL}.issubset(df.columns)
    has_map_key = MAP_GROUP_COLUMN in df.columns
    duplicate_maps = (
        int(df.duplicated(subset=["match_id", "map_partition"], keep=False).sum())
        if {"match_id", "map_partition"}.issubset(df.columns)
        else 0
    )
    if has_labels and has_map_key and duplicate_maps == 0:
        out = df.copy()
        if "target_name" not in out.columns:
            out["target_name"] = TARGET_NAME
        if "dataset_contract_version" not in out.columns:
            out["dataset_contract_version"] = DATASET_CONTRACT_VERSION
        if "long_map_future_round_threshold" not in out.columns:
            out["long_map_future_round_threshold"] = int(long_map_future_round_threshold)
        return out
    return derive_exposure_training_frame(
        df,
        long_map_future_round_threshold=long_map_future_round_threshold,
    )


def validate_exposure_training_frame(
    df: pd.DataFrame,
    *,
    min_eligible_rows: int = 1,
) -> dict[str, Any]:
    required = {
        "match_id",
        "map_partition",
        MAP_GROUP_COLUMN,
        "target_name",
        "dataset_contract_version",
        TIME_COLUMN,
        "map_name",
        "halftime_ct_score",
        "halftime_t_score",
        "halftime_score_diff_ct",
        REGRESSION_TARGET,
        OVERTIME_LABEL,
        LONG_MAP_LABEL,
    }
    missing = required - set(df.columns)
    if missing:
        raise ExposureDataQualityError(
            f"Exposure training frame missing required columns: {sorted(missing)}"
        )
    if len(df) < int(min_eligible_rows):
        raise ExposureDataQualityError(
            f"Exposure training frame has too few rows: observed={len(df)}, required={min_eligible_rows}."
        )

    duplicate_map_rows = int(df.duplicated(subset=["match_id", "map_partition"], keep=False).sum())
    if duplicate_map_rows:
        raise ExposureDataQualityError(
            "Exposure training frame must contain exactly one row per match_id + map_partition: "
            f"duplicate_row_count={duplicate_map_rows}."
        )

    target_mismatch_rows = int((df["target_name"].astype(str) != TARGET_NAME).sum())
    if target_mismatch_rows:
        raise ExposureDataQualityError(
            f"Exposure training frame contains rows outside target_name={TARGET_NAME}: "
            f"row_count={target_mismatch_rows}."
        )

    halftime_totals = (
        pd.to_numeric(df["halftime_ct_score"], errors="coerce")
        + pd.to_numeric(df["halftime_t_score"], errors="coerce")
    )
    bad_halftime_total_rows = int((halftime_totals != 12).sum())
    bad_future_rows = int((pd.to_numeric(df[REGRESSION_TARGET], errors="coerce") <= 0).sum())
    if bad_halftime_total_rows or bad_future_rows:
        raise ExposureDataQualityError(
            "Exposure frame has ineligible halftime/future rows: "
            f"bad_halftime_total_rows={bad_halftime_total_rows}, bad_future_rows={bad_future_rows}."
        )

    out = df.copy()
    expected_overtime = (pd.to_numeric(out[REGRESSION_TARGET], errors="coerce") > 12).astype(int)
    expected_long_map = (
        pd.to_numeric(out[REGRESSION_TARGET], errors="coerce")
        >= pd.to_numeric(out["long_map_future_round_threshold"], errors="coerce").fillna(
            LONG_MAP_FUTURE_ROUND_THRESHOLD
        )
    ).astype(int)
    bad_overtime_labels = int((pd.to_numeric(out[OVERTIME_LABEL], errors="coerce") != expected_overtime).sum())
    bad_long_map_labels = int((pd.to_numeric(out[LONG_MAP_LABEL], errors="coerce") != expected_long_map).sum())
    if bad_overtime_labels or bad_long_map_labels:
        raise ExposureDataQualityError(
            "Exposure frame label columns do not match future_round_count thresholds: "
            f"bad_overtime_labels={bad_overtime_labels}, bad_long_map_labels={bad_long_map_labels}."
        )

    return {
        "eligible_row_count": int(len(df)),
        "duplicate_map_row_count": duplicate_map_rows,
        "bad_halftime_total_rows": bad_halftime_total_rows,
        "bad_future_rows": bad_future_rows,
        "target_mismatch_rows": target_mismatch_rows,
        "overtime_positive_count": int(pd.to_numeric(df[OVERTIME_LABEL], errors="coerce").fillna(0).sum()),
        "long_map_positive_count": int(pd.to_numeric(df[LONG_MAP_LABEL], errors="coerce").fillna(0).sum()),
    }


def chronological_map_train_holdout_split(
    df: pd.DataFrame,
    *,
    holdout_fraction: float = 0.2,
) -> ExposureSplit:
    if not 0.0 < float(holdout_fraction) < 1.0:
        raise ValueError("holdout_fraction must be between 0 and 1.")
    required = {TIME_COLUMN, MAP_GROUP_COLUMN, REGRESSION_TARGET}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Exposure frame missing required split columns: {sorted(missing)}")

    ordered = df.copy()
    ordered[TIME_COLUMN] = pd.to_datetime(ordered[TIME_COLUMN], errors="coerce", utc=False)
    if ordered[TIME_COLUMN].isna().any():
        raise ValueError("match_datetime contains null or unparseable values.")
    ordered = ordered.sort_values([TIME_COLUMN, "match_id", "map_partition"]).reset_index(drop=True)

    timestamp_meta = (
        ordered[[TIME_COLUMN]]
        .drop_duplicates(subset=[TIME_COLUMN])
        .sort_values([TIME_COLUMN])
        .reset_index(drop=True)
    )
    if len(timestamp_meta) < 2:
        raise ValueError("At least two chronological match_datetime values are required for exposure splitting.")

    holdout_timestamps = max(1, int(math.ceil(len(timestamp_meta) * float(holdout_fraction))))
    train_timestamps = len(timestamp_meta) - holdout_timestamps
    if train_timestamps < 1:
        raise ValueError("Chronological split would leave no training timestamps.")

    train_cutoff_values = set(timestamp_meta.iloc[:train_timestamps][TIME_COLUMN])
    train_df = ordered.loc[ordered[TIME_COLUMN].isin(train_cutoff_values)].copy()
    holdout_df = ordered.loc[~ordered[TIME_COLUMN].isin(train_cutoff_values)].copy()
    if train_df.empty or holdout_df.empty:
        raise ValueError("Chronological split yielded an empty train or holdout frame.")

    train_keys = set(train_df[MAP_GROUP_COLUMN].astype(str))
    holdout_keys = set(holdout_df[MAP_GROUP_COLUMN].astype(str))
    overlap = sorted(train_keys.intersection(holdout_keys))
    if overlap:
        raise ValueError(f"Chronological exposure split leaked map groups across train/holdout: {overlap}")

    return ExposureSplit(
        train_df=train_df,
        holdout_df=holdout_df,
        summary={
            "split_type": "chronological_holdout",
            "random_split_used": False,
            "grouped_by": MAP_GROUP_COLUMN,
            "equal_timestamp_groups_kept_together": True,
            "holdout_fraction": float(holdout_fraction),
            "train_row_count": int(len(train_df)),
            "holdout_row_count": int(len(holdout_df)),
            "train_map_count": int(len(train_keys)),
            "holdout_map_count": int(len(holdout_keys)),
            "train_timestamp_count": int(train_df[TIME_COLUMN].nunique()),
            "holdout_timestamp_count": int(holdout_df[TIME_COLUMN].nunique()),
            "train_start": pd.Timestamp(train_df[TIME_COLUMN].min()).isoformat(),
            "train_end": pd.Timestamp(train_df[TIME_COLUMN].max()).isoformat(),
            "holdout_start": pd.Timestamp(holdout_df[TIME_COLUMN].min()).isoformat(),
            "holdout_end": pd.Timestamp(holdout_df[TIME_COLUMN].max()).isoformat(),
            "train_holdout_map_overlap_count": 0,
        },
    )


def select_feature_columns(df: pd.DataFrame) -> list[str]:
    features: list[str] = []
    for column in df.columns.tolist():
        if column in NON_FEATURE_COLUMNS:
            continue
        if column.startswith("future_") or "future_round_count" in column:
            continue
        if column.endswith("_raw") or column.startswith("raw_"):
            continue
        if column.endswith("_id") or column.endswith("_key"):
            continue
        if "steam_id" in column or "hltv_id" in column:
            continue
        if pd.api.types.is_datetime64_any_dtype(df[column]):
            continue
        features.append(column)
    if not features:
        raise ValueError("No player_second_half_exposure_v1 feature columns were selected.")
    return features


def _make_regression_pipeline(
    estimator: Any,
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
) -> Pipeline:
    return Pipeline(
        steps=[
            ("preprocessor", build_preprocessor(categorical_columns, numeric_columns)),
            ("regressor", estimator),
        ]
    )


def _make_classifier_pipeline(
    estimator: Any,
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
) -> Pipeline:
    return Pipeline(
        steps=[
            ("preprocessor", build_preprocessor(categorical_columns, numeric_columns)),
            ("classifier", estimator),
        ]
    )


def clip_remaining_round_predictions(predictions: Sequence[float]) -> np.ndarray:
    values = np.asarray(predictions, dtype=float)
    return np.clip(values, 0.0, None)


def _score_regression(y_true: pd.Series, predictions: Sequence[float]) -> dict[str, float]:
    clipped = clip_remaining_round_predictions(predictions)
    actual = y_true.to_numpy(dtype=float)
    return {
        "holdout_mae": float(mean_absolute_error(actual, clipped)),
        "holdout_rmse": float(math.sqrt(mean_squared_error(actual, clipped))),
        "prediction_min": float(np.min(clipped)),
        "prediction_max": float(np.max(clipped)),
        "prediction_mean": float(np.mean(clipped)),
        "actual_mean": float(np.mean(actual)),
    }


def _positive_class_probability(estimator: Pipeline, X: pd.DataFrame) -> np.ndarray:
    probabilities = estimator.predict_proba(X)
    classifier = estimator.named_steps["classifier"]
    classes = list(getattr(classifier, "classes_", []))
    if 1 in classes:
        return probabilities[:, classes.index(1)]
    return np.zeros(len(X), dtype=float)


def _classification_metrics(y_true: pd.Series, probabilities: Sequence[float]) -> dict[str, Any]:
    actual = pd.to_numeric(y_true, errors="coerce").fillna(0).astype(int).to_numpy()
    probs = np.asarray(probabilities, dtype=float)
    predicted = (probs >= 0.5).astype(int)
    support_positive = int((actual == 1).sum())
    support_negative = int((actual == 0).sum())
    auc_supported = support_positive > 0 and support_negative > 0
    return {
        "support": {
            "positive": support_positive,
            "negative": support_negative,
            "total": int(len(actual)),
        },
        "accuracy": float(accuracy_score(actual, predicted)),
        "precision": float(precision_score(actual, predicted, zero_division=0)),
        "recall": float(recall_score(actual, predicted, zero_division=0)),
        "f1": float(f1_score(actual, predicted, zero_division=0)),
        "roc_auc": float(roc_auc_score(actual, probs)) if auc_supported else None,
        "roc_auc_supported": bool(auc_supported),
        "unsupported_reason": None
        if auc_supported
        else "roc_auc requires both positive and negative holdout labels.",
        "probability_min": float(np.min(probs)) if len(probs) else None,
        "probability_max": float(np.max(probs)) if len(probs) else None,
        "probability_mean": float(np.mean(probs)) if len(probs) else None,
    }


def _train_dummy_regressor(
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    feature_columns: Sequence[str],
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
) -> RegressionResult:
    pipeline = _make_regression_pipeline(
        DummyRegressor(strategy="mean"),
        categorical_columns,
        numeric_columns,
    )
    pipeline.fit(train_df[list(feature_columns)], train_df[REGRESSION_TARGET])
    predictions = clip_remaining_round_predictions(pipeline.predict(holdout_df[list(feature_columns)]))
    return RegressionResult(
        name=BASELINE_MODEL,
        family="dummy",
        estimator=pipeline,
        metrics=_score_regression(holdout_df[REGRESSION_TARGET], predictions),
        predictions=predictions,
        effective_params={"strategy": "mean"},
    )


def _train_random_forest_regressor(
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    feature_columns: Sequence[str],
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
    config: ExposureTrainingConfig,
) -> RegressionResult:
    params = {
        "n_estimators": int(config.rf_n_estimators),
        "min_samples_leaf": int(config.min_samples_leaf),
        "random_state": int(config.random_state),
        "n_jobs": -1,
    }
    pipeline = _make_regression_pipeline(
        RandomForestRegressor(**params),
        categorical_columns,
        numeric_columns,
    )
    pipeline.fit(train_df[list(feature_columns)], train_df[REGRESSION_TARGET])
    predictions = clip_remaining_round_predictions(pipeline.predict(holdout_df[list(feature_columns)]))
    return RegressionResult(
        name=RANDOM_FOREST_MODEL,
        family="random_forest",
        estimator=pipeline,
        metrics=_score_regression(holdout_df[REGRESSION_TARGET], predictions),
        predictions=predictions,
        effective_params=params,
    )


def _train_classifier(
    label_name: str,
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    feature_columns: Sequence[str],
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
    config: ExposureTrainingConfig,
) -> ClassifierResult:
    train_labels = pd.to_numeric(train_df[label_name], errors="coerce").fillna(0).astype(int)
    if train_labels.nunique(dropna=True) < 2:
        estimator = DummyClassifier(strategy="constant", constant=int(train_labels.iloc[0]))
        params: dict[str, Any] = {"strategy": "constant", "constant": int(train_labels.iloc[0])}
    else:
        params = {
            "n_estimators": int(config.rf_n_estimators),
            "min_samples_leaf": int(config.min_samples_leaf),
            "random_state": int(config.random_state),
            "n_jobs": -1,
            "class_weight": "balanced",
        }
        estimator = RandomForestClassifier(**params)

    pipeline = _make_classifier_pipeline(estimator, categorical_columns, numeric_columns)
    pipeline.fit(train_df[list(feature_columns)], train_labels)
    probabilities = _positive_class_probability(pipeline, holdout_df[list(feature_columns)])
    return ClassifierResult(
        label_name=label_name,
        estimator=pipeline,
        metrics=_classification_metrics(holdout_df[label_name], probabilities),
        probabilities=probabilities,
        effective_params=params,
    )


def _best_regression_model(results: Mapping[str, RegressionResult]) -> RegressionResult:
    return min(results.values(), key=lambda result: result.metrics["holdout_mae"])


def _score_diff_bucket(value: Any) -> str:
    try:
        score = int(value)
    except (TypeError, ValueError):
        return "unknown"
    if score <= -5:
        return "ct_trailing_5_plus"
    if score <= -2:
        return "ct_trailing_2_to_4"
    if score <= 1:
        return "close_minus1_to_plus1"
    if score <= 4:
        return "ct_leading_2_to_4"
    return "ct_leading_5_plus"


def exposure_slice_metrics(
    holdout_df: pd.DataFrame,
    predictions: Sequence[float],
    *,
    min_samples_per_slice: int,
) -> dict[str, Any]:
    required = {"map_name", "halftime_score_diff_ct", REGRESSION_TARGET}
    missing = required - set(holdout_df.columns)
    if missing:
        raise ValueError(f"Missing required columns for exposure slice metrics: {sorted(missing)}")
    work = holdout_df.copy()
    work["expected_remaining_rounds"] = clip_remaining_round_predictions(predictions)
    work["score_diff_bucket"] = work["halftime_score_diff_ct"].map(_score_diff_bucket)
    dimensions = {
        "map": "map_name",
        "score_diff_bucket": "score_diff_bucket",
    }
    out: dict[str, Any] = {}
    for dimension_name, column_name in dimensions.items():
        buckets: dict[str, Any] = {}
        for bucket, bucket_df in work.groupby(column_name, dropna=False):
            if len(bucket_df) < int(min_samples_per_slice):
                continue
            metrics = _score_regression(
                bucket_df[REGRESSION_TARGET],
                bucket_df["expected_remaining_rounds"],
            )
            buckets[str(bucket)] = {
                "row_count": int(len(bucket_df)),
                "mae": metrics["holdout_mae"],
                "rmse": metrics["holdout_rmse"],
                "actual_mean": metrics["actual_mean"],
                "prediction_mean": metrics["prediction_mean"],
            }
        out[dimension_name] = {
            "slice_count": int(len(buckets)),
            "min_samples_per_slice": int(min_samples_per_slice),
            "metrics": buckets,
        }
    return out


def train_player_second_half_exposure_models(
    df: pd.DataFrame,
    *,
    config: ExposureTrainingConfig,
    dataset_source: Mapping[str, Any],
) -> ExposureTrainingOutcome:
    selected_models = parse_model_list(config.models)
    exposure_df = ensure_exposure_training_frame(
        df,
        long_map_future_round_threshold=config.long_map_future_round_threshold,
    )
    data_quality = validate_exposure_training_frame(exposure_df)
    data_quality["source_unstable_future_round_count_map_count"] = int(
        exposure_df.attrs.get("source_unstable_future_round_count_map_count", 0)
    )
    data_quality["source_unstable_future_round_count_player_row_count"] = int(
        exposure_df.attrs.get("source_unstable_future_round_count_player_row_count", 0)
    )
    split = chronological_map_train_holdout_split(
        exposure_df,
        holdout_fraction=config.holdout_fraction,
    )
    feature_columns = select_feature_columns(split.train_df)
    categorical_columns, numeric_columns = infer_preprocessing_columns(
        split.train_df[feature_columns],
        forced_categorical_columns=CATEGORICAL_FEATURE_COLUMNS,
    )
    preprocessing_contract = build_preprocessing_contract(
        feature_columns=feature_columns,
        categorical_columns=categorical_columns,
        numeric_columns=numeric_columns,
        forced_categorical_columns=CATEGORICAL_FEATURE_COLUMNS,
    )
    preprocessing_hash = preprocessing_contract_hash(preprocessing_contract)

    regression_results: dict[str, RegressionResult] = {}
    regression_results[BASELINE_MODEL] = _train_dummy_regressor(
        split.train_df,
        split.holdout_df,
        feature_columns,
        categorical_columns,
        numeric_columns,
    )
    if RANDOM_FOREST_MODEL in selected_models:
        regression_results[RANDOM_FOREST_MODEL] = _train_random_forest_regressor(
            split.train_df,
            split.holdout_df,
            feature_columns,
            categorical_columns,
            numeric_columns,
            config,
        )
    best = _best_regression_model(regression_results)

    classifiers = {
        OVERTIME_LABEL: _train_classifier(
            OVERTIME_LABEL,
            split.train_df,
            split.holdout_df,
            feature_columns,
            categorical_columns,
            numeric_columns,
            config,
        ),
        LONG_MAP_LABEL: _train_classifier(
            LONG_MAP_LABEL,
            split.train_df,
            split.holdout_df,
            feature_columns,
            categorical_columns,
            numeric_columns,
            config,
        ),
    }

    trained_at_utc = datetime.now(timezone.utc).isoformat()
    report = {
        "target_name": TARGET_NAME,
        "dataset_contract_version": DATASET_CONTRACT_VERSION,
        "artifact_type": ARTIFACT_TYPE,
        "trained_at_utc": trained_at_utc,
        "dataset_source": dict(dataset_source),
        "row_count": int(len(exposure_df)),
        "grain": "one row per match_id + map_partition",
        "map_group_column": MAP_GROUP_COLUMN,
        "targets": {
            "regression": REGRESSION_TARGET,
            "classification": [OVERTIME_LABEL, LONG_MAP_LABEL],
            "overtime_rule": "future_round_count > 12",
            "long_map_rule": (
                "future_round_count >= "
                f"{int(config.long_map_future_round_threshold)}"
            ),
        },
        "data_quality": data_quality,
        "split_window": split.summary,
        "feature_columns": list(feature_columns),
        "categorical_columns": list(categorical_columns),
        "numeric_columns": list(numeric_columns),
        "non_feature_columns": sorted(NON_FEATURE_COLUMNS),
        "preprocessing_contract": preprocessing_contract,
        "preprocessing_contract_hash": preprocessing_hash,
        "models": {
            name: {
                "model": result.name,
                "family": result.family,
                "metrics": result.metrics,
                "effective_params": result.effective_params,
            }
            for name, result in regression_results.items()
        },
        "best_regression_model": best.name,
        "classification_metrics": {
            label_name: {
                "label": result.label_name,
                "metrics": result.metrics,
                "effective_params": result.effective_params,
            }
            for label_name, result in classifiers.items()
        },
        "slice_metrics": exposure_slice_metrics(
            split.holdout_df,
            best.predictions,
            min_samples_per_slice=config.slice_min_samples,
        ),
        "package_versions": collect_library_versions(),
    }
    return ExposureTrainingOutcome(
        report=report,
        regression_models=regression_results,
        classifiers=classifiers,
        best_regression_model_name=best.name,
        artifact_paths={},
    )


def write_exposure_artifacts(
    outcome: ExposureTrainingOutcome,
    output_dir: Path,
) -> ExposureTrainingOutcome:
    output_dir.mkdir(parents=True, exist_ok=True)
    models_dir = output_dir / "models"
    reports_dir = output_dir / "reports"
    models_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    report = dict(outcome.report)
    best_model = outcome.regression_models[outcome.best_regression_model_name]
    bundle = {
        "artifact_type": ARTIFACT_TYPE,
        "target_name": TARGET_NAME,
        "regression_target": REGRESSION_TARGET,
        "classification_labels": [OVERTIME_LABEL, LONG_MAP_LABEL],
        "best_regressor_name": outcome.best_regression_model_name,
        "feature_columns": list(report["feature_columns"]),
        "preprocessing_contract_hash": report["preprocessing_contract_hash"],
        "regressor": best_model.estimator,
        "classifiers": {
            label_name: result.estimator for label_name, result in outcome.classifiers.items()
        },
    }
    bundle_path = models_dir / "player_second_half_exposure_v1_bundle.joblib"
    joblib.dump(bundle, bundle_path)

    metadata = {
        "artifact_type": ARTIFACT_TYPE,
        "artifact_role": "best_bundle",
        "target_name": TARGET_NAME,
        "dataset_contract_version": DATASET_CONTRACT_VERSION,
        "regression_target": REGRESSION_TARGET,
        "classification_labels": [OVERTIME_LABEL, LONG_MAP_LABEL],
        "best_regression_model": outcome.best_regression_model_name,
        "trained_at_utc": report["trained_at_utc"],
        "feature_columns": report["feature_columns"],
        "categorical_columns": report["categorical_columns"],
        "numeric_columns": report["numeric_columns"],
        "split_window": report["split_window"],
        "metrics": {
            "remaining_rounds": report["models"][outcome.best_regression_model_name]["metrics"],
            "classification": report["classification_metrics"],
        },
        "dataset_source": report["dataset_source"],
        "preprocessing_contract_hash": report["preprocessing_contract_hash"],
        "bundle_path": str(bundle_path.resolve()),
        "callable_helpers": {
            "load": "player_second_half_exposure_training.load_player_second_half_exposure_artifact",
            "predict": "player_second_half_exposure_training.predict_player_second_half_exposure",
        },
        "package_versions": report["package_versions"],
    }
    metadata_path = models_dir / "player_second_half_exposure_v1_best.metadata.json"
    metadata_path.write_text(json.dumps(metadata, indent=2, sort_keys=True), encoding="utf-8")

    predictions_path = reports_dir / "player_second_half_exposure_v1_holdout_predictions.csv"
    pd.DataFrame(
        {
            "expected_remaining_rounds": best_model.predictions,
            "overtime_probability": outcome.classifiers[OVERTIME_LABEL].probabilities,
            "long_map_probability": outcome.classifiers[LONG_MAP_LABEL].probabilities,
        }
    ).to_csv(predictions_path, index=False)

    report_path = reports_dir / "player_second_half_exposure_v1_training_report.json"
    artifact_paths = {
        "bundle": str(bundle_path.resolve()),
        "best_metadata": str(metadata_path.resolve()),
        "holdout_predictions": str(predictions_path.resolve()),
        "training_report": str(report_path.resolve()),
    }
    final_report = dict(report)
    final_report["artifacts"] = artifact_paths
    report_path.write_text(json.dumps(final_report, indent=2, sort_keys=True), encoding="utf-8")
    return ExposureTrainingOutcome(
        report=final_report,
        regression_models=outcome.regression_models,
        classifiers=outcome.classifiers,
        best_regression_model_name=outcome.best_regression_model_name,
        artifact_paths=artifact_paths,
    )


def load_training_frame_from_cache(path: Path) -> pd.DataFrame:
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        return pd.read_parquet(path)
    if suffix == ".csv":
        return pd.read_csv(path)
    if suffix in {".pkl", ".pickle"}:
        return pd.read_pickle(path)
    raise ValueError("Unsupported input cache extension. Use .parquet, .csv, .pkl, or .pickle.")


def load_training_frame_for_cli(
    *,
    input_cache: Path,
    long_map_future_round_threshold: int = LONG_MAP_FUTURE_ROUND_THRESHOLD,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    df = load_training_frame_from_cache(input_cache)
    exposure_df = ensure_exposure_training_frame(
        df,
        long_map_future_round_threshold=long_map_future_round_threshold,
    )
    return exposure_df, {
        "source_type": "cache",
        "path": str(input_cache.resolve()),
        "input_rows": int(len(df)),
        "derived_exposure_rows": int(len(exposure_df)),
    }


def load_player_second_half_exposure_artifact(path: Path) -> LoadedExposureArtifact:
    """Load a callable exposure artifact from an output dir, metadata file, or bundle file."""

    input_path = Path(path)
    if input_path.is_dir():
        metadata_path = input_path / "models" / "player_second_half_exposure_v1_best.metadata.json"
    elif input_path.suffix.lower() == ".json":
        metadata_path = input_path
    else:
        metadata_path = input_path.with_name("player_second_half_exposure_v1_best.metadata.json")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    bundle_path = Path(metadata["bundle_path"])
    bundle = joblib.load(bundle_path)
    if metadata.get("artifact_type") != ARTIFACT_TYPE or bundle.get("artifact_type") != ARTIFACT_TYPE:
        raise ValueError("Loaded artifact is not a player_second_half_exposure_v1 bundle.")
    return LoadedExposureArtifact(metadata=metadata, bundle=bundle)


def predict_player_second_half_exposure(
    frame: pd.DataFrame,
    artifact: LoadedExposureArtifact,
) -> pd.DataFrame:
    """Predict remaining rounds and overtime/long-map probabilities for map-grain rows."""

    feature_columns = list(artifact.metadata["feature_columns"])
    missing = [column for column in feature_columns if column not in frame.columns]
    if missing:
        raise ValueError(f"Exposure prediction frame missing required feature columns: {missing}")
    X = frame[feature_columns]
    regressor = artifact.bundle["regressor"]
    classifiers = artifact.bundle["classifiers"]
    expected_rounds = clip_remaining_round_predictions(regressor.predict(X))
    out = pd.DataFrame({"expected_remaining_rounds": expected_rounds}, index=frame.index)
    if OVERTIME_LABEL in classifiers:
        out["overtime_probability"] = _positive_class_probability(classifiers[OVERTIME_LABEL], X)
    if LONG_MAP_LABEL in classifiers:
        out["long_map_probability"] = _positive_class_probability(classifiers[LONG_MAP_LABEL], X)
    return out
