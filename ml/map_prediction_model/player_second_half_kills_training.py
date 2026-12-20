"""Training pipeline for player_second_half_kills_v1 regression models."""

from __future__ import annotations

import importlib
import importlib.metadata
import json
import math
import shutil
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import joblib
import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, RegressorMixin, clone
from sklearn.dummy import DummyRegressor
from sklearn.inspection import permutation_importance
from sklearn.metrics import mean_absolute_error, mean_squared_error
from sklearn.pipeline import Pipeline

from player_second_half_kills_duckdb_loader import (
    DEFAULT_DATASET_CONTRACT_VERSION,
    TARGET_NAME,
    PlayerSecondHalfKillsDuckDBConfig,
    load_player_second_half_kills_training_frame_duckdb,
    resolve_player_second_half_kills_duckdb_config,
)
from player_second_half_exposure_training import (
    ARTIFACT_TYPE as EXPOSURE_ARTIFACT_TYPE,
    MAP_MEAN_COLUMNS as EXPOSURE_MAP_MEAN_COLUMNS,
    MAP_RATE_COLUMNS as EXPOSURE_MAP_RATE_COLUMNS,
    MAP_SUM_COLUMNS as EXPOSURE_MAP_SUM_COLUMNS,
    MAP_TAKE_FIRST_COLUMNS as EXPOSURE_MAP_TAKE_FIRST_COLUMNS,
    TARGET_NAME as EXPOSURE_TARGET_NAME,
    LoadedExposureArtifact,
    load_player_second_half_exposure_artifact,
    predict_player_second_half_exposure,
)
from preprocessing import (
    build_preprocessing_contract,
    build_preprocessor,
    infer_preprocessing_columns,
    preprocessing_contract_hash,
)

LABEL_COLUMN = "future_kills_r13_plus"
RATE_LABEL_COLUMN = "future_kills_per_future_round"
MAP_FUTURE_ROUND_COUNT_COLUMN = "future_round_count"
PLAYER_FUTURE_ROUND_COUNT_COLUMN = "player_future_round_count"
TIME_COLUMN = "match_datetime"
MATCH_GROUP_COLUMN = "match_key"

BASELINE_MODEL = "dummy"
XGBOOST_OBJECTIVES: dict[str, str] = {
    "xgb_poisson": "count:poisson",
    "xgb_squarederror": "reg:squarederror",
    "xgb_pseudohuber": "reg:pseudohubererror",
}
CATBOOST_LOSSES: dict[str, str] = {
    "catboost_poisson": "Poisson",
    "catboost_rmse": "RMSE",
}
DEFAULT_MODELS: tuple[str, ...] = (
    BASELINE_MODEL,
    "xgb_poisson",
    "xgb_squarederror",
    "xgb_pseudohuber",
    "catboost_poisson",
    "catboost_rmse",
)

CATEGORICAL_FEATURE_COLUMNS: tuple[str, ...] = (
    "map_name",
    "second_half_side",
    "contact_history_depth_bucket",
    "prior_history_depth_bucket",
)

IDENTITY_MODE_NONE = "none"
IDENTITY_MODE_CATBOOST_STEAM_ID = "catboost_steam_id"
IDENTITY_MODES: tuple[str, ...] = (
    IDENTITY_MODE_NONE,
    IDENTITY_MODE_CATBOOST_STEAM_ID,
)
IDENTITY_SOURCE_COLUMN = "player_steam_id"
IDENTITY_FEATURE_COLUMN = "player_steam_id_cat"
IDENTITY_MISSING_PLAYER_SENTINEL = "__missing_player_steam_id__"
IDENTITY_TOP_PLAYER_MIN_HOLDOUT_ROWS = 3
IDENTITY_TOP_PLAYER_LIMIT = 20
PREPROCESSING_KIND_SKLEARN = "sklearn_column_transformer_v1"
PREPROCESSING_KIND_CATBOOST_NATIVE = "catboost_native_categorical_v1"
CATBOOST_MISSING_CATEGORY_SENTINEL = "__missing_catboost_category__"

MODEL_INPUT_AUDIT_COLUMNS: tuple[str, ...] = (
    "contact_features_joined",
    "rolling_priors_joined",
    "first_half_player_rounds",
)

MODEL_INPUT_DETERMINISTIC_DUPLICATE_COLUMNS: tuple[str, ...] = (
    "first_half_side",
    "first_half_weapon_kills",
    "halftime_ct_score",
    "halftime_t_score",
)

ECONOMY_VALUE_COLUMNS: tuple[str, ...] = (
    "first_half_avg_start_money",
    "first_half_avg_start_equipment_value",
    "first_half_eco_rounds",
    "first_half_force_rounds",
    "first_half_full_buy_rounds",
)

ECONOMY_READINESS_COLUMNS: tuple[str, ...] = (
    "first_half_economy_source_rounds",
    "first_half_start_money_observed_rounds",
    "first_half_start_money_null_rounds",
    "first_half_start_equipment_value_observed_rounds",
    "first_half_start_equipment_value_null_rounds",
    "first_half_start_money_available_rate",
    "first_half_start_equipment_value_available_rate",
    "first_half_buy_type_observed_rounds",
    "first_half_buy_type_null_rounds",
    "first_half_buy_type_available_rate",
    "first_half_money_equipment_complete",
    "first_half_buy_type_complete",
)

NON_FEATURE_COLUMNS: set[str] = {
    LABEL_COLUMN,
    RATE_LABEL_COLUMN,
    "target_name",
    "dataset_contract_version",
    "match_id",
    "map_partition",
    IDENTITY_SOURCE_COLUMN,
    IDENTITY_FEATURE_COLUMN,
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
    "player_hltv_id",
    "player_canonical_name",
    "player_name",
    "player_team_id",
    "player_clan_name",
    "prediction_cutoff_round",
    "active_map_pool_version",
    "active_v1_map_pool_member",
    MAP_FUTURE_ROUND_COUNT_COLUMN,
    PLAYER_FUTURE_ROUND_COUNT_COLUMN,
    *MODEL_INPUT_AUDIT_COLUMNS,
    *MODEL_INPUT_DETERMINISTIC_DUPLICATE_COLUMNS,
    *ECONOMY_VALUE_COLUMNS,
    *ECONOMY_READINESS_COLUMNS,
}


class PlayerSecondHalfKillsTrainingError(RuntimeError):
    """Base error for player_second_half_kills_v1 training failures."""


class GPUTrainingUnavailableError(PlayerSecondHalfKillsTrainingError):
    """Raised when required GPU challenger training cannot run."""


class BaselineGateError(PlayerSecondHalfKillsTrainingError):
    """Raised when the best GPU challenger does not beat the dummy baseline."""


class TrainingDataQualityError(PlayerSecondHalfKillsTrainingError):
    """Raised when the training frame violates row eligibility or quality gates."""


@dataclass(frozen=True)
class TrainingConfig:
    """
    Training configuration for player_second_half_kills_v1 models.

    NOTE: XGBoost and CatBoost hyperparameter defaults here (xgb_learning_rate, xgb_max_depth,
    xgb_subsample, xgb_colsample_bytree, catboost_learning_rate, catboost_depth) MUST remain
    in sync with the defaults in build_xgboost_params() and build_catboost_params(). They are
    intentionally duplicated so those functions can be called standalone, but any edit to one
    location MUST be reflected in the other to prevent silent drift.
    """
    output_dir: Path
    models: tuple[str, ...] = DEFAULT_MODELS
    device: str = "auto"
    gpu_id: int = 0
    require_gpu: bool = False
    allow_cpu_fallback: bool = False
    holdout_fraction: float = 0.2
    random_state: int = 42
    xgb_n_estimators: int = 300
    xgb_learning_rate: float = 0.05
    xgb_max_depth: int = 6
    xgb_subsample: float = 0.9
    xgb_colsample_bytree: float = 0.9
    catboost_iterations: int = 300
    catboost_learning_rate: float = 0.05
    catboost_depth: int = 6
    slice_min_samples: int = 1
    require_beat_baseline: bool = True
    exposure_artifact_path: Path | None = None
    identity_mode: str = IDENTITY_MODE_NONE

    def __post_init__(self) -> None:
        if self.identity_mode not in IDENTITY_MODES:
            raise ValueError(f"identity_mode must be one of: {', '.join(IDENTITY_MODES)}.")


@dataclass(frozen=True)
class ChronologicalSplit:
    train_df: pd.DataFrame
    holdout_df: pd.DataFrame
    summary: dict[str, Any]


@dataclass(frozen=True)
class ModelResult:
    name: str
    family: str
    objective: str | None
    estimator: Any
    metrics: dict[str, float]
    predictions: np.ndarray
    effective_params: dict[str, Any]
    library_versions: dict[str, str | None]
    device_mode: str
    gpu_id: int | None
    cpu_fallback_used: bool
    cpu_fallback_reason: str | None
    gpu_runtime_evidence: dict[str, Any]
    feature_spec: "FeatureSpec"


@dataclass(frozen=True)
class FeatureSpec:
    model_family: str
    identity_mode: str
    feature_columns: tuple[str, ...]
    categorical_columns: tuple[str, ...]
    numeric_columns: tuple[str, ...]
    preprocessing_kind: str
    preprocessing_contract: dict[str, Any]
    preprocessing_contract_hash: str


@dataclass(frozen=True)
class ExposureAwareCandidateResult:
    model_name: str
    rate_target: str
    estimator: Any
    rate_predictions: np.ndarray
    exposure_predictions: pd.DataFrame
    total_predictions: np.ndarray
    metrics: dict[str, float]
    comparison: dict[str, Any]
    exposure_artifact: dict[str, Any]


@dataclass(frozen=True)
class TrainingOutcome:
    report: dict[str, Any]
    models: dict[str, ModelResult]
    best_model_name: str
    holdout_predictions: pd.DataFrame
    artifact_paths: dict[str, str]
    exposure_aware_candidate: ExposureAwareCandidateResult | None = None


REQUIRED_QUALITY_COLUMNS: tuple[str, ...] = (
    "match_id",
    "map_partition",
    "player_steam_id",
    "target_name",
    "match_datetime",
    "map_name",
    "active_v1_map_pool_member",
    "halftime_ct_score",
    "halftime_t_score",
    "first_half_player_rounds",
    MAP_FUTURE_ROUND_COUNT_COLUMN,
    PLAYER_FUTURE_ROUND_COUNT_COLUMN,
    LABEL_COLUMN,
)


def parse_model_list(raw: str | Sequence[str] | None) -> tuple[str, ...]:
    if raw is None:
        requested = list(DEFAULT_MODELS)
    elif isinstance(raw, str):
        requested = [token.strip() for token in raw.split(",") if token.strip()]
    else:
        requested = []
        for value in raw:
            requested.extend(token.strip() for token in str(value).split(",") if token.strip())

    valid = {BASELINE_MODEL, *XGBOOST_OBJECTIVES.keys(), *CATBOOST_LOSSES.keys()}
    unknown = sorted(set(requested) - valid)
    if unknown:
        raise ValueError(f"Unsupported player_second_half_kills_v1 model(s): {unknown}")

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
        "xgboost": _package_version("xgboost"),
        "catboost": _package_version("catboost"),
        "joblib": _package_version("joblib"),
    }


def validate_training_frame_quality(
    df: pd.DataFrame,
    *,
    min_eligible_rows: int = 1,
    max_required_null_rate: float = 0.0,
) -> dict[str, Any]:
    """Validate player_second_half_kills_v1 row eligibility and return a compact profile."""

    if int(min_eligible_rows) <= 0:
        raise ValueError("min_eligible_rows must be a positive integer.")
    if not 0.0 <= float(max_required_null_rate) <= 1.0:
        raise ValueError("max_required_null_rate must be between 0 and 1.")

    missing = [column for column in REQUIRED_QUALITY_COLUMNS if column not in df.columns]
    if missing:
        raise TrainingDataQualityError(
            "Training frame is missing required player_second_half_kills_v1 quality columns: "
            f"{missing}"
        )
    if len(df) < int(min_eligible_rows):
        raise TrainingDataQualityError(
            "Training frame does not meet the minimum eligible row count: "
            f"observed={len(df)}, required={int(min_eligible_rows)}."
        )

    null_rates = {
        column: float(df[column].isna().mean())
        for column in REQUIRED_QUALITY_COLUMNS
    }
    excessive_nulls = {
        column: rate
        for column, rate in null_rates.items()
        if rate > float(max_required_null_rate)
    }
    if excessive_nulls:
        raise TrainingDataQualityError(
            "Training frame has required-column null rates above "
            f"{float(max_required_null_rate):.3f}: {excessive_nulls}"
        )

    grain_columns = ["match_id", "map_partition", "player_steam_id"]
    duplicate_grain_count = int(df.duplicated(subset=grain_columns, keep=False).sum())
    if duplicate_grain_count:
        raise TrainingDataQualityError(
            "Training frame contains duplicate rows at match_id + map_partition + player_steam_id grain: "
            f"duplicate_row_count={duplicate_grain_count}."
        )

    inactive_or_train_rows = int(
        (
            (pd.to_numeric(df["active_v1_map_pool_member"], errors="coerce") != 1)
            | (df["map_name"].astype(str).str.lower() == "train")
        ).sum()
    )
    if inactive_or_train_rows:
        raise TrainingDataQualityError(
            "Training frame contains inactive-map or train rows: "
            f"row_count={inactive_or_train_rows}."
        )

    halftime_totals = (
        pd.to_numeric(df["halftime_ct_score"], errors="coerce")
        + pd.to_numeric(df["halftime_t_score"], errors="coerce")
    )
    bad_halftime_total_rows = int((halftime_totals != 12).sum())
    if bad_halftime_total_rows:
        raise TrainingDataQualityError(
            "Training frame contains rows whose halftime CT+T score total is not 12: "
            f"row_count={bad_halftime_total_rows}."
        )

    bad_first_half_rows = int((pd.to_numeric(df["first_half_player_rounds"], errors="coerce") != 12).sum())
    future_rounds = pd.to_numeric(df[MAP_FUTURE_ROUND_COUNT_COLUMN], errors="coerce")
    player_future_rounds = pd.to_numeric(df[PLAYER_FUTURE_ROUND_COUNT_COLUMN], errors="coerce")
    bad_future_rows = int((future_rounds <= 0).sum())
    bad_player_future_rows = int((player_future_rounds <= 0).sum())
    if bad_first_half_rows or bad_future_rows or bad_player_future_rows:
        raise TrainingDataQualityError(
            "Training frame contains ineligible first-half or future-round rows: "
            f"first_half_player_rounds_not_12={bad_first_half_rows}, "
            f"future_round_count_nonpositive={bad_future_rows}, "
            f"player_future_round_count_nonpositive={bad_player_future_rows}."
        )

    future_round_profile = (
        df.assign(_future_round_count=future_rounds)
        .groupby(["match_id", "map_partition"], dropna=False)["_future_round_count"]
        .agg(["min", "max"])
    )
    unstable_future_round_count_map_count = int(
        (future_round_profile["min"] != future_round_profile["max"]).sum()
    )
    if unstable_future_round_count_map_count:
        raise TrainingDataQualityError(
            "Training frame contains map groups where map-level future_round_count "
            "disagrees across player rows: "
            f"unstable_map_count={unstable_future_round_count_map_count}."
        )

    wrong_target_rows = int((df["target_name"].astype(str) != TARGET_NAME).sum())
    if wrong_target_rows:
        raise TrainingDataQualityError(
            "Training frame contains rows outside target_name=player_second_half_kills_v1: "
            f"row_count={wrong_target_rows}."
        )

    return {
        "eligible_row_count": int(len(df)),
        "minimum_eligible_rows": int(min_eligible_rows),
        "duplicate_grain_count": duplicate_grain_count,
        "inactive_or_train_rows": inactive_or_train_rows,
        "bad_halftime_total_rows": bad_halftime_total_rows,
        "bad_first_half_rows": bad_first_half_rows,
        "bad_future_rows": bad_future_rows,
        "bad_player_future_rows": bad_player_future_rows,
        "unstable_future_round_count_map_count": unstable_future_round_count_map_count,
        "required_column_null_rates": null_rates,
    }


def _nvidia_smi_evidence(gpu_id: int) -> dict[str, Any]:
    if shutil.which("nvidia-smi") is None:
        return {
            "nvidia_smi_found": False,
            "gpu_name": None,
            "driver_version": None,
            "probe_error": "nvidia-smi not found on PATH",
        }
    try:
        completed = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=name,driver_version",
                "--format=csv,noheader",
                f"--id={gpu_id}",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=20,
        )
    except Exception as exc:  # pragma: no cover - platform dependent
        return {
            "nvidia_smi_found": True,
            "gpu_name": None,
            "driver_version": None,
            "probe_error": f"{type(exc).__name__}: {exc}",
        }

    first_line = (completed.stdout or "").strip().splitlines()[0] if completed.stdout.strip() else ""
    parts = [part.strip() for part in first_line.split(",", 1)]
    return {
        "nvidia_smi_found": True,
        "gpu_name": parts[0] if parts else None,
        "driver_version": parts[1] if len(parts) > 1 else None,
        "probe_error": None,
    }


def clip_non_negative(predictions: Sequence[float]) -> np.ndarray:
    values = np.asarray(predictions, dtype=float)
    return np.clip(values, 0.0, None)


def chronological_train_holdout_split(
    df: pd.DataFrame,
    *,
    holdout_fraction: float = 0.2,
) -> ChronologicalSplit:
    if not 0.0 < float(holdout_fraction) < 1.0:
        raise ValueError("holdout_fraction must be between 0 and 1.")
    required = {TIME_COLUMN, MATCH_GROUP_COLUMN, LABEL_COLUMN}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Training frame missing required split columns: {sorted(missing)}")

    ordered = df.copy()
    ordered[TIME_COLUMN] = pd.to_datetime(ordered[TIME_COLUMN], errors="coerce", utc=False)
    if ordered[TIME_COLUMN].isna().any():
        raise ValueError("match_datetime contains null or unparseable values.")
    ordered = ordered.sort_values([TIME_COLUMN, MATCH_GROUP_COLUMN, "map_partition", "player_steam_id"]).reset_index(drop=True)
    match_meta = (
        ordered[[MATCH_GROUP_COLUMN, TIME_COLUMN]]
        .drop_duplicates(subset=[MATCH_GROUP_COLUMN])
        .sort_values([TIME_COLUMN, MATCH_GROUP_COLUMN])
        .reset_index(drop=True)
    )
    if len(match_meta) < 2:
        raise ValueError("At least two matches are required for chronological holdout splitting.")

    holdout_matches = max(1, int(math.ceil(len(match_meta) * float(holdout_fraction))))
    train_matches = len(match_meta) - holdout_matches
    if train_matches < 1:
        raise ValueError("Chronological split would leave no training matches.")

    train_keys = set(match_meta.iloc[:train_matches][MATCH_GROUP_COLUMN].astype(str))
    holdout_keys = set(match_meta.iloc[train_matches:][MATCH_GROUP_COLUMN].astype(str))
    train_df = ordered.loc[ordered[MATCH_GROUP_COLUMN].astype(str).isin(train_keys)].copy()
    holdout_df = ordered.loc[ordered[MATCH_GROUP_COLUMN].astype(str).isin(holdout_keys)].copy()
    if train_df.empty or holdout_df.empty:
        raise ValueError("Chronological split yielded an empty train or holdout frame.")

    return ChronologicalSplit(
        train_df=train_df,
        holdout_df=holdout_df,
        summary={
            "split_type": "chronological_holdout",
            "random_split_used": False,
            "holdout_fraction": float(holdout_fraction),
            "train_row_count": int(len(train_df)),
            "holdout_row_count": int(len(holdout_df)),
            "train_match_count": int(len(train_keys)),
            "holdout_match_count": int(len(holdout_keys)),
            "train_start": pd.Timestamp(train_df[TIME_COLUMN].min()).isoformat(),
            "train_end": pd.Timestamp(train_df[TIME_COLUMN].max()).isoformat(),
            "holdout_start": pd.Timestamp(holdout_df[TIME_COLUMN].min()).isoformat(),
            "holdout_end": pd.Timestamp(holdout_df[TIME_COLUMN].max()).isoformat(),
        },
    )


def select_feature_columns(df: pd.DataFrame) -> list[str]:
    features: list[str] = []
    for column in df.columns.tolist():
        if column in NON_FEATURE_COLUMNS:
            continue
        if column.endswith("_raw") or column.startswith("raw_"):
            continue
        if pd.api.types.is_datetime64_any_dtype(df[column]):
            continue
        features.append(column)
    if not features:
        raise ValueError("No player_second_half_kills_v1 feature columns were selected.")
    return features


def derive_identity_features(df: pd.DataFrame, identity_mode: str) -> pd.DataFrame:
    if identity_mode == IDENTITY_MODE_NONE:
        return df
    if identity_mode != IDENTITY_MODE_CATBOOST_STEAM_ID:
        raise ValueError(f"identity_mode must be one of: {', '.join(IDENTITY_MODES)}.")
    if IDENTITY_SOURCE_COLUMN not in df.columns:
        raise ValueError(
            f"Cannot enable identity_mode={IDENTITY_MODE_CATBOOST_STEAM_ID}; "
            f"missing source column {IDENTITY_SOURCE_COLUMN!r}."
        )
    out = df.copy()
    out[IDENTITY_FEATURE_COLUMN] = (
        out[IDENTITY_SOURCE_COLUMN]
        .astype("string")
        .fillna(IDENTITY_MISSING_PLAYER_SENTINEL)
    )
    return out


def _model_family(model_name: str) -> str:
    if model_name == BASELINE_MODEL:
        return "dummy"
    if model_name in XGBOOST_OBJECTIVES:
        return "xgboost"
    if model_name in CATBOOST_LOSSES:
        return "catboost"
    raise ValueError(f"Unsupported model name for feature spec: {model_name}")


def _build_feature_spec(
    *,
    frame: pd.DataFrame,
    model_family: str,
    identity_mode: str,
    feature_columns: Sequence[str],
    forced_categorical_columns: Sequence[str],
    preprocessing_kind: str = PREPROCESSING_KIND_SKLEARN,
) -> FeatureSpec:
    if IDENTITY_SOURCE_COLUMN in feature_columns:
        raise ValueError(f"{IDENTITY_SOURCE_COLUMN} must not be used as a model feature.")
    if preprocessing_kind not in {PREPROCESSING_KIND_SKLEARN, PREPROCESSING_KIND_CATBOOST_NATIVE}:
        raise ValueError(f"Unsupported preprocessing kind: {preprocessing_kind}")
    categorical_columns, numeric_columns = infer_preprocessing_columns(
        frame[list(feature_columns)],
        forced_categorical_columns=forced_categorical_columns,
    )
    if IDENTITY_SOURCE_COLUMN in numeric_columns or IDENTITY_FEATURE_COLUMN in numeric_columns:
        raise ValueError("Steam ID identity columns must not be exposed as numeric features.")
    preprocessing_contract = build_preprocessing_contract(
        feature_columns=feature_columns,
        categorical_columns=categorical_columns,
        numeric_columns=numeric_columns,
        forced_categorical_columns=forced_categorical_columns,
    )
    if preprocessing_kind == PREPROCESSING_KIND_CATBOOST_NATIVE:
        preprocessing_contract = {
            **preprocessing_contract,
            "contract_kind": PREPROCESSING_KIND_CATBOOST_NATIVE,
            "imputation": {
                "categorical_strategy": "fill_missing_string_sentinel",
                "categorical_missing_sentinel": CATBOOST_MISSING_CATEGORY_SENTINEL,
                "numeric_strategy": "catboost_native",
            },
            "scaling": {
                "numeric_scaler": "none",
                "with_mean": False,
            },
            "encoding": {
                "categorical_encoder": "catboost_native",
                "cat_features": list(categorical_columns),
                "handle_unknown": "native",
            },
        }
    return FeatureSpec(
        model_family=model_family,
        identity_mode=identity_mode,
        feature_columns=tuple(feature_columns),
        categorical_columns=tuple(categorical_columns),
        numeric_columns=tuple(numeric_columns),
        preprocessing_kind=preprocessing_kind,
        preprocessing_contract=preprocessing_contract,
        preprocessing_contract_hash=preprocessing_contract_hash(preprocessing_contract),
    )


def build_model_feature_specs(
    *,
    train_df: pd.DataFrame,
    model_names: Sequence[str],
    identity_mode: str,
) -> dict[str, FeatureSpec]:
    if identity_mode not in IDENTITY_MODES:
        raise ValueError(f"identity_mode must be one of: {', '.join(IDENTITY_MODES)}.")
    common_feature_columns = select_feature_columns(train_df)
    common_forced_categorical = tuple(CATEGORICAL_FEATURE_COLUMNS)
    common_specs_by_family: dict[str, FeatureSpec] = {}
    for family in ("dummy", "xgboost", "catboost"):
        common_specs_by_family[family] = _build_feature_spec(
            frame=train_df,
            model_family=family,
            identity_mode=IDENTITY_MODE_NONE,
            feature_columns=common_feature_columns,
            forced_categorical_columns=common_forced_categorical,
        )

    specs: dict[str, FeatureSpec] = {}
    for model_name in model_names:
        family = _model_family(model_name)
        if family == "catboost" and identity_mode == IDENTITY_MODE_CATBOOST_STEAM_ID:
            if IDENTITY_FEATURE_COLUMN not in train_df.columns:
                raise ValueError(
                    f"Cannot build CatBoost identity feature spec; missing derived column {IDENTITY_FEATURE_COLUMN!r}."
                )
            specs[model_name] = _build_feature_spec(
                frame=train_df,
                model_family=family,
                identity_mode=identity_mode,
                feature_columns=(*common_feature_columns, IDENTITY_FEATURE_COLUMN),
                forced_categorical_columns=(*common_forced_categorical, IDENTITY_FEATURE_COLUMN),
                preprocessing_kind=PREPROCESSING_KIND_CATBOOST_NATIVE,
            )
        else:
            specs[model_name] = common_specs_by_family[family]
    return specs


def _feature_spec_payload(spec: FeatureSpec) -> dict[str, Any]:
    return {
        "model_family": spec.model_family,
        "identity_mode": spec.identity_mode,
        "feature_columns": list(spec.feature_columns),
        "categorical_columns": list(spec.categorical_columns),
        "numeric_columns": list(spec.numeric_columns),
        "preprocessing_kind": spec.preprocessing_kind,
        "preprocessing_contract": spec.preprocessing_contract,
        "preprocessing_contract_hash": spec.preprocessing_contract_hash,
    }


def _identity_config_payload(identity_mode: str) -> dict[str, Any]:
    return {
        "mode": identity_mode,
        "enabled": identity_mode != IDENTITY_MODE_NONE,
        "source_column": IDENTITY_SOURCE_COLUMN if identity_mode == IDENTITY_MODE_CATBOOST_STEAM_ID else None,
        "derived_column": IDENTITY_FEATURE_COLUMN if identity_mode == IDENTITY_MODE_CATBOOST_STEAM_ID else None,
        "catboost_only": identity_mode == IDENTITY_MODE_CATBOOST_STEAM_ID,
    }


def add_kill_rate_target(df: pd.DataFrame) -> pd.DataFrame:
    """Construct the supervised kill-rate target per map-level future round."""

    required = {LABEL_COLUMN, MAP_FUTURE_ROUND_COUNT_COLUMN}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Cannot construct {RATE_LABEL_COLUMN}; missing columns: {sorted(missing)}")
    future_rounds = pd.to_numeric(df[MAP_FUTURE_ROUND_COUNT_COLUMN], errors="coerce")
    future_kills = pd.to_numeric(df[LABEL_COLUMN], errors="coerce")
    invalid_rows = int((future_rounds <= 0).sum() + future_rounds.isna().sum() + future_kills.isna().sum())
    if invalid_rows:
        raise TrainingDataQualityError(
            f"Cannot construct {RATE_LABEL_COLUMN}; invalid target denominator or kills rows={invalid_rows}."
        )
    out = df.copy()
    out[RATE_LABEL_COLUMN] = future_kills.astype(float) / future_rounds.astype(float)
    return out


def _mode_or_first_value(series: pd.Series) -> Any:
    non_null = series.dropna()
    if non_null.empty:
        return None
    modes = non_null.astype(str).mode(dropna=True)
    if not modes.empty:
        return modes.sort_values().iloc[0]
    return non_null.iloc[0]


def _stable_or_first_value(group: pd.DataFrame, column: str) -> Any:
    values = group[column].dropna().drop_duplicates()
    if values.empty:
        return None
    if len(values) == 1:
        return values.iloc[0]
    return _mode_or_first_value(group[column])


def _numeric_group_aggregate(group: pd.DataFrame, column: str, aggregation: str) -> float | None:
    if column not in group.columns:
        return None
    values = pd.to_numeric(group[column], errors="coerce")
    if values.notna().sum() == 0:
        return None
    if aggregation == "sum":
        return float(values.sum())
    if aggregation in {"mean", "rate"}:
        return float(values.mean())
    raise ValueError(f"Unsupported exposure aggregate: {aggregation}")


def derive_exposure_prediction_frame_from_player_frame(
    player_df: pd.DataFrame,
    artifact: LoadedExposureArtifact,
) -> pd.DataFrame:
    """Build map-grain exposure features without reading future_round_count."""

    required = {"match_id", "map_partition"}
    missing = required - set(player_df.columns)
    if missing:
        raise ValueError(f"Cannot build exposure prediction frame; missing columns: {sorted(missing)}")

    feature_columns = list(artifact.metadata["feature_columns"])
    rows: list[dict[str, Any]] = []
    take_first_columns = set(EXPOSURE_MAP_TAKE_FIRST_COLUMNS) - {"future_round_count"}
    for (match_id, map_partition), group in player_df.groupby(["match_id", "map_partition"], dropna=False):
        row: dict[str, Any] = {
            "match_id": match_id,
            "map_partition": map_partition,
        }
        for feature in feature_columns:
            value: Any = None
            if feature == "contact_history_depth_bucket_mode" and "contact_history_depth_bucket" in group.columns:
                value = _mode_or_first_value(group["contact_history_depth_bucket"])
            elif feature == "prior_history_depth_bucket_mode" and "prior_history_depth_bucket" in group.columns:
                value = _mode_or_first_value(group["prior_history_depth_bucket"])
            elif feature.endswith("_map_sum"):
                source = feature.removesuffix("_map_sum")
                if source in EXPOSURE_MAP_SUM_COLUMNS:
                    value = _numeric_group_aggregate(group, source, "sum")
            elif feature.endswith("_map_mean"):
                source = feature.removesuffix("_map_mean")
                if source in EXPOSURE_MAP_MEAN_COLUMNS:
                    value = _numeric_group_aggregate(group, source, "mean")
            elif feature.endswith("_map_rate"):
                source = feature.removesuffix("_map_rate")
                if source in EXPOSURE_MAP_RATE_COLUMNS:
                    value = _numeric_group_aggregate(group, source, "rate")
            elif feature in group.columns and feature in take_first_columns:
                value = _stable_or_first_value(group, feature)
            elif feature in group.columns:
                value = _stable_or_first_value(group, feature)
            row[feature] = value
        rows.append(row)

    out = pd.DataFrame(rows)
    if not out.empty:
        sort_columns = [column for column in ["match_id", "map_partition"] if column in out.columns]
        out = out.sort_values(sort_columns).reset_index(drop=True)
    return out


def predict_exposure_for_player_frame(
    player_df: pd.DataFrame,
    artifact: LoadedExposureArtifact,
) -> pd.DataFrame:
    exposure_frame = derive_exposure_prediction_frame_from_player_frame(player_df, artifact)
    exposure_predictions = predict_player_second_half_exposure(exposure_frame, artifact).copy()
    keyed_predictions = exposure_frame[["match_id", "map_partition"]].copy()
    keyed_predictions = pd.concat([keyed_predictions, exposure_predictions.reset_index(drop=True)], axis=1)
    row_keys = player_df[["match_id", "map_partition"]].copy()
    row_keys["_player_row_order"] = np.arange(len(row_keys))
    merged = row_keys.merge(keyed_predictions, on=["match_id", "map_partition"], how="left", validate="many_to_one")
    if merged["expected_remaining_rounds"].isna().any():
        raise ValueError("Exposure artifact did not produce expected_remaining_rounds for every player row.")
    merged = merged.sort_values("_player_row_order").drop(columns=["_player_row_order"]).reset_index(drop=True)
    return merged.drop(columns=["match_id", "map_partition"])


def build_exposure_aware_total_predictions(
    rate_predictions: Sequence[float],
    exposure_predictions: pd.DataFrame,
) -> np.ndarray:
    if "expected_remaining_rounds" not in exposure_predictions.columns:
        raise ValueError("Exposure predictions must include expected_remaining_rounds.")
    rate = clip_non_negative(rate_predictions)
    expected_rounds = pd.to_numeric(exposure_predictions["expected_remaining_rounds"], errors="coerce")
    if expected_rounds.isna().any():
        raise ValueError("Exposure predictions contain null or non-numeric expected_remaining_rounds.")
    if len(rate) != len(expected_rounds):
        raise ValueError(
            "Rate prediction and exposure prediction lengths differ: "
            f"rate_count={len(rate)}, exposure_count={len(expected_rounds)}."
        )
    return rate * np.clip(expected_rounds.to_numpy(dtype=float), 0.0, None)


def _exposure_artifact_reference(path: Path, artifact: LoadedExposureArtifact) -> dict[str, Any]:
    metadata = artifact.metadata
    return {
        "path": str(Path(path).resolve()),
        "artifact_type": metadata.get("artifact_type", EXPOSURE_ARTIFACT_TYPE),
        "target_name": metadata.get("target_name", EXPOSURE_TARGET_NAME),
        "dataset_contract_version": metadata.get("dataset_contract_version"),
        "best_regression_model": metadata.get("best_regression_model"),
        "trained_at_utc": metadata.get("trained_at_utc"),
        "preprocessing_contract_hash": metadata.get("preprocessing_contract_hash"),
        "bundle_path": metadata.get("bundle_path"),
        "metrics": metadata.get("metrics"),
    }


def _json_safe_scalar(value: Any) -> Any:
    if pd.isna(value):
        return None
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    return value


def _feature_group_name(feature_name: str) -> str:
    name = feature_name.lower()
    if name == "map_name":
        return "map_context"
    if "prior" in name or "history" in name or "depth" in name:
        return "history_priors"
    if "score" in name:
        return "score_state"
    if "side" in name:
        return "side_context"
    if "contact" in name or "site" in name:
        return "contact_history"
    if any(token in name for token in ("weapon", "sniper", "rifle", "pistol", "shots")):
        return "weapon_usage"
    if any(token in name for token in ("damage", "kills", "assist", "death", "kast", "adr")):
        return "player_performance"
    if "economy" in name or "cash" in name or "buy" in name or "money" in name or "equipment" in name:
        return "economy"
    if name.startswith("team") or "_team_" in name:
        return "team_context"
    if name.startswith("opponent") or "opponent" in name:
        return "opponent_context"
    return "other"


def _safe_feature_min_max(series: pd.Series) -> tuple[Any, Any]:
    non_null = series.dropna()
    if non_null.empty:
        return None, None
    if pd.api.types.is_numeric_dtype(series):
        numeric = pd.to_numeric(non_null, errors="coerce").dropna()
        if numeric.empty:
            return None, None
        return _json_safe_scalar(numeric.min()), _json_safe_scalar(numeric.max())
    values = non_null.astype(str)
    return _json_safe_scalar(values.min()), _json_safe_scalar(values.max())


def _series_values_equal(left: pd.Series, right: pd.Series) -> bool:
    sentinel = "__PLAYER_SECOND_HALF_KILLS_MISSING__"
    left_values = left.astype("object").where(pd.notna(left), sentinel).to_numpy()
    right_values = right.astype("object").where(pd.notna(right), sentinel).to_numpy()
    return bool(np.array_equal(left_values, right_values))


def feature_health_diagnostics(
    df: pd.DataFrame,
    feature_columns: Sequence[str],
) -> dict[str, Any]:
    diagnostics: dict[str, Any] = {}
    constants: list[dict[str, Any]] = []
    zero_collapse_risks: list[dict[str, Any]] = []
    source_like_tokens = (
        "contact",
        "history",
        "prior",
        "economy",
        "money",
        "equipment",
        "weapon",
        "sniper",
        "rifle",
        "pistol",
        "shots",
        "damage",
        "kills",
        "site",
        "round",
    )

    for feature in feature_columns:
        series = df[feature]
        min_value, max_value = _safe_feature_min_max(series)
        nunique_non_null = int(series.nunique(dropna=True))
        nunique_including_null = int(series.nunique(dropna=False))
        null_rate = float(series.isna().mean())
        is_numeric = bool(pd.api.types.is_numeric_dtype(series))
        zero_rate: float | None = None
        if is_numeric:
            numeric = pd.to_numeric(series, errors="coerce")
            zero_rate = float((numeric.fillna(np.nan) == 0).mean())

        payload = {
            "dtype": str(series.dtype),
            "group": _feature_group_name(feature),
            "null_rate": null_rate,
            "nunique_non_null": nunique_non_null,
            "nunique_including_null": nunique_including_null,
            "min": min_value,
            "max": max_value,
            "is_constant": bool(nunique_including_null <= 1),
            "zero_rate": zero_rate,
        }
        diagnostics[feature] = payload

        if payload["is_constant"]:
            constants.append(
                {
                    "feature": feature,
                    "constant_value": min_value,
                    "null_rate": null_rate,
                    "dtype": str(series.dtype),
                }
            )

        source_like = any(token in feature.lower() for token in source_like_tokens)
        if is_numeric and zero_rate is not None and null_rate == 0.0 and zero_rate >= 0.95 and source_like:
            zero_collapse_risks.append(
                {
                    "feature": feature,
                    "zero_rate": zero_rate,
                    "null_rate": null_rate,
                    "group": _feature_group_name(feature),
                    "reason": (
                        "numeric source-like feature is nearly all zero with no nulls; "
                        "upstream missing source rows may have collapsed into zero-filled model input"
                    ),
                }
            )

    duplicate_sets: list[list[str]] = []
    seen: set[str] = set()
    feature_list = list(feature_columns)
    for idx, feature in enumerate(feature_list):
        if feature in seen:
            continue
        duplicates = [feature]
        for other in feature_list[idx + 1 :]:
            if other in seen:
                continue
            if _series_values_equal(df[feature], df[other]):
                duplicates.append(other)
        if len(duplicates) > 1:
            duplicate_sets.append(duplicates)
            seen.update(duplicates)

    duplicate_pairs = [
        {"left": group[left_idx], "right": group[right_idx]}
        for group in duplicate_sets
        for left_idx in range(len(group))
        for right_idx in range(left_idx + 1, len(group))
    ]

    return {
        "candidate_feature_count": int(len(feature_list)),
        "features": diagnostics,
        "constant_features": constants,
        "constant_feature_count": int(len(constants)),
        "duplicate_feature_sets": duplicate_sets,
        "duplicate_feature_pairs": duplicate_pairs,
        "duplicate_feature_set_count": int(len(duplicate_sets)),
        "source_null_to_zero_collapse_risks": zero_collapse_risks,
        "source_null_to_zero_collapse_risk_count": int(len(zero_collapse_risks)),
    }


def _optional_numeric_sum(df: pd.DataFrame, column: str) -> float | None:
    if column not in df.columns:
        return None
    return float(pd.to_numeric(df[column], errors="coerce").fillna(0).sum())


def _optional_numeric_mean(df: pd.DataFrame, column: str) -> float | None:
    if column not in df.columns:
        return None
    numeric = pd.to_numeric(df[column], errors="coerce").dropna()
    if numeric.empty:
        return None
    return float(numeric.mean())


def _optional_null_rate(df: pd.DataFrame, column: str) -> float | None:
    if column not in df.columns:
        return None
    return float(df[column].isna().mean())


def economy_readiness_diagnostics(df: pd.DataFrame, feature_columns: Sequence[str]) -> dict[str, Any]:
    """Report economy coverage while keeping the v1_no_economy model gated off."""

    present_value_columns = [column for column in ECONOMY_VALUE_COLUMNS if column in df.columns]
    present_readiness_columns = [column for column in ECONOMY_READINESS_COLUMNS if column in df.columns]
    selected_economy_columns = sorted(
        set(feature_columns) & (set(ECONOMY_VALUE_COLUMNS) | set(ECONOMY_READINESS_COLUMNS))
    )
    row_count = int(len(df))
    complete_rows = _optional_numeric_sum(df, "first_half_money_equipment_complete")
    apr_may_mask = (
        pd.to_datetime(df["match_datetime"], errors="coerce", utc=True) >= pd.Timestamp("2026-04-01", tz="UTC")
        if "match_datetime" in df.columns
        else pd.Series(False, index=df.index)
    )
    apr_may_rows = int(apr_may_mask.sum())
    apr_may_complete_rows: int | None = None
    if "first_half_money_equipment_complete" in df.columns:
        apr_may_complete_rows = int(
            pd.to_numeric(df.loc[apr_may_mask, "first_half_money_equipment_complete"], errors="coerce")
            .fillna(0)
            .sum()
        )

    return {
        "enabled_for_v1_no_economy": False,
        "gate_status": (
            "disabled_until_economy_complete_apr_may_plus_windows_beat_v1_no_economy"
        ),
        "evaluation_rule": (
            "Evaluate v2_economy only on economy-complete windows with match_datetime >= "
            "2026-04-01 and compare against the accepted v1_no_economy baseline on the same rows."
        ),
        "present_value_columns": present_value_columns,
        "present_readiness_columns": present_readiness_columns,
        "selected_economy_columns": selected_economy_columns,
        "source_round_coverage": {
            "source_round_count": _optional_numeric_sum(df, "first_half_economy_source_rounds"),
            "start_money_observed_round_count": _optional_numeric_sum(
                df, "first_half_start_money_observed_rounds"
            ),
            "start_money_null_round_count": _optional_numeric_sum(df, "first_half_start_money_null_rounds"),
            "start_equipment_value_observed_round_count": _optional_numeric_sum(
                df, "first_half_start_equipment_value_observed_rounds"
            ),
            "start_equipment_value_null_round_count": _optional_numeric_sum(
                df, "first_half_start_equipment_value_null_rounds"
            ),
        },
        "final_dataset_coverage": {
            "row_count": row_count,
            "first_half_avg_start_money_null_rate": _optional_null_rate(df, "first_half_avg_start_money"),
            "first_half_avg_start_equipment_value_null_rate": _optional_null_rate(
                df, "first_half_avg_start_equipment_value"
            ),
            "first_half_start_money_available_rate_mean": _optional_numeric_mean(
                df, "first_half_start_money_available_rate"
            ),
            "first_half_start_equipment_value_available_rate_mean": _optional_numeric_mean(
                df, "first_half_start_equipment_value_available_rate"
            ),
            "money_equipment_complete_row_count": complete_rows,
            "money_equipment_complete_row_rate": None
            if complete_rows is None or row_count == 0
            else float(complete_rows) / float(row_count),
            "apr_may_plus_row_count": apr_may_rows,
            "apr_may_plus_money_equipment_complete_row_count": apr_may_complete_rows,
            "apr_may_plus_money_equipment_complete_row_rate": None
            if apr_may_complete_rows is None or apr_may_rows == 0
            else float(apr_may_complete_rows) / float(apr_may_rows),
        },
    }


def build_xgboost_params(
    *,
    objective: str,
    device: str,
    gpu_id: int,
    random_state: int,
    n_estimators: int,
    learning_rate: float = 0.05,
    max_depth: int = 6,
    subsample: float = 0.9,
    colsample_bytree: float = 0.9,
) -> dict[str, Any]:
    """
    Build XGBoost hyperparameters for training.

    NOTE: The default values for learning_rate, max_depth, subsample, and colsample_bytree
    MUST remain in sync with the corresponding xgb_* fields in TrainingConfig. These
    defaults are intentionally duplicated to allow this function to be called standalone.
    """
    params: dict[str, Any] = {
        "objective": objective,
        "tree_method": "hist",
        "n_estimators": int(n_estimators),
        "learning_rate": learning_rate,
        "max_depth": max_depth,
        "subsample": subsample,
        "colsample_bytree": colsample_bytree,
        "random_state": int(random_state),
        "eval_metric": "mae",
        "n_jobs": 0,
    }
    if device == "cuda":
        params["device"] = f"cuda:{int(gpu_id)}"
    else:
        params["device"] = "cpu"
    return params


def build_catboost_params(
    *,
    loss_function: str,
    device: str,
    gpu_id: int,
    random_state: int,
    iterations: int,
    learning_rate: float = 0.05,
    depth: int = 6,
) -> dict[str, Any]:
    """
    Build CatBoost hyperparameters for training.

    NOTE: The default values for learning_rate and depth MUST remain in sync with the
    corresponding catboost_* fields in TrainingConfig. These defaults are intentionally
    duplicated to allow this function to be called standalone.
    """
    params: dict[str, Any] = {
        "loss_function": loss_function,
        "iterations": int(iterations),
        "learning_rate": learning_rate,
        "depth": depth,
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


def _build_xgboost_regressor(params: Mapping[str, Any]) -> Any:
    try:
        xgboost = importlib.import_module("xgboost")
    except ImportError as exc:
        raise GPUTrainingUnavailableError(
            "xgboost is required for player_second_half_kills_v1 XGBoost challengers. "
            "Install map_prediction_model/requirements.txt."
        ) from exc
    return xgboost.XGBRegressor(**dict(params))


def _build_catboost_regressor(params: Mapping[str, Any]) -> Any:
    try:
        catboost = importlib.import_module("catboost")
    except ImportError as exc:
        raise ModuleNotFoundError(
            "catboost is not installed; CatBoost GPU challenger will be skipped."
        ) from exc
    return catboost.CatBoostRegressor(**dict(params))


def _make_pipeline(estimator: Any, categorical_columns: Sequence[str], numeric_columns: Sequence[str]) -> Pipeline:
    return Pipeline(
        steps=[
            ("preprocessor", build_preprocessor(categorical_columns, numeric_columns)),
            ("regressor", estimator),
        ]
    )


def _prepare_catboost_native_frame(
    frame: pd.DataFrame,
    categorical_columns: Sequence[str],
) -> pd.DataFrame:
    out = frame.copy()
    for column in categorical_columns:
        if column in out.columns:
            out[column] = out[column].astype("string").fillna(CATBOOST_MISSING_CATEGORY_SENTINEL)
    return out


class CatBoostNativeCategoricalEstimator(BaseEstimator, RegressorMixin):
    """Small sklearn-compatible adapter around CatBoost native categorical fit/predict."""

    def __init__(self, estimator: Any, categorical_columns: Sequence[str] = ()) -> None:
        self.estimator = estimator
        self.categorical_columns = tuple(categorical_columns)

    def fit(self, X: pd.DataFrame, y: pd.Series) -> "CatBoostNativeCategoricalEstimator":
        self.estimator_ = self.estimator
        self.estimator_.fit(
            _prepare_catboost_native_frame(X, self.categorical_columns),
            y,
            cat_features=list(self.categorical_columns),
        )
        return self

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        estimator = getattr(self, "estimator_", self.estimator)
        return estimator.predict(_prepare_catboost_native_frame(X, self.categorical_columns))

    @property
    def feature_importances_(self) -> Any:
        estimator = getattr(self, "estimator_", self.estimator)
        return getattr(estimator, "feature_importances_")

    @property
    def coef_(self) -> Any:
        estimator = getattr(self, "estimator_", self.estimator)
        return getattr(estimator, "coef_")


def _score_predictions(y_true: pd.Series, predictions: Sequence[float]) -> dict[str, float]:
    clipped = clip_non_negative(predictions)
    actual = y_true.to_numpy(dtype=float)
    return {
        "holdout_mae": float(mean_absolute_error(actual, clipped)),
        "holdout_rmse": float(math.sqrt(mean_squared_error(actual, clipped))),
        "prediction_min": float(np.min(clipped)),
        "prediction_max": float(np.max(clipped)),
        "prediction_mean": float(np.mean(clipped)),
    }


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


def regression_slice_metrics(
    holdout_df: pd.DataFrame,
    predictions: Sequence[float],
    *,
    min_samples_per_slice: int,
) -> dict[str, Any]:
    required = {"map_name", "second_half_side", "halftime_score_diff_ct", "contact_history_depth_bucket", LABEL_COLUMN}
    missing = required - set(holdout_df.columns)
    if missing:
        raise ValueError(f"Missing required columns for player kills slice metrics: {sorted(missing)}")

    work = holdout_df.copy()
    work["prediction"] = clip_non_negative(predictions)
    work["score_diff_bucket"] = work["halftime_score_diff_ct"].map(_score_diff_bucket)
    dimensions = {
        "map": "map_name",
        "second_half_side": "second_half_side",
        "score_diff_bucket": "score_diff_bucket",
        "history_depth_bucket": "contact_history_depth_bucket",
    }
    if "prior_history_depth_bucket" in work.columns:
        dimensions["prior_history_depth_bucket"] = "prior_history_depth_bucket"
    out: dict[str, Any] = {}
    for dimension_name, column_name in dimensions.items():
        buckets: dict[str, Any] = {}
        for bucket, bucket_df in work.groupby(column_name, dropna=False):
            if len(bucket_df) < int(min_samples_per_slice):
                continue
            metrics = _score_predictions(bucket_df[LABEL_COLUMN], bucket_df["prediction"])
            buckets[str(bucket)] = {
                "row_count": int(len(bucket_df)),
                "mae": metrics["holdout_mae"],
                "rmse": metrics["holdout_rmse"],
                "actual_mean": float(bucket_df[LABEL_COLUMN].astype(float).mean()),
                "prediction_mean": float(bucket_df["prediction"].astype(float).mean()),
            }
        out[dimension_name] = {
            "slice_count": int(len(buckets)),
            "min_samples_per_slice": int(min_samples_per_slice),
            "metrics": buckets,
        }
    return out


def _tail_metric_payload(frame: pd.DataFrame, predictions: Sequence[float]) -> dict[str, Any]:
    if frame.empty:
        return {
            "row_count": 0,
            "mae": None,
            "rmse": None,
            "actual_mean": None,
            "prediction_mean": None,
        }
    metrics = _score_predictions(frame[LABEL_COLUMN], predictions)
    return {
        "row_count": int(len(frame)),
        "mae": metrics["holdout_mae"],
        "rmse": metrics["holdout_rmse"],
        "actual_mean": float(frame[LABEL_COLUMN].astype(float).mean()),
        "prediction_mean": float(np.asarray(predictions, dtype=float).mean()),
    }


def tail_metrics(holdout_df: pd.DataFrame, predictions: Sequence[float]) -> dict[str, Any]:
    required = {LABEL_COLUMN, MAP_FUTURE_ROUND_COUNT_COLUMN}
    missing = required - set(holdout_df.columns)
    if missing:
        raise ValueError(f"Missing required columns for player kills tail metrics: {sorted(missing)}")

    work = holdout_df.copy()
    work["prediction"] = clip_non_negative(predictions)
    tails: dict[str, Any] = {}
    for threshold in (10, 13, 16):
        mask = pd.to_numeric(work[LABEL_COLUMN], errors="coerce") >= threshold
        frame = work.loc[mask]
        tails[f"actual_kills_gte_{threshold}"] = _tail_metric_payload(frame, frame["prediction"])

    long_map_mask = pd.to_numeric(work[MAP_FUTURE_ROUND_COUNT_COLUMN], errors="coerce") > 12
    long_map_frame = work.loc[long_map_mask]
    tails["future_round_count_gt_12"] = _tail_metric_payload(long_map_frame, long_map_frame["prediction"])
    tails["map_future_round_count_gt_12"] = tails["future_round_count_gt_12"]
    return tails


def _identity_player_values(frame: pd.DataFrame) -> pd.Series:
    if IDENTITY_SOURCE_COLUMN not in frame.columns:
        return pd.Series(pd.array([IDENTITY_MISSING_PLAYER_SENTINEL] * len(frame), dtype="string"), index=frame.index)
    return frame[IDENTITY_SOURCE_COLUMN].astype("string").fillna(IDENTITY_MISSING_PLAYER_SENTINEL)


def _identity_dtype(frame: pd.DataFrame, column: str) -> str | None:
    if column not in frame.columns:
        return None
    return str(frame[column].dtype)


def _identity_evaluation_metric_payload(
    frame: pd.DataFrame,
    predictions: Sequence[float],
) -> dict[str, Any]:
    if frame.empty:
        return {
            "row_count": 0,
            "player_count": 0,
            "mae": None,
            "rmse": None,
            "actual_mean": None,
            "prediction_mean": None,
        }
    metrics = _score_predictions(frame[LABEL_COLUMN], predictions)
    return {
        "row_count": int(len(frame)),
        "player_count": int(_identity_player_values(frame).nunique(dropna=False)),
        "mae": metrics["holdout_mae"],
        "rmse": metrics["holdout_rmse"],
        "actual_mean": float(frame[LABEL_COLUMN].astype(float).mean()),
        "prediction_mean": metrics["prediction_mean"],
    }


def _identity_history_bucket(train_row_count: int) -> str:
    count = int(train_row_count)
    if count <= 0:
        return "train_rows_0"
    if count == 1:
        return "train_rows_1"
    if count <= 4:
        return "train_rows_2_to_4"
    if count <= 9:
        return "train_rows_5_to_9"
    return "train_rows_10_plus"


def _identity_model_diagnostics(
    result: ModelResult | None,
    *,
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    min_samples_per_slice: int,
    unavailable_reason: str,
) -> dict[str, Any]:
    if result is None:
        return {
            "status": "unavailable",
            "reason": unavailable_reason,
        }

    work = holdout_df.reset_index(drop=True).copy()
    prediction_series = pd.Series(clip_non_negative(result.predictions), index=work.index)
    train_counts = _identity_player_values(train_df).value_counts(dropna=False)
    work["_identity_player"] = _identity_player_values(work).to_numpy()
    work["_player_train_row_count"] = work["_identity_player"].map(train_counts).fillna(0).astype(int)
    work["_seen_in_train"] = work["_player_train_row_count"] > 0
    work["_history_bucket"] = work["_player_train_row_count"].map(_identity_history_bucket)

    seen_mask = work["_seen_in_train"]
    seen_unseen = {
        "seen": _identity_evaluation_metric_payload(work.loc[seen_mask], prediction_series.loc[seen_mask]),
        "unseen": _identity_evaluation_metric_payload(work.loc[~seen_mask], prediction_series.loc[~seen_mask]),
    }

    bucket_order = (
        "train_rows_0",
        "train_rows_1",
        "train_rows_2_to_4",
        "train_rows_5_to_9",
        "train_rows_10_plus",
    )
    train_row_count_slices: dict[str, Any] = {}
    for bucket in bucket_order:
        bucket_mask = work["_history_bucket"] == bucket
        bucket_frame = work.loc[bucket_mask]
        if len(bucket_frame) < int(min_samples_per_slice):
            continue
        train_row_count_slices[bucket] = _identity_evaluation_metric_payload(
            bucket_frame,
            prediction_series.loc[bucket_mask],
        )
        train_row_count_slices[bucket]["train_row_count_min"] = int(
            bucket_frame["_player_train_row_count"].min()
        )
        train_row_count_slices[bucket]["train_row_count_max"] = int(
            bucket_frame["_player_train_row_count"].max()
        )

    top_players: list[dict[str, Any]] = []
    for player_id, player_frame in work.groupby("_identity_player", dropna=False, sort=True):
        if len(player_frame) < IDENTITY_TOP_PLAYER_MIN_HOLDOUT_ROWS:
            continue
        player_payload = _identity_evaluation_metric_payload(
            player_frame,
            prediction_series.loc[player_frame.index],
        )
        player_payload.update(
            {
                "player_steam_id": str(player_id),
                "seen_in_train": bool(player_frame["_seen_in_train"].iloc[0]),
                "train_row_count": int(player_frame["_player_train_row_count"].iloc[0]),
            }
        )
        top_players.append(player_payload)
    top_players.sort(key=lambda row: (-int(row["row_count"]), str(row["player_steam_id"])))

    return {
        "status": "available",
        "model": result.name,
        "model_family": result.family,
        "feature_spec": _feature_spec_payload(result.feature_spec),
        "seen_unseen_holdout_metrics": seen_unseen,
        "player_train_row_count_slices": {
            "min_samples_per_slice": int(min_samples_per_slice),
            "metrics": train_row_count_slices,
        },
        "top_player_diagnostics": {
            "min_holdout_rows": int(IDENTITY_TOP_PLAYER_MIN_HOLDOUT_ROWS),
            "limit": int(IDENTITY_TOP_PLAYER_LIMIT),
            "players": top_players[:IDENTITY_TOP_PLAYER_LIMIT],
        },
        "tail_metrics": tail_metrics(holdout_df, result.predictions),
    }


def _identity_baseline_result(results: Mapping[str, ModelResult]) -> ModelResult | None:
    common_feature_results = [
        result
        for result in results.values()
        if result.feature_spec.identity_mode != IDENTITY_MODE_CATBOOST_STEAM_ID
    ]
    non_dummy_common_results = [
        result
        for result in common_feature_results
        if result.name != BASELINE_MODEL and result.family != "dummy"
    ]
    candidates = non_dummy_common_results or common_feature_results
    if not candidates:
        return None
    return min(candidates, key=lambda result: result.metrics["holdout_mae"])


def identity_diagnostics(
    *,
    full_df: pd.DataFrame,
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    identity_mode: str,
    feature_specs: Mapping[str, FeatureSpec],
    results: Mapping[str, ModelResult],
    min_samples_per_slice: int,
) -> dict[str, Any]:
    source_available = IDENTITY_SOURCE_COLUMN in full_df.columns
    train_players = set(_identity_player_values(train_df))
    holdout_players = set(_identity_player_values(holdout_df))
    seen_holdout_players = train_players & holdout_players
    unseen_holdout_players = holdout_players - train_players
    holdout_player_values = _identity_player_values(holdout_df)
    seen_row_mask = holdout_player_values.isin(train_players)
    identity_specs = [
        spec
        for spec in feature_specs.values()
        if spec.identity_mode == IDENTITY_MODE_CATBOOST_STEAM_ID
        and IDENTITY_FEATURE_COLUMN in spec.categorical_columns
    ]
    categorical_handling_kind = identity_specs[0].preprocessing_kind if identity_specs else None
    identity_results = [
        result
        for result in results.values()
        if result.feature_spec.identity_mode == IDENTITY_MODE_CATBOOST_STEAM_ID
    ]
    best_identity_result = (
        min(identity_results, key=lambda result: result.metrics["holdout_mae"])
        if identity_results
        else None
    )
    baseline_result = _identity_baseline_result(results)

    return {
        "status": "available" if source_available else "unavailable",
        "identity_feature": {
            "identity_mode": identity_mode,
            "source_column": IDENTITY_SOURCE_COLUMN,
            "derived_feature_column": IDENTITY_FEATURE_COLUMN
            if identity_mode == IDENTITY_MODE_CATBOOST_STEAM_ID
            else None,
            "source_dtype": _identity_dtype(full_df, IDENTITY_SOURCE_COLUMN),
            "derived_dtype": _identity_dtype(full_df, IDENTITY_FEATURE_COLUMN),
            "categorical_handling_kind": categorical_handling_kind,
        },
        "steam_id_cardinality": {
            "overall": int(_identity_player_values(full_df).nunique(dropna=False)),
            "train": int(_identity_player_values(train_df).nunique(dropna=False)),
            "holdout": int(_identity_player_values(holdout_df).nunique(dropna=False)),
        },
        "overlap": {
            "train_players": int(len(train_players)),
            "holdout_players": int(len(holdout_players)),
            "seen_holdout_players": int(len(seen_holdout_players)),
            "unseen_holdout_players": int(len(unseen_holdout_players)),
            "seen_rows": int(seen_row_mask.sum()),
            "unseen_rows": int((~seen_row_mask).sum()),
        },
        "models": {
            "baseline": _identity_model_diagnostics(
                baseline_result,
                train_df=train_df,
                holdout_df=holdout_df,
                min_samples_per_slice=min_samples_per_slice,
                unavailable_reason="No non-identity/common-feature model result was available.",
            ),
            "best_identity_candidate": _identity_model_diagnostics(
                best_identity_result,
                train_df=train_df,
                holdout_df=holdout_df,
                min_samples_per_slice=min_samples_per_slice,
                unavailable_reason="No trained model used the Steam ID identity feature.",
            ),
        },
    }


def holdout_prediction_export_frame(
    *,
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    results: Mapping[str, ModelResult],
    best_model_name: str,
) -> pd.DataFrame:
    work = holdout_df.reset_index(drop=True).copy()
    payload = pd.DataFrame({"holdout_row_index": np.arange(len(work), dtype=int)})
    for column in (
        "match_id",
        "match_key",
        "map_partition",
        IDENTITY_SOURCE_COLUMN,
        IDENTITY_FEATURE_COLUMN,
    ):
        if column in work.columns:
            payload[column] = work[column].to_numpy()
    train_counts = _identity_player_values(train_df).value_counts(dropna=False)
    holdout_players = _identity_player_values(work)
    player_train_row_count = holdout_players.map(train_counts).fillna(0).astype(int)
    payload["player_train_row_count"] = player_train_row_count.to_numpy(dtype=int)
    payload["identity_player_seen_in_train"] = (player_train_row_count > 0).to_numpy(dtype=bool)
    payload["identity_holdout_bucket"] = np.where(
        payload["identity_player_seen_in_train"].to_numpy(dtype=bool),
        "seen",
        "unseen",
    )
    if LABEL_COLUMN in work.columns:
        payload[f"actual_{LABEL_COLUMN}"] = work[LABEL_COLUMN].to_numpy()
    payload["best_model"] = best_model_name
    payload["prediction"] = clip_non_negative(results[best_model_name].predictions)
    for model_name in sorted(results):
        payload[f"prediction_{model_name}"] = clip_non_negative(results[model_name].predictions)
    return payload


def _slice_metric_payload_for_mask(
    frame: pd.DataFrame,
    predictions: Sequence[float],
    mask: pd.Series,
) -> dict[str, Any]:
    prediction_series = pd.Series(clip_non_negative(predictions), index=frame.index)
    selected = frame.loc[mask]
    return _tail_metric_payload(selected, prediction_series.loc[selected.index])


def long_map_slice_comparison(
    holdout_df: pd.DataFrame,
    baseline_predictions: Sequence[float],
    candidate_predictions: Sequence[float],
    exposure_predictions: pd.DataFrame,
) -> dict[str, Any]:
    work = holdout_df.reset_index(drop=True).copy()
    baseline = pd.Series(clip_non_negative(baseline_predictions), index=work.index)
    candidate = pd.Series(clip_non_negative(candidate_predictions), index=work.index)
    exposure = exposure_predictions.reset_index(drop=True)
    actual_long_mask = pd.to_numeric(work[MAP_FUTURE_ROUND_COUNT_COLUMN], errors="coerce") > 12

    slices: dict[str, Any] = {
        "actual_future_round_count_gt_12": {
            "baseline": _slice_metric_payload_for_mask(work, baseline, actual_long_mask),
            "exposure_aware_candidate": _slice_metric_payload_for_mask(work, candidate, actual_long_mask),
        },
        "actual_map_future_round_count_gt_12": {
            "baseline": _slice_metric_payload_for_mask(work, baseline, actual_long_mask),
            "exposure_aware_candidate": _slice_metric_payload_for_mask(work, candidate, actual_long_mask),
        },
    }
    if "long_map_probability" in exposure.columns:
        predicted_long_mask = pd.to_numeric(exposure["long_map_probability"], errors="coerce").fillna(0.0) >= 0.5
        slices["predicted_long_map_probability_gte_0_5"] = {
            "baseline": _slice_metric_payload_for_mask(work, baseline, predicted_long_mask),
            "exposure_aware_candidate": _slice_metric_payload_for_mask(work, candidate, predicted_long_mask),
        }
    return slices


def _fit_rate_estimator(
    estimator_template: Any,
    train_df: pd.DataFrame,
    feature_columns: Sequence[str],
) -> Any:
    rate_train = add_kill_rate_target(train_df)
    estimator = clone(estimator_template)
    estimator.fit(rate_train[list(feature_columns)], rate_train[RATE_LABEL_COLUMN])
    return estimator


def _predict_rate_and_total(
    estimator: Any,
    frame: pd.DataFrame,
    feature_columns: Sequence[str],
    artifact: LoadedExposureArtifact,
) -> tuple[np.ndarray, pd.DataFrame, np.ndarray]:
    rate_predictions = clip_non_negative(estimator.predict(frame[list(feature_columns)]))
    exposure_predictions = predict_exposure_for_player_frame(frame, artifact)
    total_predictions = build_exposure_aware_total_predictions(rate_predictions, exposure_predictions)
    return rate_predictions, exposure_predictions, total_predictions


def exposure_aware_rolling_backtest_summary(
    df: pd.DataFrame,
    result: ModelResult,
    feature_columns: Sequence[str],
    artifact: LoadedExposureArtifact,
    *,
    max_windows: int = 3,
) -> dict[str, Any]:
    ordered = df.copy()
    ordered[TIME_COLUMN] = pd.to_datetime(ordered[TIME_COLUMN], errors="coerce", utc=False)
    if ordered[TIME_COLUMN].isna().any():
        return {
            "model": result.name,
            "supported": False,
            "reason": "match_datetime contains null or unparseable values",
            "window_count": 0,
            "windows": [],
        }

    match_meta = (
        ordered[[MATCH_GROUP_COLUMN, TIME_COLUMN]]
        .drop_duplicates(subset=[MATCH_GROUP_COLUMN])
        .sort_values([TIME_COLUMN, MATCH_GROUP_COLUMN])
        .reset_index(drop=True)
    )
    unique_timestamps = match_meta[TIME_COLUMN].drop_duplicates().sort_values().reset_index(drop=True)
    if len(unique_timestamps) < 3:
        return {
            "model": result.name,
            "supported": False,
            "reason": (
                "at least three unique chronological match_datetime values are required "
                "for multiple rolling windows after grouping equal timestamps"
            ),
            "window_count": 0,
            "windows": [],
        }

    window_count = min(int(max_windows), len(unique_timestamps) - 1)
    boundaries = np.linspace(0, len(unique_timestamps), window_count + 2).round().astype(int).tolist()
    windows: list[dict[str, Any]] = []
    for window_idx in range(window_count):
        train_end = boundaries[window_idx + 1]
        test_start = boundaries[window_idx + 1]
        test_end = boundaries[window_idx + 2]
        if train_end < 1 or test_end <= test_start:
            continue
        train_timestamps = set(unique_timestamps.iloc[:train_end])
        test_timestamps = set(unique_timestamps.iloc[test_start:test_end])
        train_keys = set(
            match_meta.loc[match_meta[TIME_COLUMN].isin(train_timestamps), MATCH_GROUP_COLUMN].astype(str)
        )
        test_keys = set(
            match_meta.loc[match_meta[TIME_COLUMN].isin(test_timestamps), MATCH_GROUP_COLUMN].astype(str)
        )
        train_df = ordered.loc[ordered[MATCH_GROUP_COLUMN].astype(str).isin(train_keys)].copy()
        test_df = ordered.loc[ordered[MATCH_GROUP_COLUMN].astype(str).isin(test_keys)].copy()
        if train_df.empty or test_df.empty:
            continue
        train_end_timestamp = pd.Timestamp(train_df[TIME_COLUMN].max())
        test_start_timestamp = pd.Timestamp(test_df[TIME_COLUMN].min())
        if train_end_timestamp >= test_start_timestamp:
            return {
                "model": result.name,
                "supported": False,
                "reason": (
                    "rolling backtest window construction produced a non-strict chronological split: "
                    f"train_end={train_end_timestamp.isoformat()}, "
                    f"test_start={test_start_timestamp.isoformat()}"
                ),
                "window_count": int(len(windows)),
                "windows": windows,
            }
        try:
            estimator = _fit_rate_estimator(result.estimator, train_df, feature_columns)
            rate_predictions, exposure_predictions, total_predictions = _predict_rate_and_total(
                estimator,
                test_df,
                feature_columns,
                artifact,
            )
            metrics = _score_predictions(test_df[LABEL_COLUMN], total_predictions)
        except Exception as exc:
            return {
                "model": result.name,
                "supported": False,
                "reason": f"exposure-aware rolling backtest failed: {type(exc).__name__}: {exc}",
                "window_count": int(len(windows)),
                "windows": windows,
            }
        windows.append(
            {
                "window_index": int(window_idx + 1),
                "split_type": "rolling_chronological_backtest",
                "prediction_formula": f"{RATE_LABEL_COLUMN} * exposure.expected_remaining_rounds",
                "random_split_used": False,
                "grouped_by": MATCH_GROUP_COLUMN,
                "train_test_match_overlap_count": int(len(train_keys.intersection(test_keys))),
                "train_row_count": int(len(train_df)),
                "test_row_count": int(len(test_df)),
                "train_match_count": int(len(train_keys)),
                "test_match_count": int(len(test_keys)),
                "train_start": pd.Timestamp(train_df[TIME_COLUMN].min()).isoformat(),
                "train_end": train_end_timestamp.isoformat(),
                "test_start": test_start_timestamp.isoformat(),
                "test_end": pd.Timestamp(test_df[TIME_COLUMN].max()).isoformat(),
                "mae": metrics["holdout_mae"],
                "rmse": metrics["holdout_rmse"],
                "actual_mean": float(test_df[LABEL_COLUMN].astype(float).mean()),
                "prediction_mean": metrics["prediction_mean"],
                "rate_prediction_mean": float(np.mean(rate_predictions)),
                "expected_remaining_rounds_mean": float(exposure_predictions["expected_remaining_rounds"].mean()),
                "tail_metrics": tail_metrics(test_df, total_predictions),
            }
        )

    return {
        "model": result.name,
        "supported": bool(len(windows) >= 2),
        "reason": None if len(windows) >= 2 else "fewer than two rolling windows could be evaluated",
        "window_count": int(len(windows)),
        "windows": windows,
    }


def train_exposure_aware_kill_rate_candidate(
    split: ChronologicalSplit,
    *,
    baseline_result: ModelResult,
    feature_columns: Sequence[str],
    exposure_artifact_path: Path,
) -> ExposureAwareCandidateResult:
    artifact = load_player_second_half_exposure_artifact(exposure_artifact_path)
    estimator = _fit_rate_estimator(baseline_result.estimator, split.train_df, feature_columns)
    rate_predictions, exposure_predictions, total_predictions = _predict_rate_and_total(
        estimator,
        split.holdout_df,
        feature_columns,
        artifact,
    )
    metrics = _score_predictions(split.holdout_df[LABEL_COLUMN], total_predictions)
    baseline_metrics = _score_predictions(split.holdout_df[LABEL_COLUMN], baseline_result.predictions)
    comparison = {
        "status": "evaluated",
        "baseline_model": baseline_result.name,
        "baseline_target": LABEL_COLUMN,
        "candidate_model": baseline_result.name,
        "candidate_rate_target": RATE_LABEL_COLUMN,
        "prediction_formula": f"{RATE_LABEL_COLUMN} * exposure.expected_remaining_rounds",
        "inference_uses_actual_future_round_count": False,
        "target_construction_uses_actual_future_round_count": True,
        "target_construction_future_round_denominator": MAP_FUTURE_ROUND_COUNT_COLUMN,
        "target_construction_future_round_semantics": "map-level remaining rounds after prediction_cutoff_round",
        "player_presence_future_round_column": PLAYER_FUTURE_ROUND_COUNT_COLUMN,
        "same_holdout_rows": True,
        "holdout_row_count": int(len(split.holdout_df)),
        "baseline_total_metrics": baseline_metrics,
        "exposure_aware_total_metrics": metrics,
        "metric_deltas_candidate_minus_baseline": {
            "mae": float(metrics["holdout_mae"] - baseline_metrics["holdout_mae"]),
            "rmse": float(metrics["holdout_rmse"] - baseline_metrics["holdout_rmse"]),
        },
        "tail_metrics": {
            "baseline": tail_metrics(split.holdout_df, baseline_result.predictions),
            "exposure_aware_candidate": tail_metrics(split.holdout_df, total_predictions),
        },
        "long_map_slices": long_map_slice_comparison(
            split.holdout_df,
            baseline_result.predictions,
            total_predictions,
            exposure_predictions,
        ),
        "prediction_summary": {
            "rate_prediction_min": float(np.min(rate_predictions)),
            "rate_prediction_max": float(np.max(rate_predictions)),
            "rate_prediction_mean": float(np.mean(rate_predictions)),
            "expected_remaining_rounds_min": float(exposure_predictions["expected_remaining_rounds"].min()),
            "expected_remaining_rounds_max": float(exposure_predictions["expected_remaining_rounds"].max()),
            "expected_remaining_rounds_mean": float(exposure_predictions["expected_remaining_rounds"].mean()),
            "total_prediction_min": metrics["prediction_min"],
            "total_prediction_max": metrics["prediction_max"],
            "total_prediction_mean": metrics["prediction_mean"],
        },
        "exposure_artifact": _exposure_artifact_reference(exposure_artifact_path, artifact),
    }
    comparison["rolling_backtest"] = exposure_aware_rolling_backtest_summary(
        pd.concat([split.train_df, split.holdout_df], ignore_index=True),
        baseline_result,
        feature_columns,
        artifact,
    )
    return ExposureAwareCandidateResult(
        model_name=baseline_result.name,
        rate_target=RATE_LABEL_COLUMN,
        estimator=estimator,
        rate_predictions=rate_predictions,
        exposure_predictions=exposure_predictions,
        total_predictions=total_predictions,
        metrics=metrics,
        comparison=comparison,
        exposure_artifact=comparison["exposure_artifact"],
    )


def _original_feature_from_transformed_name(
    transformed_name: str,
    *,
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
) -> str | None:
    if transformed_name.startswith("num__"):
        candidate = transformed_name.removeprefix("num__")
        return candidate if candidate in numeric_columns else None
    if transformed_name.startswith("cat__"):
        candidate = transformed_name.removeprefix("cat__")
        for column in sorted(categorical_columns, key=len, reverse=True):
            if candidate == column or candidate.startswith(f"{column}_"):
                return column
        return None
    candidate = transformed_name.split("__", 1)[-1]
    if candidate in numeric_columns or candidate in categorical_columns:
        return candidate
    return None


def _aggregate_importances_by_feature(
    importances: Sequence[float],
    transformed_names: Sequence[str],
    *,
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
) -> dict[str, float]:
    out: dict[str, float] = {}
    for transformed_name, importance in zip(transformed_names, importances):
        feature = _original_feature_from_transformed_name(
            str(transformed_name),
            categorical_columns=categorical_columns,
            numeric_columns=numeric_columns,
        )
        if feature is None:
            continue
        out[feature] = out.get(feature, 0.0) + float(importance)
    return out


def _importance_group_payload(feature_importances: Mapping[str, float]) -> dict[str, Any]:
    groups: dict[str, float] = {}
    for feature, importance in feature_importances.items():
        group_name = _feature_group_name(feature)
        groups[group_name] = groups.get(group_name, 0.0) + float(importance)
    return {
        "groups": [
            {"group": group, "importance": importance}
            for group, importance in sorted(groups.items(), key=lambda item: abs(item[1]), reverse=True)
        ],
        "features": [
            {"feature": feature, "importance": importance, "group": _feature_group_name(feature)}
            for feature, importance in sorted(
                feature_importances.items(),
                key=lambda item: abs(item[1]),
                reverse=True,
            )
        ],
    }


def grouped_feature_importance(
    result: ModelResult,
    *,
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
) -> dict[str, Any]:
    regressor = result.estimator.named_steps.get("regressor") if isinstance(result.estimator, Pipeline) else result.estimator
    raw_importances = getattr(regressor, "feature_importances_", None)
    source = "feature_importances_"
    if raw_importances is None:
        raw_importances = getattr(regressor, "coef_", None)
        source = "coef_"
    if raw_importances is None:
        return {
            "model": result.name,
            "supported": False,
            "reason": "winning estimator does not expose feature_importances_ or coef_",
        }

    if result.feature_spec.preprocessing_kind == PREPROCESSING_KIND_CATBOOST_NATIVE:
        transformed_names = list(result.feature_spec.feature_columns)
    else:
        try:
            transformed_names = result.estimator.named_steps["preprocessor"].get_feature_names_out()
        except Exception as exc:
            return {
                "model": result.name,
                "supported": False,
                "reason": f"could not resolve transformed feature names: {type(exc).__name__}: {exc}",
            }

    values = np.asarray(raw_importances, dtype=float).ravel()
    if len(values) != len(transformed_names):
        return {
            "model": result.name,
            "supported": False,
            "reason": (
                "importance vector length did not match transformed feature count: "
                f"importance_count={len(values)}, transformed_feature_count={len(transformed_names)}"
            ),
        }
    feature_importances = _aggregate_importances_by_feature(
        values,
        transformed_names,
        categorical_columns=categorical_columns,
        numeric_columns=numeric_columns,
    )
    payload = _importance_group_payload(feature_importances)
    payload.update(
        {
            "model": result.name,
            "supported": True,
            "source": source,
            "transformed_feature_count": int(len(transformed_names)),
        }
    )
    return payload


def holdout_permutation_importance(
    result: ModelResult,
    holdout_df: pd.DataFrame,
    feature_columns: Sequence[str],
    *,
    random_state: int,
) -> dict[str, Any]:
    try:
        importance = permutation_importance(
            result.estimator,
            holdout_df[list(feature_columns)],
            holdout_df[LABEL_COLUMN],
            scoring="neg_mean_absolute_error",
            n_repeats=3,
            random_state=int(random_state),
            n_jobs=1,
        )
    except Exception as exc:
        return {
            "model": result.name,
            "supported": False,
            "reason": f"holdout permutation importance failed: {type(exc).__name__}: {exc}",
        }

    feature_payload = {
        feature: float(mean_importance)
        for feature, mean_importance in zip(feature_columns, importance.importances_mean)
    }
    payload = _importance_group_payload(feature_payload)
    std_by_feature = {
        feature: float(std_importance)
        for feature, std_importance in zip(feature_columns, importance.importances_std)
    }
    for feature_row in payload["features"]:
        feature_row["std"] = std_by_feature[feature_row["feature"]]
    payload.update(
        {
            "model": result.name,
            "supported": True,
            "scoring": "neg_mean_absolute_error",
            "n_repeats": 3,
            "holdout_row_count": int(len(holdout_df)),
        }
    )
    return payload


def rolling_chronological_backtest_summary(
    df: pd.DataFrame,
    result: ModelResult,
    feature_columns: Sequence[str],
    *,
    max_windows: int = 3,
) -> dict[str, Any]:
    ordered = df.copy()
    ordered[TIME_COLUMN] = pd.to_datetime(ordered[TIME_COLUMN], errors="coerce", utc=False)
    if ordered[TIME_COLUMN].isna().any():
        return {
            "model": result.name,
            "supported": False,
            "reason": "match_datetime contains null or unparseable values",
            "window_count": 0,
            "windows": [],
        }
    match_meta = (
        ordered[[MATCH_GROUP_COLUMN, TIME_COLUMN]]
        .drop_duplicates(subset=[MATCH_GROUP_COLUMN])
        .sort_values([TIME_COLUMN, MATCH_GROUP_COLUMN])
        .reset_index(drop=True)
    )
    unique_timestamps = match_meta[TIME_COLUMN].drop_duplicates().sort_values().reset_index(drop=True)
    if len(unique_timestamps) < 3:
        return {
            "model": result.name,
            "supported": False,
            "reason": (
                "at least three unique chronological match_datetime values are required "
                "for multiple rolling windows after grouping equal timestamps"
            ),
            "window_count": 0,
            "windows": [],
        }

    window_count = min(int(max_windows), len(unique_timestamps) - 1)
    boundaries = np.linspace(0, len(unique_timestamps), window_count + 2).round().astype(int).tolist()
    windows: list[dict[str, Any]] = []
    for window_idx in range(window_count):
        train_end = boundaries[window_idx + 1]
        test_start = boundaries[window_idx + 1]
        test_end = boundaries[window_idx + 2]
        if train_end < 1 or test_end <= test_start:
            continue
        train_timestamps = set(unique_timestamps.iloc[:train_end])
        test_timestamps = set(unique_timestamps.iloc[test_start:test_end])
        train_keys = set(
            match_meta.loc[match_meta[TIME_COLUMN].isin(train_timestamps), MATCH_GROUP_COLUMN].astype(str)
        )
        test_keys = set(
            match_meta.loc[match_meta[TIME_COLUMN].isin(test_timestamps), MATCH_GROUP_COLUMN].astype(str)
        )
        train_df = ordered.loc[ordered[MATCH_GROUP_COLUMN].astype(str).isin(train_keys)].copy()
        test_df = ordered.loc[ordered[MATCH_GROUP_COLUMN].astype(str).isin(test_keys)].copy()
        if train_df.empty or test_df.empty:
            continue
        train_end_timestamp = pd.Timestamp(train_df[TIME_COLUMN].max())
        test_start_timestamp = pd.Timestamp(test_df[TIME_COLUMN].min())
        if train_end_timestamp >= test_start_timestamp:
            return {
                "model": result.name,
                "supported": False,
                "reason": (
                    "rolling backtest window construction produced a non-strict chronological split: "
                    f"train_end={train_end_timestamp.isoformat()}, "
                    f"test_start={test_start_timestamp.isoformat()}"
                ),
                "window_count": int(len(windows)),
                "windows": windows,
            }
        try:
            estimator = clone(result.estimator)
            estimator.fit(train_df[list(feature_columns)], train_df[LABEL_COLUMN])
            predictions = clip_non_negative(estimator.predict(test_df[list(feature_columns)]))
            metrics = _score_predictions(test_df[LABEL_COLUMN], predictions)
        except Exception as exc:
            return {
                "model": result.name,
                "supported": False,
                "reason": f"rolling backtest failed: {type(exc).__name__}: {exc}",
                "window_count": int(len(windows)),
                "windows": windows,
            }
        windows.append(
            {
                "window_index": int(window_idx + 1),
                "split_type": "rolling_chronological_backtest",
                "random_split_used": False,
                "grouped_by": MATCH_GROUP_COLUMN,
                "train_test_match_overlap_count": int(len(train_keys.intersection(test_keys))),
                "train_row_count": int(len(train_df)),
                "test_row_count": int(len(test_df)),
                "train_match_count": int(len(train_keys)),
                "test_match_count": int(len(test_keys)),
                "train_start": pd.Timestamp(train_df[TIME_COLUMN].min()).isoformat(),
                "train_end": train_end_timestamp.isoformat(),
                "test_start": test_start_timestamp.isoformat(),
                "test_end": pd.Timestamp(test_df[TIME_COLUMN].max()).isoformat(),
                "mae": metrics["holdout_mae"],
                "rmse": metrics["holdout_rmse"],
                "actual_mean": float(test_df[LABEL_COLUMN].astype(float).mean()),
                "prediction_mean": metrics["prediction_mean"],
            }
        )

    return {
        "model": result.name,
        "supported": bool(len(windows) >= 2),
        "reason": None if len(windows) >= 2 else "fewer than two rolling windows could be evaluated",
        "window_count": int(len(windows)),
        "windows": windows,
    }


def _resolve_requested_device(config: TrainingConfig, selected_models: Sequence[str]) -> str:
    if config.device not in {"auto", "cuda", "cpu"}:
        raise ValueError("device must be one of: auto, cuda, cpu.")
    gpu_models = [m for m in selected_models if m in XGBOOST_OBJECTIVES or m in CATBOOST_LOSSES]
    if config.require_gpu and config.device == "cpu":
        raise GPUTrainingUnavailableError("--require-gpu cannot be used with --device cpu.")
    if config.require_gpu and not gpu_models:
        raise GPUTrainingUnavailableError("--require-gpu requires at least one GPU challenger model.")
    return "cuda" if config.device in {"auto", "cuda"} else "cpu"


def _gpu_failure_message(model_name: str, exc: BaseException) -> str:
    return (
        f"{model_name} GPU training failed for player_second_half_kills_v1. "
        f"Requested CUDA execution did not initialize successfully. Original error: {type(exc).__name__}: {exc}"
    )


def _fit_pipeline(
    *,
    pipeline: Any,
    X_train: pd.DataFrame,
    y_train: pd.Series,
    X_holdout: pd.DataFrame,
) -> np.ndarray:
    pipeline.fit(X_train, y_train)
    return clip_non_negative(pipeline.predict(X_holdout))


def _train_dummy(
    *,
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    feature_spec: FeatureSpec,
) -> ModelResult:
    feature_columns = feature_spec.feature_columns
    categorical_columns = feature_spec.categorical_columns
    numeric_columns = feature_spec.numeric_columns
    pipeline = _make_pipeline(DummyRegressor(strategy="mean"), categorical_columns, numeric_columns)
    predictions = _fit_pipeline(
        pipeline=pipeline,
        X_train=train_df[list(feature_columns)],
        y_train=train_df[LABEL_COLUMN],
        X_holdout=holdout_df[list(feature_columns)],
    )
    return ModelResult(
        name=BASELINE_MODEL,
        family="dummy",
        objective=None,
        estimator=pipeline,
        metrics=_score_predictions(holdout_df[LABEL_COLUMN], predictions),
        predictions=predictions,
        effective_params={"strategy": "mean"},
        library_versions=collect_library_versions(),
        device_mode="cpu",
        gpu_id=None,
        cpu_fallback_used=False,
        cpu_fallback_reason=None,
        gpu_runtime_evidence={},
        feature_spec=feature_spec,
    )


def _train_xgboost(
    *,
    model_name: str,
    objective: str,
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    feature_spec: FeatureSpec,
    config: TrainingConfig,
    requested_device: str,
    gpu_evidence: Mapping[str, Any],
) -> ModelResult:
    feature_columns = feature_spec.feature_columns
    categorical_columns = feature_spec.categorical_columns
    numeric_columns = feature_spec.numeric_columns
    params = build_xgboost_params(
        objective=objective,
        device=requested_device,
        gpu_id=config.gpu_id,
        random_state=config.random_state,
        n_estimators=config.xgb_n_estimators,
        learning_rate=config.xgb_learning_rate,
        max_depth=config.xgb_max_depth,
        subsample=config.xgb_subsample,
        colsample_bytree=config.xgb_colsample_bytree,
    )
    fallback_used = False
    fallback_reason: str | None = None
    device_used = requested_device
    try:
        pipeline = _make_pipeline(_build_xgboost_regressor(params), categorical_columns, numeric_columns)
        predictions = _fit_pipeline(
            pipeline=pipeline,
            X_train=train_df[list(feature_columns)],
            y_train=train_df[LABEL_COLUMN],
            X_holdout=holdout_df[list(feature_columns)],
        )
    except Exception as exc:
        if requested_device != "cuda" or config.require_gpu or not config.allow_cpu_fallback:
            raise GPUTrainingUnavailableError(_gpu_failure_message(model_name, exc)) from exc
        fallback_used = True
        fallback_reason = _gpu_failure_message(model_name, exc)
        device_used = "cpu"
        params = build_xgboost_params(
            objective=objective,
            device="cpu",
            gpu_id=config.gpu_id,
            random_state=config.random_state,
            n_estimators=config.xgb_n_estimators,
            learning_rate=config.xgb_learning_rate,
            max_depth=config.xgb_max_depth,
            subsample=config.xgb_subsample,
            colsample_bytree=config.xgb_colsample_bytree,
        )
        pipeline = _make_pipeline(_build_xgboost_regressor(params), categorical_columns, numeric_columns)
        predictions = _fit_pipeline(
            pipeline=pipeline,
            X_train=train_df[list(feature_columns)],
            y_train=train_df[LABEL_COLUMN],
            X_holdout=holdout_df[list(feature_columns)],
        )

    return ModelResult(
        name=model_name,
        family="xgboost",
        objective=objective,
        estimator=pipeline,
        metrics=_score_predictions(holdout_df[LABEL_COLUMN], predictions),
        predictions=predictions,
        effective_params=params,
        library_versions=collect_library_versions(),
        device_mode=device_used,
        gpu_id=config.gpu_id if device_used == "cuda" else None,
        cpu_fallback_used=fallback_used,
        cpu_fallback_reason=fallback_reason,
        gpu_runtime_evidence=dict(gpu_evidence) if device_used == "cuda" else {},
        feature_spec=feature_spec,
    )


def _train_catboost(
    *,
    model_name: str,
    loss_function: str,
    train_df: pd.DataFrame,
    holdout_df: pd.DataFrame,
    feature_spec: FeatureSpec,
    config: TrainingConfig,
    requested_device: str,
    gpu_evidence: Mapping[str, Any],
) -> ModelResult:
    feature_columns = feature_spec.feature_columns
    categorical_columns = feature_spec.categorical_columns
    numeric_columns = feature_spec.numeric_columns
    use_native_categoricals = feature_spec.preprocessing_kind == PREPROCESSING_KIND_CATBOOST_NATIVE
    params = build_catboost_params(
        loss_function=loss_function,
        device=requested_device,
        gpu_id=config.gpu_id,
        random_state=config.random_state,
        iterations=config.catboost_iterations,
        learning_rate=config.catboost_learning_rate,
        depth=config.catboost_depth,
    )
    fallback_used = False
    fallback_reason: str | None = None
    device_used = requested_device
    try:
        estimator = (
            CatBoostNativeCategoricalEstimator(_build_catboost_regressor(params), categorical_columns)
            if use_native_categoricals
            else _make_pipeline(_build_catboost_regressor(params), categorical_columns, numeric_columns)
        )
        predictions = _fit_pipeline(
            pipeline=estimator,
            X_train=train_df[list(feature_columns)],
            y_train=train_df[LABEL_COLUMN],
            X_holdout=holdout_df[list(feature_columns)],
        )
    except ModuleNotFoundError as exc:
        raise exc
    except Exception as exc:
        if requested_device != "cuda" or config.require_gpu or not config.allow_cpu_fallback:
            raise GPUTrainingUnavailableError(_gpu_failure_message(model_name, exc)) from exc
        fallback_used = True
        fallback_reason = _gpu_failure_message(model_name, exc)
        device_used = "cpu"
        params = build_catboost_params(
            loss_function=loss_function,
            device="cpu",
            gpu_id=config.gpu_id,
            random_state=config.random_state,
            iterations=config.catboost_iterations,
            learning_rate=config.catboost_learning_rate,
            depth=config.catboost_depth,
        )
        estimator = (
            CatBoostNativeCategoricalEstimator(_build_catboost_regressor(params), categorical_columns)
            if use_native_categoricals
            else _make_pipeline(_build_catboost_regressor(params), categorical_columns, numeric_columns)
        )
        predictions = _fit_pipeline(
            pipeline=estimator,
            X_train=train_df[list(feature_columns)],
            y_train=train_df[LABEL_COLUMN],
            X_holdout=holdout_df[list(feature_columns)],
        )

    return ModelResult(
        name=model_name,
        family="catboost",
        objective=loss_function,
        estimator=estimator,
        metrics=_score_predictions(holdout_df[LABEL_COLUMN], predictions),
        predictions=predictions,
        effective_params=params,
        library_versions=collect_library_versions(),
        device_mode=device_used,
        gpu_id=config.gpu_id if device_used == "cuda" else None,
        cpu_fallback_used=fallback_used,
        cpu_fallback_reason=fallback_reason,
        gpu_runtime_evidence=dict(gpu_evidence) if device_used == "cuda" else {},
        feature_spec=feature_spec,
    )


def _model_result_payload(result: ModelResult) -> dict[str, Any]:
    return {
        "model": result.name,
        "family": result.family,
        "objective": result.objective,
        "metrics": result.metrics,
        "effective_params": result.effective_params,
        "library_versions": result.library_versions,
        "device_mode": result.device_mode,
        "gpu_id": result.gpu_id,
        "cpu_fallback_used": result.cpu_fallback_used,
        "cpu_fallback_reason": result.cpu_fallback_reason,
        "gpu_runtime_evidence": result.gpu_runtime_evidence,
        "feature_spec": _feature_spec_payload(result.feature_spec),
    }


def _best_gpu_challenger(results: Mapping[str, ModelResult]) -> ModelResult | None:
    challengers = [
        result
        for result in results.values()
        if result.family in {"xgboost", "catboost"} and result.device_mode == "cuda" and not result.cpu_fallback_used
    ]
    if not challengers:
        return None
    return min(challengers, key=lambda result: result.metrics["holdout_mae"])


def _best_overall_model(results: Mapping[str, ModelResult]) -> ModelResult:
    return min(results.values(), key=lambda result: result.metrics["holdout_mae"])


def train_player_second_half_kills_models(
    df: pd.DataFrame,
    *,
    config: TrainingConfig,
    dataset_source: Mapping[str, Any],
) -> TrainingOutcome:
    selected_models = parse_model_list(config.models)
    requested_device = _resolve_requested_device(config, selected_models)
    data_quality = validate_training_frame_quality(df)

    training_df = derive_identity_features(df, config.identity_mode)
    split = chronological_train_holdout_split(training_df, holdout_fraction=config.holdout_fraction)
    feature_specs = build_model_feature_specs(
        train_df=split.train_df,
        model_names=selected_models,
        identity_mode=config.identity_mode,
    )
    common_spec = feature_specs[BASELINE_MODEL]
    feature_columns = list(common_spec.feature_columns)
    categorical_columns = list(common_spec.categorical_columns)
    numeric_columns = list(common_spec.numeric_columns)
    preprocessing_contract = common_spec.preprocessing_contract
    preprocessing_hash = common_spec.preprocessing_contract_hash
    gpu_evidence = _nvidia_smi_evidence(config.gpu_id) if requested_device == "cuda" else {}

    results: dict[str, ModelResult] = {}
    skipped_models: dict[str, Any] = {}
    results[BASELINE_MODEL] = _train_dummy(
        train_df=split.train_df,
        holdout_df=split.holdout_df,
        feature_spec=feature_specs[BASELINE_MODEL],
    )

    for model_name in selected_models:
        if model_name == BASELINE_MODEL:
            continue
        if model_name in XGBOOST_OBJECTIVES:
            results[model_name] = _train_xgboost(
                model_name=model_name,
                objective=XGBOOST_OBJECTIVES[model_name],
                train_df=split.train_df,
                holdout_df=split.holdout_df,
                feature_spec=feature_specs[model_name],
                config=config,
                requested_device=requested_device,
                gpu_evidence=gpu_evidence,
            )
            continue
        if model_name in CATBOOST_LOSSES:
            try:
                results[model_name] = _train_catboost(
                    model_name=model_name,
                    loss_function=CATBOOST_LOSSES[model_name],
                    train_df=split.train_df,
                    holdout_df=split.holdout_df,
                    feature_spec=feature_specs[model_name],
                    config=config,
                    requested_device=requested_device,
                    gpu_evidence=gpu_evidence,
                )
            except ModuleNotFoundError as exc:
                skipped_models[model_name] = {
                    "status": "skipped",
                    "reason": str(exc),
                    "follow_up_policy": (
                        "CatBoost GPU challengers run when catboost is installed from "
                        "map_prediction_model/requirements.txt; otherwise this blocker must be tracked before task close."
                    ),
                }

    dummy = results[BASELINE_MODEL]
    best_gpu = _best_gpu_challenger(results)
    best_overall = _best_overall_model(results)
    baseline_comparison = {
        "baseline_model": BASELINE_MODEL,
        "baseline_holdout_mae": dummy.metrics["holdout_mae"],
        "best_gpu_challenger": None if best_gpu is None else best_gpu.name,
        "best_gpu_holdout_mae": None if best_gpu is None else best_gpu.metrics["holdout_mae"],
        "best_gpu_beats_dummy": False if best_gpu is None else best_gpu.metrics["holdout_mae"] < dummy.metrics["holdout_mae"],
        "best_overall_model": best_overall.name,
        "best_overall_holdout_mae": best_overall.metrics["holdout_mae"],
    }
    readiness_passed = bool(baseline_comparison["best_gpu_beats_dummy"])
    winner = best_gpu if best_gpu is not None and readiness_passed else best_overall
    winner_feature_spec = winner.feature_spec
    winner_feature_columns = list(winner_feature_spec.feature_columns)
    winner_categorical_columns = list(winner_feature_spec.categorical_columns)
    winner_numeric_columns = list(winner_feature_spec.numeric_columns)
    slice_metrics = regression_slice_metrics(
        split.holdout_df,
        winner.predictions,
        min_samples_per_slice=config.slice_min_samples,
    )
    feature_health = feature_health_diagnostics(df, feature_columns)
    grouped_importance = grouped_feature_importance(
        winner,
        categorical_columns=winner_categorical_columns,
        numeric_columns=winner_numeric_columns,
    )
    permutation_summary = holdout_permutation_importance(
        winner,
        split.holdout_df,
        winner_feature_columns,
        random_state=config.random_state,
    )
    tail_summary = tail_metrics(split.holdout_df, winner.predictions)
    identity_summary = identity_diagnostics(
        full_df=training_df,
        train_df=split.train_df,
        holdout_df=split.holdout_df,
        identity_mode=config.identity_mode,
        feature_specs=feature_specs,
        results=results,
        min_samples_per_slice=config.slice_min_samples,
    )
    holdout_predictions = holdout_prediction_export_frame(
        train_df=split.train_df,
        holdout_df=split.holdout_df,
        results=results,
        best_model_name=winner.name,
    )
    rolling_summary = rolling_chronological_backtest_summary(
        training_df,
        winner,
        winner_feature_columns,
    )
    exposure_aware_candidate: ExposureAwareCandidateResult | None = None
    exposure_aware_report: dict[str, Any] = {
        "status": "not_configured",
        "reason": "TrainingConfig.exposure_artifact_path was not provided.",
    }
    if config.exposure_artifact_path is not None:
        exposure_aware_candidate = train_exposure_aware_kill_rate_candidate(
            split,
            baseline_result=winner,
            feature_columns=winner_feature_columns,
            exposure_artifact_path=config.exposure_artifact_path,
        )
        exposure_aware_report = exposure_aware_candidate.comparison
    economy_readiness = economy_readiness_diagnostics(df, feature_columns)

    trained_at_utc = datetime.now(timezone.utc).isoformat()
    report = {
        "target_name": TARGET_NAME,
        "dataset_contract_version": DEFAULT_DATASET_CONTRACT_VERSION,
        "trained_at_utc": trained_at_utc,
        "dataset_source": dict(dataset_source),
        "row_count": int(len(df)),
        "data_quality": data_quality,
        "split_window": split.summary,
        "feature_columns": list(feature_columns),
        "categorical_columns": list(categorical_columns),
        "numeric_columns": list(numeric_columns),
        "identity_mode": config.identity_mode,
        "identity_config": _identity_config_payload(config.identity_mode),
        "common_feature_spec": _feature_spec_payload(common_spec),
        "model_feature_specs": {
            name: _feature_spec_payload(feature_specs[name])
            for name in selected_models
        },
        "feature_health": feature_health,
        "economy_readiness": economy_readiness,
        "preprocessing_kind": common_spec.preprocessing_kind,
        "preprocessing_contract": preprocessing_contract,
        "preprocessing_contract_hash": preprocessing_hash,
        "runtime": {
            "requested_device": config.device,
            "effective_challenger_device": requested_device,
            "gpu_id": int(config.gpu_id),
            "require_gpu": bool(config.require_gpu),
            "allow_cpu_fallback": bool(config.allow_cpu_fallback),
            "cpu_fallback_used": any(result.cpu_fallback_used for result in results.values()),
            "cpu_fallback_reasons": {
                name: result.cpu_fallback_reason
                for name, result in results.items()
                if result.cpu_fallback_reason
            },
            "gpu_runtime_evidence": gpu_evidence,
        },
        "models": {name: _model_result_payload(result) for name, result in results.items()},
        "skipped_models": skipped_models,
        "baseline_comparison": baseline_comparison,
        "exposure_aware_candidate": exposure_aware_report,
        "identity_diagnostics": identity_summary,
        "slice_metrics": slice_metrics,
        "grouped_feature_importance": grouped_importance,
        "holdout_permutation_importance": permutation_summary,
        "tail_metrics": tail_summary,
        "holdout_prediction_export": {
            "row_count": int(len(holdout_predictions)),
            "key_columns": [
                column
                for column in (
                    "match_id",
                    "match_key",
                    "map_partition",
                    IDENTITY_SOURCE_COLUMN,
                    IDENTITY_FEATURE_COLUMN,
                    "player_train_row_count",
                    "identity_player_seen_in_train",
                    "identity_holdout_bucket",
                )
                if column in holdout_predictions.columns
            ],
            "prediction_columns": [
                column
                for column in holdout_predictions.columns
                if column == "prediction" or column.startswith("prediction_")
            ],
            "includes_holdout_actual": f"actual_{LABEL_COLUMN}" in holdout_predictions.columns,
            "actual_column": f"actual_{LABEL_COLUMN}" if f"actual_{LABEL_COLUMN}" in holdout_predictions.columns else None,
            "target_scope": "holdout_only_after_training",
        },
        "rolling_backtest": rolling_summary,
        "readiness": {
            "best_gpu_challenger_beats_dummy": readiness_passed,
            "promotion_ready": readiness_passed,
            "gate": "best GPU challenger holdout MAE must be lower than DummyRegressor holdout MAE",
        },
        "winning_model_rationale": (
            f"{winner.name} selected because it has the best GPU challenger MAE and beats DummyRegressor."
            if readiness_passed and best_gpu is not None
            else f"{winner.name} had the lowest observed MAE, but GPU readiness gate did not pass."
        ),
        "package_versions": collect_library_versions(),
    }
    outcome = TrainingOutcome(
        report=report,
        models=results,
        best_model_name=winner.name,
        holdout_predictions=holdout_predictions,
        artifact_paths={},
        exposure_aware_candidate=exposure_aware_candidate,
    )
    return outcome


def write_training_artifacts(outcome: TrainingOutcome, output_dir: Path) -> TrainingOutcome:
    output_dir.mkdir(parents=True, exist_ok=True)
    models_dir = output_dir / "models"
    reports_dir = output_dir / "reports"
    models_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    artifact_paths: dict[str, str] = {}
    for model_name, result in outcome.models.items():
        model_path = models_dir / f"player_second_half_kills_v1_{model_name}.joblib"
        joblib.dump(result.estimator, model_path)
        artifact_paths[f"model_{model_name}"] = str(model_path.resolve())

    if outcome.exposure_aware_candidate is not None:
        exposure_model_path = (
            models_dir
            / f"player_second_half_kills_v1_exposure_aware_rate_{outcome.exposure_aware_candidate.model_name}.joblib"
        )
        joblib.dump(outcome.exposure_aware_candidate.estimator, exposure_model_path)
        artifact_paths["exposure_aware_rate_model"] = str(exposure_model_path.resolve())

    best_path = models_dir / "player_second_half_kills_v1_best.joblib"
    joblib.dump(outcome.models[outcome.best_model_name].estimator, best_path)
    artifact_paths["best_model"] = str(best_path.resolve())

    report_path = reports_dir / "player_second_half_kills_v1_training_report.json"
    artifact_paths["training_report"] = str(report_path.resolve())

    metadata_path = models_dir / "player_second_half_kills_v1_best.metadata.json"
    report = dict(outcome.report)
    best_model_payload = report["models"][outcome.best_model_name]
    best_feature_spec = best_model_payload["feature_spec"]
    best_metadata = {
        "artifact_type": "player_second_half_kills_regressor",
        "artifact_role": "best",
        "target_name": TARGET_NAME,
        "best_model": outcome.best_model_name,
        "trained_at_utc": report["trained_at_utc"],
        "identity_mode": report["identity_mode"],
        "identity_config": report["identity_config"],
        "feature_columns": best_feature_spec["feature_columns"],
        "categorical_columns": best_feature_spec["categorical_columns"],
        "numeric_columns": best_feature_spec["numeric_columns"],
        "preprocessing_kind": best_feature_spec["preprocessing_kind"],
        "common_feature_spec": report["common_feature_spec"],
        "model_feature_specs": report["model_feature_specs"],
        "best_model_feature_spec": best_feature_spec,
        "dataset_source": report["dataset_source"],
        "split_window": report["split_window"],
        "baseline_comparison": report["baseline_comparison"],
        "exposure_aware_candidate": report["exposure_aware_candidate"],
        "identity_diagnostics": report["identity_diagnostics"],
        "holdout_prediction_export": report["holdout_prediction_export"],
        "model_params": best_model_payload["effective_params"],
        "library_versions": report["package_versions"],
        "runtime": report["runtime"],
        "cpu_fallback_status": {
            "used": report["runtime"]["cpu_fallback_used"],
            "reasons": report["runtime"]["cpu_fallback_reasons"],
        },
        "winning_model_rationale": report["winning_model_rationale"],
        "preprocessing_contract_hash": best_feature_spec["preprocessing_contract_hash"],
        "common_preprocessing_kind": report["common_feature_spec"]["preprocessing_kind"],
        "common_preprocessing_contract_hash": report["preprocessing_contract_hash"],
    }
    metadata_path.write_text(json.dumps(best_metadata, indent=2, sort_keys=True), encoding="utf-8")
    artifact_paths["best_metadata"] = str(metadata_path.resolve())

    predictions_path = reports_dir / "player_second_half_kills_v1_holdout_predictions.csv"
    outcome.holdout_predictions.to_csv(predictions_path, index=False)
    artifact_paths["holdout_predictions"] = str(predictions_path.resolve())

    if outcome.exposure_aware_candidate is not None:
        exposure_predictions_path = reports_dir / "player_second_half_kills_v1_exposure_aware_holdout_predictions.csv"
        candidate = outcome.exposure_aware_candidate
        prediction_payload = pd.DataFrame(
            {
                "rate_prediction": clip_non_negative(candidate.rate_predictions),
                "expected_remaining_rounds": candidate.exposure_predictions["expected_remaining_rounds"].to_numpy(
                    dtype=float
                ),
                "exposure_aware_total_prediction": clip_non_negative(candidate.total_predictions),
            }
        )
        for optional_column in ("overtime_probability", "long_map_probability"):
            if optional_column in candidate.exposure_predictions.columns:
                prediction_payload[optional_column] = candidate.exposure_predictions[optional_column].to_numpy(
                    dtype=float
                )
        prediction_payload.to_csv(exposure_predictions_path, index=False)
        artifact_paths["exposure_aware_holdout_predictions"] = str(exposure_predictions_path.resolve())

    final_report = dict(report)
    final_report["artifacts"] = artifact_paths
    report_path.write_text(json.dumps(final_report, indent=2, sort_keys=True), encoding="utf-8")
    return TrainingOutcome(
        report=final_report,
        models=outcome.models,
        best_model_name=outcome.best_model_name,
        holdout_predictions=outcome.holdout_predictions,
        artifact_paths=artifact_paths,
        exposure_aware_candidate=outcome.exposure_aware_candidate,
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
    input_cache: Path | None,
    duckdb_config: PlayerSecondHalfKillsDuckDBConfig | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    if input_cache is not None:
        df = load_training_frame_from_cache(input_cache)
        return df, {
            "source_type": "cache",
            "path": str(input_cache.resolve()),
        }

    resolved = duckdb_config or resolve_player_second_half_kills_duckdb_config()
    df = load_player_second_half_kills_training_frame_duckdb(resolved)
    return df, {
        "source_type": "duckdb",
        "gold_prefix": resolved.gold_prefix,
        "silver_prefix": resolved.silver_prefix,
        "limit": resolved.limit,
        "min_row_count": resolved.min_row_count,
        "order_by": resolved.order_by,
    }
