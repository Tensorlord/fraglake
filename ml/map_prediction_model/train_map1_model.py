#!/usr/bin/env python3
"""Train map prediction models from hltv_ml SQL features.

Targets:
1) occurrence: P(map appears in series), independent per map
2) decider:   P(map is leftover/decider), normalized per match to sum to 1
3) ordered_matrix: P(map is played in order slot), normalized per (match, order_slot)

Source view:
- hltv_ml.v_map_prediction_training_features

Dependencies:
    pip install pandas numpy scikit-learn sqlalchemy psycopg2-binary joblib pyyaml mlflow

Usage:
    export MAP_MODEL_TRAIN_DB_URL='postgresql+psycopg2://cs_platform_owner:***@host:5432/cs_platform'
    python train_map1_model.py \
        --output-dir ./artifacts/map_models \
        --mlflow-config ./config/mlflow.yaml \
        --targets occurrence,decider \
        --models logit,rf
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from env_bootstrap import load_project_env
from feature_contract import (
    SCORING_FUNCTION_NAME,
    ColumnSchema,
    load_returns_table_schema,
    scoring_feature_columns,
    validate_dataframe_against_schema,
)
from mlflow_utils import MlflowTracker, collect_runtime_package_versions, load_mlflow_tracking_config
from security_secrets import (
    DEFAULT_TRAINING_DB_ROLE,
    SecretAccessError,
    resolve_workload_db_access,
)
from v2_config import V2_ACTIVE_MAP_POOL, V2_TARGET_NAMES, V2_TEAM_PICK_TARGETS

load_project_env()

try:
    import joblib
    import numpy as np
    import pandas as pd
    from evaluation import (
        RollingWindowConfig,
        aggregate_backtest_metrics,
        build_rolling_backtest_folds,
        compute_calibration_metrics,
        compute_slice_metrics,
        compute_temporal_stability_diagnostics,
        split_frame_by_fold,
        write_backtest_artifacts,
    )
    from preprocessing import (
        DEFAULT_FORCED_CATEGORICAL_COLUMNS,
        _densify_matrix,
        build_preprocessing_contract,
        build_preprocessor,
        infer_preprocessing_columns,
        preprocessing_contract_hash,
    )
    from sqlalchemy import create_engine, text
    from sklearn.calibration import CalibratedClassifierCV
    from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import average_precision_score, log_loss, roc_auc_score
    from sklearn.model_selection import TimeSeriesSplit
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import FunctionTransformer
except ImportError as exc:
    raise SystemExit(
        "Missing dependencies. Install with: "
        "pip install pandas numpy scikit-learn sqlalchemy psycopg2-binary joblib pyyaml mlflow"
    ) from exc

LOGGER = logging.getLogger(__name__)

GROUP_COL = "match_key"
TIME_COL = "match_datetime"

DEFAULT_VIEW = "hltv_ml.v_map_prediction_training_features"
DEFAULT_ORDERED_VIEW = "hltv_ml.v_map_prediction_ordered_training_features"
DEFAULT_ORDERED_V2_VIEW = "hltv_ml.v_map_prediction_ordered_v2_training_features"
DEFAULT_TEAM_PICK_UNORDERED_V2_VIEW = "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features"
DEFAULT_TEAM_PICK_ORDERED_V2_VIEW = "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features"
DEFAULT_LEFTOVER_V2_VIEW = "hltv_ml.v_map_prediction_leftover_v2_training_features"
DEFAULT_MODELS = ("logit", "rf")
DEFAULT_TARGETS = ("occurrence", "decider")
DEFAULT_SCORING_SQL_PATH = str(Path(__file__).with_name("05_map_prediction_scoring_function_alias.sql"))
DEFAULT_ORDERED_V2_SCORING_SQL_PATH = str(Path(__file__).with_name("03_upcoming_match_scoring_function.sql"))
ORDERED_SCORING_FUNCTION_NAME = "hltv_ml.f_map_prediction_ordered_scoring_features"
ORDERED_V2_SCORING_FUNCTION_NAME = "hltv_ml.f_map_prediction_ordered_v2_scoring_features"
TEAM_PICK_UNORDERED_V2_SCORING_FUNCTION_NAME = "hltv_ml.f_team_pick_unordered_v2_scoring_features"
TEAM_PICK_ORDERED_V2_SCORING_FUNCTION_NAME = "hltv_ml.f_team_pick_ordered_v2_scoring_features"
LEFTOVER_V2_SCORING_FUNCTION_NAME = "hltv_ml.f_leftover_v2_scoring_features"
ORDERED_V2_TARGET = "ordered_v2"
DEFAULT_TARGET_SPECIFIC_TRAINING_VIEWS: Dict[str, str] = {
    "ordered_matrix": DEFAULT_ORDERED_VIEW,
    ORDERED_V2_TARGET: DEFAULT_ORDERED_V2_VIEW,
    "team_pick_unordered_v2": "hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features",
    "team_pick_ordered_v2": "hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features",
    "leftover_v2": "hltv_ml.v_map_prediction_leftover_v2_training_features",
}
DEFAULT_TARGET_SPECIFIC_SCORING_FUNCTIONS: Dict[str, str] = {
    "ordered_matrix": ORDERED_SCORING_FUNCTION_NAME,
    ORDERED_V2_TARGET: ORDERED_V2_SCORING_FUNCTION_NAME,
    "team_pick_unordered_v2": "hltv_ml.f_team_pick_unordered_v2_scoring_features",
    "team_pick_ordered_v2": "hltv_ml.f_team_pick_ordered_v2_scoring_features",
    "leftover_v2": "hltv_ml.f_leftover_v2_scoring_features",
}
DEFAULT_DATA_QUALITY_CONFIG = Path(__file__).resolve().parent / "config" / "data_quality_thresholds.yaml"
DEFAULT_REPORTS_DIR = Path(__file__).resolve().parent / "reports"
DEFAULT_MLFLOW_CONFIG = Path(__file__).resolve().parent / "config" / "mlflow.yaml"

NON_FEATURE_COLUMNS = {
    "is_map1_label",
    "is_map_occurrence_label",
    "is_decider_map_label",
    "actual_map1",
    "hltv_match_id",
    "match_key",
    "match_datetime",
    "match_date",
    "remaining_maps",
    "remaining_maps_before_step",
    # Raw team-identity integers: team identity is captured by historical-rate
    # features; exposing raw HLTV IDs to the model is meaningless for logit and
    # an overfit/memorisation vector for trees.  Both legacy (team_x/y) and v2
    # (team/opponent) names are excluded so the guard is robust across all
    # targets (leftover_v2 uses team_x/y; team_pick_v2 uses team/opponent).
    "team_hltv_id",
    "opponent_hltv_id",
    "team_x_hltv_id",
    "team_y_hltv_id",
    # starting_team_hltv_id is the raw HLTV id of the starting team (ordered_v2
    # conditioning). Identity integer / 471-way one-hot -> leakage; the relational
    # conditioning is starting_team_side (low cardinality), which remains a feature.
    "starting_team_hltv_id",
}

FEATURE_PROFILE_FULL = "full"
FEATURE_PROFILE_NO_MATCH_FORMAT = "no_match_format"
FEATURE_PROFILE_VETO_ONLY_CORE = "veto_only_core"
FEATURE_PROFILE_CHOICES = (
    FEATURE_PROFILE_FULL,
    FEATURE_PROFILE_NO_MATCH_FORMAT,
    FEATURE_PROFILE_VETO_ONLY_CORE,
)
SAMPLE_WEIGHTING_UNIFORM = "uniform"
SAMPLE_WEIGHTING_BALANCED_BEST_OF = "balanced_best_of"
SAMPLE_WEIGHTING_CHOICES = (
    SAMPLE_WEIGHTING_UNIFORM,
    SAMPLE_WEIGHTING_BALANCED_BEST_OF,
)
TEMPORAL_SQL_TYPES = {
    "DATE",
    "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE",
    "TIMESTAMP WITHOUT TIME ZONE",
}
TEMPORAL_RAW_NAME_PATTERN = re.compile(r"(^|_)(datetime|date|month|year|week|weekday|hour)($|_)")
TEMPORAL_APPROVED_FEATURE_PATTERNS: Tuple[Tuple[str, str], ...] = (
    (r".*_days_since_last_match$", "recency deltas"),
    (r".*_(30|60|90|180|365)d($|_).*", "rolling-window aggregates"),
    (r".*_asof$", "as-of snapshots"),
)
VETO_ONLY_CORE_STRUCTURAL_COLUMNS = {
    "best_of",
    "candidate_map",
    "order_slot",
    "slot_count",
    "veto_step_index",
    "prefix_event_count",
    "next_actor_role",
    "next_action",
    "remaining_map_count",
    "remaining_map_mask",
    "is_candidate_available",
    "starting_team_hltv_id",
    "starting_team_side",
    "team_role",
    "team_x_hltv_id",
    "team_y_hltv_id",
}
VETO_ONLY_CORE_SIGNAL_TOKENS = (
    "ban_rate",
    "pick_rate",
    "first_ban",
    "second_ban",
    "first_pick",
    "avg_ban_sequence",
    "avg_pick_sequence",
    "_ban_",
    "_pick_",
)

# Time-aware probability-calibration configuration for binary
# targets. The training frame is loaded ORDER BY match_datetime, so the calibration
# CV must respect temporal order (no future rows calibrate a past fold). We use a
# MATCH-AWARE expanding-window split (build_match_aware_calibration_splits) instead
# of a plain TimeSeriesSplit: each fold boundary is snapped to a match boundary so
# no single match (~12-14 contiguous candidate-map rows) ever straddles the
# base-train / calibration portions of a fold. Plain TimeSeriesSplit cuts at integer
# row offsets, which can fall INSIDE a match and leak a handful of intra-match rows
# into the calibrator; the match-aware split removes that residual leakage entirely.
# TimeSeriesSplit remains the fallback only when the per-row match grouping is not
# available at fit time (e.g. direct build_pipeline calls without calibration_groups).
#
# Isotonic is used because the binary unordered_v2 target has enough rows (~10k+) and
# exhibits a monotone but non-sigmoidal miscalibration (gbt was overconfident in high
# bins: pred ~0.93 vs observed ~0.77), which isotonic corrects without a shape
# assumption. ensemble=True averages the per-fold calibrated estimators.
#
# PERF COST (budget): wrapping in CalibratedClassifierCV with cv=5 refits
# the FULL preprocessing+estimator pipeline once per fold (5x) PLUS the final
# ensemble base fit, so the unordered_v2 retrain runs ~5-6x slower than the
# uncalibrated path. This is expected and only affects training time, not inference.
CALIBRATION_METHOD = "isotonic"
CALIBRATION_CV_SPLITS = 5

# PERF — skip per-fold CalibratedClassifierCV during the rolling backtest;
# calibrate only the FINAL served model (binary-target scoping preserved). The backtest
# exists to SELECT a model family via logloss, which is computed on the same UNCALIBRATED
# basis for every family (selection stays fair). Per-fold calibration mainly affects
# per-fold reliability/ECE DIAGNOSTICS (the rolling-backtest reliability plot), not the
# logloss-based selection — so dropping it removes the dominant ~5-6x calibration refit
# tax (see PERF COST note above) from ~555 backtest base fits/target without changing
# which model is chosen. The FINAL model is still calibrated, so served probabilities are
# unchanged. Reversible: set this True to restore per-fold calibration exactly as before;
# the gated code path is preserved, only the call-site flag changes.
# NOTE (diagnostic trade-off): with this False, the rolling-backtest reliability plot
# reflects UNCALIBRATED fold predictions for the binary target; the final-model
# calibration is unchanged and is what ships.  Crucially, the binary target's
# reported calibration node ECE also feeds the v2 calibration promotion gate
# (retrain_job _target_primary_metric / check_release_gates <=0.05).  Fix 1
# addresses this by re-running the WINNING family's fold loop with
# calibration forced ON after choose_best, so the gate-consumed ECE is always
# sourced from calibrated predictions — without re-introducing per-fold calibration
# for all families (the ~2/3 of calibration cost across non-winning families is
# preserved).
CALIBRATE_BACKTEST_FOLDS = False

# Gate for the per-fold TRAIN-side prediction + train metrics computed
# inside the rolling-backtest loop. Those metrics are REPORT-ONLY diagnostics: model
# SELECTION reads the TEST node exclusively (choose_best -> backtest aggregate_test),
# and no gate / promotion / report reader consumes the per-fold backtest train node
# (retrain_job gates.py + matrix.py read only the winner's TEST/target-level metrics;
# model_loader loads only *_best.joblib + feature_info[best_model]; dashboards do not
# read training_report.json). Default OFF drops the train-side predict over the
# ~5x-larger train window per fold per family — the dominant per-fold predict cost.
# Flipping it True restores the exact prior report (per-fold train diagnostics
# present). The TEST-side predict/metrics, the reused normalized test-prob array, the
# selected family, and the shipped model are byte-identical either way. Direct callers
# of train_and_evaluate keep computing train metrics (its parameter defaults to True);
# only the rolling-backtest loop threads this flag.
COMPUTE_BACKTEST_TRAIN_METRICS = False

MODEL_DEFAULT_HYPERPARAMETERS: Dict[str, Dict[str, Any]] = {
    "logit": {
        "solver": "lbfgs",
        "C": 1.0,
        "class_weight": "balanced",
        "max_iter": 500,
        "tol": 1e-3,
    },
    "rf": {
        # PERF — RF is the dominant estimator (~59% of a target's
        # wall-clock). Halving n_estimators 500->250 accounts for the full ~2x
        # speedup; max_features='sqrt' is already sklearn's default for
        # RandomForestClassifier (1.5.2) and is made explicit here only to pin
        # behaviour against future sklearn default changes — it is a no-op relative
        # to the prior omitted config. max_depth held at 14 (unchanged).
        "n_estimators": 250,
        "max_features": "sqrt",
        "max_depth": 14,
        "min_samples_leaf": 3,
        "class_weight": "balanced_subsample",
        "n_jobs": -1,
    },
    "gbt": {
        "learning_rate": 0.05,
        "max_depth": 6,
        "max_iter": 300,
        "min_samples_leaf": 20,
        "l2_regularization": 0.0,
    },
}

DEFAULT_DATA_QUALITY_THRESHOLDS: Dict[str, Any] = {
    "freshness": {
        "max_data_staleness_hours": 168.0,
    },
    "null_rates": {
        "fail_on_missing_columns": True,
        "columns": {
            "match_datetime": 0.0,
            "match_key": 0.0,
            "candidate_map": 0.0,
            "team_x_hltv_id": 0.0,
            "team_y_hltv_id": 0.0,
            "best_of": 0.01,
            "match_format": 0.05,
        },
    },
    "category_drift": {
        "fail_on_missing_columns": True,
        "columns": ["candidate_map", "match_format", "best_of"],
        "max_total_variation_distance": 0.25,
        "max_new_category_rate": 0.05,
        "min_rows_per_split": 100,
    },
    "veto_action_vocabulary": {
        "allowed_action_types": [
            "removed",
            "picked",
            "left_over",
            "ban",
            "banned",
            "remove",
            "pick",
            "leftover",
            "decider",
            "remain",
            "remaining",
        ],
        "required_action_types": ["removed", "picked", "left_over"],
        "max_unknown_action_type_rate": 0.0,
    },
    "veto_format_eligibility": {
        "supported_best_of_values": [1, 3, 5],
        "expected_veto_steps": 7,
        "expected_action_templates": {
            "1": "ban,ban,ban,ban,ban,ban,leftover",
            "3": "ban,ban,pick,pick,ban,ban,leftover",
            "5": "ban,ban,pick,pick,pick,pick,leftover",
        },
    },
    "group_label_integrity": {
        "max_invalid_group_rate": 0.15,
    },
    "v2_active_pool": {
        "active_maps": sorted(V2_ACTIVE_MAP_POOL),
        "max_unexpected_row_rate": 0.0,
        "max_legacy_row_rate": 0.0,
    },
    "starter_coverage": {
        "min_group_coverage_rate": 0.98,
        "min_starting_team_hltv_id_coverage_rate": 0.98,
        "min_starting_team_side_coverage_rate": 0.98,
    },
    "leftover_completeness": {
        "expected_rows_per_match": len(V2_ACTIVE_MAP_POOL),
        "min_match_coverage_rate": 0.98,
        "max_incomplete_match_rate": 0.0,
    },
}


class DataQualityGateError(ValueError):
    """Raised when one or more configured data quality gates fail."""


class TargetMode(str, Enum):
    """Validated target-training mode. Subclasses ``str`` so existing
    ``target_spec.mode == "binary"`` / ``== "group_multiclass"`` comparison
    sites keep working unchanged (readability-only, no branch
    logic change). Values match the pre-existing string literals exactly.

    NOTE: Because TargetMode is a str-mixin Enum, in Python 3.12+
    str(mode) / f-string interpolation / format(mode) / "%s" % mode
    renders "TargetMode.BINARY" (the Enum repr), NOT "binary" (the value).
    For logging/formatting where the plain string value is needed, use
    mode.value or == comparisons (which work via str-mixin).
    """

    BINARY = "binary"
    GROUP_MULTICLASS = "group_multiclass"


@dataclass(frozen=True)
class TargetSpec:
    name: str
    label_col: str
    mode: TargetMode  # TargetMode.BINARY or TargetMode.GROUP_MULTICLASS
    primary_metric: str
    group_cols: Tuple[str, ...]
    # Calibrate the served probabilities by construction for binary
    # targets so calibration no longer depends on the winning model being
    # uncalibrated-by-default (e.g. gbt). group_multiclass targets are already
    # calibrated via group-normalization and are left untouched.
    calibrate: bool = True

    def __post_init__(self) -> None:
        # Validate (and coerce plain-string construction, e.g. mode="binary")
        # at construction time. TargetMode("invalid") raises ValueError.
        object.__setattr__(self, "mode", TargetMode(self.mode))


TARGET_SPECS: Dict[str, TargetSpec] = {
    "occurrence": TargetSpec(
        name="occurrence",
        label_col="is_map_occurrence_label",
        mode="binary",
        primary_metric="binary_logloss",
        group_cols=(GROUP_COL,),
        # v1 legacy target; out of scope for the v2 calibration work.
        # Preserve its existing uncalibrated raw-proba behavior and benchmark gate.
        calibrate=False,
    ),
    "decider": TargetSpec(
        name="decider",
        label_col="is_decider_map_label",
        mode="group_multiclass",
        primary_metric="multiclass_logloss",
        group_cols=(GROUP_COL,),
    ),
    "ordered_matrix": TargetSpec(
        name="ordered_matrix",
        label_col="is_order_slot_label",
        mode="group_multiclass",
        primary_metric="multiclass_logloss",
        group_cols=(GROUP_COL, "order_slot"),
    ),
    ORDERED_V2_TARGET: TargetSpec(
        name=ORDERED_V2_TARGET,
        label_col="is_step_target_map",
        mode="group_multiclass",
        primary_metric="multiclass_logloss",
        group_cols=(GROUP_COL, "veto_step_index"),
    ),
    "team_pick_unordered_v2": TargetSpec(
        name="team_pick_unordered_v2",
        label_col="is_team_pick_unordered_label",
        mode="binary",
        primary_metric="binary_logloss",
        group_cols=(GROUP_COL, "team_role"),
    ),
    "team_pick_ordered_v2": TargetSpec(
        name="team_pick_ordered_v2",
        label_col="is_team_pick_ordered_label",
        mode="group_multiclass",
        primary_metric="multiclass_logloss",
        group_cols=(GROUP_COL, "team_role"),
    ),
    "leftover_v2": TargetSpec(
        name="leftover_v2",
        label_col="is_leftover_label",
        mode="group_multiclass",
        primary_metric="multiclass_logloss",
        group_cols=(GROUP_COL,),
    ),
}

TARGET_RUNTIME_DEFAULTS: Dict[str, Dict[str, str]] = {
    "ordered_matrix": {
        "train_view": DEFAULT_ORDERED_VIEW,
        "scoring_function_name": ORDERED_SCORING_FUNCTION_NAME,
        "scoring_sql_path": DEFAULT_SCORING_SQL_PATH,
    },
    ORDERED_V2_TARGET: {
        "train_view": DEFAULT_ORDERED_V2_VIEW,
        "scoring_function_name": ORDERED_V2_SCORING_FUNCTION_NAME,
        "scoring_sql_path": DEFAULT_ORDERED_V2_SCORING_SQL_PATH,
    },
    "team_pick_unordered_v2": {
        "train_view": DEFAULT_TEAM_PICK_UNORDERED_V2_VIEW,
        "scoring_function_name": TEAM_PICK_UNORDERED_V2_SCORING_FUNCTION_NAME,
        "scoring_sql_path": DEFAULT_ORDERED_V2_SCORING_SQL_PATH,
    },
    "team_pick_ordered_v2": {
        "train_view": DEFAULT_TEAM_PICK_ORDERED_V2_VIEW,
        "scoring_function_name": TEAM_PICK_ORDERED_V2_SCORING_FUNCTION_NAME,
        "scoring_sql_path": DEFAULT_ORDERED_V2_SCORING_SQL_PATH,
    },
    "leftover_v2": {
        "train_view": DEFAULT_LEFTOVER_V2_VIEW,
        "scoring_function_name": LEFTOVER_V2_SCORING_FUNCTION_NAME,
        "scoring_sql_path": DEFAULT_ORDERED_V2_SCORING_SQL_PATH,
    },
}

TARGET_EXPERIMENT_CONTRACTS: Dict[str, Dict[str, Any]] = {
    "team_pick_unordered_v2": {
        "minimum_required_fields": ["team1_hltv_id", "team2_hltv_id", "best_of"],
        "optional_feature_fields": ["match_format"],
        "target_specific_required_fields": [],
        "supported_best_of_values": [3, 5],
        "best_of_1_behavior": "not_applicable",
    },
    "team_pick_ordered_v2": {
        "minimum_required_fields": ["team1_hltv_id", "team2_hltv_id", "best_of"],
        "optional_feature_fields": ["match_format"],
        "target_specific_required_fields": ["starting_team"],
        "supported_best_of_values": [3, 5],
        "best_of_1_behavior": "not_applicable",
    },
    "leftover_v2": {
        "minimum_required_fields": ["team1_hltv_id", "team2_hltv_id", "best_of"],
        "optional_feature_fields": ["match_format"],
        "target_specific_required_fields": [],
        "supported_best_of_values": [1, 3, 5],
        "best_of_1_behavior": "supported",
    },
}


def resolve_target_experiment_contract(target_name: str) -> Dict[str, Any]:
    contract = TARGET_EXPERIMENT_CONTRACTS.get(target_name)
    if contract is None:
        return {}
    return copy.deepcopy(contract)


@dataclass(frozen=True)
class SplitData:
    train_df: pd.DataFrame
    test_df: pd.DataFrame


@dataclass(frozen=True)
class PreparedData:
    X: pd.DataFrame
    y: pd.Series
    feature_columns: List[str]
    categorical_columns: List[str]
    numeric_columns: List[str]


@dataclass(frozen=True)
class ResolvedFeatureProfile:
    requested_profile: Optional[str]
    base_profile: str
    include_features: List[str]
    exclude_features: List[str]
    resolved_feature_columns: List[str]
    feature_profile_hash: str


@dataclass(frozen=True)
class ModelTrainingVariant:
    key: str
    model_name: str
    feature_columns: List[str]
    feature_variant: str


def _dedupe_preserve_order(values: Sequence[str]) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()
    for value in values:
        normalized = str(value).strip()
        if not normalized or normalized in seen:
            continue
        out.append(normalized)
        seen.add(normalized)
    return out


def _parse_cli_feature_list(raw_values: Optional[Sequence[str]]) -> List[str]:
    if not raw_values:
        return []
    tokens: List[str] = []
    for raw in raw_values:
        for token in str(raw).split(","):
            stripped = token.strip()
            if stripped:
                tokens.append(stripped)
    return _dedupe_preserve_order(tokens)


def _is_veto_only_core_feature(column_name: str) -> bool:
    normalized = str(column_name).strip().lower()
    if normalized in VETO_ONLY_CORE_STRUCTURAL_COLUMNS:
        return True
    return any(token in normalized for token in VETO_ONLY_CORE_SIGNAL_TOKENS)


def _resolve_base_profile_feature_columns(feature_columns: Sequence[str], base_profile: str) -> List[str]:
    if base_profile == FEATURE_PROFILE_FULL:
        return list(feature_columns)
    if base_profile == FEATURE_PROFILE_NO_MATCH_FORMAT:
        return [col for col in feature_columns if col != "match_format"]
    if base_profile == FEATURE_PROFILE_VETO_ONLY_CORE:
        return [col for col in feature_columns if _is_veto_only_core_feature(col)]
    raise ValueError(f"Unsupported feature profile: {base_profile!r}")


def build_feature_profile_payload(profile: ResolvedFeatureProfile) -> Dict[str, Any]:
    return {
        "requested_profile": profile.requested_profile,
        "base_profile": profile.base_profile,
        "include_features": list(profile.include_features),
        "exclude_features": list(profile.exclude_features),
        "resolved_feature_columns": list(profile.resolved_feature_columns),
        "feature_profile_hash": profile.feature_profile_hash,
    }


def _normalize_sql_type_name(sql_type: str) -> str:
    return " ".join(str(sql_type).strip().upper().split())


def _match_temporal_policy_rule(column_name: str) -> Optional[str]:
    normalized = str(column_name).strip().lower()
    for pattern, description in TEMPORAL_APPROVED_FEATURE_PATTERNS:
        if re.fullmatch(pattern, normalized):
            return description
    return None


def enforce_temporal_feature_policy(
    *,
    scoring_schema: Sequence[ColumnSchema],
    feature_columns: Sequence[str],
) -> Dict[str, Any]:
    feature_schema = {col.name: col for col in scoring_schema if col.name in set(feature_columns)}
    violations: List[Dict[str, str]] = []
    approved_feature_columns: List[Dict[str, str]] = []

    for column_name in feature_columns:
        schema_col = feature_schema.get(column_name)
        sql_type = _normalize_sql_type_name("" if schema_col is None else schema_col.sql_type)
        normalized = str(column_name).strip().lower()
        approved_rule = _match_temporal_policy_rule(normalized)
        if approved_rule:
            approved_feature_columns.append(
                {
                    "column": column_name,
                    "rule": approved_rule,
                }
            )
            continue
        if sql_type in TEMPORAL_SQL_TYPES:
            violations.append(
                {
                    "column": column_name,
                    "reason": "datetime_typed_feature",
                }
            )
            continue
        if TEMPORAL_RAW_NAME_PATTERN.search(normalized):
            violations.append(
                {
                    "column": column_name,
                    "reason": "raw_temporal_name_requires_approved_transform",
                }
            )

    policy = {
        "version": "temporal_policy_v1",
        "disallow_raw_datetime_in_model_matrix": True,
        "allowed_transform_rules": [
            {
                "pattern": pattern,
                "description": description,
            }
            for pattern, description in TEMPORAL_APPROVED_FEATURE_PATTERNS
        ],
        "approved_feature_columns": approved_feature_columns,
        "violations": violations,
    }
    if violations:
        rendered = ", ".join(f"{row['column']}:{row['reason']}" for row in violations)
        raise ValueError(
            "Temporal feature policy violation: model matrix contains disallowed raw time signals. "
            f"Violations: {rendered}"
        )
    return policy


def resolve_feature_profile(
    *,
    available_feature_columns: Sequence[str],
    requested_profile: Optional[str],
    include_features: Optional[Sequence[str]],
    exclude_features: Optional[Sequence[str]],
) -> ResolvedFeatureProfile:
    profile_name = (
        FEATURE_PROFILE_FULL
        if requested_profile is None or not str(requested_profile).strip()
        else str(requested_profile).strip().lower()
    )
    if profile_name not in FEATURE_PROFILE_CHOICES:
        raise ValueError(
            f"Unsupported --feature-profile={requested_profile!r}. "
            f"Supported values: {list(FEATURE_PROFILE_CHOICES)}"
        )

    available = list(available_feature_columns)
    include_list = _parse_cli_feature_list(include_features)
    exclude_list = _parse_cli_feature_list(exclude_features)

    unknown_include = [col for col in include_list if col not in available]
    if unknown_include:
        raise ValueError(f"--include-features references unknown feature columns: {unknown_include}")
    unknown_exclude = [col for col in exclude_list if col not in available]
    if unknown_exclude:
        raise ValueError(f"--exclude-features references unknown feature columns: {unknown_exclude}")

    resolved = _resolve_base_profile_feature_columns(available, profile_name)
    include_set = set(include_list)
    for col in available:
        if col in include_set and col not in resolved:
            resolved.append(col)

    if exclude_list:
        exclude_set = set(exclude_list)
        resolved = [col for col in resolved if col not in exclude_set]

    if not resolved:
        raise ValueError(
            "Resolved feature profile is empty. Adjust --feature-profile/--include-features/--exclude-features."
        )

    profile_payload = {
        "base_profile": profile_name,
        "include_features": include_list,
        "exclude_features": exclude_list,
        "resolved_feature_columns": resolved,
    }
    encoded = json.dumps(profile_payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    profile_hash = hashlib.sha256(encoded).hexdigest()

    return ResolvedFeatureProfile(
        requested_profile=None if requested_profile is None else str(requested_profile).strip().lower(),
        base_profile=profile_name,
        include_features=include_list,
        exclude_features=exclude_list,
        resolved_feature_columns=resolved,
        feature_profile_hash=profile_hash,
    )


ORDERED_V2_PREFIX_FEATURE_COLUMNS = frozenset(
    {
        "prefix_event_count",
        "prefix_state",
        "next_actor_team_hltv_id",
        "next_actor_role",
        "next_action",
        "is_candidate_available",
        "remaining_map_count",
        "remaining_map_mask",
        "remaining_maps",
    }
)
ORDERED_V2_FULL_VARIANT = "ordered_v2_step_conditioned"
ORDERED_V2_LEGACY_VARIANT = "ordered_v1_compatible"


def resolve_ordered_v2_feature_variants(feature_columns: Sequence[str]) -> Dict[str, List[str]]:
    full_columns = list(feature_columns)
    legacy_columns = [col for col in full_columns if col not in ORDERED_V2_PREFIX_FEATURE_COLUMNS]
    if not legacy_columns:
        raise ValueError("ordered_v2 legacy feature variant resolved empty feature set.")
    return {
        ORDERED_V2_LEGACY_VARIANT: legacy_columns,
        ORDERED_V2_FULL_VARIANT: full_columns,
    }


def build_model_training_variants(target_name: str, model_names: Sequence[str], feature_columns: Sequence[str]) -> List[ModelTrainingVariant]:
    variants: List[ModelTrainingVariant] = []
    if target_name == ORDERED_V2_TARGET:
        feature_variants = resolve_ordered_v2_feature_variants(feature_columns)
        for feature_variant, variant_columns in feature_variants.items():
            for model_name in model_names:
                variants.append(
                    ModelTrainingVariant(
                        key=f"{feature_variant}__{model_name}",
                        model_name=model_name,
                        feature_columns=list(variant_columns),
                        feature_variant=feature_variant,
                    )
                )
        return variants

    for model_name in model_names:
        variants.append(
            ModelTrainingVariant(
                key=model_name,
                model_name=model_name,
                feature_columns=list(feature_columns),
                feature_variant=FEATURE_PROFILE_FULL,
            )
        )
    return variants


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = str(raw).strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    return default


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train map prediction target families")
    parser.add_argument(
        "--db-url",
        default=os.getenv("MAP_MODEL_TRAIN_DB_URL"),
        help="SQLAlchemy DB URL; defaults to MAP_MODEL_TRAIN_DB_URL.",
    )
    parser.add_argument(
        "--db-expected-role",
        default=os.getenv("MAP_MODEL_TRAIN_DB_ROLE", DEFAULT_TRAINING_DB_ROLE),
        help=(
            "Expected least-privilege DB role username for training. "
            f"Defaults to MAP_MODEL_TRAIN_DB_ROLE or '{DEFAULT_TRAINING_DB_ROLE}'."
        ),
    )
    parser.add_argument(
        "--allow-legacy-db-env",
        action=argparse.BooleanOptionalAction,
        default=_env_bool("MAP_MODEL_ALLOW_LEGACY_DB_ENV", False),
        help="Allow temporary MAP_MODEL_DATABASE_URL/DATABASE_URL fallback during rollback or emergency recovery.",
    )
    parser.add_argument(
        "--train-view",
        default=DEFAULT_VIEW,
        help=f"Source SQL view/table (default: {DEFAULT_VIEW})",
    )
    parser.add_argument(
        "--training-frame-parquet",
        default=None,
        help=(
            "Optional local parquet file to use as the training frame instead of querying --train-view. "
            "Useful for materialized offline feature datasets."
        ),
    )
    parser.add_argument(
        "--output-dir",
        default="./artifacts/map_models",
        help="Directory for saved model artifacts",
    )
    parser.add_argument(
        "--targets",
        default=",".join(DEFAULT_TARGETS),
        help=(
            "Comma-separated targets: occurrence,decider,ordered_matrix,ordered_v2,"
            "team_pick_unordered_v2,team_pick_ordered_v2,leftover_v2"
        ),
    )
    parser.add_argument(
        "--models",
        default=",".join(DEFAULT_MODELS),
        help="Comma-separated model list: logit,rf,gbt",
    )
    parser.add_argument(
        "--model-hyperparams-json",
        default="{}",
        help=(
            "JSON object of per-model estimator hyperparameter overrides keyed by model name. "
            "Primarily used by config-driven experiment matrix runs."
        ),
    )
    parser.add_argument(
        "--test-fraction",
        type=float,
        default=0.2,
        help="Fraction of latest matches for holdout test set",
    )
    parser.add_argument(
        "--min-test-matches",
        type=int,
        default=100,
        help="Minimum number of holdout matches",
    )
    parser.add_argument(
        "--random-state",
        type=int,
        default=42,
        help="Random seed for model reproducibility",
    )
    parser.add_argument(
        "--scoring-sql-path",
        default=DEFAULT_SCORING_SQL_PATH,
        help=f"Path to scoring SQL function definition (default: {DEFAULT_SCORING_SQL_PATH})",
    )
    parser.add_argument(
        "--scoring-function-name",
        default=SCORING_FUNCTION_NAME,
        help=(
            "Scoring SQL function name used to resolve RETURNS TABLE schema. "
            f"Default: {SCORING_FUNCTION_NAME}"
        ),
    )
    parser.add_argument(
        "--data-quality-config",
        default=str(DEFAULT_DATA_QUALITY_CONFIG),
        help=f"Path to data quality threshold YAML (default: {DEFAULT_DATA_QUALITY_CONFIG})",
    )
    parser.add_argument(
        "--mlflow-config",
        default=str(DEFAULT_MLFLOW_CONFIG),
        help=f"Path to MLflow config YAML (default: {DEFAULT_MLFLOW_CONFIG})",
    )
    parser.add_argument(
        "--backtest-train-window-matches",
        type=int,
        default=600,
        help="Rolling backtest train window size in matches",
    )
    parser.add_argument(
        "--backtest-test-window-matches",
        type=int,
        default=120,
        help="Rolling backtest test window size in matches",
    )
    parser.add_argument(
        "--backtest-stride-matches",
        type=int,
        default=120,
        help="Rolling backtest stride in matches",
    )
    parser.add_argument(
        "--backtest-min-train-matches",
        type=int,
        default=300,
        help="Minimum train matches required for a backtest fold",
    )
    parser.add_argument(
        "--backtest-min-test-matches",
        type=int,
        default=60,
        help="Minimum test matches required for a backtest fold",
    )
    parser.add_argument(
        "--slice-min-samples",
        type=int,
        default=50,
        help="Minimum rows required to report a slice metric bucket",
    )
    parser.add_argument(
        "--calibration-bins",
        type=int,
        default=10,
        help="Number of equal-width bins used in reliability calibration artifacts",
    )
    parser.add_argument(
        "--reports-dir",
        default=str(DEFAULT_REPORTS_DIR),
        help=f"Directory for backtest summary and reliability artifacts (default: {DEFAULT_REPORTS_DIR})",
    )
    parser.add_argument(
        "--ordered-active-map-lookback-days",
        type=int,
        default=365,
        help="Lookback window (days) used to define active map pool for ordered_matrix folds.",
    )
    parser.add_argument(
        "--ordered-baseline-laplace-alpha",
        type=float,
        default=1.0,
        help="Laplace smoothing alpha for ordered slot-frequency baseline probabilities.",
    )
    parser.add_argument(
        "--ordered-require-beat-baseline",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Fail ordered_matrix training if best model does not beat slot-frequency baseline on rolling backtests.",
    )
    # Optional hard gate on the per-map popularity baseline for the
    # active v2 targets. Default OFF -> the model-vs-popularity delta is always
    # reported, but a shortfall does not fail training unless explicitly required.
    parser.add_argument(
        "--require-beat-popularity-baseline",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Fail v2 target training if the best model does not beat the per-map "
            "popularity baseline(s) on rolling backtests. Default off (report-only)."
        ),
    )
    parser.add_argument(
        "--feature-profile",
        choices=list(FEATURE_PROFILE_CHOICES),
        default=None,
        help=(
            "Named feature profile applied to scoring-schema feature columns. "
            "Defaults to full contract behavior when omitted."
        ),
    )
    parser.add_argument(
        "--include-features",
        action="append",
        default=[],
        help="Comma-separated feature columns to include after profile resolution. Can be repeated.",
    )
    parser.add_argument(
        "--exclude-features",
        action="append",
        default=[],
        help="Comma-separated feature columns to exclude after profile resolution. Can be repeated.",
    )
    parser.add_argument(
        "--sample-weighting-regime",
        choices=list(SAMPLE_WEIGHTING_CHOICES),
        default=SAMPLE_WEIGHTING_UNIFORM,
        help=(
            "Training sample weighting regime. 'uniform' preserves legacy behavior; "
            "'balanced_best_of' applies inverse-frequency weights by best_of to reduce BO3 domination in pooled runs."
        ),
    )
    return parser.parse_args()


def _deep_merge_dicts(base: Dict[str, Any], overrides: Dict[str, Any]) -> Dict[str, Any]:
    merged = copy.deepcopy(base)
    for key, value in overrides.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge_dicts(merged[key], value)
        else:
            merged[key] = value
    return merged


def _load_yaml_or_json(content: str, source: str) -> Dict[str, Any]:
    try:
        import yaml  # type: ignore
    except ImportError:
        yaml = None

    parsed: Any
    if yaml is not None:
        parsed = yaml.safe_load(content)
    else:
        try:
            parsed = json.loads(content)
        except json.JSONDecodeError as exc:
            raise ValueError(
                "Missing dependency PyYAML and config is not JSON-compatible YAML. "
                f"Install pyyaml or use JSON-compatible YAML in {source}."
            ) from exc

    if parsed is None:
        return {}
    if not isinstance(parsed, dict):
        raise ValueError(f"Data quality config must be a mapping/object: {source}")
    return parsed


def load_data_quality_thresholds(config_path: str) -> Dict[str, Any]:
    cfg_path = Path(config_path)
    if not cfg_path.exists():
        raise ValueError(f"Data quality config file not found: {cfg_path}")

    parsed = _load_yaml_or_json(cfg_path.read_text(encoding="utf-8"), str(cfg_path))
    return _deep_merge_dicts(DEFAULT_DATA_QUALITY_THRESHOLDS, parsed)


def _format_gate_violation(
    gate_name: str,
    metric_name: str,
    value: Any,
    threshold: Any,
    details: Optional[str] = None,
) -> str:
    base = f"[{gate_name}] metric={metric_name} value={value} threshold={threshold}"
    if details:
        return f"{base} details={details}"
    return base


def evaluate_freshness_gate(
    df: pd.DataFrame,
    thresholds: Dict[str, Any],
    now_utc: Optional[pd.Timestamp] = None,
) -> Tuple[List[str], Dict[str, Any]]:
    cfg = thresholds.get("freshness", {})
    max_staleness_hours = float(cfg.get("max_data_staleness_hours", 168.0))

    if TIME_COL not in df.columns:
        return (
            [_format_gate_violation("freshness", TIME_COL, "missing_column", "present")],
            {"max_data_staleness_hours": max_staleness_hours},
        )

    parsed_time = pd.to_datetime(df[TIME_COL], errors="coerce", utc=True)
    latest = parsed_time.max()
    current = now_utc if now_utc is not None else pd.Timestamp.now(tz="UTC")

    metrics: Dict[str, Any] = {
        "max_data_staleness_hours": max_staleness_hours,
        "latest_match_datetime_utc": None if pd.isna(latest) else latest.isoformat(),
    }

    if pd.isna(latest):
        return (
            [
                _format_gate_violation(
                    "freshness",
                    "latest_match_datetime_utc",
                    "null",
                    "non-null",
                    details="No parseable timestamps in training data.",
                )
            ],
            metrics,
        )

    staleness_hours = float((current - latest).total_seconds() / 3600.0)
    metrics["observed_data_staleness_hours"] = staleness_hours

    violations: List[str] = []
    if staleness_hours > max_staleness_hours:
        violations.append(
            _format_gate_violation(
                "freshness",
                "data_staleness_hours",
                round(staleness_hours, 3),
                max_staleness_hours,
                details=f"latest_match_datetime_utc={latest.isoformat()}",
            )
        )

    return violations, metrics


def evaluate_null_rate_gate(df: pd.DataFrame, thresholds: Dict[str, Any]) -> Tuple[List[str], Dict[str, Any]]:
    cfg = thresholds.get("null_rates", {})
    fail_on_missing_columns = bool(cfg.get("fail_on_missing_columns", True))
    column_thresholds = cfg.get("columns", {})

    if not isinstance(column_thresholds, dict):
        raise ValueError("null_rates.columns must be a dictionary of column -> max_null_rate")

    violations: List[str] = []
    metrics: Dict[str, Any] = {"checked_columns": {}}

    for col, max_null_rate in column_thresholds.items():
        threshold = float(max_null_rate)
        if col not in df.columns:
            metrics["checked_columns"][col] = {"present": False}
            if fail_on_missing_columns:
                violations.append(_format_gate_violation("null_rates", f"{col}.present", False, True))
            continue

        null_rate = float(df[col].isna().mean())
        metrics["checked_columns"][col] = {"present": True, "null_rate": null_rate, "max_null_rate": threshold}
        if null_rate > threshold:
            violations.append(
                _format_gate_violation(
                    "null_rates",
                    f"{col}.null_rate",
                    round(null_rate, 6),
                    threshold,
                    details=f"null_count={int(df[col].isna().sum())} total_count={int(len(df))}",
                )
            )

    return violations, metrics


def load_veto_action_profile(db_url: str) -> pd.DataFrame:
    sql_view = text(
        """
        SELECT action_type_l, rows
        FROM hltv_ml.v_map_prediction_veto_action_vocabulary
        """
    )
    sql_fallback = text(
        """
        SELECT
          LOWER(TRIM(COALESCE(action_type, ''))) AS action_type_l,
          COUNT(*)::bigint AS rows
        FROM hltv_metadata_bronze.fact_match_veto_process
        GROUP BY LOWER(TRIM(COALESCE(action_type, '')))
        ORDER BY rows DESC, action_type_l
        """
    )

    engine = create_engine(db_url)
    with engine.connect() as conn:
        try:
            return pd.read_sql(sql_view, conn)
        except Exception:
            return pd.read_sql(sql_fallback, conn)


def load_veto_format_audit_profile(db_url: str) -> pd.DataFrame:
    sql = text(
        """
        SELECT
          match_key,
          best_of,
          match_format,
          veto_step_count,
          ban_step_count,
          pick_step_count,
          leftover_step_count,
          malformed_step_count,
          observed_action_template,
          expected_action_template,
          exclusion_reason,
          is_trainable_veto_match
        FROM hltv_ml.v_map_prediction_veto_format_audit
        ORDER BY best_of, match_key
        """
    )

    engine = create_engine(db_url)
    with engine.connect() as conn:
        return pd.read_sql(sql, conn)


def evaluate_veto_format_eligibility_gate(
    audit_df: pd.DataFrame,
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    cfg = thresholds.get("veto_format_eligibility", {})
    supported_best_of_values = [int(value) for value in cfg.get("supported_best_of_values", [1, 3, 5])]
    expected_veto_steps = int(cfg.get("expected_veto_steps", 7))
    expected_templates_cfg = cfg.get("expected_action_templates", {})
    expected_templates = {str(key): str(value) for key, value in expected_templates_cfg.items()}

    required_columns = {
        "match_key",
        "best_of",
        "veto_step_count",
        "ban_step_count",
        "pick_step_count",
        "leftover_step_count",
        "observed_action_template",
        "expected_action_template",
        "exclusion_reason",
        "is_trainable_veto_match",
    }
    missing_columns = sorted(required_columns - set(audit_df.columns))
    if missing_columns:
        return (
            [
                _format_gate_violation(
                    "veto_format_eligibility",
                    "audit_columns",
                    missing_columns,
                    [],
                )
            ],
            {
                "supported_best_of_values": supported_best_of_values,
                "expected_veto_steps": expected_veto_steps,
                "expected_action_templates": expected_templates,
            },
        )

    work = audit_df.copy()
    work["best_of"] = pd.to_numeric(work["best_of"], errors="coerce").astype("Int64")
    work["veto_step_count"] = pd.to_numeric(work["veto_step_count"], errors="coerce").fillna(0).astype(int)
    work["ban_step_count"] = pd.to_numeric(work["ban_step_count"], errors="coerce").fillna(0).astype(int)
    work["pick_step_count"] = pd.to_numeric(work["pick_step_count"], errors="coerce").fillna(0).astype(int)
    work["leftover_step_count"] = pd.to_numeric(work["leftover_step_count"], errors="coerce").fillna(0).astype(int)
    work["observed_action_template"] = (
        work["observed_action_template"].astype("string").fillna("").str.strip()
    )
    work["expected_action_template"] = (
        work["expected_action_template"].astype("string").fillna("").str.strip()
    )
    work["exclusion_reason"] = work["exclusion_reason"].astype("string").fillna("unknown").str.strip()
    work["is_trainable_veto_match"] = work["is_trainable_veto_match"].fillna(0).astype(int).astype(bool)

    supported_work = work.loc[work["best_of"].isin(supported_best_of_values)].copy()
    exclusion_reason_counts = {
        str(key): int(value)
        for key, value in supported_work.loc[
            ~supported_work["is_trainable_veto_match"],
            "exclusion_reason",
        ].value_counts().sort_index().items()
    }

    best_of_metrics: Dict[str, Any] = {}
    for best_of_value in supported_best_of_values:
        subset = supported_work.loc[supported_work["best_of"] == best_of_value].copy()
        joined_match_count = int(len(subset))
        trainable_match_count = int(subset["is_trainable_veto_match"].sum())
        malformed_match_count = joined_match_count - trainable_match_count
        malformed_reason_counts = {
            str(key): int(value)
            for key, value in subset.loc[
                ~subset["is_trainable_veto_match"],
                "exclusion_reason",
            ].value_counts().sort_index().items()
        }
        best_of_metrics[str(best_of_value)] = {
            "joined_match_count": joined_match_count,
            "trainable_match_count": trainable_match_count,
            "malformed_match_count": malformed_match_count,
            "expected_veto_steps": expected_veto_steps,
            "expected_action_template": expected_templates.get(str(best_of_value), ""),
            "observed_templates": sorted(
                template
                for template in subset["observed_action_template"].dropna().astype(str).unique().tolist()
                if template
            ),
            "malformed_reason_counts": malformed_reason_counts,
        }

    metrics = {
        "supported_best_of_values": supported_best_of_values,
        "expected_veto_steps": expected_veto_steps,
        "expected_action_templates": expected_templates,
        "total_joined_match_count": int(len(work)),
        "supported_joined_match_count": int(len(supported_work)),
        "trainable_match_count": int(supported_work["is_trainable_veto_match"].sum()),
        "malformed_match_count": int((~supported_work["is_trainable_veto_match"]).sum()),
        "excluded_reason_counts": exclusion_reason_counts,
        "best_of": best_of_metrics,
    }

    violations: List[str] = []
    inconsistent_trainable_rows = supported_work.loc[
        supported_work["is_trainable_veto_match"]
        & (
            (supported_work["veto_step_count"] != expected_veto_steps)
            | (supported_work["expected_action_template"] != supported_work["observed_action_template"])
        )
    ]
    if not inconsistent_trainable_rows.empty:
        violations.append(
            _format_gate_violation(
                "veto_format_eligibility",
                "trainable_row_consistency",
                int(len(inconsistent_trainable_rows)),
                0,
            )
        )

    return violations, metrics


def evaluate_veto_action_vocabulary_gate(
    profile_df: pd.DataFrame,
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    cfg = thresholds.get("veto_action_vocabulary", {})
    allowed = {str(x).strip().lower() for x in cfg.get("allowed_action_types", [])}
    required = {str(x).strip().lower() for x in cfg.get("required_action_types", [])}
    max_unknown_rate = float(cfg.get("max_unknown_action_type_rate", 0.0))

    if "action_type_l" not in profile_df.columns or "rows" not in profile_df.columns:
        return (
            [
                _format_gate_violation(
                    "veto_action_vocabulary",
                    "profile_columns",
                    sorted(profile_df.columns.tolist()),
                    ["action_type_l", "rows"],
                )
            ],
            {"max_unknown_action_type_rate": max_unknown_rate},
        )

    normalized = profile_df.copy()
    normalized["action_type_l"] = normalized["action_type_l"].astype("string").fillna("").str.strip().str.lower()
    normalized["rows"] = normalized["rows"].astype(int)

    observed_non_blank = normalized.loc[normalized["action_type_l"] != "", "action_type_l"]
    observed_set = set(observed_non_blank.tolist())

    total_rows = int(normalized["rows"].sum())
    unknown_rows = int(
        normalized.loc[
            (normalized["action_type_l"] != "") & (~normalized["action_type_l"].isin(allowed)),
            "rows",
        ].sum()
    )
    unknown_rate = float(unknown_rows / total_rows) if total_rows > 0 else 0.0

    missing_required = sorted(required - observed_set)

    metrics = {
        "total_rows": total_rows,
        "allowed_action_types": sorted(allowed),
        "required_action_types": sorted(required),
        "observed_action_types": sorted(observed_set),
        "unknown_action_type_rows": unknown_rows,
        "unknown_action_type_rate": unknown_rate,
        "max_unknown_action_type_rate": max_unknown_rate,
    }

    violations: List[str] = []
    if unknown_rate > max_unknown_rate:
        violations.append(
            _format_gate_violation(
                "veto_action_vocabulary",
                "unknown_action_type_rate",
                round(unknown_rate, 6),
                max_unknown_rate,
                details=f"unknown_action_type_rows={unknown_rows}",
            )
        )
    if missing_required:
        violations.append(
            _format_gate_violation(
                "veto_action_vocabulary",
                "missing_required_action_types",
                missing_required,
                [],
            )
        )

    return violations, metrics


def evaluate_category_drift_gate(
    train_df: pd.DataFrame,
    test_df: pd.DataFrame,
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    cfg = thresholds.get("category_drift", {})
    columns = [str(c) for c in cfg.get("columns", [])]
    max_tvd = float(cfg.get("max_total_variation_distance", 0.25))
    max_new_category_rate = float(cfg.get("max_new_category_rate", 0.05))
    min_rows = int(cfg.get("min_rows_per_split", 100))
    fail_on_missing_columns = bool(cfg.get("fail_on_missing_columns", True))

    metrics: Dict[str, Any] = {
        "train_rows": int(len(train_df)),
        "test_rows": int(len(test_df)),
        "columns": {},
        "max_total_variation_distance": max_tvd,
        "max_new_category_rate": max_new_category_rate,
        "min_rows_per_split": min_rows,
    }
    violations: List[str] = []

    if len(train_df) < min_rows or len(test_df) < min_rows:
        metrics["skipped"] = True
        metrics["skip_reason"] = "insufficient_rows"
        return violations, metrics

    metrics["skipped"] = False

    for col in columns:
        if col not in train_df.columns or col not in test_df.columns:
            metrics["columns"][col] = {
                "present_in_train": col in train_df.columns,
                "present_in_test": col in test_df.columns,
            }
            if fail_on_missing_columns:
                violations.append(
                    _format_gate_violation(
                        "category_drift",
                        f"{col}.present_in_train_test",
                        col in train_df.columns and col in test_df.columns,
                        True,
                    )
                )
            continue

        train_dist = (
            train_df[col]
            .astype("string")
            .fillna("__NULL__")
            .str.strip()
            .value_counts(normalize=True, dropna=False)
        )
        test_dist = (
            test_df[col]
            .astype("string")
            .fillna("__NULL__")
            .str.strip()
            .value_counts(normalize=True, dropna=False)
        )

        all_categories = train_dist.index.union(test_dist.index)
        aligned_train = train_dist.reindex(all_categories, fill_value=0.0)
        aligned_test = test_dist.reindex(all_categories, fill_value=0.0)

        tvd = float(0.5 * np.abs(aligned_train.to_numpy() - aligned_test.to_numpy()).sum())
        train_categories = set(train_dist.index.tolist())
        new_test_categories = [c for c in test_dist.index.tolist() if c not in train_categories]
        new_category_rate = float(test_dist.reindex(new_test_categories, fill_value=0.0).sum())

        metrics["columns"][col] = {
            "total_variation_distance": tvd,
            "new_category_rate": new_category_rate,
            "new_categories_in_test": sorted(str(c) for c in new_test_categories),
            "train_unique_categories": int(train_dist.shape[0]),
            "test_unique_categories": int(test_dist.shape[0]),
        }

        if tvd > max_tvd:
            violations.append(
                _format_gate_violation(
                    "category_drift",
                    f"{col}.total_variation_distance",
                    round(tvd, 6),
                    max_tvd,
                )
            )
        if new_category_rate > max_new_category_rate:
            violations.append(
                _format_gate_violation(
                    "category_drift",
                    f"{col}.new_category_rate",
                    round(new_category_rate, 6),
                    max_new_category_rate,
                    details=f"new_categories_in_test={metrics['columns'][col]['new_categories_in_test']}",
                )
            )

    return violations, metrics


def evaluate_group_label_integrity_gate(
    df: pd.DataFrame,
    label_col: str,
    group_cols: Sequence[str],
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    cfg = thresholds.get("group_label_integrity", {})
    max_invalid_group_rate = float(cfg.get("max_invalid_group_rate", 0.0))
    resolved_group_cols = _validate_group_columns(df, group_cols)

    if label_col not in df.columns:
        metrics = {
            "label_col_present": False,
            "group_cols": list(resolved_group_cols),
            "max_invalid_group_rate": max_invalid_group_rate,
        }
        violations = [
            _format_gate_violation(
                "group_label_integrity",
                f"{label_col}.present",
                False,
                True,
            )
        ]
        return violations, metrics

    grouped = (
        df[[*resolved_group_cols, label_col]]
        .groupby(list(resolved_group_cols), dropna=False)[label_col]
        .sum()
        .astype(float)
    )

    total_groups = int(grouped.shape[0])
    zero_positive_groups = int((grouped == 0).sum())
    multi_positive_groups = int((grouped > 1).sum())
    invalid_groups = int((grouped != 1).sum())
    invalid_group_rate = float(invalid_groups / total_groups) if total_groups > 0 else 0.0

    metrics = {
        "label_col_present": True,
        "group_cols": list(resolved_group_cols),
        "total_groups": total_groups,
        "zero_positive_groups": zero_positive_groups,
        "multi_positive_groups": multi_positive_groups,
        "invalid_groups": invalid_groups,
        "invalid_group_rate": invalid_group_rate,
        "max_invalid_group_rate": max_invalid_group_rate,
    }

    violations: List[str] = []
    if invalid_group_rate > max_invalid_group_rate:
        violations.append(
            _format_gate_violation(
                "group_label_integrity",
                "invalid_group_rate",
                round(invalid_group_rate, 6),
                max_invalid_group_rate,
                details=(
                    f"invalid_groups={invalid_groups} total_groups={total_groups} "
                    f"zero_positive_groups={zero_positive_groups} multi_positive_groups={multi_positive_groups}"
                ),
            )
        )
    return violations, metrics


def _resolve_v2_active_map_pool(thresholds: Dict[str, Any]) -> List[str]:
    cfg = thresholds.get("v2_active_pool", {})
    configured = cfg.get("active_maps")
    if configured is None:
        return sorted(V2_ACTIVE_MAP_POOL)
    return sorted(str(map_name).strip().lower() for map_name in configured if str(map_name).strip())


def evaluate_v2_active_pool_gate(
    df: pd.DataFrame,
    *,
    target_name: str,
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    if target_name not in V2_TARGET_NAMES:
        return [], {"enabled": False}

    cfg = thresholds.get("v2_active_pool", {})
    active_maps = _resolve_v2_active_map_pool(thresholds)
    active_map_set = set(active_maps)

    if "candidate_map" not in df.columns:
        return (
            [_format_gate_violation("v2_active_pool", "candidate_map", "missing_column", "present")],
            {"enabled": True, "active_maps": active_maps},
        )

    normalized_maps = _normalized_candidate_map(df["candidate_map"])
    unexpected_mask = ~normalized_maps.isin(active_map_set)
    unexpected_maps = sorted(set(normalized_maps.loc[unexpected_mask].tolist()) - {""})
    total_rows = int(len(df))
    unexpected_rows = int(unexpected_mask.sum())
    unexpected_row_rate = float(unexpected_rows / total_rows) if total_rows else 0.0
    legacy_rows = int(normalized_maps.isin({"train"}).sum())
    legacy_row_rate = float(legacy_rows / total_rows) if total_rows else 0.0

    metrics = {
        "enabled": True,
        "active_maps": active_maps,
        "observed_candidate_maps": sorted(set(normalized_maps.tolist()) - {""}),
        "unexpected_candidate_maps": unexpected_maps,
        "unexpected_row_count": unexpected_rows,
        "unexpected_row_rate": unexpected_row_rate,
        "max_unexpected_row_rate": float(cfg.get("max_unexpected_row_rate", 0.0)),
        "legacy_row_count": legacy_rows,
        "legacy_row_rate": legacy_row_rate,
        "max_legacy_row_rate": float(cfg.get("max_legacy_row_rate", 0.0)),
    }

    violations: List[str] = []
    if unexpected_row_rate > metrics["max_unexpected_row_rate"]:
        violations.append(
            _format_gate_violation(
                "v2_active_pool",
                "unexpected_row_rate",
                round(unexpected_row_rate, 6),
                metrics["max_unexpected_row_rate"],
                details=f"unexpected_maps={unexpected_maps}",
            )
        )
    if legacy_row_rate > metrics["max_legacy_row_rate"]:
        violations.append(
            _format_gate_violation(
                "v2_active_pool",
                "legacy_row_rate",
                round(legacy_row_rate, 6),
                metrics["max_legacy_row_rate"],
                details="legacy_maps=['train']",
            )
        )
    return violations, metrics


def evaluate_starter_coverage_gate(
    source_df: pd.DataFrame,
    target_df: pd.DataFrame,
    *,
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    cfg = thresholds.get("starter_coverage", {})
    active_map_set = set(_resolve_v2_active_map_pool(thresholds))

    required_source_cols = {GROUP_COL, "team_role", "candidate_map"}
    if not required_source_cols.issubset(set(source_df.columns)):
        return (
            [
                _format_gate_violation(
                    "starter_coverage",
                    "source_columns",
                    sorted(required_source_cols - set(source_df.columns)),
                    "present",
                )
            ],
            {"enabled": True},
        )

    source_work = source_df.copy()
    source_work["_candidate_map_norm"] = _normalized_candidate_map(source_work["candidate_map"])
    source_work = source_work.loc[
        source_work["_candidate_map_norm"].isin(active_map_set) & source_work["team_role"].notna()
    ].copy()

    # Bo1 matches have no team pick (the sole map is left over) and are excluded
    # from team-pick target frames (build_target_frame). Exclude them from the
    # starter-coverage denominator too, so the gate measures the pick-eligible
    # (Bo3/Bo5) population rather than flagging correctly-dropped Bo1 groups.
    if "best_of" in source_work.columns:
        source_work = source_work.loc[source_work["best_of"] != 1].copy()

    source_groups = (
        source_work[[GROUP_COL, "team_role"]]
        .drop_duplicates()
        .assign(_covered=False)
    )
    source_group_count = int(len(source_groups))

    target_groups = target_df[[GROUP_COL, "team_role"]].drop_duplicates() if not target_df.empty else pd.DataFrame(
        columns=[GROUP_COL, "team_role"]
    )
    covered_group_count = int(len(target_groups))
    group_coverage_rate = float(covered_group_count / source_group_count) if source_group_count else 1.0

    starting_team_id_rate = (
        float(target_df["starting_team_hltv_id"].notna().mean())
        if "starting_team_hltv_id" in target_df.columns and len(target_df)
        else 0.0
    )
    starting_team_side_rate = (
        float(target_df["starting_team_side"].notna().mean())
        if "starting_team_side" in target_df.columns and len(target_df)
        else 0.0
    )

    missing_group_count = max(source_group_count - covered_group_count, 0)
    metrics = {
        "enabled": True,
        "source_group_count": source_group_count,
        "covered_group_count": covered_group_count,
        "missing_group_count": missing_group_count,
        "group_coverage_rate": group_coverage_rate,
        "min_group_coverage_rate": float(cfg.get("min_group_coverage_rate", 0.98)),
        "starting_team_hltv_id_coverage_rate": starting_team_id_rate,
        "min_starting_team_hltv_id_coverage_rate": float(
            cfg.get("min_starting_team_hltv_id_coverage_rate", 0.98)
        ),
        "starting_team_side_coverage_rate": starting_team_side_rate,
        "min_starting_team_side_coverage_rate": float(cfg.get("min_starting_team_side_coverage_rate", 0.98)),
    }

    violations: List[str] = []
    if group_coverage_rate < metrics["min_group_coverage_rate"]:
        violations.append(
            _format_gate_violation(
                "starter_coverage",
                "group_coverage_rate",
                round(group_coverage_rate, 6),
                metrics["min_group_coverage_rate"],
                details=f"missing_groups={missing_group_count} source_groups={source_group_count}",
            )
        )
    if starting_team_id_rate < metrics["min_starting_team_hltv_id_coverage_rate"]:
        violations.append(
            _format_gate_violation(
                "starter_coverage",
                "starting_team_hltv_id_coverage_rate",
                round(starting_team_id_rate, 6),
                metrics["min_starting_team_hltv_id_coverage_rate"],
            )
        )
    if starting_team_side_rate < metrics["min_starting_team_side_coverage_rate"]:
        violations.append(
            _format_gate_violation(
                "starter_coverage",
                "starting_team_side_coverage_rate",
                round(starting_team_side_rate, 6),
                metrics["min_starting_team_side_coverage_rate"],
            )
        )
    return violations, metrics


def evaluate_leftover_completeness_gate(
    source_df: pd.DataFrame,
    target_df: pd.DataFrame,
    *,
    label_col: str,
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    cfg = thresholds.get("leftover_completeness", {})
    active_map_set = set(_resolve_v2_active_map_pool(thresholds))

    required_source_cols = {GROUP_COL, "candidate_map"}
    if not required_source_cols.issubset(set(source_df.columns)):
        return (
            [
                _format_gate_violation(
                    "leftover_completeness",
                    "source_columns",
                    sorted(required_source_cols - set(source_df.columns)),
                    "present",
                )
            ],
            {"enabled": True},
        )

    source_work = source_df.copy()
    source_work["_candidate_map_norm"] = _normalized_candidate_map(source_work["candidate_map"])
    source_match_count = int(source_work.loc[source_work["_candidate_map_norm"].isin(active_map_set), GROUP_COL].nunique())

    if target_df.empty:
        target_match_count = 0
        group_sizes = pd.Series(dtype=int)
        positive_counts = pd.Series(dtype=int)
    else:
        target_match_count = int(target_df[GROUP_COL].nunique())
        group_sizes = target_df.groupby(GROUP_COL)[label_col].size()
        positive_counts = target_df.groupby(GROUP_COL)[label_col].sum().astype(int)

    expected_rows_per_match = int(cfg.get("expected_rows_per_match", len(active_map_set)))
    incomplete_match_count = int((group_sizes != expected_rows_per_match).sum()) if len(group_sizes) else 0
    zero_positive_match_count = int((positive_counts == 0).sum()) if len(positive_counts) else 0
    multi_positive_match_count = int((positive_counts > 1).sum()) if len(positive_counts) else 0
    match_coverage_rate = float(target_match_count / source_match_count) if source_match_count else 1.0
    incomplete_match_rate = float(incomplete_match_count / target_match_count) if target_match_count else 0.0

    metrics = {
        "enabled": True,
        "source_match_count": source_match_count,
        "covered_match_count": target_match_count,
        "missing_match_count": max(source_match_count - target_match_count, 0),
        "match_coverage_rate": match_coverage_rate,
        "min_match_coverage_rate": float(cfg.get("min_match_coverage_rate", 0.98)),
        "expected_rows_per_match": expected_rows_per_match,
        "incomplete_match_count": incomplete_match_count,
        "incomplete_match_rate": incomplete_match_rate,
        "max_incomplete_match_rate": float(cfg.get("max_incomplete_match_rate", 0.0)),
        "zero_positive_match_count": zero_positive_match_count,
        "multi_positive_match_count": multi_positive_match_count,
    }

    violations: List[str] = []
    if match_coverage_rate < metrics["min_match_coverage_rate"]:
        violations.append(
            _format_gate_violation(
                "leftover_completeness",
                "match_coverage_rate",
                round(match_coverage_rate, 6),
                metrics["min_match_coverage_rate"],
                details=f"missing_matches={metrics['missing_match_count']} source_matches={source_match_count}",
            )
        )
    if incomplete_match_rate > metrics["max_incomplete_match_rate"]:
        violations.append(
            _format_gate_violation(
                "leftover_completeness",
                "incomplete_match_rate",
                round(incomplete_match_rate, 6),
                metrics["max_incomplete_match_rate"],
                details=f"incomplete_matches={incomplete_match_count} expected_rows_per_match={expected_rows_per_match}",
            )
        )
    return violations, metrics


def resolve_target_slice_dimensions(target_name: str, prediction_rows: pd.DataFrame) -> Dict[str, str]:
    dimensions: Dict[str, str] = {}
    if target_name in V2_TEAM_PICK_TARGETS and "team_role" in prediction_rows.columns:
        dimensions["team_role"] = "team_role"
    if target_name == "team_pick_ordered_v2" and "starting_team_side" in prediction_rows.columns:
        dimensions["starting_team_side"] = "starting_team_side"
        prediction_rows["starter_alignment"] = np.where(
            prediction_rows["team_role"].astype("string") == prediction_rows["starting_team_side"].astype("string"),
            "starter_team",
            "other_team",
        )
        dimensions["starter_alignment"] = "starter_alignment"
    if target_name == "leftover_v2":
        prediction_rows["leftover_outcome"] = np.where(
            prediction_rows["y_true"].astype(int) == 1,
            "leftover_yes",
            "leftover_no",
        )
        dimensions["leftover_outcome"] = "leftover_outcome"
    return dimensions


_FOLD_PREDICTION_FILL_COLS: Tuple[str, ...] = (
    "best_of",
    "match_format",
    "candidate_map",
    "x_rank_asof",
    "y_rank_asof",
    "team_role",
    "starting_team_side",
)


def build_fold_prediction_frame(
    test_df: pd.DataFrame,
    *,
    target_spec: TargetSpec,
    target_name: str,
    test_prob: np.ndarray,
    fold_index: int,
) -> pd.DataFrame:
    """Build one fold's prediction rows by subsetting the needed source
    columns FIRST and copying only those, instead of copying the full ~100-column
    fold frame and then subsetting down to ~a dozen columns.

    The output is byte-for-byte the same frame the previous inline construction
    produced: the intermediate column order is irrelevant because the returned
    frame is an explicit ordered projection, the missing-column NaN fill fires for
    exactly the same absent columns, and ``resolve_target_slice_dimensions`` still
    derives (and appends) the same slice-dimension columns on an independent copy.
    """
    source_cols: List[str] = []
    for col in (GROUP_COL, TIME_COL, target_spec.label_col, *_FOLD_PREDICTION_FILL_COLS):
        if col in test_df.columns and col not in source_cols:
            source_cols.append(col)
    pred_df = test_df.loc[:, source_cols].copy()
    pred_df["y_true"] = pred_df[target_spec.label_col].astype(int)
    pred_df["y_prob"] = test_prob
    pred_df["fold_index"] = int(fold_index)
    for col in _FOLD_PREDICTION_FILL_COLS:
        if col not in pred_df.columns:
            pred_df[col] = np.nan
    slice_dimension_map = resolve_target_slice_dimensions(target_name, pred_df)
    return pred_df[
        [
            GROUP_COL,
            TIME_COL,
            "best_of",
            "match_format",
            "candidate_map",
            "x_rank_asof",
            "y_rank_asof",
            "team_role",
            "starting_team_side",
            "y_true",
            "y_prob",
            "fold_index",
            *[col_name for col_name in slice_dimension_map.values() if col_name not in {"team_role", "starting_team_side"}],
        ]
    ].copy()


def run_global_data_quality_gates(
    df_all: pd.DataFrame,
    db_url: str,
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    all_violations: List[str] = []
    metrics: Dict[str, Any] = {}

    freshness_violations, freshness_metrics = evaluate_freshness_gate(df_all, thresholds)
    all_violations.extend(freshness_violations)
    metrics["freshness"] = freshness_metrics

    null_violations, null_metrics = evaluate_null_rate_gate(df_all, thresholds)
    all_violations.extend(null_violations)
    metrics["null_rates"] = null_metrics

    vocab_profile = load_veto_action_profile(db_url)
    vocab_violations, vocab_metrics = evaluate_veto_action_vocabulary_gate(vocab_profile, thresholds)
    all_violations.extend(vocab_violations)
    metrics["veto_action_vocabulary"] = vocab_metrics

    veto_format_audit = load_veto_format_audit_profile(db_url)
    audit_violations, audit_metrics = evaluate_veto_format_eligibility_gate(veto_format_audit, thresholds)
    all_violations.extend(audit_violations)
    metrics["veto_format_eligibility"] = audit_metrics

    return all_violations, metrics


def run_target_data_quality_gates(
    source_df: pd.DataFrame,
    target_df: pd.DataFrame,
    split: SplitData,
    target_spec: TargetSpec,
    thresholds: Dict[str, Any],
) -> Tuple[List[str], Dict[str, Any]]:
    drift_violations, drift_metrics = evaluate_category_drift_gate(split.train_df, split.test_df, thresholds)
    all_violations = list(drift_violations)
    metrics: Dict[str, Any] = {"category_drift": drift_metrics}

    v2_pool_violations, v2_pool_metrics = evaluate_v2_active_pool_gate(
        target_df,
        target_name=target_spec.name,
        thresholds=thresholds,
    )
    if v2_pool_metrics.get("enabled"):
        all_violations.extend(v2_pool_violations)
        metrics["v2_active_pool"] = v2_pool_metrics

    if target_spec.mode == "group_multiclass":
        train_violations, train_metrics = evaluate_group_label_integrity_gate(
            split.train_df,
            label_col=target_spec.label_col,
            group_cols=target_spec.group_cols,
            thresholds=thresholds,
        )
        test_violations, test_metrics = evaluate_group_label_integrity_gate(
            split.test_df,
            label_col=target_spec.label_col,
            group_cols=target_spec.group_cols,
            thresholds=thresholds,
        )
        all_violations.extend(train_violations)
        all_violations.extend(test_violations)
        metrics["group_label_integrity"] = {
            "train": train_metrics,
            "test": test_metrics,
        }

    if target_spec.name == "team_pick_ordered_v2":
        starter_violations, starter_metrics = evaluate_starter_coverage_gate(
            source_df,
            target_df,
            thresholds=thresholds,
        )
        all_violations.extend(starter_violations)
        metrics["starter_coverage"] = starter_metrics

    if target_spec.name == "leftover_v2":
        leftover_violations, leftover_metrics = evaluate_leftover_completeness_gate(
            source_df,
            target_df,
            label_col=target_spec.label_col,
            thresholds=thresholds,
        )
        all_violations.extend(leftover_violations)
        metrics["leftover_completeness"] = leftover_metrics

    return all_violations, metrics


def raise_on_data_quality_violations(
    violations: Sequence[str],
    scope: str,
) -> None:
    if not violations:
        return

    violation_text = "\n".join(f"- {v}" for v in violations)
    LOGGER.error("Data quality gates failed for %s: %d violation(s).", scope, len(violations))
    raise DataQualityGateError(
        f"Data quality gates failed for {scope}. Training aborted.\n{violation_text}"
    )


def validate_args(args: argparse.Namespace, targets: Sequence[str], models: Sequence[str]) -> None:
    try:
        resolution = resolve_workload_db_access(
            workload="train",
            explicit_db_url=args.db_url,
            explicit_expected_role=getattr(args, "db_expected_role", None),
            allow_legacy_env=bool(getattr(args, "allow_legacy_db_env", False)),
        )
    except SecretAccessError as exc:
        raise ValueError(f"[{exc.code}] {exc.message}") from exc
    args.db_url = resolution.db_url
    args.db_expected_role = resolution.expected_role

    if args.test_fraction <= 0 or args.test_fraction >= 1:
        raise ValueError("--test-fraction must be between 0 and 1.")
    if args.backtest_train_window_matches < 1:
        raise ValueError("--backtest-train-window-matches must be >= 1.")
    if args.backtest_test_window_matches < 1:
        raise ValueError("--backtest-test-window-matches must be >= 1.")
    if args.backtest_stride_matches < 1:
        raise ValueError("--backtest-stride-matches must be >= 1.")
    if args.backtest_min_train_matches < 1:
        raise ValueError("--backtest-min-train-matches must be >= 1.")
    if args.backtest_min_test_matches < 1:
        raise ValueError("--backtest-min-test-matches must be >= 1.")
    if args.slice_min_samples < 1:
        raise ValueError("--slice-min-samples must be >= 1.")
    if args.calibration_bins < 2:
        raise ValueError("--calibration-bins must be >= 2.")
    if args.ordered_active_map_lookback_days < 1:
        raise ValueError("--ordered-active-map-lookback-days must be >= 1.")
    if args.ordered_baseline_laplace_alpha <= 0:
        raise ValueError("--ordered-baseline-laplace-alpha must be > 0.")
    if not targets:
        raise ValueError("No targets requested.")
    unknown_targets = [t for t in targets if t not in TARGET_SPECS]
    if unknown_targets:
        raise ValueError(f"Unsupported targets: {unknown_targets}")
    if not models:
        raise ValueError("No models requested.")
    ordered_dedicated_targets = {"ordered_matrix", ORDERED_V2_TARGET}
    if any(target in ordered_dedicated_targets for target in targets) and len(targets) > 1 and args.train_view == DEFAULT_VIEW:
        raise ValueError(
            "ordered_matrix and ordered_v2 use dedicated ordered training views and should be trained in separate runs, "
            f"or with an explicit --train-view override (default mixed view={DEFAULT_VIEW!r} is incompatible)."
        )
    target_specific_defaults = {target for target in targets if target in DEFAULT_TARGET_SPECIFIC_TRAINING_VIEWS}
    if len(target_specific_defaults) > 1 and args.train_view == DEFAULT_VIEW:
        joined_targets = ", ".join(sorted(target_specific_defaults))
        raise ValueError(
            "The requested targets do not share a single default training view. "
            f"Train each target in a separate run, or pass an explicit --train-view/--scoring-function-name pair. "
            f"Incompatible default-view targets: {joined_targets}."
        )
    if not Path(args.scoring_sql_path).exists():
        raise FileNotFoundError(f"--scoring-sql-path does not exist: {args.scoring_sql_path}")
    if not str(args.scoring_function_name).strip():
        raise ValueError("--scoring-function-name must be a non-empty SQL function name.")


def resolve_runtime_training_artifacts(
    requested_targets: Sequence[str],
    train_view: str,
    scoring_function_name: str,
    scoring_sql_path: str,
) -> Tuple[str, str, str]:
    if len(requested_targets) != 1:
        return train_view, scoring_function_name, scoring_sql_path

    target_name = requested_targets[0]
    resolved_view = train_view
    resolved_function = scoring_function_name
    resolved_sql_path = scoring_sql_path

    runtime_defaults = TARGET_RUNTIME_DEFAULTS.get(target_name)
    if runtime_defaults:
        if train_view == DEFAULT_VIEW:
            resolved_view = str(runtime_defaults["train_view"])
        if scoring_function_name == SCORING_FUNCTION_NAME:
            resolved_function = str(runtime_defaults["scoring_function_name"])
        if scoring_sql_path == DEFAULT_SCORING_SQL_PATH:
            resolved_sql_path = str(runtime_defaults["scoring_sql_path"])

    return resolved_view, resolved_function, resolved_sql_path


def resolve_runtime_train_view_and_scoring_function(
    requested_targets: Sequence[str],
    train_view: str,
    scoring_function_name: str,
) -> Tuple[str, str]:
    resolved_view, resolved_function, _ = resolve_runtime_training_artifacts(
        requested_targets=requested_targets,
        train_view=train_view,
        scoring_function_name=scoring_function_name,
        scoring_sql_path=DEFAULT_SCORING_SQL_PATH,
    )
    return resolved_view, resolved_function


def build_missing_train_view_error(train_view: str) -> str:
    lines = [
        f"Training relation {train_view!r} does not exist in the connected database.",
        "Deploy or refresh SQL artifacts before training. Expected execution order:",
        "1) map_prediction_model/00_source_data_profile.sql",
        "2) map_prediction_model/01_feature_helpers.sql",
        "3) map_prediction_model/02_map1_training_features.sql",
        "4) map_prediction_model/03_upcoming_match_scoring_function.sql",
        "5) map_prediction_model/04_map_targets_training_features.sql",
        "6) map_prediction_model/05_map_prediction_scoring_function_alias.sql",
    ]
    if train_view == DEFAULT_ORDERED_VIEW:
        lines.append(
            "ordered_matrix requires ordered artifacts from "
            "01_feature_helpers.sql + 04_map_targets_training_features.sql "
            "(and 05_map_prediction_scoring_function_alias.sql for ordered inference)."
        )
    if train_view == DEFAULT_ORDERED_V2_VIEW:
        lines.append(
            "ordered_v2 requires ordered-v2 prefix artifacts from "
            "01_feature_helpers.sql + 03_upcoming_match_scoring_function.sql + 04_map_targets_training_features.sql."
        )
    if train_view == DEFAULT_TARGET_SPECIFIC_TRAINING_VIEWS["team_pick_unordered_v2"]:
        lines.append(
            "team_pick_unordered_v2 requires v2 veto artifacts from "
            "01_feature_helpers.sql + 03_upcoming_match_scoring_function.sql + 04_map_targets_training_features.sql."
        )
    if train_view == DEFAULT_TARGET_SPECIFIC_TRAINING_VIEWS["team_pick_ordered_v2"]:
        lines.append(
            "team_pick_ordered_v2 requires ordered starter derivation plus v2 veto artifacts from "
            "01_feature_helpers.sql + 03_upcoming_match_scoring_function.sql + 04_map_targets_training_features.sql."
        )
    if train_view == DEFAULT_TARGET_SPECIFIC_TRAINING_VIEWS["leftover_v2"]:
        lines.append(
            "leftover_v2 requires trainable veto eligibility plus v2 leftover artifacts from "
            "01_feature_helpers.sql + 03_upcoming_match_scoring_function.sql + 04_map_targets_training_features.sql."
        )
    return "\n".join(lines)


def _finalize_training_frame(df: pd.DataFrame, *, source_name: str) -> pd.DataFrame:
    if df.empty:
        raise ValueError(f"No rows returned from {source_name}.")

    required = {GROUP_COL, TIME_COL, "candidate_map"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")

    df = df.copy()
    df[TIME_COL] = pd.to_datetime(df[TIME_COL], utc=False)
    df = df.loc[df[TIME_COL].notna()].copy()
    df = df.sort_values([TIME_COL, GROUP_COL, "candidate_map"]).reset_index(drop=True)
    if df.empty:
        raise ValueError(f"No non-null {TIME_COL!r} rows returned from {source_name}.")
    return df


def load_training_frame(
    db_url: str,
    train_view: str,
    *,
    training_frame_parquet: Optional[str] = None,
) -> pd.DataFrame:
    parquet_path = str(training_frame_parquet or "").strip()
    if parquet_path:
        path = Path(parquet_path).expanduser()
        if not path.exists():
            raise ValueError(f"Training parquet file not found: {path}")
        df = pd.read_parquet(path)
        return _finalize_training_frame(df, source_name=str(path.resolve()))

    sql = text(
        f"""
        SELECT *
        FROM {train_view}
        WHERE match_datetime IS NOT NULL
        ORDER BY match_datetime, match_key, candidate_map
        """
    )
    engine = create_engine(db_url)
    with engine.connect() as conn:
        relation_exists = conn.execute(
            text("SELECT to_regclass(:relation_name)"),
            {"relation_name": train_view},
        ).scalar_one_or_none()
        if relation_exists is None:
            raise ValueError(build_missing_train_view_error(train_view))
        df = pd.read_sql(sql, conn)

    return _finalize_training_frame(df, source_name=train_view)


def split_by_time(df: pd.DataFrame, test_fraction: float, min_test_matches: int) -> SplitData:
    match_meta = (
        df[[GROUP_COL, TIME_COL]]
        .drop_duplicates(subset=[GROUP_COL])
        .sort_values(TIME_COL)
        .reset_index(drop=True)
    )

    total_matches = len(match_meta)
    if total_matches < 50:
        raise ValueError(f"Too few matches ({total_matches}) for robust time split.")

    n_test = max(int(round(total_matches * test_fraction)), min_test_matches)
    n_test = min(n_test, total_matches - 1)
    if n_test < 1:
        raise ValueError("Invalid split; no test matches selected.")

    test_keys = set(match_meta.iloc[-n_test:][GROUP_COL].tolist())
    train_df = df.loc[~df[GROUP_COL].isin(test_keys)].copy()
    test_df = df.loc[df[GROUP_COL].isin(test_keys)].copy()

    if train_df.empty or test_df.empty:
        raise ValueError("Split produced empty train/test dataset.")

    return SplitData(train_df=train_df, test_df=test_df)


def prepare_features(df: pd.DataFrame, label_col: str, feature_columns: Sequence[str]) -> PreparedData:
    missing = [c for c in feature_columns if c not in df.columns]
    if missing:
        raise ValueError(f"Training frame is missing contract feature columns: {missing}")

    # ``.loc[:, cols]`` already yields an independent frame (verified:
    # parent in-place mutations do not leak into it) and the feature frame is only
    # ever read (column inference + sklearn fit/predict), so ``.copy()`` is dropped.
    X = df.loc[:, list(feature_columns)]

    categorical_columns, numeric_columns = infer_preprocessing_columns(
        X,
        forced_categorical_columns=DEFAULT_FORCED_CATEGORICAL_COLUMNS,
    )

    y = df[label_col].astype(int)

    return PreparedData(
        X=X,
        y=y,
        feature_columns=list(feature_columns),
        categorical_columns=categorical_columns,
        numeric_columns=numeric_columns,
    )


def resolve_feature_contract(
    training_df: pd.DataFrame,
    scoring_sql_path: Path,
    scoring_function_name: str,
) -> Tuple[List[ColumnSchema], List[str]]:
    schema = load_returns_table_schema(scoring_sql_path, function_name=scoring_function_name)
    schema_columns = [col.name for col in schema]

    missing = [col for col in schema_columns if col not in training_df.columns]
    if missing:
        raise ValueError(
            "Training view does not satisfy scoring schema parity. "
            f"Missing columns from training data: {missing}"
        )

    validate_dataframe_against_schema(
        training_df.loc[:, schema_columns],
        schema=schema,
        context="Training frame vs scoring SQL schema",
    )

    feature_cols = scoring_feature_columns(schema, excluded_columns=NON_FEATURE_COLUMNS)
    if not feature_cols:
        raise ValueError("Resolved empty feature contract from scoring SQL schema.")

    return list(schema), feature_cols


def build_feature_contract_metadata_hash(
    scoring_schema: Sequence[ColumnSchema],
    scoring_function_name: str,
    feature_columns: Sequence[str],
    excluded_non_feature_columns: Sequence[str],
) -> str:
    payload = {
        "source": "scoring_sql_returns_table",
        "function_name": scoring_function_name,
        "scoring_schema": [{"name": c.name, "sql_type": c.sql_type} for c in scoring_schema],
        "feature_columns": list(feature_columns),
        "excluded_non_feature_columns": list(excluded_non_feature_columns),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def write_model_metadata(model_path: Path, payload: Dict[str, Any]) -> Path:
    metadata_path = model_path.with_suffix(".metadata.json")
    with metadata_path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    return metadata_path


def build_training_data_window_payload(df: pd.DataFrame) -> Dict[str, Any]:
    parsed_time = pd.to_datetime(df[TIME_COL], errors="coerce", utc=True)
    valid_time = parsed_time.loc[parsed_time.notna()]
    return {
        "time_column": TIME_COL,
        "window_start_utc": None if valid_time.empty else valid_time.min().isoformat(),
        "window_end_utc": None if valid_time.empty else valid_time.max().isoformat(),
        "row_count": int(len(df)),
        "match_count": int(df[GROUP_COL].nunique()) if GROUP_COL in df.columns else None,
    }


def _load_model_hyperparameters(raw: str, *, requested_models: Sequence[str]) -> Dict[str, Dict[str, Any]]:
    normalized_raw = str(raw).strip()
    if not normalized_raw:
        return {}
    try:
        parsed = json.loads(normalized_raw)
    except json.JSONDecodeError as exc:
        raise ValueError("--model-hyperparams-json must be a JSON object keyed by model name.") from exc
    if parsed is None:
        return {}
    if not isinstance(parsed, dict):
        raise ValueError("--model-hyperparams-json must be a JSON object keyed by model name.")

    requested = {str(model) for model in requested_models}
    unknown_models = [str(model_name) for model_name in parsed.keys() if str(model_name) not in requested]
    if unknown_models:
        raise ValueError(
            "--model-hyperparams-json contains models not requested in --models: "
            f"{sorted(unknown_models)}"
        )

    resolved: Dict[str, Dict[str, Any]] = {}
    for model_name, params in parsed.items():
        if params is None:
            resolved[str(model_name)] = {}
            continue
        if not isinstance(params, dict):
            raise ValueError(
                f"--model-hyperparams-json entry for model {model_name!r} must be a JSON object of overrides."
            )
        resolved[str(model_name)] = dict(params)
    return resolved


def resolve_model_hyperparameters(
    model_name: str,
    *,
    random_state: int,
    model_hyperparameters: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    if model_name not in MODEL_DEFAULT_HYPERPARAMETERS:
        raise ValueError(f"Unsupported model: {model_name}")
    resolved = dict(MODEL_DEFAULT_HYPERPARAMETERS[model_name])
    if model_hyperparameters:
        resolved.update(dict(model_hyperparameters))
    resolved["random_state"] = random_state
    return resolved


def _build_logit_estimator(hyperparameters: Mapping[str, Any]) -> Any:
    return LogisticRegression(**dict(hyperparameters))


def _build_rf_estimator(hyperparameters: Mapping[str, Any]) -> Any:
    return RandomForestClassifier(**dict(hyperparameters))


def _build_gbt_estimator(hyperparameters: Mapping[str, Any]) -> Any:
    return HistGradientBoostingClassifier(**dict(hyperparameters))


MODEL_ESTIMATOR_BUILDERS: Dict[str, Callable[[Mapping[str, Any]], Any]] = {
    "logit": _build_logit_estimator,
    "rf": _build_rf_estimator,
    "gbt": _build_gbt_estimator,
}


def build_match_aware_calibration_splits(
    groups: Sequence[Any],
    n_splits: int,
) -> List[Tuple[np.ndarray, np.ndarray]]:
    """Build a MATCH-AWARE, time-ordered expanding-window CV for
    CalibratedClassifierCV, mimicking TimeSeriesSplit's shape but snapping every
    fold boundary to a match boundary so no match ever straddles a fold.

    ``groups`` is the per-row match grouping (GROUP_COL / match_key) of the training
    frame, in the same row order as X/y. The frame is loaded ORDER BY match_datetime,
    so contiguous runs of identical group values are whole matches in time order; we
    partition the ORDERED, DE-DUPLICATED match sequence into ``n_splits + 1``
    contiguous match-blocks and emit, for fold ``i`` (1..n_splits): train = all rows
    of match-blocks 0..i-1, calib = all rows of match-block i. Every split point lies
    strictly between two matches, so a match's rows are never partly in the
    base-train portion and partly in the calibration portion of any fold.

    Returns a list of (train_idx, calib_idx) int64 arrays suitable for passing as
    ``cv=`` to CalibratedClassifierCV (a precomputed iterable of index pairs).
    """
    group_arr = np.asarray(list(groups), dtype=object)
    n_rows = group_arr.shape[0]
    if n_rows == 0:
        raise ValueError("Cannot build calibration splits over an empty group array.")
    if n_splits < 2:
        raise ValueError(f"n_splits must be >= 2 for calibration CV, got {n_splits}.")

    # Identify contiguous runs of identical group values (= individual matches in the
    # time-ordered frame). Each run is (start_row, stop_row_exclusive).
    # Vectorize the boundary scan. np.flatnonzero over the shifted
    # inequality yields exactly the row indices ``i`` where group_arr[i] differs
    # from group_arr[i - 1] (the +1 realigns the diff to the later element),
    # bit-identically to the former ``for i in range(1, n_rows)`` loop.
    change_points = (np.flatnonzero(group_arr[1:] != group_arr[:-1]) + 1).tolist()
    run_starts: List[int] = [0, *change_points, n_rows]
    match_blocks: List[Tuple[int, int]] = [
        (run_starts[i], run_starts[i + 1]) for i in range(len(run_starts) - 1)
    ]
    n_matches = len(match_blocks)

    # Need at least one match per fold-block plus a final calibration block.
    if n_matches < n_splits + 1:
        raise ValueError(
            f"Need at least n_splits + 1 = {n_splits + 1} matches to build a "
            f"match-aware calibration CV, got {n_matches}."
        )

    # Partition the ordered match sequence into n_splits + 1 nearly-equal contiguous
    # match-blocks, mirroring TimeSeriesSplit's expanding-window fold sizing (which
    # divides into n_splits + 1 chunks). Boundaries are match indices, so they always
    # fall between matches -> rows never straddle.
    n_chunks = n_splits + 1
    bounds = np.linspace(0, n_matches, n_chunks + 1).astype(int)
    # Guarantee strictly increasing chunk boundaries (each chunk gets >= 1 match).
    for k in range(1, len(bounds)):
        if bounds[k] <= bounds[k - 1]:
            bounds[k] = bounds[k - 1] + 1
    if bounds[-1] != n_matches:
        # If rounding pushed the last boundary past n_matches, clamp and rebalance.
        bounds[-1] = n_matches

    def _rows_for_match_range(m_start: int, m_stop: int) -> np.ndarray:
        if m_stop <= m_start:
            return np.empty(0, dtype=np.int64)
        row_start = match_blocks[m_start][0]
        row_stop = match_blocks[m_stop - 1][1]
        return np.arange(row_start, row_stop, dtype=np.int64)

    splits: List[Tuple[np.ndarray, np.ndarray]] = []
    for i in range(1, n_chunks):
        train_idx = _rows_for_match_range(0, bounds[i])
        calib_idx = _rows_for_match_range(bounds[i], bounds[i + 1])
        if train_idx.size == 0 or calib_idx.size == 0:
            raise ValueError(
                "Match-aware calibration split produced an empty fold; "
                "increase data size or decrease n_splits."
            )
        splits.append((train_idx, calib_idx))
    return splits


def resolve_calibration_groups(df: pd.DataFrame) -> Optional[np.ndarray]:
    """Extract the per-row match grouping (GROUP_COL) used to build a
    match-aware calibration CV. Returns the group values in frame row order so they
    align positionally with prepare_features' X/y. Returns None if the column is
    absent so the caller falls back to a plain TimeSeriesSplit rather than failing.
    """
    if GROUP_COL not in df.columns:
        return None
    return df[GROUP_COL].to_numpy()


def build_pipeline(
    model_name: str,
    categorical_columns: Sequence[str],
    numeric_columns: Sequence[str],
    random_state: int,
    model_hyperparameters: Optional[Mapping[str, Any]] = None,
    calibrate: bool = False,
    calibration_groups: Optional[Sequence[Any]] = None,
) -> Any:
    preprocessor = build_preprocessor(
        categorical_columns=categorical_columns,
        numeric_columns=numeric_columns,
    )

    if model_name not in MODEL_ESTIMATOR_BUILDERS:
        raise ValueError(f"Unsupported model: {model_name}")
    resolved_hyperparameters = resolve_model_hyperparameters(
        model_name,
        random_state=random_state,
        model_hyperparameters=model_hyperparameters,
    )
    try:
        estimator = MODEL_ESTIMATOR_BUILDERS[model_name](resolved_hyperparameters)
    except TypeError as exc:
        raise ValueError(
            f"Invalid hyperparameters for model {model_name!r}: {dict(model_hyperparameters or {})}"
        ) from exc

    steps: List[Tuple[str, Any]] = [("pre", preprocessor)]
    if model_name == "gbt":
        steps.append(("dense", FunctionTransformer(_densify_matrix, validate=False)))
    steps.append(("clf", estimator))
    pipeline = Pipeline(steps=steps)
    if calibrate:
        # Wrap the FULL preprocessing+estimator pipeline in a
        # time-aware CalibratedClassifierCV so calibrated predict_proba is
        # guaranteed by construction for ANY winning binary model (logit/rf with
        # class_weight='balanced', or gbt) and flows through inference unchanged
        # (the served artifact still exposes predict_proba).
        #
        # CV choice: when the per-row match grouping is provided (the production
        # path threads it from train_and_evaluate / train_full_model), we build a
        # MATCH-AWARE expanding-window split so no match straddles a fold (zero
        # intra-match leakage into the calibrator). Otherwise we fall back to a plain
        # TimeSeriesSplit over the time-ordered rows, which is still leakage-safe in
        # time but may cut inside a match (de-minimis intra-match leakage).
        #
        # sample_weight (when a non-uniform regime is used) still routes via the
        # existing 'clf__sample_weight' fit param: CalibratedClassifierCV forwards
        # **fit_params to the wrapped pipeline, which dispatches to the clf step.
        if calibration_groups is not None:
            cv: Any = build_match_aware_calibration_splits(
                calibration_groups, n_splits=CALIBRATION_CV_SPLITS
            )
        else:
            cv = TimeSeriesSplit(n_splits=CALIBRATION_CV_SPLITS)
        return CalibratedClassifierCV(
            estimator=pipeline,
            method=CALIBRATION_METHOD,
            cv=cv,
            ensemble=True,
        )
    return pipeline


def resolve_sample_weighting_regime(raw: Optional[str]) -> str:
    normalized = SAMPLE_WEIGHTING_UNIFORM if raw is None else str(raw).strip().lower()
    if not normalized:
        normalized = SAMPLE_WEIGHTING_UNIFORM
    if normalized not in SAMPLE_WEIGHTING_CHOICES:
        raise ValueError(
            f"Unsupported sample weighting regime: {raw!r}. Supported values: {list(SAMPLE_WEIGHTING_CHOICES)}"
        )
    return normalized


def compute_sample_weights(df: pd.DataFrame, *, regime: Optional[str]) -> Optional[np.ndarray]:
    resolved_regime = resolve_sample_weighting_regime(regime)
    if resolved_regime == SAMPLE_WEIGHTING_UNIFORM:
        return None

    if "best_of" not in df.columns:
        raise ValueError("sample weighting regime 'balanced_best_of' requires a best_of column in the training frame.")

    best_of = pd.to_numeric(df["best_of"], errors="coerce")
    if best_of.isna().any():
        raise ValueError("sample weighting regime 'balanced_best_of' requires non-null numeric best_of values.")

    counts = best_of.value_counts(dropna=False)
    if counts.empty:
        raise ValueError("sample weighting regime 'balanced_best_of' requires at least one training row.")

    total_rows = float(len(best_of))
    distinct_groups = float(len(counts))
    per_group_weights = {
        float(group): total_rows / (distinct_groups * float(count))
        for group, count in counts.items()
    }
    weights = best_of.astype(float).map(per_group_weights)
    if weights.isna().any():
        raise ValueError("sample weighting regime 'balanced_best_of' failed to resolve weights for all rows.")
    return weights.to_numpy(dtype=float)


def fit_pipeline(pipeline: Pipeline, X: Any, y: Any, sample_weight: Optional[np.ndarray]) -> None:
    fit_kwargs: Dict[str, Any] = {}
    if sample_weight is not None:
        fit_kwargs["clf__sample_weight"] = sample_weight
    pipeline.fit(X, y, **fit_kwargs)


def _validate_group_columns(df: pd.DataFrame, group_cols: Sequence[str]) -> Tuple[str, ...]:
    normalized = tuple(str(col) for col in group_cols)
    if not normalized:
        raise ValueError("group_cols must not be empty for grouped multiclass normalization/evaluation.")
    missing = [col for col in normalized if col not in df.columns]
    if missing:
        raise ValueError(f"Missing group columns in dataframe: {missing}")
    return normalized


def _groupby_keys(df: pd.DataFrame, group_cols: Sequence[str]) -> Any:
    resolved = _validate_group_columns(df, group_cols)
    if len(resolved) == 1:
        return df[resolved[0]]
    return [df[col] for col in resolved]


def _resolve_shared_grouper(sample: pd.Series, group_keys: Any) -> Any:
    """Build the pandas grouping object a single time so it can be
    reused across multiple ``.groupby(...).transform(...)`` passes over different
    (but index-aligned) value Series, avoiding repeated key factorization.

    Returns the internal ``BaseGrouper`` (pandas >= 2.2 exposes it as ``_grouper``;
    older releases as the now-deprecated ``grouper`` attribute). Grouping any
    aligned Series by this object yields the identical partition/dropna behaviour
    as grouping by ``group_keys`` directly.
    """
    # NOTE: ``_grouper``/``grouper`` are PRIVATE pandas GroupBy attributes, not
    # public API -- there is no supported way to extract a reusable BaseGrouper
    # from a GroupBy object as of pandas 2.3. Verified on pandas 2.2-2.3.x
    # (pinned pandas==2.3.3 in requirements.txt, matching the installed
    # interpreter this was tested against). Both attributes resolve to the same
    # underlying object on 2.2-2.3, so the fallback below is currently inert.
    # TODO: revisit if pandas 3.x renames the grouper internals.
    gb = sample.groupby(group_keys)
    grouper = getattr(gb, "_grouper", None)
    if grouper is None:  # pragma: no cover - pandas < 2.2 fallback
        grouper = gb.grouper
    return grouper


def normalize_group_probabilities(
    df: pd.DataFrame,
    raw_positive_prob: np.ndarray,
    group_cols: Sequence[str],
    availability_mask_col: Optional[str] = None,
) -> np.ndarray:
    out = pd.Series(raw_positive_prob, index=df.index, dtype=float).clip(lower=0.0)
    group_keys = _groupby_keys(df, group_cols)
    # Factorize the grouping ONCE and reuse the resulting grouper for
    # every count/sum/renorm pass, instead of re-factorizing group_keys on each of
    # the 3-4 groupby calls. All value Series below share df.index, so the same
    # grouper aligns positionally; the result is bit-identical to grouping by
    # group_keys directly (same partition, same dropna semantics).
    grouper = _resolve_shared_grouper(out, group_keys)
    group_cnt = out.groupby(grouper).transform("count").astype(float)

    if availability_mask_col:
        if availability_mask_col not in df.columns:
            raise ValueError(f"Missing availability mask column: {availability_mask_col}")
        availability = df[availability_mask_col].fillna(0).astype(float).clip(lower=0.0, upper=1.0)
        out = out * availability
        available_count = availability.groupby(grouper).transform("sum")
    else:
        availability = None
        available_count = None

    group_sum = out.groupby(grouper).transform("sum")
    if availability is not None and available_count is not None:
        safe = np.where(
            group_sum.to_numpy() > 0.0,
            out.to_numpy() / group_sum.to_numpy(),
            np.where(
                available_count.to_numpy() > 0.0,
                availability.to_numpy() / available_count.to_numpy(),
                1.0 / group_cnt.to_numpy(),
            ),
        )
    else:
        safe = np.where(group_sum.to_numpy() > 0.0, out.to_numpy() / group_sum.to_numpy(), 1.0 / group_cnt.to_numpy())

    safe_series = pd.Series(safe, index=df.index)
    renorm_sum = safe_series.groupby(grouper).transform("sum")
    safe_series = safe_series / renorm_sum

    return safe_series.to_numpy()


def resolve_group_multiclass_availability_mask_col(target_spec: TargetSpec, df: pd.DataFrame) -> Optional[str]:
    if target_spec.name == ORDERED_V2_TARGET and "is_candidate_available" in df.columns:
        return "is_candidate_available"
    return None


def _normalized_candidate_map(series: pd.Series) -> pd.Series:
    return series.astype("string").fillna("").str.strip().str.lower()


# Cache H10 (reverted): the former ``_normalized_candidate_map_cached`` memoized
# the normalized Series into ``df.attrs``. pandas propagates ``.attrs`` across
# ``.loc``/``.copy`` onto per-fold prediction frames, and ``pd.concat``'s
# ``__finalize__`` compares those ``.attrs`` dicts for equality — comparing two
# cached Series with mismatched fold index labels raises
# ``ValueError: Can only compare identically-labeled Series objects`` and crashed
# the multi-fold backtest concat in ``run_backtest_phase``. Storing a
# pandas/numpy object in ``df.attrs`` is an inherent footgun, so H10 (a cheap
# 3-op string transform on eval/baseline paths only) is reverted to direct
# ``_normalized_candidate_map(df["candidate_map"])`` calls at every call site.


def resolve_ordered_active_map_pool(
    train_df: pd.DataFrame,
    *,
    label_col: str,
    lookback_days: int,
) -> Tuple[set[str], Dict[str, Any]]:
    if "candidate_map" not in train_df.columns:
        raise ValueError("Ordered active-map pool resolution requires 'candidate_map'.")
    if TIME_COL not in train_df.columns:
        raise ValueError(f"Ordered active-map pool resolution requires '{TIME_COL}'.")
    if label_col not in train_df.columns:
        raise ValueError(f"Ordered active-map pool resolution requires '{label_col}'.")

    time_series = pd.to_datetime(train_df[TIME_COL], utc=False, errors="coerce")
    latest_time = time_series.max()
    if pd.isna(latest_time):
        raise ValueError("Ordered active-map pool resolution failed: train frame has no valid timestamps.")

    cutoff = latest_time - pd.Timedelta(days=int(lookback_days))
    map_series = _normalized_candidate_map(train_df["candidate_map"])
    positive_mask = train_df[label_col].astype(int) == 1
    recent_mask = positive_mask & (time_series >= cutoff)

    active_maps = set(map_series.loc[recent_mask].tolist())
    active_maps.discard("")
    if not active_maps:
        active_maps = set(map_series.loc[positive_mask].tolist())
        active_maps.discard("")

    metrics = {
        "lookback_days": int(lookback_days),
        "latest_train_time": str(latest_time),
        "lookback_cutoff_time": str(cutoff),
        "active_map_count": int(len(active_maps)),
        "active_maps": sorted(active_maps),
    }
    return active_maps, metrics


def filter_group_multiclass_frame_to_active_maps(
    df: pd.DataFrame,
    *,
    active_maps: set[str],
    label_col: str,
    group_cols: Sequence[str],
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    if not active_maps:
        raise ValueError("Active map pool is empty; cannot filter grouped multiclass frame.")
    resolved_group_cols = _validate_group_columns(df, group_cols)

    work = df.copy()
    work["_candidate_map_norm"] = _normalized_candidate_map(work["candidate_map"])
    work["_is_active_map"] = work["_candidate_map_norm"].isin(active_maps)
    work["_is_positive_active"] = ((work[label_col].astype(int) == 1) & work["_is_active_map"]).astype(int)
    work["_positive_active_sum"] = work.groupby(list(resolved_group_cols), dropna=False)["_is_positive_active"].transform(
        "sum"
    )
    work["_group_is_valid_after_filter"] = work["_positive_active_sum"] == 1

    filtered = work.loc[work["_group_is_valid_after_filter"] & work["_is_active_map"]].copy()
    dropped_groups = int(
        work.loc[~work["_group_is_valid_after_filter"], list(resolved_group_cols)]
        .drop_duplicates()
        .shape[0]
    )
    dropped_rows_inactive_map = int((~work["_is_active_map"]).sum())

    metrics = {
        "input_rows": int(len(df)),
        "output_rows": int(len(filtered)),
        "dropped_groups": dropped_groups,
        "dropped_rows_inactive_map": dropped_rows_inactive_map,
        "remaining_groups": int(filtered.loc[:, list(resolved_group_cols)].drop_duplicates().shape[0]),
    }

    filtered = filtered.drop(
        columns=[
            "_candidate_map_norm",
            "_is_active_map",
            "_is_positive_active",
            "_positive_active_sum",
            "_group_is_valid_after_filter",
        ]
    )
    if filtered.empty:
        raise ValueError("Active-map filtering removed all rows from grouped multiclass frame.")
    return filtered, metrics


def apply_ordered_active_map_filter(
    split: SplitData,
    *,
    target_spec: TargetSpec,
    lookback_days: int,
) -> Tuple[SplitData, Dict[str, Any]]:
    active_maps, pool_metrics = resolve_ordered_active_map_pool(
        split.train_df,
        label_col=target_spec.label_col,
        lookback_days=lookback_days,
    )
    filtered_train, train_metrics = filter_group_multiclass_frame_to_active_maps(
        split.train_df,
        active_maps=active_maps,
        label_col=target_spec.label_col,
        group_cols=target_spec.group_cols,
    )
    filtered_test, test_metrics = filter_group_multiclass_frame_to_active_maps(
        split.test_df,
        active_maps=active_maps,
        label_col=target_spec.label_col,
        group_cols=target_spec.group_cols,
    )
    return (
        SplitData(train_df=filtered_train, test_df=filtered_test),
        {
            "pool": pool_metrics,
            "train": train_metrics,
            "test": test_metrics,
        },
    )


def build_ordered_slot_frequency_baseline_probabilities(
    train_df: pd.DataFrame,
    score_df: pd.DataFrame,
    *,
    target_spec: TargetSpec,
    laplace_alpha: float,
) -> np.ndarray:
    if "order_slot" not in train_df.columns or "order_slot" not in score_df.columns:
        raise ValueError("Ordered slot-frequency baseline requires 'order_slot' column.")
    if "candidate_map" not in train_df.columns or "candidate_map" not in score_df.columns:
        raise ValueError("Ordered slot-frequency baseline requires 'candidate_map' column.")

    train_maps = _normalized_candidate_map(train_df["candidate_map"])
    score_maps = _normalized_candidate_map(score_df["candidate_map"])
    train_slots = train_df["order_slot"].astype(int)
    score_slots = score_df["order_slot"].astype(int)
    train_labels = train_df[target_spec.label_col].astype(int)

    positive_counts = (
        pd.DataFrame(
            {
                "order_slot": train_slots,
                "candidate_map": train_maps,
                "label": train_labels,
            }
        )
        .loc[lambda d: d["label"] == 1]
        .groupby(["order_slot", "candidate_map"], dropna=False)
        .size()
        .astype(float)
    )

    # Vectorized (slot, candidate_map) -> count lookup via a MultiIndex
    # map, replacing the per-row positive_counts.get() loop. Missing keys map to
    # NaN -> 0.0, exactly matching the former ``.get(key, 0.0)`` fallback, then the
    # laplace_alpha prior is added per row identically.
    score_index = pd.MultiIndex.from_arrays(
        [score_slots.to_numpy(), score_maps.to_numpy()],
        names=["order_slot", "candidate_map"],
    )
    matched_counts = (
        pd.Series(score_index.map(positive_counts), index=score_df.index).astype(float).fillna(0.0).to_numpy()
    )
    baseline_raw = np.full(len(score_df), float(laplace_alpha), dtype=float) + matched_counts

    return normalize_group_probabilities(score_df, baseline_raw, group_cols=target_spec.group_cols)


def build_ordered_v2_step_frequency_baseline_probabilities(
    train_df: pd.DataFrame,
    score_df: pd.DataFrame,
    *,
    target_spec: TargetSpec,
    laplace_alpha: float,
) -> np.ndarray:
    required_columns = {"veto_step_index", "candidate_map", "next_action"}
    missing = [col for col in required_columns if col not in train_df.columns or col not in score_df.columns]
    if missing:
        raise ValueError(f"Ordered v2 step-frequency baseline requires columns: {missing}")

    train_labels = train_df[target_spec.label_col].astype(int)
    train_maps = _normalized_candidate_map(train_df["candidate_map"])
    score_maps = _normalized_candidate_map(score_df["candidate_map"])

    train_steps = train_df["veto_step_index"].astype(int)
    score_steps = score_df["veto_step_index"].astype(int)
    train_actions = train_df["next_action"].astype("string").fillna("").str.strip().str.lower()
    score_actions = score_df["next_action"].astype("string").fillna("").str.strip().str.lower()
    train_roles = (
        train_df["next_actor_role"].astype("string").fillna("").str.strip().str.lower()
        if "next_actor_role" in train_df.columns
        else pd.Series([""] * len(train_df), index=train_df.index, dtype="string")
    )
    score_roles = (
        score_df["next_actor_role"].astype("string").fillna("").str.strip().str.lower()
        if "next_actor_role" in score_df.columns
        else pd.Series([""] * len(score_df), index=score_df.index, dtype="string")
    )

    positive_counts = (
        pd.DataFrame(
            {
                "veto_step_index": train_steps,
                "next_action": train_actions,
                "next_actor_role": train_roles,
                "candidate_map": train_maps,
                "label": train_labels,
            }
        )
        .loc[lambda d: d["label"] == 1]
        .groupby(["veto_step_index", "next_action", "next_actor_role", "candidate_map"], dropna=False)
        .size()
        .astype(float)
    )

    # Vectorized (step, action, role, candidate_map) -> count lookup via
    # a 4-level MultiIndex map, replacing the per-row positive_counts.get() loop.
    # Missing keys map to NaN -> 0.0, identical to the former ``.get(key, 0.0)``.
    score_index = pd.MultiIndex.from_arrays(
        [
            score_steps.to_numpy(),
            score_actions.to_numpy(),
            score_roles.to_numpy(),
            score_maps.to_numpy(),
        ],
        names=["veto_step_index", "next_action", "next_actor_role", "candidate_map"],
    )
    matched_counts = (
        pd.Series(score_index.map(positive_counts), index=score_df.index).astype(float).fillna(0.0).to_numpy()
    )
    baseline_raw = np.full(len(score_df), float(laplace_alpha), dtype=float) + matched_counts

    return normalize_group_probabilities(
        score_df,
        baseline_raw,
        group_cols=target_spec.group_cols,
        availability_mask_col=resolve_group_multiclass_availability_mask_col(target_spec, score_df),
    )


# Popularity-baseline support constants/builders.
# Active v2 targets carried no popularity baseline (only the retired
# ordered_matrix family had a slot-frequency baseline). These builders compute
# leakage-safe, history-only (train fold strictly precedes the score fold in the
# rolling backtest) per-map pick/leftover frequencies so model lift can be
# separated from raw global map popularity.
POPULARITY_BASELINE_GLOBAL = "popularity_global"
POPULARITY_BASELINE_TEAM_ROLE = "popularity_team_role"
POPULARITY_BASELINE_LEFTOVER = "popularity_leftover"


def _team_role_series(df: pd.DataFrame) -> pd.Series:
    if "team_role" in df.columns:
        return df["team_role"].astype("string").fillna("").str.strip().str.lower()
    return pd.Series([""] * len(df), index=df.index, dtype="string")


def _map_positive_frequency(
    train_df: pd.DataFrame,
    *,
    label_col: str,
    condition_on_team_role: bool,
) -> Tuple[pd.Series, float]:
    # Leakage-safe P(label=1 | [team_role,] candidate_map) from history.
    train_maps = _normalized_candidate_map(train_df["candidate_map"])
    train_labels = train_df[label_col].astype(int)
    global_rate = float(train_labels.mean()) if len(train_labels) else 0.0
    frame = pd.DataFrame({"candidate_map": train_maps, "label": train_labels})
    group_keys: List[str] = ["candidate_map"]
    if condition_on_team_role:
        frame["team_role"] = _team_role_series(train_df)
        group_keys = ["team_role", "candidate_map"]
    rate = frame.groupby(group_keys, dropna=False)["label"].mean()
    return rate, global_rate


def build_team_pick_popularity_baseline_probabilities(
    train_df: pd.DataFrame,
    score_df: pd.DataFrame,
    *,
    target_spec: TargetSpec,
    condition_on_team_role: bool,
) -> np.ndarray:
    # Per-map global pick-frequency baseline (and per-team-role
    # normalized variant) for team_pick_unordered_v2 / team_pick_ordered_v2.
    if "candidate_map" not in train_df.columns or "candidate_map" not in score_df.columns:
        raise ValueError("Team-pick popularity baseline requires 'candidate_map' column.")

    rate, global_rate = _map_positive_frequency(
        train_df,
        label_col=target_spec.label_col,
        condition_on_team_role=condition_on_team_role,
    )
    score_maps = _normalized_candidate_map(score_df["candidate_map"])
    global_rate_f = float(global_rate)
    # Vectorized per-map (and per-(role, map)) rate lookup, replacing the
    # per-row rate.get() loop. ``rate`` values are group means and never NaN, so a
    # present key -> use its rate, a missing key -> NaN -> fall back to global_rate,
    # exactly matching the former ``value is not None and not pd.isna(value)`` guard.
    if condition_on_team_role:
        score_roles = _team_role_series(score_df)
        score_index = pd.MultiIndex.from_arrays(
            [score_roles.to_numpy(), score_maps.to_numpy()],
            names=["team_role", "candidate_map"],
        )
        matched = pd.Series(score_index.map(rate), index=score_df.index).astype(float)
    else:
        matched = score_maps.map(rate).astype(float)
    baseline_raw = np.where(matched.notna().to_numpy(), matched.to_numpy(dtype=float), global_rate_f)

    if target_spec.mode == "group_multiclass":
        return normalize_group_probabilities(
            score_df,
            baseline_raw,
            group_cols=target_spec.group_cols,
            availability_mask_col=resolve_group_multiclass_availability_mask_col(target_spec, score_df),
        )
    # Binary target: the per-map pick frequency is itself the probability estimate.
    return np.clip(baseline_raw, 1e-12, 1 - 1e-12)


def build_leftover_popularity_baseline_probabilities(
    train_df: pd.DataFrame,
    score_df: pd.DataFrame,
    *,
    target_spec: TargetSpec,
) -> np.ndarray:
    # Per-map leftover-frequency baseline for leftover_v2.
    if "candidate_map" not in train_df.columns or "candidate_map" not in score_df.columns:
        raise ValueError("Leftover popularity baseline requires 'candidate_map' column.")

    rate, global_rate = _map_positive_frequency(
        train_df,
        label_col=target_spec.label_col,
        condition_on_team_role=False,
    )
    score_maps = _normalized_candidate_map(score_df["candidate_map"])
    # Vectorized per-map leftover-rate lookup, replacing the per-row
    # rate.get() loop. Missing key -> NaN -> global_rate fallback, matching the
    # former ``value is not None and not pd.isna(value)`` guard exactly.
    matched = score_maps.map(rate).astype(float)
    baseline_raw = np.where(matched.notna().to_numpy(), matched.to_numpy(dtype=float), float(global_rate))

    if target_spec.mode == "group_multiclass":
        return normalize_group_probabilities(
            score_df,
            baseline_raw,
            group_cols=target_spec.group_cols,
            availability_mask_col=resolve_group_multiclass_availability_mask_col(target_spec, score_df),
        )
    return np.clip(baseline_raw, 1e-12, 1 - 1e-12)


def evaluate_group_multiclass(
    df: pd.DataFrame,
    label_col: str,
    normalized_prob: np.ndarray,
    group_cols: Sequence[str],
) -> Dict[str, float]:
    resolved_group_cols = _validate_group_columns(df, group_cols)
    eval_df = df[[*resolved_group_cols, "candidate_map", label_col]].copy()
    eval_df["p"] = normalized_prob

    # Bit-identical de-pandas-ification of the former per-group Python
    # loop. The dominant cost of that loop was pandas overhead — materializing a
    # sub-DataFrame for every match group AND re-running ``sort_values`` inside each
    # one. Instead we sort the WHOLE frame ONCE by (group..., candidate_map) so each
    # group's rows land in the exact order the old per-group
    # ``g.sort_values("candidate_map")`` produced, derive the per-group label sums +
    # block sizes with a single groupby, and then walk cheap contiguous numpy slices.
    #
    # top-1 / top-2 are STILL decided by the identical ``np.argsort(-p)`` call per
    # group. This is deliberate and load-bearing for bit-identity: numpy's default
    # (introsort) argsort breaks probability TIES in an order that is NOT reproducible
    # by any groupby-rank / lexsort / stable-sort reformulation (empirically it agrees
    # with neither an ascending- nor a descending-index tie-break), so replacing the
    # argsort would silently flip top-1/top-2 on tied groups (uniform baselines,
    # clip-floored probabilities). ``group_sizes`` / ``group_label_sums`` come out in
    # the same ascending group-key order as the old ``groupby(...)`` iteration (and as
    # the sorted ``ordered`` blocks), so the per-group logloss is accumulated in the
    # identical sequence — preserving the exact floating-point sum.
    group_key_list = list(resolved_group_cols)
    # Fix: drop rows whose group key contains NaN BEFORE the sort/
    # block-walk. ``grouped`` below is built with ``dropna=True`` (matching the old
    # per-group loop's ``groupby(..., dropna=True)`` semantics, which silently
    # excluded NaN-group rows from evaluation entirely). Without this ``dropna``
    # here, those excluded rows would still be physically present in ``ordered``,
    # so the contiguous ``y_all[start:start+size]`` block-walk (sized from
    # ``group_sizes``, which itself omits NaN groups) would under-count and
    # mis-assign them into the following group's block. Dropping them first keeps
    # ``ordered`` in exact 1:1 correspondence with the ``dropna=True`` grouping.
    ordered = eval_df.dropna(subset=group_key_list).sort_values(
        by=[*group_key_list, "candidate_map"], kind="stable"
    )

    grouped = ordered.groupby(group_key_list, sort=True, dropna=True)
    group_sizes = grouped.size().to_numpy()
    group_label_sums = grouped[label_col].sum().to_numpy()

    pc_all = np.clip(ordered["p"].to_numpy(), 1e-12, 1.0)
    y_all = ordered[label_col].to_numpy()

    n_groups = 0
    n_top1 = 0
    n_top2 = 0
    logloss_sum = 0.0
    skipped = 0

    block_start = 0
    for size, label_sum in zip(group_sizes.tolist(), group_label_sums.tolist(), strict=False):
        start = block_start
        block_start += size

        if label_sum != 1:
            skipped += 1
            continue

        y = y_all[start : start + size]
        p = pc_all[start : start + size]

        true_idx = int(np.argmax(y))
        n_groups += 1

        logloss_sum += -float(np.log(p[true_idx]))

        rank_idx = np.argsort(-p)
        if int(rank_idx[0]) == true_idx:
            n_top1 += 1
        if true_idx in rank_idx[:2]:
            n_top2 += 1

    if n_groups == 0:
        raise ValueError("No valid match groups found for group-multiclass evaluation.")

    row_brier = float(np.mean((eval_df[label_col].to_numpy() - eval_df["p"].to_numpy()) ** 2))

    return {
        "valid_groups": float(n_groups),
        "valid_matches": float(n_groups),
        "skipped_matches": float(skipped),
        "multiclass_logloss": logloss_sum / n_groups,
        "top1_accuracy": n_top1 / n_groups,
        "top2_hit_rate": n_top2 / n_groups,
        "row_brier": row_brier,
    }


def evaluate_binary(y_true: np.ndarray, prob: np.ndarray) -> Dict[str, Optional[float]]:
    p = np.clip(prob, 1e-12, 1 - 1e-12)
    y = y_true.astype(int)

    metrics: Dict[str, Optional[float]] = {
        "row_count": float(len(y)),
        "positive_rate": float(np.mean(y)),
        "binary_logloss": float(log_loss(y, p, labels=[0, 1])),
        "row_brier": float(np.mean((y - p) ** 2)),
    }

    unique_classes = np.unique(y)
    if unique_classes.size == 2:
        metrics["roc_auc"] = float(roc_auc_score(y, p))
        metrics["average_precision"] = float(average_precision_score(y, p))
    else:
        metrics["roc_auc"] = None
        metrics["average_precision"] = None

    return metrics


def _fit_fold_pipeline(
    model_name: str,
    split: SplitData,
    target_spec: TargetSpec,
    random_state: int,
    feature_columns: Sequence[str],
    sample_weighting_regime: str = SAMPLE_WEIGHTING_UNIFORM,
    model_hyperparameters: Optional[Mapping[str, Any]] = None,
    _calibrate_override: Optional[bool] = None,
) -> Tuple[Any, PreparedData]:
    """Build + fit the fold pipeline WITHOUT predicting, evaluating, or
    contract-hashing. This is the shared fit path for both ``train_and_evaluate``
    (which layers predict + metrics + contract hashing on top) and the winner-only
    calibrated ECE re-run in ``resolve_gated_calibration_arrays`` (which only needs
    a fitted pipeline so it can predict the test fold exactly once).

    The calibration gating below is byte-for-byte the same logic previously inlined
    in ``train_and_evaluate``, so the fitted pipeline is
    identical regardless of which caller drives it.
    """
    train_prep = prepare_features(split.train_df, target_spec.label_col, feature_columns=feature_columns)
    train_sample_weight = compute_sample_weights(split.train_df, regime=sample_weighting_regime)

    # BACKTEST path — gate the binary CalibratedClassifierCV wrapper on
    # CALIBRATE_BACKTEST_FOLDS (default False). When False, backtest folds fit the
    # UNCALIBRATED base pipeline (model selection is logloss-based on this same basis
    # for every family). The FINAL model (train_full_model) is unaffected and stays
    # calibrated. The group-normalization path for group_multiclass targets is
    # untouched: those targets never set calibrate=True (mode != 'binary'), so this
    # gate is a no-op for them.
    #
    # _calibrate_override (Fix 1): when provided, it bypasses the
    # CALIBRATE_BACKTEST_FOLDS flag so the caller can force calibration on for the
    # winner-only re-run that sources the gated ECE.
    _backtest_calibrate_flag = (
        _calibrate_override
        if _calibrate_override is not None
        else CALIBRATE_BACKTEST_FOLDS
    )
    calibrate = (
        _backtest_calibrate_flag
        and target_spec.mode == "binary"
        and target_spec.calibrate
    )
    pipeline = build_pipeline(
        model_name=model_name,
        categorical_columns=train_prep.categorical_columns,
        numeric_columns=train_prep.numeric_columns,
        random_state=random_state,
        model_hyperparameters=model_hyperparameters,
        calibrate=calibrate,
        # Thread the per-row match grouping so the calibration CV is
        # match-aware (no match straddles a fold). prepare_features preserves the
        # train_df row order, so this aligns positionally with train_prep.X/y.
        calibration_groups=(
            resolve_calibration_groups(split.train_df) if calibrate else None
        ),
    )

    fit_pipeline(pipeline, train_prep.X, train_prep.y, train_sample_weight)
    return pipeline, train_prep


def train_and_evaluate(
    model_name: str,
    split: SplitData,
    target_spec: TargetSpec,
    random_state: int,
    feature_columns: Sequence[str],
    sample_weighting_regime: str = SAMPLE_WEIGHTING_UNIFORM,
    model_hyperparameters: Optional[Mapping[str, Any]] = None,
    compute_train_side_metrics: bool = True,
    _calibrate_override: Optional[bool] = None,
) -> Tuple[Pipeline, Dict[str, object], PreparedData, Dict[str, Any], str, np.ndarray]:
    """Train one model family on one backtest fold and return the fitted pipeline
    with fold-level metrics.

    ``compute_train_side_metrics`` (default True) gates the TRAIN-side
    prediction over the (~5x-larger) train window and its diagnostics. When False,
    the train predict + train metrics are skipped and ``metrics["train"]`` is None;
    the TEST-side predict, ``metrics["test"]``, and the returned normalized test-prob
    array are byte-identical to the True path (only report-only train diagnostics are
    elided). The rolling-backtest loop passes ``COMPUTE_BACKTEST_TRAIN_METRICS`` here;
    all other callers keep the default so their ``metrics["train"]`` is unchanged.

    ``_calibrate_override``: internal-use parameter for the winner-only calibrated
    re-run (Fix 1).  When set to True/False it bypasses the module-level
    ``CALIBRATE_BACKTEST_FOLDS`` gate so the caller can force calibration on for the
    winning family's re-run without touching the flag for the other families.  Normal
    callers should leave this at None (gate-driven behaviour is preserved).

    The 6th return element is the already group-normalized (or, for
    binary targets, epsilon-clipped) TEST-fold probability array. It equals what a
    fresh ``predict_target_probabilities(pipeline, split.test_df, ...)`` call would
    produce, so the backtest caller reuses it instead of predicting the same test
    frame a second time.
    """
    pipeline, train_prep = _fit_fold_pipeline(
        model_name=model_name,
        split=split,
        target_spec=target_spec,
        random_state=random_state,
        feature_columns=feature_columns,
        sample_weighting_regime=sample_weighting_regime,
        model_hyperparameters=model_hyperparameters,
        _calibrate_override=_calibrate_override,
    )
    test_y = split.test_df[target_spec.label_col].astype(int)
    # ``.loc[:, cols]`` already returns a new frame and sklearn never
    # mutates its inputs, so the defensive ``.copy()`` is redundant.
    test_X = split.test_df.loc[:, list(feature_columns)]

    preprocessing_contract = build_preprocessing_contract(
        feature_columns=train_prep.feature_columns,
        categorical_columns=train_prep.categorical_columns,
        numeric_columns=train_prep.numeric_columns,
        forced_categorical_columns=DEFAULT_FORCED_CATEGORICAL_COLUMNS,
    )
    preprocessing_hash = preprocessing_contract_hash(preprocessing_contract)

    # The TRAIN-side predict is gated (default on for direct callers, off
    # for the rolling-backtest loop). Order of the two predict calls on the True path
    # is preserved (train then test) so that path stays byte-identical.
    train_raw = (
        pipeline.predict_proba(train_prep.X)[:, 1] if compute_train_side_metrics else None
    )
    test_raw = pipeline.predict_proba(test_X)[:, 1]

    if target_spec.mode == "group_multiclass":
        if compute_train_side_metrics:
            train_prob = normalize_group_probabilities(
                split.train_df,
                train_raw,
                group_cols=target_spec.group_cols,
                availability_mask_col=resolve_group_multiclass_availability_mask_col(target_spec, split.train_df),
            )
        test_prob = normalize_group_probabilities(
            split.test_df,
            test_raw,
            group_cols=target_spec.group_cols,
            availability_mask_col=resolve_group_multiclass_availability_mask_col(target_spec, split.test_df),
        )

        if compute_train_side_metrics:
            train_metrics = evaluate_group_multiclass(
                split.train_df,
                target_spec.label_col,
                train_prob,
                group_cols=target_spec.group_cols,
            )
        else:
            train_metrics = None
        test_metrics = evaluate_group_multiclass(
            split.test_df,
            target_spec.label_col,
            test_prob,
            group_cols=target_spec.group_cols,
        )
        # group_multiclass path already produced the normalized test
        # probabilities; hand them back verbatim (== predict_target_probabilities).
        test_prob_normalized = test_prob
    else:
        train_metrics = (
            evaluate_binary(train_prep.y.to_numpy(), train_raw)
            if compute_train_side_metrics
            else None
        )
        test_metrics = evaluate_binary(test_y.to_numpy(), test_raw)
        # Mirror predict_target_probabilities' binary return so the reused
        # array is bit-identical to a fresh predict_target_probabilities call.
        test_prob_normalized = np.clip(test_raw, 1e-12, 1 - 1e-12)

    metrics = {
        "model": model_name,
        "target": target_spec.name,
        "mode": target_spec.mode,
        "train": train_metrics,
        "test": test_metrics,
    }

    return pipeline, metrics, train_prep, preprocessing_contract, preprocessing_hash, test_prob_normalized


def predict_target_probabilities(
    pipeline: Pipeline,
    df: pd.DataFrame,
    target_spec: TargetSpec,
    feature_columns: Sequence[str],
) -> np.ndarray:
    # ``.loc[:, cols]`` already returns a new frame; sklearn reads (never
    # mutates) it, so the redundant ``.copy()`` is dropped.
    X = df.loc[:, list(feature_columns)]
    raw = pipeline.predict_proba(X)[:, 1]
    if target_spec.mode == "group_multiclass":
        return normalize_group_probabilities(
            df,
            raw,
            group_cols=target_spec.group_cols,
            availability_mask_col=resolve_group_multiclass_availability_mask_col(target_spec, df),
        )
    return np.clip(raw, 1e-12, 1 - 1e-12)


def evaluate_target_metrics(df: pd.DataFrame, target_spec: TargetSpec, prob: np.ndarray) -> Dict[str, Optional[float]]:
    y = df[target_spec.label_col].astype(int).to_numpy()
    if target_spec.mode == "group_multiclass":
        return evaluate_group_multiclass(df, target_spec.label_col, prob, group_cols=target_spec.group_cols)
    return evaluate_binary(y, prob)


def train_full_model(
    model_name: str,
    df_target: pd.DataFrame,
    target_spec: TargetSpec,
    random_state: int,
    feature_columns: Sequence[str],
    sample_weighting_regime: str = SAMPLE_WEIGHTING_UNIFORM,
    model_hyperparameters: Optional[Mapping[str, Any]] = None,
) -> Tuple[Pipeline, Dict[str, Any], PreparedData, Dict[str, Any], str]:
    prep = prepare_features(df_target, target_spec.label_col, feature_columns=feature_columns)
    sample_weight = compute_sample_weights(df_target, regime=sample_weighting_regime)
    preprocessing_contract = build_preprocessing_contract(
        feature_columns=prep.feature_columns,
        categorical_columns=prep.categorical_columns,
        numeric_columns=prep.numeric_columns,
        forced_categorical_columns=DEFAULT_FORCED_CATEGORICAL_COLUMNS,
    )
    preprocessing_hash = preprocessing_contract_hash(preprocessing_contract)
    calibrate = target_spec.mode == "binary" and target_spec.calibrate
    pipeline = build_pipeline(
        model_name=model_name,
        categorical_columns=prep.categorical_columns,
        numeric_columns=prep.numeric_columns,
        random_state=random_state,
        model_hyperparameters=model_hyperparameters,
        calibrate=calibrate,
        # Thread the per-row match grouping so the calibration CV is
        # match-aware (no match straddles a fold). prepare_features preserves the
        # df_target row order, so this aligns positionally with prep.X/y.
        calibration_groups=(
            resolve_calibration_groups(df_target) if calibrate else None
        ),
    )
    fit_pipeline(pipeline, prep.X, prep.y, sample_weight)
    full_prob = predict_target_probabilities(
        pipeline,
        df_target,
        target_spec=target_spec,
        feature_columns=feature_columns,
    )
    full_metrics = evaluate_target_metrics(df_target, target_spec, full_prob)
    metrics = {
        "model": model_name,
        "target": target_spec.name,
        "mode": target_spec.mode,
        "train": full_metrics,
        "test": full_metrics,
    }
    return pipeline, metrics, prep, preprocessing_contract, preprocessing_hash


def choose_best(metrics_list: Sequence[Dict[str, object]], target_spec: TargetSpec) -> Dict[str, object]:
    key = target_spec.primary_metric

    def _safe_metric(test_metrics: Dict[str, object], metric_name: str, default: float) -> float:
        value = test_metrics.get(metric_name)
        if value is None:
            return default
        return float(value)

    def _sort_key(x: Dict[str, object]) -> Tuple[float, float, float, float]:
        test_metrics = x.get("test", {})
        primary = _safe_metric(test_metrics, key, float("inf"))
        if target_spec.mode != "group_multiclass":
            return (primary, float("inf"), float("inf"), float("inf"))
        return (
            primary,
            -_safe_metric(test_metrics, "top1_accuracy", -1.0),
            -_safe_metric(test_metrics, "top2_hit_rate", -1.0),
            _safe_metric(test_metrics, "row_brier", float("inf")),
        )

    return min(metrics_list, key=_sort_key)


def is_lower_better_metric(metric_name: str) -> bool:
    normalized = str(metric_name).strip().lower()
    return normalized.endswith("logloss") or normalized.endswith("brier")


def build_baseline_comparison(
    *,
    baseline_name: str,
    primary_metric: str,
    model_metric: float,
    baseline_metric: float,
    require_beat_baseline: bool,
) -> Dict[str, Any]:
    lower_better = is_lower_better_metric(primary_metric)
    if lower_better:
        beats_baseline = model_metric < baseline_metric
        improvement_margin = baseline_metric - model_metric
    else:
        beats_baseline = model_metric > baseline_metric
        improvement_margin = model_metric - baseline_metric

    return {
        "baseline_name": baseline_name,
        "primary_metric": primary_metric,
        "model_metric": float(model_metric),
        "baseline_metric": float(baseline_metric),
        "beats_baseline": bool(beats_baseline),
        "improvement_margin": float(improvement_margin),
        "lower_is_better": bool(lower_better),
        "require_beat_baseline": bool(require_beat_baseline),
    }


def build_target_frame(df: pd.DataFrame, target_spec: TargetSpec) -> pd.DataFrame:
    if target_spec.label_col not in df.columns:
        raise ValueError(f"Missing target column: {target_spec.label_col}")

    out = df.loc[df[target_spec.label_col].notna()].copy()
    if out.empty:
        raise ValueError(f"No rows with non-null target for {target_spec.name}")

    # Bo1 matches structurally have no team pick (the sole map is left over).
    # Including Bo1 rows in team-pick training pads metrics with trivial all-zero
    # labels and introduces ~4,340 meaningless rows.  Exclude them here for
    # team-pick targets only; leftover_v2 retains Bo1 (valid leftover exists).
    if target_spec.name in V2_TEAM_PICK_TARGETS and "best_of" in out.columns:
        bo1_mask = out["best_of"] == 1
        if bo1_mask.any():
            out = out.loc[~bo1_mask].copy()

    if out.empty:
        raise ValueError(f"No rows with non-null target for {target_spec.name}")

    out[target_spec.label_col] = out[target_spec.label_col].astype(int)
    _validate_group_columns(out, target_spec.group_cols)
    return out


def normalize_training_identity_columns(df: pd.DataFrame, requested_targets: Sequence[str]) -> pd.DataFrame:
    if not any(target in V2_TEAM_PICK_TARGETS for target in requested_targets):
        return df
    out = df.copy()
    aliases = {
        "team_x_hltv_id": "team_hltv_id",
        "team_y_hltv_id": "opponent_hltv_id",
    }
    for canonical_col, source_col in aliases.items():
        if canonical_col not in out.columns and source_col in out.columns:
            out[canonical_col] = out[source_col]
    return out



def resolve_gated_calibration_arrays(
    *,
    target_spec: "TargetSpec",
    best_name: str,
    model_variants_by_key: "Dict[str, ModelTrainingVariant]",
    model_hyperparameters_by_model: "Dict[str, Dict[str, Any]]",
    folds: "Sequence[Any]",
    fold_splits: "Dict[int, SplitData]",
    best_prediction_rows: "pd.DataFrame",
    random_state: int,
    sample_weighting_regime: str,
    calibrate_backtest_folds: bool = CALIBRATE_BACKTEST_FOLDS,
) -> "Tuple[np.ndarray, np.ndarray]":
    """Return (calibration_y_true, calibration_y_prob) for the calibration node.

    Fix 1: when the per-fold backtest calibration is disabled
    (``calibrate_backtest_folds=False``) and the target is binary+calibrate, the
    gate ECE must be sourced from CALIBRATED predictions.  We re-run ONLY the
    winning family's fold loop with ``_calibrate_override=True`` and return those
    arrays so that ``compute_calibration_metrics`` -- and therefore the
    ``challenger_ece`` gate -- sees calibrated scores.

    For any other combination (group-multiclass, calibrate=False, or
    calibrate_backtest_folds=True) the function passes through the
    ``best_prediction_rows`` arrays unchanged (previous behaviour).

    This helper is DB/MLflow/argparse-free and can be driven directly by unit
    tests to guard against blocker regressions.
    """
    if (
        not calibrate_backtest_folds
        and target_spec.mode == "binary"
        and target_spec.calibrate
    ):
        best_variant = model_variants_by_key[best_name]
        best_variant_hyperparams = dict(model_hyperparameters_by_model.get(best_variant.model_name, {}))
        calibrated_fold_prediction_rows: List[pd.DataFrame] = []
        for fold in folds:
            fold_split = fold_splits[int(fold.fold_index)]
            # This re-run needs only a CALIBRATED fitted pipeline to
            # source the gate ECE, so fit via the fit-only helper (no train-window
            # predict, no train/test metric evaluation, no contract hashing — all of
            # which train_and_evaluate computed and this caller discarded) and then
            # predict the test fold exactly once below. The fitted pipeline is
            # identical to train_and_evaluate's, so the calibration arrays are
            # unchanged.
            cal_pipeline, _ = _fit_fold_pipeline(
                model_name=best_variant.model_name,
                split=fold_split,
                target_spec=target_spec,
                random_state=random_state,
                feature_columns=best_variant.feature_columns,
                sample_weighting_regime=sample_weighting_regime,
                model_hyperparameters=best_variant_hyperparams,
                _calibrate_override=True,  # force calibration for ECE sourcing
            )
            cal_test_prob = predict_target_probabilities(
                cal_pipeline,
                fold_split.test_df,
                target_spec=target_spec,
                feature_columns=best_variant.feature_columns,
            )
            cal_pred_df = fold_split.test_df[[target_spec.label_col]].copy()
            cal_pred_df["y_true"] = cal_pred_df[target_spec.label_col].astype(int)
            cal_pred_df["y_prob"] = cal_test_prob
            calibrated_fold_prediction_rows.append(cal_pred_df[["y_true", "y_prob"]])
        calibrated_preds = pd.concat(calibrated_fold_prediction_rows, ignore_index=True)
        calibration_y_true = calibrated_preds["y_true"].to_numpy(dtype=int)
        calibration_y_prob = calibrated_preds["y_prob"].to_numpy(dtype=float)
    else:
        calibration_y_true = best_prediction_rows["y_true"].to_numpy(dtype=int)
        calibration_y_prob = best_prediction_rows["y_prob"].to_numpy(dtype=float)
    return calibration_y_true, calibration_y_prob


@dataclass
class TrainingContext:
    """Run-level state resolved before the Phase-2.2 try/finally block.

    Phase 2.3: pure code-motion extraction of
    ``main()``'s pre-try setup (arg parsing, runtime artifact resolution,
    MLflow tracker creation). Threaded read-only through every downstream
    phase function so each phase can destructure exactly the locals it
    needs under their ORIGINAL names -- no logic changes, just carrying the
    same values across a function boundary.
    """

    args: "argparse.Namespace"
    requested_targets: List[str]
    requested_models: List[str]
    model_hyperparameters_by_model: Dict[str, Dict[str, Any]]
    resolved_sample_weighting_regime: str
    train_view: str
    scoring_function_name: str
    run_started_utc: datetime
    trained_at_utc: str
    runtime_package_versions: Dict[str, str]
    mlflow_config: Any
    mlflow_run_name: str
    tracker: "MlflowTracker"


def resolve_training_context() -> TrainingContext:
    """Parse CLI args, resolve runtime training artifacts, and create the
    MLflow tracker for this run. VERBATIM extraction of ``main()``'s body
    from ``args = parse_args()`` through tracker creation (Phase 2.3,
    phase 1 of 5). Called by ``main()`` BEFORE the try/finally block,
    matching where this code ran originally.
    """
    LOGGER.info("Resolving training context.")
    args = parse_args()

    requested_targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    requested_models = [m.strip() for m in args.models.split(",") if m.strip()]
    model_hyperparameters_by_model = _load_model_hyperparameters(
        getattr(args, "model_hyperparams_json", "{}"),
        requested_models=requested_models,
    )

    validate_args(args, requested_targets, requested_models)
    resolved_sample_weighting_regime = resolve_sample_weighting_regime(args.sample_weighting_regime)
    train_view, scoring_function_name, scoring_sql_path = resolve_runtime_training_artifacts(
        requested_targets=requested_targets,
        train_view=args.train_view,
        scoring_function_name=args.scoring_function_name,
        scoring_sql_path=args.scoring_sql_path,
    )
    args.scoring_sql_path = scoring_sql_path

    run_started_utc = datetime.now(timezone.utc)
    trained_at_utc = run_started_utc.isoformat()
    runtime_package_versions = collect_runtime_package_versions()
    mlflow_config = load_mlflow_tracking_config(args.mlflow_config)
    mlflow_run_name = f"{mlflow_config.run_name_prefix}_{run_started_utc.strftime('%Y%m%dT%H%M%SZ')}"
    tracker = MlflowTracker(
        config=mlflow_config,
        run_name=mlflow_run_name,
        run_tags={
            "train_view": train_view,
            "scoring_function_name": scoring_function_name,
            "targets": ",".join(requested_targets),
            "models": ",".join(requested_models),
            "sample_weighting_regime": resolved_sample_weighting_regime,
            "evaluation_protocol": "rolling_time_window_backtest",
        },
    )
    LOGGER.info(
        "Resolved training context: targets=%s models=%s train_view=%s",
        requested_targets,
        requested_models,
        train_view,
    )
    return TrainingContext(
        args=args,
        requested_targets=requested_targets,
        requested_models=requested_models,
        model_hyperparameters_by_model=model_hyperparameters_by_model,
        resolved_sample_weighting_regime=resolved_sample_weighting_regime,
        train_view=train_view,
        scoring_function_name=scoring_function_name,
        run_started_utc=run_started_utc,
        trained_at_utc=trained_at_utc,
        runtime_package_versions=runtime_package_versions,
        mlflow_config=mlflow_config,
        mlflow_run_name=mlflow_run_name,
        tracker=tracker,
    )


@dataclass
class DataQualityPhaseResult:
    """State produced by ``run_data_quality_phase`` and threaded read-only
    into the downstream backtest/training/report phases.

    Phase 2.3: pure code-motion extraction,
    same rationale as ``TrainingContext``.
    """

    data_quality_thresholds: Any
    active_map_pool_payload: Dict[str, Any]
    df_all: "pd.DataFrame"
    training_data_window: Dict[str, Any]
    global_dq_metrics: Any
    scoring_schema: Any
    contract_feature_columns: Any
    resolved_feature_profile: Any
    resolved_feature_columns: List[str]
    feature_profile_payload: Dict[str, Any]
    temporal_feature_policy: Dict[str, Any]
    excluded_non_feature_columns: List[str]
    feature_contract_hash: str
    output_dir: "Path"
    reports_dir: "Path"


def run_data_quality_phase(training_ctx: TrainingContext) -> DataQualityPhaseResult:
    """Load the training frame, run the GLOBAL data-quality gates, resolve
    the feature contract/profile, and create the output/reports dirs.
    VERBATIM extraction of ``main()``'s body from the run-level
    ``tracker.log_params`` call through ``reports_dir.mkdir``
    (Phase 2.3, phase 2 of 5). Called by ``main()`` INSIDE the
    try/finally, as the first statement of the try block -- so a raised
    ``DataQualityGateError`` here still hits ``finally: tracker.close(status="FAILED")``.
    """
    LOGGER.info("Starting data quality phase.")
    args = training_ctx.args
    requested_targets = training_ctx.requested_targets
    requested_models = training_ctx.requested_models
    resolved_sample_weighting_regime = training_ctx.resolved_sample_weighting_regime
    train_view = training_ctx.train_view
    scoring_function_name = training_ctx.scoring_function_name
    trained_at_utc = training_ctx.trained_at_utc
    tracker = training_ctx.tracker

    tracker.log_params(
        {
            "train_view": train_view,
            "scoring_function_name": scoring_function_name,
            "targets": requested_targets,
            "models": requested_models,
            "sample_weighting_regime": resolved_sample_weighting_regime,
            "model_hyperparams_json": getattr(args, "model_hyperparams_json", "{}"),
            "test_fraction": args.test_fraction,
            "min_test_matches": args.min_test_matches,
            "random_state": args.random_state,
            "scoring_sql_path": str(Path(args.scoring_sql_path).resolve()),
            "data_quality_config": str(Path(args.data_quality_config).resolve()),
            "backtest_train_window_matches": args.backtest_train_window_matches,
            "backtest_test_window_matches": args.backtest_test_window_matches,
            "backtest_stride_matches": args.backtest_stride_matches,
            "backtest_min_train_matches": args.backtest_min_train_matches,
            "backtest_min_test_matches": args.backtest_min_test_matches,
            "slice_min_samples": args.slice_min_samples,
            "calibration_bins": args.calibration_bins,
            "reports_dir": str(Path(args.reports_dir).resolve()),
            "ordered_active_map_lookback_days": args.ordered_active_map_lookback_days,
            "ordered_baseline_laplace_alpha": args.ordered_baseline_laplace_alpha,
            "ordered_require_beat_baseline": bool(args.ordered_require_beat_baseline),
            "require_beat_popularity_baseline": bool(args.require_beat_popularity_baseline),
            "training_frame_parquet": (
                None
                if not getattr(args, "training_frame_parquet", None)
                else str(Path(args.training_frame_parquet).expanduser().resolve())
            ),
        }
    )

    data_quality_thresholds = load_data_quality_thresholds(args.data_quality_config)
    active_map_pool_payload = {
        "source": "data_quality_thresholds.v2_active_pool",
        "active_maps": _resolve_v2_active_map_pool(data_quality_thresholds),
    }
    df_all = load_training_frame(
        args.db_url,
        train_view,
        training_frame_parquet=getattr(args, "training_frame_parquet", None),
    )
    df_all = normalize_training_identity_columns(df_all, requested_targets)
    training_data_window = build_training_data_window_payload(df_all)
    global_dq_violations, global_dq_metrics = run_global_data_quality_gates(
        df_all=df_all,
        db_url=args.db_url,
        thresholds=data_quality_thresholds,
    )
    raise_on_data_quality_violations(global_dq_violations, scope="global dataset")
    scoring_schema, contract_feature_columns = resolve_feature_contract(
        training_df=df_all,
        scoring_sql_path=Path(args.scoring_sql_path),
        scoring_function_name=scoring_function_name,
    )
    resolved_feature_profile = resolve_feature_profile(
        available_feature_columns=contract_feature_columns,
        requested_profile=getattr(args, "feature_profile", None),
        include_features=getattr(args, "include_features", None),
        exclude_features=getattr(args, "exclude_features", None),
    )
    resolved_feature_columns = resolved_feature_profile.resolved_feature_columns
    feature_profile_payload = build_feature_profile_payload(resolved_feature_profile)
    temporal_feature_policy = enforce_temporal_feature_policy(
        scoring_schema=scoring_schema,
        feature_columns=resolved_feature_columns,
    )
    excluded_non_feature_columns = sorted(c for c in NON_FEATURE_COLUMNS if c in {s.name for s in scoring_schema})
    feature_contract_hash = build_feature_contract_metadata_hash(
        scoring_schema=scoring_schema,
        scoring_function_name=scoring_function_name,
        feature_columns=resolved_feature_columns,
        excluded_non_feature_columns=excluded_non_feature_columns,
    )
    tracker.set_tags(
        {
            "feature_contract_hash": feature_contract_hash,
            "feature_profile_base": resolved_feature_profile.base_profile,
            "feature_profile_hash": resolved_feature_profile.feature_profile_hash,
            "sample_weighting_regime": resolved_sample_weighting_regime,
            "trained_at_utc": trained_at_utc,
            "active_map_pool": ",".join(active_map_pool_payload["active_maps"]),
        }
    )
    tracker.log_params(
        {
            "feature_contract_hash": feature_contract_hash,
            "feature_profile_requested": resolved_feature_profile.requested_profile or "default",
            "feature_profile_base": resolved_feature_profile.base_profile,
            "feature_profile_include_features": resolved_feature_profile.include_features,
            "feature_profile_exclude_features": resolved_feature_profile.exclude_features,
            "feature_profile_feature_count": len(resolved_feature_columns),
            "feature_profile_hash": resolved_feature_profile.feature_profile_hash,
            "sample_weighting_regime": resolved_sample_weighting_regime,
            "temporal_policy_version": temporal_feature_policy["version"],
            "temporal_policy_approved_feature_count": len(temporal_feature_policy["approved_feature_columns"]),
        }
    )

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    reports_dir = Path(args.reports_dir)
    reports_dir.mkdir(parents=True, exist_ok=True)

    LOGGER.info(
        "Completed data quality phase: %d row(s), %d feature column(s).",
        len(df_all),
        len(resolved_feature_columns),
    )
    return DataQualityPhaseResult(
        data_quality_thresholds=data_quality_thresholds,
        active_map_pool_payload=active_map_pool_payload,
        df_all=df_all,
        training_data_window=training_data_window,
        global_dq_metrics=global_dq_metrics,
        scoring_schema=scoring_schema,
        contract_feature_columns=contract_feature_columns,
        resolved_feature_profile=resolved_feature_profile,
        resolved_feature_columns=resolved_feature_columns,
        feature_profile_payload=feature_profile_payload,
        temporal_feature_policy=temporal_feature_policy,
        excluded_non_feature_columns=excluded_non_feature_columns,
        feature_contract_hash=feature_contract_hash,
        output_dir=output_dir,
        reports_dir=reports_dir,
    )


@dataclass
class TargetBacktestState:
    """Per-target state produced by the rolling-window backtest sub-loop of
    ``run_backtest_phase``, consumed by ``run_training_and_calibration_phase``.

    Phase 2.3: pure code-motion extraction.
    """

    target_spec: Any
    df_target: "pd.DataFrame"
    split: "SplitData"
    folds: Any
    fold_splits: Dict[int, "SplitData"]
    fold_windows: List[Dict[str, Any]]
    baseline_backtests: Dict[str, Dict[str, Any]]
    full_train_df: "pd.DataFrame"
    ordered_full_train_filter_metrics: Optional[Dict[str, Any]]
    model_training_variants: List["ModelTrainingVariant"]
    model_variants_by_key: Dict[str, "ModelTrainingVariant"]
    model_backtest: Dict[str, Dict[str, Any]]
    prediction_rows_by_model: Dict[str, "pd.DataFrame"]
    metrics_list: List[Dict[str, object]]


@dataclass
class BacktestPhaseResult:
    """Result of ``run_backtest_phase``: the run-level accumulator
    containers (``report_targets`` / ``dq_target_metrics`` /
    ``mlflow_registrations`` / ``backtest_summary``, all created empty or
    partially-filled where the original code first initialized them) plus
    the per-target rolling-backtest state consumed by
    ``run_training_and_calibration_phase``.
    """

    report_targets: Dict[str, object]
    dq_target_metrics: Dict[str, object]
    mlflow_registrations: Dict[str, Dict[str, Any]]
    backtest_summary: Dict[str, Any]
    target_backtests: Dict[str, TargetBacktestState]


def run_backtest_phase(
    training_ctx: TrainingContext,
    dq_phase: DataQualityPhaseResult,
) -> BacktestPhaseResult:
    """Per-target DQ gates + rolling-window backtest folds + baseline
    backtests + per-model-variant rolling-fold evaluation.

    VERBATIM extraction of ``main()``'s body from the ``report_targets``
    accumulator initialization through the end of the per-model-variant
    ROLLING BACKTEST sub-loop (Phase 2.3, phase 3 of 5) -- i.e. up
    to (not including) the ``train_full_model`` call, which stays in
    ``run_training_and_calibration_phase`` (phase 4) since it is the first
    statement in the original code with an externally observable side
    effect (model persistence / MLflow logging). The rolling-fold backtest
    loop itself has NO side effects, so hoisting it into its own
    single-pass-over-all-targets phase does not reorder any observable
    tracker/file-system call relative to the original single merged loop.

    CAVEAT: On multi-target runs, if a later target's per-target DQ gate
    fails, no earlier targets' artifacts are persisted/registered (vs. the
    original flat loop's partial persistence). Both versions raise the same
    exception and close the MLflow run FAILED. This all-or-nothing behavior
    is accepted and safer; it only affects the error path. The success path
    (single-target and multi-target) is byte-identical.
    """
    LOGGER.info("Starting backtest phase.")
    args = training_ctx.args
    requested_targets = training_ctx.requested_targets
    requested_models = training_ctx.requested_models
    model_hyperparameters_by_model = training_ctx.model_hyperparameters_by_model
    resolved_sample_weighting_regime = training_ctx.resolved_sample_weighting_regime
    trained_at_utc = training_ctx.trained_at_utc
    data_quality_thresholds = dq_phase.data_quality_thresholds
    df_all = dq_phase.df_all
    resolved_feature_columns = dq_phase.resolved_feature_columns
    reports_dir = dq_phase.reports_dir

    report_targets: Dict[str, object] = {}
    dq_target_metrics: Dict[str, object] = {}
    mlflow_registrations: Dict[str, Dict[str, Any]] = {}
    backtest_summary: Dict[str, Any] = {
        "generated_at_utc": trained_at_utc,
        "config": {
            "train_window_matches": int(args.backtest_train_window_matches),
            "test_window_matches": int(args.backtest_test_window_matches),
            "stride_matches": int(args.backtest_stride_matches),
            "min_train_matches": int(args.backtest_min_train_matches),
            "min_test_matches": int(args.backtest_min_test_matches),
            "slice_min_samples": int(args.slice_min_samples),
            "calibration_bins": int(args.calibration_bins),
            "sample_weighting_regime": resolved_sample_weighting_regime,
            "temporal_min_samples_per_month": int(args.slice_min_samples),
            "ordered_active_map_lookback_days": int(args.ordered_active_map_lookback_days),
            "ordered_baseline_laplace_alpha": float(args.ordered_baseline_laplace_alpha),
            "ordered_require_beat_baseline": bool(args.ordered_require_beat_baseline),
            "require_beat_popularity_baseline": bool(args.require_beat_popularity_baseline),
            "reports_dir": str(reports_dir.resolve()),
        },
        "targets": {},
    }

    target_backtests: Dict[str, TargetBacktestState] = {}

    for target_name in requested_targets:
        target_spec = TARGET_SPECS[target_name]
        LOGGER.info(
            "Running backtest for target=%s mode=%s",
            target_name,
            target_spec.mode.value,
        )
        df_target = build_target_frame(df_all, target_spec)
        split = split_by_time(df_target, test_fraction=args.test_fraction, min_test_matches=args.min_test_matches)
        ordered_split_filter_metrics: Optional[Dict[str, Any]] = None
        if target_name == "ordered_matrix":
            split, ordered_split_filter_metrics = apply_ordered_active_map_filter(
                split,
                target_spec=target_spec,
                lookback_days=args.ordered_active_map_lookback_days,
            )
            valid_holdout_keys = set(split.train_df[GROUP_COL].astype(str)).union(split.test_df[GROUP_COL].astype(str))
            df_target = df_target.loc[df_target[GROUP_COL].astype(str).isin(valid_holdout_keys)].copy()

        target_dq_violations, target_dq_metrics = run_target_data_quality_gates(
            source_df=df_all,
            target_df=df_target,
            split=split,
            target_spec=target_spec,
            thresholds=data_quality_thresholds,
        )
        if ordered_split_filter_metrics is not None:
            target_dq_metrics["ordered_active_map_filter"] = ordered_split_filter_metrics
        raise_on_data_quality_violations(target_dq_violations, scope=f"target={target_name}")
        dq_target_metrics[target_name] = target_dq_metrics

        fold_config = RollingWindowConfig(
            train_window_matches=args.backtest_train_window_matches,
            test_window_matches=args.backtest_test_window_matches,
            stride_matches=args.backtest_stride_matches,
            min_train_matches=args.backtest_min_train_matches,
            min_test_matches=args.backtest_min_test_matches,
        )
        folds = build_rolling_backtest_folds(
            df_target,
            group_col=GROUP_COL,
            time_col=TIME_COL,
            config=fold_config,
        )
        fold_splits: Dict[int, SplitData] = {}
        ordered_fold_filter_metrics: List[Dict[str, Any]] = []
        # Cast the group column to str ONCE for the whole fold loop
        # (df_target is constant across folds) and thread the key into every
        # split_frame_by_fold call, instead of re-casting the full column per fold.
        fold_group_key = df_target[GROUP_COL].astype(str)
        for fold in folds:
            fold_frames = split_frame_by_fold(
                df_target, group_col=GROUP_COL, fold=fold, group_key=fold_group_key
            )
            fold_split = SplitData(train_df=fold_frames["train_df"], test_df=fold_frames["test_df"])
            if target_name == "ordered_matrix":
                fold_split, fold_filter_metrics = apply_ordered_active_map_filter(
                    fold_split,
                    target_spec=target_spec,
                    lookback_days=args.ordered_active_map_lookback_days,
                )
                ordered_fold_filter_metrics.append(
                    {
                        "fold_index": int(fold.fold_index),
                        "filter_metrics": fold_filter_metrics,
                    }
                )
            fold_splits[int(fold.fold_index)] = fold_split

        fold_windows = [
            {
                "fold_index": f.fold_index,
                "train_match_count": f.train_match_count,
                "test_match_count": f.test_match_count,
                "train_start_time": f.train_start_time,
                "train_end_time": f.train_end_time,
                "test_start_time": f.test_start_time,
                "test_end_time": f.test_end_time,
            }
            for f in folds
        ]
        if ordered_fold_filter_metrics:
            for w in fold_windows:
                fold_filter = next(
                    (x["filter_metrics"] for x in ordered_fold_filter_metrics if x["fold_index"] == int(w["fold_index"])),
                    None,
                )
                if fold_filter is not None:
                    w["ordered_active_map_filter"] = fold_filter

        baseline_backtests: Dict[str, Dict[str, Any]] = {}
        if target_name == "ordered_matrix":
            baseline_fold_metrics: List[Dict[str, Any]] = []
            for fold in folds:
                fold_split = fold_splits[int(fold.fold_index)]
                train_prob = build_ordered_slot_frequency_baseline_probabilities(
                    fold_split.train_df,
                    fold_split.train_df,
                    target_spec=target_spec,
                    laplace_alpha=args.ordered_baseline_laplace_alpha,
                )
                test_prob = build_ordered_slot_frequency_baseline_probabilities(
                    fold_split.train_df,
                    fold_split.test_df,
                    target_spec=target_spec,
                    laplace_alpha=args.ordered_baseline_laplace_alpha,
                )
                baseline_fold_metrics.append(
                    {
                        "fold_index": int(fold.fold_index),
                        "train_match_count": int(fold.train_match_count),
                        "test_match_count": int(fold.test_match_count),
                        "train_start_time": fold.train_start_time,
                        "train_end_time": fold.train_end_time,
                        "test_start_time": fold.test_start_time,
                        "test_end_time": fold.test_end_time,
                        "train": evaluate_group_multiclass(
                            fold_split.train_df,
                            target_spec.label_col,
                            train_prob,
                            group_cols=target_spec.group_cols,
                        ),
                        "test": evaluate_group_multiclass(
                            fold_split.test_df,
                            target_spec.label_col,
                            test_prob,
                            group_cols=target_spec.group_cols,
                        ),
                    }
                )
            baseline_backtests["slot_frequency"] = aggregate_backtest_metrics(
                baseline_fold_metrics,
                primary_metric=target_spec.primary_metric,
            )
        elif target_name == ORDERED_V2_TARGET:
            baseline_fold_metrics = []
            for fold in folds:
                fold_split = fold_splits[int(fold.fold_index)]
                train_prob = build_ordered_v2_step_frequency_baseline_probabilities(
                    fold_split.train_df,
                    fold_split.train_df,
                    target_spec=target_spec,
                    laplace_alpha=args.ordered_baseline_laplace_alpha,
                )
                test_prob = build_ordered_v2_step_frequency_baseline_probabilities(
                    fold_split.train_df,
                    fold_split.test_df,
                    target_spec=target_spec,
                    laplace_alpha=args.ordered_baseline_laplace_alpha,
                )
                baseline_fold_metrics.append(
                    {
                        "fold_index": int(fold.fold_index),
                        "train_match_count": int(fold.train_match_count),
                        "test_match_count": int(fold.test_match_count),
                        "train_start_time": fold.train_start_time,
                        "train_end_time": fold.train_end_time,
                        "test_start_time": fold.test_start_time,
                        "test_end_time": fold.test_end_time,
                        "train": evaluate_group_multiclass(
                            fold_split.train_df,
                            target_spec.label_col,
                            train_prob,
                            group_cols=target_spec.group_cols,
                        ),
                        "test": evaluate_group_multiclass(
                            fold_split.test_df,
                            target_spec.label_col,
                            test_prob,
                            group_cols=target_spec.group_cols,
                        ),
                    }
                )
            baseline_backtests["step_frequency"] = aggregate_backtest_metrics(
                baseline_fold_metrics,
                primary_metric=target_spec.primary_metric,
            )

        # Popularity baselines for the active v2 targets. Mirrors the
        # ordered_matrix/ordered_v2 baseline plumbing (per-fold builder ->
        # evaluate -> aggregate_backtest_metrics) so it slots into the same
        # baseline_backtests/baseline_comparisons report structure.
        if target_name in V2_TARGET_NAMES:
            popularity_specs: List[Tuple[str, Any]] = []
            if target_name in V2_TEAM_PICK_TARGETS:
                popularity_specs.append(
                    (
                        POPULARITY_BASELINE_GLOBAL,
                        lambda tr, sc: build_team_pick_popularity_baseline_probabilities(
                            tr, sc, target_spec=target_spec, condition_on_team_role=False
                        ),
                    )
                )
                popularity_specs.append(
                    (
                        POPULARITY_BASELINE_TEAM_ROLE,
                        lambda tr, sc: build_team_pick_popularity_baseline_probabilities(
                            tr, sc, target_spec=target_spec, condition_on_team_role=True
                        ),
                    )
                )
            else:  # leftover_v2
                popularity_specs.append(
                    (
                        POPULARITY_BASELINE_LEFTOVER,
                        lambda tr, sc: build_leftover_popularity_baseline_probabilities(
                            tr, sc, target_spec=target_spec
                        ),
                    )
                )
            for baseline_key, prob_builder in popularity_specs:
                pop_fold_metrics: List[Dict[str, Any]] = []
                for fold in folds:
                    fold_split = fold_splits[int(fold.fold_index)]
                    train_prob = prob_builder(fold_split.train_df, fold_split.train_df)
                    test_prob = prob_builder(fold_split.train_df, fold_split.test_df)
                    pop_fold_metrics.append(
                        {
                            "fold_index": int(fold.fold_index),
                            "train_match_count": int(fold.train_match_count),
                            "test_match_count": int(fold.test_match_count),
                            "train_start_time": fold.train_start_time,
                            "train_end_time": fold.train_end_time,
                            "test_start_time": fold.test_start_time,
                            "test_end_time": fold.test_end_time,
                            "train": evaluate_target_metrics(
                                fold_split.train_df, target_spec, train_prob
                            ),
                            "test": evaluate_target_metrics(
                                fold_split.test_df, target_spec, test_prob
                            ),
                        }
                    )
                baseline_backtests[baseline_key] = aggregate_backtest_metrics(
                    pop_fold_metrics,
                    primary_metric=target_spec.primary_metric,
                )

        metrics_list: List[Dict[str, object]] = []
        model_backtest: Dict[str, Dict[str, Any]] = {}
        prediction_rows_by_model: Dict[str, pd.DataFrame] = {}
        ordered_full_train_filter_metrics: Optional[Dict[str, Any]] = None
        full_train_df = df_target
        if target_name == "ordered_matrix":
            active_maps_full, pool_metrics_full = resolve_ordered_active_map_pool(
                df_target,
                label_col=target_spec.label_col,
                lookback_days=args.ordered_active_map_lookback_days,
            )
            full_train_df, full_metrics = filter_group_multiclass_frame_to_active_maps(
                df_target,
                active_maps=active_maps_full,
                label_col=target_spec.label_col,
                group_cols=target_spec.group_cols,
            )
            ordered_full_train_filter_metrics = {
                "pool": pool_metrics_full,
                "full_train": full_metrics,
            }

        model_training_variants = build_model_training_variants(
            target_name,
            requested_models,
            resolved_feature_columns,
        )
        # Fix 1: index variants by key so the winner-only calibrated
        # re-run can look up the winning family's feature columns + hyperparams.
        model_variants_by_key: Dict[str, ModelTrainingVariant] = {
            v.key: v for v in model_training_variants
        }

        for model_variant in model_training_variants:
            variant_hyperparameters = dict(model_hyperparameters_by_model.get(model_variant.model_name, {}))
            fold_metrics: List[Dict[str, Any]] = []
            fold_prediction_rows: List[pd.DataFrame] = []
            for fold in folds:
                fold_split = fold_splits[int(fold.fold_index)]
                # train_and_evaluate now also returns the group-normalized
                # (or epsilon-clipped) test-fold probabilities, which are identical to
                # a fresh predict_target_probabilities call — reuse them instead of
                # predicting the same test frame a second time.
                pipeline, metrics, _, _, _, test_prob = train_and_evaluate(
                    model_name=model_variant.model_name,
                    split=fold_split,
                    target_spec=target_spec,
                    random_state=args.random_state,
                    feature_columns=model_variant.feature_columns,
                    sample_weighting_regime=resolved_sample_weighting_regime,
                    model_hyperparameters=variant_hyperparameters,
                    # Skip the report-only TRAIN-side predict/metrics by
                    # default (dominant per-fold predict cost); selection reads TEST only.
                    compute_train_side_metrics=COMPUTE_BACKTEST_TRAIN_METRICS,
                )
                fold_metrics.append(
                    {
                        "fold_index": int(fold.fold_index),
                        "train_match_count": int(fold.train_match_count),
                        "test_match_count": int(fold.test_match_count),
                        "train_start_time": fold.train_start_time,
                        "train_end_time": fold.train_end_time,
                        "test_start_time": fold.test_start_time,
                        "test_end_time": fold.test_end_time,
                        "train": metrics["train"],
                        "test": metrics["test"],
                    }
                )

                fold_prediction_rows.append(
                    build_fold_prediction_frame(
                        fold_split.test_df,
                        target_spec=target_spec,
                        target_name=target_name,
                        test_prob=test_prob,
                        fold_index=int(fold.fold_index),
                    )
                )

            backtest_metrics = aggregate_backtest_metrics(
                fold_metrics,
                primary_metric=target_spec.primary_metric,
            )
            model_backtest[model_variant.key] = backtest_metrics
            prediction_rows_by_model[model_variant.key] = pd.concat(fold_prediction_rows, ignore_index=True)
            metrics_list.append(
                {
                    "model": model_variant.key,
                    "base_model": model_variant.model_name,
                    "feature_variant": model_variant.feature_variant,
                    "target": target_spec.name,
                    "mode": target_spec.mode,
                    "train": None,
                    "test": dict(backtest_metrics["aggregate_test"]),
                    "backtest": backtest_metrics,
                }
            )

        target_backtests[target_name] = TargetBacktestState(
            target_spec=target_spec,
            df_target=df_target,
            split=split,
            folds=folds,
            fold_splits=fold_splits,
            fold_windows=fold_windows,
            baseline_backtests=baseline_backtests,
            full_train_df=full_train_df,
            ordered_full_train_filter_metrics=ordered_full_train_filter_metrics,
            model_training_variants=model_training_variants,
            model_variants_by_key=model_variants_by_key,
            model_backtest=model_backtest,
            prediction_rows_by_model=prediction_rows_by_model,
            metrics_list=metrics_list,
        )

    LOGGER.info("Completed backtest phase for %d target(s).", len(target_backtests))
    return BacktestPhaseResult(
        report_targets=report_targets,
        dq_target_metrics=dq_target_metrics,
        mlflow_registrations=mlflow_registrations,
        backtest_summary=backtest_summary,
        target_backtests=target_backtests,
    )


@dataclass
class TrainingCalibrationPhaseResult:
    """Result of ``run_training_and_calibration_phase``: the fully-populated
    run-level accumulators consumed by ``assemble_run_report``.

    Phase 2.3: pure code-motion extraction.
    """

    report_targets: Dict[str, object]
    dq_target_metrics: Dict[str, object]
    mlflow_registrations: Dict[str, Dict[str, Any]]
    backtest_summary: Dict[str, Any]


def run_training_and_calibration_phase(
    training_ctx: TrainingContext,
    dq_phase: DataQualityPhaseResult,
    backtest_phase: BacktestPhaseResult,
) -> TrainingCalibrationPhaseResult:
    """Full-data model training + persistence + best-model selection +
    baseline-comparison gating + MLflow registration + calibration, per
    target, using the rolling-backtest state ``run_backtest_phase`` already
    computed.

    VERBATIM extraction of ``main()``'s per-target loop body from the
    ``trained``/``model_feature_info``/``model_metadata_payloads``
    accumulator initialization (immediately following the rolling-fold
    backtest sub-loop) through the ``backtest_summary["targets"][target_name]``
    assignment at the end of each iteration (Phase 2.3, phase 4 of
    5). Called by ``main()`` immediately after ``run_backtest_phase``, so
    every per-target side effect (candidate/best model persistence, MLflow
    metric/artifact/registration logging) fires in the exact same order as
    the original single merged loop.
    """
    LOGGER.info("Starting training and calibration phase.")
    args = training_ctx.args
    requested_targets = training_ctx.requested_targets
    model_hyperparameters_by_model = training_ctx.model_hyperparameters_by_model
    resolved_sample_weighting_regime = training_ctx.resolved_sample_weighting_regime
    trained_at_utc = training_ctx.trained_at_utc
    runtime_package_versions = training_ctx.runtime_package_versions
    mlflow_config = training_ctx.mlflow_config
    tracker = training_ctx.tracker
    output_dir = dq_phase.output_dir
    feature_contract_hash = dq_phase.feature_contract_hash
    feature_profile_payload = dq_phase.feature_profile_payload
    training_data_window = dq_phase.training_data_window
    active_map_pool_payload = dq_phase.active_map_pool_payload
    resolved_feature_profile = dq_phase.resolved_feature_profile
    temporal_feature_policy = dq_phase.temporal_feature_policy
    report_targets = backtest_phase.report_targets
    dq_target_metrics = backtest_phase.dq_target_metrics
    mlflow_registrations = backtest_phase.mlflow_registrations
    backtest_summary = backtest_phase.backtest_summary

    for target_name in requested_targets:
        target_backtest_state = backtest_phase.target_backtests[target_name]
        target_spec = target_backtest_state.target_spec
        LOGGER.info(
            "Training and calibrating target=%s mode=%s",
            target_name,
            target_spec.mode.value,
        )
        df_target = target_backtest_state.df_target
        split = target_backtest_state.split
        folds = target_backtest_state.folds
        fold_splits = target_backtest_state.fold_splits
        fold_windows = target_backtest_state.fold_windows
        baseline_backtests = target_backtest_state.baseline_backtests
        full_train_df = target_backtest_state.full_train_df
        ordered_full_train_filter_metrics = target_backtest_state.ordered_full_train_filter_metrics
        model_training_variants = target_backtest_state.model_training_variants
        model_variants_by_key = target_backtest_state.model_variants_by_key
        model_backtest = target_backtest_state.model_backtest
        prediction_rows_by_model = target_backtest_state.prediction_rows_by_model
        metrics_list = target_backtest_state.metrics_list

        trained: Dict[str, Pipeline] = {}
        model_feature_info: Dict[str, Dict[str, Any]] = {}
        model_metadata_payloads: Dict[str, Dict[str, Any]] = {}

        # Choose the winning family FIRST, from the rolling-backtest TEST
        # node only (choose_best reads metrics_list[*]["test"], populated in
        # run_backtest_phase; it never reads a full-fit output), then full-fit +
        # persist + upload ONLY that family below. Previously EVERY family got a
        # full-frame train_full_model + joblib.dump + MLflow candidate upload, but the
        # served/inference path uses only *_best.joblib + feature_info[best_model], so
        # the losers' full fits/artifacts/uploads were pure waste. The winner's fit is
        # byte-identical (same family, full_train_df, seed, hyperparameters); only the
        # loser candidate artifacts + their full_train report nodes disappear.
        best = choose_best(metrics_list, target_spec)
        best_name = str(best["model"])
        best_backtest = model_backtest[best_name]

        for model_variant in model_training_variants:
            if model_variant.key != best_name:
                # Loser family — skip its unused full-frame fit + candidate
                # artifact + MLflow upload. Its rolling-backtest TEST/backtest metrics
                # stay in the report (model comparison preserved); only its full_train
                # train node remains None and it emits no candidate artifact.
                continue
            variant_hyperparameters = dict(model_hyperparameters_by_model.get(model_variant.model_name, {}))
            resolved_variant_hyperparameters = resolve_model_hyperparameters(
                model_variant.model_name,
                random_state=args.random_state,
                model_hyperparameters=variant_hyperparameters,
            )

            pipeline, metrics, prep, preprocessing_contract, preprocessing_hash = train_full_model(
                model_name=model_variant.model_name,
                df_target=full_train_df,
                target_spec=target_spec,
                random_state=args.random_state,
                feature_columns=model_variant.feature_columns,
                sample_weighting_regime=resolved_sample_weighting_regime,
                model_hyperparameters=variant_hyperparameters,
            )
            trained[model_variant.key] = pipeline
            for model_entry in metrics_list:
                if model_entry["model"] == model_variant.key:
                    model_entry["train"] = metrics["train"]
                    break
            model_feature_info[model_variant.key] = {
                "feature_variant": model_variant.feature_variant,
                "base_model": model_variant.model_name,
                "requested_model_hyperparameters": variant_hyperparameters,
                "resolved_model_hyperparameters": resolved_variant_hyperparameters,
                "feature_columns": prep.feature_columns,
                "categorical_columns": prep.categorical_columns,
                "numeric_columns": prep.numeric_columns,
                "preprocessing_contract_version": preprocessing_contract["contract_version"],
                "preprocessing_contract_hash": preprocessing_hash,
                "preprocessing_contract": preprocessing_contract,
            }

            model_path = output_dir / f"map_model_{target_name}_{model_variant.key}.joblib"
            # Compress the artifact (joblib.load is transparent so the
            # reloaded model is identical). Shrinks candidate artifacts ~5-10x.
            joblib.dump(pipeline, model_path, compress=3)
            metadata_payload = {
                "artifact_type": "map_prediction_model",
                "artifact_role": "candidate",
                "target": target_name,
                "target_version": "v2" if target_name in V2_TARGET_NAMES or target_name == ORDERED_V2_TARGET else "v1",
                "model_name": model_variant.key,
                "base_model": model_variant.model_name,
                "feature_variant": model_variant.feature_variant,
                "requested_model_hyperparameters": variant_hyperparameters,
                "resolved_model_hyperparameters": resolved_variant_hyperparameters,
                "trained_at_utc": trained_at_utc,
                "feature_contract_hash": feature_contract_hash,
                "preprocessing_contract_version": preprocessing_contract["contract_version"],
                "preprocessing_contract_hash": preprocessing_hash,
                "preprocessing_contract": preprocessing_contract,
                "feature_profile_base": resolved_feature_profile.base_profile,
                "feature_profile_hash": resolved_feature_profile.feature_profile_hash,
                "feature_profile": feature_profile_payload,
                "training_data_window": training_data_window,
                "active_map_pool": active_map_pool_payload,
                "package_versions": runtime_package_versions,
                "experiment_contract": resolve_target_experiment_contract(target_name),
                "mlflow_run_id": tracker.run_id,
                "mlflow_experiment_name": mlflow_config.experiment_name if tracker.enabled else None,
            }
            metadata_path = write_model_metadata(model_path, metadata_payload)
            model_metadata_payloads[model_variant.key] = metadata_payload
            if isinstance(metrics.get("train"), dict):
                tracker.log_metrics(metrics["train"], prefix=f"{target_name}.{model_variant.key}.full_train")
            tracker.log_metrics(model_backtest[model_variant.key], prefix=f"{target_name}.{model_variant.key}.backtest")
            tracker.log_artifact(str(model_path), artifact_path=f"candidate_models/{target_name}")
            tracker.log_artifact(str(metadata_path), artifact_path=f"candidate_models/{target_name}")

        # best/best_name/best_backtest are resolved above (before the
        # winner-only full-fit loop); the report/persistence below is unchanged.
        baseline_comparison: Optional[Dict[str, Any]] = None
        baseline_comparisons: Dict[str, Dict[str, Any]] = {}
        if target_name == "ordered_matrix" and "slot_frequency" in baseline_backtests:
            primary_metric = target_spec.primary_metric
            model_metric = float(best_backtest["primary_metric_mean"])
            baseline_metric = float(baseline_backtests["slot_frequency"]["primary_metric_mean"])
            baseline_comparison = build_baseline_comparison(
                baseline_name="slot_frequency",
                primary_metric=primary_metric,
                model_metric=model_metric,
                baseline_metric=baseline_metric,
                require_beat_baseline=bool(args.ordered_require_beat_baseline),
            )
            baseline_comparisons["slot_frequency"] = baseline_comparison
            tracker.log_metrics(
                {
                    f"{target_name}.baseline.{primary_metric}": baseline_metric,
                    f"{target_name}.best.{primary_metric}": model_metric,
                    f"{target_name}.best_vs_baseline_margin": float(baseline_comparison["improvement_margin"]),
                }
            )
            if args.ordered_require_beat_baseline and not baseline_comparison["beats_baseline"]:
                raise ValueError(
                    "ordered_matrix best model did not beat slot-frequency baseline on rolling backtests. "
                    f"model_{primary_metric}={model_metric:.6f} baseline_{primary_metric}={baseline_metric:.6f}"
                )
        elif target_name == ORDERED_V2_TARGET:
            primary_metric = target_spec.primary_metric
            model_metric = float(best_backtest["primary_metric_mean"])
            legacy_candidates = [entry for entry in metrics_list if entry.get("feature_variant") == ORDERED_V2_LEGACY_VARIANT]
            if legacy_candidates:
                legacy_best = choose_best(legacy_candidates, target_spec)
                legacy_key = str(legacy_best["model"])
                legacy_metric = float(model_backtest[legacy_key]["primary_metric_mean"])
                baseline_comparison = build_baseline_comparison(
                    baseline_name=ORDERED_V2_LEGACY_VARIANT,
                    primary_metric=primary_metric,
                    model_metric=model_metric,
                    baseline_metric=legacy_metric,
                    require_beat_baseline=bool(args.ordered_require_beat_baseline),
                )
                baseline_comparisons[ORDERED_V2_LEGACY_VARIANT] = baseline_comparison
                tracker.log_metrics(
                    {
                        f"{target_name}.legacy.{primary_metric}": legacy_metric,
                        f"{target_name}.best.{primary_metric}": model_metric,
                        f"{target_name}.best_vs_legacy_margin": float(baseline_comparison["improvement_margin"]),
                    }
                )
            if "step_frequency" in baseline_backtests:
                step_metric = float(baseline_backtests["step_frequency"]["primary_metric_mean"])
                step_comparison = build_baseline_comparison(
                    baseline_name="step_frequency",
                    primary_metric=primary_metric,
                    model_metric=model_metric,
                    baseline_metric=step_metric,
                    require_beat_baseline=bool(args.ordered_require_beat_baseline),
                )
                baseline_comparisons["step_frequency"] = step_comparison
                tracker.log_metrics(
                    {
                        f"{target_name}.step_frequency.{primary_metric}": step_metric,
                        f"{target_name}.best.{primary_metric}": model_metric,
                        f"{target_name}.best_vs_step_frequency_margin": float(step_comparison["improvement_margin"]),
                    }
                )
            if args.ordered_require_beat_baseline and baseline_comparisons:
                failed = [name for name, comparison in baseline_comparisons.items() if not comparison["beats_baseline"]]
                if failed:
                    raise ValueError(
                        "ordered_v2 best model did not beat required baselines on rolling backtests. "
                        f"failed={failed}"
                    )

        # Record the model-vs-popularity-baseline delta for the
        # active v2 targets. Honest-signal surfacing: the comparison (and its
        # margin) is always recorded so the gap is visible even when the model
        # does not beat popularity. The require-beat flag is OFF by default so
        # this is a reporting/gate-record slot, not a hard default gate.
        if target_name in V2_TARGET_NAMES:
            primary_metric = target_spec.primary_metric
            model_metric = float(best_backtest["primary_metric_mean"])
            popularity_failed: List[str] = []
            for baseline_key in (
                POPULARITY_BASELINE_GLOBAL,
                POPULARITY_BASELINE_TEAM_ROLE,
                POPULARITY_BASELINE_LEFTOVER,
            ):
                if baseline_key not in baseline_backtests:
                    continue
                pop_metric = float(baseline_backtests[baseline_key]["primary_metric_mean"])
                pop_comparison = build_baseline_comparison(
                    baseline_name=baseline_key,
                    primary_metric=primary_metric,
                    model_metric=model_metric,
                    baseline_metric=pop_metric,
                    require_beat_baseline=bool(args.require_beat_popularity_baseline),
                )
                baseline_comparisons[baseline_key] = pop_comparison
                if baseline_comparison is None:
                    baseline_comparison = pop_comparison
                tracker.log_metrics(
                    {
                        f"{target_name}.{baseline_key}.{primary_metric}": pop_metric,
                        f"{target_name}.best.{primary_metric}": model_metric,
                        f"{target_name}.best_vs_{baseline_key}_margin": float(
                            pop_comparison["improvement_margin"]
                        ),
                    }
                )
                if not pop_comparison["beats_baseline"]:
                    popularity_failed.append(baseline_key)
            if args.require_beat_popularity_baseline and popularity_failed:
                raise ValueError(
                    f"{target_name} best model did not beat popularity baseline(s) on rolling "
                    f"backtests. failed={popularity_failed}"
                )

        best_model_path = output_dir / f"map_model_{target_name}_best.joblib"
        # Compress the best-model artifact (transparent on reload).
        joblib.dump(trained[best_name], best_model_path, compress=3)
        best_metadata_payload = dict(model_metadata_payloads[best_name])
        best_metadata_payload["artifact_role"] = "best"
        best_metadata_payload["best_model_for_target"] = target_name
        registration_info: Optional[Dict[str, Any]] = None
        registered_model_name = str(mlflow_config.registered_models.get(target_name, "")).strip()
        if tracker.enabled and registered_model_name:
            registration_info = tracker.register_model(
                model=trained[best_name],
                target=target_name,
                artifact_path=f"registry_models/{target_name}",
                registered_model_name=registered_model_name,
                version_tags={
                    "feature_contract_hash": feature_contract_hash,
                    "preprocessing_contract_hash": model_feature_info[best_name]["preprocessing_contract_hash"],
                    "feature_profile_base": resolved_feature_profile.base_profile,
                    "feature_profile_hash": resolved_feature_profile.feature_profile_hash,
                    "trained_at_utc": trained_at_utc,
                },
            )
            mlflow_registrations[target_name] = registration_info
            best_metadata_payload["mlflow_registration"] = registration_info
        elif tracker.enabled:
            best_metadata_payload["mlflow_registration_skipped_reason"] = "missing_registered_model_mapping"
        best_metadata_path = write_model_metadata(best_model_path, best_metadata_payload)
        tracker.log_artifact(str(best_model_path), artifact_path=f"best_models/{target_name}")
        tracker.log_artifact(str(best_metadata_path), artifact_path=f"best_models/{target_name}")

        best_prediction_rows = prediction_rows_by_model[best_name]
        slice_dimension_map = resolve_target_slice_dimensions(target_name, best_prediction_rows)
        slice_metrics = compute_slice_metrics(
            best_prediction_rows,
            min_samples_per_slice=args.slice_min_samples,
            extra_dimensions=slice_dimension_map,
        )
        temporal_stability = compute_temporal_stability_diagnostics(
            best_prediction_rows,
            min_samples_per_month=args.slice_min_samples,
            time_col=TIME_COL,
        )

        # Fix 1: sourcing of (calibration_y_true, calibration_y_prob) is
        # delegated to resolve_gated_calibration_arrays.  When CALIBRATE_BACKTEST_FOLDS
        # is False and the target is binary+calibrate, that helper re-runs only the
        # winning family's fold loop with _calibrate_override=True so the gate ECE is
        # computed from CALIBRATED predictions.  For all other targets it passes through
        # best_prediction_rows unchanged.  See the helper's docstring for full rationale.
        calibration_y_true, calibration_y_prob = resolve_gated_calibration_arrays(
            target_spec=target_spec,
            best_name=best_name,
            model_variants_by_key=model_variants_by_key,
            model_hyperparameters_by_model=model_hyperparameters_by_model,
            folds=folds,
            fold_splits=fold_splits,
            best_prediction_rows=best_prediction_rows,
            random_state=args.random_state,
            sample_weighting_regime=resolved_sample_weighting_regime,
        )

        calibration = compute_calibration_metrics(
            calibration_y_true,
            calibration_y_prob,
            n_bins=args.calibration_bins,
        )

        report_targets[target_name] = {
            "target_spec": {
                "label_col": target_spec.label_col,
                "mode": target_spec.mode,
                "primary_metric": target_spec.primary_metric,
            },
            "experiment_contract": resolve_target_experiment_contract(target_name),
            "row_count": int(len(df_target)),
            "train_row_count": int(len(split.train_df)),
            "test_row_count": int(len(split.test_df)),
            "train_match_count": int(split.train_df[GROUP_COL].nunique()),
            "test_match_count": int(split.test_df[GROUP_COL].nunique()),
            "rolling_backtest_fold_count": int(len(folds)),
            "rolling_backtest_windows": fold_windows,
            "models": metrics_list,
            "best_model": best_name,
            "best_model_test_primary_metric": best_backtest["primary_metric_mean"],
            "baseline_comparison": baseline_comparison,
            "baseline_comparisons": baseline_comparisons,
            "feature_info": model_feature_info,
            "feature_profile": feature_profile_payload,
            "temporal_feature_policy": temporal_feature_policy,
            "slice_metrics": slice_metrics,
            "temporal_stability": temporal_stability,
            "calibration": calibration,
            "mlflow_registration": registration_info,
        }
        if ordered_full_train_filter_metrics is not None:
            report_targets[target_name]["ordered_active_map_filter"] = ordered_full_train_filter_metrics
        if baseline_backtests:
            report_targets[target_name]["baseline_backtests"] = baseline_backtests
        backtest_summary["targets"][target_name] = {
            "target_spec": report_targets[target_name]["target_spec"],
            "best_model": best_name,
            "best_model_test_primary_metric": best_backtest["primary_metric_mean"],
            "rolling_backtest_windows": fold_windows,
            "models": {model_key: model_backtest[model_key] for model_key in model_backtest},
            "baseline_backtests": baseline_backtests,
            "baseline_comparison": baseline_comparison,
            "baseline_comparisons": baseline_comparisons,
            "slice_metrics": slice_metrics,
            "temporal_stability": temporal_stability,
            "calibration": calibration,
            "mlflow_registration": registration_info,
        }

    LOGGER.info("Completed training and calibration phase for %d target(s).", len(requested_targets))
    return TrainingCalibrationPhaseResult(
        report_targets=report_targets,
        dq_target_metrics=dq_target_metrics,
        mlflow_registrations=mlflow_registrations,
        backtest_summary=backtest_summary,
    )


def assemble_run_report(
    training_ctx: TrainingContext,
    dq_phase: DataQualityPhaseResult,
    training_phase: TrainingCalibrationPhaseResult,
) -> Dict[str, Any]:
    """Write the rolling-backtest artifacts, assemble the final
    ``run_report`` payload, persist ``training_report.json``, and log the
    remaining run-level MLflow artifacts.

    VERBATIM extraction of ``main()``'s body from ``write_backtest_artifacts``
    through the last ``tracker.log_artifact`` call (Phase 2.3, phase
    5 of 5) -- i.e. everything in the try block AFTER
    ``run_training_and_calibration_phase`` and BEFORE the
    ``run_status = "FINISHED"`` flip, which (per the Phase 2.2
    contract) stays as the literal last statement of ``main()``'s try block,
    not inside this function.
    """
    LOGGER.info("Starting run-report assembly.")
    args = training_ctx.args
    train_view = training_ctx.train_view
    scoring_function_name = training_ctx.scoring_function_name
    trained_at_utc = training_ctx.trained_at_utc
    runtime_package_versions = training_ctx.runtime_package_versions
    mlflow_config = training_ctx.mlflow_config
    mlflow_run_name = training_ctx.mlflow_run_name
    resolved_sample_weighting_regime = training_ctx.resolved_sample_weighting_regime
    tracker = training_ctx.tracker
    df_all = dq_phase.df_all
    scoring_schema = dq_phase.scoring_schema
    resolved_feature_columns = dq_phase.resolved_feature_columns
    excluded_non_feature_columns = dq_phase.excluded_non_feature_columns
    feature_contract_hash = dq_phase.feature_contract_hash
    feature_profile_payload = dq_phase.feature_profile_payload
    active_map_pool_payload = dq_phase.active_map_pool_payload
    temporal_feature_policy = dq_phase.temporal_feature_policy
    training_data_window = dq_phase.training_data_window
    global_dq_metrics = dq_phase.global_dq_metrics
    resolved_feature_profile = dq_phase.resolved_feature_profile
    output_dir = dq_phase.output_dir
    reports_dir = dq_phase.reports_dir
    report_targets = training_phase.report_targets
    dq_target_metrics = training_phase.dq_target_metrics
    mlflow_registrations = training_phase.mlflow_registrations
    backtest_summary = training_phase.backtest_summary

    backtest_artifacts = write_backtest_artifacts(reports_dir=reports_dir, summary=backtest_summary)

    run_report = {
        "trained_at_utc": trained_at_utc,
        "train_view": train_view,
        "total_row_count": int(len(df_all)),
        "feature_contract": {
            "source": "scoring_sql_returns_table",
            "function_name": scoring_function_name,
            "scoring_sql_path": str(Path(args.scoring_sql_path)),
            "scoring_schema": [{"name": c.name, "sql_type": c.sql_type} for c in scoring_schema],
            "feature_columns": resolved_feature_columns,
            "excluded_non_feature_columns": excluded_non_feature_columns,
            "feature_contract_hash": feature_contract_hash,
        },
        "feature_profile": feature_profile_payload,
        "active_map_pool": active_map_pool_payload,
        "sample_weighting": {
            "regime": resolved_sample_weighting_regime,
        },
        "temporal_feature_policy": temporal_feature_policy,
        "data_quality": {
            "config_path": str(Path(args.data_quality_config).resolve()),
            "global_metrics": global_dq_metrics,
            "target_metrics": dq_target_metrics,
        },
        "evaluation": {
            "protocol": "rolling_time_window_backtest",
            "reports_dir": str(reports_dir.resolve()),
            "backtest_artifacts": backtest_artifacts,
            "backtest_config": backtest_summary["config"],
        },
        "mlflow": {
            "enabled": tracker.enabled,
            "tracking_uri": mlflow_config.tracking_uri if tracker.enabled else None,
            "registry_uri": mlflow_config.registry_uri if tracker.enabled else None,
            "experiment_name": mlflow_config.experiment_name if tracker.enabled else None,
            "run_id": tracker.run_id,
            "run_name": mlflow_run_name,
            "config_path": str(Path(args.mlflow_config).resolve()),
            "registered_models": mlflow_registrations,
        },
        "package_versions": runtime_package_versions,
        "reproducibility": {
            "metadata_version": 1,
            "training_data": {
                "train_view": train_view,
                **training_data_window,
            },
            "feature_schema": {
                "source": "scoring_sql_returns_table",
                "function_name": scoring_function_name,
                "scoring_sql_path": str(Path(args.scoring_sql_path)),
                "feature_contract_hash": feature_contract_hash,
                "feature_profile_hash": resolved_feature_profile.feature_profile_hash,
                "feature_columns": resolved_feature_columns,
                "scoring_schema": [{"name": c.name, "sql_type": c.sql_type} for c in scoring_schema],
            },
            "package_versions": runtime_package_versions,
            "active_map_pool": active_map_pool_payload,
            "mlflow": {
                "enabled": tracker.enabled,
                "run_id": tracker.run_id,
                "run_name": mlflow_run_name,
                "experiment_name": mlflow_config.experiment_name if tracker.enabled else None,
                "tracking_uri": mlflow_config.tracking_uri if tracker.enabled else None,
                "registry_uri": mlflow_config.registry_uri if tracker.enabled else None,
                "registered_models": mlflow_registrations,
            },
        },
        "targets": report_targets,
    }

    training_report_path = output_dir / "training_report.json"
    with training_report_path.open("w", encoding="utf-8") as f:
        json.dump(run_report, f, indent=2)
    tracker.log_artifact(str(training_report_path), artifact_path="reports")
    for artifact_path in backtest_artifacts.values():
        tracker.log_artifact(str(artifact_path), artifact_path="reports")
    tracker.log_artifact(str(Path(args.scoring_sql_path).resolve()), artifact_path="sql")
    tracker.log_artifact(str(Path(args.data_quality_config).resolve()), artifact_path="config")
    tracker.log_artifact(str(Path(args.mlflow_config).resolve()), artifact_path="config")

    LOGGER.info("Completed run-report assembly: written to %s", training_report_path)
    return run_report


def main() -> None:
    LOGGER.info("Starting map1 training run.")
    training_ctx = resolve_training_context()
    tracker = training_ctx.tracker
    run_status = "FAILED"
    try:
        dq_phase = run_data_quality_phase(training_ctx)
        backtest_phase = run_backtest_phase(training_ctx, dq_phase)
        training_phase = run_training_and_calibration_phase(training_ctx, dq_phase, backtest_phase)
        run_report = assemble_run_report(training_ctx, dq_phase, training_phase)
        run_status = "FINISHED"
    except Exception:
        LOGGER.exception("Training run failed.")
        raise
    finally:
        # On a double fault (training raises AND close() raises), standard Python semantics
        # preserve the close exception as the raised exception, with the original training
        # error available as __context__. This is accepted behavior and does not warrant
        # wrapping close() in its own try/except, which would change the exception flow.
        tracker.close(status=run_status)

    LOGGER.info("Completed map1 training run with status=%s", run_status)
    # The full run report is already persisted to training_report.json
    # (and that FILE is what retrain_job and the golden test read); nothing parses
    # this process's stdout. Emit only a compact one-line machine-readable summary
    # instead of dumping the entire (potentially large) report, which the parent
    # process would otherwise buffer in RAM.
    print(
        json.dumps(
            {
                "status": run_status,
                "targets": sorted((run_report.get("targets") or {}).keys()),
            }
        )
    )


if __name__ == "__main__":
    main()
