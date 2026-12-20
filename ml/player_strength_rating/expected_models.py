from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from sklearn.linear_model import Ridge
from sklearn.pipeline import Pipeline

from .config import PlayerStrengthConfig, load_player_strength_config
from .registry import get_metric_definition

try:
    from map_prediction_model.preprocessing import build_preprocessor
except ImportError:  # pragma: no cover - tests add map_prediction_model to sys.path
    from preprocessing import build_preprocessor  # type: ignore


DEFAULT_EXPECTED_MODEL_VERSION = "player_strength_expected_v1"
# Below this many metrics, the process-pool startup + DataFrame pickling cost
# outweighs the parallel speedup, so the adaptive (unset SCORE_N_JOBS) default
# runs serial.  Above it, scale up to min(cpus, n_metrics).
_ADAPTIVE_PARALLEL_METRIC_THRESHOLD = 4
REQUIRED_OBSERVATION_COLUMNS = frozenset(("metric_id", "match_datetime", "actual_value"))
OBSERVED_FLAG_COLUMN = "is_observed"
DEFAULT_WEIGHT_COLUMN = "effective_n"
DEFAULT_WINDOW_COLUMN = "match_datetime"


@dataclass(frozen=True)
class ExpectedContextGroup:
    name: str
    columns: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "columns": list(self.columns),
        }


DEFAULT_EXPECTED_CONTEXT_GROUPS: tuple[ExpectedContextGroup, ...] = (
    ExpectedContextGroup("map", ("map_name",)),
    ExpectedContextGroup("side", ("side_context",)),
    ExpectedContextGroup(
        "team_strength",
        (
            "team_rank_asof",
            "team_points_asof",
            "team_win_rate_30d",
            "team_win_rate_90d",
            "team_win_rate_all",
            "team_days_since_last_match",
        ),
    ),
    ExpectedContextGroup(
        "opponent_strength",
        (
            "opponent_rank_asof",
            "opponent_points_asof",
            "opponent_win_rate_30d",
            "opponent_win_rate_90d",
            "opponent_win_rate_all",
            "opponent_days_since_last_match",
        ),
    ),
    ExpectedContextGroup(
        "strength_difference",
        (
            "rank_diff_team_minus_opponent",
            "points_diff_team_minus_opponent",
            "team_win_rate_30d_minus_opponent_win_rate_30d",
            "team_win_rate_90d_minus_opponent_win_rate_90d",
            "team_win_rate_all_minus_opponent_win_rate_all",
            "team_days_since_last_match_minus_opponent_days_since_last_match",
        ),
    ),
    ExpectedContextGroup(
        "buy_matchup",
        (
            "buy_matchup",
            "team_buy_type",
            "opponent_buy_type",
            "buy_state",
        ),
    ),
    ExpectedContextGroup(
        "role_propensity",
        (
            "role_propensity",
            "role_propensity_bucket",
            "player_role",
            "team_role",
        ),
    ),
    ExpectedContextGroup(
        "pistol_followup",
        (
            "is_pistol_round",
            "is_pistol_followup",
            "is_post_pistol_win",
            "is_post_pistol_loss",
        ),
    ),
    ExpectedContextGroup(
        "loadout",
        (
            "primary_weapon_class",
            "secondary_weapon_class",
            "loadout_category",
            "armor_tier",
            "loadout_value",
            "has_helmet",
            "has_kit",
            "has_smoke",
            "has_flash",
            "has_molotov",
        ),
    ),
)


@dataclass(frozen=True)
class ExpectedModelConfig:
    model_version: str = DEFAULT_EXPECTED_MODEL_VERSION
    ridge_alpha: float = 1.0
    min_train_rows: int = 24
    min_train_windows: int = 3
    residual_std_floor: float = 1e-6
    weight_column: str = DEFAULT_WEIGHT_COLUMN
    context_groups: tuple[ExpectedContextGroup, ...] = field(default_factory=lambda: DEFAULT_EXPECTED_CONTEXT_GROUPS)

    def context_group_names(self) -> tuple[str, ...]:
        return tuple(group.name for group in self.context_groups)

    def to_dict(self) -> dict[str, Any]:
        return {
            "model_version": self.model_version,
            "ridge_alpha": self.ridge_alpha,
            "min_train_rows": self.min_train_rows,
            "min_train_windows": self.min_train_windows,
            "residual_std_floor": self.residual_std_floor,
            "weight_column": self.weight_column,
            "context_groups": [group.to_dict() for group in self.context_groups],
        }


@dataclass(frozen=True)
class ExpectedModelScoringResult:
    scored_rows: pd.DataFrame
    metric_diagnostics: dict[str, dict[str, Any]]


def default_expected_model_config() -> ExpectedModelConfig:
    return ExpectedModelConfig()


def expected_model_config_hash(
    *,
    metric_id: str,
    rating_config: PlayerStrengthConfig,
    expected_model_config: ExpectedModelConfig | None = None,
) -> str:
    model_config = expected_model_config or default_expected_model_config()
    metric_definition = get_metric_definition(metric_id)
    payload = {
        "metric_id": metric_id,
        "metric_direction": metric_definition.direction,
        "metric_source_column": metric_definition.source_column,
        "metric_default_opportunity_column": metric_definition.default_opportunity_column,
        "rating_version": rating_config.rating_version,
        "rating_config_hash": rating_config.config_hash,
        "expected_model": model_config.to_dict(),
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def score_expected_metric_observations(
    observations: pd.DataFrame | Sequence[Mapping[str, Any]],
    *,
    rating_config: PlayerStrengthConfig | None = None,
    expected_model_config: ExpectedModelConfig | None = None,
    window_column: str = DEFAULT_WINDOW_COLUMN,
) -> ExpectedModelScoringResult:
    rating_cfg = rating_config or load_player_strength_config()
    model_cfg = expected_model_config or default_expected_model_config()
    frame = pd.DataFrame(observations).copy()
    _validate_required_columns(frame, window_column=window_column)

    working = _prepare_observation_frame(frame, window_column=window_column)
    outputs = working.copy()
    outputs["expected_value"] = np.nan
    outputs["residual"] = np.nan
    outputs["residual_std"] = np.nan
    outputs["z_score"] = np.nan
    outputs["expected_model_version"] = pd.Series(dtype="object")
    outputs["expected_model_config_hash"] = pd.Series(dtype="object")
    outputs["expected_diagnostics"] = pd.Series(dtype="object")
    outputs["expected_model_diagnostics"] = pd.Series(dtype="object")

    metric_diagnostics: dict[str, dict[str, Any]] = {}
    metrics_by_id = {
        metric.metric_id: metric
        for component in rating_cfg.components.values()
        for metric in component.metrics
    }

    # Build per-metric tasks (sorted for determinism)
    metric_tasks: list[tuple[str, pd.DataFrame, Any]] = []
    for metric_id, metric_rows in working.groupby("metric_id", sort=True):
        metric_config = metrics_by_id.get(metric_id)
        if metric_config is None:
            raise KeyError(f"Metric '{metric_id}' is not configured in rating config '{rating_cfg.rating_version}'.")
        metric_tasks.append((metric_id, metric_rows, metric_config))

    # n_jobs resolution:
    #   - An EXPLICIT SCORE_N_JOBS env value is honored verbatim (including -1
    #     for full parallelism; set 1 for serial equality testing).
    #   - When SCORE_N_JOBS is UNSET, default ADAPTIVELY: a process pool
    #     (prefer="processes") pays a fixed startup + per-task DataFrame-pickling
    #     cost.  On few metrics that overhead dominates (observed ~20.6s parallel
    #     vs ~3.2s serial on test fixtures), so run serial for small metric
    #     counts and only spin up a pool — capped at min(cpus, n_metrics) — when
    #     there's enough work to amortize it.  This changes only scheduling, not
    #     results: outputs are merged by index below and are identical for any
    #     n_jobs.
    _n_metrics = len(metric_tasks)
    _env_n_jobs = os.environ.get("SCORE_N_JOBS")
    if _env_n_jobs is not None:
        n_jobs = int(_env_n_jobs)
    elif _n_metrics <= _ADAPTIVE_PARALLEL_METRIC_THRESHOLD:
        # Too few metrics to amortize process-pool startup -> run serial.
        n_jobs = 1
    else:
        _available_cpus = os.cpu_count() or 1
        n_jobs = max(1, min(_available_cpus, _n_metrics))

    def _run_one(metric_id: str, metric_rows: pd.DataFrame, metric_config: Any) -> tuple[str, pd.DataFrame, dict]:
        metric_output, diagnostic = _score_one_metric(
            metric_rows=metric_rows,
            metric_id=metric_id,
            metric_config_hash=expected_model_config_hash(
                metric_id=metric_id,
                rating_config=rating_cfg,
                expected_model_config=model_cfg,
            ),
            rating_cfg=rating_cfg,
            model_cfg=model_cfg,
            window_column=window_column,
            min_opportunities=metric_config.min_opportunities,
            metric_direction=metric_config.direction,
        )
        return metric_id, metric_output, diagnostic

    job_results = Parallel(n_jobs=n_jobs, prefer="processes")(
        delayed(_run_one)(metric_id, metric_rows, metric_config)
        for metric_id, metric_rows, metric_config in metric_tasks
    )

    for metric_id, metric_output, diagnostic in job_results:
        outputs.loc[metric_output.index, metric_output.columns] = metric_output
        metric_diagnostics[metric_id] = diagnostic

    ordered = outputs.drop(columns=["__window_ts", "__window_key"], errors="ignore")
    return ExpectedModelScoringResult(scored_rows=ordered, metric_diagnostics=metric_diagnostics)


def _validate_required_columns(frame: pd.DataFrame, *, window_column: str) -> None:
    required = set(REQUIRED_OBSERVATION_COLUMNS)
    required.add(window_column)
    missing = sorted(column for column in required if column not in frame.columns)
    if missing:
        raise ValueError(f"Expected metric observations are missing required columns: {missing}")


def _prepare_observation_frame(frame: pd.DataFrame, *, window_column: str) -> pd.DataFrame:
    working = frame.copy()
    working["__window_ts"] = pd.to_datetime(working[window_column], utc=True, errors="raise")
    working[window_column] = working["__window_ts"]
    working["__window_key"] = (
        working["__window_ts"].dt.tz_convert("UTC").dt.tz_localize(None)
    )
    for left, right, output in (
        ("team_rank_asof", "opponent_rank_asof", "rank_diff_team_minus_opponent"),
        ("team_points_asof", "opponent_points_asof", "points_diff_team_minus_opponent"),
        ("team_win_rate_30d", "opponent_win_rate_30d", "team_win_rate_30d_minus_opponent_win_rate_30d"),
        ("team_win_rate_90d", "opponent_win_rate_90d", "team_win_rate_90d_minus_opponent_win_rate_90d"),
        ("team_win_rate_all", "opponent_win_rate_all", "team_win_rate_all_minus_opponent_win_rate_all"),
        (
            "team_days_since_last_match",
            "opponent_days_since_last_match",
            "team_days_since_last_match_minus_opponent_days_since_last_match",
        ),
    ):
        if output not in working.columns and left in working.columns and right in working.columns:
            working[output] = pd.to_numeric(working[left], errors="coerce") - pd.to_numeric(working[right], errors="coerce")
    return working


def _score_one_metric(
    *,
    metric_rows: pd.DataFrame,
    metric_id: str,
    metric_config_hash: str,
    rating_cfg: PlayerStrengthConfig,
    model_cfg: ExpectedModelConfig,
    window_column: str,
    min_opportunities: int,
    metric_direction: str,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    metric_rows = metric_rows.sort_values(["__window_ts"] + [column for column in ("match_key", "map_partition") if column in metric_rows.columns]).copy()
    feature_frame, feature_metadata = _build_feature_frame(metric_rows, model_cfg.context_groups)

    result = pd.DataFrame(index=metric_rows.index)
    result["expected_model_version"] = model_cfg.model_version
    result["expected_model_config_hash"] = metric_config_hash

    training_mask = _observed_mask(metric_rows) & _opportunity_mask(metric_rows, min_opportunities=min_opportunities)
    unique_windows = metric_rows["__window_key"].drop_duplicates().sort_values().tolist()
    metric_summary = {
        "model_version": model_cfg.model_version,
        "config_hash": metric_config_hash,
        "selected_feature_columns": feature_metadata["selected_feature_columns"],
        "available_context_groups": feature_metadata["available_context_groups"],
        "missing_context_groups": feature_metadata["missing_context_groups"],
        "dropped_feature_columns": feature_metadata["dropped_feature_columns"],
        "window_count": len(unique_windows),
        "scored_row_count": int(len(metric_rows)),
        "training_eligible_row_count": int(training_mask.sum()),
    }

    # #3: Use np.searchsorted on the sorted __window_key array for O(log n) boundary lookup
    # instead of O(n) boolean masks per window. metric_rows is sorted by __window_ts above,
    # so __window_key (tz-naive timestamp) is also sorted.
    window_key_arr = metric_rows["__window_key"].to_numpy()  # sorted, dtype=datetime64
    training_mask_arr = training_mask.to_numpy()
    observed_mask_arr = _observed_mask(metric_rows).to_numpy()

    for window_value in unique_windows:
        # score window: rows where __window_key == window_value
        # history: rows where __window_key < window_value (strict)
        # np.searchsorted with 'left' gives first index >= window_value
        # np.searchsorted with 'right' gives first index > window_value
        window_np = np.datetime64(window_value)  # type: ignore[call-overload]
        hist_end_pos = int(np.searchsorted(window_key_arr, window_np, side="left"))
        score_end_pos = int(np.searchsorted(window_key_arr, window_np, side="right"))
        # score positions: [hist_end_pos, score_end_pos)
        # history positions: [0, hist_end_pos)

        score_pos = np.arange(hist_end_pos, score_end_pos)
        history_train_pos = np.where(training_mask_arr[:hist_end_pos])[0]

        score_idx = metric_rows.index[score_pos]
        history_train_idx = metric_rows.index[history_train_pos]

        y_train = pd.to_numeric(metric_rows.loc[history_train_idx, "actual_value"], errors="coerce")
        history_train_rows = len(history_train_idx)
        history_window_count = int(metric_rows.loc[history_train_idx, "__window_key"].nunique()) if history_train_rows else 0
        history_mean = float(y_train.mean()) if history_train_rows else np.nan

        if history_train_rows == 0:
            expected_values = pd.Series(np.nan, index=score_idx, dtype=float)
            residual_std = np.nan
            strategy = "untrained_no_history"
        elif (
            not feature_metadata["selected_feature_columns"]
            or history_train_rows < model_cfg.min_train_rows
            or history_window_count < model_cfg.min_train_windows
        ):
            expected_values = pd.Series(history_mean, index=score_idx, dtype=float)
            residual_std = _weighted_std(
                values=y_train.to_numpy(dtype=float),
                weights=_sample_weights(metric_rows.loc[history_train_idx], model_cfg.weight_column),
            )
            strategy = "historical_mean"
        else:
            pipeline = _build_pipeline(
                feature_frame.loc[history_train_idx, feature_metadata["selected_feature_columns"]],
                model_cfg=model_cfg,
            )
            train_features = feature_frame.loc[history_train_idx, feature_metadata["selected_feature_columns"]]
            weights = _sample_weights(metric_rows.loc[history_train_idx], model_cfg.weight_column)
            pipeline.fit(
                train_features,
                y_train.to_numpy(dtype=float),
                regressor__sample_weight=weights,
            )
            expected_values = pd.Series(
                pipeline.predict(feature_frame.loc[score_idx, feature_metadata["selected_feature_columns"]]),
                index=score_idx,
                dtype=float,
            )
            train_predictions = pipeline.predict(train_features)
            residual_std = _weighted_std(
                values=y_train.to_numpy(dtype=float) - train_predictions,
                weights=weights,
            )
            strategy = "ridge"

        residual_std = _coerce_residual_std(residual_std, floor=model_cfg.residual_std_floor)
        # history_end: max __window_ts among history rows (positions < hist_end_pos)
        history_end = metric_rows.iloc[:hist_end_pos]["__window_ts"].max() if hist_end_pos > 0 else pd.NaT
        diagnostic = {
            **metric_summary,
            "metric_id": metric_id,
            "window_value": pd.Timestamp(window_value).isoformat(),
            "history_end": None if pd.isna(history_end) else _utc_naive_isoformat(history_end),
            "strategy": strategy,
            "history_train_rows": history_train_rows,
            "history_window_count": history_window_count,
            "history_mean": None if np.isnan(history_mean) else history_mean,
            "residual_std": None if np.isnan(residual_std) else residual_std,
            "window_column": window_column,
        }

        result.loc[score_idx, "expected_value"] = expected_values
        result.loc[score_idx, "residual_std"] = residual_std
        # observed rows within the score window
        observed_in_score = observed_mask_arr[score_pos]
        observed_score_idx = score_idx[observed_in_score]
        if len(observed_score_idx) > 0:
            residual = (
                pd.to_numeric(metric_rows.loc[observed_score_idx, "actual_value"], errors="coerce")
                - result.loc[observed_score_idx, "expected_value"]
            )
            raw_z = residual / residual_std if not np.isnan(residual_std) else np.nan
            direction_multiplier = -1.0 if metric_direction == "lower_is_better" else 1.0
            result.loc[observed_score_idx, "residual"] = residual
            result.loc[observed_score_idx, "z_score"] = np.clip(
                raw_z * direction_multiplier,
                -rating_cfg.z_clip,
                rating_cfg.z_clip,
            )
        result.loc[score_idx, "expected_diagnostics"] = [diagnostic] * len(score_idx)
        result.loc[score_idx, "expected_model_diagnostics"] = [diagnostic] * len(score_idx)

    return result, metric_summary


def _utc_naive_isoformat(value: Any) -> str:
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is not None:
        timestamp = timestamp.tz_convert("UTC").tz_localize(None)
    return timestamp.isoformat()


def _build_feature_frame(
    metric_rows: pd.DataFrame,
    context_groups: Sequence[ExpectedContextGroup],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    feature_frame = pd.DataFrame(index=metric_rows.index)
    selected_columns: list[str] = []
    available_groups: list[str] = []
    missing_groups: list[str] = []
    dropped_columns: list[str] = []

    for group in context_groups:
        group_columns: list[str] = []
        for column in group.columns:
            if column not in metric_rows.columns:
                dropped_columns.append(column)
                continue
            series = metric_rows[column]
            if series.isna().all():
                dropped_columns.append(column)
                continue
            feature_frame[column] = series
            group_columns.append(column)
        if group_columns:
            available_groups.append(group.name)
            selected_columns.extend(group_columns)
        else:
            missing_groups.append(group.name)

    return feature_frame, {
        "selected_feature_columns": tuple(dict.fromkeys(selected_columns)),
        "available_context_groups": tuple(available_groups),
        "missing_context_groups": tuple(missing_groups),
        "dropped_feature_columns": tuple(sorted(dict.fromkeys(dropped_columns))),
    }


def _build_pipeline(feature_frame: pd.DataFrame, *, model_cfg: ExpectedModelConfig) -> Pipeline:
    categorical_columns: list[str] = []
    numeric_columns: list[str] = []
    for column in feature_frame.columns:
        series = feature_frame[column]
        if pd.api.types.is_bool_dtype(series) or pd.api.types.is_numeric_dtype(series):
            numeric_columns.append(column)
        else:
            categorical_columns.append(column)

    preprocessor = build_preprocessor(categorical_columns, numeric_columns)
    return Pipeline(
        steps=[
            ("preprocessor", preprocessor),
            ("regressor", Ridge(alpha=model_cfg.ridge_alpha)),
        ]
    )


def _observed_mask(metric_rows: pd.DataFrame) -> pd.Series:
    actual_present = pd.to_numeric(metric_rows["actual_value"], errors="coerce").notna()
    if OBSERVED_FLAG_COLUMN in metric_rows.columns:
        return metric_rows[OBSERVED_FLAG_COLUMN].fillna(False).astype(bool) & actual_present
    return actual_present


def _opportunity_mask(metric_rows: pd.DataFrame, *, min_opportunities: int) -> pd.Series:
    for candidate in (DEFAULT_WEIGHT_COLUMN, "opportunities"):
        if candidate in metric_rows.columns:
            values = pd.to_numeric(metric_rows[candidate], errors="coerce").fillna(0.0)
            return values >= float(min_opportunities)
    return pd.Series(True, index=metric_rows.index)


def _sample_weights(metric_rows: pd.DataFrame, weight_column: str) -> np.ndarray:
    if weight_column in metric_rows.columns:
        weights = pd.to_numeric(metric_rows[weight_column], errors="coerce").fillna(0.0).to_numpy(dtype=float)
        return np.clip(weights, 1.0, None)
    return np.ones(len(metric_rows), dtype=float)


def _weighted_std(values: np.ndarray, weights: np.ndarray) -> float:
    if values.size == 0:
        return np.nan
    weights = np.asarray(weights, dtype=float)
    values = np.asarray(values, dtype=float)
    weight_sum = float(weights.sum())
    if weight_sum <= 0:
        return float(np.std(values))
    mean = float(np.average(values, weights=weights))
    variance = float(np.average((values - mean) ** 2, weights=weights))
    return float(np.sqrt(max(variance, 0.0)))


def _coerce_residual_std(value: float, *, floor: float) -> float:
    if np.isnan(value) or value < floor:
        return float(floor)
    return float(value)


__all__ = [
    "DEFAULT_EXPECTED_CONTEXT_GROUPS",
    "DEFAULT_EXPECTED_MODEL_VERSION",
    "ExpectedContextGroup",
    "ExpectedModelConfig",
    "ExpectedModelScoringResult",
    "default_expected_model_config",
    "expected_model_config_hash",
    "score_expected_metric_observations",
]
