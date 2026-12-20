from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, log_loss, roc_auc_score


@dataclass(frozen=True)
class RollingWindowConfig:
    train_window_matches: int
    test_window_matches: int
    stride_matches: int
    min_train_matches: int
    min_test_matches: int


@dataclass(frozen=True)
class BacktestFold:
    fold_index: int
    train_match_count: int
    test_match_count: int
    train_start_time: str
    train_end_time: str
    test_start_time: str
    test_end_time: str
    train_keys: List[str]
    test_keys: List[str]


def _to_iso(ts: pd.Timestamp) -> str:
    return ts.to_pydatetime().isoformat()


def build_rolling_backtest_folds(
    df: pd.DataFrame,
    *,
    group_col: str,
    time_col: str,
    config: RollingWindowConfig,
) -> List[BacktestFold]:
    if config.train_window_matches < 1:
        raise ValueError("train_window_matches must be >= 1")
    if config.test_window_matches < 1:
        raise ValueError("test_window_matches must be >= 1")
    if config.stride_matches < 1:
        raise ValueError("stride_matches must be >= 1")
    if config.min_train_matches < 1:
        raise ValueError("min_train_matches must be >= 1")
    if config.min_test_matches < 1:
        raise ValueError("min_test_matches must be >= 1")

    if group_col not in df.columns or time_col not in df.columns:
        raise ValueError(f"Expected columns '{group_col}' and '{time_col}' in dataframe.")

    match_meta = (
        df[[group_col, time_col]]
        .drop_duplicates(subset=[group_col])
        .copy()
        .sort_values([time_col, group_col])
        .reset_index(drop=True)
    )

    match_meta[time_col] = pd.to_datetime(match_meta[time_col], utc=False)
    total_matches = len(match_meta)
    minimum_required = config.min_train_matches + config.min_test_matches
    if total_matches < minimum_required:
        raise ValueError(
            f"Not enough matches ({total_matches}) for rolling backtest; "
            f"need at least {minimum_required} (min_train + min_test)."
        )

    folds: List[BacktestFold] = []
    first_test_start = max(config.train_window_matches, config.min_train_matches)
    fold_index = 0
    for test_start_idx in range(first_test_start, total_matches, config.stride_matches):
        train_end_idx = test_start_idx
        train_start_idx = max(0, train_end_idx - config.train_window_matches)
        train_slice = match_meta.iloc[train_start_idx:train_end_idx]
        test_slice = match_meta.iloc[test_start_idx : test_start_idx + config.test_window_matches]

        if len(train_slice) < config.min_train_matches or len(test_slice) < config.min_test_matches:
            continue

        folds.append(
            BacktestFold(
                fold_index=fold_index,
                train_match_count=int(len(train_slice)),
                test_match_count=int(len(test_slice)),
                train_start_time=_to_iso(pd.Timestamp(train_slice[time_col].iloc[0])),
                train_end_time=_to_iso(pd.Timestamp(train_slice[time_col].iloc[-1])),
                test_start_time=_to_iso(pd.Timestamp(test_slice[time_col].iloc[0])),
                test_end_time=_to_iso(pd.Timestamp(test_slice[time_col].iloc[-1])),
                train_keys=[str(k) for k in train_slice[group_col].tolist()],
                test_keys=[str(k) for k in test_slice[group_col].tolist()],
            )
        )
        fold_index += 1

    if not folds:
        raise ValueError(
            "Rolling backtest produced zero folds. "
            "Adjust train/test window sizes, stride, or minimum sample constraints."
        )
    return folds


def split_frame_by_fold(
    df: pd.DataFrame,
    *,
    group_col: str,
    fold: BacktestFold,
    group_key: Optional[pd.Series] = None,
) -> Dict[str, pd.DataFrame]:
    # Cast the group column to str ONCE and reuse the resulting key
    # Series for both the train and the test membership test, instead of
    # re-casting the whole column twice per fold. Callers that iterate folds may
    # additionally hoist the cast out of the loop entirely by precomputing
    # ``group_key = df[group_col].astype(str)`` once and threading it in (it is
    # index-aligned with ``df`` so ``.loc`` selects the identical rows).
    # Frame ``.copy()`` semantics are intentionally preserved (downstream code
    # treats the split frames as independent copies).
    key = group_key if group_key is not None else df[group_col].astype(str)
    train_df = df.loc[key.isin(fold.train_keys)].copy()
    test_df = df.loc[key.isin(fold.test_keys)].copy()
    if train_df.empty or test_df.empty:
        raise ValueError(f"Fold {fold.fold_index} yielded empty train/test frame.")
    return {"train_df": train_df, "test_df": test_df}


def aggregate_backtest_metrics(
    fold_metrics: Sequence[Dict[str, Any]],
    *,
    primary_metric: str,
) -> Dict[str, Any]:
    primary_values: List[float] = []
    for fold in fold_metrics:
        test_node = fold.get("test", {})
        value = test_node.get(primary_metric)
        if value is None:
            continue
        primary_values.append(float(value))

    if not primary_values:
        raise ValueError(f"No fold contained primary metric '{primary_metric}'.")

    mean_primary = float(np.mean(primary_values))
    std_primary = float(np.std(primary_values))

    aggregate_test: Dict[str, Optional[float]] = {}
    metric_names: set[str] = set()
    for fold in fold_metrics:
        metric_names.update((fold.get("test") or {}).keys())
    for metric_name in sorted(metric_names):
        vals: List[float] = []
        for fold in fold_metrics:
            value = (fold.get("test") or {}).get(metric_name)
            if value is None:
                continue
            vals.append(float(value))
        aggregate_test[metric_name] = float(np.mean(vals)) if vals else None

    return {
        "fold_count": int(len(fold_metrics)),
        "primary_metric": primary_metric,
        "primary_metric_mean": mean_primary,
        "primary_metric_std": std_primary,
        "aggregate_test": aggregate_test,
        "fold_metrics": list(fold_metrics),
    }


def _safe_logloss(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    clipped = np.clip(y_prob, 1e-12, 1.0 - 1e-12)
    return float(log_loss(y_true, clipped, labels=[0, 1]))


def _binary_metrics(y_true: np.ndarray, y_prob: np.ndarray) -> Dict[str, Optional[float]]:
    y = y_true.astype(int)
    p = np.clip(y_prob.astype(float), 1e-12, 1.0 - 1e-12)

    out: Dict[str, Optional[float]] = {
        "row_count": float(len(y)),
        "positive_rate": float(np.mean(y)),
        "binary_logloss": _safe_logloss(y, p),
        "row_brier": float(np.mean((y - p) ** 2)),
    }

    if np.unique(y).size == 2:
        out["roc_auc"] = float(roc_auc_score(y, p))
        out["average_precision"] = float(average_precision_score(y, p))
    else:
        out["roc_auc"] = None
        out["average_precision"] = None
    return out


def _normalize_match_format(value: Any) -> str:
    text = str(value or "").strip().lower()
    if text == "lan":
        return "LAN"
    if text == "online":
        return "Online"
    if text in {"", "none", "nan"}:
        return "Unknown"
    return str(value)


def _normalize_best_of(value: Any) -> str:
    try:
        ivalue = int(value)
    except (TypeError, ValueError):
        return "Bo_Unknown"
    if ivalue in (1, 3, 5):
        return f"Bo{ivalue}"
    return f"BoOther_{ivalue}"


def _rank_to_float(value: Any) -> Optional[float]:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(v) or v <= 0:
        return None
    return v


def _rank_column_to_float(series: pd.Series) -> np.ndarray:
    """Vectorized equivalent of :func:`_rank_to_float` applied
    column-wise. Returns a float ndarray where every value that ``_rank_to_float``
    would map to ``None`` (non-coercible, NaN, or ``<= 0``) becomes ``np.nan`` so
    that a subsequent ``np.fmin`` treats it as an absent candidate."""
    values = pd.to_numeric(series, errors="coerce").to_numpy(dtype=float)
    # ``values > 0.0`` is False for NaN as well as for non-positive ranks, so this
    # single mask reproduces both the ``math.isnan`` and ``v <= 0`` rejections.
    return np.where(values > 0.0, values, np.nan)


def derive_team_tier_bucket(x_rank: Any, y_rank: Any) -> str:
    xr = _rank_to_float(x_rank)
    yr = _rank_to_float(y_rank)
    candidates = [r for r in (xr, yr) if r is not None]
    if not candidates:
        return "tier_unknown_unranked"
    best_rank = min(candidates)
    if best_rank <= 10:
        return "tier_s_top10"
    if best_rank <= 20:
        return "tier_a_11_20"
    if best_rank <= 35:
        return "tier_b_21_35"
    if best_rank <= 50:
        return "tier_c_36_50"
    return "tier_d_51_plus"


def compute_slice_metrics(
    prediction_rows: pd.DataFrame,
    *,
    min_samples_per_slice: int,
    extra_dimensions: Optional[Mapping[str, str]] = None,
) -> Dict[str, Any]:
    required = {"y_true", "y_prob", "best_of", "match_format", "candidate_map"}
    missing = required - set(prediction_rows.columns)
    if missing:
        raise ValueError(f"Missing required columns for slice metrics: {sorted(missing)}")

    work = prediction_rows.copy()
    work["slice_best_of"] = work["best_of"].map(_normalize_best_of)
    work["slice_match_format"] = work["match_format"].map(_normalize_match_format)
    work["slice_candidate_map"] = work["candidate_map"].astype(str).fillna("Unknown")

    if {"x_rank_asof", "y_rank_asof"}.issubset(set(work.columns)):
        # Vectorize the per-row team-tier bucketing (was df.apply
        # axis=1 over derive_team_tier_bucket). Mirror _rank_to_float exactly:
        # coerce to float and treat non-positive / non-finite ranks as "missing"
        # (NaN); np.fmin then takes the better (smaller) of the two ranks while
        # ignoring NaN, matching min() over the non-None candidates. np.select
        # reproduces the same threshold ladder, with the default covering the
        # both-missing (all-NaN) case as tier_unknown_unranked.
        best_rank = np.fmin(
            _rank_column_to_float(work["x_rank_asof"]),
            _rank_column_to_float(work["y_rank_asof"]),
        )
        work["slice_team_tier"] = np.select(
            [
                best_rank <= 10.0,
                best_rank <= 20.0,
                best_rank <= 35.0,
                best_rank <= 50.0,
                best_rank > 50.0,
            ],
            [
                "tier_s_top10",
                "tier_a_11_20",
                "tier_b_21_35",
                "tier_c_36_50",
                "tier_d_51_plus",
            ],
            default="tier_unknown_unranked",
        )
    else:
        work["slice_team_tier"] = "tier_unknown_unranked"

    out: Dict[str, Any] = {}
    dimensions = {
        "best_of": "slice_best_of",
        "match_format": "slice_match_format",
        "candidate_map": "slice_candidate_map",
        "team_tier": "slice_team_tier",
    }
    if extra_dimensions:
        missing_dimension_columns = {
            dim_name: col_name for dim_name, col_name in extra_dimensions.items() if col_name not in work.columns
        }
        if missing_dimension_columns:
            raise ValueError(
                f"Missing required columns for extra slice dimensions: {missing_dimension_columns}"
            )
        dimensions.update(dict(extra_dimensions))
    for dim_name, col_name in dimensions.items():
        slices: Dict[str, Any] = {}
        for bucket, bucket_df in work.groupby(col_name):
            if len(bucket_df) < min_samples_per_slice:
                continue
            metrics = _binary_metrics(
                bucket_df["y_true"].to_numpy(dtype=int),
                bucket_df["y_prob"].to_numpy(dtype=float),
            )
            metrics["row_count"] = int(len(bucket_df))
            metrics["positive_count"] = int(bucket_df["y_true"].astype(int).sum())
            metrics["positive_rate"] = float(bucket_df["y_true"].astype(int).mean())
            slices[str(bucket)] = metrics
        out[dim_name] = {
            "slice_count": int(len(slices)),
            "min_samples_per_slice": int(min_samples_per_slice),
            "metrics": slices,
        }
    return out


def _normalize_month_bucket(value: Any) -> Optional[str]:
    ts = pd.to_datetime(value, errors="coerce", utc=True)
    if pd.isna(ts):
        return None
    resolved = pd.Timestamp(ts)
    return f"{resolved.year:04d}-{resolved.month:02d}"


def _normalized_share(counts: pd.Series, keys: Sequence[str]) -> Dict[str, float]:
    total = float(counts.sum())
    if total <= 0.0:
        return {key: 0.0 for key in keys}
    return {key: float(counts.get(key, 0.0)) / total for key in keys}


def _distribution_total_variation_distance(left: Mapping[str, float], right: Mapping[str, float]) -> float:
    keys = sorted(set(left) | set(right))
    return 0.5 * float(sum(abs(float(left.get(key, 0.0)) - float(right.get(key, 0.0))) for key in keys))


def compute_temporal_stability_diagnostics(
    prediction_rows: pd.DataFrame,
    *,
    min_samples_per_month: int,
    time_col: str = "match_datetime",
) -> Dict[str, Any]:
    if min_samples_per_month < 1:
        raise ValueError("min_samples_per_month must be >= 1")

    required = {time_col, "candidate_map", "y_true", "y_prob"}
    missing = required - set(prediction_rows.columns)
    if missing:
        raise ValueError(f"Missing required columns for temporal stability diagnostics: {sorted(missing)}")

    work = prediction_rows.copy()
    work[time_col] = pd.to_datetime(work[time_col], errors="coerce", utc=True)
    work = work.loc[work[time_col].notna()].copy()
    work["candidate_map"] = work["candidate_map"].astype(str).fillna("Unknown")
    # Derive the "YYYY-MM" bucket with a single vectorized strftime on
    # the ALREADY tz-aware/UTC-converted column instead of mapping a per-row
    # helper that re-ran pd.to_datetime on every value. All rows are non-null here
    # (filtered just above), so strftime never yields NaT and the subsequent
    # notna() filter stays a no-op, exactly as with _normalize_month_bucket.
    work["calendar_month"] = work[time_col].dt.strftime("%Y-%m")
    work = work.loc[work["calendar_month"].notna()].copy()

    if work.empty:
        return {
            "time_column": time_col,
            "min_samples_per_month": int(min_samples_per_month),
            "observed_month_count": 0,
            "eligible_month_count": 0,
            "skipped_months": [],
            "months": {},
            "month_over_month_map_share_shift": [],
            "stability_summary": {
                "status": "insufficient_history",
                "reason": "no_valid_timestamp_rows",
            },
        }

    candidate_maps = sorted(work["candidate_map"].dropna().astype(str).unique().tolist())
    observed_months = sorted(work["calendar_month"].dropna().astype(str).unique().tolist())
    months: Dict[str, Any] = {}
    skipped_months: List[Dict[str, Any]] = []
    month_over_month: List[Dict[str, Any]] = []
    prior_month: Optional[str] = None
    prior_actual_share: Optional[Dict[str, float]] = None
    month_logloss_values: List[float] = []
    month_brier_values: List[float] = []
    month_gap_tvds: List[float] = []

    for month_key, month_df in work.groupby("calendar_month", sort=True):
        row_count = int(len(month_df))
        if row_count < min_samples_per_month:
            skipped_months.append(
                {
                    "month": str(month_key),
                    "row_count": row_count,
                    "reason": "insufficient_rows",
                }
            )
            continue

        month_metrics = _binary_metrics(
            month_df["y_true"].to_numpy(dtype=int),
            month_df["y_prob"].to_numpy(dtype=float),
        )
        positive_counts = (
            month_df.loc[month_df["y_true"].astype(int) == 1, "candidate_map"].value_counts().astype(float)
        )
        predicted_counts = month_df.groupby("candidate_map")["y_prob"].sum().astype(float)
        actual_share = _normalized_share(positive_counts, candidate_maps)
        predicted_share = _normalized_share(predicted_counts, candidate_maps)
        prediction_gap_tvd = _distribution_total_variation_distance(actual_share, predicted_share)

        month_node: Dict[str, Any] = {
            **month_metrics,
            "actual_positive_map_share": actual_share,
            "predicted_positive_map_share": predicted_share,
            "map_share_prediction_gap_tvd": float(prediction_gap_tvd),
        }

        if prior_month is not None and prior_actual_share is not None:
            shift_tvd = _distribution_total_variation_distance(prior_actual_share, actual_share)
            month_over_month.append(
                {
                    "from_month": prior_month,
                    "to_month": str(month_key),
                    "map_share_shift_tvd": float(shift_tvd),
                }
            )
            month_node["prior_month_map_share_shift_tvd"] = float(shift_tvd)

        months[str(month_key)] = month_node
        prior_month = str(month_key)
        prior_actual_share = actual_share
        month_logloss_values.append(float(month_metrics["binary_logloss"]))
        month_brier_values.append(float(month_metrics["row_brier"]))
        month_gap_tvds.append(float(prediction_gap_tvd))

    eligible_month_count = int(len(months))
    shift_values = [float(row["map_share_shift_tvd"]) for row in month_over_month]
    if eligible_month_count >= 2:
        stability_summary: Dict[str, Any] = {
            "status": "ok",
            "row_binary_logloss_mean": float(np.mean(month_logloss_values)),
            "row_binary_logloss_std": float(np.std(month_logloss_values)),
            "row_binary_logloss_range": float(max(month_logloss_values) - min(month_logloss_values)),
            "row_brier_mean": float(np.mean(month_brier_values)),
            "row_brier_std": float(np.std(month_brier_values)),
            "row_brier_range": float(max(month_brier_values) - min(month_brier_values)),
            "mean_map_share_prediction_gap_tvd": float(np.mean(month_gap_tvds)),
            "max_map_share_prediction_gap_tvd": float(max(month_gap_tvds)),
            "mean_adjacent_map_share_shift_tvd": float(np.mean(shift_values)) if shift_values else 0.0,
            "max_adjacent_map_share_shift_tvd": float(max(shift_values)) if shift_values else 0.0,
        }
    else:
        stability_summary = {
            "status": "insufficient_history",
            "reason": "fewer_than_two_eligible_months",
        }

    return {
        "time_column": time_col,
        "min_samples_per_month": int(min_samples_per_month),
        "observed_month_count": int(len(observed_months)),
        "eligible_month_count": eligible_month_count,
        "skipped_months": skipped_months,
        "months": months,
        "month_over_month_map_share_shift": month_over_month,
        "stability_summary": stability_summary,
    }


def compute_calibration_metrics(
    y_true: np.ndarray,
    y_prob: np.ndarray,
    *,
    n_bins: int,
) -> Dict[str, Any]:
    if n_bins < 2:
        raise ValueError("n_bins must be >= 2")
    y = y_true.astype(int)
    p = np.clip(y_prob.astype(float), 0.0, 1.0)

    edges = np.linspace(0.0, 1.0, n_bins + 1)
    bin_ids = np.digitize(p, edges[1:-1], right=False)
    total = max(len(y), 1)

    bins: List[Dict[str, Any]] = []
    weighted_abs_error = 0.0
    max_abs_error = 0.0

    for i in range(n_bins):
        mask = bin_ids == i
        count = int(mask.sum())
        if count == 0:
            bins.append(
                {
                    "bin_index": i,
                    "lower": float(edges[i]),
                    "upper": float(edges[i + 1]),
                    "count": 0,
                    "mean_pred": None,
                    "observed_rate": None,
                    "abs_gap": None,
                }
            )
            continue

        mean_pred = float(np.mean(p[mask]))
        observed = float(np.mean(y[mask]))
        abs_gap = abs(mean_pred - observed)
        weighted_abs_error += (count / total) * abs_gap
        max_abs_error = max(max_abs_error, abs_gap)

        bins.append(
            {
                "bin_index": i,
                "lower": float(edges[i]),
                "upper": float(edges[i + 1]),
                "count": count,
                "mean_pred": mean_pred,
                "observed_rate": observed,
                "abs_gap": abs_gap,
            }
        )

    return {
        "row_count": int(len(y)),
        "bin_count": int(n_bins),
        "expected_calibration_error": float(weighted_abs_error),
        "max_calibration_error": float(max_abs_error),
        "binary_logloss": _safe_logloss(y, np.clip(p, 1e-12, 1.0 - 1e-12)),
        "row_brier": float(np.mean((y - p) ** 2)),
        "bins": bins,
    }


def _line(points: Sequence[tuple[float, float]], color: str, stroke_width: int = 2) -> str:
    joined = " ".join(f"{x:.2f},{y:.2f}" for x, y in points)
    return f'<polyline fill="none" stroke="{color}" stroke-width="{stroke_width}" points="{joined}" />'


def build_reliability_svg(calibration_by_target: Dict[str, Dict[str, Any]]) -> str:
    width = 760
    height = 520
    left = 80
    right = 40
    top = 40
    bottom = 80
    plot_w = width - left - right
    plot_h = height - top - bottom

    def project(x: float, y: float) -> tuple[float, float]:
        px = left + x * plot_w
        py = top + (1.0 - y) * plot_h
        return px, py

    palette = ["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00"]

    lines: List[str] = []
    legend: List[str] = []
    for i, (target, node) in enumerate(sorted(calibration_by_target.items())):
        color = palette[i % len(palette)]
        bins = node.get("bins", [])
        points: List[tuple[float, float]] = []
        for bucket in bins:
            mp = bucket.get("mean_pred")
            obs = bucket.get("observed_rate")
            if mp is None or obs is None:
                continue
            points.append(project(float(mp), float(obs)))
        if len(points) >= 2:
            lines.append(_line(points, color))
        for pt in points:
            lines.append(f'<circle cx="{pt[0]:.2f}" cy="{pt[1]:.2f}" r="3" fill="{color}" />')
        ece = node.get("expected_calibration_error")
        ece_txt = f"{float(ece):.4f}" if ece is not None else "n/a"
        legend.append(
            f'<text x="{left}" y="{top + 18 * (i + 1):.1f}" font-size="13" fill="{color}">'
            f"{target} (ECE={ece_txt})</text>"
        )

    diag = _line([project(0.0, 0.0), project(1.0, 1.0)], "#555555", stroke_width=1)
    axes = [
        f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" stroke="#222222" stroke-width="1" />',
        (
            f'<line x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" y2="{top + plot_h}" '
            'stroke="#222222" stroke-width="1" />'
        ),
    ]

    ticks: List[str] = []
    for i in range(6):
        v = i / 5
        x, y = project(v, 0.0)
        ticks.append(
            f'<line x1="{x:.2f}" y1="{top + plot_h:.2f}" x2="{x:.2f}" y2="{top + plot_h + 6:.2f}" '
            'stroke="#444444" stroke-width="1" />'
        )
        ticks.append(
            f'<text x="{x - 8:.2f}" y="{top + plot_h + 22:.2f}" font-size="12" fill="#222222">{v:.1f}</text>'
        )
        x2, y2 = project(0.0, v)
        ticks.append(
            f'<line x1="{left - 6:.2f}" y1="{y2:.2f}" x2="{left:.2f}" y2="{y2:.2f}" '
            'stroke="#444444" stroke-width="1" />'
        )
        ticks.append(f'<text x="{left - 34:.2f}" y="{y2 + 4:.2f}" font-size="12" fill="#222222">{v:.1f}</text>')

    generated = datetime.now(timezone.utc).isoformat()
    body = "\n".join(axes + [diag] + ticks + lines + legend)
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">\n'
        '  <rect width="100%" height="100%" fill="white" />\n'
        '  <text x="80" y="24" font-size="16" font-family="Arial" fill="#111111">Reliability Plot (Rolling Backtests)</text>\n'
        f'  <text x="80" y="500" font-size="11" font-family="Arial" fill="#666666">Generated: {generated}</text>\n'
        '  <text x="340" y="478" font-size="13" font-family="Arial" fill="#111111">Mean Predicted Probability</text>\n'
        '  <text x="14" y="250" font-size="13" font-family="Arial" fill="#111111" transform="rotate(-90 14 250)">Observed Positive Rate</text>\n'
        f"{body}\n"
        "</svg>\n"
    )


def write_backtest_artifacts(
    reports_dir: Path,
    summary: Dict[str, Any],
) -> Dict[str, str]:
    reports_dir.mkdir(parents=True, exist_ok=True)
    summary_path = reports_dir / "backtest_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    calibration_by_target = {
        target: (node.get("calibration") or {})
        for target, node in (summary.get("targets") or {}).items()
    }

    calibration_json_path = reports_dir / "reliability_plot.json"
    calibration_json_path.write_text(json.dumps(calibration_by_target, indent=2), encoding="utf-8")

    svg = build_reliability_svg(calibration_by_target)
    reliability_svg_path = reports_dir / "reliability_plot.svg"
    reliability_svg_path.write_text(svg, encoding="utf-8")

    return {
        "backtest_summary_json": str(summary_path.resolve()),
        "reliability_plot_json": str(calibration_json_path.resolve()),
        "reliability_plot_svg": str(reliability_svg_path.resolve()),
    }

