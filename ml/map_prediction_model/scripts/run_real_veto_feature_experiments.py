from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Any, Dict, List, Mapping, Sequence

import numpy as np
import pandas as pd
from sqlalchemy import create_engine

ROOT_DIR = Path(__file__).resolve().parents[1]
import sys

if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from env_bootstrap import load_project_env
from evaluation import (
    RollingWindowConfig,
    aggregate_backtest_metrics,
    build_rolling_backtest_folds,
    compute_calibration_metrics,
    compute_slice_metrics,
    split_frame_by_fold,
)
from mlflow_utils import MlflowTracker, load_mlflow_tracking_config
from security_secrets import resolve_workload_db_access
import train_map1_model as tmm


ACTIVE_MAPS = ("ancient", "anubis", "dust2", "inferno", "mirage", "nuke", "overpass")
PRIOR_STRENGTH = 5.0
FEATURE_PROFILES = (
    "legacy_baseline",
    "transfer_priors",
    "transfer_interactions",
    "transfer_interactions_no_match_format",
)
MODELS = ("logit", "rf", "gbt")
TARGETS = ("leftover_v2", "team_pick_ordered_v2", "team_pick_unordered_v2")
WEIGHTING_REGIMES = (tmm.SAMPLE_WEIGHTING_UNIFORM, tmm.SAMPLE_WEIGHTING_BALANCED_BEST_OF)
REPORTS_DIR = ROOT_DIR / "reports" / "real_veto_feature_experiments"
DEFAULT_CACHE_DIR = ROOT_DIR / "artifacts" / "materialized_veto_training"
MLFLOW_CONFIG_PATH = ROOT_DIR / "config" / "mlflow.yaml"
DATA_AUDIT = {
    "trainable_match_count_by_best_of": {"1": 267, "3": 3067, "5": 28},
    "excluded_template_mismatch_by_best_of": {"3": 4},
    "bo5_low_confidence_threshold_matches": 25,
}


def _log(message: str) -> None:
    print(message, flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run real veto feature experiments from materialized parquet datasets.")
    parser.add_argument(
        "--cache-dir",
        default=str(DEFAULT_CACHE_DIR),
        help=f"Directory for materialized target parquet datasets (default: {DEFAULT_CACHE_DIR})",
    )
    parser.add_argument(
        "--refresh-cache",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Rebuild parquet datasets from Postgres even if cached files already exist.",
    )
    parser.add_argument(
        "--experiment-stage",
        choices=["shortlist", "full"],
        default="shortlist",
        help="shortlist runs logit across all settings then rf/gbt on top settings; full runs the full matrix.",
    )
    parser.add_argument(
        "--shortlist-size",
        type=int,
        default=2,
        help="Number of feature_profile/weighting settings per target to carry from logit screening into rf/gbt.",
    )
    parser.add_argument(
        "--skip-backtests",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Skip champion rolling backtests to reduce runtime.",
    )
    return parser.parse_args()


@dataclass(frozen=True)
class LoadedData:
    match_base: pd.DataFrame
    team_match_results: pd.DataFrame
    team_map_results: pd.DataFrame
    outcomes: pd.DataFrame
    opportunities: pd.DataFrame
    starters: pd.DataFrame
    rankings: pd.DataFrame


def _iso_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _safe_divide(num: pd.Series | np.ndarray, den: pd.Series | np.ndarray) -> np.ndarray:
    num_arr = np.asarray(num, dtype=float)
    den_arr = np.asarray(den, dtype=float)
    out = np.full_like(num_arr, np.nan, dtype=float)
    mask = den_arr != 0.0
    out[mask] = num_arr[mask] / den_arr[mask]
    return out


def _ensure_datetime(df: pd.DataFrame, columns: Sequence[str]) -> None:
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], utc=False, errors="coerce")


def _query_frames() -> LoadedData:
    load_project_env()
    resolution = resolve_workload_db_access(
        workload="train",
        explicit_db_url=None,
        explicit_expected_role="cs_platform_owner",
        allow_legacy_env=True,
    )
    engine = create_engine(resolution.db_url)
    queries = {
        "match_base": """
            SELECT mb.*
            FROM hltv_ml.v_map_prediction_match_base mb
            JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm
              ON tvm.match_key = mb.match_key
        """,
        "team_match_results": "SELECT * FROM hltv_ml.v_map_prediction_team_match_results",
        "team_map_results": "SELECT * FROM hltv_ml.v_map_prediction_team_map_results",
        "outcomes": "SELECT * FROM hltv_ml.v_map_prediction_v2_match_map_outcomes",
        "opportunities": "SELECT * FROM hltv_ml.v_map_prediction_v2_team_map_opportunities",
        "starters": """
            SELECT match_key, starting_team_hltv_id, starting_team_side, starter_derivation_status
            FROM hltv_ml.v_map_prediction_ordered_starter_derivation
        """,
        "rankings": """
            SELECT hltv_team_id, snapshot_date, hltv_world_rank, hltv_points
            FROM hltv_metadata_bronze.fact_team_rankings
        """,
    }
    frames = {name: pd.read_sql_query(sql, engine) for name, sql in queries.items()}
    for frame_name in ("match_base", "team_match_results", "team_map_results", "outcomes", "opportunities"):
        _ensure_datetime(frames[frame_name], ["match_datetime", "match_date"])
    _ensure_datetime(frames["rankings"], ["snapshot_date"])
    return LoadedData(**frames)


def _compute_prior_rollups(
    df: pd.DataFrame,
    *,
    group_cols: Sequence[str],
    prefix: str,
) -> pd.DataFrame:
    work = df.sort_values(["match_datetime", "match_key", "candidate_map", "team_role"]).copy()
    pieces: List[pd.DataFrame] = []
    for _, group in work.groupby(list(group_cols), sort=False, dropna=False):
        g = group.sort_values(["match_datetime", "match_key"]).copy()
        idx = pd.DatetimeIndex(pd.to_datetime(g["match_datetime"], errors="coerce"))
        out = pd.DataFrame(index=g.index)
        ones = pd.Series(np.ones(len(g), dtype=float), index=idx)
        out[f"{prefix}_opportunity_count_all"] = np.arange(len(g), dtype=float)
        out[f"{prefix}_ban_count_all"] = g["team_ban_flag"].astype(float).cumsum().shift(fill_value=0.0)
        out[f"{prefix}_pick_count_all"] = g["team_pick_flag"].astype(float).cumsum().shift(fill_value=0.0)
        out[f"{prefix}_leftover_count_all"] = g["is_leftover_map"].astype(float).cumsum().shift(fill_value=0.0)
        out[f"{prefix}_first_ban_count_all"] = g["team_first_ban_flag"].astype(float).cumsum().shift(fill_value=0.0)
        out[f"{prefix}_second_ban_count_all"] = g["team_second_ban_flag"].astype(float).cumsum().shift(fill_value=0.0)
        out[f"{prefix}_first_pick_count_all"] = g["team_first_pick_flag"].astype(float).cumsum().shift(fill_value=0.0)
        for days in (30, 90):
            out[f"{prefix}_opportunity_count_{days}d"] = ones.rolling(f"{days}D", closed="left").sum().fillna(0.0).to_numpy()
            out[f"{prefix}_ban_count_{days}d"] = (
                pd.Series(g["team_ban_flag"].astype(float).to_numpy(), index=idx)
                .rolling(f"{days}D", closed="left")
                .sum()
                .fillna(0.0)
                .to_numpy()
            )
            out[f"{prefix}_pick_count_{days}d"] = (
                pd.Series(g["team_pick_flag"].astype(float).to_numpy(), index=idx)
                .rolling(f"{days}D", closed="left")
                .sum()
                .fillna(0.0)
                .to_numpy()
            )
            out[f"{prefix}_leftover_count_{days}d"] = (
                pd.Series(g["is_leftover_map"].astype(float).to_numpy(), index=idx)
                .rolling(f"{days}D", closed="left")
                .sum()
                .fillna(0.0)
                .to_numpy()
            )
        pieces.append(out)
    result = pd.concat(pieces).sort_index()
    for scope in ("all", "30d", "90d"):
        opp_col = f"{prefix}_opportunity_count_{scope}" if scope != "all" else f"{prefix}_opportunity_count_all"
        if scope == "all":
            ban_col = f"{prefix}_ban_count_all"
            pick_col = f"{prefix}_pick_count_all"
            leftover_col = f"{prefix}_leftover_count_all"
            first_ban_col = f"{prefix}_first_ban_count_all"
            second_ban_col = f"{prefix}_second_ban_count_all"
            first_pick_col = f"{prefix}_first_pick_count_all"
        else:
            ban_col = f"{prefix}_ban_count_{scope}"
            pick_col = f"{prefix}_pick_count_{scope}"
            leftover_col = f"{prefix}_leftover_count_{scope}"
            first_ban_col = None
            second_ban_col = None
            first_pick_col = None
        result[f"{prefix}_ban_rate_{scope}"] = _safe_divide(result[ban_col], result[opp_col])
        result[f"{prefix}_pick_rate_{scope}"] = _safe_divide(result[pick_col], result[opp_col])
        result[f"{prefix}_leftover_rate_{scope}"] = _safe_divide(result[leftover_col], result[opp_col])
        if first_ban_col:
            result[f"{prefix}_first_ban_rate_all"] = _safe_divide(result[first_ban_col], result[opp_col])
            result[f"{prefix}_second_ban_rate_all"] = _safe_divide(result[second_ban_col], result[opp_col])
            result[f"{prefix}_first_pick_rate_all"] = _safe_divide(result[first_pick_col], result[opp_col])
    return result


def _attach_history_features(opportunities: pd.DataFrame) -> pd.DataFrame:
    work = opportunities.copy()
    team_all = _compute_prior_rollups(work, group_cols=("team_hltv_id", "candidate_map"), prefix="team")
    team_same_bo = _compute_prior_rollups(work, group_cols=("team_hltv_id", "candidate_map", "best_of"), prefix="team_same_bo")
    global_best_of = _compute_prior_rollups(work, group_cols=("best_of", "candidate_map"), prefix="global")
    work = pd.concat([work, team_all, team_same_bo, global_best_of], axis=1)

    work["global_team_ban_rate_best_of_all"] = work["global_ban_rate_all"]
    work["global_team_pick_rate_best_of_all"] = work["global_pick_rate_all"]
    work["global_leftover_rate_best_of_all"] = work["global_leftover_rate_all"]

    for scope in ("all", "30d", "90d"):
        opp_col = f"team_opportunity_count_{scope}" if scope != "all" else "team_opportunity_count_all"
        prior_ban = work["global_team_ban_rate_best_of_all"].fillna(0.0)
        prior_pick = work["global_team_pick_rate_best_of_all"].fillna(0.0)
        prior_leftover = work["global_leftover_rate_best_of_all"].fillna(0.0)
        work[f"team_ban_rate_{scope}_smoothed"] = (
            work[f"team_ban_count_{scope}" if scope != "all" else "team_ban_count_all"].fillna(0.0)
            + PRIOR_STRENGTH * prior_ban
        ) / (work[opp_col].fillna(0.0) + PRIOR_STRENGTH)
        work[f"team_pick_rate_{scope}_smoothed"] = (
            work[f"team_pick_count_{scope}" if scope != "all" else "team_pick_count_all"].fillna(0.0)
            + PRIOR_STRENGTH * prior_pick
        ) / (work[opp_col].fillna(0.0) + PRIOR_STRENGTH)
        work[f"team_leftover_rate_{scope}_smoothed"] = (
            work[f"team_leftover_count_{scope}" if scope != "all" else "team_leftover_count_all"].fillna(0.0)
            + PRIOR_STRENGTH * prior_leftover
        ) / (work[opp_col].fillna(0.0) + PRIOR_STRENGTH)
    work["team_keep_rate_all_smoothed"] = np.maximum(
        0.0,
        1.0 - work["team_ban_rate_all_smoothed"].fillna(0.0) - work["team_pick_rate_all_smoothed"].fillna(0.0),
    )
    work["team_keep_rate_90d_smoothed"] = np.maximum(
        0.0,
        1.0 - work["team_ban_rate_90d_smoothed"].fillna(0.0) - work["team_pick_rate_90d_smoothed"].fillna(0.0),
    )
    work["team_ban_rate_same_bo"] = _safe_divide(work["team_same_bo_ban_count_all"], work["team_same_bo_opportunity_count_all"])
    work["team_pick_rate_same_bo"] = _safe_divide(work["team_same_bo_pick_count_all"], work["team_same_bo_opportunity_count_all"])
    work["team_leftover_rate_same_bo"] = _safe_divide(
        work["team_same_bo_leftover_count_all"],
        work["team_same_bo_opportunity_count_all"],
    )
    return work


def _attach_team_match_form(opportunities: pd.DataFrame, team_match_results: pd.DataFrame) -> pd.DataFrame:
    work = opportunities.sort_values(["team_hltv_id", "match_datetime", "match_key"]).copy()
    source = team_match_results.sort_values(["team_hltv_id", "match_datetime", "match_key"]).copy()
    pieces: List[pd.DataFrame] = []
    for team_id, group in work.groupby("team_hltv_id", sort=False):
        g = group.copy()
        src = source.loc[source["team_hltv_id"] == team_id].copy()
        out = pd.DataFrame(index=g.index)
        if src.empty:
            out["team_match_count_all"] = 0.0
            out["team_win_rate_all"] = np.nan
            out["team_match_count_30d"] = 0.0
            out["team_win_rate_30d"] = np.nan
            out["team_match_count_90d"] = 0.0
            out["team_win_rate_90d"] = np.nan
            out["team_days_since_last_match"] = np.nan
            pieces.append(out)
            continue
        src = src.sort_values(["match_datetime", "match_key"]).copy()
        src_idx = pd.DatetimeIndex(src["match_datetime"])
        src["cum_count_all"] = np.arange(1, len(src) + 1, dtype=float)
        src["cum_win_all"] = src["won_flag"].astype(float).cumsum()
        merged = pd.merge_asof(
            g.sort_values(["match_datetime", "match_key"]),
            src[["match_datetime", "cum_count_all", "cum_win_all"]],
            on="match_datetime",
            direction="backward",
            allow_exact_matches=False,
        )
        out["team_match_count_all"] = merged["cum_count_all"].fillna(0.0).to_numpy()
        out["team_win_rate_all"] = _safe_divide(merged["cum_win_all"].fillna(0.0), merged["cum_count_all"].fillna(0.0))
        wins = pd.Series(src["won_flag"].astype(float).to_numpy(), index=src_idx)
        for days in (30, 90):
            rows = []
            for match_time in pd.to_datetime(g["match_datetime"], errors="coerce"):
                left = match_time - pd.Timedelta(days=days)
                mask = (src_idx < match_time) & (src_idx >= left)
                count = float(mask.sum())
                win_sum = float(wins.loc[mask].sum()) if count else 0.0
                rows.append((count, win_sum))
            out[f"team_match_count_{days}d"] = [r[0] for r in rows]
            out[f"team_win_rate_{days}d"] = _safe_divide(
                out[f"team_match_count_{days}d"] * 0.0 + np.array([r[1] for r in rows], dtype=float),
                out[f"team_match_count_{days}d"],
            )
        last_match = pd.merge_asof(
            g.sort_values(["match_datetime", "match_key"]),
            src[["match_datetime"]].rename(columns={"match_datetime": "last_match_datetime"}),
            left_on="match_datetime",
            right_on="last_match_datetime",
            direction="backward",
            allow_exact_matches=False,
        )["last_match_datetime"]
        out["team_days_since_last_match"] = (
            (pd.to_datetime(g["match_datetime"], errors="coerce").reset_index(drop=True) - last_match.reset_index(drop=True))
            .dt.total_seconds()
            .div(86400.0)
            .to_numpy()
        )
        pieces.append(out)
    return pd.concat([work, pd.concat(pieces).sort_index()], axis=1)


def _attach_team_map_form(opportunities: pd.DataFrame, team_map_results: pd.DataFrame) -> pd.DataFrame:
    work = opportunities.sort_values(["team_hltv_id", "candidate_map", "match_datetime", "match_key"]).copy()
    source = team_map_results.rename(columns={"map_name": "candidate_map"}).sort_values(
        ["team_hltv_id", "candidate_map", "match_datetime", "match_key"]
    )
    pieces: List[pd.DataFrame] = []
    for (team_id, cmap), group in work.groupby(["team_hltv_id", "candidate_map"], sort=False):
        g = group.copy()
        src = source.loc[(source["team_hltv_id"] == team_id) & (source["candidate_map"] == cmap)].copy()
        out = pd.DataFrame(index=g.index)
        if src.empty:
            out["team_map_played_matches_all"] = 0.0
            out["team_series_wr_when_map_played_all"] = np.nan
            out["team_map_played_matches_180d"] = 0.0
            out["team_series_wr_when_map_played_180d"] = np.nan
            pieces.append(out)
            continue
        src = src.sort_values(["match_datetime", "match_key"]).copy()
        src["cum_count_all"] = np.arange(1, len(src) + 1, dtype=float)
        src["cum_win_all"] = src["map_win_flag"].astype(float).cumsum()
        merged = pd.merge_asof(
            g.sort_values(["match_datetime", "match_key"]),
            src[["match_datetime", "cum_count_all", "cum_win_all"]],
            on="match_datetime",
            direction="backward",
            allow_exact_matches=False,
        )
        out["team_map_played_matches_all"] = merged["cum_count_all"].fillna(0.0).to_numpy()
        out["team_series_wr_when_map_played_all"] = _safe_divide(
            merged["cum_win_all"].fillna(0.0),
            merged["cum_count_all"].fillna(0.0),
        )
        rows = []
        src_times = pd.to_datetime(src["match_datetime"], errors="coerce")
        src_wins = src["map_win_flag"].astype(float).to_numpy()
        for match_time in pd.to_datetime(g["match_datetime"], errors="coerce"):
            left = match_time - pd.Timedelta(days=180)
            mask = (src_times < match_time) & (src_times >= left)
            count = float(mask.sum())
            win_sum = float(src_wins[mask].sum()) if count else 0.0
            rows.append((count, win_sum))
        out["team_map_played_matches_180d"] = [r[0] for r in rows]
        out["team_series_wr_when_map_played_180d"] = _safe_divide(
            np.array([r[1] for r in rows], dtype=float),
            out["team_map_played_matches_180d"],
        )
        pieces.append(out)
    return pd.concat([work, pd.concat(pieces).sort_index()], axis=1)


def _attach_rank_features(match_base: pd.DataFrame, rankings: pd.DataFrame) -> pd.DataFrame:
    base = match_base.sort_values(["match_date", "match_key"]).copy()
    ranks = rankings.sort_values(["snapshot_date", "hltv_team_id"]).copy()

    def _asof_for_team(team_col: str, prefix: str) -> pd.DataFrame:
        pieces: List[pd.DataFrame] = []
        for team_id, group in base.groupby(team_col, sort=False):
            g = group.sort_values(["match_date", "match_key"]).copy()
            src = ranks.loc[ranks["hltv_team_id"] == team_id, ["snapshot_date", "hltv_world_rank", "hltv_points"]].copy()
            out = pd.DataFrame(index=g.index)
            if src.empty:
                out[f"{prefix}_rank_asof"] = np.nan
                out[f"{prefix}_points_asof"] = np.nan
                pieces.append(out)
                continue
            merged = pd.merge_asof(
                g[["match_date"]].sort_values("match_date"),
                src.sort_values("snapshot_date"),
                left_on="match_date",
                right_on="snapshot_date",
                direction="backward",
            )
            out[f"{prefix}_rank_asof"] = merged["hltv_world_rank"].to_numpy()
            out[f"{prefix}_points_asof"] = merged["hltv_points"].to_numpy()
            pieces.append(out)
        return pd.concat(pieces).sort_index()

    x = _asof_for_team("team1_hltv_id", "x")
    y = _asof_for_team("team2_hltv_id", "y")
    out = pd.concat([base, x, y], axis=1)
    out["rank_diff_x_minus_y"] = out["x_rank_asof"] - out["y_rank_asof"]
    out["points_diff_x_minus_y"] = out["x_points_asof"] - out["y_points_asof"]
    return out[
        [
            "match_key",
            "x_rank_asof",
            "y_rank_asof",
            "x_points_asof",
            "y_points_asof",
            "rank_diff_x_minus_y",
            "points_diff_x_minus_y",
        ]
    ]


def _build_team_target_frame(data: LoadedData) -> pd.DataFrame:
    enriched = _attach_history_features(data.opportunities)
    enriched = _attach_team_map_form(enriched, data.team_map_results)
    enriched = _attach_team_match_form(enriched, data.team_match_results)
    match_ranks = _attach_rank_features(data.match_base, data.rankings)
    enriched = enriched.merge(match_ranks, on="match_key", how="left")

    partner_cols = [
        "match_key",
        "candidate_map",
        "team_hltv_id",
        "team_ban_rate_all",
        "team_pick_rate_all",
        "team_leftover_rate_all",
        "team_ban_rate_30d",
        "team_pick_rate_30d",
        "team_leftover_rate_30d",
        "team_ban_rate_90d",
        "team_pick_rate_90d",
        "team_leftover_rate_90d",
        "team_opportunity_count_all",
        "team_opportunity_count_30d",
        "team_opportunity_count_90d",
        "team_ban_rate_all_smoothed",
        "team_pick_rate_all_smoothed",
        "team_leftover_rate_all_smoothed",
        "team_ban_rate_90d_smoothed",
        "team_pick_rate_90d_smoothed",
        "team_leftover_rate_90d_smoothed",
        "team_keep_rate_all_smoothed",
        "team_keep_rate_90d_smoothed",
        "team_map_played_matches_all",
        "team_series_wr_when_map_played_all",
        "team_map_played_matches_180d",
        "team_series_wr_when_map_played_180d",
        "team_match_count_all",
        "team_win_rate_all",
        "team_match_count_30d",
        "team_win_rate_30d",
        "team_match_count_90d",
        "team_win_rate_90d",
        "team_days_since_last_match",
        "team_same_bo_opportunity_count_all",
        "team_ban_rate_same_bo",
        "team_pick_rate_same_bo",
        "team_leftover_rate_same_bo",
    ]
    partner_rename = {
        col: col.replace("team_", "opponent_")
        for col in partner_cols
        if col.startswith("team_") and col != "team_hltv_id"
    }
    partner = enriched[partner_cols].rename(columns=partner_rename)
    merged = enriched.merge(
        partner,
        left_on=["match_key", "candidate_map", "opponent_hltv_id"],
        right_on=["match_key", "candidate_map", "team_hltv_id"],
        how="left",
        suffixes=("", "_drop"),
    )
    drop_cols = [col for col in merged.columns if col.endswith("_drop") or col == "team_hltv_id_drop"]
    if drop_cols:
        merged = merged.drop(columns=drop_cols)

    merged["team_pick_minus_opponent_ban_all_smoothed"] = (
        merged["team_pick_rate_all_smoothed"] - merged["opponent_ban_rate_all_smoothed"]
    )
    merged["team_pick_minus_opponent_ban_90d_smoothed"] = (
        merged["team_pick_rate_90d_smoothed"] - merged["opponent_ban_rate_90d_smoothed"]
    )
    merged["team_ban_minus_opponent_pick_all_smoothed"] = (
        merged["team_ban_rate_all_smoothed"] - merged["opponent_pick_rate_all_smoothed"]
    )
    merged["team_ban_minus_opponent_pick_90d_smoothed"] = (
        merged["team_ban_rate_90d_smoothed"] - merged["opponent_pick_rate_90d_smoothed"]
    )
    merged["opponent_keep_rate_all_smoothed"] = merged["opponent_keep_rate_all_smoothed"]
    merged["team_keep_minus_opponent_keep_all_smoothed"] = (
        merged["team_keep_rate_all_smoothed"] - merged["opponent_keep_rate_all_smoothed"]
    )
    merged["team_keep_times_opponent_keep_all_smoothed"] = (
        merged["team_keep_rate_all_smoothed"] * merged["opponent_keep_rate_all_smoothed"]
    )
    merged["team_rank_asof"] = np.where(
        merged["team_role"] == "team_x",
        merged["x_rank_asof"],
        merged["y_rank_asof"],
    )
    merged["opponent_rank_asof"] = np.where(
        merged["team_role"] == "team_x",
        merged["y_rank_asof"],
        merged["x_rank_asof"],
    )
    merged["rank_diff_team_minus_opponent"] = np.where(
        merged["team_role"] == "team_x",
        merged["rank_diff_x_minus_y"],
        -merged["rank_diff_x_minus_y"],
    )
    merged["team_points_asof"] = np.where(
        merged["team_role"] == "team_x",
        merged["x_points_asof"],
        merged["y_points_asof"],
    )
    merged["opponent_points_asof"] = np.where(
        merged["team_role"] == "team_x",
        merged["y_points_asof"],
        merged["x_points_asof"],
    )
    merged["points_diff_team_minus_opponent"] = np.where(
        merged["team_role"] == "team_x",
        merged["points_diff_x_minus_y"],
        -merged["points_diff_x_minus_y"],
    )
    return merged


def _build_leftover_frame(team_frame: pd.DataFrame) -> pd.DataFrame:
    x = team_frame.loc[team_frame["team_role"] == "team_x"].copy()
    y = team_frame.loc[team_frame["team_role"] == "team_y"].copy()
    x = x.rename(
        columns={
            col: col.replace("team_", "x_").replace("opponent_", "y_")
            for col in x.columns
            if col.startswith("team_") or col.startswith("opponent_")
        }
    )
    x = x.loc[:, ~x.columns.duplicated()].copy()
    y = y.rename(
        columns={
            col: col.replace("team_", "y_").replace("opponent_", "x_")
            for col in y.columns
            if col.startswith("team_") or col.startswith("opponent_")
        }
    )
    y = y.loc[:, ~y.columns.duplicated()].copy()
    keep_x = [
        "match_key",
        "hltv_match_id",
        "match_datetime",
        "match_date",
        "event_key",
        "event_name",
        "best_of",
        "match_format",
        "x_hltv_id",
        "x_name",
        "y_hltv_id",
        "y_name",
        "candidate_map",
        "is_leftover_map",
        "x_rank_asof",
        "y_rank_asof",
        "x_points_asof",
        "y_points_asof",
        "rank_diff_x_minus_y",
        "points_diff_x_minus_y",
        "global_team_ban_rate_best_of_all",
        "global_team_pick_rate_best_of_all",
        "global_leftover_rate_best_of_all",
    ] + [
        c
        for c in x.columns
        if (c.startswith("x_") or c.startswith("y_"))
        and c
        not in {
            "x_rank_asof",
            "y_rank_asof",
            "x_points_asof",
            "y_points_asof",
            "x_hltv_id",
            "x_name",
            "y_hltv_id",
            "y_name",
        }
    ]
    keep_x = list(dict.fromkeys(keep_x))
    keep_y = ["match_key", "candidate_map"] + [
        c
        for c in y.columns
        if (c.startswith("x_") or c.startswith("y_"))
        and c
        not in {
            "x_rank_asof",
            "y_rank_asof",
            "x_points_asof",
            "y_points_asof",
            "x_hltv_id",
            "x_name",
            "y_hltv_id",
            "y_name",
        }
    ]
    keep_y = list(dict.fromkeys(keep_y))
    merged = x[keep_x].merge(y[keep_y], on=["match_key", "candidate_map"], how="left", suffixes=("", "_dup"))
    dup_cols = [col for col in merged.columns if col.endswith("_dup")]
    if dup_cols:
        merged = merged.drop(columns=dup_cols)
    merged = merged.rename(
        columns={
            "x_hltv_id": "team_x_hltv_id",
            "x_name": "team_x_name",
            "y_hltv_id": "team_y_hltv_id",
            "y_name": "team_y_name",
            "is_leftover_map": "is_leftover_label",
        }
    )
    merged["combined_pick_rate_all_smoothed"] = (
        merged["x_pick_rate_all_smoothed"] + merged["y_pick_rate_all_smoothed"]
    )
    merged["combined_ban_rate_all_smoothed"] = merged["x_ban_rate_all_smoothed"] + merged["y_ban_rate_all_smoothed"]
    merged["combined_leftover_rate_all_smoothed"] = (
        merged["x_leftover_rate_all_smoothed"] + merged["y_leftover_rate_all_smoothed"]
    )
    return merged


def _resolve_profile_columns(df: pd.DataFrame, target_name: str, profile_name: str) -> List[str]:
    exclude = {
        "match_key",
        "hltv_match_id",
        "match_datetime",
        "match_date",
        "event_key",
        "event_name",
        "team_hltv_id",
        "team_name",
        "opponent_hltv_id",
        "opponent_name",
        "team_x_hltv_id",
        "team_x_name",
        "team_y_hltv_id",
        "team_y_name",
        "starting_team_hltv_id",
        "starting_team_side",
        "starter_derivation_status",
    }
    exclude.update(spec.label_col for spec in (tmm.TARGET_SPECS[t] for t in TARGETS))
    candidate = [
        col
        for col in df.columns
        if col not in exclude
        and not col.endswith("_flag")
        and "_flag_" not in col
    ]
    baseline = [
        col
        for col in candidate
        if not any(token in col for token in ("_smoothed", "global_", "keep_", "opportunity_count"))
    ]
    prior_cols = [col for col in candidate if any(token in col for token in ("global_", "opportunity_count", "_smoothed"))]
    interaction_cols = [
        col
        for col in candidate
        if any(token in col for token in ("keep_", "pick_minus_", "ban_minus_", "combined_"))
    ]
    if profile_name == "legacy_baseline":
        resolved = baseline
    elif profile_name == "transfer_priors":
        resolved = sorted(set(baseline + prior_cols))
    elif profile_name == "transfer_interactions":
        resolved = sorted(set(baseline + prior_cols + interaction_cols))
    elif profile_name == "transfer_interactions_no_match_format":
        resolved = [col for col in sorted(set(baseline + prior_cols + interaction_cols)) if col != "match_format"]
    else:
        raise ValueError(f"Unsupported feature profile: {profile_name}")
    return resolved


def _build_target_frames(data: LoadedData) -> Dict[str, pd.DataFrame]:
    team_frame = _build_team_target_frame(data)
    ordered = (
        team_frame.merge(data.starters, on="match_key", how="left")
        .loc[lambda d: (d["best_of"].isin([3, 5])) & (d["starter_derivation_status"] == "ok")]
        .copy()
    )
    ordered = ordered.rename(columns={"team_pick_flag": "is_team_pick_ordered_label"})
    unordered = team_frame.loc[team_frame["best_of"].isin([3, 5])].copy()
    unordered = unordered.rename(columns={"team_pick_flag": "is_team_pick_unordered_label"})
    leftover = _build_leftover_frame(team_frame)
    return {
        "leftover_v2": leftover,
        "team_pick_ordered_v2": ordered,
        "team_pick_unordered_v2": unordered,
    }


def _cache_manifest_path(cache_dir: Path) -> Path:
    return cache_dir / "manifest.json"


def _materialization_signature() -> Dict[str, Any]:
    return {
        "active_maps": list(ACTIVE_MAPS),
        "prior_strength": PRIOR_STRENGTH,
        "targets": list(TARGETS),
        "feature_profiles": list(FEATURE_PROFILES),
        "data_audit": dict(DATA_AUDIT),
        "version": "veto_materialized_training_v1",
    }


def _write_materialized_cache(cache_dir: Path, target_frames: Mapping[str, pd.DataFrame]) -> Dict[str, Any]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "generated_utc": _iso_now(),
        "signature": _materialization_signature(),
        "targets": {},
    }
    for target_name, df in target_frames.items():
        parquet_path = cache_dir / f"{target_name}.parquet"
        df.to_parquet(parquet_path, index=False, compression="zstd")
        manifest["targets"][target_name] = {
            "path": str(parquet_path.resolve()),
            "row_count": int(len(df)),
            "match_count": int(df["match_key"].nunique()) if "match_key" in df.columns else None,
            "column_count": int(len(df.columns)),
        }
    _cache_manifest_path(cache_dir).write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def _load_materialized_cache(cache_dir: Path) -> tuple[Dict[str, pd.DataFrame], Dict[str, Any]] | tuple[None, None]:
    manifest_path = _cache_manifest_path(cache_dir)
    if not manifest_path.exists():
        return None, None
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("signature") != _materialization_signature():
        return None, None
    target_frames: Dict[str, pd.DataFrame] = {}
    for target_name in TARGETS:
        target_node = (manifest.get("targets") or {}).get(target_name) or {}
        parquet_path = Path(str(target_node.get("path") or "")).expanduser()
        if not parquet_path.exists():
            return None, None
        target_frames[target_name] = pd.read_parquet(parquet_path)
    return target_frames, manifest


def load_or_build_materialized_target_frames(
    *,
    cache_dir: Path,
    refresh_cache: bool,
) -> tuple[Dict[str, pd.DataFrame], Dict[str, Any]]:
    if not refresh_cache:
        cached_frames, manifest = _load_materialized_cache(cache_dir)
        if cached_frames is not None and manifest is not None:
            _log(f"[cache] loaded materialized parquet targets from {cache_dir}")
            return cached_frames, manifest

    _log("[cache] building materialized parquet targets from Postgres source views")
    data = _query_frames()
    target_frames = _build_target_frames(data)
    manifest = _write_materialized_cache(cache_dir, target_frames)
    _log(f"[cache] wrote materialized parquet targets to {cache_dir}")
    return target_frames, manifest


def _build_prediction_rows(
    df: pd.DataFrame,
    *,
    target_name: str,
    prob: np.ndarray,
) -> pd.DataFrame:
    spec = tmm.TARGET_SPECS[target_name]
    cols = ["match_key", "match_datetime", "best_of", "match_format", "candidate_map", spec.label_col]
    for extra in ("team_role", "starting_team_side", "x_rank_asof", "y_rank_asof"):
        if extra in df.columns:
            cols.append(extra)
    out = df.loc[:, cols].copy()
    out["y_true"] = out[spec.label_col].astype(int)
    out["y_prob"] = prob.astype(float)
    return out


def _run_holdout_combo(
    df: pd.DataFrame,
    *,
    target_name: str,
    model_name: str,
    feature_profile: str,
    weighting_regime: str,
) -> Dict[str, Any]:
    spec = tmm.TARGET_SPECS[target_name]
    split = tmm.split_by_time(df, test_fraction=0.2, min_test_matches=100)
    feature_columns = _resolve_profile_columns(split.train_df, target_name, feature_profile)
    pipeline, metrics, _, _, _, _ = tmm.train_and_evaluate(
        model_name,
        split,
        spec,
        random_state=42,
        feature_columns=feature_columns,
        sample_weighting_regime=weighting_regime,
    )
    prob = tmm.predict_target_probabilities(pipeline, split.test_df, target_spec=spec, feature_columns=feature_columns)
    prediction_rows = _build_prediction_rows(split.test_df, target_name=target_name, prob=prob)
    slice_dims = tmm.resolve_target_slice_dimensions(target_name, prediction_rows)
    slices = compute_slice_metrics(prediction_rows, min_samples_per_slice=20, extra_dimensions=slice_dims)
    calibration = compute_calibration_metrics(
        prediction_rows["y_true"].to_numpy(dtype=int),
        prediction_rows["y_prob"].to_numpy(dtype=float),
        n_bins=10,
    )
    return {
        "target": target_name,
        "model": model_name,
        "feature_profile": feature_profile,
        "weighting_regime": weighting_regime,
        "feature_columns": feature_columns,
        "train_metrics": metrics["train"],
        "test_metrics": metrics["test"],
        "test_match_count": int(split.test_df["match_key"].nunique()),
        "test_row_count": int(len(split.test_df)),
        "slice_metrics": slices,
        "calibration": calibration,
    }


def _primary_metric_value(result: Mapping[str, Any]) -> float:
    target_name = str(result["target"])
    metric_name = tmm.TARGET_SPECS[target_name].primary_metric
    return float((result.get("test_metrics") or {}).get(metric_name))


def shortlist_target_feature_settings(
    matrix_results: Sequence[Mapping[str, Any]],
    *,
    target_name: str,
    shortlist_size: int,
) -> List[Dict[str, str]]:
    ranked = sorted(
        (
            row
            for row in matrix_results
            if row.get("target") == target_name and row.get("model") == "logit"
        ),
        key=_primary_metric_value,
    )
    settings: List[Dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for row in ranked:
        key = (str(row["feature_profile"]), str(row["weighting_regime"]))
        if key in seen:
            continue
        seen.add(key)
        settings.append({"feature_profile": key[0], "weighting_regime": key[1]})
        if len(settings) >= max(1, int(shortlist_size)):
            break
    return settings


def _run_backtest(
    df: pd.DataFrame,
    *,
    target_name: str,
    model_name: str,
    feature_profile: str,
    weighting_regime: str,
) -> Dict[str, Any]:
    spec = tmm.TARGET_SPECS[target_name]
    feature_columns = _resolve_profile_columns(df, target_name, feature_profile)
    folds = build_rolling_backtest_folds(
        df,
        group_col="match_key",
        time_col="match_datetime",
        config=RollingWindowConfig(
            train_window_matches=1200,
            test_window_matches=200,
            stride_matches=200,
            min_train_matches=800,
            min_test_matches=100,
        ),
    )
    fold_metrics: List[Dict[str, Any]] = []
    for fold in folds:
        fold_split = split_frame_by_fold(df, group_col="match_key", fold=fold)
        split = tmm.SplitData(train_df=fold_split["train_df"], test_df=fold_split["test_df"])
        pipeline, metrics, _, _, _, _ = tmm.train_and_evaluate(
            model_name,
            split,
            spec,
            random_state=42,
            feature_columns=feature_columns,
            sample_weighting_regime=weighting_regime,
        )
        prob = tmm.predict_target_probabilities(pipeline, split.test_df, target_spec=spec, feature_columns=feature_columns)
        prediction_rows = _build_prediction_rows(split.test_df, target_name=target_name, prob=prob)
        fold_metrics.append(
            {
                "fold_index": fold.fold_index,
                "train_match_count": fold.train_match_count,
                "test_match_count": fold.test_match_count,
                "test": metrics["test"],
                "calibration": compute_calibration_metrics(
                    prediction_rows["y_true"].to_numpy(dtype=int),
                    prediction_rows["y_prob"].to_numpy(dtype=float),
                    n_bins=10,
                ),
            }
        )
    return aggregate_backtest_metrics(fold_metrics, primary_metric=spec.primary_metric)


def _bo5_confidence_note(result: Mapping[str, Any]) -> str | None:
    slice_metrics = (((result.get("slice_metrics") or {}).get("best_of") or {}).get("metrics") or {})
    bo5 = slice_metrics.get("Bo5")
    if not bo5:
        return "BO5 slice unavailable in test fold."
    if int(bo5.get("row_count", 0) or 0) < DATA_AUDIT["bo5_low_confidence_threshold_matches"]:
        return (
            f"Low confidence: only {int(bo5.get('row_count', 0) or 0)} BO5 candidate rows "
            f"in test data (< {DATA_AUDIT['bo5_low_confidence_threshold_matches']})."
        )
    return None


def _write_reports(report: Mapping[str, Any], run_dir: Path) -> Dict[str, str]:
    run_dir.mkdir(parents=True, exist_ok=True)
    json_path = run_dir / "real_veto_experiment_report.json"
    json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

    lines: List[str] = []
    lines.append("# Real Counter-Strike Veto Feature Experiments")
    lines.append("")
    lines.append(f"- generated_utc: `{report['generated_utc']}`")
    lines.append(f"- experiment_count: `{len(report['matrix_results'])}`")
    lines.append(f"- experiment_stage: `{report['experiment_stage']}`")
    lines.append(f"- cache_manifest: `{report['materialized_cache'].get('manifest_path')}`")
    lines.append(f"- data_audit: `{json.dumps(report['data_audit'], sort_keys=True)}`")
    lines.append("")
    lines.append("## Champions")
    for target_name, champion in report["champions"].items():
        lines.append(
            f"- `{target_name}`: `{champion['model']}` / `{champion['feature_profile']}` / "
            f"`{champion['weighting_regime']}` with primary metric "
            f"`{champion['test_metrics'][tmm.TARGET_SPECS[target_name].primary_metric]:.6f}`"
        )
        note = champion.get("bo5_confidence_note")
        if note:
            lines.append(f"  note: {note}")
    lines.append("")
    lines.append("## Finalist Backtests")
    for target_name, backtest in report["champion_backtests"].items():
        lines.append(
            f"- `{target_name}`: folds=`{backtest['fold_count']}`, "
            f"{report['champions'][target_name]['test_metrics_key']} mean=`{backtest['primary_metric_mean']:.6f}`"
        )
    md_path = run_dir / "real_veto_experiment_report.md"
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"json": str(json_path.resolve()), "markdown": str(md_path.resolve())}


def main() -> None:
    args = parse_args()
    run_started = _iso_now()
    cache_dir = Path(args.cache_dir).expanduser()
    target_frames, cache_manifest = load_or_build_materialized_target_frames(
        cache_dir=cache_dir,
        refresh_cache=bool(args.refresh_cache),
    )
    cache_manifest = dict(cache_manifest)
    cache_manifest["manifest_path"] = str(_cache_manifest_path(cache_dir).resolve())

    mlflow_config = load_mlflow_tracking_config(str(MLFLOW_CONFIG_PATH))
    tracker = MlflowTracker(
        config=mlflow_config,
        run_name=f"real_veto_feature_experiments_{run_started}",
        run_tags={
            "project": "cs_map_prediction",
            "task_scope": "real_veto_feature_experiments",
            "source": "materialized_parquet",
            "experiment_stage": str(args.experiment_stage),
        },
    )

    matrix_results: List[Dict[str, Any]] = []
    try:
        for target_name in TARGETS:
            df_target = target_frames[target_name].copy()
            _log(
                f"[target] {target_name}: rows={len(df_target)} "
                f"matches={df_target['match_key'].nunique()}"
            )
            stage_models = MODELS if args.experiment_stage == "full" else ("logit",)
            for model_name in stage_models:
                for feature_profile in FEATURE_PROFILES:
                    for weighting_regime in WEIGHTING_REGIMES:
                        combo_started = perf_counter()
                        _log(
                            f"[holdout:start] target={target_name} model={model_name} "
                            f"profile={feature_profile} weighting={weighting_regime}"
                        )
                        result = _run_holdout_combo(
                            df_target,
                            target_name=target_name,
                            model_name=model_name,
                            feature_profile=feature_profile,
                            weighting_regime=weighting_regime,
                        )
                        result["test_metrics_key"] = tmm.TARGET_SPECS[target_name].primary_metric
                        result["bo5_confidence_note"] = _bo5_confidence_note(result)
                        matrix_results.append(result)
                        _log(
                            f"[holdout:done] target={target_name} model={model_name} "
                            f"profile={feature_profile} weighting={weighting_regime} "
                            f"metric={result['test_metrics'][result['test_metrics_key']]:.6f} "
                            f"elapsed_s={perf_counter() - combo_started:.2f}"
                        )
                        tracker.log_metrics(
                            result["test_metrics"],
                            prefix=f"{target_name}.{model_name}.{feature_profile}.{weighting_regime}.test",
                        )
            if args.experiment_stage != "full":
                shortlisted_settings = shortlist_target_feature_settings(
                    matrix_results,
                    target_name=target_name,
                    shortlist_size=args.shortlist_size,
                )
                _log(
                    f"[shortlist] {target_name}: "
                    + ", ".join(
                        f"{item['feature_profile']}/{item['weighting_regime']}" for item in shortlisted_settings
                    )
                )
                for shortlisted in shortlisted_settings:
                    for model_name in ("rf", "gbt"):
                        combo_started = perf_counter()
                        _log(
                            f"[holdout:start] target={target_name} model={model_name} "
                            f"profile={shortlisted['feature_profile']} "
                            f"weighting={shortlisted['weighting_regime']}"
                        )
                        result = _run_holdout_combo(
                            df_target,
                            target_name=target_name,
                            model_name=model_name,
                            feature_profile=str(shortlisted["feature_profile"]),
                            weighting_regime=str(shortlisted["weighting_regime"]),
                        )
                        result["test_metrics_key"] = tmm.TARGET_SPECS[target_name].primary_metric
                        result["bo5_confidence_note"] = _bo5_confidence_note(result)
                        matrix_results.append(result)
                        _log(
                            f"[holdout:done] target={target_name} model={model_name} "
                            f"profile={shortlisted['feature_profile']} "
                            f"weighting={shortlisted['weighting_regime']} "
                            f"metric={result['test_metrics'][result['test_metrics_key']]:.6f} "
                            f"elapsed_s={perf_counter() - combo_started:.2f}"
                        )
                        tracker.log_metrics(
                            result["test_metrics"],
                            prefix=(
                                f"{target_name}.{model_name}.{shortlisted['feature_profile']}."
                                f"{shortlisted['weighting_regime']}.test"
                            ),
                        )

        champions: Dict[str, Dict[str, Any]] = {}
        champion_backtests: Dict[str, Dict[str, Any]] = {}
        for target_name in TARGETS:
            spec = tmm.TARGET_SPECS[target_name]
            target_results = [row for row in matrix_results if row["target"] == target_name]
            champion = min(target_results, key=lambda row: float(row["test_metrics"][spec.primary_metric]))
            champions[target_name] = champion
            if not args.skip_backtests:
                combo_started = perf_counter()
                _log(
                    f"[backtest:start] target={target_name} model={champion['model']} "
                    f"profile={champion['feature_profile']} weighting={champion['weighting_regime']}"
                )
                champion_backtests[target_name] = _run_backtest(
                    target_frames[target_name].copy(),
                    target_name=target_name,
                    model_name=champion["model"],
                    feature_profile=champion["feature_profile"],
                    weighting_regime=champion["weighting_regime"],
                )
                _log(
                    f"[backtest:done] target={target_name} model={champion['model']} "
                    f"profile={champion['feature_profile']} weighting={champion['weighting_regime']} "
                    f"metric_mean={champion_backtests[target_name]['primary_metric_mean']:.6f} "
                    f"elapsed_s={perf_counter() - combo_started:.2f}"
                )

        report = {
            "generated_utc": run_started,
            "experiment_stage": str(args.experiment_stage),
            "data_audit": DATA_AUDIT,
            "materialized_cache": cache_manifest,
            "matrix_results": matrix_results,
            "champions": champions,
            "champion_backtests": champion_backtests,
        }
        run_dir = REPORTS_DIR / run_started
        report_paths = _write_reports(report, run_dir)
        tracker.log_artifact(report_paths["json"], artifact_path="reports")
        tracker.log_artifact(report_paths["markdown"], artifact_path="reports")
        print(json.dumps({"run_dir": str(run_dir.resolve()), "report_paths": report_paths}, indent=2))
    finally:
        tracker.close()


if __name__ == "__main__":
    main()
