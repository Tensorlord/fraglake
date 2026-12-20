"""Applying a model version to a design: prediction rows per predictor, status and reason, evaluation.

``score`` gives two long frames, one row per (fixture, predictor) and per (fixture, map, predictor), predictors
``model``, ``rank``, ``elo``. Each row holds ``p_team1_win`` and ``p_team2_win``: the second is the same model on
the swapped orientation (every team1 - team2 input negated), which the sanity gate checks against the first.

Status: a fixture that fails the sufficiency rule (``design.reason_series`` / ``reason_map``) gets
``no_prediction`` and that reason for every predictor. Of the others, a missing probability means:

- Elo reference: a team has no Elo rating yet (its first day) -> ``insufficient_team_history``;
- model series: no active-pool map and no fallback probability -> ``no_active_pool_and_no_fallback``;
- anything else stays ``predicted`` with a missing probability, which the sanity gate refuses (fail closed).
"""
from __future__ import annotations

from collections.abc import Mapping

import numpy as np
import pandas as pd

from .model import FALLBACK_FLAG, MODEL, MatchWinnerModel
from .references import ELO, MAP_FEATURES, RANK, SERIES_FEATURES
from .sufficiency import INSUFFICIENT_TEAM_HISTORY, NO_ACTIVE_POOL_AND_NO_FALLBACK

PREDICTORS = (MODEL, RANK, ELO)
PREDICTED = "predicted"
NO_PREDICTION = "no_prediction"
LOG_LOSS_CLIP = 1e-6  # research metrics.ll_vec clip
_INTERACTIONS = ("lrd_bo1", "unr_bo1", "elo_bo1", "elo_bo5")  # formed by references from swapped inputs


def swap_columns(model: MatchWinnerModel) -> tuple[str, ...]:
    """Every team1 - team2 input of the model and its references (negated to swap the teams)."""
    s = model.settings
    names = {*s.map_features, *s.pool_map_features, *s.map_free_features}
    for features in (*MAP_FEATURES.values(), *SERIES_FEATURES.values()):
        names.update(features)
    return tuple(sorted(names - set(_INTERACTIONS)))


def swapped(rows: pd.DataFrame, columns: tuple[str, ...]) -> pd.DataFrame:
    out = rows.copy()
    for column in columns:
        if column in out:
            out[column] = -out[column].astype(float)
    return out


def _long(base: pd.DataFrame, keys: list[str], reason: pd.Series, probabilities: dict[str, tuple],
          model_id: str | None, extra: dict[str, pd.Series] | None = None) -> pd.DataFrame:
    parts = []
    for predictor in PREDICTORS:
        p1, p2, own_reason = probabilities[predictor]
        frame = base[keys].copy()
        frame["predictor"] = predictor
        frame["model_content_id"] = model_id
        status_reason = reason.where(reason.notna(), own_reason)
        frame["status"] = np.where(status_reason.isna(), PREDICTED, NO_PREDICTION)
        frame["reason"] = status_reason.astype(object).where(status_reason.notna(), None)
        predicted = frame.status.to_numpy() == PREDICTED
        frame["p_team1_win"] = np.where(predicted, p1, np.nan)
        frame["p_team2_win"] = np.where(predicted, p2, np.nan)
        for name, values in (extra or {}).items():
            frame[name] = values.to_numpy() if predictor == MODEL else False
        parts.append(frame)
    return pd.concat(parts, ignore_index=True)


def score(model: MatchWinnerModel, model_id: str | None, match: pd.DataFrame,
          maps: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Series and map prediction rows of the design frames ``match`` and ``maps`` (one fixture per match)."""
    match = match.reset_index(drop=True)
    maps = maps.reset_index(drop=True)
    if match.hltv_match_id.duplicated().any():
        raise ValueError("score: a match appears in two fixtures of one call")
    columns = swap_columns(model)
    nan = np.full(len(match), np.nan)

    ok = match.reason_series.isna().to_numpy()
    series = {k: (nan.copy(), nan.copy()) for k in PREDICTORS}
    fallback = np.zeros(len(match), dtype=bool)
    if ok.any():
        rows = match[ok]
        pool = maps[maps.in_active_pool & maps.hltv_match_id.isin(rows.hltv_match_id)]
        forward = model.predict_series(rows, pool)
        backward = model.predict_series(swapped(rows, columns), swapped(pool, columns))
        for k in PREDICTORS:
            series[k][0][ok] = forward[k].to_numpy(float)
            series[k][1][ok] = backward[k].to_numpy(float)
        fallback[ok] = forward[FALLBACK_FLAG].to_numpy(bool)
    no_reason = pd.Series([None] * len(match), dtype=object)
    own = {RANK: no_reason,
           ELO: pd.Series(np.where(ok & np.isnan(series[ELO][0]), INSUFFICIENT_TEAM_HISTORY, None), dtype=object),
           MODEL: pd.Series(np.where(ok & fallback & np.isnan(series[MODEL][0]), NO_ACTIVE_POOL_AND_NO_FALLBACK,
                                     None), dtype=object)}
    match_rows = _long(match, ["as_of", "hltv_match_id"], match.reason_series,
                       {k: (*series[k], own[k]) for k in PREDICTORS}, model_id,
                       {FALLBACK_FLAG: pd.Series(fallback & (match.reason_series.isna().to_numpy()))})

    nan = np.full(len(maps), np.nan)
    ok = maps.reason_map.isna().to_numpy()
    by_map = {k: (nan.copy(), nan.copy()) for k in PREDICTORS}
    if ok.any():
        rows = maps[ok]
        forward = model.predict_maps(rows)
        backward = model.predict_maps(swapped(rows, columns))
        for k in PREDICTORS:
            by_map[k][0][ok] = forward[k].to_numpy(float)
            by_map[k][1][ok] = backward[k].to_numpy(float)
    no_reason = pd.Series([None] * len(maps), dtype=object)
    own = {MODEL: no_reason, RANK: no_reason,
           ELO: pd.Series(np.where(ok & np.isnan(by_map[ELO][0]), INSUFFICIENT_TEAM_HISTORY, None), dtype=object)}
    map_rows = _long(maps, ["as_of", "hltv_match_id", "map_name"], maps.reason_map,
                     {k: (*by_map[k], own[k]) for k in PREDICTORS}, model_id)
    return match_rows, map_rows


def log_loss(y: np.ndarray, p: np.ndarray) -> float:
    p = np.clip(np.asarray(p, float), LOG_LOSS_CLIP, 1 - LOG_LOSS_CLIP)
    y = np.asarray(y, float)
    return float(-(y * np.log(p) + (1 - y) * np.log(1 - p)).mean()) if len(y) else float("nan")


def scored_outcomes(match_rows: pd.DataFrame, map_rows: pd.DataFrame, match: pd.DataFrame,
                    maps: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Per level, one row per fixture (map) with a known outcome that every predictor predicted: the outcome
    ``y`` and one probability column per predictor (the same rows for all predictors)."""
    out = {}
    for level, rows, design, keys in (("series", match_rows, match, ["as_of", "hltv_match_id"]),
                                      ("map", map_rows, maps, ["as_of", "hltv_match_id", "map_name"])):
        wide = rows.pivot_table(index=keys, columns="predictor", values="p_team1_win", aggfunc="first",
                                dropna=False).reset_index()
        known = design[design.team1_won.notna()][[*keys, "team1_won"]].rename(columns={"team1_won": "y"})
        wide = known.merge(wide, on=keys, how="inner")
        for predictor in PREDICTORS:
            if predictor not in wide:
                wide[predictor] = np.nan
        out[level] = wide.dropna(subset=list(PREDICTORS)).sort_values(keys, ignore_index=True)
    return out


_LEVEL_KEYS = {"series": ["as_of", "hltv_match_id"], "map": ["as_of", "hltv_match_id", "map_name"]}


def evaluate_models(models: Mapping[str, MatchWinnerModel], match: pd.DataFrame,
                    maps: pd.DataFrame) -> dict[str, dict]:
    """Per model name, the log loss of every predictor of that model on the rows of the design frames that every
    predictor of every model scored (the same rows for all models), and the row count, per level."""
    scored = {name: scored_outcomes(*score(model, None, match, maps), match, maps) for name, model in models.items()}
    out: dict[str, dict] = {name: {} for name in models}
    for level, keys in _LEVEL_KEYS.items():
        common = None
        for frames in scored.values():
            common = frames[level][keys] if common is None else common.merge(frames[level][keys], on=keys)
        for name, frames in scored.items():
            frame = frames[level].merge(common, on=keys)
            out[name][level] = {"rows": int(len(frame)),
                                **{predictor: log_loss(frame.y, frame[predictor]) for predictor in PREDICTORS}}
    return out


def evaluate(model: MatchWinnerModel, match: pd.DataFrame, maps: pd.DataFrame) -> dict:
    """Log loss of every predictor on the scored rows (same rows for all predictors) of the design frames."""
    return evaluate_models({"model": model}, match, maps)["model"]
