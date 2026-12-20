"""One model version: fit on matches before a cut day, predict maps and series with references.

A model version (spec "Definitions") holds:

| Part | Research name | Role |
|---|---|---|
| ``map_model`` | ``A2_nopick`` | P(team1 wins map m), before the veto, for any map with features |
| ``pool_series`` | ``B5u_RE`` | series probability from the active-pool mean of a map model, random effect (a, sigma) |
| ``map_free_series`` | ``B4_RE`` | fallback series probability when the match has no active pool (flag ``series_fallback_b4``) |
| ``references`` | ``R_rank``, ``R_elo`` (maps), ``R_rank_clean``, ``R_elo_clean`` (series) | rank-only and Elo-only |

Training rows (research ``exp03_stack.run``, ``exp11_series_effect.re_folds``, ``exp17_ladder.pool_series``):

- map models and map references: map rows with a known outcome and ``train_start <= day < cut``;
- series references: match rows with a known series outcome in the same days;
- random effects: map rows of those days whose series is complete: every map row of the match has a known outcome
  that comes from a demo (``winner_from_demo``); for ``pool_series`` also only matches with pool rows.

The caller decides which rows are trainable: a row that fails the sufficiency rule (a team without a rating as of
the day, ``insufficient_team_history``) must reach this module with a missing outcome, as in the parity reference.
A trainable row with a missing feature is an error.

Inputs (one frame each, team1 - team2 feature differences):

- ``map_rows``: ``hltv_match_id``, ``day``, ``team1_won`` (1, 0 or missing), ``winner_from_demo`` (bool), the
  features of ``map_features``, ``pool_map_features``, ``map_free_features`` and the map reference inputs
  (``references.MAP_FEATURES``); one row per played map.
- ``match_rows``: ``hltv_match_id``, ``day``, ``best_of``, ``team1_won``, the ``map_free_features`` and the series
  reference inputs (``lrd``, ``unr``, ``elo``); one row per match.
- ``pool_rows``: ``hltv_match_id`` and the ``pool_map_features``; one row per (match, active-pool map).

What the model is and the values of its settings come from the job's config (``ModelSettings``); nothing here has
a default.
"""
from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
from dataclasses import dataclass

import numpy as np
import pandas as pd

from .map_model import AntisymmetricLogistic, fit_antisymmetric_logistic
from .references import ReferenceModels, fit_references
from .series_model import (GaussHermite, MapFreeSeriesModel, PoolSeriesModel, fit_random_effect, logit,
                           pool_mean_probability)

SCHEMA_VERSION = 1
MODEL = "model"  # predictor name of the model's own probabilities (next to references.RANK, references.ELO)
FALLBACK_FLAG = "series_fallback_b4"


@dataclass(frozen=True)
class ModelSettings:
    """What to fit: feature lists of the three map models, regularisation, first training day, quadrature."""

    map_features: tuple[str, ...]
    pool_map_features: tuple[str, ...]
    map_free_features: tuple[str, ...]
    C: float
    train_start: dt.date
    gauss_hermite_nodes: int

    def to_dict(self) -> dict:
        return {"map_features": list(self.map_features), "pool_map_features": list(self.pool_map_features),
                "map_free_features": list(self.map_free_features), "C": self.C,
                "train_start": self.train_start.isoformat(), "gauss_hermite_nodes": self.gauss_hermite_nodes}

    @classmethod
    def from_dict(cls, data: Mapping) -> ModelSettings:
        return cls(tuple(data["map_features"]), tuple(data["pool_map_features"]), tuple(data["map_free_features"]),
                   float(data["C"]), dt.date.fromisoformat(data["train_start"]), int(data["gauss_hermite_nodes"]))


@dataclass(frozen=True)
class MatchWinnerModel:
    """A fitted model version; ``cut`` is the first day it was not trained on."""

    settings: ModelSettings
    cut: dt.date
    map_model: AntisymmetricLogistic
    pool_series: PoolSeriesModel
    map_free_series: MapFreeSeriesModel
    references: ReferenceModels
    training: dict

    @property
    def quadrature(self) -> GaussHermite:
        return GaussHermite.of(self.settings.gauss_hermite_nodes)

    def predict_maps(self, map_rows: pd.DataFrame) -> pd.DataFrame:
        """P(team1 wins the map) per row: columns ``model``, ``rank``, ``elo``; missing = no prediction."""
        out = self.references.predict_maps(map_rows)
        out.insert(0, MODEL, self.map_model.predict(map_rows))
        return out

    def predict_series(self, match_rows: pd.DataFrame, pool_rows: pd.DataFrame) -> pd.DataFrame:
        """P(team1 wins the series) per match row: ``model``, ``series_fallback_b4``, ``rank``, ``elo``.

        ``model`` is the pool series model; a match without pool rows gets the map-free fallback and the flag.
        A match whose pool rows have a missing feature gets no prediction (no fallback).
        """
        q = self.quadrature
        has_pool = match_rows["hltv_match_id"].isin(pool_rows["hltv_match_id"]).to_numpy()
        p = np.where(has_pool, self.pool_series.predict(match_rows, pool_rows, q),
                     self.map_free_series.predict(match_rows, q))
        out = self.references.predict_series(match_rows)
        out.insert(0, FALLBACK_FLAG, ~has_pool)
        out.insert(0, MODEL, p)
        return out

    def to_dict(self) -> dict:
        return {"schema_version": SCHEMA_VERSION, "settings": self.settings.to_dict(), "cut": self.cut.isoformat(),
                "map_model": self.map_model.to_dict(), "pool_series": self.pool_series.to_dict(),
                "map_free_series": self.map_free_series.to_dict(), "references": self.references.to_dict(),
                "training": dict(self.training)}

    @classmethod
    def from_dict(cls, data: Mapping) -> MatchWinnerModel:
        if data.get("schema_version") != SCHEMA_VERSION:
            raise ValueError(f"model schema_version {data.get('schema_version')!r}, expected {SCHEMA_VERSION}")
        return cls(ModelSettings.from_dict(data["settings"]), dt.date.fromisoformat(data["cut"]),
                   AntisymmetricLogistic.from_dict(data["map_model"]), PoolSeriesModel.from_dict(data["pool_series"]),
                   MapFreeSeriesModel.from_dict(data["map_free_series"]),
                   ReferenceModels.from_dict(data["references"]), dict(data["training"]))


def fit_model(map_rows: pd.DataFrame, match_rows: pd.DataFrame, pool_rows: pd.DataFrame, cut: dt.date,
              settings: ModelSettings) -> MatchWinnerModel:
    """Fit a model version on rows with ``settings.train_start <= day < cut``."""
    if not settings.train_start < cut:
        raise ValueError(f"cut {cut} must be after train_start {settings.train_start}")
    q = GaussHermite.of(settings.gauss_hermite_nodes)
    yp = map_rows["team1_won"].to_numpy(float)
    ym = match_rows["team1_won"].to_numpy(float)
    in_p = _in_window(map_rows, settings.train_start, cut)
    tr = in_p & ~np.isnan(yp)
    trm = _in_window(match_rows, settings.train_start, cut) & ~np.isnan(ym)
    if not tr.any():
        raise ValueError(f"no map rows with an outcome in [{settings.train_start}, {cut})")
    if not trm.any():
        raise ValueError(f"no match rows with an outcome in [{settings.train_start}, {cut})")
    series = map_rows["hltv_match_id"].to_numpy()
    complete = _complete_series(map_rows)
    trs = complete & in_p

    map_model = fit_antisymmetric_logistic(map_rows[tr], settings.map_features, yp[tr], settings.C)

    pool_map = fit_antisymmetric_logistic(map_rows[tr], settings.pool_map_features, yp[tr], settings.C)
    pool_mean = pool_mean_probability(pool_map.predict(pool_rows), pool_rows["hltv_match_id"].to_numpy())
    eta_pool = logit(pool_mean.reindex(series).to_numpy())
    trs_pool = trs & ~np.isnan(eta_pool)
    if not trs_pool.any():
        raise ValueError("no complete training series with pool rows for the series random effect")
    pool_series = PoolSeriesModel(pool_map, fit_random_effect(eta_pool[trs_pool], yp[trs_pool], series[trs_pool], q))

    free_map = fit_antisymmetric_logistic(map_rows[tr], settings.map_free_features, yp[tr], settings.C)
    if not trs.any():
        raise ValueError("no complete training series for the series random effect")
    eta_free = logit(free_map.predict(map_rows[trs]))
    map_free_series = MapFreeSeriesModel(free_map, fit_random_effect(eta_free, yp[trs], series[trs], q))

    references = fit_references(map_rows[tr], yp[tr], match_rows[trm], ym[trm], settings.C)
    training = {"map_rows": int(tr.sum()), "match_rows": int(trm.sum()),
                "pool_series_maps": int(trs_pool.sum()), "pool_series": int(len(np.unique(series[trs_pool]))),
                "map_free_series_maps": int(trs.sum()), "map_free_series": int(len(np.unique(series[trs])))}
    return MatchWinnerModel(settings, cut, map_model, pool_series, map_free_series, references, training)


def _in_window(rows: pd.DataFrame, start: dt.date, end: dt.date) -> np.ndarray:
    day = pd.to_datetime(rows["day"]).dt.normalize()
    return ((day >= pd.Timestamp(start)) & (day < pd.Timestamp(end))).to_numpy()


def _complete_series(map_rows: pd.DataFrame) -> np.ndarray:
    """Per map row: every map row of its match has a known outcome that comes from a demo."""
    known = map_rows["winner_from_demo"].to_numpy(bool) & ~np.isnan(map_rows["team1_won"].to_numpy(float))
    return pd.Series(known).groupby(map_rows["hltv_match_id"].to_numpy()).transform("all").to_numpy()
