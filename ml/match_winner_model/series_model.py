"""Series model: Bo-N law with a series random effect, its fit, and the active-pool mean of a map model.

Port of the research ``series_effect.py`` and ``exp17_ladder.pool_series`` (finalists
``B5u_RE`` and ``B4_RE``).

Random effect
-------------
Every map of one series shares one draw ``eps ~ N(0, sigma^2)``::

    logit P(team1 wins a map of the series | eps) = a * eta + eps

``eta`` is a map-free logit of the series (team1 orientation): the logit of the pool-mean map probability for
``B5u_RE``, the map-free map model's logit for ``B4_RE``. ``a`` rescales it, ``sigma`` carries the correlation of
the maps of one series. Maps are independent given ``eps``.

Bo-N law (``p`` the map probability given ``eps``, ``q = 1 - p``)::

    Bo1: p
    Bo3: p^2 (1 + 2 q)                    (2-0, 2-1 in two orders)
    Bo5: p^3 (1 + 3 q + 6 q^2)            (3-0, 3-1 in three orders, 3-2 in six orders)

The series probability is ``E_eps[law(sigmoid(a * eta + eps))]``, computed with Gauss-Hermite quadrature:
``E[f(eps)] = sum_i w_i / sqrt(pi) * f(sqrt(2) * sigma * x_i)`` over the ``n`` nodes ``x_i, w_i`` of
``numpy.polynomial.hermite.hermgauss(n)`` (research: 15).

Fit of (a, sigma)
-----------------
Maximum likelihood of the observed map sequences of earlier series: the stopping rule of a Bo-N depends only on
observed outcomes, so a series contributes ``log E_eps[prod over its maps of p or 1 - p]``. The research fits it
with Nelder-Mead from ``a = 1, sigma = 0.5`` (``sigma`` on the log scale), ``xatol 1e-4, fatol 1e-3``; those
settings are kept, the fitted values are part of the parity reference. Which series enter the fit (research: those
whose every map winner comes from a demo) is the caller's choice.

Two series models use it
------------------------
- ``PoolSeriesModel`` (research ``B5u_RE``): ``eta`` = logit of the uniform mean, over the match's active map pool,
  of a map model's probability. A match without pool rows has no ``eta`` (the caller falls back).
- ``MapFreeSeriesModel`` (research ``B4_RE``, the fallback): ``eta`` = logit of a map model that uses only
  map-free inputs, applied to the match row.

Antisymmetry: the nodes are symmetric and ``law(1 - p) = 1 - law(p)``, so swapping the teams (``eta -> -eta``)
gives ``1 - P(series)``.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import numpy as np
import pandas as pd
from scipy.optimize import minimize
from scipy.special import expit

from .map_model import AntisymmetricLogistic

BEST_OF = (1, 3, 5)
START_A, START_SIGMA = 1.0, 0.5  # research start of the Nelder-Mead fit
NELDER_MEAD_OPTIONS = {"xatol": 1e-4, "fatol": 1e-3}  # research tolerances (parity reference)
PROB_CLIP = 1e-9  # logit of a probability is taken after clipping to [1e-9, 1 - 1e-9] (research ``stack_eval.logit``)


@dataclass(frozen=True)
class GaussHermite:
    """Quadrature for ``E[f(eps)]``, ``eps ~ N(0, sigma^2)``: nodes ``x`` and weights ``w`` summing to 1."""

    x: np.ndarray
    w: np.ndarray

    @classmethod
    def of(cls, n_nodes: int) -> GaussHermite:
        if n_nodes < 1:
            raise ValueError(f"Gauss-Hermite needs at least one node, got {n_nodes}")
        x, w = np.polynomial.hermite.hermgauss(n_nodes)
        return cls(x, w / np.sqrt(np.pi))

    def eps(self, sigma: float) -> np.ndarray:
        return np.sqrt(2.0) * sigma * self.x


@dataclass(frozen=True)
class RandomEffect:
    """Fitted series random effect: ``logit p_map = a * eta + eps``, ``eps ~ N(0, sigma^2)``."""

    a: float
    sigma: float

    def to_dict(self) -> dict:
        return {"a": self.a, "sigma": self.sigma}

    @classmethod
    def from_dict(cls, data: Mapping) -> RandomEffect:
        return cls(float(data["a"]), float(data["sigma"]))


def logit(p: np.ndarray) -> np.ndarray:
    p = np.clip(np.asarray(p, float), PROB_CLIP, 1 - PROB_CLIP)
    return np.log(p / (1 - p))


def best_of_law(p: np.ndarray, best_of: np.ndarray) -> np.ndarray:
    """P(team1 wins a Bo-N) from independent maps of probability ``p`` (broadcast with ``best_of``)."""
    p = np.asarray(p, float)
    bo = np.asarray(best_of)
    unknown = ~np.isin(bo, BEST_OF)
    if unknown.any():
        raise ValueError(f"best_of must be one of {BEST_OF}, got {sorted(set(np.ravel(bo[unknown]).tolist()))}")
    q = 1 - p
    return np.where(bo == 1, p, np.where(bo == 3, p ** 2 * (1 + 2 * q), p ** 3 * (1 + 3 * q + 6 * q ** 2)))


def series_probability(eta: np.ndarray, best_of: np.ndarray, effect: RandomEffect,
                       quadrature: GaussHermite) -> np.ndarray:
    """``E_eps[law(sigmoid(a * eta + eps))]`` per series; missing where ``eta`` is missing."""
    eta = np.asarray(eta, float)
    p = expit(effect.a * eta[:, None] + quadrature.eps(effect.sigma)[None, :])
    law = best_of_law(p, np.asarray(best_of)[:, None])
    return law @ quadrature.w


def fit_random_effect(eta: np.ndarray, team1_won: np.ndarray, series: np.ndarray,
                      quadrature: GaussHermite) -> RandomEffect:
    """ML fit of (a, sigma) on played maps: ``eta`` and ``team1_won`` (0/1) per map, ``series`` its series id."""
    eta, y = np.asarray(eta, float), np.asarray(team1_won, float)
    series = np.asarray(series)
    if not (len(eta) == len(y) == len(series)):
        raise ValueError("eta, team1_won and series differ in length")
    if len(eta) == 0:
        raise ValueError("no maps to fit the random effect on")
    if np.isnan(eta).any():
        raise ValueError("eta has missing values")
    if not np.isin(y, (0.0, 1.0)).all():
        raise ValueError("team1_won must be 0 or 1")
    _, inv = np.unique(series, return_inverse=True)
    n_series = inv.max() + 1

    def nll(theta):
        a, sigma = theta[0], np.exp(theta[1])
        z = a * eta[:, None] + quadrature.eps(sigma)[None, :]
        ll = y[:, None] * -np.logaddexp(0, -z) + (1 - y[:, None]) * -np.logaddexp(0, z)
        per_series = np.zeros((n_series, len(quadrature.x)))
        np.add.at(per_series, inv, ll)
        top = per_series.max(1, keepdims=True)
        return -(np.log((np.exp(per_series - top) * quadrature.w).sum(1)) + top[:, 0]).sum()

    result = minimize(nll, np.array([START_A, np.log(START_SIGMA)]), method="Nelder-Mead",
                      options=NELDER_MEAD_OPTIONS)
    return RandomEffect(float(result.x[0]), float(np.exp(result.x[1])))


def series_log_likelihood(eta: np.ndarray, team1_won: np.ndarray, effect: RandomEffect,
                          quadrature: GaussHermite) -> float:
    """``log E_eps[prod_maps p or 1 - p]`` of one series (the term the fit maximises)."""
    eta, y = np.asarray(eta, float), np.asarray(team1_won, float)
    p = expit(effect.a * eta[:, None] + quadrature.eps(effect.sigma)[None, :])
    seq = np.prod(np.where(y[:, None] == 1, p, 1 - p), axis=0)
    return float(np.log(seq @ quadrature.w))


def pool_mean_probability(pool_probability: np.ndarray, pool_match: np.ndarray) -> pd.Series:
    """Uniform mean of the map probabilities over each match's active-pool maps, indexed by match.

    A match with a missing probability on any pool map gets a missing mean (no silent average over fewer maps).
    """
    p = pd.Series(np.asarray(pool_probability, float))
    by = np.asarray(pool_match)
    mean = p.groupby(by).mean()
    incomplete = p.isna().groupby(by).any()
    mean[incomplete] = np.nan
    return mean


@dataclass(frozen=True)
class PoolSeriesModel:
    """Series probability from the active-pool mean of ``map_model`` through the random-effect Bo-N law."""

    map_model: AntisymmetricLogistic
    effect: RandomEffect

    def pool_eta(self, pool_rows: pd.DataFrame) -> pd.Series:
        """Logit of the pool-mean map probability per match (index ``hltv_match_id``)."""
        mean = pool_mean_probability(self.map_model.predict(pool_rows), pool_rows["hltv_match_id"].to_numpy())
        return pd.Series(logit(mean.to_numpy()), index=mean.index)

    def predict(self, match_rows: pd.DataFrame, pool_rows: pd.DataFrame, quadrature: GaussHermite) -> np.ndarray:
        """P(team1 wins the series) per match row; missing for a match without pool rows."""
        eta = self.pool_eta(pool_rows).reindex(match_rows["hltv_match_id"].to_numpy()).to_numpy()
        return series_probability(eta, match_rows["best_of"].to_numpy(), self.effect, quadrature)

    def to_dict(self) -> dict:
        return {"map_model": self.map_model.to_dict(), "effect": self.effect.to_dict()}

    @classmethod
    def from_dict(cls, data: Mapping) -> PoolSeriesModel:
        return cls(AntisymmetricLogistic.from_dict(data["map_model"]), RandomEffect.from_dict(data["effect"]))


@dataclass(frozen=True)
class MapFreeSeriesModel:
    """Series probability from a map-free map model on the match row through the random-effect Bo-N law."""

    map_model: AntisymmetricLogistic
    effect: RandomEffect

    def eta(self, rows: pd.DataFrame) -> np.ndarray:
        return logit(self.map_model.predict(rows))

    def predict(self, match_rows: pd.DataFrame, quadrature: GaussHermite) -> np.ndarray:
        return series_probability(self.eta(match_rows), match_rows["best_of"].to_numpy(), self.effect, quadrature)

    def to_dict(self) -> dict:
        return {"map_model": self.map_model.to_dict(), "effect": self.effect.to_dict()}

    @classmethod
    def from_dict(cls, data: Mapping) -> MapFreeSeriesModel:
        return cls(AntisymmetricLogistic.from_dict(data["map_model"]), RandomEffect.from_dict(data["effect"]))
