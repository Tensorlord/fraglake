"""Antisymmetric logistic model: P(team1 wins) from team1 - team2 feature differences.

The research recipe (``exp03_stack.logit_model``, research), carried over 1:1:

- every feature is a difference team1 - team2, so swapping the teams negates the feature vector;
- features are divided by their standard deviation on the training rows (``numpy.std``, ``ddof=0``), **not
  centred**; a feature with zero spread keeps scale 1;
- the fit has **no intercept** and uses **both orientations** of every training row: ``(x, y)`` and ``(-x, 1 - y)``;
- ``sklearn.linear_model.LogisticRegression(C, fit_intercept=False, max_iter=5000)``, L2 penalty, solver lbfgs
  with scikit-learn's default tolerance (the research fitted it exactly so; the parity reference depends on it).

``p = sigmoid(w . (x / scale))`` is therefore antisymmetric: swapping the teams gives ``1 - p`` (to rounding,
because ``sigmoid(-z) = 1 - sigmoid(z)``). The same model serves the map model, the map-free model of the series
fallback, the pool map model of the series model and the rank and Elo references; only the feature list differs.

A row with a missing feature gets a missing probability (no prediction); a training row with a missing feature or
outcome is an error, because the caller decides which rows are trainable (sufficiency rule).
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import numpy as np
import pandas as pd
from scipy.special import expit
from sklearn.linear_model import LogisticRegression

MAX_ITER = 5000  # research setting; the default tolerance of scikit-learn's lbfgs stops the fit first


@dataclass(frozen=True)
class AntisymmetricLogistic:
    """A fitted model: feature names, training scale per feature and coefficients on the scaled features."""

    features: tuple[str, ...]
    scale: tuple[float, ...]
    coef: tuple[float, ...]

    def linear_predictor(self, rows: pd.DataFrame) -> np.ndarray:
        """``w . (x / scale)`` per row (team1 orientation); missing where a feature is missing."""
        x = _matrix(rows, self.features)
        return (x / np.asarray(self.scale)) @ np.asarray(self.coef)

    def predict(self, rows: pd.DataFrame) -> np.ndarray:
        """P(team1 wins) per row; missing where a feature is missing."""
        return expit(self.linear_predictor(rows))

    def to_dict(self) -> dict:
        return {"features": list(self.features), "scale": list(self.scale), "coef": list(self.coef)}

    @classmethod
    def from_dict(cls, data: Mapping) -> AntisymmetricLogistic:
        model = cls(tuple(data["features"]), tuple(float(v) for v in data["scale"]),
                    tuple(float(v) for v in data["coef"]))
        if not (len(model.features) == len(model.scale) == len(model.coef)):
            raise ValueError("features, scale and coef differ in length")
        return model


def fit_antisymmetric_logistic(rows: pd.DataFrame, features: Sequence[str], outcome: np.ndarray,
                               C: float) -> AntisymmetricLogistic:
    """Fit on ``rows`` (all of them are training rows) with ``outcome`` 1 when team1 won, 0 when it lost."""
    features = tuple(features)
    if not features:
        raise ValueError("no features")
    if not C > 0:
        raise ValueError(f"C must be positive, got {C}")
    x = _matrix(rows, features)
    y = np.asarray(outcome, float)
    if len(y) != len(x):
        raise ValueError(f"{len(x)} rows but {len(y)} outcomes")
    if len(y) == 0:
        raise ValueError("no training rows")
    bad = [f for f, col in zip(features, np.isnan(x).any(axis=0)) if col]
    if bad:
        raise ValueError(f"training rows have missing values in {bad}")
    if not np.isin(y, (0.0, 1.0)).all():
        raise ValueError("outcomes must be 0 or 1 (no missing outcome in training rows)")
    scale = x.std(0)
    scale[scale == 0] = 1
    xs = x / scale
    lr = LogisticRegression(C=C, fit_intercept=False, max_iter=MAX_ITER)
    lr.fit(np.vstack([xs, -xs]), np.concatenate([y, 1 - y]))
    return AntisymmetricLogistic(features, tuple(float(v) for v in scale), tuple(float(v) for v in lr.coef_[0]))


def _matrix(rows: pd.DataFrame, features: Sequence[str]) -> np.ndarray:
    missing = [f for f in features if f not in rows.columns]
    if missing:
        raise ValueError(f"rows lack feature columns {missing}")
    return rows[list(features)].to_numpy(float)
