"""Forecast metrics of the round projection and the paired match bootstrap.

Per map a method gives ``Predictions``: the probability of the observed remaining rounds, ``E[R]``, ``P(overtime)`` and
``P(A wins the map)``.  Against the ``Outcomes`` (observed ``R``, overtime played, A won) the metrics are

* ``remaining_rounds_nll`` (primary): mean ``-log P(R = observed)``; a probability below ``PROBABILITY_FLOOR`` counts as
  the floor so that one impossible-looking map cannot make the mean infinite;
* ``remaining_rounds_mae``: mean ``|E[R] - R|``;
* ``overtime_log_loss``, ``overtime_brier``, ``overtime_calibration_error``;
* ``winner_log_loss``, ``winner_brier``, ``winner_auc``, ``winner_calibration_error``.

The calibration error is the expected calibration error over ``CALIBRATION_BINS`` equal-width probability bins: the
share-weighted mean of ``|observed frequency - mean prediction|``.  Every metric is a function of per-map weights, so
the bootstrap over matches (a match's maps share one resampling count) and the point estimate (all weights 1) run the
same code.  Lower is better for every metric except ``winner_auc``.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

import numpy as np
import numpy.typing as npt

__all__ = ["BOOTSTRAP_SEED", "CALIBRATION_BINS", "INTERVAL_LEVEL", "METRIC_NAMES", "Outcomes", "PRIMARY_METRIC",
           "Predictions", "calibration_bins", "paired_bootstrap", "point_metrics"]

Floats = npt.NDArray[np.float64]

PRIMARY_METRIC = "remaining_rounds_nll"
METRIC_NAMES = ("remaining_rounds_nll", "remaining_rounds_mae", "overtime_log_loss", "overtime_brier",
                "overtime_calibration_error", "winner_log_loss", "winner_brier", "winner_auc",
                "winner_calibration_error")
HIGHER_IS_BETTER = frozenset({"winner_auc"})
PROBABILITY_FLOOR = 1e-12
CALIBRATION_BINS = 10
INTERVAL_LEVEL = 0.95
# A fixed seed: the same two evaluations always give the same interval.
BOOTSTRAP_SEED = 20260724
# Draws are processed in blocks so the weight matrix (draws x maps) stays small.
BOOTSTRAP_BLOCK = 250


@dataclass(frozen=True)
class Outcomes:
    match_id: npt.NDArray[np.int64]
    remaining_rounds: npt.NDArray[np.int64]
    overtime: npt.NDArray[np.bool_]
    a_won: npt.NDArray[np.bool_]


@dataclass(frozen=True)
class Predictions:
    p_observed_remaining: Floats
    expected_remaining: Floats
    p_overtime: Floats
    p_a_wins: Floats


def _bin_index(probability: Floats) -> npt.NDArray[np.int64]:
    return np.minimum((probability * CALIBRATION_BINS).astype(np.int64), CALIBRATION_BINS - 1)


def _log_loss(probability: Floats, event: npt.NDArray[np.bool_]) -> Floats:
    p = np.clip(probability, PROBABILITY_FLOOR, 1.0 - PROBABILITY_FLOOR)
    return -np.log(np.where(event, p, 1.0 - p))


def _calibration_error(weights: Floats, probability: Floats, event: npt.NDArray[np.bool_]) -> Floats:
    one_hot = np.zeros((len(probability), CALIBRATION_BINS))
    one_hot[np.arange(len(probability)), _bin_index(probability)] = 1.0
    observed = (weights * event) @ one_hot
    predicted = (weights * probability) @ one_hot
    return np.abs(observed - predicted).sum(axis=1) / weights.sum(axis=1)


def _auc(weights: Floats, score: Floats, event: npt.NDArray[np.bool_]) -> Floats:
    """Weighted AUC with ties counted half; NaN where a draw has no positive or no negative."""
    order = np.argsort(score, kind="stable")
    sorted_score, positive = score[order], event[order]
    starts = np.flatnonzero(np.r_[True, sorted_score[1:] != sorted_score[:-1]])
    sorted_weights = weights[:, order]
    positive_mass = np.add.reduceat(sorted_weights * positive, starts, axis=1)
    negative_mass = np.add.reduceat(sorted_weights * ~positive, starts, axis=1)
    negatives_below = np.cumsum(negative_mass, axis=1) - negative_mass
    total_positive, total_negative = positive_mass.sum(axis=1), negative_mass.sum(axis=1)
    wins = (positive_mass * (negatives_below + 0.5 * negative_mass)).sum(axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where((total_positive > 0) & (total_negative > 0), wins / (total_positive * total_negative), np.nan)


def _weighted_metrics(outcomes: Outcomes, predictions: Predictions, weights: Floats) -> dict[str, Floats]:
    """Every metric for each row of ``weights`` (draws x maps)."""
    total = weights.sum(axis=1)
    nll = -np.log(np.maximum(predictions.p_observed_remaining, PROBABILITY_FLOOR))
    error = np.abs(predictions.expected_remaining - outcomes.remaining_rounds)
    overtime_brier = (predictions.p_overtime - outcomes.overtime) ** 2
    winner_brier = (predictions.p_a_wins - outcomes.a_won) ** 2

    def mean(values: Floats) -> Floats:
        return (weights @ values) / total

    return {
        "remaining_rounds_nll": mean(nll),
        "remaining_rounds_mae": mean(error),
        "overtime_log_loss": mean(_log_loss(predictions.p_overtime, outcomes.overtime)),
        "overtime_brier": mean(overtime_brier),
        "overtime_calibration_error": _calibration_error(weights, predictions.p_overtime, outcomes.overtime),
        "winner_log_loss": mean(_log_loss(predictions.p_a_wins, outcomes.a_won)),
        "winner_brier": mean(winner_brier),
        "winner_auc": _auc(weights, predictions.p_a_wins, outcomes.a_won),
        "winner_calibration_error": _calibration_error(weights, predictions.p_a_wins, outcomes.a_won),
    }


def point_metrics(outcomes: Outcomes, predictions: Predictions) -> dict[str, float]:
    """Every metric on all maps with equal weight."""
    found = _weighted_metrics(outcomes, predictions, np.ones((1, len(outcomes.match_id))))
    return {name: float(values[0]) for name, values in found.items()}


def calibration_bins(probability: Floats, event: npt.NDArray[np.bool_]) -> list[dict[str, Any]]:
    """Reliability table: per equal-width bin the map count, mean prediction and observed frequency (None if empty)."""
    index = _bin_index(probability)
    rows = []
    for bin_number in range(CALIBRATION_BINS):
        chosen = index == bin_number
        count = int(chosen.sum())
        rows.append({"lower": bin_number / CALIBRATION_BINS, "upper": (bin_number + 1) / CALIBRATION_BINS,
                     "maps": count,
                     "mean_predicted": float(probability[chosen].mean()) if count else None,
                     "observed_frequency": float(event[chosen].mean()) if count else None})
    return rows


def paired_bootstrap(outcomes: Outcomes, baseline: Predictions, candidate: Predictions, draws: int,
                     seed: int = BOOTSTRAP_SEED) -> dict[str, Mapping[str, Any]]:
    """Paired differences ``candidate - baseline`` of every metric with a 95 % interval from ``draws`` resamples of
    the matches (with replacement; both methods see the same resample, a match's maps stay together)."""
    _, match_of_map = np.unique(outcomes.match_id, return_inverse=True)
    matches = int(match_of_map.max()) + 1
    generator = np.random.default_rng(seed)
    differences: dict[str, list[Floats]] = {name: [] for name in METRIC_NAMES}
    remaining = draws
    while remaining > 0:
        block = min(BOOTSTRAP_BLOCK, remaining)
        counts = generator.multinomial(matches, np.full(matches, 1.0 / matches), size=block).astype(float)
        weights = counts[:, match_of_map]
        base = _weighted_metrics(outcomes, baseline, weights)
        cand = _weighted_metrics(outcomes, candidate, weights)
        for name in METRIC_NAMES:
            differences[name].append(cand[name] - base[name])
        remaining -= block
    base_point, cand_point = point_metrics(outcomes, baseline), point_metrics(outcomes, candidate)
    tail = (1.0 - INTERVAL_LEVEL) / 2.0
    result: dict[str, Mapping[str, Any]] = {}
    for name in METRIC_NAMES:
        sample = np.concatenate(differences[name])
        valid = sample[np.isfinite(sample)]
        low, high = (np.quantile(valid, [tail, 1.0 - tail]) if valid.size else (np.nan, np.nan))
        result[name] = {"baseline": base_point[name], "candidate": cand_point[name],
                        "difference": cand_point[name] - base_point[name],
                        "lower": float(low), "upper": float(high), "draws_used": int(valid.size),
                        "higher_is_better": name in HIGHER_IS_BETTER}
    return result
