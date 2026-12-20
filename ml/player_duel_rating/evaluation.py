"""Evaluation: walk-forward scoring of the duel rating, the lockbox and the report.

``evaluate(config, sources)`` judges the rating on the future it did not see.  For every as-of date
``D`` the model is fitted on the duels strictly before ``D`` and scores what happens in
``[D, D + evaluation.horizon_days)``.

As-of dates
-----------
* Walk-forward dates start at ``ranking.first_as_of`` (the configured earliest date with enough
  history) and advance by ``evaluation.step_days`` while the whole horizon ends on or before
  ``evaluation.lockbox_start``.
* Lockbox dates start at ``evaluation.lockbox_start`` and advance by the same step while the whole
  horizon ends on or before the day after ``evaluation.lockbox_end``.  They are scored only when
  the caller asks for it with ``lockbox=True``; the report then records that it was scored.

Leakage rules (structural, not by convention)
---------------------------------------------
* The fit for ``D`` receives a view of the duel table cut at ``D``: it cannot read a later row.
* Without ``lockbox=True`` the duel table and the maps are cut at ``lockbox_start`` before anything
  else runs, so no later row exists for any code path; with it, they are cut after ``lockbox_end``.
* A player the fit has not seen before ``D`` has no fitted strength; the prediction uses ``u``, the
  fitted mean strength of players without a ranked team.  Nothing from the horizon (not even the
  team rank at the player's first match, which is observed later) enters a prediction.
* Fits run in date order, each warm-started from the previous one; the lockbox fits continue the
  walk-forward chain, so the walk-forward numbers are identical whether or not the lockbox is scored.

Metrics (all on the horizons, pooled over the dates of a section)
------------------------------------------------------------------
* Duel log-loss of ``sigmoid(s_killer - s_victim + x . beta)`` against the observed kill, and the same
  for the context-only model (strengths fixed at zero, its own weights fitted on the same duels).
* Calibration: a duel is a fight between two players that one of them wins, so every duel enters
  twice, as the pair seen from the killer (outcome 1, probability ``p``) and from the victim (outcome 0,
  probability ``1 - p``).  The probabilities are cut into ``CALIBRATION_BINS`` equal bins; the
  calibration error is the duel-count weighted mean absolute gap between the mean predicted
  probability and the observed win rate of the bins.
* Map outcome: the strength of a team is the mean of the strengths of its five players on the map;
  the score of a map is the difference of the two teams.  AUC uses that score directly.  The map
  log-loss maps the score to a probability with one scale ``c`` (``sigmoid(c * difference)``,
  intercept-free) fitted on the pooled walk-forward maps; the lockbox reuses that scale, so it is
  never fitted on lockbox data.  The context-only baseline has equal teams for every map: AUC 0.5
  and log-loss ``ln 2``.  A map is scored when both teams have a known team id and exactly five
  players and its winner is known.
* The fitted context weights per date, their mean and sign.
* The strength gain with its noise: the duel log-loss gain (context-only minus rating) per date and pooled,
  with a standard error clustered by map (cluster = ``match_id, map_partition``: the duels of one map are
  not independent) and its 95 % interval.  ``beats_context_only`` is true only when the lower end of the
  interval is above zero; a difference inside the noise is not a win.
* The in-sample gain: the same gain on each fit's own training duels (unweighted by age), next to the
  out-of-sample gain, so overfitting shows in every report.
* The context-only model's calibration error and bins on the horizons.
* The spread of fitted strengths of players with at least ``evaluation.strength_spread_min_duels`` duels
  next to the spread the prior allows (``prior_strength ** -0.5``, the prior is a Gaussian precision).

Comparisons (see ``comparison_baselines`` and ``ranking_quality``)
------------------------------------------------------------------
Every section also carries ``baselines`` (the same maps scored by ``player_strength_v1``, "the higher
HLTV-ranked team wins" and HLTV Rating 3.0 weighted by opponent strength, each with its own score scale
fitted on the pooled walk-forward maps) and ``ranking_quality`` (top players from top teams, the
tier-2/3 players high in ``player_strength_v1``, week-to-week movement, top-20 sensitivity).  The
baselines use only what dates before each as-of day, and nothing from them reaches the fit.  The
ranking-quality dates are ``ranking.first_as_of`` to ``ranking.last_as_of`` every
``ranking.as_of_step_days`` before the lockbox (walk-forward) and ``lockbox_start`` to ``lockbox_end``
every ``ranking.as_of_step_days`` (lockbox); each section fits its own chain of dates.

Acceptance thresholds come from ``evaluation.*`` and are reported pass or fail: ``max_calibration_error``,
``rating beats context-only`` (the interval rule) and, when it is a number, ``min_top20_from_top30_teams``
(judged on the worst date of each section).  ``min_top20_from_top30_teams: null`` reports the count without a
check.
"""
from __future__ import annotations

import json
import math
import os
import time
import uuid
from statistics import NormalDist
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
import numpy.typing as npt
import pyarrow as pa
import pyarrow.compute as pc

from .comparison_baselines import (BASELINE_NAMES, NO_VALUE, ComparisonError, ComparisonSources, ExternalBaselines,
                                   Hltv3History, LegacyHistory, RankLookup, team_mean_difference)
from .config import DuelRatingConfig
from .duel_extraction import PLAYERS_PER_SIDE, DuelExtraction, DuelSources, extract_duels
from .duel_strength_fit import DuelTable, FitResult, fit, fit_context_only
from .pipeline import EPOCH, duel_table
from .ranking import RankingEvidence
from .ranking_quality import PlayerTeams, QualityInputs, cut_evidence, ranking_quality, top20_from_top_teams

REPORT_VERSION = 3
EVALUATIONS_DIRECTORY = "evaluations"
CALIBRATION_BINS = 10
MAP_SCALE_RIDGE = 1e-3
MAP_SCALE_ITERATIONS = 50
MAP_SCALE_TOLERANCE = 1e-10
NO_TEAM = -1
DAYS_PER_YEAR = 365
RATING_PREDICTOR = "rating"
INTERVAL_LEVEL = 0.95
INTERVAL_Z = NormalDist().inv_cdf(0.5 + INTERVAL_LEVEL / 2.0)
IN_SAMPLE_CHUNK = 1 << 19
BEATS_CONTEXT_ONLY_CHECK = "rating beats context-only"

Array = npt.NDArray[Any]


class EvaluationError(RuntimeError):
    """The configured evaluation cannot be carried out."""


@dataclass(frozen=True)
class EvaluationReport:
    """The report document, its Markdown rendering and where both were written."""

    config_hash: str
    data_snapshot: str
    lockbox_scored: bool
    passed: bool
    document: dict[str, Any]
    markdown: str
    json_path: Path
    markdown_path: Path


# --------------------------------------------------------------------------- dates


def _day(value: str) -> int:
    return (date.fromisoformat(value) - EPOCH).days


def walk_forward_days(config: DuelRatingConfig) -> list[int]:
    """As-of days whose whole horizon ends on or before the lockbox start."""
    step, horizon = config.evaluation.step_days, config.evaluation.horizon_days
    limit = _day(config.evaluation.lockbox_start)
    days: list[int] = []
    current = _day(config.ranking.first_as_of)
    while current + horizon <= limit:
        days.append(current)
        current += step
    return days


def lockbox_days(config: DuelRatingConfig) -> list[int]:
    """As-of days whose whole horizon lies inside the lockbox period (end date included)."""
    step, horizon = config.evaluation.step_days, config.evaluation.horizon_days
    limit = _day(config.evaluation.lockbox_end) + 1
    days: list[int] = []
    current = _day(config.evaluation.lockbox_start)
    while current + horizon <= limit:
        days.append(current)
        current += step
    return days


# --------------------------------------------------------------------------- data


def _day_order(day: Array) -> Array | None:
    """The stable permutation that sorts ``day``, or ``None`` when it is sorted already."""
    if len(day) < 2 or bool(np.all(day[1:] >= day[:-1])):
        return None
    return np.argsort(day, kind="stable")


def _sorted_by_day(table: DuelTable) -> DuelTable:
    order = _day_order(table.day)
    if order is None:
        return table
    day = table.day
    return DuelTable(table.killer[order], table.victim[order], table.context[order], table.context_names,
                     day[order], table.team_rank)


def _bounds(table: DuelTable, start: int | None, end: int) -> tuple[int, int]:
    """Row range of the duels with ``start <= day < end`` of a day-sorted table."""
    low = 0 if start is None else int(np.searchsorted(table.day, start, side="left"))
    return low, int(np.searchsorted(table.day, end, side="left"))


def _between(table: DuelTable, start: int | None, end: int) -> DuelTable:
    """Views of the duels with ``start <= day < end`` of a day-sorted table (no copy)."""
    low, high = _bounds(table, start, end)
    return DuelTable(table.killer[low:high], table.victim[low:high], table.context[low:high],
                     table.context_names, table.day[low:high], table.team_rank)


@dataclass(frozen=True)
class _Maps:
    """Scorable maps in columnar form.

    ``row_*`` have one entry per player-map of a scorable map: ``row_map`` is its map's position in
    ``day``/``team_zero_won``/``team_zero``/``team_one``, ``row_slot`` is 0 for the team with the smaller
    HLTV id (``team_zero``), else 1 (``team_one``).
    ``all_day`` holds the day of every map in the data (scorable or not) to count what is left out.
    """

    row_map: Array
    row_player: Array
    row_slot: Array
    day: Array
    team_zero_won: Array
    all_day: Array
    team_zero: Array
    team_one: Array


def _codes(match_ids: pa.ChunkedArray, results: pa.ChunkedArray) -> tuple[Array, Array]:
    """Dictionary codes of the match ids of both tables on one shared code book."""
    joint = pa.chunked_array(match_ids.chunks + results.chunks).combine_chunks()
    encoded = pc.dictionary_encode(joint).indices.to_numpy(zero_copy_only=False).astype(np.int64)
    return encoded[:len(match_ids)], encoded[len(match_ids):]


def _duel_maps(extraction: DuelExtraction) -> Array:
    """One integer per duel naming its map (``match_id, map_partition``), in the extraction's duel order."""
    duels = extraction.duels
    codes = pc.dictionary_encode(duels.column("match_id").combine_chunks()).indices.to_numpy(zero_copy_only=False)
    part = duels.column("map_partition").to_numpy().astype(np.int64)
    width = int(part.max(initial=0)) + 1
    return codes.astype(np.int64) * width + part


def _maps(extraction: DuelExtraction, end: int) -> _Maps:
    """The scorable maps played before day ``end``."""
    player_maps, results = extraction.player_maps, extraction.map_results
    keep = pc.less(player_maps.column("day"), end)
    player_maps = player_maps.filter(keep)
    pm_code, result_code = _codes(player_maps.column("match_id"), results.column("match_id"))
    pm_part = player_maps.column("map_partition").to_numpy().astype(np.int64)
    result_part = results.column("map_partition").to_numpy().astype(np.int64)
    width = int(max(pm_part.max(initial=0), result_part.max(initial=0))) + 1
    pm_key, result_key = pm_code * width + pm_part, result_code * width + result_part
    keys, inverse = np.unique(pm_key, return_inverse=True)
    count = len(keys)
    day = np.zeros(count, dtype=np.int64)
    day[inverse] = player_maps.column("day").to_numpy()
    team = pc.fill_null(player_maps.column("team_hltv_id"), NO_TEAM).to_numpy().astype(np.int64)
    known = team != NO_TEAM
    first_team = np.full(count, np.iinfo(np.int64).max, dtype=np.int64)
    last_team = np.full(count, -1, dtype=np.int64)
    np.minimum.at(first_team, inverse[known], team[known])
    np.maximum.at(last_team, inverse[known], team[known])
    slot = (team == last_team[inverse]).astype(np.int64)
    in_pair = known & ((team == first_team[inverse]) | (team == last_team[inverse]))
    rows = np.bincount(inverse, minlength=count)
    zero_players = np.bincount(inverse[known & (slot == 0)], minlength=count)
    one_players = np.bincount(inverse[known & (slot == 1)], minlength=count)
    valid = ((np.bincount(inverse[in_pair], minlength=count) == rows) & (first_team < last_team)
             & (zero_players == PLAYERS_PER_SIDE) & (one_players == PLAYERS_PER_SIDE))
    winner = np.full(count, NO_TEAM, dtype=np.int64)
    position = np.minimum(np.searchsorted(keys, result_key), max(count - 1, 0))
    found = (keys[position] == result_key) if count else np.zeros(len(result_key), dtype=bool)
    winner[position[found]] = results.column("winner_team_hltv_id").to_numpy()[found]
    valid &= (winner == first_team) | (winner == last_team)
    compact = np.cumsum(valid) - 1
    row_valid = valid[inverse]
    return _Maps(compact[inverse][row_valid], player_maps.column("player_idx").to_numpy()[row_valid].astype(np.int64),
                 slot[row_valid], day[valid], (winner == first_team)[valid], day, first_team[valid], last_team[valid])


# --------------------------------------------------------------------------- scoring


@dataclass(frozen=True)
class _DuelParts:
    """Additive pieces of the duel metrics of one model on one window."""

    duels: int
    loss_sum: float
    bin_count: Array
    bin_predicted: Array
    bin_wins: Array


def _duel_parts(z: Array) -> _DuelParts:
    """Log-loss and calibration pieces of killer-side logits ``z`` (every duel was won by its killer)."""
    probability = 1.0 / (1.0 + np.exp(-z))
    loss = np.logaddexp(0.0, -z)
    killer_bin = np.minimum((probability * CALIBRATION_BINS).astype(np.int64), CALIBRATION_BINS - 1)
    victim_probability = 1.0 - probability
    victim_bin = np.minimum((victim_probability * CALIBRATION_BINS).astype(np.int64), CALIBRATION_BINS - 1)
    wins = np.bincount(killer_bin, minlength=CALIBRATION_BINS).astype(np.float64)
    count = wins + np.bincount(victim_bin, minlength=CALIBRATION_BINS)
    predicted = (np.bincount(killer_bin, weights=probability, minlength=CALIBRATION_BINS)
                 + np.bincount(victim_bin, weights=victim_probability, minlength=CALIBRATION_BINS))
    return _DuelParts(len(z), float(loss.sum()), count, predicted, wins)


@dataclass(frozen=True)
class _DateScore:
    """Everything one as-of date contributes: its fit, and its scored horizon."""

    as_of: int
    horizon_end: int
    fit: FitResult
    warm_started: bool
    duels_used: int
    context_only_weights: Array
    model: _DuelParts
    context_only: _DuelParts
    duels_with_unseen_player: int
    map_score: Array
    map_team_zero_won: Array
    maps_in_window: int
    maps_with_unseen_player: int
    baseline_scores: Mapping[str, Array]
    gain_by_duel: Array
    duel_map: Array
    in_sample: "_InSample"
    spread: "_Spread"


def _filled(result: FitResult) -> Array:
    """Fitted strengths with ``u`` for the players the fit has not seen."""
    return np.where(np.isfinite(result.strengths), result.strengths, result.u)


@dataclass(frozen=True)
class _InSample:
    """Log-loss sums of both models on the duels one fit was trained on."""

    duels: int
    model_loss_sum: float
    context_only_loss_sum: float


@dataclass(frozen=True)
class _Spread:
    """Sd of the fitted strengths of the players with enough duels (``None`` below two players)."""

    players: int
    sd: float | None


def _in_sample(history: DuelTable, result: FitResult, context_weights: Array) -> _InSample:
    """Both models scored on the duels the fit was trained on (every duel counts once, no age weights)."""
    strengths = _filled(result)
    model_sum = context_sum = 0.0
    for start in range(0, len(history.day), IN_SAMPLE_CHUNK):
        rows = slice(start, start + IN_SAMPLE_CHUNK)
        context = history.context[rows].astype(np.float64)
        z_context = context @ context_weights
        z_model = strengths[history.killer[rows]] - strengths[history.victim[rows]] + context @ result.context_weights
        model_sum += float(np.logaddexp(0.0, -z_model).sum())
        context_sum += float(np.logaddexp(0.0, -z_context).sum())
    return _InSample(len(history.day), model_sum, context_sum)


def _spread(history: DuelTable, result: FitResult, minimum_duels: int) -> _Spread:
    """Sd of the strengths of players seen in at least ``minimum_duels`` of the fit's duels (as killer or victim)."""
    counts = np.bincount(np.concatenate([history.killer, history.victim]), minlength=len(result.strengths))
    chosen = np.isfinite(result.strengths) & (counts >= minimum_duels)
    players = int(chosen.sum())
    return _Spread(players, float(np.std(result.strengths[chosen], ddof=1)) if players > 1 else None)


def _score_date(table: DuelTable, maps: _Maps, result: FitResult, context_weights: Array, as_of: int,
                horizon_end: int, warm: bool, duels_used: int, baselines: ExternalBaselines,
                history: DuelTable, duel_map: Array, spread_minimum_duels: int) -> _DateScore:
    low, high = _bounds(table, as_of, horizon_end)
    window = _between(table, as_of, horizon_end)
    strengths = _filled(result)
    context = window.context.astype(np.float64)
    z_model = strengths[window.killer] - strengths[window.victim] + context @ result.context_weights
    z_context = context @ context_weights
    seen = np.isfinite(result.strengths)
    unseen_duels = int((~seen[window.killer] | ~seen[window.victim]).sum())

    in_window = (maps.day >= as_of) & (maps.day < horizon_end)
    teams = len(maps.day)
    difference = team_mean_difference(maps, strengths)
    unseen_rows = np.bincount(maps.row_map, weights=(~seen[maps.row_player]).astype(np.float64), minlength=teams)
    baseline_scores = {name: score[in_window] for name, score in baselines.map_scores(maps, as_of).items()}
    return _DateScore(
        as_of, horizon_end, result, warm, duels_used, context_weights, _duel_parts(z_model), _duel_parts(z_context),
        unseen_duels, difference[in_window], maps.team_zero_won[in_window],
        int(((maps.all_day >= as_of) & (maps.all_day < horizon_end)).sum()), int((unseen_rows[in_window] > 0).sum()),
        baseline_scores, np.logaddexp(0.0, -z_context) - np.logaddexp(0.0, -z_model), duel_map[low:high],
        _in_sample(history, result, context_weights), _spread(history, result, spread_minimum_duels))


def _auc(score: Array, outcome: Array) -> float | None:
    """Probability that a won map outscores a lost one; ties count half (Mann-Whitney)."""
    positives = int(outcome.sum())
    negatives = len(outcome) - positives
    if positives == 0 or negatives == 0:
        return None
    _, inverse, counts = np.unique(score, return_inverse=True, return_counts=True)
    upper = np.cumsum(counts)
    ranks = ((upper - counts + 1 + upper) / 2.0)[inverse]
    return float((ranks[outcome].sum() - positives * (positives + 1) / 2.0) / (positives * negatives))


def _map_scale(score: Array, outcome: Array) -> float | None:
    """Slope ``c`` of ``sigmoid(c * score)``: ridge-penalised intercept-free logistic fit by Newton's method."""
    if len(score) == 0:
        return None
    oriented = np.where(outcome, score, -score)
    scale = 0.0
    for _ in range(MAP_SCALE_ITERATIONS):
        p = 1.0 / (1.0 + np.exp(scale * oriented))
        gradient = -(oriented * p).sum() + MAP_SCALE_RIDGE * scale
        curvature = (oriented * oriented * p * (1.0 - p)).sum() + MAP_SCALE_RIDGE
        step = gradient / curvature
        scale -= step
        if abs(step) <= MAP_SCALE_TOLERANCE:
            break
    return float(scale)


def _map_log_loss(score: Array, outcome: Array, scale: float | None) -> float | None:
    if scale is None or len(score) == 0:
        return None
    oriented = np.where(outcome, score, -score)
    return float(np.logaddexp(0.0, -scale * oriented).mean())


# --------------------------------------------------------------------------- report sections


def _number(value: float | None) -> float | None:
    return None if value is None or not math.isfinite(value) else float(value)


def _pool(parts: Sequence[_DuelParts]) -> _DuelParts:
    return _DuelParts(sum(p.duels for p in parts), sum(p.loss_sum for p in parts),
                      np.sum([p.bin_count for p in parts], axis=0), np.sum([p.bin_predicted for p in parts], axis=0),
                      np.sum([p.bin_wins for p in parts], axis=0))


def _duel_metrics(parts: _DuelParts) -> dict[str, Any]:
    """Log-loss, calibration error and the calibration bins of pooled duel parts."""
    count, predicted, wins = parts.bin_count, parts.bin_predicted, parts.bin_wins
    present = count > 0
    mean_predicted = np.where(present, predicted / np.maximum(count, 1), np.nan)
    observed = np.where(present, wins / np.maximum(count, 1), np.nan)
    error = float((count * np.abs(np.where(present, mean_predicted - observed, 0.0))).sum() / count.sum()) \
        if count.sum() else None
    bins = [{"lower": b / CALIBRATION_BINS, "upper": (b + 1) / CALIBRATION_BINS, "count": int(count[b]),
             "predicted": _number(mean_predicted[b]), "observed": _number(observed[b])}
            for b in range(CALIBRATION_BINS)]
    return {"duels": parts.duels, "log_loss": _number(parts.loss_sum / parts.duels) if parts.duels else None,
            "calibration_error": _number(error), "calibration_bins": bins}


def _predictor_metrics(score: Array, won: Array, scale: float | None) -> dict[str, Any]:
    """AUC, log-loss, and the share of decided (non-tied) maps won by the predicted team."""
    decided = score != 0
    accuracy = float(((score[decided] > 0) == won[decided]).mean()) if decided.any() else None
    return {"auc": _number(_auc(score, won)), "log_loss": _number(_map_log_loss(score, won, scale)),
            "maps_tied": int((~decided).sum()), "accuracy_decided": _number(accuracy)}


def _baselines_section(scores: Sequence[_DateScore], scale: float | None,
                       baseline_scales: Mapping[str, float | None]) -> dict[str, Any]:
    """The rating and every external baseline on the same scorable maps of one set of dates."""
    won = np.concatenate([s.map_team_zero_won for s in scores]) if scores else np.zeros(0, dtype=bool)
    predictors: dict[str, dict[str, Any]] = {}
    rating = np.concatenate([s.map_score for s in scores]) if scores else np.zeros(0)
    predictors[RATING_PREDICTOR] = _predictor_metrics(rating, won, scale)
    for name in BASELINE_NAMES:
        score = np.concatenate([s.baseline_scores[name] for s in scores]) if scores else np.zeros(0)
        predictors[name] = _predictor_metrics(score, won, baseline_scales[name])
    own = predictors[RATING_PREDICTOR]["log_loss"]
    beats = {name: bool(own is not None and predictors[name]["log_loss"] is not None
                        and own < predictors[name]["log_loss"]) for name in BASELINE_NAMES}
    return {"maps_scored": len(won), "predictors": predictors,
            "score_scales": {RATING_PREDICTOR: _number(scale), **{n: _number(baseline_scales[n]) for n in BASELINE_NAMES}},
            "rating_beats_on_log_loss": beats}


def _cluster_gain(gain: Array, clusters: Array) -> dict[str, Any]:
    """Mean per-duel gain with its standard error clustered by map and the 95 % interval.

    ``gain`` holds the per-duel log-loss difference (context-only minus rating), ``clusters`` the map of each
    duel.  The duels of one map share rounds, players and context, so the unit of independence is the map:
    ``se = sqrt(G / (G - 1) * sum_g (S_g - n_g * mean) ** 2) / n`` for ``G`` maps with duel sums ``S_g`` and
    counts ``n_g``.  One map (or none) gives no standard error and no interval.
    """
    duels = len(gain)
    empty = {"duels": duels, "maps": 0, "gain": None, "standard_error": None, "lower": None, "upper": None,
             "level": INTERVAL_LEVEL}
    if duels == 0:
        return empty
    mean = float(gain.mean())
    _, inverse = np.unique(clusters, return_inverse=True)
    sums = np.bincount(inverse, weights=gain)
    sizes = np.bincount(inverse)
    maps = len(sums)
    result = {**empty, "maps": maps, "gain": _number(mean)}
    if maps < 2:
        return result
    error = math.sqrt(maps / (maps - 1) * float(np.square(sums - sizes * mean).sum())) / duels
    return {**result, "standard_error": _number(error), "lower": _number(mean - INTERVAL_Z * error),
            "upper": _number(mean + INTERVAL_Z * error)}


def _beats(interval: Mapping[str, Any]) -> bool:
    """The interval rule: the rating beats the context-only baseline only if the interval lies above zero."""
    return interval["lower"] is not None and interval["lower"] > 0.0


def _in_sample_report(parts: Sequence[_InSample]) -> dict[str, Any]:
    """Training-duel log-loss of both models and their difference, pooled over fits by duel count."""
    duels = sum(p.duels for p in parts)
    if duels == 0:
        return {"duels": 0, "model_log_loss": None, "context_only_log_loss": None, "gain": None}
    model = sum(p.model_loss_sum for p in parts) / duels
    context = sum(p.context_only_loss_sum for p in parts) / duels
    return {"duels": duels, "model_log_loss": _number(model), "context_only_log_loss": _number(context),
            "gain": _number(context - model)}


def _spread_report(scores: Sequence[_DateScore], config: DuelRatingConfig) -> dict[str, Any]:
    """Measured sd of fitted strengths per date next to the sd the prior allows (precision ``prior_strength``)."""
    measured = [s.spread.sd for s in scores if s.spread.sd is not None]
    return {"min_duels": config.evaluation.strength_spread_min_duels,
            "prior_sd": _number(config.model.prior_strength ** -0.5),
            "mean_sd": _number(float(np.mean(measured))) if measured else None,
            "per_date": [{"as_of": (EPOCH + timedelta(days=s.as_of)).isoformat(), "players": s.spread.players,
                          "sd": _number(s.spread.sd)} for s in scores]}


def _section(scores: Sequence[_DateScore], scale: float | None, baseline_scales: Mapping[str, float | None],
             quality: dict[str, Any], context_names: tuple[str, ...], config: DuelRatingConfig) -> dict[str, Any]:
    """Metrics of one set of dates (walk-forward or lockbox)."""
    model = _duel_metrics(_pool([s.model for s in scores]))
    context_only = _duel_metrics(_pool([s.context_only for s in scores]))
    map_score = np.concatenate([s.map_score for s in scores]) if scores else np.zeros(0)
    map_won = np.concatenate([s.map_team_zero_won for s in scores]) if scores else np.zeros(0, dtype=bool)
    zero_score = np.zeros_like(map_score)
    weights = np.array([s.fit.context_weights for s in scores]) if scores else np.zeros((0, len(context_names)))
    mean_weights = weights.mean(axis=0) if len(weights) else np.zeros(len(context_names))
    gain = _cluster_gain(np.concatenate([s.gain_by_duel for s in scores]) if scores else np.zeros(0),
                         np.concatenate([s.duel_map for s in scores]) if scores else np.zeros(0, dtype=np.int64))
    return {
        "as_of_dates": [(EPOCH + timedelta(days=s.as_of)).isoformat() for s in scores],
        "baselines": _baselines_section(scores, scale, baseline_scales),
        "ranking_quality": quality,
        "duel": {"model": model, "context_only": context_only,
                 "chance_log_loss": math.log(2.0),
                 "duels_with_unseen_player": sum(s.duels_with_unseen_player for s in scores),
                 "gain": gain, "in_sample": _in_sample_report([s.in_sample for s in scores]),
                 "beats_context_only": _beats(gain)},
        "strength_spread": _spread_report(scores, config),
        "map": {"maps_scored": len(map_score), "maps_in_horizons": sum(s.maps_in_window for s in scores),
                "maps_with_unseen_player": sum(s.maps_with_unseen_player for s in scores),
                "score_scale": _number(scale),
                "model": {"auc": _number(_auc(map_score, map_won)),
                          "log_loss": _number(_map_log_loss(map_score, map_won, scale))},
                "context_only": {"auc": _number(_auc(zero_score, map_won)),
                                 "log_loss": _number(_map_log_loss(zero_score, map_won, scale))}},
        "context_weights": {
            "names": list(context_names), "mean": [float(w) for w in mean_weights],
            "sign": ["+" if w > 0 else "-" if w < 0 else "0" for w in mean_weights],
            "dates_positive": [int((weights[:, i] > 0).sum()) for i in range(len(context_names))],
            "dates": len(scores)},
        "per_date": [{
            "as_of": (EPOCH + timedelta(days=s.as_of)).isoformat(),
            "horizon_end": (EPOCH + timedelta(days=s.horizon_end)).isoformat(),
            "duels_scored": s.model.duels,
            "duel_log_loss": _number(s.model.loss_sum / s.model.duels) if s.model.duels else None,
            "context_only_duel_log_loss": _number(s.context_only.loss_sum / s.context_only.duels)
            if s.context_only.duels else None,
            "maps_scored": len(s.map_score),
            "gain": _cluster_gain(s.gain_by_duel, s.duel_map), "in_sample": _in_sample_report([s.in_sample]),
            "fit": {"iterations": s.fit.iterations, "converged": s.fit.converged, "warm_started": s.warm_started,
                    "duels_used": s.duels_used, "players_rated": int(np.isfinite(s.fit.strengths).sum()),
                    "prior_a": _number(s.fit.a), "prior_b": _number(s.fit.b), "prior_u": _number(s.fit.u),
                    "context_weights": {n: float(w) for n, w in zip(context_names, s.fit.context_weights)},
                    "context_only_weights": {n: float(w) for n, w in zip(context_names, s.context_only_weights)}},
        } for s in scores],
    }


def _acceptance(config: DuelRatingConfig, sections: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """Pass or fail of every threshold this evaluation can judge, per scored section."""
    limit = config.evaluation.max_calibration_error
    minimum = config.evaluation.min_top20_from_top30_teams
    checks: list[dict[str, Any]] = []
    reported: list[dict[str, Any]] = []
    for name, section in sections.items():
        value = section["duel"]["model"]["calibration_error"]
        checks.append({"section": name, "threshold": "max_calibration_error", "limit": limit,
                       "comparison": "at most", "value": value, "passed": bool(value is not None and value <= limit)})
        interval = section["duel"]["gain"]
        checks.append({"section": name, "threshold": BEATS_CONTEXT_ONLY_CHECK, "limit": 0.0,
                       "comparison": "above", "value": interval["lower"], "passed": _beats(interval),
                       "judged_on": f"the lower end of the {INTERVAL_LEVEL:.0%} map-clustered interval of the duel "
                                    "log-loss gain"})
        top = top20_from_top_teams(section["ranking_quality"])
        judged_on = "the worst ranking date of the section"
        if minimum is None:
            reported.append({"section": name, "name": "top20_from_top30_teams", "value": top, "judged_on": judged_on})
        else:
            checks.append({"section": name, "threshold": "min_top20_from_top30_teams", "limit": minimum,
                           "comparison": "at least", "value": top,
                           "passed": bool(top is not None and top >= minimum), "judged_on": judged_on})
    return {
        "checks": checks,
        "reported": reported,
        "not_evaluated": [],
        "passed": bool(checks) and all(check["passed"] for check in checks),
    }


# --------------------------------------------------------------------------- markdown


def _fixed(value: float | None, digits: int = 4) -> str:
    if value is None:
        return "n/a"
    return str(value) if isinstance(value, int) else f"{value:.{digits}f}"


PREDICTOR_LABELS = {RATING_PREDICTOR: "Duel rating (mean of five)", "player_strength_v1": "player_strength_v1",
                    "higher_ranked_team": "Higher HLTV-ranked team wins",
                    "hltv_rating3_opponent_weighted": "HLTV Rating 3.0, opponent-weighted (baseline only)"}


def _markdown_baselines(baselines: Mapping[str, Any]) -> list[str]:
    lines = ["### Baselines on map outcome", "", f"{baselines['maps_scored']} scorable maps; each predictor has its own "
             "score scale fitted on the pooled walk-forward maps.", "",
             "| Predictor | AUC | Log-loss | Accuracy (decided maps) | Tied maps |", "|---|---|---|---|---|"]
    for name, metrics in baselines["predictors"].items():
        lines.append(f"| {PREDICTOR_LABELS[name]} | {_fixed(metrics['auc'])} | {_fixed(metrics['log_loss'])} | "
                     f"{_fixed(metrics['accuracy_decided'])} | {metrics['maps_tied']} |")
    beats = baselines["rating_beats_on_log_loss"]
    lines += ["", "Rating beats on log-loss: " + ", ".join(f"{PREDICTOR_LABELS[n]} {'yes' if v else 'no'}"
                                                         for n, v in beats.items()) + ".", ""]
    return lines


def _markdown_quality(quality: Mapping[str, Any]) -> list[str]:
    teams = quality["top_players_from_top_teams"]
    lines = ["### Ranking quality", "", f"Ranking dates: {', '.join(quality['dates'])}.", "",
             f"Players from top-{teams['top_teams']} teams (new rating / player_strength_v1):", "",
             "| As of | New top 20 | New top 50 | Legacy top 20 | Legacy top 50 | New team unknown (top 20) |",
             "|---|---|---|---|---|---|"]
    for row in teams["per_date"]:
        new, old = row["new"], row["legacy"]
        lines.append(f"| {row['as_of']} | {new['top20']['from_top_teams']} of {new['top20']['listed']} | "
                     f"{new['top50']['from_top_teams']} of {new['top50']['listed']} | "
                     f"{old['top20']['from_top_teams']} of {old['top20']['listed']} | "
                     f"{old['top50']['from_top_teams']} of {old['top50']['listed']} | "
                     f"{new['top20']['team_unknown']} |")
    unranked = quality["unranked_prior"]
    lines += ["", "Players whose prior is the constant `u` (no ranked team at their first match): "
              f"top 20 mean {_fixed(unranked['top20_using_u']['mean'], 2)}, "
              f"top 50 mean {_fixed(unranked['top50_using_u']['mean'], 2)}.", ""]
    high = quality["legacy_high_players"]
    lines += [f"Tier-2/3 players in the top {high['legacy_top_n']} of player_strength_v1 "
              f"(team outside the top {high['top_teams']}), per date:", "",
              "| As of | Outside top teams | In new top N | Not in new list |", "|---|---|---|---|"]
    for row in high["per_date"]:
        lines.append(f"| {row['as_of']} | {row['outside_top_teams']} | {row['in_new_top_n']} | {row['not_in_new_list']} |")
    lines += ["", f"Listed as of {high['entries_as_of']}:", "",
              "| Legacy position | Player | Team | Team rank | New position |", "|---|---|---|---|---|"]
    for entry in high["entries"]:
        lines.append(f"| {entry['legacy_position']} | {entry['name'] or entry['steam_id']} | "
                     f"{entry['team_hltv_id'] if entry['team_hltv_id'] is not None else 'unknown'} | "
                     f"{entry['team_rank'] if entry['team_rank'] is not None else 'unranked'} | "
                     f"{entry['new_position'] if entry['new_position'] is not None else 'not listed'} |")
    movement = quality["rank_movement"]
    lines += ["", f"Week-to-week movement of the top {movement['list_size']}:", "",
              "| From | To | Retained | Entered | Mean abs rank change | Max abs rank change |", "|---|---|---|---|---|---|"]
    for row in movement["transitions"]:
        lines.append(f"| {row['from']} | {row['to']} | {row['retained']} | {row['entered']} | "
                     f"{_fixed(row['mean_abs_rank_change'], 2)} | {_fixed(row['max_abs_rank_change'])} |")
    sensitivity = quality["top20_sensitivity"]
    lines += ["", f"Top-{sensitivity['list_size']} sensitivity (overlap with the configured model's top "
              f"{sensitivity['list_size']}):", "",
              "| Half-life days | Prior strength | Configured | Overlap min | Overlap mean | From top teams min |",
              "|---|---|---|---|---|---|"]
    for row in sensitivity["variants"]:
        lines.append(f"| {row['half_life_days']} | {row['prior_strength']} | {'yes' if row['is_configured'] else 'no'} | "
                     f"{_fixed(row['overlap']['min'])} | {_fixed(row['overlap']['mean'], 2)} | "
                     f"{_fixed(row['from_top_teams']['min'])} |")
    return lines + [""]


def _markdown_section(title: str, section: Mapping[str, Any]) -> list[str]:
    duel, maps, weights = section["duel"], section["map"], section["context_weights"]
    lines = [f"## {title}", "", f"As-of dates: {', '.join(section['as_of_dates']) or 'none'}", "",
             "### Duels", "", "| Model | Duels | Log-loss | Calibration error |", "|---|---|---|---|"]
    for label, key in (("Rating", "model"), ("Context only", "context_only")):
        metrics = duel[key]
        lines.append(f"| {label} | {metrics['duels']} | {_fixed(metrics['log_loss'])} | "
                     f"{_fixed(metrics['calibration_error'])} |")
    lines += ["", f"Chance log-loss {_fixed(duel['chance_log_loss'])}; the rating "
              f"{'beats' if duel['beats_context_only'] else 'does not beat'} the context-only baseline "
              f"(it beats it only when the lower end of the {INTERVAL_LEVEL:.0%} interval of the gain is above 0); "
              f"{duel['duels_with_unseen_player']} duels involve a player without a fitted strength (scored with `u`).",
              "", "Calibration bins (killer and victim side of every duel):", "",
              "| Bin | Rating count | Rating predicted | Rating observed | Context-only count | "
              "Context-only predicted | Context-only observed |", "|---|---|---|---|---|---|---|"]
    for bin_, plain in zip(duel["model"]["calibration_bins"], duel["context_only"]["calibration_bins"]):
        lines.append(f"| {bin_['lower']:.1f}-{bin_['upper']:.1f} | {bin_['count']} | "
                     f"{_fixed(bin_['predicted'])} | {_fixed(bin_['observed'])} | {plain['count']} | "
                     f"{_fixed(plain['predicted'])} | {_fixed(plain['observed'])} |")
    lines += ["", "### Gain over the context-only baseline", "",
              "Log-loss gain per duel (context-only minus rating; positive = the strengths help). Out of sample on "
              "the horizons with a standard error clustered by map, and in sample on each fit's own training duels.",
              "", "| As of | Maps | Gain | Standard error | Interval lower | Interval upper | In-sample gain |",
              "|---|---|---|---|---|---|---|"]
    rows = [("pooled", duel["gain"], duel["in_sample"])]
    rows += [(row["as_of"], row["gain"], row["in_sample"]) for row in section["per_date"]]
    for label, interval, in_sample in rows:
        lines.append(f"| {label} | {interval['maps']} | {_fixed(interval['gain'], 5)} | "
                     f"{_fixed(interval['standard_error'], 5)} | {_fixed(interval['lower'], 5)} | "
                     f"{_fixed(interval['upper'], 5)} | {_fixed(in_sample['gain'], 5)} |")
    spread = section["strength_spread"]
    lines += ["", "### Strength spread", "",
              f"Sd of fitted strengths of players with at least {spread['min_duels']} duels, next to the sd the "
              f"prior allows ({_fixed(spread['prior_sd'])}, from `model.prior_strength` as precision).", "",
              "| As of | Players | Measured sd | Prior sd |", "|---|---|---|---|"]
    for row in spread["per_date"]:
        lines.append(f"| {row['as_of']} | {row['players']} | {_fixed(row['sd'])} | {_fixed(spread['prior_sd'])} |")
    lines += ["", "### Maps", "", f"{maps['maps_scored']} of {maps['maps_in_horizons']} maps in the horizons are "
              f"scorable ({maps['maps_with_unseen_player']} include a player without a fitted strength). "
              f"Score scale c = {_fixed(maps['score_scale'])}.", "", "| Model | AUC | Log-loss |", "|---|---|---|"]
    for label, key in (("Rating (mean of five)", "model"), ("Context only", "context_only")):
        lines.append(f"| {label} | {_fixed(maps[key]['auc'])} | {_fixed(maps[key]['log_loss'])} |")
    lines += ["", "### Context weights", "", f"Mean over {weights['dates']} fits.", "",
              "| Feature | Mean weight | Sign | Dates positive |", "|---|---|---|---|"]
    for name, weight, sign, positive in zip(weights["names"], weights["mean"], weights["sign"],
                                            weights["dates_positive"]):
        lines.append(f"| {name} | {weight:+.4f} | {sign} | {positive} of {weights['dates']} |")
    lines += ["", "### Per date", "", "| As of | Horizon end | Duels | Log-loss | Context-only | Maps | Iterations | Converged |",
              "|---|---|---|---|---|---|---|---|"]
    for row in section["per_date"]:
        lines.append(f"| {row['as_of']} | {row['horizon_end']} | {row['duels_scored']} | {_fixed(row['duel_log_loss'])} | "
                     f"{_fixed(row['context_only_duel_log_loss'])} | {row['maps_scored']} | "
                     f"{row['fit']['iterations']} | {'yes' if row['fit']['converged'] else 'no'} |")
    lines += [""]
    lines += _markdown_baselines(section["baselines"])
    lines += _markdown_quality(section["ranking_quality"])
    return lines


def _markdown(document: Mapping[str, Any]) -> str:
    acceptance, lockbox = document["acceptance"], document["lockbox"]
    lines = ["# Player duel rating evaluation", "",
             f"- Configuration hash: `{document['config_hash']}`",
             f"- Data snapshot: `{document['data_snapshot']}`",
             f"- Horizon {document['horizon_days']} days, step {document['step_days']} days",
             f"- Lockbox {lockbox['start']} to {lockbox['end']}: "
             + ("**SCORED in this run**" if lockbox["scored"] else "not scored (excluded from every date, fit and duel)"),
             f"- HLTV year-end Top 20 comparison: {document['hltv_top_20']['status']} ({document['hltv_top_20']['reason']})",
             "", "## Acceptance", "", "| Section | Threshold | Limit | Value | Result |", "|---|---|---|---|---|"]
    for check in acceptance["checks"]:
        lines.append(f"| {check['section']} | {check['threshold']} | {check['comparison']} {check['limit']} | "
                     f"{_fixed(check['value'])} | {'PASS' if check['passed'] else 'FAIL'} |")
    for item in acceptance["not_evaluated"]:
        lines.append(f"| - | {item['threshold']} | {item['limit']} | - | not evaluated: {item['reason']} |")
    lines += [""]
    if acceptance["reported"]:
        lines += ["Reported, not judged:", "", "| Section | Measure | Value | Judged on |", "|---|---|---|---|"]
        for item in acceptance["reported"]:
            lines.append(f"| {item['section']} | {item['name']} | {_fixed(item['value'])} | {item['judged_on']} |")
        lines += [""]
    lines += _markdown_section("Walk-forward", document["walk_forward"])
    if lockbox["scored"]:
        lines += _markdown_section("Lockbox", lockbox["results"])
    return "\n".join(lines).rstrip() + "\n"


# --------------------------------------------------------------------------- outputs


def _write_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    staging = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        staging.write_text(text, encoding="utf-8")
        os.replace(staging, path)
    except BaseException:
        staging.unlink(missing_ok=True)
        raise


def report_paths(config: DuelRatingConfig, lockbox: bool) -> tuple[Path, Path]:
    """Where the report of a run is written; a lockbox run never overwrites the walk-forward-only report."""
    directory = Path(config.output.experiment_location) / EVALUATIONS_DIRECTORY / config.config_hash
    stem = "report_lockbox" if lockbox else "report"
    return directory / f"{stem}.json", directory / f"{stem}.md"


# --------------------------------------------------------------------------- evaluate


def _fit_dates(table: DuelTable, duel_map: Array, config: DuelRatingConfig, days: Sequence[int], maps: _Maps,
               previous: FitResult | None, baselines: ExternalBaselines) -> tuple[list[_DateScore], list[float]]:
    """Fit each day in order (warm-started) on the duels before it and score its horizon."""
    scores: list[_DateScore] = []
    seconds: list[float] = []
    horizon = config.evaluation.horizon_days
    for as_of in days:
        history = _between(table, None, as_of)
        if len(history.day) == 0:
            raise EvaluationError(f"No duels before as-of date {EPOCH + timedelta(days=as_of)}; "
                                  "start ranking.first_as_of after the first match in the data.")
        started = time.perf_counter()
        result = fit(history, config, as_of, warm_start=previous)
        context = fit_context_only(history, config, as_of)
        scores.append(_score_date(table, maps, result, context.context_weights, as_of, as_of + horizon,
                                  previous is not None, len(history.day), baselines, history, duel_map,
                                  config.evaluation.strength_spread_min_duels))
        seconds.append(time.perf_counter() - started)
        previous = result
    return scores, seconds


def ranking_days(config: DuelRatingConfig, lockbox_section: bool) -> list[int]:
    """Ranking-quality as-of days of a section: the configured ranking dates before the lockbox, or the
    lockbox period itself, in steps of ``ranking.as_of_step_days``."""
    step = config.ranking.as_of_step_days
    if lockbox_section:
        current, last = _day(config.evaluation.lockbox_start), _day(config.evaluation.lockbox_end)
    else:
        current = _day(config.ranking.first_as_of)
        last = min(_day(config.ranking.last_as_of), _day(config.evaluation.lockbox_start) - 1)
    days: list[int] = []
    while current <= last:
        days.append(current)
        current += step
    return days


def _hltv_top20_comparison(maps: _Maps) -> dict[str, Any]:
    """The comparison with the HLTV year-end Top 20 needs demos for the whole year; say whether they exist."""
    first, last = (int(maps.all_day.min()), int(maps.all_day.max())) if len(maps.all_day) else (None, None)
    span = None if first is None or last is None else last - first + 1
    covered = span is not None and span >= DAYS_PER_YEAR
    reason = ("the demos cover a full year, but the comparison needs an HLTV Top 20 source that is not built yet"
              if covered else "the demos do not cover a full calendar year")
    return {"status": "not built" if covered else "not applicable", "reason": reason,
            "coverage_first_map": None if first is None else (EPOCH + timedelta(days=first)).isoformat(),
            "coverage_last_map": None if last is None else (EPOCH + timedelta(days=last)).isoformat(),
            "coverage_days": span}


def _quality_inputs(config: DuelRatingConfig, extraction: DuelExtraction, table: DuelTable, limit: int,
                    legacy: LegacyHistory, ranks: RankLookup) -> QualityInputs:
    players = extraction.players
    steam = players.column("steam_id").to_numpy().astype(np.int64)
    played = extraction.player_maps.filter(pc.less(extraction.player_maps.column("day"), limit))
    unranked = np.asarray(pc.is_null(players.column("first_team_rank")).to_numpy(zero_copy_only=False), dtype=bool)
    return QualityInputs(config, table, cut_evidence(RankingEvidence.from_extraction(extraction), limit), steam, unranked,
                         PlayerTeams(played, len(steam)), legacy, ranks)


@dataclass(frozen=True)
class SharedInputs:
    """What every variant of one extraction setting shares: the cut duel table and maps, and the outside inputs.

    Nothing in it depends on the fit, ranking or evaluation settings of a variant, so a grid builds it once per
    extraction setting and hands the same read-only object to every variant of that setting.
    """

    extraction: DuelExtraction
    table: DuelTable
    duel_map: Array
    maps: _Maps
    limit: int
    ranks: RankLookup
    legacy: LegacyHistory
    hltv3: Hltv3History
    player_steam: Array
    player_hltv: Array


@dataclass(frozen=True)
class OutsideInputs:
    """The outside inputs (rankings, ``player_strength_v1``, HLTV 3.0 maps) cut at one day, shared by all variants."""

    ranks: RankLookup
    legacy: LegacyHistory
    hltv3: Hltv3History


def outside_inputs(sources: DuelSources, comparison: ComparisonSources, limit: int) -> OutsideInputs:
    """Read the outside inputs once; no row dated on or after day ``limit`` is kept."""
    return OutsideInputs(RankLookup(sources.team_rankings(), limit),
                         LegacyHistory(comparison.player_strength_history(), limit),
                         Hltv3History(comparison.hltv_map_ratings(), limit))


def scoring_limit(config: DuelRatingConfig, lockbox: bool) -> int:
    """First day no duel, map or outside row may come from: the lockbox start, or the day after its end."""
    return _day(config.evaluation.lockbox_end) + 1 if lockbox else _day(config.evaluation.lockbox_start)


def shared_inputs(extraction: DuelExtraction, outside: OutsideInputs, limit: int) -> SharedInputs:
    """Cut an extraction at day ``limit`` and pair it with the outside inputs."""
    unsorted = duel_table(extraction)
    order = _day_order(unsorted.day)
    table = _between(_sorted_by_day(unsorted), None, limit)
    duel_map = _duel_maps(extraction)
    duel_map = (duel_map if order is None else duel_map[order])[:len(table.day)]
    players = extraction.players
    player_steam = players.column("steam_id").to_numpy().astype(np.int64)
    if len(player_steam) > 1 and not bool(np.all(player_steam[1:] > player_steam[:-1])):
        raise ComparisonError("the extraction's players must be numbered in ascending SteamID order")
    player_hltv = players.column("hltv_id").fill_null(NO_VALUE).to_numpy(zero_copy_only=False).astype(np.int64)
    return SharedInputs(extraction, table, duel_map, _maps(extraction, limit), limit, outside.ranks, outside.legacy,
                        outside.hltv3, player_steam, player_hltv)


def evaluate(config: DuelRatingConfig, sources: DuelSources, comparison: ComparisonSources, *,
             lockbox: bool = False) -> EvaluationReport:
    """Walk-forward evaluation of ``config``; the lockbox is scored only when ``lockbox`` is ``True``.

    ``comparison`` supplies the ``player_strength_v1`` history and the HLTV Rating 3.0 maps of the
    external baselines; team ranks come from ``sources``.

    Writes ``<output.experiment_location>/evaluations/<config hash>/report.{json,md}`` (or
    ``report_lockbox.*`` when the lockbox is scored) and returns the report.
    """
    if not isinstance(lockbox, bool):
        raise TypeError("lockbox must be True or False")
    started = time.perf_counter()
    if not walk_forward_days(config):
        raise EvaluationError(
            "No walk-forward date fits: ranking.first_as_of plus evaluation.horizon_days is after "
            "evaluation.lockbox_start.")
    if lockbox and not lockbox_days(config):
        raise EvaluationError("No lockbox date fits: the lockbox period is shorter than evaluation.horizon_days.")
    limit = scoring_limit(config, lockbox)
    extraction = extract_duels(config, sources)
    shared = shared_inputs(extraction, outside_inputs(sources, comparison, limit), limit)
    return evaluate_variant(config, shared, lockbox=lockbox, started=started)


def evaluate_variant(config: DuelRatingConfig, shared: SharedInputs, *, lockbox: bool,
                     started: float | None = None) -> EvaluationReport:
    """Fit, score and write the report of one variant on inputs prepared by ``shared_inputs``.

    ``shared`` must have been cut at ``scoring_limit(config, lockbox)``: a walk-forward evaluation is only
    ever handed a table that ends at the lockbox start.
    """
    started = time.perf_counter() if started is None else started
    if shared.limit != scoring_limit(config, lockbox):
        raise EvaluationError("the shared inputs were cut at a different day than this evaluation scores to.")
    dates = walk_forward_days(config)
    if not dates:
        raise EvaluationError(
            "No walk-forward date fits: ranking.first_as_of plus evaluation.horizon_days is after "
            "evaluation.lockbox_start.")
    lockbox_dates = lockbox_days(config) if lockbox else []
    if lockbox and not lockbox_dates:
        raise EvaluationError("No lockbox date fits: the lockbox period is shorter than evaluation.horizon_days.")
    extraction, table, duel_map, maps, limit = shared.extraction, shared.table, shared.duel_map, shared.maps, shared.limit
    baselines = ExternalBaselines(config, shared.player_steam, shared.player_hltv, shared.legacy, shared.hltv3,
                                  shared.ranks)
    quality = _quality_inputs(config, extraction, table, limit, shared.legacy, shared.ranks)

    scores, fit_seconds = _fit_dates(table, duel_map, config, dates, maps, None, baselines)
    won = np.concatenate([s.map_team_zero_won for s in scores])
    scale = _map_scale(np.concatenate([s.map_score for s in scores]), won)
    baseline_scales = {name: _map_scale(np.concatenate([s.baseline_scores[name] for s in scores]), won)
                       for name in BASELINE_NAMES}
    names = table.context_names
    quality_seconds = 0.0

    def quality_report(lockbox_section: bool) -> dict[str, Any]:
        nonlocal quality_seconds
        began = time.perf_counter()
        report = ranking_quality(quality, ranking_days(config, lockbox_section))
        quality_seconds += time.perf_counter() - began
        return report

    walk_forward = _section(scores, scale, baseline_scales, quality_report(False), names, config)
    sections: dict[str, Mapping[str, Any]] = {"walk_forward": walk_forward}
    lockbox_section: dict[str, Any] | None = None
    if lockbox:
        lockbox_scores, lockbox_seconds = _fit_dates(table, duel_map, config, lockbox_dates, maps, scores[-1].fit, baselines)
        fit_seconds += lockbox_seconds
        lockbox_section = _section(lockbox_scores, scale, baseline_scales, quality_report(True), names, config)
        sections["lockbox"] = lockbox_section

    document: dict[str, Any] = {
        "report_version": REPORT_VERSION, "config_hash": config.config_hash,
        "data_snapshot": extraction.snapshot_id, "extraction_hash": extraction.extraction_hash,
        "config": config.to_dict(), "horizon_days": config.evaluation.horizon_days,
        "step_days": config.evaluation.step_days,
        "walk_forward": walk_forward,
        "lockbox": {"requested": lockbox, "scored": lockbox, "start": config.evaluation.lockbox_start,
                    "end": config.evaluation.lockbox_end, "results": lockbox_section},
        "hltv_top_20": _hltv_top20_comparison(maps),
        "acceptance": _acceptance(config, sections),
        "run": {"started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "duel_table_from_cache": extraction.from_cache,
                "fit_seconds": round(sum(fit_seconds), 3), "report_section_seconds": round(quality_seconds, 3),
                "seconds": round(time.perf_counter() - started, 3)},
    }
    markdown = _markdown(document)
    json_path, markdown_path = report_paths(config, lockbox)
    _write_atomic(json_path, json.dumps(document, indent=2, sort_keys=True, allow_nan=False))
    _write_atomic(markdown_path, markdown)
    return EvaluationReport(config.config_hash, extraction.snapshot_id, lockbox, document["acceptance"]["passed"],
                            document, markdown, json_path, markdown_path)
