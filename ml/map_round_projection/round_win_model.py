"""Round-win model: P(team A wins a second-half round) from halftime information, antisymmetric between the teams.

For a second-half round in which A plays side ``s`` (``+1`` CT, ``-1`` T)::

    logit P(A wins) = s * (c + c_map) + w . x

* ``c`` is the CT advantage of every map and ``c_map`` the deviation of the map (the *map x side* term; ``map_side``
  feature).  A map not seen in fitting gets ``c`` only.
* ``x`` are the team features, each the difference "A minus B" of a quantity of the team (``halftime_score_difference``;
  ``world_rank_difference`` = log-rank difference plus the difference of the unranked flags; ``duel_strength_difference``
  = mean roster strength difference plus the difference of the unrated shares).  They do not depend on the side.

Exchanging the teams flips ``s`` and ``x``, so ``P(B wins) = 1 - P(A wins)`` exactly, and the orientation of a map (A =
lower team key) changes no probability.  ``predict_round_probabilities`` returns ``P(A wins)`` for A on CT and on T,
the arguments of ``score_process.score_distribution``.

The fit is a ridge logistic regression by Newton steps on the summed round log-loss: ``loss + strength/2 * |w|^2``,
with no penalty on ``c``.  Team features are divided by their root mean square over the fitting maps (nonzero entries);
side and map columns are not scaled.  Rounds are aggregated into groups of one map and one side of A, so the cost
depends on the number of maps, not rounds.  Only the maps selected by the ``fit_maps`` mask enter the fit, its scales and
its vocabulary of map names.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

import numpy as np
import numpy.typing as npt
import pyarrow as pa
import pyarrow.compute as pc

from cs_platform_common.match_format import Side

from .config import DUEL_STRENGTH_FEATURE, MAP_SIDE_FEATURE
from .team_strength import TeamStrength

__all__ = ["RoundGroups", "RoundWinModel", "TeamColumns", "aggregate_second_half", "build_team_columns",
           "fit_round_win_model", "predict_round_probabilities"]

Floats = npt.NDArray[np.float64]

TEAM_FEATURE_COLUMNS = {
    "halftime_score_difference": ("halftime_score_difference",),
    "world_rank_difference": ("log_world_rank_difference", "unranked_difference"),
    DUEL_STRENGTH_FEATURE: ("duel_strength_difference", "unrated_share_difference"),
}
MAX_NEWTON_STEPS = 100
NEWTON_TOLERANCE = 1e-10
SIDE_WEIGHT_NAME = "ct_advantage"


class FitError(RuntimeError):
    """The round model cannot be fitted on the selected maps."""


@dataclass(frozen=True)
class TeamColumns:
    """Per-map team features: ``matrix`` has one row per map and one column per name; antisymmetric."""

    names: tuple[str, ...]
    matrix: Floats


@dataclass(frozen=True)
class RoundGroups:
    """Second-half rounds aggregated per map and side of A: ``rounds`` played, ``wins`` of A, ``side_sign`` +1 CT."""

    map_index: npt.NDArray[np.int64]
    side_sign: Floats
    rounds: Floats
    wins: Floats


@dataclass(frozen=True)
class RoundWinModel:
    features: tuple[str, ...]
    regularisation: float
    side_weight: float
    map_weights: dict[str, float]
    team_names: tuple[str, ...]
    team_weights: Floats
    team_scales: Floats
    fit_maps: int
    fit_rounds: int

    def coefficients(self) -> dict[str, float]:
        """Weights in the units of the raw features (team columns divided by their fit scale)."""
        found = {SIDE_WEIGHT_NAME: self.side_weight}
        found.update({f"{SIDE_WEIGHT_NAME}:{name}": weight for name, weight in sorted(self.map_weights.items())})
        found.update({name: float(weight / scale) for name, weight, scale in
                      zip(self.team_names, self.team_weights, self.team_scales)})
        return found


def _log_rank_term(rank: pa.ChunkedArray) -> tuple[Floats, Floats]:
    """Per team: ``-log(rank)`` (0 when unranked) and the unranked flag."""
    values = pc.fill_null(pc.cast(rank, pa.float64()), 0.0).to_numpy()
    unranked = np.asarray(pc.is_null(rank).to_numpy(zero_copy_only=False), dtype=float)
    return -np.log(np.where(values > 0, values, 1.0)), unranked


def build_team_columns(maps: pa.Table, features: Sequence[str], strength: TeamStrength | None) -> TeamColumns:
    """The antisymmetric team columns of the listed features for every map of ``maps``."""
    names: list[str] = []
    columns: list[Floats] = []
    for feature in features:
        if feature == MAP_SIDE_FEATURE:
            continue
        if feature == "halftime_score_difference":
            diff = (maps.column("a_halftime_rounds").to_numpy() - maps.column("b_halftime_rounds").to_numpy())
            columns.append(diff.astype(float))
        elif feature == "world_rank_difference":
            term_a, flag_a = _log_rank_term(maps.column("a_world_rank"))
            term_b, flag_b = _log_rank_term(maps.column("b_world_rank"))
            columns += [term_a - term_b, flag_a - flag_b]
        elif feature == DUEL_STRENGTH_FEATURE:
            if strength is None:
                raise FitError(f"{DUEL_STRENGTH_FEATURE} needs the team strength of the maps.")
            columns += [strength.a_mean - strength.b_mean, strength.a_unrated_share - strength.b_unrated_share]
        else:
            raise FitError(f"unknown feature {feature!r}")
        names += TEAM_FEATURE_COLUMNS[feature]
    matrix = np.column_stack(columns) if columns else np.zeros((maps.num_rows, 0))
    return TeamColumns(tuple(names), matrix)


def aggregate_second_half(maps: pa.Table, second_half: pa.Table) -> RoundGroups:
    """Aggregate the second-half round rows per map (row index in ``maps``) and side of A."""
    index = pa.table({"match_id": maps.column("match_id"), "map_partition": maps.column("map_partition"),
                      "map_index": pa.array(np.arange(maps.num_rows, dtype=np.int64))})
    joined = second_half.select(["match_id", "map_partition", "a_side", "a_won"]).join(
        index, keys=["match_id", "map_partition"], join_type="inner")
    joined = joined.append_column("won", pc.cast(joined.column("a_won"), pa.float64()))
    grouped = joined.group_by(["map_index", "a_side"]).aggregate([("won", "sum"), ("won", "count")])
    sides = grouped.column("a_side").to_pylist()
    return RoundGroups(
        map_index=grouped.column("map_index").to_numpy().astype(np.int64),
        side_sign=np.array([1.0 if side == Side.CT.value else -1.0 for side in sides]),
        rounds=grouped.column("won_count").to_numpy().astype(float),
        wins=grouped.column("won_sum").to_numpy().astype(float))


def _sigmoid(z: Floats) -> Floats:
    return 1.0 / (1.0 + np.exp(-z))


def fit_round_win_model(features: Sequence[str], map_names: Sequence[str], team: TeamColumns, groups: RoundGroups,
                        fit_maps: npt.NDArray[np.bool_], regularisation: float) -> RoundWinModel:
    """Fit on the second-half rounds of the maps selected by ``fit_maps`` only."""
    keep = fit_maps[groups.map_index]
    if not keep.any():
        raise FitError("no second-half round to fit on")
    names = np.asarray(map_names, dtype=object)
    vocabulary = sorted({str(name) for name in names[fit_maps]})
    vocabulary_index = {name: position for position, name in enumerate(vocabulary)}
    group_map = groups.map_index[keep]
    sign, rounds, wins = groups.side_sign[keep], groups.rounds[keep], groups.wins[keep]

    scales = np.ones(team.matrix.shape[1])
    for column in range(team.matrix.shape[1]):
        values = team.matrix[fit_maps, column]
        nonzero = values[values != 0.0]
        if nonzero.size:
            scales[column] = float(np.sqrt(np.mean(nonzero ** 2)))
    side_columns = 1 + len(vocabulary)
    design = np.zeros((len(group_map), side_columns + team.matrix.shape[1]))
    design[:, 0] = sign
    for row, map_position in enumerate(group_map):
        design[row, 1 + vocabulary_index[str(names[map_position])]] = sign[row]
    design[:, side_columns:] = team.matrix[group_map] / scales
    penalty = np.ones(design.shape[1])
    penalty[0] = 0.0

    weights = np.zeros(design.shape[1])
    for _ in range(MAX_NEWTON_STEPS):
        p = _sigmoid(design @ weights)
        gradient = design.T @ (rounds * p - wins) + regularisation * penalty * weights
        hessian = (design * (rounds * p * (1.0 - p))[:, None]).T @ design + regularisation * np.diag(penalty)
        try:
            step = np.linalg.solve(hessian, gradient)
        except np.linalg.LinAlgError as exc:
            raise FitError("the round model's Hessian is singular") from exc
        weights = weights - step
        if float(np.max(np.abs(step))) < NEWTON_TOLERANCE:
            break
    else:
        raise FitError(f"the round model did not converge in {MAX_NEWTON_STEPS} Newton steps")
    return RoundWinModel(
        features=tuple(features), regularisation=float(regularisation), side_weight=float(weights[0]),
        map_weights={name: float(weights[1 + position]) for name, position in vocabulary_index.items()},
        team_names=team.names, team_weights=weights[side_columns:].copy(), team_scales=scales,
        fit_maps=int(fit_maps.sum()), fit_rounds=int(rounds.sum()))


def predict_round_probabilities(model: RoundWinModel, map_names: Sequence[str],
                                team: TeamColumns) -> tuple[Floats, Floats]:
    """``P(A wins a round)`` with A on CT and with A on T, one entry per map.

    Exchanging the teams (``team`` negated, the side of A exchanged) maps ``(p_ct, p_t)`` to ``(1 - p_t, 1 - p_ct)``.
    """
    side = np.array([model.side_weight + model.map_weights.get(str(name), 0.0) for name in map_names])
    advantage = (team.matrix / model.team_scales) @ model.team_weights if len(model.team_weights) else 0.0
    return _sigmoid(side + advantage), _sigmoid(-side + advantage)
