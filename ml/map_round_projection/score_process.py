"""Exact score process from a halftime state: remaining rounds, overtime and the map winner.

Team A and team B play independent rounds given the halftime state. A wins a round with probability
``p_a_win_on_ct`` when it plays CT and ``p_a_win_on_t`` when it plays T; B wins the complement. The
format (first to 13, overtime segments of 6 won at 4 with 3-3 starting another, side swaps before rounds
13, 28, 34, ...) comes from ``cs_platform_common.match_format``; the side A plays in each round is
``side_in_round`` applied to its round-1 side (the other side than its second-half side, because the
sides swap before round 13).

The result is the joint mass P(R = r, winner) for the remaining rounds ``R = rounds_played - 12``. The
remaining-round distribution, P(A wins) and the overtime probability all derive from one pass, so they are
consistent with each other. Overtime segments are added until the mass still undecided is below
``OVERTIME_TAIL_MASS``; that leftover is reported as ``truncated_mass``.

Only products and sums of probabilities are used (no logarithms, no division), so probabilities of 0 and
1 and values within 1e-12 of them stay exact and finite.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Sequence

import numpy as np
import numpy.typing as npt

from cs_platform_common.match_format import (
    OVERTIME_HALF_ROUNDS,
    OVERTIME_SEGMENT_ROUNDS,
    OVERTIME_SEGMENT_WIN_ROUNDS,
    REGULATION_HALF_ROUNDS,
    ROUNDS_TO_WIN,
    Side,
    side_in_round,
)

__all__ = ["MAX_OVERTIME_SEGMENTS", "OVERTIME_TAIL_MASS", "ScoreDistribution", "score_distribution"]

# Overtime segments are added until the undecided mass of every map is below this (spec criterion 9).
OVERTIME_TAIL_MASS: Final = 1e-9
# Guard against probabilities so extreme that overtime practically never ends (for example A winning
# every round on CT and losing every round on T keeps 3-3 segments forever). Fails instead of looping.
MAX_OVERTIME_SEGMENTS: Final = 1000

_HALFTIME_ROUNDS: Final = REGULATION_HALF_ROUNDS
_REGULATION_LAST_ROUND: Final = 2 * REGULATION_HALF_ROUNDS
_FIRST_OVERTIME_ROUND: Final = _REGULATION_LAST_ROUND + 1


@dataclass(frozen=True)
class ScoreDistribution:
    """Outcome distribution per map; row ``i`` is map ``i``.

    ``remaining_rounds`` is the support 1..K; column ``j`` is ``R = remaining_rounds[j]``. The arrays
    ``a_wins_by_remaining`` and ``b_wins_by_remaining`` hold P(R = r and that team wins the map).
    ``p_overtime`` is the probability that the score reaches 12-12. ``truncated_mass`` is the
    probability still undecided after the last overtime segment (below ``OVERTIME_TAIL_MASS``).
    """

    remaining_rounds: npt.NDArray[np.int64]
    a_wins_by_remaining: npt.NDArray[np.float64]
    b_wins_by_remaining: npt.NDArray[np.float64]
    p_overtime: npt.NDArray[np.float64]
    truncated_mass: npt.NDArray[np.float64]

    @property
    def remaining_pmf(self) -> npt.NDArray[np.float64]:
        return self.a_wins_by_remaining + self.b_wins_by_remaining

    @property
    def p_a_wins(self) -> npt.NDArray[np.float64]:
        return self.a_wins_by_remaining.sum(axis=1)

    @property
    def p_b_wins(self) -> npt.NDArray[np.float64]:
        return self.b_wins_by_remaining.sum(axis=1)


def score_distribution(
    halftime_score_a: npt.ArrayLike,
    halftime_score_b: npt.ArrayLike,
    a_second_half_side: Sequence[Side],
    p_a_win_on_ct: npt.ArrayLike,
    p_a_win_on_t: npt.ArrayLike,
) -> ScoreDistribution:
    """Distribution of the remaining rounds, overtime and the winner for each map.

    ``halftime_score_a`` and ``halftime_score_b`` are the scores after round 12 (they total 12).
    ``a_second_half_side`` is the side A plays in round 13. ``p_a_win_on_ct`` and ``p_a_win_on_t`` are
    the probabilities that A wins a round while playing CT and T. All arguments have one entry per map.
    Exchanging the teams maps ``(a, b, side, p_ct, p_t)`` to ``(b, a, side.other, 1 - p_t, 1 - p_ct)``.
    """
    score_a, score_b, a_is_ct_second_half, p_ct, p_t = _validated_inputs(
        halftime_score_a, halftime_score_b, a_second_half_side, p_a_win_on_ct, p_a_win_on_t
    )
    count = score_a.size
    a_first_half_ct = ~a_is_ct_second_half
    rows = np.arange(count)

    def round_win_probability(round_number: int) -> npt.NDArray[np.float64]:
        # A plays CT in this round when its first-half side was CT and the sides swapped an even number
        # of times, or it started on T and swapped an odd number of times.
        ct_first_plays_ct = side_in_round(Side.CT, round_number) is Side.CT
        a_plays_ct = a_first_half_ct if ct_first_plays_ct else a_is_ct_second_half
        return np.where(a_plays_ct, p_ct, p_t)

    a_columns: dict[int, npt.NDArray[np.float64]] = {}
    b_columns: dict[int, npt.NDArray[np.float64]] = {}

    # Regulation: live[:, a] is the mass at A's round count a (B's is rounds played - a), both below 13.
    live = np.zeros((count, ROUNDS_TO_WIN + 1))
    live[rows, score_a] = 1.0
    for round_number in range(_HALFTIME_ROUNDS + 1, _REGULATION_LAST_ROUND + 1):
        p = round_win_probability(round_number)
        advanced = np.zeros_like(live)
        advanced[:, 1:] = live[:, :-1] * p[:, None]
        advanced += live * (1.0 - p)[:, None]
        remaining = round_number - _HALFTIME_ROUNDS
        a_columns[remaining] = advanced[:, ROUNDS_TO_WIN].copy()
        advanced[:, ROUNDS_TO_WIN] = 0.0
        b_score = round_number - ROUNDS_TO_WIN  # A's count at which B has just reached 13
        if 0 <= b_score < ROUNDS_TO_WIN:
            b_columns[remaining] = advanced[:, b_score].copy()
            advanced[:, b_score] = 0.0
        live = advanced
    carry = live[:, REGULATION_HALF_ROUNDS].copy()  # 12-12
    p_overtime = carry.copy()

    # Overtime: one segment at a time; within it the state is A's wins x, with B's wins = rounds - x.
    segment = 0
    while carry.max(initial=0.0) >= OVERTIME_TAIL_MASS:
        if segment >= MAX_OVERTIME_SEGMENTS:
            raise ValueError(
                f"overtime still holds mass {carry.max():.3e} (limit {OVERTIME_TAIL_MASS:.0e}) after "
                f"{MAX_OVERTIME_SEGMENTS} segments; the round probabilities are too extreme"
            )
        first_round = _FIRST_OVERTIME_ROUND + segment * OVERTIME_SEGMENT_ROUNDS
        in_segment = np.zeros((count, OVERTIME_SEGMENT_WIN_ROUNDS + 1))
        in_segment[:, 0] = carry
        for played in range(OVERTIME_SEGMENT_ROUNDS):
            round_number = first_round + played
            p = round_win_probability(round_number)
            advanced = np.zeros_like(in_segment)
            advanced[:, 1:] = in_segment[:, :-1] * p[:, None]
            advanced += in_segment * (1.0 - p)[:, None]
            remaining = round_number - _HALFTIME_ROUNDS
            a_columns[remaining] = advanced[:, OVERTIME_SEGMENT_WIN_ROUNDS].copy()
            advanced[:, OVERTIME_SEGMENT_WIN_ROUNDS] = 0.0
            b_wins_needed_at = played + 1 - OVERTIME_SEGMENT_WIN_ROUNDS  # A's count when B has 4
            if b_wins_needed_at >= 0:
                b_columns[remaining] = advanced[:, b_wins_needed_at].copy()
                advanced[:, b_wins_needed_at] = 0.0
            in_segment = advanced
        carry = in_segment[:, OVERTIME_HALF_ROUNDS].copy()  # 3-3: the next segment
        segment += 1

    widest = max(max(a_columns), max(b_columns))
    a_wins = np.zeros((count, widest))
    b_wins = np.zeros((count, widest))
    for remaining, column in a_columns.items():
        a_wins[:, remaining - 1] = column
    for remaining, column in b_columns.items():
        b_wins[:, remaining - 1] = column
    return ScoreDistribution(
        remaining_rounds=np.arange(1, widest + 1, dtype=np.int64),
        a_wins_by_remaining=a_wins,
        b_wins_by_remaining=b_wins,
        p_overtime=p_overtime,
        truncated_mass=carry,
    )


def _validated_inputs(
    halftime_score_a: npt.ArrayLike,
    halftime_score_b: npt.ArrayLike,
    a_second_half_side: Sequence[Side],
    p_a_win_on_ct: npt.ArrayLike,
    p_a_win_on_t: npt.ArrayLike,
) -> tuple[
    npt.NDArray[np.int64],
    npt.NDArray[np.int64],
    npt.NDArray[np.bool_],
    npt.NDArray[np.float64],
    npt.NDArray[np.float64],
]:
    sides = list(a_second_half_side)
    if not all(isinstance(side, Side) for side in sides):
        raise ValueError("a_second_half_side must contain only match-format Side values")
    scores = []
    for name, values in (("halftime_score_a", halftime_score_a), ("halftime_score_b", halftime_score_b)):
        array = np.atleast_1d(np.asarray(values))
        if array.ndim != 1:
            raise ValueError(f"{name} must be one-dimensional")
        if not np.issubdtype(array.dtype, np.integer):
            if array.dtype.kind != "f" or not np.array_equal(array, np.floor(array)) or array.size == 0:
                raise ValueError(f"{name} must hold whole round counts")
        scores.append(array.astype(np.int64))
    probabilities = []
    for name, values in (("p_a_win_on_ct", p_a_win_on_ct), ("p_a_win_on_t", p_a_win_on_t)):
        array = np.atleast_1d(np.asarray(values, dtype=np.float64))
        if array.ndim != 1:
            raise ValueError(f"{name} must be one-dimensional")
        probabilities.append(array)
    score_a, score_b = scores
    p_ct, p_t = probabilities
    count = len(sides)
    if not (score_a.size == score_b.size == p_ct.size == p_t.size == count):
        raise ValueError("all arguments need one entry per map")
    for name, array in (("p_a_win_on_ct", p_ct), ("p_a_win_on_t", p_t)):
        if not ((array >= 0.0) & (array <= 1.0)).all():  # False for NaN as well
            raise ValueError(f"{name} must lie in [0, 1]")
    if ((score_a < 0) | (score_b < 0) | (score_a + score_b != _HALFTIME_ROUNDS)).any():
        raise ValueError(f"halftime scores must be non-negative and total {_HALFTIME_ROUNDS} rounds")
    is_ct = np.array([side is Side.CT for side in sides], dtype=bool)
    return score_a, score_b, is_ct, p_ct, p_t
