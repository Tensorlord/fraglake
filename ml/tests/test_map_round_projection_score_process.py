"""Score process: exact remaining-round, overtime and winner distributions.

Expected values come from closed forms worked out by hand from the match format (first to 13, overtime
segments of 6 won at 4, 3-3 continues, sides swap before rounds 13, 28, 34, ...) and from a brute-force
reference that walks (score A, score B) states and stops at ``legal_final_score``.
"""
from __future__ import annotations

from functools import lru_cache
from math import comb
from pathlib import Path
import sys

import numpy as np
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from cs_platform_common.match_format import (  # noqa: E402
    Side,
    legal_final_score,
    side_in_round,
)
from map_round_projection import score_process  # noqa: E402
from map_round_projection.score_process import score_distribution  # noqa: E402

TOLERANCE = 1e-9
HALFTIME_ROUNDS = 12


def _one(a, b, side, p_ct, p_t):
    return score_distribution([a], [b], [side], [p_ct], [p_t])


def _reference(a0, b0, a_second_half_side, p_ct, p_t, max_remaining):
    """Brute-force P(R = r, A wins?) for r <= max_remaining, stopping at the legal final scores.

    A's side in round n is derived from its round-1 side through the shared rule.
    """
    first_half_side = a_second_half_side.other

    @lru_cache(maxsize=None)
    def walk(a, b):
        if legal_final_score(a, b):
            return {(a + b - HALFTIME_ROUNDS, a > b): 1.0}
        if a + b - HALFTIME_ROUNDS >= max_remaining:
            return {}
        round_number = a + b + 1
        p = p_ct if side_in_round(first_half_side, round_number) is Side.CT else p_t
        out: dict = {}
        for (r, a_won), mass in walk(a + 1, b).items():
            out[(r, a_won)] = out.get((r, a_won), 0.0) + p * mass
        for (r, a_won), mass in walk(a, b + 1).items():
            out[(r, a_won)] = out.get((r, a_won), 0.0) + (1 - p) * mass
        return out

    return walk(a0, b0)


def test_twelve_nil_at_even_odds_is_geometric():
    for side in (Side.CT, Side.T):
        result = _one(12, 0, side, 0.5, 0.5)
        pmf = result.remaining_pmf[0]
        for k in range(1, 13):
            assert pmf[k - 1] == pytest.approx(0.5**k, abs=1e-15)
        assert result.p_overtime[0] == pytest.approx(0.5**12, abs=1e-15)
        # Overtime is a fair coin at p = 0.5, so A also takes half of the overtime mass.
        assert result.p_a_wins[0] == pytest.approx(1 - 0.5**12 + 0.5**13, abs=TOLERANCE)


def test_support_starts_at_one_and_columns_are_remaining_rounds():
    result = _one(12, 0, Side.CT, 0.5, 0.5)
    assert result.remaining_rounds[0] == 1
    assert np.array_equal(result.remaining_rounds, np.arange(1, result.remaining_rounds.size + 1))
    assert result.remaining_pmf.shape == (1, result.remaining_rounds.size)


def test_six_all_needs_at_least_seven_rounds():
    result = _one(6, 6, Side.CT, 0.5, 0.5)
    pmf = result.remaining_pmf[0]
    assert pmf[:6].sum() == 0.0
    # Seven rounds end the map only when one team wins them all.
    assert pmf[6] == pytest.approx(2 * 0.5**7, abs=1e-15)
    assert result.remaining_pmf.sum() == pytest.approx(1.0, abs=TOLERANCE)
    assert result.p_a_wins[0] == pytest.approx(0.5, abs=TOLERANCE)


@pytest.mark.parametrize("a0", range(0, 13))
def test_mass_sums_to_one_and_only_legal_endpoints(a0):
    b0 = HALFTIME_ROUNDS - a0
    for side in (Side.CT, Side.T):
        result = _one(a0, b0, side, 0.57, 0.43)
        assert result.remaining_pmf.sum() == pytest.approx(1.0, abs=TOLERANCE)
        assert (result.a_wins_by_remaining >= 0).all() and (result.b_wins_by_remaining >= 0).all()
        for column, remaining in enumerate(result.remaining_rounds):
            total = HALFTIME_ROUNDS + int(remaining)
            for winner_is_a, mass in (
                (True, result.a_wins_by_remaining[0, column]),
                (False, result.b_wins_by_remaining[0, column]),
            ):
                endpoints = [
                    (a, total - a)
                    for a in range(a0, total - b0 + 1)
                    if legal_final_score(a, total - a) and (a > total - a) == winner_is_a
                ]
                if not endpoints:
                    assert mass == 0.0, (remaining, winner_is_a)


def test_mass_exists_only_at_regulation_and_overtime_remaining_values():
    result = _one(6, 6, Side.CT, 0.5, 0.5)
    # Regulation ends by R = 12; a decided overtime segment adds 4..6 rounds to 24 + 6j.
    legal = set(range(1, 13)) | {16 + 6 * j + x for j in range(40) for x in range(3)}
    for remaining, mass in zip(result.remaining_rounds, result.remaining_pmf[0]):
        if int(remaining) not in legal:
            assert mass == 0.0, remaining
    assert result.remaining_pmf[0, 12] == 0.0  # R = 13 does not exist


@pytest.mark.parametrize(
    "a0, side, p_ct, p_t",
    [(6, Side.CT, 0.5, 0.5), (7, Side.T, 0.62, 0.41), (3, Side.CT, 0.35, 0.7), (12, Side.T, 0.2, 0.55),
     (0, Side.CT, 0.8, 0.45), (9, Side.T, 0.5, 0.6)],
)
def test_matches_brute_force_reference(a0, side, p_ct, p_t):
    b0 = HALFTIME_ROUNDS - a0
    result = _one(a0, b0, side, p_ct, p_t)
    max_remaining = min(result.remaining_rounds.size, 60)
    expected = _reference(a0, b0, side, p_ct, p_t, max_remaining)
    for remaining in range(1, max_remaining + 1):
        for winner_is_a, array in ((True, result.a_wins_by_remaining), (False, result.b_wins_by_remaining)):
            assert array[0, remaining - 1] == pytest.approx(
                expected.get((remaining, winner_is_a), 0.0), abs=1e-13
            ), (remaining, winner_is_a)


def _a_wins_four_one(round_probabilities, lost_round_index):
    """P(A wins a segment 4-1) for the given per-round win probabilities of A, round index 0..4.

    A loses the round at ``lost_round_index`` (0..3) and wins the other four; the fifth round is a win.
    """
    probability = 1.0
    for index in range(5):
        p = round_probabilities[index]
        probability *= (1 - p) if index == lost_round_index else p
    return probability


@pytest.mark.parametrize("side", [Side.CT, Side.T])
def test_overtime_sides_alternate_through_segments(side):
    """Hand-derived overtime closed forms.

    A keeps the side of round 24 for rounds 25-27 and swaps for 28-30 (p_s then p_o). The next segment
    starts on the side of round 30 (p_o) and swaps before round 34 (back to p_s).
    """
    p_ct, p_t = 0.7, 0.3
    p_s = p_ct if side is Side.CT else p_t
    p_o = p_t if side is Side.CT else p_ct
    result = _one(6, 6, side, p_ct, p_t)
    entering = result.p_overtime[0]
    assert entering > 0.01

    def a_mass(remaining):
        return result.a_wins_by_remaining[0, remaining - 1]

    def b_mass(remaining):
        return result.b_wins_by_remaining[0, remaining - 1]

    # 4-0 in the first segment (R = 16).
    assert a_mass(16) == pytest.approx(entering * p_s**3 * p_o, rel=1e-12)
    assert b_mass(16) == pytest.approx(entering * (1 - p_s) ** 3 * (1 - p_o), rel=1e-12)
    # 4-1 (R = 17): the lost round is any of the first four; rounds 28 and 29 use the other side.
    five_rounds = [p_s, p_s, p_s, p_o, p_o]
    assert a_mass(17) == pytest.approx(
        entering * sum(_a_wins_four_one(five_rounds, lost) for lost in range(4)), rel=1e-12
    )
    # Segment 1 (R = 22 for 4-0) starts after a 3-3 segment 0 and begins on p_o, swapping before round 34.
    p_three_all = sum(
        comb(3, i) * p_s**i * (1 - p_s) ** (3 - i) * comb(3, 3 - i) * p_o ** (3 - i) * (1 - p_o) ** i
        for i in range(4)
    )
    assert a_mass(22) == pytest.approx(entering * p_three_all * p_o**3 * p_s, rel=1e-12)
    assert b_mass(22) == pytest.approx(
        entering * p_three_all * (1 - p_o) ** 3 * (1 - p_s), rel=1e-12
    )


def test_team_exchange_swaps_winner_and_keeps_remaining_distribution():
    rng = np.random.default_rng(7)
    n = 40
    a0 = rng.integers(0, 13, n)
    b0 = HALFTIME_ROUNDS - a0
    sides = [Side.CT if flag else Side.T for flag in rng.integers(0, 2, n)]
    p_ct = rng.uniform(0.05, 0.95, n)
    p_t = rng.uniform(0.05, 0.95, n)
    direct = score_distribution(a0, b0, sides, p_ct, p_t)
    # B plays the other side in round 13; on the side s' it wins with 1 - p_A(other of s').
    exchanged = score_distribution(b0, a0, [side.other for side in sides], 1 - p_t, 1 - p_ct)
    width = min(direct.remaining_rounds.size, exchanged.remaining_rounds.size)
    assert np.allclose(exchanged.remaining_pmf[:, :width], direct.remaining_pmf[:, :width], atol=1e-13)
    assert np.allclose(exchanged.p_a_wins, 1 - direct.p_a_wins, atol=2 * TOLERANCE)
    assert np.allclose(exchanged.p_overtime, direct.p_overtime, atol=1e-13)


def test_certain_round_win_is_a_point_mass():
    result = _one(7, 5, Side.CT, 1.0, 1.0)
    assert result.remaining_pmf[0, 13 - 7 - 1] == 1.0
    assert result.remaining_pmf.sum() == 1.0
    assert result.p_a_wins[0] == 1.0
    assert result.p_overtime[0] == 0.0
    result = _one(7, 5, Side.T, 0.0, 0.0)
    assert result.remaining_pmf[0, 13 - 5 - 1] == 1.0
    assert result.p_a_wins[0] == 0.0


def test_certain_win_on_one_side_only_resolves_without_overtime():
    # A on CT wins every round: 9 wins take a 4-8 halftime to 13-8.
    result = _one(4, 8, Side.CT, 1.0, 0.0)
    assert result.remaining_pmf[0, 8] == 1.0
    assert result.p_a_wins[0] == 1.0
    # A on T wins no round: B reaches 13 after 5 rounds.
    result = _one(4, 8, Side.T, 1.0, 0.0)
    assert result.remaining_pmf[0, 4] == 1.0
    assert result.p_a_wins[0] == 0.0


def test_vectorised_result_equals_per_map_results():
    rng = np.random.default_rng(3)
    n = 25
    a0 = rng.integers(0, 13, n)
    b0 = HALFTIME_ROUNDS - a0
    sides = [Side.CT if flag else Side.T for flag in rng.integers(0, 2, n)]
    p_ct = rng.uniform(0.1, 0.9, n)
    p_t = rng.uniform(0.1, 0.9, n)
    batch = score_distribution(a0, b0, sides, p_ct, p_t)
    for i in range(n):
        single = _one(int(a0[i]), int(b0[i]), sides[i], p_ct[i], p_t[i])
        width = min(single.remaining_rounds.size, batch.remaining_rounds.size)
        assert np.allclose(batch.remaining_pmf[i, :width], single.remaining_pmf[0, :width], atol=1e-14)
        assert batch.p_a_wins[i] == pytest.approx(single.p_a_wins[0], abs=2 * TOLERANCE)
        assert batch.p_overtime[i] == pytest.approx(single.p_overtime[0], abs=1e-14)


def test_one_run_gives_consistent_outputs():
    result = _one(12, 0, Side.CT, 0.5, 0.5)
    assert result.p_a_wins[0] + result.p_b_wins[0] == pytest.approx(1.0, abs=TOLERANCE)
    assert result.p_a_wins[0] + result.p_b_wins[0] == pytest.approx(result.remaining_pmf.sum(), abs=1e-15)
    # The overtime probability is the mass of the remaining-round distribution beyond regulation.
    assert result.p_overtime[0] == pytest.approx(result.remaining_pmf[0, 12:].sum(), abs=TOLERANCE)
    # A map that cannot reach 12-12 has no overtime mass.
    certain = _one(12, 0, Side.CT, 1.0, 1.0)
    assert certain.p_overtime[0] == 0.0
    assert certain.remaining_pmf[0, 12:].sum() == 0.0


# A wins every CT round and loses every T round (or the reverse) from a halftime that reaches 12-12 with
# near certainty: each 3-3 overtime segment repeats, so no finite number of segments decides the map.
_ENDLESS_OVERTIME = {(0, 1 - 1e-12, 1e-12), (12, 1e-12, 1 - 1e-12)}


@pytest.mark.parametrize("a0, p_ct, p_t", sorted(_ENDLESS_OVERTIME))
def test_overtime_that_never_ends_is_an_error(a0, p_ct, p_t):
    with pytest.raises(ValueError, match="overtime"):
        _one(a0, HALFTIME_ROUNDS - a0, Side.CT, p_ct, p_t)


_EXTREME_CASES = [
    (a0, p_ct, p_t)
    for a0 in (0, 6, 11, 12)
    for p_ct, p_t in [(1e-12, 1e-12), (1 - 1e-12, 1 - 1e-12), (1e-12, 1 - 1e-12), (1 - 1e-12, 1e-12),
                      (0.0, 0.5), (1.0, 0.5), (1e-300, 0.5)]
    if (a0, p_ct, p_t) not in _ENDLESS_OVERTIME
]


@pytest.mark.parametrize("a0, p_ct, p_t", _EXTREME_CASES)
def test_extreme_probabilities_stay_finite_and_normalised(a0, p_ct, p_t):
    result = _one(a0, HALFTIME_ROUNDS - a0, Side.CT, p_ct, p_t)
    for array in (result.remaining_pmf, result.a_wins_by_remaining, result.b_wins_by_remaining):
        assert np.isfinite(array).all() and (array >= 0).all()
    assert result.remaining_pmf.sum() == pytest.approx(1.0, abs=TOLERANCE)
    assert 0.0 <= result.p_a_wins[0] <= 1.0 + TOLERANCE


def test_tail_beyond_the_cut_is_below_tolerance_and_reported():
    result = _one(6, 6, Side.CT, 0.5, 0.5)
    assert 0.0 < result.truncated_mass[0] < TOLERANCE
    assert result.remaining_pmf.sum() + result.truncated_mass[0] == pytest.approx(1.0, abs=1e-12)


def test_fails_when_overtime_cannot_be_resolved_within_the_segment_cap(monkeypatch):
    monkeypatch.setattr(score_process, "MAX_OVERTIME_SEGMENTS", 3)
    with pytest.raises(ValueError, match="overtime"):
        _one(6, 6, Side.CT, 0.5, 0.5)


@pytest.mark.parametrize(
    "arguments",
    [
        ([7], [6], [Side.CT], [0.5], [0.5]),  # halftime must total 12 rounds
        ([13], [-1], [Side.CT], [0.5], [0.5]),
        ([6], [6], [Side.CT], [1.1], [0.5]),
        ([6], [6], [Side.CT], [0.5], [-0.1]),
        ([6], [6], [Side.CT], [float("nan")], [0.5]),
        ([6], [6], ["CT"], [0.5], [0.5]),  # a side is a match-format Side
        ([6, 6], [6], [Side.CT], [0.5], [0.5]),  # lengths differ
        ([6.5], [5.5], [Side.CT], [0.5], [0.5]),  # integer rounds only
    ],
)
def test_rejects_invalid_input(arguments):
    with pytest.raises(ValueError):
        score_distribution(*arguments)
