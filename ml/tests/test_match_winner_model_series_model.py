"""Series law and series random effect of the match winner model (research series_effect.py).

Expected values: Bo-N laws computed by hand from the series formats (first to 1, 2, 3 map wins); the
Gauss-Hermite expectation against adaptive numerical integration over the normal density (SciPy ``quad``); the
random-effect fit against simulated series with known (a, sigma).
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scipy import integrate, stats

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from match_winner_model.series_model import (GaussHermite, RandomEffect, best_of_law, fit_random_effect,
                                             pool_mean_probability, series_log_likelihood, series_probability)

GH15 = GaussHermite.of(15)


def sigmoid(x):
    return 1 / (1 + np.exp(-x))


# Hand-computed: Bo3 = p^2 + 2 p^2 q (2-0, and 2-1 with the loss on map 1 or 2);
# Bo5 = p^3 + 3 p^3 q + 6 p^3 q^2 (3-0; 3-1 with the loss on one of maps 1-3; 3-2 with two losses among maps 1-4).
@pytest.mark.parametrize("p, best_of, expected", [
    (0.6, 1, 0.6),
    (0.6, 3, 0.36 + 2 * 0.36 * 0.4),                                  # 0.648
    (0.6, 5, 0.216 + 3 * 0.216 * 0.4 + 6 * 0.216 * 0.16),             # 0.68256
    (0.3, 3, 0.09 + 2 * 0.09 * 0.7),                                  # 0.216
    (0.3, 5, 0.027 + 3 * 0.027 * 0.7 + 6 * 0.027 * 0.49),             # 0.16308
    (0.5, 3, 0.5),
    (0.5, 5, 0.5),
])
def test_best_of_law_matches_hand_computed_values(p, best_of, expected):
    assert best_of_law(np.array([p]), np.array([best_of]))[0] == pytest.approx(expected, abs=1e-15)


@pytest.mark.parametrize("best_of", [3, 5])
def test_best_of_law_equals_the_probability_of_a_majority_of_n_independent_maps(best_of):
    """Playing out all N maps does not change the winner, so the law is P(Binomial(N, p) > N / 2)."""
    p = np.linspace(0.01, 0.99, 25)
    majority = stats.binom.sf(best_of // 2, best_of, p)
    assert np.max(np.abs(best_of_law(p, np.full(25, best_of)) - majority)) < 1e-14


def test_an_unknown_format_is_an_error():
    with pytest.raises(ValueError, match="best_of"):
        best_of_law(np.array([0.6, 0.6]), np.array([3, 2]))


@pytest.mark.parametrize("best_of", [1, 3, 5])
@pytest.mark.parametrize("eta", [-1.5, 0.0, 0.8, 2.5])
def test_gauss_hermite_series_probability_equals_numerical_integration(best_of, eta):
    effect = RandomEffect(a=1.1, sigma=0.7)
    expected, _ = integrate.quad(
        lambda e: best_of_law(np.array([sigmoid(effect.a * eta + e)]), np.array([best_of]))[0]
        * stats.norm.pdf(e, scale=effect.sigma), -12, 12, epsabs=1e-13)
    got = series_probability(np.array([eta]), np.array([best_of]), effect, GH15)[0]
    assert got == pytest.approx(expected, abs=1e-7)


def test_without_random_effect_the_series_law_applies_to_sigmoid_of_a_eta():
    eta = np.array([-0.4, 0.2, 1.3])
    bo = np.array([1, 3, 5])
    got = series_probability(eta, bo, RandomEffect(a=1.3, sigma=0.0), GH15)
    assert np.max(np.abs(got - best_of_law(sigmoid(1.3 * eta), bo))) < 1e-14


def test_the_random_effect_pulls_longer_series_towards_one_half():
    """A shared draw makes maps of one series positively correlated: the favourite's Bo3 edge shrinks."""
    eta, bo = np.array([1.0]), np.array([3])
    independent = series_probability(eta, bo, RandomEffect(1.0, 0.0), GH15)[0]
    correlated = series_probability(eta, bo, RandomEffect(1.0, 0.8), GH15)[0]
    assert 0.5 < correlated < independent


def test_swapping_the_teams_gives_one_minus_the_series_probability():
    eta = np.linspace(-3, 3, 13)
    bo = np.resize([1, 3, 5], 13)
    effect = RandomEffect(1.12, 0.69)
    p = series_probability(eta, bo, effect, GH15)
    assert np.max(np.abs(p + series_probability(-eta, bo, effect, GH15) - 1)) < 1e-12


def test_a_missing_eta_gives_no_series_probability():
    p = series_probability(np.array([0.3, np.nan]), np.array([3, 3]), RandomEffect(1.0, 0.5), GH15)
    assert not np.isnan(p[0]) and np.isnan(p[1])


def test_series_log_likelihood_equals_numerical_integration():
    """log of E_eps[prod over the played maps of p or 1 - p] for a 2-1 Bo3 (won, lost, won)."""
    effect = RandomEffect(0.9, 0.6)
    eta, y = np.array([0.4, 0.4, 0.4]), np.array([1, 0, 1])

    def seq(e):
        p = sigmoid(effect.a * eta + e)
        return np.prod(np.where(y == 1, p, 1 - p)) * stats.norm.pdf(e, scale=effect.sigma)

    expected = np.log(integrate.quad(seq, -12, 12, epsabs=1e-14)[0])
    assert series_log_likelihood(eta, y, effect, GH15) == pytest.approx(expected, abs=1e-7)


def simulate_bo3(n_series, a, sigma, seed):
    """Bo3 series played to two map wins; eta per series, shared eps, maps independent given eps."""
    rng = np.random.default_rng(seed)
    eta_rows, y_rows, ser_rows = [], [], []
    for s in range(n_series):
        eta = rng.normal(0, 1)
        p = sigmoid(a * eta + rng.normal(0, sigma))
        w1 = w2 = 0
        while w1 < 2 and w2 < 2:
            won = rng.random() < p
            w1, w2 = w1 + won, w2 + (not won)
            eta_rows.append(eta)
            y_rows.append(float(won))
            ser_rows.append(s)
    return np.array(eta_rows), np.array(y_rows), np.array(ser_rows)


def test_random_effect_fit_recovers_the_simulated_parameters():
    eta, y, ser = simulate_bo3(6000, a=1.2, sigma=0.8, seed=3)
    effect = fit_random_effect(eta, y, ser, GH15)
    assert effect.a == pytest.approx(1.2, abs=0.08)
    assert effect.sigma == pytest.approx(0.8, abs=0.12)


def test_random_effect_fit_is_a_maximum_of_the_series_likelihood():
    eta, y, ser = simulate_bo3(800, a=1.0, sigma=0.5, seed=4)
    effect = fit_random_effect(eta, y, ser, GH15)

    def total(e):
        return sum(series_log_likelihood(eta[ser == s], y[ser == s], e, GH15) for s in np.unique(ser))

    best = total(effect)
    for da, ds in [(0.05, 0), (-0.05, 0), (0, 0.1), (0, -0.1)]:
        assert total(RandomEffect(effect.a + da, max(effect.sigma + ds, 1e-6))) < best


def test_random_effect_fit_rejects_missing_values():
    with pytest.raises(ValueError, match="eta"):
        fit_random_effect(np.array([0.1, np.nan]), np.array([1.0, 0.0]), np.array([1, 1]), GH15)


def test_pool_mean_is_uniform_and_a_missing_map_probability_voids_the_match():
    p = np.array([0.6, 0.4, 0.8, 0.7, np.nan])
    match = np.array([10, 10, 10, 20, 20])
    mean = pool_mean_probability(p, match)
    assert mean[10] == pytest.approx(0.6, abs=1e-15)
    assert np.isnan(mean[20])
    assert isinstance(mean, pd.Series)


def test_gauss_hermite_weights_sum_to_one_and_reproduce_the_normal_variance():
    q = GaussHermite.of(15)
    assert q.w.sum() == pytest.approx(1.0, abs=1e-14)
    assert (q.w * q.eps(0.7) ** 2).sum() == pytest.approx(0.49, abs=1e-12)
