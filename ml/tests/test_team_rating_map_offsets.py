"""Team x map offsets of the as-of Bradley-Terry rating (spec "Team rating").

The oracle for the fitted values is the model's objective written out here from the spec, in the research
parametrisation (ratings, prior coefficients beta and offsets all free), minimised by a generic optimiser.
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scipy.optimize import minimize

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from team_rating import (GAMES_COLUMNS, MAP_COLUMN, OFFSETS_COLUMNS, RATINGS_COLUMNS, fit_history,
                         fit_history_with_offsets)

HALF_LIFE = 60.0
RIDGE = 10.0
LAM_MAP = 2.0
D10 = pd.Timestamp("2026-03-10")
COLUMNS = [*GAMES_COLUMNS, MAP_COLUMN]


def games(rows) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=COLUMNS).assign(day=lambda f: pd.to_datetime(f.day))


def season(teams: int = 5, days: int = 9, seed: int = 4) -> pd.DataFrame:
    """Every pair plays once a day on a rotating map; planted strengths plus a planted map preference."""
    rng = np.random.default_rng(seed)
    names = [f"T{i}" for i in range(teams)]
    strength = rng.normal(0.0, 0.5, teams)
    maps = ["anubis", "inferno", "mirage"]
    preference = rng.normal(0.0, 0.4, (teams, len(maps)))
    rows = []
    for day in range(1, days):
        for i in range(teams):
            for j in range(i + 1, teams):
                m = (i + j + day) % len(maps)
                p = 1 / (1 + np.exp(-(strength[i] + preference[i, m] - strength[j] - preference[j, m])))
                won = int(rng.binomial(22, p))
                rows.append((f"2026-03-{day:02d}", names[i], names[j], won, 22 - won, maps[m]))
    return games(rows)


def fit(frame, days=(D10,), lam_map=LAM_MAP, **kw):
    return fit_history_with_offsets(frame, days, half_life=HALF_LIFE, ridge=RIDGE, lam_map=lam_map, **kw)


def rank_like(day, teams):
    """A prior covariate built from the team names only (a stand-in for log world rank)."""
    return np.log([[int(t[1:]) + 1.0] for t in teams])


def full_objective_minimum(frame, day, *, lam_map, features=None, start_level=0.0):
    """Minimise nll + ridge/2 |s - Z beta|^2 + lam_map/2 |u|^2 over (s, beta, u) with no constraint at all."""
    past = frame[frame.day < day]
    teams = np.unique(np.concatenate([past.team_a, past.team_b]))
    maps = np.unique(past[MAP_COLUMN])
    count, width = len(teams), len(teams) * len(maps)
    a, b = np.searchsorted(teams, past.team_a), np.searchsorted(teams, past.team_b)
    m = np.searchsorted(maps, past[MAP_COLUMN])
    k, n = past.rounds_a.to_numpy(float), (past.rounds_a + past.rounds_b).to_numpy(float)
    w = 0.5 ** ((day - past.day).dt.days.to_numpy(float) / HALF_LIFE)
    z = np.ones((count, 1)) if features is None else np.column_stack([np.ones(count), features(day, teams)])
    nb = z.shape[1]

    def objective(x):
        s, beta, u = x[:count], x[count:count + nb], x[count + nb:].reshape(count, len(maps))
        d = s[a] - s[b] + u[a, m] - u[b, m]
        p = 1 / (1 + np.exp(-d))
        res = s - z @ beta
        value = (w * (n * np.logaddexp(0, d) - k * d)).sum() + RIDGE / 2 * res @ res + lam_map / 2 * (u ** 2).sum()
        g_d = w * (n * p - k)
        grad = np.zeros_like(x)
        grad[:count] = np.bincount(a, g_d, count) - np.bincount(b, g_d, count) + RIDGE * res
        grad[count:count + nb] = -RIDGE * z.T @ res
        flat = len(maps)
        grad[count + nb:] = (np.bincount(a * flat + m, g_d, width) - np.bincount(b * flat + m, g_d, width)
                             + lam_map * u.ravel())
        return value, grad

    x0 = np.zeros(count + nb + width)
    x0[:count] = start_level
    x0[count] = start_level  # intercept moves with the level: the objective's flat direction
    x = minimize(objective, x0, jac=True, method="L-BFGS-B",
                 options=dict(maxiter=20000, ftol=1e-15, gtol=1e-11, maxcor=50)).x
    s = x[:count]
    u = pd.Series(x[count + nb:], index=pd.MultiIndex.from_product([teams, maps], names=["team", MAP_COLUMN]))
    return pd.Series(s, index=teams), u


def as_series(offsets: pd.DataFrame, day=D10) -> pd.Series:
    return offsets[offsets.day == day].set_index(["team", MAP_COLUMN]).offset


@pytest.mark.parametrize("features", [None, rank_like])
def test_ratings_and_offsets_equal_the_minimum_of_the_full_objective(features) -> None:
    frame = season()
    out = fit(frame, prior_features=features)
    expected_s, expected_u = full_objective_minimum(frame, D10, lam_map=LAM_MAP, features=features)
    rated = out.ratings.set_index("team").rating
    np.testing.assert_allclose(rated, expected_s - expected_s.mean(), atol=1e-6)
    got = as_series(out.offsets).reindex(expected_u.index, fill_value=0.0)
    np.testing.assert_allclose(got, expected_u, atol=1e-6)


def test_the_only_flat_direction_is_the_common_level_of_the_ratings() -> None:
    # Two minimisations of the unconstrained objective from different levels: offsets agree, ratings differ by
    # a constant. So offsets need no pin (the ridge identifies them) and sum-to-zero pins the ratings.
    frame = season()
    s0, u0 = full_objective_minimum(frame, D10, lam_map=LAM_MAP, start_level=0.0)
    s1, u1 = full_objective_minimum(frame, D10, lam_map=LAM_MAP, start_level=3.0)
    assert abs((s1 - s0).mean() - 3.0) < 1e-4
    np.testing.assert_allclose(s1 - s1.mean(), s0 - s0.mean(), atol=1e-6)
    np.testing.assert_allclose(u1, u0, atol=1e-6)


def test_offsets_are_not_recentred() -> None:
    # T0 wins every map on anubis and loses every map elsewhere against equal opposition: its anubis offset is
    # positive and its other offsets negative, and nothing forces a team's offsets to sum to zero. Per map they
    # do sum to zero, as a consequence of the ridge, not of a pin: each game adds +g and -g to two pairs of the
    # same map, so at the optimum lam_map * sum(u of that map) equals minus a sum of such pairs, which is zero.
    rows = []
    for day in range(1, 7):
        for opponent in ("T1", "T2"):
            rows.append((f"2026-03-{day:02d}", "T0", opponent, 16, 6, "anubis"))
            rows.append((f"2026-03-{day:02d}", "T0", opponent, 8, 13, "mirage"))
        rows.append((f"2026-03-{day:02d}", "T1", "T2", 13, 11, "anubis"))
        rows.append((f"2026-03-{day:02d}", "T2", "T1", 13, 11, "mirage"))
    out = fit(games(rows))
    u = as_series(out.offsets)
    assert u[("T0", "anubis")] > 0 > u[("T0", "mirage")]
    assert abs(u.xs("T0").sum()) > 1e-3
    for one_map in ("anubis", "mirage"):
        assert abs(u.xs(one_map, level=MAP_COLUMN).sum()) < 1e-9
    assert abs(out.ratings.rating.sum()) < 1e-9


def test_ratings_of_a_day_sum_to_zero_with_offsets() -> None:
    out = fit(season(), [pd.Timestamp("2026-03-03"), D10], prior_features=rank_like)
    assert list(out.ratings.columns) == list(RATINGS_COLUMNS)
    assert list(out.offsets.columns) == list(OFFSETS_COLUMNS)
    for day, one in out.ratings.groupby("day"):
        assert abs(one.rating.sum()) < 1e-9, day


def test_a_future_team_map_or_pair_leaves_earlier_ratings_and_offsets_unchanged() -> None:
    base = season()
    later = games([
        ("2026-03-12", "NEW", "T0", 13, 8, "anubis"),     # a team first seen on the 12th
        ("2026-03-12", "T1", "T2", 13, 3, "ancient"),     # a map first seen on the 12th
        ("2026-03-13", "T3", "T4", 4, 13, "anubis"),      # existing pair, later game
        ("2026-03-14", "T0", "T3", 13, 2, "nuke"),        # existing teams on a new map
    ])
    extended = pd.concat([base, later], ignore_index=True)
    days = [pd.Timestamp(f"2026-03-{d:02d}") for d in (2, 5, 9, 10, 11, 12)]
    before, after = fit(base, days), fit(extended, days)
    pd.testing.assert_frame_equal(before.ratings, after.ratings, check_exact=True)
    pd.testing.assert_frame_equal(before.offsets, after.offsets, check_exact=True)
    assert "NEW" not in set(after.ratings.team) and {"ancient", "nuke"}.isdisjoint(after.offsets[MAP_COLUMN])
    next_day = fit(extended, [pd.Timestamp("2026-03-13")]).offsets
    assert {("NEW", "anubis"), ("T1", "ancient"), ("T2", "ancient")} <= set(zip(next_day.team, next_day[MAP_COLUMN]))


def test_offsets_exist_only_for_pairs_that_played_before_the_day() -> None:
    frame = season()
    out = fit(frame, [pd.Timestamp("2026-03-02")])
    first_day = frame[frame.day < pd.Timestamp("2026-03-02")]
    played = set(zip(first_day.team_a, first_day[MAP_COLUMN])) | set(zip(first_day.team_b, first_day[MAP_COLUMN]))
    assert set(zip(out.offsets.team, out.offsets[MAP_COLUMN])) == played


def test_row_order_team_orientation_and_other_days_do_not_change_the_fit() -> None:
    base = season()
    shuffled = base.sample(frac=1.0, random_state=5).reset_index(drop=True)
    flipped = base.copy()
    mask = np.arange(len(base)) % 2 == 1
    flipped.loc[mask, ["team_a", "team_b", "rounds_a", "rounds_b"]] = (
        base.loc[mask, ["team_b", "team_a", "rounds_b", "rounds_a"]].to_numpy())
    reference = fit(base)
    for variant in (fit(shuffled), fit(flipped)):
        pd.testing.assert_frame_equal(variant.ratings, reference.ratings, check_exact=True)
        pd.testing.assert_frame_equal(variant.offsets, reference.offsets, check_exact=True)
    together = fit(base, [pd.Timestamp("2026-03-04"), D10])
    pd.testing.assert_frame_equal(together.offsets[together.offsets.day == D10].reset_index(drop=True),
                                  reference.offsets, check_exact=True)


def test_games_of_the_day_itself_are_not_used() -> None:
    base = season()
    same_day = pd.concat([base, games([("2026-03-10", "T0", "T1", 13, 0, "anubis")])], ignore_index=True)
    pd.testing.assert_frame_equal(fit(same_day).offsets, fit(base).offsets, check_exact=True)


def test_a_very_strong_offset_ridge_gives_the_ratings_without_offsets() -> None:
    frame = season()
    with_offsets = fit(frame, lam_map=1e12)
    without = fit_history(frame.drop(columns=MAP_COLUMN), [D10], half_life=HALF_LIFE, ridge=RIDGE)
    np.testing.assert_allclose(with_offsets.ratings.rating, without.rating, atol=1e-8)
    assert with_offsets.offsets.offset.abs().max() < 1e-8


def test_a_realistic_season_converges_to_a_stationary_point() -> None:
    # 40 teams, 7 maps, late teams: the gradient of the full objective in ratings and offsets vanishes.
    rng = np.random.default_rng(9)
    teams, maps = 40, ["m0", "m1", "m2", "m3", "m4", "m5", "m6"]
    strength = rng.normal(0, 0.5, teams)
    preference = rng.normal(0, 0.3, (teams, len(maps)))
    rows = []
    for day in range(60):
        pool = teams if day >= 40 else teams - 5
        for _ in range(8):
            i, j = rng.choice(pool, 2, replace=False)
            m = int(rng.integers(len(maps)))
            p = 1 / (1 + np.exp(-(strength[i] + preference[i, m] - strength[j] - preference[j, m])))
            won = int(rng.binomial(24, p))
            rows.append((pd.Timestamp("2026-01-01") + pd.Timedelta(days=day), f"T{i:02d}", f"T{j:02d}", won,
                         24 - won, maps[m]))
    frame = games(rows)
    day = pd.Timestamp("2026-03-01")
    out = fit_history_with_offsets(frame, [day], half_life=30.0, ridge=3.0, lam_map=100.0)
    past = frame[frame.day < day]
    s = out.ratings.set_index("team")
    u = as_series(out.offsets, day)
    w = 0.5 ** ((day - past.day).dt.days.to_numpy(float) / 30.0)
    ua = u.reindex(pd.MultiIndex.from_arrays([past.team_a, past[MAP_COLUMN]])).to_numpy()
    ub = u.reindex(pd.MultiIndex.from_arrays([past.team_b, past[MAP_COLUMN]])).to_numpy()
    d = s.rating[past.team_a].to_numpy() - s.rating[past.team_b].to_numpy() + ua - ub
    g_d = w * ((past.rounds_a + past.rounds_b).to_numpy() / (1 + np.exp(-d)) - past.rounds_a.to_numpy())

    def per_pair(side):
        index = pd.MultiIndex.from_arrays([past[side], past[MAP_COLUMN]])
        return pd.Series(g_d, index=index).groupby(level=[0, 1]).sum().reindex(u.index, fill_value=0.0)

    pair_grad = per_pair("team_a") - per_pair("team_b")
    assert float(np.abs(pair_grad + 100.0 * u).max()) < 1e-8
    team_grad = pair_grad.groupby(level=0).sum()
    assert float(np.abs(team_grad + 3.0 * (s.rating - s.prior_mean)).max()) < 1e-8


@pytest.mark.parametrize("change", [
    lambda f: f.drop(columns=MAP_COLUMN),
    lambda f: f.assign(map=None),
])
def test_games_without_a_map_are_rejected(change) -> None:
    with pytest.raises(ValueError):
        fit(change(season()))


@pytest.mark.parametrize("lam_map", [0.0, -1.0])
def test_a_non_positive_offset_ridge_is_rejected(lam_map) -> None:
    with pytest.raises(ValueError):
        fit(season(), lam_map=lam_map)


def test_a_day_without_earlier_games_has_no_rows() -> None:
    out = fit(season(), [pd.Timestamp("2026-03-01")])
    assert out.ratings.empty and out.offsets.empty
    assert list(out.offsets.columns) == list(OFFSETS_COLUMNS)
