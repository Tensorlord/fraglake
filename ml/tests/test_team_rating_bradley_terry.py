import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from team_rating import GAMES_COLUMNS, RATINGS_COLUMNS, fit_history

HALF_LIFE = 90.0
RIDGE = 3.0
D10 = pd.Timestamp("2026-03-10")


def games(rows) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=list(GAMES_COLUMNS)).assign(day=lambda f: pd.to_datetime(f.day))


def history_games() -> pd.DataFrame:
    """Four teams, every pair played on days 1-8 of March; 16:10-style round scores."""
    rng = np.random.default_rng(3)
    strength = {"A": 0.6, "B": 0.2, "C": -0.2, "D": -0.6}
    names = list(strength)
    rows = []
    for day in range(1, 9):
        for i, x in enumerate(names):
            for y in names[i + 1:]:
                p = 1 / (1 + np.exp(-(strength[x] - strength[y])))
                won_x = int(rng.binomial(24, p))
                rows.append((f"2026-03-{day:02d}", x, y, won_x, 24 - won_x))
    return games(rows)


def fit(frame, days=(D10,), **kw):
    return fit_history(frame, days, half_life=HALF_LIFE, ridge=RIDGE, **kw)


def by_team(frame: pd.DataFrame, day=D10) -> pd.Series:
    one = frame[frame.day == day]
    return one.set_index("team").rating


def test_matches_of_a_team_first_seen_after_the_day_leave_earlier_ratings_unchanged() -> None:
    base = history_games()
    later = games([("2026-03-12", "N", "A", 13, 8), ("2026-03-13", "N", "B", 9, 13),
                   ("2026-03-14", "N", "A", 5, 13), ("2026-03-15", "C", "D", 13, 11)])
    with_new_team = pd.concat([base, later], ignore_index=True)
    days = [pd.Timestamp(f"2026-03-{d:02d}") for d in (2, 5, 9, 10, 11, 12)]
    before = fit(base, days)
    after = fit(with_new_team, days)
    # Days <= 12 see no game of N (its first game is on the 12th; the fit of day 12 excludes it as well).
    pd.testing.assert_frame_equal(before, after, check_exact=True)
    assert "N" not in set(after.team)
    # From the next day on the new team is in the fit.
    assert "N" in set(fit(with_new_team, [pd.Timestamp("2026-03-13")]).team)


def test_prior_features_see_only_teams_observed_before_the_day() -> None:
    seen = []

    def features(day, teams):
        seen.append((day, tuple(teams)))
        return np.log(np.arange(1, len(teams) + 1, dtype=float))[:, None]

    base = history_games()
    later = games([("2026-03-12", "N", "A", 13, 8)])
    fit(pd.concat([base, later], ignore_index=True), [D10], prior_features=features)
    assert seen == [(D10, ("A", "B", "C", "D"))]


def test_ratings_of_a_day_sum_to_zero() -> None:
    out = fit(history_games(), [D10, pd.Timestamp("2026-03-03")])
    assert list(out.columns) == list(RATINGS_COLUMNS)
    for day, one in out.groupby("day"):
        assert abs(one.rating.sum()) < 1e-9, day
    ranked = fit(history_games(), [D10], prior_features=lambda day, teams: np.array([[1.0], [2.0], [3.0], [4.0]]))
    assert abs(ranked.rating.sum()) < 1e-9


def test_a_team_rates_higher_after_it_wins_and_lower_after_it_loses() -> None:
    base = history_games()
    win = pd.concat([base, games([("2026-03-09", "C", "A", 13, 3)])], ignore_index=True)
    loss = pd.concat([base, games([("2026-03-09", "C", "A", 3, 13)])], ignore_index=True)
    rated = by_team(fit(base))
    assert by_team(fit(win))["C"] > rated["C"]
    assert by_team(fit(loss))["C"] < rated["C"]
    assert by_team(fit(win))["A"] < rated["A"]


def test_better_results_rank_higher() -> None:
    rated = by_team(fit(history_games()))
    assert list(rated.sort_values(ascending=False).index) == ["A", "B", "C", "D"]


def test_row_order_and_team_orientation_do_not_change_the_ratings() -> None:
    base = history_games()
    shuffled = base.sample(frac=1.0, random_state=11).reset_index(drop=True)
    flipped = base.copy()
    mask = np.arange(len(base)) % 2 == 0
    flipped.loc[mask, ["team_a", "team_b", "rounds_a", "rounds_b"]] = (
        base.loc[mask, ["team_b", "team_a", "rounds_b", "rounds_a"]].to_numpy())
    reference = fit(base)
    pd.testing.assert_frame_equal(fit(shuffled), reference, check_exact=True)
    pd.testing.assert_frame_equal(fit(flipped), reference, check_exact=True)


def test_a_day_does_not_depend_on_the_other_requested_days() -> None:
    days = [pd.Timestamp("2026-03-04"), pd.Timestamp("2026-03-07"), D10]
    together = fit(history_games(), days)
    alone = fit(history_games(), [D10])
    pd.testing.assert_frame_equal(together[together.day == D10].reset_index(drop=True), alone, check_exact=True)


def test_games_of_the_day_itself_are_not_used() -> None:
    base = history_games()
    same_day = pd.concat([base, games([("2026-03-10", "D", "A", 13, 0)])], ignore_index=True)
    pd.testing.assert_frame_equal(fit(same_day), fit(base), check_exact=True)
    assert by_team(fit(same_day, [pd.Timestamp("2026-03-11")]), pd.Timestamp("2026-03-11"))["D"] > by_team(fit(base))["D"]


def test_older_games_weigh_less() -> None:
    old = games([("2026-01-01", "A", "B", 13, 0), ("2026-03-09", "A", "B", 0, 13)])
    recent_win = games([("2026-01-01", "A", "B", 0, 13), ("2026-03-09", "A", "B", 13, 0)])
    assert by_team(fit(old))["A"] < 0 < by_team(fit(recent_win))["A"]


def test_recovers_planted_strengths_with_ranks_as_prior_covariate() -> None:
    rng = np.random.default_rng(8)
    truth = np.linspace(1.0, -1.0, 8)
    rows = []
    for day in range(1, 60):
        i, j = rng.choice(8, 2, replace=False)
        won = int(rng.binomial(40, 1 / (1 + np.exp(-(truth[i] - truth[j])))))
        rows.append((pd.Timestamp("2026-01-01") + pd.Timedelta(days=day), f"T{i}", f"T{j}", won, 40 - won))
    frame = games(rows)
    out = fit_history(frame, [pd.Timestamp("2026-03-15")], half_life=1e6, ridge=0.5,
                      prior_features=lambda day, teams: np.log([[int(t[1:]) + 1] for t in teams]))
    rated = out.set_index("team").rating
    expected = pd.Series(truth - truth[[int(t[1:]) for t in rated.index]].mean(), index=[f"T{i}" for i in range(8)])
    assert np.corrcoef(rated, expected[rated.index])[0, 1] > 0.95


def test_a_day_without_earlier_games_has_no_rows() -> None:
    out = fit(history_games(), [pd.Timestamp("2026-03-01")])
    assert out.empty and list(out.columns) == list(RATINGS_COLUMNS)


@pytest.mark.parametrize("change", [
    lambda f: f.drop(columns="rounds_b"),
    lambda f: f.assign(team_b=f.team_a),
    lambda f: f.assign(rounds_a=-1),
    lambda f: f.assign(rounds_a=np.nan),
])
def test_invalid_games_are_rejected(change) -> None:
    with pytest.raises(ValueError):
        fit(change(history_games()))


@pytest.mark.parametrize("kw", [{"half_life": 0.0, "ridge": 1.0}, {"half_life": 1.0, "ridge": 0.0}])
def test_non_positive_hyper_parameters_are_rejected(kw) -> None:
    with pytest.raises(ValueError):
        fit_history(history_games(), [D10], **kw)


# --- Convergence on realistic data: the solver must reach the optimum, not merely stop at float noise.

def simulated_games(teams: int, days: int, per_day: int, seed: int, late_teams: int = 0, late_from: int = 0):
    """Binomial 24-round games from planted strengths; the last ``late_teams`` teams play from day ``late_from``."""
    rng = np.random.default_rng(seed)
    strength = rng.normal(0.0, 0.5, teams)
    rows = []
    start = pd.Timestamp("2026-01-01")
    for day in range(days):
        pool = teams if day >= late_from else teams - late_teams
        for _ in range(per_day):
            i, j = rng.choice(pool, 2, replace=False)
            won = int(rng.binomial(24, 1 / (1 + np.exp(-(strength[i] - strength[j])))))
            rows.append((start + pd.Timedelta(days=day), f"T{i:03d}", f"T{j:03d}", won, 24 - won))
    return games(rows)


def stationarity_gap(frame, out, day, half_life, ridge) -> float:
    """Largest |d objective / d rating| of the model at the returned ratings, computed from the games alone."""
    past = frame[frame.day < day]
    s = out[out.day == day].set_index("team")
    weight = 0.5 ** ((day - past.day).dt.days.to_numpy(float) / half_life)
    total = (past.rounds_a + past.rounds_b).to_numpy(float)
    d = s.rating[past.team_a].to_numpy() - s.rating[past.team_b].to_numpy()
    g_d = weight * (total / (1 + np.exp(-d)) - past.rounds_a.to_numpy())
    grad = (pd.Series(g_d, index=past.team_a.to_numpy()).groupby(level=0).sum().reindex(s.index, fill_value=0.0)
            - pd.Series(g_d, index=past.team_b.to_numpy()).groupby(level=0).sum().reindex(s.index, fill_value=0.0))
    return float(np.abs(grad + ridge * (s.rating - s.prior_mean)).max())


def test_every_day_of_a_twelve_team_season_converges_with_the_invariances() -> None:
    half_life, ridge = 30.0, 1.0
    frame = simulated_games(12, 60, 6, seed=1, late_teams=2, late_from=40)
    days = [pd.Timestamp("2026-01-01") + pd.Timedelta(days=d) for d in range(1, 61)]
    out = fit_history(frame, days, half_life=half_life, ridge=ridge)
    assert out.day.nunique() == 60
    for day, one in out.groupby("day"):
        assert abs(one.rating.sum()) < 1e-9
        assert stationarity_gap(frame, out, day, half_life, ridge) < 1e-8
    early = frame[frame.day < days[40]]
    early_only = fit_history(early, days[:40], half_life=half_life, ridge=ridge)
    pd.testing.assert_frame_equal(out[out.day < days[40]].reset_index(drop=True), early_only, check_exact=True)


def test_a_season_of_four_hundred_teams_converges_with_the_invariances() -> None:
    half_life, ridge = 90.0, 3.0
    frame = simulated_games(400, 365, 40, seed=2, late_teams=20, late_from=250)
    start = pd.Timestamp("2026-01-01")
    days = [start + pd.Timedelta(days=d) for d in range(30, 366, 28)]
    out = fit_history(frame, days, half_life=half_life, ridge=ridge)
    assert out.day.nunique() == len(days)
    for day, one in out.groupby("day"):
        assert abs(one.rating.sum()) < 1e-9
    probe = days[-2]
    assert stationarity_gap(frame, out, probe, half_life, ridge) < 1e-8
    cut = start + pd.Timedelta(days=250)
    assert max(days[:-1], key=lambda d: d) > cut
    before_late = [d for d in days if d <= cut]
    reference = fit_history(frame[frame.day < cut], before_late, half_life=half_life, ridge=ridge)
    pd.testing.assert_frame_equal(out[out.day <= cut].reset_index(drop=True), reference, check_exact=True)


def test_a_fit_that_cannot_converge_is_reported_not_returned(monkeypatch) -> None:
    from team_rating import bradley_terry
    monkeypatch.setattr(bradley_terry, "MAX_ITERATIONS", 1)
    with pytest.raises(RuntimeError, match="did not converge"):
        fit(history_games())


def test_a_prior_covariate_that_cannot_be_told_apart_from_the_groups_still_gives_a_defined_fit() -> None:
    # Two groups that never play each other; the covariate is 1 on one group: a second flat direction.
    frame = games([("2026-03-01", "A", "B", 14, 10), ("2026-03-02", "A", "B", 9, 15), ("2026-03-01", "C", "D", 13, 11),
                   ("2026-03-02", "D", "C", 12, 12), ("2026-03-03", "C", "D", 15, 9)])
    group = lambda day, teams: np.array([[0.0 if t in "AB" else 1.0] for t in teams])  # noqa: E731
    out = fit(frame, prior_features=group)
    assert abs(out.rating.sum()) < 1e-9
    assert stationarity_gap(frame, out, D10, HALF_LIFE, RIDGE) < 1e-8
    pd.testing.assert_frame_equal(fit(frame.sample(frac=1.0, random_state=2), prior_features=group), out, check_exact=True)
