"""Rating inputs from map results: BT games (demo rounds, pseudo-rounds, map labels), the rank prior covariates
and the Elo rows. Expected values follow the spec's "Team rating" recipe (pseudo-rounds 13 to 9 for a map known
only by its winner; prior covariates log(rank) and unranked with the snapshot strictly before the day)."""
from __future__ import annotations

from math import log
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

import prematch_features.team_ratings as team_ratings  # noqa: E402
from prematch_features.team_ratings import (OTHER_MAP, EloSettings, RatingSettings, bt_rating_history,  # noqa: E402
                                            elo_games, elo_rating_history, rating_games)

SETTINGS = RatingSettings(half_life=60.0, ridge=10.0, lam_map=100.0, win_pseudo_rounds=13.0, loss_pseudo_rounds=9.0,
                          offset_maps=("mirage", "dust"), rank_snapshot="strictly_before")
ELO = EloSettings(k=0.12, k_map=0.05, map_shrink=0.0, init_slope=0.7, init_unranked=-0.8, rank_ref=100.0, mov=1.0,
                  new_team_k_boost=1.0, k_new_n=10.0, offset_maps=("mirage", "dust"), rank_snapshot="strictly_before")


def results() -> pd.DataFrame:
    day = pd.Timestamp("2026-03-01")
    return pd.DataFrame({
        "match_key": [1, 1, 1, 2], "hltv_match_id": [101, 101, 101, 102], "map_order": [1, 2, 3, 1],
        "map_name": ["mirage", "dust", "cobble", "mirage"], "start_time": [day + pd.Timedelta(hours=10)] * 3
        + [day + pd.Timedelta(days=1, hours=9)], "day": [day] * 3 + [day + pd.Timedelta(days=1)],
        "team1_hltv_id": pd.array([1, 1, 1, 2], dtype="Int64"), "team2_hltv_id": pd.array([2, 2, 2, 3], dtype="Int64"),
        "best_of": pd.array([3, 3, 3, 1], dtype="Int64"), "map_won": [1.0, 0.0, np.nan, 0.0],
        "rounds1": [13.0, np.nan, np.nan, np.nan], "rounds2": [5.0, np.nan, np.nan, np.nan],
        "has_demo": [1, 0, 0, 0], "winner_source": ["demo", "sweep", "unknown", "sweep"]})


def rankings() -> pd.DataFrame:
    return pd.DataFrame({"snapshot_date": pd.to_datetime(["2026-03-01", "2026-03-02"]), "hltv_team_id": [1, 1],
                         "hltv_world_rank": [20, 5], "hltv_points": pd.array([10, 90], dtype="Int64")})


def test_rating_games_rounds_pseudo_rounds_and_labels():
    g = rating_games(results(), SETTINGS)
    # the cobble map has no known winner: no game
    assert g[["team_a", "team_b", "rounds_a", "rounds_b", "map"]].values.tolist() == [
        [1, 2, 13.0, 5.0, "mirage"], [1, 2, 9.0, 13.0, "dust"], [2, 3, 9.0, 13.0, "mirage"]]


def test_unlisted_maps_share_the_other_label():
    r = results()
    r.loc[2, "map_won"] = 1.0
    assert rating_games(r, SETTINGS)["map"].tolist()[2] == OTHER_MAP


def test_prior_covariates_use_the_snapshot_strictly_before_the_fit_day(monkeypatch):
    captured = {}

    def fake(games, days, **kwargs):
        captured.update(kwargs)
        return None

    monkeypatch.setattr(team_ratings, "fit_history_with_offsets", fake)
    bt_rating_history(results(), rankings(), [pd.Timestamp("2026-03-02")], SETTINGS)
    prior = captured["prior_features"](pd.Timestamp("2026-03-02"), np.array([1, 2]))
    # snapshot of 03-01 (03-02 is the fit day itself): team 1 rank 20, team 2 unranked
    assert prior.tolist() == [[log(20.0), 0.0], [0.0, 1.0]]
    assert (captured["half_life"], captured["ridge"], captured["lam_map"]) == (60.0, 10.0, 100.0)


def test_ratings_of_a_day_use_earlier_days_only():
    hist = bt_rating_history(results(), rankings(), ["2026-03-02", "2026-03-03"], SETTINGS)
    on_2 = hist.ratings[hist.ratings.day == pd.Timestamp("2026-03-02")]
    assert sorted(on_2.team) == [1, 2]  # team 3 first plays on 03-02
    assert sorted(hist.ratings[hist.ratings.day == pd.Timestamp("2026-03-03")].team) == [1, 2, 3]
    assert hist.ratings.groupby("day").rating.sum().abs().max() < 1e-12


def test_elo_rows_ranks_order_key_and_result_less_maps():
    matches = pd.DataFrame({"hltv_match_id": [103], "day": [pd.Timestamp("2026-03-02")],
                            "start_time": [pd.Timestamp("2026-03-02 20:00")],
                            "team1_hltv_id": pd.array([1], dtype="Int64"), "team2_hltv_id": pd.array([4], dtype="Int64"),
                            "maps": [()]})
    rows = elo_games(matches, results(), rankings(), ELO)
    assert rows.match_key.tolist() == [101, 101, 101, 102, 103]
    assert rows["map"].tolist() == ["mirage", "dust", OTHER_MAP, "mirage", OTHER_MAP]
    assert np.isnan(rows.won_a.iloc[2]) and np.isnan(rows.won_a.iloc[4])
    # ranks of the match day, snapshot strictly before: 03-01 has none before it; 03-02 uses 03-01's
    assert np.isnan(rows.rank_a.iloc[0]) and rows.rank_a.iloc[4] == 20.0 and np.isnan(rows.rank_b.iloc[4])
    hist = elo_rating_history(matches, results(), rankings(), ["2026-03-03"], ELO)
    assert sorted(hist.ratings.team) == [1, 2, 3, 4]


@pytest.mark.parametrize("rule, expected", [("strictly_before", np.nan), ("same_day", 20.0)])
def test_elo_rank_follows_the_snapshot_rule(rule, expected):
    settings = EloSettings(**{**ELO.__dict__, "rank_snapshot": rule})
    no_matches = pd.DataFrame({"maps": [], "team1_hltv_id": [], "team2_hltv_id": []})
    rows = elo_games(no_matches, results(), rankings(), settings)
    # team 1's maps are on 03-01, the day of the first snapshot (rank 20)
    np.testing.assert_array_equal(rows[rows.team_a == 1].rank_a.to_numpy(), np.full(3, expected))
