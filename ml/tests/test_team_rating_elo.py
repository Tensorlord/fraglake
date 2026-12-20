"""Elo reference rating as of a day (research ratings.elo_pass in day-block mode).

Expected values are written out from the update rules of the spec's Elo reference (module docstring), not taken
from the code's output.
"""
import math
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from team_rating import ELO_GAMES_COLUMNS, ELO_OFFSETS_COLUMNS, ELO_RATINGS_COLUMNS, elo_history

PARAMS = dict(k=0.12, k_map=0.05, map_shrink=0.0, init_slope=0.7, init_unranked=-0.8, rank_ref=100.0, mov=1.0,
              new_team_k_boost=1.0, k_new_n=10)
NAN = float("nan")


def row(day, time, match, number, a, b, map_name, won_a, rounds=(NAN, NAN), ranks=(NAN, NAN)):
    return dict(day=pd.Timestamp(day), start_time=pd.Timestamp(f"{day} {time}"), match_key=match, map_number=number,
                team_a=a, team_b=b, rank_a=ranks[0], rank_b=ranks[1], map=map_name, won_a=won_a,
                rounds_a=rounds[0], rounds_b=rounds[1])


def games(rows) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=list(ELO_GAMES_COLUMNS))


def two_maps() -> pd.DataFrame:
    """A (rank 10) beats B (unranked) 13:5 on anubis, then B wins mirage (no rounds) in the same match."""
    return games([row("2026-03-01", "18:00", 1, 1, "A", "B", "anubis", 1, (13, 5), (10, NAN)),
                  row("2026-03-01", "18:00", 1, 2, "A", "B", "mirage", 0, ranks=(10, NAN))])


def sigmoid(x):
    return 1 / (1 + math.exp(-x))


def run(frame, days, **change):
    return elo_history(frame, days, **{**PARAMS, **change})


def state(out, day):
    ratings = out.ratings[out.ratings.day == pd.Timestamp(day)].set_index("team")
    offsets = out.offsets[out.offsets.day == pd.Timestamp(day)].set_index(["team", "map"]).offset
    return ratings, offsets


def test_two_maps_follow_the_update_rules() -> None:
    out = run(two_maps(), ["2026-03-02"])
    ratings, offsets = state(out, "2026-03-02")
    # Map 1: initial ratings from rank, K doubled for new teams, margin factor 1 + (8/13 - 0.4).
    r_a, r_b = 0.7 * (math.log(100) - math.log(10)), -0.8
    e1 = 1 - sigmoid(r_a - r_b)
    k1 = 0.12 * 2 * (1 + (8 / 13 - 0.4))
    r_a, r_b = r_a + k1 * e1, r_b - k1 * e1
    # Map 2 (mirage, offsets still 0): one map played each, boost 1 + (1 - 1/10), no margin factor.
    e2 = 0 - sigmoid(r_a - r_b)
    k2 = 0.12 * (1 + 0.9)
    r_a, r_b = r_a + k2 * e2, r_b - k2 * e2
    assert ratings.rating["A"] == pytest.approx(r_a, abs=1e-15)
    assert ratings.rating["B"] == pytest.approx(r_b, abs=1e-15)
    assert list(ratings.n_maps) == [2, 2]
    expected = {("A", "anubis"): 0.05 * e1, ("B", "anubis"): -0.05 * e1,
                ("A", "mirage"): 0.05 * e2, ("B", "mirage"): -0.05 * e2}
    assert offsets.to_dict() == pytest.approx(expected, abs=1e-15)
    assert list(out.ratings.columns) == list(ELO_RATINGS_COLUMNS)
    assert list(out.offsets.columns) == list(ELO_OFFSETS_COLUMNS)


def test_the_offsets_of_a_pair_enter_its_next_map() -> None:
    frame = pd.concat([two_maps(), games([row("2026-03-03", "12:00", 2, 1, "B", "A", "anubis", 1)])],
                      ignore_index=True)
    before, offsets = state(run(frame, ["2026-03-02"]), "2026-03-02")
    after, after_offsets = state(run(frame, ["2026-03-04"]), "2026-03-04")
    # Row oriented B-A; the pass sees A-B with A losing.
    e = 0 - sigmoid(before.rating["A"] + offsets[("A", "anubis")] - before.rating["B"] - offsets[("B", "anubis")])
    k = 0.12 * (1 + 0.8)
    assert after.rating["A"] == pytest.approx(before.rating["A"] + k * e, abs=1e-15)
    assert after_offsets[("B", "anubis")] == pytest.approx(offsets[("B", "anubis")] - 0.05 * e, abs=1e-15)


def test_maps_of_the_day_itself_are_not_in_that_days_state() -> None:
    frame = pd.concat([two_maps(), games([row("2026-03-02", "00:01", 2, 1, "A", "C", "nuke", 1)])],
                      ignore_index=True)
    out = run(frame, ["2026-03-01", "2026-03-02", "2026-03-03"])
    assert pd.Timestamp("2026-03-01") not in set(out.ratings.day)  # nothing before the first day
    on_second, _ = state(out, "2026-03-02")
    assert set(on_second.index) == {"A", "B"}
    pd.testing.assert_frame_equal(state(run(two_maps(), ["2026-03-02"]), "2026-03-02")[0], on_second)
    assert "C" in set(state(out, "2026-03-03")[0].index)


def test_a_future_team_or_map_leaves_earlier_states_unchanged() -> None:
    base = pd.concat([two_maps(), games([row("2026-03-02", "15:00", 2, 1, "B", "C", "nuke", 1, (13, 11)),
                                         row("2026-03-04", "15:00", 3, 1, "A", "C", "nuke", 0)])],
                     ignore_index=True)
    later = games([row("2026-03-05", "10:00", 4, 1, "NEW", "A", "anubis", 1, ranks=(3, 10)),
                   row("2026-03-06", "10:00", 5, 1, "B", "C", "ancient", 0, (2, 13))])
    days = ["2026-03-02", "2026-03-03", "2026-03-05"]
    before = run(base, days)
    after = run(pd.concat([base, later], ignore_index=True), days)
    pd.testing.assert_frame_equal(before.ratings, after.ratings, check_exact=True)
    pd.testing.assert_frame_equal(before.offsets, after.offsets, check_exact=True)


def test_row_order_and_orientation_do_not_change_the_states() -> None:
    frame = pd.concat([two_maps(), games([row("2026-03-02", "15:00", 2, 1, "B", "C", "nuke", 1, (13, 11)),
                                          row("2026-03-02", "15:00", 2, 2, "B", "C", "anubis", 0, (7, 13)),
                                          row("2026-03-03", "09:00", 3, 1, "A", "C", "nuke", 0, ranks=(10, 50))])],
                      ignore_index=True)
    days = ["2026-03-02", "2026-03-03", "2026-03-04"]
    reference = run(frame, days)
    flipped = frame.copy()
    mask = np.arange(len(frame)) % 2 == 0
    for left, right in (("team_a", "team_b"), ("rank_a", "rank_b"), ("rounds_a", "rounds_b")):
        flipped.loc[mask, [left, right]] = frame.loc[mask, [right, left]].to_numpy()
    flipped.loc[mask, "won_a"] = 1 - frame.loc[mask, "won_a"]
    for variant in (frame.sample(frac=1.0, random_state=3).reset_index(drop=True), flipped):
        out = run(variant, days)
        pd.testing.assert_frame_equal(out.ratings, reference.ratings, check_exact=True)
        pd.testing.assert_frame_equal(out.offsets, reference.offsets, check_exact=True)


def test_maps_of_one_day_are_applied_in_start_time_order() -> None:
    # C first meets A at 10:00, then B at 20:00. Listing the rows the other way round changes nothing; giving the
    # B match the earlier start does.
    first = games([row("2026-03-01", "20:00", 9, 1, "C", "B", "nuke", 1),
                   row("2026-03-01", "10:00", 8, 1, "C", "A", "nuke", 1)])
    second = first.assign(start_time=[pd.Timestamp("2026-03-01 09:00"), pd.Timestamp("2026-03-01 10:00")])
    a, _ = state(run(first, ["2026-03-02"]), "2026-03-02")
    b, _ = state(run(first.iloc[::-1], ["2026-03-02"]), "2026-03-02")
    c, _ = state(run(second, ["2026-03-02"]), "2026-03-02")
    pd.testing.assert_frame_equal(a, b, check_exact=True)
    assert a.rating["A"] != c.rating["A"]


def test_a_row_without_a_result_only_introduces_the_teams() -> None:
    frame = games([row("2026-03-01", "18:00", 1, 1, "A", "B", "anubis", NAN, ranks=(20, NAN)),
                   row("2026-03-05", "18:00", 2, 1, "A", "B", "anubis", 1, ranks=(5, 7))])
    ratings, offsets = state(run(frame, ["2026-03-02"]), "2026-03-02")
    assert ratings.rating["A"] == pytest.approx(0.7 * math.log(100 / 20), abs=1e-15)
    assert ratings.rating["B"] == -0.8
    assert list(ratings.n_maps) == [0, 0] and offsets.empty
    # The first appearance fixes the initial rating; a later rank does not re-initialise it.
    later, _ = state(run(frame, ["2026-03-06"]), "2026-03-06")
    e = 1 - sigmoid(0.7 * math.log(100 / 20) + 0.8)
    assert later.rating["A"] == pytest.approx(0.7 * math.log(100 / 20) + 0.24 * e, abs=1e-15)


def test_without_a_map_rate_there_are_no_offsets() -> None:
    out = run(two_maps(), ["2026-03-02"], k_map=0.0, map_shrink=0.5)
    assert out.offsets.empty


def test_map_shrink_scales_the_offsets_after_each_update() -> None:
    ratings, offsets = state(run(two_maps().iloc[:1], ["2026-03-02"], map_shrink=0.25), "2026-03-02")
    e1 = 1 - sigmoid(0.7 * math.log(10) + 0.8)
    assert offsets[("A", "anubis")] == pytest.approx(0.05 * e1 * 0.75, abs=1e-15)


@pytest.mark.parametrize("change", [
    lambda f: f.drop(columns="map_number"),
    lambda f: f.assign(team_b=f.team_a),
    lambda f: f.assign(map_number=1),
    lambda f: f.assign(won_a=0.5),
    lambda f: f.assign(rounds_b=NAN),
    lambda f: f.assign(rank_a=0.0),
    lambda f: f.assign(start_time=pd.NaT),
])
def test_invalid_games_are_rejected(change) -> None:
    with pytest.raises(ValueError):
        run(change(two_maps()), ["2026-03-02"])


@pytest.mark.parametrize("change", [dict(k=0.0), dict(k_map=-0.1), dict(map_shrink=1.0), dict(rank_ref=0.0),
                                    dict(k_new_n=0)])
def test_invalid_parameters_are_rejected(change) -> None:
    with pytest.raises(ValueError):
        run(two_maps(), ["2026-03-02"], **change)
