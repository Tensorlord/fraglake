"""Deterministic as-of join: strictly-before-the-day rule, order independence, tie resolution.

Expected values are worked out by hand from the rule (a row sees only rows of earlier calendar days; among them the
last by (day, start time, key)), not computed with the code under test.
"""
from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from prematch_features import asof_join  # noqa: E402


def history(*rows: tuple[str, str, str, str, float]) -> pd.DataFrame:
    """Right side: (team, date, start time, match key, rating)."""
    return pd.DataFrame(rows, columns=["team", "date", "start_time", "match_key", "rating"]).astype(
        {"date": "datetime64[ns]", "start_time": "datetime64[ns]"})


def matches(*rows: tuple[str, str, str, str]) -> pd.DataFrame:
    """Left side: (team, date, start time, match key)."""
    return pd.DataFrame(rows, columns=["team", "date", "start_time", "match_key"]).astype(
        {"date": "datetime64[ns]", "start_time": "datetime64[ns]"})


def join(left: pd.DataFrame, right: pd.DataFrame, **kwargs) -> pd.DataFrame:
    return asof_join(left, right, by=["team"], feature_columns=["rating"], **kwargs)


def rating_by_key(result: pd.DataFrame) -> dict[str, float]:
    return dict(zip(result["match_key"], result["rating"]))


HISTORY = history(
    ("A", "2026-03-01", "2026-03-01 12:00", "h1", 1.0),
    ("A", "2026-03-02", "2026-03-02 10:00", "h2", 2.0),
    ("A", "2026-03-02", "2026-03-02 18:00", "h3", 3.0),
    ("B", "2026-03-02", "2026-03-02 11:00", "h4", 4.0),
)


def test_two_same_day_matches_both_see_last_row_of_previous_day_and_not_each_other() -> None:
    # Team A plays m1 (09:00) and m2 (20:00) on 03-02; h2 (10:00) and h3 (18:00) are also on 03-02.
    # Strictly before the day: both see h1 (03-01), none sees a 03-02 row, even m2 at 20:00 after h3 at 18:00.
    left = matches(("A", "2026-03-02", "2026-03-02 09:00", "m1"), ("A", "2026-03-02", "2026-03-02 20:00", "m2"))
    assert rating_by_key(join(left, HISTORY)) == {"m1": 1.0, "m2": 1.0}


def test_next_day_sees_the_last_row_of_the_previous_day() -> None:
    left = matches(("A", "2026-03-03", "2026-03-03 08:00", "m3"))
    assert rating_by_key(join(left, HISTORY)) == {"m3": 3.0}  # h3 (18:00) beats h2 (10:00)


def test_entities_do_not_mix_and_an_entity_without_earlier_rows_gets_missing_features() -> None:
    left = matches(("B", "2026-03-03", "2026-03-03 08:00", "mb"), ("B", "2026-03-02", "2026-03-02 08:00", "mb0"),
                   ("C", "2026-03-05", "2026-03-05 08:00", "mc"))
    got = rating_by_key(join(left, HISTORY))
    assert got["mb"] == 4.0
    assert pd.isna(got["mb0"])  # B's only row is on the same day
    assert pd.isna(got["mc"])  # C has no history at all


def test_a_previous_day_row_is_picked_even_when_it_comes_after_an_earlier_day_row_in_input_order() -> None:
    right = history(("A", "2026-03-02", "2026-03-02 10:00", "late_day", 2.0),
                    ("A", "2026-03-01", "2026-03-01 10:00", "early_day", 1.0))
    left = matches(("A", "2026-03-03", "2026-03-03 10:00", "m"))
    assert rating_by_key(join(left, right)) == {"m": 2.0}
    assert rating_by_key(join(left, right.iloc[::-1])) == {"m": 2.0}


def test_ties_in_day_and_start_time_resolve_by_key_whatever_the_input_order() -> None:
    rows = [("A", "2026-03-02", "2026-03-02 10:00", "k1", 1.0), ("A", "2026-03-02", "2026-03-02 10:00", "k2", 2.0)]
    left = matches(("A", "2026-03-03", "2026-03-03 10:00", "m"))
    assert rating_by_key(join(left, history(*rows))) == {"m": 2.0}
    assert rating_by_key(join(left, history(*reversed(rows)))) == {"m": 2.0}


def test_a_row_with_missing_start_time_sorts_last_within_its_day() -> None:
    right = history(("A", "2026-03-02", "2026-03-02 10:00", "timed", 1.0), ("A", "2026-03-02", "2026-03-02 09:00", "x", 0.0))
    right = pd.concat([right, history(("A", "2026-03-02", "2026-03-02 00:00", "untimed", 5.0)).assign(
        start_time=pd.NaT)], ignore_index=True)
    left = matches(("A", "2026-03-03", "2026-03-03 10:00", "m"))
    assert rating_by_key(join(left, right)) == {"m": 5.0}


@pytest.mark.parametrize("seed", range(8))
def test_shuffling_the_input_rows_gives_identical_features(seed: int) -> None:
    left = matches(
        ("A", "2026-03-02", "2026-03-02 09:00", "m1"), ("A", "2026-03-02", "2026-03-02 20:00", "m2"),
        ("A", "2026-03-03", "2026-03-03 08:00", "m3"), ("A", "2026-03-03", "2026-03-03 08:00", "m4"),
        ("B", "2026-03-03", "2026-03-03 08:00", "m3"), ("B", "2026-03-02", "2026-03-02 08:00", "mb0"),
        ("C", "2026-03-05", "2026-03-05 08:00", "mc"))
    reference = join(left, HISTORY)
    shuffled = join(left.sample(frac=1, random_state=seed), HISTORY.sample(frac=1, random_state=seed + 100))
    pd.testing.assert_frame_equal(shuffled, reference)
    # Hand-checked values of the reference: m1, m2 -> h1; m3, m4 (A) -> h3; B's m3 -> h4; mb0, mc -> nothing.
    by_team_key = {(t, k): r for t, k, r in zip(reference["team"], reference["match_key"], reference["rating"])}
    assert by_team_key[("A", "m1")] == by_team_key[("A", "m2")] == 1.0
    assert by_team_key[("A", "m3")] == by_team_key[("A", "m4")] == 3.0
    assert by_team_key[("B", "m3")] == 4.0
    assert pd.isna(by_team_key[("B", "mb0")]) and pd.isna(by_team_key[("C", "mc")])


def test_output_is_sorted_by_day_time_key_on_a_fresh_index() -> None:
    left = matches(("A", "2026-03-04", "2026-03-04 09:00", "z"), ("A", "2026-03-03", "2026-03-03 12:00", "b"),
                   ("A", "2026-03-03", "2026-03-03 12:00", "a"), ("A", "2026-03-03", "2026-03-03 07:00", "c"))
    result = join(left, HISTORY)
    assert list(result["match_key"]) == ["c", "a", "b", "z"]
    assert list(result.index) == [0, 1, 2, 3]


def test_the_day_of_the_picked_row_can_be_a_feature_and_the_time_of_day_is_ignored() -> None:
    left = matches(("A", "2026-03-03", "2026-03-03 00:00", "m"))
    result = asof_join(left, HISTORY, by=["team"], feature_columns=["date", "rating"], suffix="_prev")
    assert result.loc[0, "date_prev"] == pd.Timestamp("2026-03-02")
    assert result.loc[0, "rating_prev"] == 3.0
    # A late-evening row of the previous day is still "earlier day"; a 00:00 row of the same day is not.
    same_day = matches(("A", "2026-03-02", "2026-03-02 23:59", "m"))
    assert rating_by_key(join(same_day, HISTORY)) == {"m": 1.0}


def test_several_by_columns_and_a_custom_key_name() -> None:
    right = pd.DataFrame({"team": ["A", "A"], "map": ["m1", "m2"], "day": pd.to_datetime(["2026-03-01"] * 2),
                          "t": pd.to_datetime(["2026-03-01 10:00"] * 2), "id": ["x", "y"], "rating": [1.0, 2.0]})
    left = pd.DataFrame({"team": ["A", "A"], "map": ["m1", "m2"], "day": pd.to_datetime(["2026-03-02"] * 2),
                         "t": pd.to_datetime(["2026-03-02 10:00"] * 2), "id": ["p", "q"]})
    result = asof_join(left, right, by=["team", "map"], feature_columns=["rating"], day_column="day",
                       time_column="t", key_column="id")
    assert dict(zip(result["id"], result["rating"])) == {"p": 1.0, "q": 2.0}


def test_inputs_are_not_modified() -> None:
    left = matches(("A", "2026-03-03", "2026-03-03 08:00", "m"))
    left_before, right_before = left.copy(), HISTORY.copy()
    join(left, HISTORY)
    pd.testing.assert_frame_equal(left, left_before)
    pd.testing.assert_frame_equal(HISTORY, right_before)


def test_two_right_rows_with_one_key_for_an_entity_are_refused() -> None:
    right = history(("A", "2026-03-01", "2026-03-01 10:00", "dup", 1.0), ("A", "2026-03-02", "2026-03-02 10:00", "dup", 2.0))
    with pytest.raises(ValueError, match="several rows"):
        join(matches(("A", "2026-03-03", "2026-03-03 10:00", "m")), right)


def test_missing_day_or_key_values_and_missing_columns_are_refused() -> None:
    left = matches(("A", "2026-03-03", "2026-03-03 10:00", "m"))
    with pytest.raises(ValueError, match="missing values"):
        join(left, HISTORY.assign(date=[pd.NaT, *HISTORY["date"][1:]]))
    with pytest.raises(ValueError, match="missing columns"):
        join(left.drop(columns="start_time"), HISTORY)
    with pytest.raises(ValueError, match="missing feature columns"):
        asof_join(left, HISTORY, by=["team"], feature_columns=["nope"])


def test_feature_names_already_on_the_left_are_refused() -> None:
    left = matches(("A", "2026-03-03", "2026-03-03 10:00", "m")).assign(rating=0.0)
    with pytest.raises(ValueError, match="already exist"):
        join(left, HISTORY)
