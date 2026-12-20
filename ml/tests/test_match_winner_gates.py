"""Gate rules and the sufficiency rule at their thresholds (spec "Gates", "Data sufficiency")."""
from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from match_winner_model import gates as g  # noqa: E402
from match_winner_model.sufficiency import SufficiencyThresholds, fixture_reasons  # noqa: E402


@pytest.mark.parametrize("data_day, passed", [(date(2026, 4, 7), True), (date(2026, 4, 6), False)])
def test_staleness_allows_max_age_days(data_day, passed):
    result = g.staleness(data_day, date(2026, 4, 10), 3)
    assert result.passed is passed
    assert result.detail["action"] == (None if passed else "fixture_predictions_withheld")


@pytest.mark.parametrize("vetoes, passed", [(990, True), (989, False)])
def test_row_count_drop_allows_the_configured_share(vetoes, passed):
    previous = {"matches": 100, "maps": 200, "vetoes": 1000}
    assert g.row_count_drop({**previous, "vetoes": vetoes}, previous, 0.01).passed is passed


def test_row_count_drop_without_a_previous_run_passes():
    assert g.row_count_drop({"matches": 1, "maps": 1, "vetoes": 1}, None, 0.01).passed


def fixtures(**change) -> pd.DataFrame:
    base = {"team1_hltv_id": pd.array([1, 2, 3, 4], dtype="Int64"), "team2_hltv_id": pd.array([5, 6, 7, 8],
                                                                                              dtype="Int64"),
            "lineup1": [(1, 2, 3, 4, 5)] * 4, "lineup2": [(6, 7, 8, 9, 10)] * 4,
            "strength_players1": [5, 5, 5, 5], "strength_players2": [5, 5, 5, 5]}
    base.update(change)
    return pd.DataFrame(base)


@pytest.mark.parametrize("change, passed", [
    ({}, True),
    ({"team2_hltv_id": pd.array([5, 6, 7, None], dtype="Int64")}, False),  # 1 of 4 unknown > 0.10
    ({"strength_players1": [0, 0, 5, 5]}, True),  # 10 of 40 players = 0.25: allowed
    ({"strength_players1": [0, 0, 4, 5]}, False),  # 11 of 40
])
def test_missing_share_thresholds(change, passed):
    assert g.missing_share(fixtures(**change), 0.10, 0.25).passed is passed


def rows(p1, p2, status="predicted", keys=None) -> pd.DataFrame:
    n = len(p1)
    return pd.DataFrame({"as_of_day": [date(2026, 4, 1)] * n, "hltv_match_id": keys or list(range(n)),
                         "predictor": ["model"] * n, "status": [status] * n, "p_team1_win": p1, "p_team2_win": p2})


def maps() -> pd.DataFrame:
    return rows([0.4], [0.6]).assign(map_name="mirage")


@pytest.mark.parametrize("match_rows, passed", [
    (rows([0.3, 0.7], [0.7, 0.3]), True),
    (rows([np.nan], [np.nan], status="no_prediction"), True),
    (rows([1.2], [-0.2]), False),
    (rows([0.3], [0.7 + 1e-9]), False),
    (rows([np.nan], [np.nan]), False),  # predicted without a probability
    (rows([0.3, 0.3], [0.7, 0.7], keys=[1, 1]), False),
])
def test_sanity(match_rows, passed):
    assert g.sanity(match_rows, maps()).passed is passed


@pytest.mark.parametrize("candidate, passed", [(0.602, True), (0.6021, False)])
def test_not_worse_tolerance(candidate, passed):
    assert g.not_worse({"series": candidate, "map": 0.6}, {"series": 0.6, "map": 0.6}, 0.002).passed is passed


def test_not_worse_without_production_passes():
    assert g.not_worse({"series": 0.7, "map": 0.7}, None, 0.002).passed


def comparison(**change):
    return {"rows": 10, "only_production": 0, "only_reference": 0, "max_abs_prob_diff": 5e-4, "log_loss_diff": 5e-5,
            **change}


@pytest.mark.parametrize("change, passed", [({}, True), ({"max_abs_prob_diff": 2e-3}, False),
                                            ({"log_loss_diff": -2e-4}, False), ({"only_reference": 1}, False),
                                            ({"rows": 0}, False)])
def test_code_parity(change, passed):
    assert g.code_parity({"test:series:model": comparison(**change)}, 1e-3, 1e-4).passed is passed


def match(**change) -> pd.DataFrame:
    base = {"team1_hltv_id": pd.array([1], dtype="Int64"), "team2_hltv_id": pd.array([2], dtype="Int64"),
            "best_of": pd.array([3], dtype="Int64"), "rating1": [0.1], "rating2": [0.2], "n_eff1": [2.0],
            "n_eff2": [1.0], "strength_players1": [5], "strength_players2": [5]}
    base.update(change)
    return pd.DataFrame(base)


@pytest.mark.parametrize("change, series, expected", [
    ({}, True, None),
    ({"team2_hltv_id": pd.array([None], dtype="Int64"), "rating2": [np.nan]}, True, "unknown_team"),
    ({"best_of": pd.array([None], dtype="Int64")}, True, "unknown_format"),
    ({"best_of": pd.array([None], dtype="Int64")}, False, None),  # maps need no format
    ({"n_eff2": [0.99]}, True, "insufficient_team_history"),
    ({"rating1": [np.nan], "n_eff1": [np.nan]}, True, "insufficient_team_history"),
    ({"strength_players1": [2]}, True, "insufficient_lineup_strength"),
])
def test_sufficiency_reasons(change, series, expected):
    thresholds = SufficiencyThresholds(min_n_eff=1.0, min_lineup_strength_players=3)
    assert fixture_reasons(match(**change), thresholds, series=series).iloc[0] == expected
