"""Antisymmetric logistic of the match winner model (research exp03_stack.logit_model).

Expected behaviour comes from the spec ("Predictions": no intercept, both orientations, swap gives 1 - p) and the
research recipe (scaled by the training std, not centred, L2 with C); the penalised objective is minimised
independently here with SciPy.
"""
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scipy.optimize import minimize

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from match_winner_model.map_model import AntisymmetricLogistic, fit_antisymmetric_logistic

FEATURES = ("a", "b", "c")


def training(n=400, seed=0):
    """Rows with three difference features; team1 wins with probability sigmoid(1.2 a - 0.5 b + 0.3 c)."""
    rng = np.random.default_rng(seed)
    x = rng.normal(size=(n, 3)) * np.array([1.0, 2.0, 0.5]) + np.array([0.3, 0.0, -0.2])
    y = (rng.random(n) < 1 / (1 + np.exp(-(x @ np.array([1.2, -0.5, 0.3]))))).astype(float)
    return pd.DataFrame(x, columns=FEATURES), y


def fitted(C=1.0):
    rows, y = training()
    return fit_antisymmetric_logistic(rows, FEATURES, y, C), rows, y


def test_swapping_the_teams_gives_one_minus_p():
    model, rows, _ = fitted()
    p = model.predict(rows)
    p_swapped = model.predict(-rows)
    assert np.max(np.abs(p + p_swapped - 1)) < 1e-12
    assert np.ptp(p) > 0.3  # the check is not trivial


def test_no_intercept_equal_teams_get_one_half():
    model, _, _ = fitted()
    assert model.predict(pd.DataFrame([[0.0, 0.0, 0.0]], columns=FEATURES))[0] == 0.5


def test_scale_is_the_training_std_and_features_are_not_centred():
    rows, y = training()
    model = fit_antisymmetric_logistic(rows, FEATURES, y, 1.0)
    assert model.scale == tuple(rows.to_numpy().std(0))
    one_row = pd.DataFrame([[1.0, 2.0, -1.0]], columns=FEATURES)
    expected = 1 / (1 + np.exp(-(np.array([1.0, 2.0, -1.0]) / np.array(model.scale)) @ np.array(model.coef)))
    assert model.predict(one_row)[0] == pytest.approx(expected, abs=1e-15)


def test_a_feature_without_spread_keeps_scale_one():
    rows, y = training()
    rows["c"] = 0.0
    model = fit_antisymmetric_logistic(rows, FEATURES, y, 1.0)
    assert model.scale[2] == 1.0


@pytest.mark.parametrize("C", [1.0, 0.05])
def test_fit_minimises_the_ridge_logistic_loss_over_both_orientations(C):
    """Objective: |w|^2 / 2 + C * sum over rows and both orientations of the log loss, on x / std."""
    rows, y = training()
    model = fit_antisymmetric_logistic(rows, FEATURES, y, C)
    xs = rows.to_numpy() / rows.to_numpy().std(0)
    X, Y = np.vstack([xs, -xs]), np.concatenate([y, 1 - y])

    def objective(w):
        z = X @ w
        return 0.5 * w @ w + C * np.sum(np.logaddexp(0, z) - Y * z)

    w = minimize(objective, np.zeros(3), method="BFGS", options={"gtol": 1e-10}).x
    reference = 1 / (1 + np.exp(-(xs @ w)))
    # scikit-learn's default lbfgs tolerance (kept for parity with the research) stops short of the optimum by up
    # to ~1e-4 in probability here; on the parity slice the same stopping noise is <= 4.4e-4 (task report)
    assert np.max(np.abs(model.predict(rows) - reference)) < 5e-4


def test_rows_with_a_missing_feature_get_no_prediction():
    model, rows, _ = fitted()
    rows = rows.head(3).copy()
    rows.loc[1, "b"] = np.nan
    p = model.predict(rows)
    assert np.isnan(p[1]) and not np.isnan(p[[0, 2]]).any()


def test_a_training_row_with_a_missing_feature_is_an_error():
    rows, y = training()
    rows.loc[5, "a"] = np.nan
    with pytest.raises(ValueError, match=r"missing values in \['a'\]"):
        fit_antisymmetric_logistic(rows, FEATURES, y, 1.0)


def test_a_training_row_with_a_missing_outcome_is_an_error():
    rows, y = training()
    y[7] = np.nan
    with pytest.raises(ValueError, match="outcomes"):
        fit_antisymmetric_logistic(rows, FEATURES, y, 1.0)


def test_a_missing_feature_column_is_an_error():
    rows, y = training()
    with pytest.raises(ValueError, match="lack feature columns"):
        fit_antisymmetric_logistic(rows.drop(columns="c"), FEATURES, y, 1.0)


def test_round_trip_through_json_predicts_bit_for_bit():
    model, rows, _ = fitted()
    again = AntisymmetricLogistic.from_dict(json.loads(json.dumps(model.to_dict())))
    assert again == model
    assert np.array_equal(again.predict(rows), model.predict(rows))
