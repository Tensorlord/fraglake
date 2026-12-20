import sys
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from player_duel_rating.config import load_config_from_mapping
from player_duel_rating.duel_strength_fit import DuelTable, fit, fit_context_only
from test_player_duel_rating_config import _valid_configuration


def test_recovers_planted_strengths_and_context() -> None:
    rng = np.random.default_rng(128)
    truth = np.linspace(-1.2, 1.2, 12)
    left = rng.integers(0, len(truth), 30000)
    right = (left + rng.integers(1, len(truth), len(left))) % len(truth)
    x = rng.normal(size=len(left))
    wins = rng.random(len(left)) < 1 / (1 + np.exp(-(truth[left] - truth[right] + 0.7 * x)))
    table = DuelTable(np.where(wins, left, right), np.where(wins, right, left),
                      np.where(wins, x, -x).astype(np.float32)[:, None],
                      ("equipment_difference",), np.zeros(len(left), dtype=np.int32),
                      np.full(len(truth), np.nan))
    payload = _valid_configuration()
    payload["model"]["context_features"] = ["equipment_difference"]
    payload["optimizer"]["device"] = "cpu"
    result = fit(table, load_config_from_mapping(payload), 1)
    assert np.corrcoef(truth, result.strengths)[0, 1] > 0.98
    assert abs(result.context_weights[0] - 0.7) < 0.08


def test_context_only_fit_recovers_the_weights_without_strengths_and_ignores_the_future() -> None:
    rng = np.random.default_rng(5)
    n = 40000
    x = rng.normal(size=n)
    day = np.concatenate([np.zeros(n // 2), np.full(n // 2, 5)]).astype(np.int32)
    # Before day 5 the context helps its killer (+0.7); from day 5 on the planted truth is reversed.
    sign = np.where(day < 5, 1.0, -1.0)
    wins = rng.random(n) < 1 / (1 + np.exp(-sign * 0.7 * x))
    table = DuelTable(np.zeros(n, dtype=np.int32), np.ones(n, dtype=np.int32),
                      np.where(wins, x, -x).astype(np.float32)[:, None], ("equipment_difference",), day,
                      np.full(2, np.nan))
    payload = _valid_configuration()
    payload["model"]["context_features"] = ["equipment_difference"]
    payload["optimizer"]["device"] = "cpu"
    config = load_config_from_mapping(payload)

    result = fit_context_only(table, config, 5)

    assert result.converged and result.as_of == 5
    assert abs(result.context_weights[0] - 0.7) < 0.06
    assert fit_context_only(table, config, 6).context_weights[0] < result.context_weights[0] - 0.3
    with pytest.raises(ValueError):
        fit_context_only(table, config, 0)


def test_half_life_reduces_old_opposite_evidence() -> None:
    config = _config()
    table = _duels([0] * 250 + [1] * 100, [1] * 250 + [0] * 100,
                   [0] * 250 + [90] * 100, [np.nan, np.nan])
    long_fit = fit(table, config, 91)
    short_fit = fit(table, _config(half_life=45), 91)
    assert long_fit.strengths[0] > long_fit.strengths[1]
    assert short_fit.strengths[0] < short_fit.strengths[1]


def test_future_duels_and_their_players_do_not_change_fit() -> None:
    historical = _duels([0] * 7 + [1] * 3, [1] * 7 + [0] * 3, [1] * 10,
                        [1.0, 20.0, np.nan])
    extended = _duels([0] * 7 + [1] * 3 + [2] * 40,
                      [1] * 7 + [0] * 3 + [0] * 40,
                      [1] * 10 + [2] * 20 + [3] * 20, [1.0, 20.0, np.nan])
    a, b = fit(historical, _config(), 2), fit(extended, _config(), 2)
    np.testing.assert_allclose(a.strengths, b.strengths, equal_nan=True)
    np.testing.assert_allclose(a.context_weights, b.context_weights)
    assert np.isnan(b.strengths[2])


def test_warm_start_matches_cold_fit() -> None:
    data = _duels([0] * 60 + [1] * 40, [1] * 60 + [0] * 40,
                  [0] * 100, [np.nan, np.nan])
    first = fit(data, _config(), 1)
    cold = fit(data, _config(), 2)
    warm = fit(data, _config(), 2, warm_start=first)
    np.testing.assert_allclose(warm.strengths, cold.strengths, atol=0.002)
    assert warm.iterations <= cold.iterations


def test_weak_opponent_revalues_the_players_who_beat_them() -> None:
    # Story 17: new evidence that a player is weak lowers the opponents credited for beating them.
    # Twin design: player 0 beat player 1 and player 3 beat player 4 with identical records, and
    # players 1 and 4 each split evenly with player 2. By symmetry 0 and 3 start level. The new
    # evidence (2 crushes 1) involves neither 0 nor 3, so a rating that looks only at a player's own
    # kills and deaths leaves them level; only a joint fit that re-values 0's old kills against the
    # now-weaker 1 can pull 0 below 3.
    initial = _duels([0] * 60 + [1] * 40 + [3] * 60 + [4] * 40 + [1] * 50 + [2] * 50 + [4] * 50 + [2] * 50,
                     [1] * 60 + [0] * 40 + [4] * 60 + [3] * 40 + [2] * 50 + [1] * 50 + [2] * 50 + [4] * 50,
                     [0] * 400, [np.nan] * 5)
    extended = _duels([0] * 60 + [1] * 40 + [3] * 60 + [4] * 40 + [1] * 50 + [2] * 50 + [4] * 50
                      + [2] * 50 + [2] * 200,
                      [1] * 60 + [0] * 40 + [4] * 60 + [3] * 40 + [2] * 50 + [1] * 50 + [2] * 50
                      + [4] * 50 + [1] * 200,
                      [0] * 600, [np.nan] * 5)
    old = fit(initial, _config(), 1)
    new = fit(extended, _config(), 1, warm_start=old)
    # The designs are mirror images, so the twins start level up to optimiser tolerance.
    assert abs(old.strengths[0] - old.strengths[3]) < 0.01
    # The twins have equal kill/death records in both tables, so a per-player rating cannot
    # separate them (gap exactly 0). Player 1 lost 200 more duels to player 2, so the 60 wins
    # over player 1 must be worth less than the 60 wins over player 4. The threshold only has to
    # exclude "no re-valuation": it is 20 times the 0.01 optimiser tolerance checked above, and
    # far below the size of the effect that 200 one-sided duels imply on the logit scale.
    assert new.strengths[0] - new.strengths[3] < -0.2


def test_cpu_gpu_agree() -> None:
    import pytest
    import torch
    if not torch.cuda.is_available():
        pytest.skip("CUDA unavailable")
    data = _duels([0] * 70 + [1] * 30, [1] * 70 + [0] * 30,
                  [0] * 100, [np.nan, np.nan])
    cpu = fit(data, _config(), 1)
    gpu = fit(data, _config(device="cuda"), 1)
    np.testing.assert_allclose(cpu.strengths, gpu.strengths, atol=1e-5)
    np.testing.assert_allclose(cpu.uncertainties, gpu.uncertainties, atol=1e-5)


def test_cuda_does_not_silently_fall_back() -> None:
    import pytest
    import torch
    if torch.cuda.is_available():
        pytest.skip("CUDA is available")
    data = _duels([0], [1], [0], [np.nan, np.nan])
    with pytest.raises(RuntimeError, match="CUDA.*unavailable"):
        fit(data, _config(device="cuda"), 1)


def _config(half_life: int = 90, device: str = "cpu"):
    payload = _valid_configuration()
    payload["model"]["context_features"] = ["equipment_difference"]
    payload["model"]["half_life_days"] = half_life
    payload["optimizer"]["device"] = device
    return load_config_from_mapping(payload)


def _duels(killer, victim, days, ranks):
    return DuelTable(np.asarray(killer), np.asarray(victim),
                     np.zeros((len(days), 1), dtype=np.float32),
                     ("equipment_difference",), np.asarray(days), np.asarray(ranks))


def test_prior_dominates_sparse_but_not_frequent_players() -> None:
    # Ranked groups establish a rank-to-strength slope from abundant evidence.
    # Two players at rank 1 share a weak true result, but have very different exposure.
    rng = np.random.default_rng(93)
    truth = np.array([1.0, 0.8, -1.0, -0.8, -1.2, -1.2])
    ranks = np.array([1., 1., 100., 100., 1., 1.])
    left = rng.integers(0, 4, 14000)
    right = (left + rng.integers(1, 4, len(left))) % 4
    left = np.concatenate([left, np.full(2500, 4), np.full(8, 5)])
    right = np.concatenate([right, rng.integers(0, 4, 2500), rng.integers(0, 4, 8)])
    probability = 1 / (1 + np.exp(-(truth[left] - truth[right])))
    win = rng.random(len(left)) < probability
    data = _duels(np.where(win, left, right), np.where(win, right, left),
                  np.zeros(len(left), dtype=int), ranks)
    result = fit(data, _config(), 1)
    mean = result.a + result.b * np.log(ranks[4])
    assert abs(result.strengths[5] - mean) < abs(result.strengths[4] - mean)
    assert result.strengths[4] < result.strengths[5] - 0.5
    assert result.uncertainties[4] < result.uncertainties[5]


def test_uncertainty_uses_diagonal_hessian() -> None:
    data = _duels([0] * 50 + [1] * 50, [1] * 50 + [0] * 50,
                  [0] * 100, [np.nan, np.nan])
    result = fit(data, _config(), 90)
    # Balanced results give p=1/2; each of 100 duels weighs 1/2.
    expected = 1 / np.sqrt(1 + 100 * 0.5 * 0.25)
    np.testing.assert_allclose(result.uncertainties, expected, atol=1e-7)
    assert result.converged


def test_iteration_cap_reports_nonconvergence() -> None:
    data = _duels([0] * 90 + [1] * 10, [1] * 90 + [0] * 10,
                  [0] * 100, [np.nan, np.nan])
    payload = _config().to_dict()
    payload["optimizer"]["iterations"] = 1
    result = fit(data, load_config_from_mapping(payload), 1)
    assert result.iterations == 1
    assert not result.converged


def test_warm_start_allows_new_players_appended_to_the_table() -> None:
    early = _duels([0] * 60 + [1] * 40, [1] * 60 + [0] * 40,
                   [0] * 100, [np.nan, np.nan])
    later = _duels([0] * 60 + [1] * 40 + [2] * 50 + [0] * 30,
                   [1] * 60 + [0] * 40 + [0] * 50 + [2] * 30,
                   [0] * 100 + [1] * 80, [np.nan, np.nan, np.nan])
    warm = fit(later, _config(), 2, warm_start=fit(early, _config(), 1))
    cold = fit(later, _config(), 2)
    np.testing.assert_allclose(warm.strengths, cold.strengths, atol=0.002)


def test_cpu_gpu_agree_on_planted_context_and_uneven_players() -> None:
    import pytest
    import torch
    if not torch.cuda.is_available():
        pytest.skip("CUDA unavailable")
    rng = np.random.default_rng(1234)
    truth = np.array([1.2, 0.8, 0.0, -0.5, -1.0])
    left = rng.integers(0, 5, 12000)
    right = (left + rng.integers(1, 5, len(left))) % 5
    x = rng.normal(size=len(left))
    probability = 1 / (1 + np.exp(-(truth[left] - truth[right] + 0.8 * x)))
    win = rng.random(len(left)) < probability
    data = DuelTable(np.where(win, left, right), np.where(win, right, left),
                     np.where(win, x, -x).astype(np.float32)[:, None],
                     ("equipment_difference",), rng.integers(0, 60, len(left)),
                     np.array([1., 10., 30., 100., np.nan]))
    cpu = fit(data, _config(), 60)
    gpu = fit(data, _config(device="cuda"), 60)
    np.testing.assert_allclose(cpu.strengths, gpu.strengths, atol=1e-5)
    np.testing.assert_allclose(cpu.context_weights, gpu.context_weights, atol=1e-5)
    np.testing.assert_allclose([cpu.a, cpu.b, cpu.u], [gpu.a, gpu.b, gpu.u], atol=1e-5)


def test_warm_start_from_a_future_fit_is_rejected() -> None:
    import pytest
    data = _duels([0] * 40 + [1] * 20, [1] * 40 + [0] * 20,
                  [0] * 60, [np.nan, np.nan])
    future = fit(data, _config(), 3)
    with pytest.raises(ValueError, match="future"):
        fit(data, _config(), 2, warm_start=future)


def test_float32_configuration_produces_a_consistent_fit() -> None:
    data = _duels([0] * 65 + [1] * 35, [1] * 65 + [0] * 35,
                  [0] * 100, [np.nan, np.nan])
    payload = _config().to_dict()
    payload["optimizer"]["dtype"] = "float32"
    result = fit(data, load_config_from_mapping(payload), 1)
    reference = fit(data, _config(), 1)
    assert result.strengths.dtype == np.float32
    np.testing.assert_allclose(result.strengths, reference.strengths, atol=0.002)


def test_recovers_planted_strengths_and_expanded_map_context() -> None:
    weights = [0.7, -0.5]
    names = ["side_map:Mirage", "side_map:Inferno"]
    rng = np.random.default_rng(128)
    truth = np.linspace(-1.2, 1.2, 12)
    left = rng.integers(0, len(truth), 30000)
    right = (left + rng.integers(1, len(truth), len(left))) % len(truth)
    x = rng.normal(size=(len(left), len(weights)))
    logits = truth[left] - truth[right] + x @ weights
    wins = rng.random(len(left)) < 1 / (1 + np.exp(-logits))
    data = DuelTable(np.where(wins, left, right), np.where(wins, right, left),
                     np.where(wins[:, None], x, -x).astype(np.float32), tuple(names),
                     np.zeros(len(left), dtype=np.int32), np.full(len(truth), np.nan))
    payload = _config().to_dict()
    payload["model"]["context_features"] = ["side_map"]
    result = fit(data, load_config_from_mapping(payload), 1)
    assert np.corrcoef(truth, result.strengths)[0, 1] > 0.98
    np.testing.assert_allclose(result.context_weights, weights,
                               atol=0.08)


def _context_scenario(features, names):
    return {"features": features, "names": names}


def _scenario_input(scenario, names):
    data = _duels([0] * 6 + [1] * 4, [1] * 6 + [0] * 4, [0] * 10, [np.nan, np.nan])
    data = DuelTable(data.killer, data.victim, np.zeros((10, len(names)), dtype=np.float32),
                     tuple(names), data.day, data.team_rank)
    payload = _config().to_dict()
    payload["model"]["context_features"] = scenario["features"]
    return data, load_config_from_mapping(payload)


def test_context_prefix_matches_extraction() -> None:
    from player_duel_rating.duel_extraction import SIDE_MAP_PREFIX as extraction_prefix
    from player_duel_rating.duel_strength_fit import SIDE_MAP_PREFIX

    assert SIDE_MAP_PREFIX == extraction_prefix


def test_ordered_feature_groups_allow_matching_warm_start() -> None:
    scenario = _context_scenario(
        ["equipment_difference", "side_map", "armor_difference"],
        ["equipment_difference", "side_map:Mirage", "side_map:Inferno", "armor_difference"])
    data, config = _scenario_input(scenario, scenario["names"])
    first = fit(data, config, 1)
    second = fit(data, config, 2, warm_start=first)
    assert second.context_names == tuple(scenario["names"])
    np.testing.assert_allclose(second.context_weights, first.context_weights, atol=0.002)


@pytest.mark.parametrize("features,valid_names,invalid_names,offending", [
    (["equipment_difference", "side_map"], ["equipment_difference", "side_map:Mirage"],
     ["side_map:Mirage"], "equipment_difference"),
    (["side_map"], ["side_map:Mirage"], ["side_map:Mirage", "mystery"], "mystery"),
    (["equipment_difference"], ["equipment_difference"],
     ["equipment_difference:Mirage"], "equipment_difference:Mirage"),
    (["equipment_difference", "side_map"], ["equipment_difference", "side_map:Mirage"],
     ["side_map:Mirage", "equipment_difference"], "side_map:Mirage"),
    (["side_map"], ["side_map:Mirage"],
     ["side_map:Mirage", "side_map:Mirage"], "side_map:Mirage"),
    (["side_map"], ["side_map:Mirage"], ["side_map:"], "side_map:"),
    (["side_map"], ["side_map"], ["side_map", "side_map:Mirage"], "side_map:Mirage"),
], ids=["missing", "unexpected", "other_expansion", "out_of_order", "duplicate",
        "empty_map", "mixed_map"])
def test_invalid_context_columns_identify_the_problem(
    features, valid_names, invalid_names, offending
) -> None:
    scenario = _context_scenario(features, valid_names)
    scenario["names"] = invalid_names
    data, config = _scenario_input(scenario, scenario["names"])
    with pytest.raises(ValueError) as error:
        fit(data, config, 1)
    assert offending in str(error.value)


def test_warm_start_rejects_changed_map_columns() -> None:
    import pytest

    scenario = _context_scenario(["side_map"], ["side_map:Mirage"])
    data, config = _scenario_input(scenario, scenario["names"])
    previous = fit(data, config, 1)
    changed, _ = _scenario_input(scenario, ["side_map:Inferno"])
    with pytest.raises(ValueError, match="warm start.*side_map:Inferno"):
        fit(changed, config, 2, warm_start=previous)
