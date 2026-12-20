"""Paired comparison of two evaluations (``compare``) and the match bootstrap behind it.

The bootstrap tests use hand-built predictions whose true paired difference is known from how they are made; the
``compare`` tests evaluate fixture Gold V2 twice (see ``test_map_round_projection_evaluation``) and read the outputs.
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from map_round_projection import comparison as cmp  # noqa: E402
from map_round_projection import evaluation as ev  # noqa: E402
from map_round_projection.config import ProjectionConfig  # noqa: E402
from map_round_projection.metrics import (  # noqa: E402
    METRIC_NAMES, PRIMARY_METRIC, Outcomes, Predictions, paired_bootstrap, point_metrics)
from test_map_round_projection_evaluation import (  # noqa: E402
    FEATURES, TRAINING_MAPS, day_of, make_config, planted_side_gold, run, strength_config_and_history,
    strength_gold)

# ------------------------------------------------------------------ the bootstrap on built predictions


def _predictions(p_observed: np.ndarray, p_overtime: np.ndarray, p_a: np.ndarray) -> Predictions:
    return Predictions(p_observed_remaining=p_observed, expected_remaining=np.full(p_observed.size, 8.0),
                       p_overtime=p_overtime, p_a_wins=p_a)


def _outcomes(maps: int, per_match: int, rng: np.random.Generator) -> Outcomes:
    return Outcomes(match_id=np.repeat(np.arange(maps // per_match), per_match).astype(np.int64),
                    remaining_rounds=np.full(maps, 8, dtype=np.int64),
                    overtime=rng.random(maps) < 0.2, a_won=rng.random(maps) < 0.5)


def test_the_interval_covers_a_known_paired_difference_and_excludes_zero() -> None:
    rng = np.random.default_rng(11)
    maps = 600
    outcomes = _outcomes(maps, per_match=2, rng=rng)
    base_p = rng.uniform(0.05, 0.2, maps)
    # Every map's candidate probability is the baseline's times exp(0.10 + noise): the NLL improves by 0.10 on average
    # (the noise is mean zero), so the true NLL difference candidate - baseline is -0.10.
    candidate_p = np.minimum(base_p * np.exp(0.10 + rng.normal(0.0, 0.3, maps)), 0.99)
    shared = rng.uniform(0.1, 0.3, maps), rng.uniform(0.3, 0.7, maps)
    baseline = _predictions(base_p, *shared)
    candidate = _predictions(candidate_p, *shared)

    result = paired_bootstrap(outcomes, baseline, candidate, draws=500)[PRIMARY_METRIC]

    assert result["lower"] < -0.10 < result["upper"]
    assert result["upper"] < 0.0  # the improvement is established
    assert result["difference"] == pytest.approx(
        np.mean(-np.log(candidate_p)) - np.mean(-np.log(base_p)), abs=1e-12)
    assert result["candidate"] - result["baseline"] == pytest.approx(result["difference"])


def test_identical_predictions_have_an_exactly_zero_interval() -> None:
    rng = np.random.default_rng(3)
    outcomes = _outcomes(200, per_match=2, rng=rng)
    predictions = _predictions(rng.uniform(0.05, 0.2, 200), rng.uniform(0.1, 0.3, 200), rng.uniform(0.3, 0.7, 200))

    result = paired_bootstrap(outcomes, predictions, predictions, draws=200)

    for name in METRIC_NAMES:
        assert result[name]["difference"] == result[name]["lower"] == result[name]["upper"] == 0.0


def test_the_bootstrap_resamples_whole_matches() -> None:
    # Two maps of one match share one resampling count.  Maps 0-1 are one match with a candidate that is much better,
    # maps 2-3 another with a candidate that is much worse, and the rest are equal: the difference of a resample then
    # depends only on how often each of the two matches is drawn, in whole units of two maps.
    outcomes = Outcomes(match_id=np.array([1, 1, 2, 2], dtype=np.int64), remaining_rounds=np.full(4, 8, dtype=np.int64),
                        overtime=np.zeros(4, dtype=bool), a_won=np.zeros(4, dtype=bool))
    baseline = _predictions(np.full(4, 0.1), np.full(4, 0.2), np.full(4, 0.5))
    candidate = _predictions(np.array([0.2, 0.2, 0.05, 0.05]), np.full(4, 0.2), np.full(4, 0.5))

    result = paired_bootstrap(outcomes, baseline, candidate, draws=1000)[PRIMARY_METRIC]

    gain, loss = np.log(2.0), np.log(2.0)
    # Resample (1, 1): half the maps from each match, difference 0; (2, 0): -log 2; (0, 2): +log 2.
    assert result["difference"] == pytest.approx((-gain + loss) / 2)
    assert result["lower"] == pytest.approx(-np.log(2.0)) and result["upper"] == pytest.approx(np.log(2.0))


def test_the_auc_matches_the_pair_count_definition_with_ties() -> None:
    outcomes = Outcomes(match_id=np.arange(6, dtype=np.int64), remaining_rounds=np.full(6, 8, dtype=np.int64),
                        overtime=np.zeros(6, dtype=bool), a_won=np.array([1, 1, 1, 0, 0, 0], dtype=bool))
    scores = np.array([0.9, 0.5, 0.5, 0.5, 0.2, 0.1])
    predictions = _predictions(np.full(6, 0.1), np.full(6, 0.2), scores)

    # Pairs (positive, negative): 9.  Won: 0.9 beats 3 negatives, each 0.5 positive beats 2 and ties with 1 -> 3 + 2*2.5 = 8.
    assert point_metrics(outcomes, predictions)["winner_auc"] == pytest.approx(8.0 / 9.0)


# ------------------------------------------------------------------ compare on two evaluations


@pytest.fixture(scope="module")
def two_evaluations(tmp_path_factory: pytest.TempPathFactory) -> tuple[ProjectionConfig, ProjectionConfig, Path]:
    """The side-only model (baseline) and the model with score and rank features (candidate) on the same maps."""
    location = tmp_path_factory.mktemp("compare")
    baseline = make_config(location, features=["map_side"])
    candidate = make_config(location, features=FEATURES)
    gold = planted_side_gold(seed=7)
    run(baseline, gold)
    run(candidate, gold)
    return baseline, candidate, location


def test_compare_reports_paired_differences_with_intervals_for_the_model_and_both_baselines(
        two_evaluations: tuple[ProjectionConfig, ProjectionConfig, Path]) -> None:
    baseline, candidate, location = two_evaluations

    directory = cmp.compare(candidate, baseline.config_hash, candidate.config_hash)

    result = json.loads((directory / cmp.COMPARISON_JSON_FILE).read_text(encoding="utf-8"))
    assert (directory / cmp.COMPARISON_MARKDOWN_FILE).exists()
    assert directory.parent == location / "comparisons"
    assert (result["baseline_hash"], result["candidate_hash"]) == (baseline.config_hash, candidate.config_hash)
    assert result["draws"] == candidate.evaluation.bootstrap_draws
    reports = [json.loads((location / "evaluations" / h / "report.json").read_text(encoding="utf-8"))
               for h in (baseline.config_hash, candidate.config_hash)]
    for method in ("model", "b0", "b1"):
        for metric in METRIC_NAMES:
            row = result["methods"][method][metric]
            assert row["baseline"] == pytest.approx(reports[0]["methods"][method]["metrics"][metric])
            assert row["candidate"] == pytest.approx(reports[1]["methods"][method]["metrics"][metric])
            assert row["difference"] == pytest.approx(row["candidate"] - row["baseline"])
            if row["lower"] is not None:
                assert row["lower"] <= row["upper"]
    # The baselines depend on the configuration only through the regularisation of B1 and the mix weight: B0 is equal.
    assert result["methods"]["b0"][PRIMARY_METRIC]["difference"] == pytest.approx(0.0, abs=1e-9)


def test_the_ab_rule_accepts_only_when_the_interval_of_the_improvement_lies_above_zero(
        two_evaluations: tuple[ProjectionConfig, ProjectionConfig, Path]) -> None:
    baseline, candidate, _ = two_evaluations

    forward = json.loads((cmp.compare(candidate, baseline.config_hash, candidate.config_hash)
                          / cmp.COMPARISON_JSON_FILE).read_text(encoding="utf-8"))
    reverse = json.loads((cmp.compare(candidate, candidate.config_hash, baseline.config_hash)
                          / cmp.COMPARISON_JSON_FILE).read_text(encoding="utf-8"))

    for result in (forward, reverse):
        primary = result["methods"]["model"][PRIMARY_METRIC]
        assert result["accepted"] == (primary["upper"] < 0.0)
    # The extra features are noise here: neither direction may be accepted from a noise feature in both directions.
    assert not (forward["accepted"] and reverse["accepted"])
    forward_primary = forward["methods"]["model"][PRIMARY_METRIC]
    reverse_primary = reverse["methods"]["model"][PRIMARY_METRIC]
    assert forward_primary["difference"] == pytest.approx(-reverse_primary["difference"])


def test_compare_refuses_evaluations_of_different_splits(tmp_path: Path) -> None:
    gold = planted_side_gold(seed=7)
    first = make_config(tmp_path)
    second = make_config(tmp_path, test_end=day_of(790).isoformat())
    run(first, gold)
    run(second, gold)

    with pytest.raises(cmp.ComparisonRefused, match="different splits"):
        cmp.compare(first, first.config_hash, second.config_hash)
    assert not (tmp_path / "comparisons").exists()


def test_compare_refuses_evaluations_of_different_test_maps(tmp_path: Path) -> None:
    # Same split, but one fixture's test maps were played differently (other seed): another map set and outcomes.
    first = make_config(tmp_path / "one", features=["map_side"])
    second = make_config(tmp_path / "two", features=["map_side"])
    run(first, planted_side_gold(seed=7))
    run(second, planted_side_gold(seed=7, test_seed=8))
    shutil.copytree(tmp_path / "two" / "evaluations" / second.config_hash,
                    tmp_path / "one" / "evaluations" / second.config_hash)

    with pytest.raises(cmp.ComparisonRefused, match="different test maps"):
        cmp.compare(first, first.config_hash, second.config_hash)


def test_compare_refuses_an_evaluation_that_is_missing_or_not_its_own(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    run(config, planted_side_gold(seed=7))

    with pytest.raises(cmp.ComparisonRefused, match="No readable evaluation"):
        cmp.compare(config, config.config_hash, "f" * 64)

    other = tmp_path / "evaluations" / ("e" * 64)
    shutil.copytree(tmp_path / "evaluations" / config.config_hash, other)  # a copy under another name
    with pytest.raises(cmp.ComparisonRefused, match="do not belong"):
        cmp.compare(config, config.config_hash, "e" * 64)


def test_comparing_an_evaluation_with_itself_gives_zero_differences(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    run(config, planted_side_gold(seed=7))

    result = json.loads((cmp.compare(config, config.config_hash, config.config_hash)
                         / cmp.COMPARISON_JSON_FILE).read_text(encoding="utf-8"))

    assert result["accepted"] is False
    for method in result["methods"].values():
        assert all(row["difference"] == 0.0 for row in method.values())


def test_the_comparison_carries_both_evaluations_strength_coverage_next_to_the_verdict(tmp_path: Path) -> None:
    first_as_of = 20
    candidate, history = strength_config_and_history(tmp_path, first_as_of)
    baseline = make_config(tmp_path / "projection")
    gold = strength_gold(seed=3)
    run(baseline, gold)
    run(candidate, gold, history)

    directory = cmp.compare(candidate, baseline.config_hash, candidate.config_hash)

    result = json.loads((directory / cmp.COMPARISON_JSON_FILE).read_text(encoding="utf-8"))
    assert result["team_strength"]["baseline"] is None
    assert result["team_strength"]["candidate"] == {
        "training": {"maps": TRAINING_MAPS, "maps_without_strength": first_as_of},
        "validation": {"maps": 100, "maps_without_strength": 0}, "test": {"maps": 100, "maps_without_strength": 0}}
    text = (directory / cmp.COMPARISON_MARKDOWN_FILE).read_text(encoding="utf-8")
    assert f" | {first_as_of} / {TRAINING_MAPS} | 0 / 100 | 0 / 100 |" in text
    assert "not used" in text
    assert text.index("Team strength coverage") < text.index("## Round model")


def test_the_predictions_file_carries_the_outcomes_compare_checks(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    directory = run(config, planted_side_gold(seed=7))

    names: Any = pq.read_table(directory / ev.PREDICTIONS_FILE).schema.names

    assert set(cmp.OUTCOME_COLUMNS) <= set(names)
