"""Configuration schema of the map round projection: strict, versioned, hashed, no defaults."""
from __future__ import annotations

import sys
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from map_round_projection.config import (  # noqa: E402
    ConfigurationError, load_config, load_config_from_mapping)

EXAMPLE_CONFIG = ML_ROOT / "map_round_projection" / "config" / "map_round_projection.example.yaml"


def valid_payload(experiment_location: str = "C:/experiments") -> dict[str, Any]:
    """A valid configuration (shared by the projection's tests; every field is required, none has a default)."""
    return {"version": 2, "data": {"gold_prefix": "warehouse/gold_v2"},
            "output": {"experiment_location": experiment_location},
            "split": {"validation_start": "2026-05-29", "validation_end": "2026-07-28",
                      "test_start": "2026-07-29", "test_end": "2026-09-27"},
            "model": {"features": ["map_side", "halftime_score_difference", "world_rank_difference"],
                      "regularisation_grid": [1.0, 10.0], "baseline_mix_weight": 0.02},
            "strength": None, "evaluation": {"bootstrap_draws": 200}}


def _payload() -> dict[str, Any]:
    return valid_payload()


def test_the_example_configuration_is_valid() -> None:
    config = load_config(EXAMPLE_CONFIG)

    assert config.version == 2
    assert config.data.gold_prefix == "warehouse/gold_v2"
    assert len(config.config_hash) == 64


def test_the_hash_covers_every_field_and_ignores_key_order() -> None:
    base = load_config_from_mapping(_payload())
    reordered = dict(reversed(list(_payload().items())))
    other_prefix = _payload()
    other_prefix["data"]["gold_prefix"] = "warehouse/gold_v2_copy"
    other_location = _payload()
    other_location["output"]["experiment_location"] = "C:/elsewhere"

    assert load_config_from_mapping(reordered).config_hash == base.config_hash
    assert load_config_from_mapping(other_prefix).config_hash != base.config_hash
    assert load_config_from_mapping(other_location).config_hash != base.config_hash
    assert load_config_from_mapping(base.to_dict()).config_hash == base.config_hash


@pytest.mark.parametrize("path, message", [
    (("version",), "configuration.version is required"),
    (("data",), "configuration.data is required"),
    (("data", "gold_prefix"), "data.gold_prefix is required"),
    (("output", "experiment_location"), "output.experiment_location is required"),
    (("split",), "configuration.split is required"),
    (("split", "test_end"), "split.test_end is required"),
    (("model", "features"), "model.features is required"),
    (("model", "regularisation_grid"), "model.regularisation_grid is required"),
    (("model", "baseline_mix_weight"), "model.baseline_mix_weight is required"),
    (("strength",), "configuration.strength is required"),
    (("evaluation", "bootstrap_draws"), "evaluation.bootstrap_draws is required"),
])
def test_a_missing_field_is_named(path: tuple[str, ...], message: str) -> None:
    payload = _payload()
    parent = payload
    for name in path[:-1]:
        parent = parent[name]
    del parent[path[-1]]

    with pytest.raises(ConfigurationError, match=message):
        load_config_from_mapping(payload)


@pytest.mark.parametrize("section, field", [("data", "bucket"), ("data", "endpoint"), ("output", "region")])
def test_a_lake_location_field_is_unknown(section: str, field: str) -> None:
    payload = _payload()
    payload[section][field] = "x"

    with pytest.raises(ConfigurationError, match=f"{section}.{field} is unknown"):
        load_config_from_mapping(payload)


@pytest.mark.parametrize("version", [0, 1, 3, "2", True, None])
def test_only_the_schema_version_is_accepted(version: Any) -> None:
    payload = deepcopy(_payload())
    payload["version"] = version

    with pytest.raises(ConfigurationError, match="version"):
        load_config_from_mapping(payload)


@pytest.mark.parametrize("value", ["", "  ", "/", None, 7])
def test_the_gold_prefix_must_name_a_path(value: Any) -> None:
    payload = _payload()
    payload["data"]["gold_prefix"] = value

    with pytest.raises(ConfigurationError, match="data.gold_prefix"):
        load_config_from_mapping(payload)


def test_the_experiment_location_must_be_absolute() -> None:
    payload = _payload()
    payload["output"]["experiment_location"] = "relative/dir"

    with pytest.raises(ConfigurationError, match="absolute path"):
        load_config_from_mapping(payload)


def test_an_unreadable_or_empty_file_is_a_configuration_error(tmp_path: Path) -> None:
    empty = tmp_path / "empty.yaml"
    empty.write_text("", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="must be an object"):
        load_config(empty)
    with pytest.raises(ConfigurationError, match="Could not load"):
        load_config(tmp_path / "missing.yaml")


# ------------------------------------------------------------------ split, model, strength, evaluation


def _hash_changes(change: Any) -> bool:
    payload = _payload()
    change(payload)
    return load_config_from_mapping(payload).config_hash != load_config_from_mapping(_payload()).config_hash


def test_the_hash_covers_the_split_the_model_and_the_evaluation_settings() -> None:
    assert _hash_changes(lambda p: p["split"].update(test_end="2026-09-28"))
    assert _hash_changes(lambda p: p["model"].update(regularisation_grid=[1.0, 100.0]))
    assert _hash_changes(lambda p: p["model"].update(baseline_mix_weight=0.05))
    assert _hash_changes(lambda p: p["model"].update(features=["map_side", "halftime_score_difference"]))
    assert _hash_changes(lambda p: p["evaluation"].update(bootstrap_draws=300))


def test_yaml_dates_and_iso_strings_are_the_same_split() -> None:
    from datetime import date

    payload = _payload()
    as_dates = deepcopy(payload)
    as_dates["split"] = {name: date.fromisoformat(value) for name, value in payload["split"].items()}

    assert load_config_from_mapping(as_dates).config_hash == load_config_from_mapping(payload).config_hash


@pytest.mark.parametrize("split", [
    {"validation_start": "2026-07-29", "validation_end": "2026-07-28"},
    {"validation_end": "2026-07-29"},
    {"test_end": "2026-07-28"},
    {"test_start": "not a date"},
])
def test_a_split_out_of_order_or_malformed_is_refused(split: dict[str, str]) -> None:
    payload = _payload()
    payload["split"].update(split)

    with pytest.raises(ConfigurationError, match="split"):
        load_config_from_mapping(payload)


@pytest.mark.parametrize("features, message", [
    (["map_side", "kill_ratio"], "unknown feature 'kill_ratio'"),
    (["halftime_score_difference"], "must contain map_side"),
    (["map_side", "map_side"], "twice"),
    ([], "non-empty list"),
])
def test_the_feature_list_is_a_subset_of_the_vocabulary_with_the_side_term(features: list[str], message: str) -> None:
    payload = _payload()
    payload["model"]["features"] = features

    with pytest.raises(ConfigurationError, match=message):
        load_config_from_mapping(payload)


@pytest.mark.parametrize("grid", [[], [0.0], [-1.0], [1.0, 1.0], ["a"], [float("nan")]])
def test_the_regularisation_grid_holds_distinct_positive_numbers(grid: list[Any]) -> None:
    payload = _payload()
    payload["model"]["regularisation_grid"] = grid

    with pytest.raises(ConfigurationError, match="regularisation_grid"):
        load_config_from_mapping(payload)


@pytest.mark.parametrize("weight", [0.0, 1.0, -0.1, "x", True])
def test_the_baseline_mix_weight_lies_strictly_between_zero_and_one(weight: Any) -> None:
    payload = _payload()
    payload["model"]["baseline_mix_weight"] = weight

    with pytest.raises(ConfigurationError, match="baseline_mix_weight"):
        load_config_from_mapping(payload)


@pytest.mark.parametrize("draws", [99, 0, 2.5, "2000", True])
def test_the_bootstrap_needs_at_least_100_draws(draws: Any) -> None:
    payload = _payload()
    payload["evaluation"]["bootstrap_draws"] = draws

    with pytest.raises(ConfigurationError, match="bootstrap_draws"):
        load_config_from_mapping(payload)


def test_the_strength_feature_and_the_strength_run_go_together() -> None:
    with_feature = _payload()
    with_feature["model"]["features"].append("duel_strength_difference")
    with pytest.raises(ConfigurationError, match="strength must name a duel-rating run"):
        load_config_from_mapping(with_feature)

    with_feature["strength"] = {"experiment_location": "C:/experiments", "config_hash": "a" * 64}
    config = load_config_from_mapping(with_feature)
    assert config.strength is not None and config.strength.config_hash == "a" * 64

    without_feature = _payload()
    without_feature["strength"] = {"experiment_location": "C:/experiments", "config_hash": "a" * 64}
    with pytest.raises(ConfigurationError, match="does not list duel_strength_difference"):
        load_config_from_mapping(without_feature)


@pytest.mark.parametrize("change, message", [
    ({"config_hash": "abc"}, "64-character"),
    ({"config_hash": "A" * 64}, "64-character"),
    ({"experiment_location": "relative"}, "absolute path"),
])
def test_the_strength_run_needs_an_absolute_location_and_a_full_hash(change: dict[str, str], message: str) -> None:
    payload = _payload()
    payload["model"]["features"].append("duel_strength_difference")
    payload["strength"] = {"experiment_location": "C:/experiments", "config_hash": "a" * 64, **change}

    with pytest.raises(ConfigurationError, match=message):
        load_config_from_mapping(payload)
