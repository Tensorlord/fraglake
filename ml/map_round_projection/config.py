"""Strict loader and canonical identity for map round projection settings.

The lake location (endpoint, bucket, region) and its credentials come from the OVH_S3_* environment contract
(``cs_platform_common.lake_access``).  None of them is part of this schema or of any configuration hash, and the
loader rejects an unknown field such as ``endpoint`` or ``bucket``.  Every field is required: there are no defaults.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Mapping

from cs_platform_common.absolute_path import is_absolute_path

# The configuration schema version; a file with another version is refused, never read under a different meaning.
SCHEMA_VERSION = 2

# The fixed feature vocabulary of the round-win model; a configuration lists the ones it uses.
FEATURE_VOCABULARY = ("map_side", "halftime_score_difference", "world_rank_difference", "duel_strength_difference")
MAP_SIDE_FEATURE = "map_side"
DUEL_STRENGTH_FEATURE = "duel_strength_difference"
_CONFIG_HASH = re.compile(r"[0-9a-f]{64}")


class ConfigurationError(ValueError):
    """A configuration field is missing, unknown, malformed, or out of range."""


@dataclass(frozen=True)
class DataConfig:
    gold_prefix: str

    def to_dict(self) -> dict[str, Any]:
        return {"gold_prefix": self.gold_prefix}


@dataclass(frozen=True)
class OutputConfig:
    experiment_location: str

    def to_dict(self) -> dict[str, Any]:
        return {"experiment_location": self.experiment_location}


@dataclass(frozen=True)
class SplitConfig:
    """Chronological windows (inclusive dates): training is every map before ``validation_start``."""

    validation_start: date
    validation_end: date
    test_start: date
    test_end: date

    def to_dict(self) -> dict[str, Any]:
        return {"validation_start": self.validation_start.isoformat(),
                "validation_end": self.validation_end.isoformat(),
                "test_start": self.test_start.isoformat(), "test_end": self.test_end.isoformat()}


@dataclass(frozen=True)
class ModelConfig:
    """``features``: the used part of ``FEATURE_VOCABULARY``; ``regularisation_grid``: ridge strengths tried on the
    validation window (the penalty ``strength / 2 * |w|^2`` is added to the summed round log-loss);
    ``baseline_mix_weight``: weight of the map-and-side score process inside baseline B0."""

    features: tuple[str, ...]
    regularisation_grid: tuple[float, ...]
    baseline_mix_weight: float

    def to_dict(self) -> dict[str, Any]:
        return {"features": list(self.features), "regularisation_grid": list(self.regularisation_grid),
                "baseline_mix_weight": self.baseline_mix_weight}


@dataclass(frozen=True)
class StrengthConfig:
    """The duel-rating run (``<experiment_location>/runs/<config_hash>``) the team-strength feature reads."""

    experiment_location: str
    config_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {"experiment_location": self.experiment_location, "config_hash": self.config_hash}


@dataclass(frozen=True)
class EvaluationConfig:
    bootstrap_draws: int

    def to_dict(self) -> dict[str, Any]:
        return {"bootstrap_draws": self.bootstrap_draws}


@dataclass(frozen=True)
class ProjectionConfig:
    version: int
    data: DataConfig
    output: OutputConfig
    split: SplitConfig
    model: ModelConfig
    strength: StrengthConfig | None
    evaluation: EvaluationConfig
    config_hash: str

    def to_dict(self) -> dict[str, Any]:
        """Every validated result-affecting setting, excluding the hash."""
        return {"version": self.version, "data": self.data.to_dict(), "output": self.output.to_dict(),
                "split": self.split.to_dict(), "model": self.model.to_dict(),
                "strength": None if self.strength is None else self.strength.to_dict(),
                "evaluation": self.evaluation.to_dict()}


def _mapping(value: Any, field: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ConfigurationError(f"{field} must be an object.")
    return value


def _section(root: Mapping[str, Any], name: str, fields: set[str]) -> Mapping[str, Any]:
    value = _mapping(root.get(name), name)
    _keys(value, name, fields)
    return value


def _keys(value: Mapping[str, Any], field: str, expected: set[str]) -> None:
    unknown = sorted(set(value) - expected)
    if unknown:
        raise ConfigurationError(f"{field}.{unknown[0]} is unknown.")
    missing = sorted(expected - set(value))
    if missing:
        raise ConfigurationError(f"{field}.{missing[0]} is required.")


def _string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError(f"{field} must be a non-empty string.")
    return value.strip()


def _absolute_path(value: Any, field: str) -> str:
    result = _string(value, field)
    if not is_absolute_path(result):
        raise ConfigurationError(f"{field} must be an absolute path.")
    return result


def _date(value: Any, field: str) -> date:
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise ConfigurationError(f"{field} must be a date (YYYY-MM-DD).")


def _number(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ConfigurationError(f"{field} must be a finite number.")
    return float(value)


def _split(root: Mapping[str, Any]) -> SplitConfig:
    raw = _section(root, "split", {"validation_start", "validation_end", "test_start", "test_end"})
    split = SplitConfig(*(_date(raw[name], f"split.{name}") for name in
                          ("validation_start", "validation_end", "test_start", "test_end")))
    if not split.validation_start <= split.validation_end < split.test_start <= split.test_end:
        raise ConfigurationError("split must satisfy validation_start <= validation_end < test_start <= test_end.")
    return split


def _model(root: Mapping[str, Any]) -> ModelConfig:
    raw = _section(root, "model", {"features", "regularisation_grid", "baseline_mix_weight"})
    features, grid = raw["features"], raw["regularisation_grid"]
    if not isinstance(features, list) or not features or not all(isinstance(name, str) for name in features):
        raise ConfigurationError("model.features must be a non-empty list of feature names.")
    for name in features:
        if name not in FEATURE_VOCABULARY:
            raise ConfigurationError(f"model.features has the unknown feature {name!r}; "
                                     f"the vocabulary is {', '.join(FEATURE_VOCABULARY)}.")
    if len(set(features)) != len(features):
        raise ConfigurationError("model.features lists a feature twice.")
    if MAP_SIDE_FEATURE not in features:
        raise ConfigurationError(f"model.features must contain {MAP_SIDE_FEATURE} (the model and the baselines "
                                 "share its side term).")
    if not isinstance(grid, list) or not grid:
        raise ConfigurationError("model.regularisation_grid must be a non-empty list of positive numbers.")
    strengths = tuple(_number(value, "model.regularisation_grid") for value in grid)
    if any(value <= 0 for value in strengths) or len(set(strengths)) != len(strengths):
        raise ConfigurationError("model.regularisation_grid must hold distinct positive numbers.")
    weight = _number(raw["baseline_mix_weight"], "model.baseline_mix_weight")
    if not 0.0 < weight < 1.0:
        raise ConfigurationError("model.baseline_mix_weight must lie strictly between 0 and 1.")
    return ModelConfig(tuple(features), strengths, weight)


def _strength(root: Mapping[str, Any], features: tuple[str, ...]) -> StrengthConfig | None:
    wants = DUEL_STRENGTH_FEATURE in features
    if root["strength"] is None:
        if wants:
            raise ConfigurationError(f"model.features lists {DUEL_STRENGTH_FEATURE}, so strength must name a "
                                     "duel-rating run.")
        return None
    if not wants:
        raise ConfigurationError(f"strength is set but model.features does not list {DUEL_STRENGTH_FEATURE}.")
    section = _section(root, "strength", {"experiment_location", "config_hash"})
    config_hash = _string(section["config_hash"], "strength.config_hash")
    if not _CONFIG_HASH.fullmatch(config_hash):
        raise ConfigurationError("strength.config_hash must be a 64-character lowercase hexadecimal hash.")
    return StrengthConfig(_absolute_path(section["experiment_location"], "strength.experiment_location"), config_hash)


def _evaluation(root: Mapping[str, Any]) -> EvaluationConfig:
    raw = _section(root, "evaluation", {"bootstrap_draws"})
    draws = raw["bootstrap_draws"]
    if isinstance(draws, bool) or not isinstance(draws, int) or draws < 100:
        raise ConfigurationError("evaluation.bootstrap_draws must be an integer of at least 100.")
    return EvaluationConfig(draws)


def _hash_payload(payload: Mapping[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def load_config_from_mapping(payload: Mapping[str, Any]) -> ProjectionConfig:
    root = _mapping(payload, "configuration")
    _keys(root, "configuration", {"version", "data", "output", "split", "model", "strength", "evaluation"})
    version = root["version"]
    if isinstance(version, bool) or not isinstance(version, int):
        raise ConfigurationError("version must be an integer.")
    if version != SCHEMA_VERSION:
        raise ConfigurationError(f"version {version} is not supported: the schema is version {SCHEMA_VERSION}.")
    raw = _section(root, "data", {"gold_prefix"})
    data = DataConfig(_string(raw["gold_prefix"], "data.gold_prefix").strip("/"))
    if not data.gold_prefix:
        raise ConfigurationError("data.gold_prefix must be a non-empty string.")
    raw = _section(root, "output", {"experiment_location"})
    output = OutputConfig(_absolute_path(raw["experiment_location"], "output.experiment_location"))
    split, model = _split(root), _model(root)
    strength, evaluation = _strength(root, model.features), _evaluation(root)
    unhashed = ProjectionConfig(version, data, output, split, model, strength, evaluation, "")
    return ProjectionConfig(version, data, output, split, model, strength, evaluation,
                            _hash_payload(unhashed.to_dict()))


def load_config(path: str | Path) -> ProjectionConfig:
    """Load YAML and validate its complete schema before any pipeline work."""
    try:
        import yaml  # type: ignore
    except ImportError as exc:
        raise ConfigurationError("PyYAML is required to load map round projection YAML.") from exc
    source = Path(path)
    try:
        payload = yaml.safe_load(source.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigurationError(f"Could not load configuration at {source}: {exc}") from exc
    if payload is None:
        raise ConfigurationError("configuration must be an object.")
    try:
        return load_config_from_mapping(payload)
    except ConfigurationError as exc:
        raise ConfigurationError(f"{source}: {exc}") from exc
