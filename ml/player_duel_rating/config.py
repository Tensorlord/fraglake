"""Strict loader and canonical identity for player duel rating settings.

The lake location (endpoint, bucket, region) and its credentials come from the OVH_S3_*
environment contract (``cs_platform_common.lake_access``); the team rankings database
credentials come from the secret store.  None of them is part of this schema or of any
configuration hash, and the loader rejects an unknown field such as ``endpoint`` or
``bucket``.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from cs_platform_common.absolute_path import is_absolute_path

# Vocabulary the duel extraction can compute; which of them are used is configuration.
CONTEXT_FEATURE_NAMES = frozenset({
    "equipment_difference", "armor_difference", "side_map",
    "alive_difference", "blindness_difference", "is_bomb_planted", "round_decided",
})
# The configuration schema version.  Version 2 replaced the context features that described the state after the
# duel; a version 1 file is refused, never read under the new meaning.
SCHEMA_VERSION = 2
# Names removed from the vocabulary, with what a configuration must do instead.
REMOVED_CONTEXT_FEATURES = {
    "attacker_blind": "replace it with blindness_difference (killer blind minus victim blind from flash events)",
    "helmet_difference": "remove it (no helmet value from before the duel exists; the feature read the state after it)",
}
POST_ROUND_KILL_POLICIES = frozenset({"keep", "drop"})
# Sources of a player's starting strength; the fit builds the prior from the player's first-match team rank.
PRIOR_SOURCES = frozenset({"first_match_team_rank"})
OPTIMIZER_DTYPES = frozenset({"float32", "float64"})
OPTIMIZER_DEVICES = frozenset({"cpu", "cuda"})
_HOST_PATTERN = re.compile(r"[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?")
_IDENTIFIER_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class ConfigurationError(ValueError):
    """A configuration field is missing, unknown, malformed, or out of range."""


@dataclass(frozen=True)
class TeamRankingsConfig:
    """Location of the read-only team rankings table; credentials are never part of it."""

    host: str
    port: int
    database: str
    schema: str
    table: str

    def to_dict(self) -> dict[str, Any]:
        return {"host": self.host, "port": self.port, "database": self.database,
                "schema": self.schema, "table": self.table}


@dataclass(frozen=True)
class DataConfig:
    silver_prefix: str
    excluded_weapons: tuple[str, ...]
    window_start: str | None
    window_end: str | None
    team_rankings: TeamRankingsConfig
    post_round_kills: str

    def to_dict(self) -> dict[str, Any]:
        return {"silver_prefix": self.silver_prefix,
                "excluded_weapons": list(self.excluded_weapons), "window_start": self.window_start,
                "window_end": self.window_end, "team_rankings": self.team_rankings.to_dict(),
                "post_round_kills": self.post_round_kills}


@dataclass(frozen=True)
class ModelConfig:
    half_life_days: int
    context_features: tuple[str, ...]
    prior_source: str
    prior_strength: float
    context_ridge: float

    def to_dict(self) -> dict[str, Any]:
        return {"half_life_days": self.half_life_days, "context_features": list(self.context_features),
                "prior_source": self.prior_source, "prior_strength": self.prior_strength,
                "context_ridge": self.context_ridge}


@dataclass(frozen=True)
class OptimizerConfig:
    device: str
    dtype: str
    iterations: int
    tolerance: float

    def to_dict(self) -> dict[str, Any]:
        return {"device": self.device, "dtype": self.dtype, "iterations": self.iterations,
                "tolerance": self.tolerance}


@dataclass(frozen=True)
class RankingConfig:
    k: float
    display_min: float
    display_max: float
    min_maps: int
    map_window_days: int
    max_days_since_match: int
    first_as_of: str
    last_as_of: str
    as_of_step_days: int

    def to_dict(self) -> dict[str, Any]:
        return {"k": self.k, "display_min": self.display_min, "display_max": self.display_max,
                "min_maps": self.min_maps, "map_window_days": self.map_window_days,
                "max_days_since_match": self.max_days_since_match, "first_as_of": self.first_as_of,
                "last_as_of": self.last_as_of, "as_of_step_days": self.as_of_step_days}


@dataclass(frozen=True)
class EvaluationConfig:
    step_days: int
    horizon_days: int
    lockbox_start: str
    lockbox_end: str
    max_calibration_error: float
    min_top20_from_top30_teams: int | None  # None: the count is reported, not judged
    strength_spread_min_duels: int
    map_auc_margin: float  # grid selection: how far below player_strength_v1's map AUC a variant may fall

    def to_dict(self) -> dict[str, Any]:
        return {"step_days": self.step_days, "horizon_days": self.horizon_days,
                "lockbox_start": self.lockbox_start, "lockbox_end": self.lockbox_end,
                "max_calibration_error": self.max_calibration_error,
                "min_top20_from_top30_teams": self.min_top20_from_top30_teams,
                "strength_spread_min_duels": self.strength_spread_min_duels,
                "map_auc_margin": self.map_auc_margin}


@dataclass(frozen=True)
class PlayerStrengthSourceConfig:
    """Relation holding the ``player_strength_v1`` rating history (read-only comparison input)."""

    schema: str
    relation: str

    def to_dict(self) -> dict[str, Any]:
        return {"schema": self.schema, "relation": self.relation}


@dataclass(frozen=True)
class HltvRatingsSourceConfig:
    """Tables holding the HLTV per-map player ratings and the match dates (read-only comparison input)."""

    schema: str
    performances_table: str
    matches_table: str

    def to_dict(self) -> dict[str, Any]:
        return {"schema": self.schema, "performances_table": self.performances_table,
                "matches_table": self.matches_table}


@dataclass(frozen=True)
class SensitivityConfig:
    """Grid of the top-20 sensitivity report: every combination of the two lists is refitted."""

    half_life_days: tuple[int, ...]
    prior_strength: tuple[float, ...]

    def to_dict(self) -> dict[str, Any]:
        return {"half_life_days": list(self.half_life_days), "prior_strength": list(self.prior_strength)}


@dataclass(frozen=True)
class ComparisonConfig:
    """External comparisons of the evaluation report.

    The comparison inputs live in the database of ``data.team_rankings`` (same host, port and
    database); this section names the relations inside it.  ``legacy_top_n`` is how high in
    ``player_strength_v1`` a player must rank to be listed with the new position.
    """

    player_strength: PlayerStrengthSourceConfig
    hltv_ratings: HltvRatingsSourceConfig
    legacy_top_n: int
    sensitivity: SensitivityConfig

    def to_dict(self) -> dict[str, Any]:
        return {"player_strength": self.player_strength.to_dict(), "hltv_ratings": self.hltv_ratings.to_dict(),
                "legacy_top_n": self.legacy_top_n, "sensitivity": self.sensitivity.to_dict()}


@dataclass(frozen=True)
class OutputConfig:
    experiment_location: str

    def to_dict(self) -> dict[str, Any]:
        return {"experiment_location": self.experiment_location}


@dataclass(frozen=True)
class DuelRatingConfig:
    version: int
    data: DataConfig
    model: ModelConfig
    optimizer: OptimizerConfig
    ranking: RankingConfig
    evaluation: EvaluationConfig
    comparison: ComparisonConfig
    output: OutputConfig
    config_hash: str

    def to_dict(self) -> dict[str, Any]:
        """Return every validated result-affecting setting, excluding its hash."""
        return {"version": self.version, "data": self.data.to_dict(), "model": self.model.to_dict(),
                "optimizer": self.optimizer.to_dict(), "ranking": self.ranking.to_dict(),
                "evaluation": self.evaluation.to_dict(), "comparison": self.comparison.to_dict(),
                "output": self.output.to_dict()}


def _mapping(value: Any, field: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ConfigurationError(f"{field} must be an object.")
    return value


def _keys(value: Mapping[str, Any], field: str, expected: set[str]) -> None:
    unknown = sorted(set(value) - expected)
    if unknown:
        raise ConfigurationError(f"{field}.{unknown[0]} is unknown.")
    missing = sorted(expected - set(value))
    if missing:
        raise ConfigurationError(f"{field}.{missing[0]} is required.")


def _section(root: Mapping[str, Any], name: str, fields: set[str]) -> Mapping[str, Any]:
    value = _mapping(root.get(name), name)
    _keys(value, name, fields)
    return value


def _integer(value: Any, field: str, minimum: int, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigurationError(f"{field} must be an integer.")
    if value < minimum or (maximum is not None and value > maximum):
        bounds = f"between {minimum} and {maximum}" if maximum is not None else f"at least {minimum}"
        raise ConfigurationError(f"{field} must be {bounds}.")
    return value


def _number(
    value: Any,
    field: str,
    minimum: float,
    *,
    strict: bool = False,
    maximum: float | None = None,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigurationError(f"{field} must be a number.")
    result = float(value)
    if not math.isfinite(result):
        raise ConfigurationError(f"{field} must be finite.")
    if result < minimum or (strict and result == minimum) or (maximum is not None and result > maximum):
        if maximum is not None and result > maximum:
            raise ConfigurationError(f"{field} must be at most {maximum}.")
        relation = "greater than" if strict else "at least"
        raise ConfigurationError(f"{field} must be {relation} {minimum}.")
    return result


def _string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError(f"{field} must be a non-empty string.")
    return value.strip()


def _string_list(value: Any, field: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        raise ConfigurationError(f"{field} must be a non-empty list of strings.")
    result = tuple(_string(item, f"{field}[{i}]") for i, item in enumerate(value))
    if len(set(result)) != len(result):
        raise ConfigurationError(f"{field} must not contain duplicates.")
    return result


def _choice(value: Any, field: str, allowed: frozenset[str]) -> str:
    result = _string(value, field)
    if result not in allowed:
        raise ConfigurationError(f"{field} must be one of {', '.join(sorted(allowed))}.")
    return result


def _pattern_string(value: Any, field: str, pattern: re.Pattern[str], what: str) -> str:
    result = _string(value, field)
    if not pattern.fullmatch(result):
        raise ConfigurationError(f"{field} must be {what}; credentials belong in the secret store.")
    return result


def _absolute_path(value: Any, field: str) -> str:
    result = _string(value, field)
    if not is_absolute_path(result):
        raise ConfigurationError(f"{field} must be an absolute path.")
    return result


def _date(value: Any, field: str) -> str:
    result = _string(value, field)
    try:
        date.fromisoformat(result)
    except ValueError as exc:
        raise ConfigurationError(f"{field} must be an ISO date.") from exc
    return result


def _optional_date(value: Any, field: str) -> str | None:
    if value is None:
        return None
    result = _string(value, field)
    try:
        date.fromisoformat(result)
    except ValueError as exc:
        raise ConfigurationError(f"{field} must be an ISO date or null.") from exc
    return result


def _hash_payload(payload: Mapping[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _unique_list(value: Any, field: str, check: Callable[[Any, str], Any]) -> tuple[Any, ...]:
    if not isinstance(value, list) or not value:
        raise ConfigurationError(f"{field} must be a non-empty list.")
    result = tuple(check(item, f"{field}[{i}]") for i, item in enumerate(value))
    if len(set(result)) != len(result):
        raise ConfigurationError(f"{field} must not contain duplicates.")
    return result


def _comparison(root: Mapping[str, Any]) -> ComparisonConfig:
    raw = _section(root, "comparison", {"player_strength", "hltv_ratings", "legacy_top_n", "sensitivity"})
    strength = _mapping(raw["player_strength"], "comparison.player_strength")
    _keys(strength, "comparison.player_strength", {"schema", "relation"})
    ratings = _mapping(raw["hltv_ratings"], "comparison.hltv_ratings")
    _keys(ratings, "comparison.hltv_ratings", {"schema", "performances_table", "matches_table"})
    grid = _mapping(raw["sensitivity"], "comparison.sensitivity")
    _keys(grid, "comparison.sensitivity", {"half_life_days", "prior_strength"})

    def identifier(section: Mapping[str, Any], prefix: str, name: str) -> str:
        return _pattern_string(section[name], f"{prefix}.{name}", _IDENTIFIER_PATTERN, "a plain identifier")

    return ComparisonConfig(
        PlayerStrengthSourceConfig(identifier(strength, "comparison.player_strength", "schema"),
                                   identifier(strength, "comparison.player_strength", "relation")),
        HltvRatingsSourceConfig(identifier(ratings, "comparison.hltv_ratings", "schema"),
                                identifier(ratings, "comparison.hltv_ratings", "performances_table"),
                                identifier(ratings, "comparison.hltv_ratings", "matches_table")),
        _integer(raw["legacy_top_n"], "comparison.legacy_top_n", 1),
        SensitivityConfig(
            _unique_list(grid["half_life_days"], "comparison.sensitivity.half_life_days",
                         lambda v, f: _integer(v, f, 1)),
            _unique_list(grid["prior_strength"], "comparison.sensitivity.prior_strength",
                         lambda v, f: _number(v, f, 0, strict=True))))


def load_config_from_mapping(payload: Mapping[str, Any]) -> DuelRatingConfig:
    root = _mapping(payload, "configuration")
    _keys(root, "configuration", {"version", "data", "model", "optimizer", "ranking", "evaluation", "comparison",
                                  "output"})
    version = _integer(root["version"], "version", 1)
    if version != SCHEMA_VERSION:
        raise ConfigurationError(
            f"version {version} is not supported: the schema is version {SCHEMA_VERSION}. Set version: {SCHEMA_VERSION}"
            f" and update model.context_features: "
            + "; ".join(f"{name}: {advice}" for name, advice in REMOVED_CONTEXT_FEATURES.items()) + ".")

    raw = _section(root, "data", {"silver_prefix", "excluded_weapons", "window_start", "window_end",
                                  "team_rankings", "post_round_kills"})
    rankings = _mapping(raw["team_rankings"], "data.team_rankings")
    _keys(rankings, "data.team_rankings", {"host", "port", "database", "schema", "table"})
    team_rankings = TeamRankingsConfig(
        _pattern_string(rankings["host"], "data.team_rankings.host", _HOST_PATTERN, "a bare host name"),
        _integer(rankings["port"], "data.team_rankings.port", 1, 65535),
        _pattern_string(rankings["database"], "data.team_rankings.database", _IDENTIFIER_PATTERN, "a plain identifier"),
        _pattern_string(rankings["schema"], "data.team_rankings.schema", _IDENTIFIER_PATTERN, "a plain identifier"),
        _pattern_string(rankings["table"], "data.team_rankings.table", _IDENTIFIER_PATTERN, "a plain identifier"))
    data = DataConfig(_string(raw["silver_prefix"], "data.silver_prefix").strip("/"),
                     _string_list(raw["excluded_weapons"], "data.excluded_weapons"),
                     _optional_date(raw["window_start"], "data.window_start"), _optional_date(raw["window_end"], "data.window_end"),
                     team_rankings, _choice(raw["post_round_kills"], "data.post_round_kills", POST_ROUND_KILL_POLICIES))
    if data.window_start and data.window_end and data.window_start > data.window_end:
        raise ConfigurationError("data.window_start must be on or before data.window_end.")

    raw = _section(root, "model", {"half_life_days", "context_features", "prior_source", "prior_strength", "context_ridge"})
    features = _string_list(raw["context_features"], "model.context_features")
    for index, feature in enumerate(features):
        if feature in REMOVED_CONTEXT_FEATURES:
            raise ConfigurationError(
                f"model.context_features[{index}] {feature} was removed in version {SCHEMA_VERSION}: "
                f"{REMOVED_CONTEXT_FEATURES[feature]}.")
        if feature not in CONTEXT_FEATURE_NAMES:
            raise ConfigurationError(
                f"model.context_features[{index}] must be one of {', '.join(sorted(CONTEXT_FEATURE_NAMES))}.")
    model = ModelConfig(_integer(raw["half_life_days"], "model.half_life_days", 1), features,
                        _choice(raw["prior_source"], "model.prior_source", PRIOR_SOURCES),
                        _number(raw["prior_strength"], "model.prior_strength", 0, strict=True),
                        _number(raw["context_ridge"], "model.context_ridge", 0, strict=True))

    if data.post_round_kills == "drop" and "round_decided" in features:
        raise ConfigurationError(
            "model.context_features contains round_decided but data.post_round_kills is drop: "
            "the feature would be constant.")

    raw = _section(root, "optimizer", {"device", "dtype", "iterations", "tolerance"})
    optimizer = OptimizerConfig(_choice(raw["device"], "optimizer.device", OPTIMIZER_DEVICES),
                                _choice(raw["dtype"], "optimizer.dtype", OPTIMIZER_DTYPES), _integer(raw["iterations"], "optimizer.iterations", 1),
                                _number(raw["tolerance"], "optimizer.tolerance", 0, strict=True))

    raw = _section(root, "ranking", {"k", "display_min", "display_max", "min_maps", "map_window_days",
                                     "max_days_since_match", "first_as_of", "last_as_of", "as_of_step_days"})
    ranking = RankingConfig(_number(raw["k"], "ranking.k", 0), _number(raw["display_min"], "ranking.display_min", 0, maximum=100),
                            _number(raw["display_max"], "ranking.display_max", 0, maximum=100),
                            _integer(raw["min_maps"], "ranking.min_maps", 1),
                            _integer(raw["map_window_days"], "ranking.map_window_days", 1),
                            _integer(raw["max_days_since_match"], "ranking.max_days_since_match", 0),
                            _date(raw["first_as_of"], "ranking.first_as_of"),
                            _date(raw["last_as_of"], "ranking.last_as_of"),
                            _integer(raw["as_of_step_days"], "ranking.as_of_step_days", 1))
    if ranking.display_max <= ranking.display_min:
        raise ConfigurationError("ranking.display_max must be greater than ranking.display_min.")
    if ranking.first_as_of > ranking.last_as_of:
        raise ConfigurationError("ranking.first_as_of must be on or before ranking.last_as_of.")

    raw = _section(root, "evaluation", {"step_days", "horizon_days", "lockbox_start", "lockbox_end",
                                      "max_calibration_error", "min_top20_from_top30_teams",
                                      "strength_spread_min_duels", "map_auc_margin"})
    evaluation = EvaluationConfig(_integer(raw["step_days"], "evaluation.step_days", 1),
                                  _integer(raw["horizon_days"], "evaluation.horizon_days", 1),
                                  _date(raw["lockbox_start"], "evaluation.lockbox_start"),
                                  _date(raw["lockbox_end"], "evaluation.lockbox_end"),
                                  _number(raw["max_calibration_error"], "evaluation.max_calibration_error", 0, maximum=1),
                                  None if raw["min_top20_from_top30_teams"] is None
                                  else _integer(raw["min_top20_from_top30_teams"], "evaluation.min_top20_from_top30_teams", 0, 20),
                                  _integer(raw["strength_spread_min_duels"], "evaluation.strength_spread_min_duels", 1),
                                  _number(raw["map_auc_margin"], "evaluation.map_auc_margin", 0, maximum=1))
    if date.fromisoformat(evaluation.lockbox_start) > date.fromisoformat(evaluation.lockbox_end):
        raise ConfigurationError("evaluation.lockbox_start must be on or before evaluation.lockbox_end.")
    comparison = _comparison(root)
    raw = _section(root, "output", {"experiment_location"})
    output = OutputConfig(_absolute_path(raw["experiment_location"], "output.experiment_location"))

    canonical = {"version": version, "data": data.to_dict(), "model": model.to_dict(),
                 "optimizer": optimizer.to_dict(), "ranking": ranking.to_dict(),
                 "evaluation": evaluation.to_dict(), "comparison": comparison.to_dict(),
                 "output": output.to_dict()}
    return DuelRatingConfig(version, data, model, optimizer, ranking, evaluation, comparison, output,
                            _hash_payload(canonical))


def rating_config_hash(config: DuelRatingConfig | Mapping[str, Any]) -> str:
    """Hash every canonical validated field, including version and locations."""
    payload = config.to_dict() if isinstance(config, DuelRatingConfig) else load_config_from_mapping(config).to_dict()
    return _hash_payload(payload)


def load_config(path: str | Path) -> DuelRatingConfig:
    """Load YAML and validate its complete schema before any pipeline work."""
    try:
        import yaml  # type: ignore
    except ImportError as exc:
        raise ConfigurationError("PyYAML is required to load duel rating YAML.") from exc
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


def _set_path(payload: dict[str, Any], path: str, value: Any) -> None:
    parts = path.split(".")
    current: dict[str, Any] = payload
    for part in parts[:-1]:
        child = current.get(part)
        if not isinstance(child, dict):
            raise ConfigurationError(f"grid field {path!r} does not name a configuration field.")
        current = child
    if parts[-1] not in current:
        raise ConfigurationError(f"grid field {path!r} does not name a configuration field.")
    current[parts[-1]] = value


def expand_grid(config: DuelRatingConfig, grid: Mapping[str, Sequence[Any]]) -> tuple[DuelRatingConfig, ...]:
    """Expand dotted fields explicitly marked in ``grid`` into validated variants."""
    if not grid:
        return (load_config_from_mapping(config.to_dict()),)
    paths = tuple(grid)
    value_sets: list[Sequence[Any]] = []
    for path, values in grid.items():
        if not isinstance(path, str) or not path:
            raise ConfigurationError("grid field path must be a non-empty string.")
        if not isinstance(values, Sequence) or isinstance(values, (str, bytes)) or not values:
            raise ConfigurationError(f"grid.{path} must be a non-empty list of values.")
        value_sets.append(values)
    variants: list[DuelRatingConfig] = []

    def expand(index: int, candidate: dict[str, Any]) -> None:
        if index == len(paths):
            variants.append(load_config_from_mapping(candidate))
            return
        for value in value_sets[index]:
            copy = json.loads(json.dumps(candidate))
            _set_path(copy, paths[index], value)
            expand(index + 1, copy)

    expand(0, config.to_dict())
    return tuple(variants)


# Sections whose fields an evaluation grid may vary: what the fit does.  Dates, thresholds, the selection rule
# (``evaluation``), the lockbox, the data window and the output location are shared by every variant, so one rule
# on one set of dates makes the choice and no grid field can move the lockbox or the rule.
EVALUATION_GRID_SECTIONS = ("model", "optimizer")


def load_grid(path: str | Path) -> dict[str, list[Any]]:
    """Load a grid file: a non-empty mapping of dotted configuration fields to lists of values."""
    source = Path(path)
    try:
        import yaml  # type: ignore
        payload = yaml.safe_load(source.read_text(encoding="utf-8"))
    except (ImportError, OSError, ValueError) as exc:
        raise ConfigurationError(f"Could not load grid at {source}: {exc}") from exc
    if not isinstance(payload, dict) or not payload:
        raise ConfigurationError(f"{source}: the grid must be a non-empty mapping of fields to lists of values.")
    return payload


def check_evaluation_grid(grid: Mapping[str, Sequence[Any]]) -> None:
    """Refuse a grid field that an evaluation grid must not vary (see ``EVALUATION_GRID_SECTIONS``)."""
    for path in grid:
        if not isinstance(path, str) or path.split(".")[0] not in EVALUATION_GRID_SECTIONS:
            raise ConfigurationError(
                f"grid field {path!r} cannot be varied by an evaluation grid: only fields of "
                f"{', '.join(EVALUATION_GRID_SECTIONS)} can, because the dates, the lockbox, the thresholds and "
                "the selection rule are shared by every variant.")
