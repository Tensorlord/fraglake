"""Strict loader of the match winner configuration (``config/match_winner.example.yaml`` shows it) and its hashes.

Every field is required and checked; there are no defaults in code. Credentials are not part of the file: the
database user and password come from ``PLATFORM_PG_USER``/``PLATFORM_PG_PASSWORD``, the lake from the ``OVH_S3_*`` contract, the
artifact store keys from ``ML_ARTIFACTS_*`` (see ``runtime``). Relative paths (the pinned duel-rating
configuration, the registry directory, the parity inputs) are read relative to the configuration file.

Hashes (sha256 of the canonical JSON of the validated values, paths as written):

- ``config_hash``: the whole file; recorded in every stored version (``facts.config_hash``).
- ``state_hash``: the sections that decide the published history (duel-rating hash, rating, Elo, features, active
  pool, model, sufficiency). A daily run continues only a stored history of the same ``state_hash``; changing one
  of these sections needs a new backfill.
- ``rating_hash``: rating settings and the rank snapshot rule; the ``model_config_hash`` column of the published
  rating history.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from prematch_features.map_features import FeatureSettings
from prematch_features.sources import RANK_SNAPSHOT_RULES
from prematch_features.team_ratings import EloSettings, RatingSettings

from .model import ModelSettings
from .sufficiency import SufficiencyThresholds

SCHEMA_VERSION = 1
PARITY_WINDOWS = ("validation", "test")

_SHA256 = re.compile(r"[0-9a-f]{64}")
_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")
_URL = re.compile(r"https?://[^\s/]+(/\S*)?")
_MAP_NAME = re.compile(r"[a-z0-9_]+")


class ConfigurationError(ValueError):
    """A configuration field is missing, unknown, malformed or out of range."""


# --------------------------------------------------------------------------- sections


@dataclass(frozen=True)
class DatabaseConfig:
    """The platform Postgres: source tables (read-only) and the publication schema."""

    host: str
    port: int
    name: str
    publication_schema: str


@dataclass(frozen=True)
class DuelRatingReference:
    config: str  # path of the pinned duel-rating YAML
    config_hash: str


@dataclass(frozen=True)
class RatingConfig:
    half_life: float
    ridge: float
    lam_map: float
    win_pseudo_rounds: float
    loss_pseudo_rounds: float
    offset_maps: tuple[str, ...]


@dataclass(frozen=True)
class EloConfig:
    k: float
    k_map: float
    map_shrink: float
    init_slope: float
    init_unranked: float
    rank_ref: float
    mov: float
    new_team_k_boost: float
    k_new_n: float


@dataclass(frozen=True)
class FeaturesConfig:
    rank_snapshot: str
    unranked_rank: float
    map_win_prior_wins: float
    map_win_prior_maps: float
    veto_share_prior_count: float
    veto_share_prior_total: float
    active_pool_min_share: float
    active_pool_window_days: int


@dataclass(frozen=True)
class GatesConfig:
    max_data_age_days: int
    max_row_drop_share: float
    max_unknown_team_share: float
    max_missing_strength_share: float
    not_worse_tolerance: float


@dataclass(frozen=True)
class StoreConfig:
    endpoint: str
    bucket: str
    registry_directory: str
    retention_daily_days: int


@dataclass(frozen=True)
class ParityWindow:
    start: date
    end: date  # inclusive


@dataclass(frozen=True)
class ParityConfig:
    """The frozen research slice, the reference predictions and the code-parity tolerances."""

    extract_directory: str
    map_outcomes: str
    strength_directory: str
    strength_config_hash: str
    reference_directory: str
    cut: date
    rank_snapshot: str
    min_n_eff: float
    windows: Mapping[str, ParityWindow]
    max_abs_prob_diff: float
    max_log_loss_diff: float


@dataclass(frozen=True)
class MatchWinnerConfig:
    version: int
    database: DatabaseConfig
    gold_prefix: str
    duel_rating: DuelRatingReference
    rating: RatingConfig
    elo: EloConfig
    features: FeaturesConfig
    model: ModelSettings
    sufficiency: SufficiencyThresholds
    gates: GatesConfig
    store: StoreConfig
    rill_refresh_url: str
    parity: ParityConfig
    base_directory: Path  # directory of the file; relative paths are read from here (not hashed)
    raw: Mapping[str, Any]  # the validated document (hashed)

    @property
    def config_hash(self) -> str:
        return _hash(self.raw)

    @property
    def state_hash(self) -> str:
        sections = ("rating", "elo", "features", "model", "sufficiency")
        return _hash({"duel_rating_config_hash": self.duel_rating.config_hash,
                      **{name: self.raw[name] for name in sections}})

    @property
    def rating_hash(self) -> str:
        return _hash({"rating": self.raw["rating"], "rank_snapshot": self.features.rank_snapshot})

    def path(self, value: str) -> Path:
        """A configured path; a relative one is read from the configuration file's directory."""
        path = Path(value)
        return path if path.is_absolute() else (self.base_directory / path).resolve()

    def rating_settings(self, rank_snapshot: str | None = None) -> RatingSettings:
        r = self.rating
        return RatingSettings(half_life=r.half_life, ridge=r.ridge, lam_map=r.lam_map,
                              win_pseudo_rounds=r.win_pseudo_rounds, loss_pseudo_rounds=r.loss_pseudo_rounds,
                              offset_maps=r.offset_maps, rank_snapshot=rank_snapshot or self.features.rank_snapshot)

    def elo_settings(self, rank_snapshot: str | None = None) -> EloSettings:
        e = self.elo
        return EloSettings(k=e.k, k_map=e.k_map, map_shrink=e.map_shrink, init_slope=e.init_slope,
                           init_unranked=e.init_unranked, rank_ref=e.rank_ref, mov=e.mov,
                           new_team_k_boost=e.new_team_k_boost, k_new_n=e.k_new_n,
                           offset_maps=self.rating.offset_maps,
                           rank_snapshot=rank_snapshot or self.features.rank_snapshot)

    def feature_settings(self, rank_snapshot: str | None = None) -> FeatureSettings:
        f = self.features
        return FeatureSettings(rank_snapshot=rank_snapshot or f.rank_snapshot, unranked_rank=f.unranked_rank,
                               map_win_prior_wins=f.map_win_prior_wins, map_win_prior_maps=f.map_win_prior_maps,
                               veto_share_prior_count=f.veto_share_prior_count,
                               veto_share_prior_total=f.veto_share_prior_total,
                               active_pool_min_share=f.active_pool_min_share,
                               active_pool_window_days=f.active_pool_window_days,
                               offset_maps=self.rating.offset_maps)


def _hash(document: Any) -> str:
    text = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- field checks


def _mapping(value: Any, field: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ConfigurationError(f"{field} must be an object.")
    return value


def _section(root: Mapping[str, Any], name: str, fields: tuple[str, ...]) -> Mapping[str, Any]:
    value = _mapping(root.get(name), name)
    _keys(value, name, fields)
    return value


def _keys(value: Mapping[str, Any], field: str, expected: tuple[str, ...]) -> None:
    unknown = sorted(set(value) - set(expected))
    if unknown:
        raise ConfigurationError(f"{field}.{unknown[0]} is unknown.")
    missing = [name for name in expected if name not in value]
    if missing:
        raise ConfigurationError(f"{field}.{missing[0]} is required.")


def _number(value: Any, field: str, *, positive: bool = False, minimum: float | None = None,
            maximum: float | None = None) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ConfigurationError(f"{field} must be a finite number.")
    number = float(value)
    if positive and not number > 0:
        raise ConfigurationError(f"{field} must be positive.")
    if minimum is not None and number < minimum:
        raise ConfigurationError(f"{field} must be at least {minimum}.")
    if maximum is not None and number > maximum:
        raise ConfigurationError(f"{field} must be at most {maximum}.")
    return number


def _integer(value: Any, field: str, *, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ConfigurationError(f"{field} must be an integer of at least {minimum}.")
    return value


def _text(value: Any, field: str, pattern: re.Pattern[str] | None = None) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise ConfigurationError(f"{field} must be a non-empty string without surrounding whitespace.")
    if pattern is not None and not pattern.fullmatch(value):
        raise ConfigurationError(f"{field} is malformed.")
    return value


def _day(value: Any, field: str) -> date:
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise ConfigurationError(f"{field} must be a date (YYYY-MM-DD).")


def _names(value: Any, field: str, pattern: re.Pattern[str]) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        raise ConfigurationError(f"{field} must be a non-empty list.")
    names = tuple(_text(item, f"{field}[]", pattern) for item in value)
    if len(set(names)) != len(names):
        raise ConfigurationError(f"{field} lists a name twice.")
    return names


def _rule(value: Any, field: str) -> str:
    if value not in RANK_SNAPSHOT_RULES:
        raise ConfigurationError(f"{field} must be one of {', '.join(RANK_SNAPSHOT_RULES)}.")
    return value


_FEATURE_NAME = re.compile(r"[a-z][a-z0-9_]*")


# --------------------------------------------------------------------------- loader


def _normalised(document: Mapping[str, Any]) -> dict[str, Any]:
    """The document as plain JSON values (dates as ISO text), for the hash."""
    def plain(value: Any) -> Any:
        if isinstance(value, Mapping):
            return {str(k): plain(v) for k, v in value.items()}
        if isinstance(value, list):
            return [plain(v) for v in value]
        if isinstance(value, date):
            return value.isoformat()
        return value
    return plain(document)


def parse_config(document: Any, base_directory: Path) -> MatchWinnerConfig:
    """Validate a loaded YAML document."""
    root = _mapping(document, "configuration")
    sections = ("version", "database", "lake", "duel_rating", "rating", "elo", "features", "model", "sufficiency",
                "gates", "store", "rill", "parity")
    _keys(root, "configuration", sections)
    if root["version"] != SCHEMA_VERSION or isinstance(root["version"], bool):
        raise ConfigurationError(f"version must be {SCHEMA_VERSION}.")

    d = _section(root, "database", ("host", "port", "name", "publication_schema"))
    database = DatabaseConfig(_text(d["host"], "database.host"),
                              _integer(d["port"], "database.port", minimum=1),
                              _text(d["name"], "database.name"),
                              _text(d["publication_schema"], "database.publication_schema", _IDENTIFIER))
    if database.port > 65535:
        raise ConfigurationError("database.port must be at most 65535.")
    lake = _section(root, "lake", ("gold_prefix",))
    gold_prefix = _text(lake["gold_prefix"], "lake.gold_prefix")

    du = _section(root, "duel_rating", ("config", "config_hash"))
    duel = DuelRatingReference(_text(du["config"], "duel_rating.config"),
                               _text(du["config_hash"], "duel_rating.config_hash", _SHA256))

    r = _section(root, "rating", ("half_life", "ridge", "lam_map", "win_pseudo_rounds", "loss_pseudo_rounds",
                                  "offset_maps"))
    rating = RatingConfig(_number(r["half_life"], "rating.half_life", positive=True),
                          _number(r["ridge"], "rating.ridge", positive=True),
                          _number(r["lam_map"], "rating.lam_map", positive=True),
                          _number(r["win_pseudo_rounds"], "rating.win_pseudo_rounds", minimum=0),
                          _number(r["loss_pseudo_rounds"], "rating.loss_pseudo_rounds", minimum=0),
                          _names(r["offset_maps"], "rating.offset_maps", _MAP_NAME))

    e_fields = ("k", "k_map", "map_shrink", "init_slope", "init_unranked", "rank_ref", "mov", "new_team_k_boost",
                "k_new_n")
    e = _section(root, "elo", e_fields)
    elo = EloConfig(*(_number(e[name], f"elo.{name}") for name in e_fields))
    if not elo.k > 0 or not elo.rank_ref > 0 or not elo.k_new_n > 0 or not 0 <= elo.map_shrink < 1:
        raise ConfigurationError("elo.k, elo.rank_ref and elo.k_new_n must be positive and elo.map_shrink in [0, 1).")

    f = _section(root, "features", ("rank_snapshot", "unranked_rank", "map_win_prior_wins", "map_win_prior_maps",
                                    "veto_share_prior_count", "veto_share_prior_total", "active_pool_min_share",
                                    "active_pool_window_days"))
    features = FeaturesConfig(_rule(f["rank_snapshot"], "features.rank_snapshot"),
                              _number(f["unranked_rank"], "features.unranked_rank", positive=True),
                              _number(f["map_win_prior_wins"], "features.map_win_prior_wins", minimum=0),
                              _number(f["map_win_prior_maps"], "features.map_win_prior_maps", positive=True),
                              _number(f["veto_share_prior_count"], "features.veto_share_prior_count", minimum=0),
                              _number(f["veto_share_prior_total"], "features.veto_share_prior_total", positive=True),
                              _number(f["active_pool_min_share"], "features.active_pool_min_share", positive=True,
                                      maximum=1),
                              _integer(f["active_pool_window_days"], "features.active_pool_window_days", minimum=1))

    m = _section(root, "model", ("map_features", "pool_map_features", "map_free_features", "C", "train_start",
                                 "gauss_hermite_nodes"))
    model = ModelSettings(_names(m["map_features"], "model.map_features", _FEATURE_NAME),
                          _names(m["pool_map_features"], "model.pool_map_features", _FEATURE_NAME),
                          _names(m["map_free_features"], "model.map_free_features", _FEATURE_NAME),
                          _number(m["C"], "model.C", positive=True),
                          _day(m["train_start"], "model.train_start"),
                          _integer(m["gauss_hermite_nodes"], "model.gauss_hermite_nodes", minimum=1))

    s = _section(root, "sufficiency", ("min_n_eff", "min_lineup_strength_players"))
    sufficiency = SufficiencyThresholds(_number(s["min_n_eff"], "sufficiency.min_n_eff", minimum=0),
                                        _integer(s["min_lineup_strength_players"],
                                                 "sufficiency.min_lineup_strength_players", minimum=0))

    g = _section(root, "gates", ("max_data_age_days", "max_row_drop_share", "max_unknown_team_share",
                                 "max_missing_strength_share", "not_worse_tolerance"))
    gates = GatesConfig(_integer(g["max_data_age_days"], "gates.max_data_age_days", minimum=0),
                        _number(g["max_row_drop_share"], "gates.max_row_drop_share", minimum=0, maximum=1),
                        _number(g["max_unknown_team_share"], "gates.max_unknown_team_share", minimum=0, maximum=1),
                        _number(g["max_missing_strength_share"], "gates.max_missing_strength_share", minimum=0,
                                maximum=1),
                        _number(g["not_worse_tolerance"], "gates.not_worse_tolerance", minimum=0))

    st = _section(root, "store", ("endpoint", "bucket", "registry_directory", "retention_daily_days"))
    store = StoreConfig(_text(st["endpoint"], "store.endpoint", _URL), _text(st["bucket"], "store.bucket"),
                        _text(st["registry_directory"], "store.registry_directory"),
                        _integer(st["retention_daily_days"], "store.retention_daily_days", minimum=1))

    rill = _section(root, "rill", ("refresh_url",))
    refresh_url = _text(rill["refresh_url"], "rill.refresh_url", _URL)

    p = _section(root, "parity", ("extract_directory", "map_outcomes", "strength_directory", "strength_config_hash",
                                  "reference_directory", "cut", "rank_snapshot", "min_n_eff", "windows",
                                  "max_abs_prob_diff", "max_log_loss_diff"))
    windows_doc = _mapping(p["windows"], "parity.windows")
    _keys(windows_doc, "parity.windows", PARITY_WINDOWS)
    windows = {}
    for name in PARITY_WINDOWS:
        w = _mapping(windows_doc[name], f"parity.windows.{name}")
        _keys(w, f"parity.windows.{name}", ("start", "end"))
        window = ParityWindow(_day(w["start"], f"parity.windows.{name}.start"),
                              _day(w["end"], f"parity.windows.{name}.end"))
        if window.end < window.start:
            raise ConfigurationError(f"parity.windows.{name} ends before it starts.")
        windows[name] = window
    parity = ParityConfig(_text(p["extract_directory"], "parity.extract_directory"),
                          _text(p["map_outcomes"], "parity.map_outcomes"),
                          _text(p["strength_directory"], "parity.strength_directory"),
                          _text(p["strength_config_hash"], "parity.strength_config_hash", _SHA256),
                          _text(p["reference_directory"], "parity.reference_directory"),
                          _day(p["cut"], "parity.cut"), _rule(p["rank_snapshot"], "parity.rank_snapshot"),
                          _number(p["min_n_eff"], "parity.min_n_eff", minimum=0), windows,
                          _number(p["max_abs_prob_diff"], "parity.max_abs_prob_diff", positive=True),
                          _number(p["max_log_loss_diff"], "parity.max_log_loss_diff", positive=True))
    if any(window.end >= parity.cut for window in windows.values()):
        raise ConfigurationError("parity windows must end before parity.cut.")
    if any(window.start <= model.train_start for window in windows.values()):
        raise ConfigurationError("parity windows must start after model.train_start.")

    return MatchWinnerConfig(SCHEMA_VERSION, database, gold_prefix, duel, rating, elo, features, model, sufficiency,
                             gates, store, refresh_url, parity, Path(base_directory).resolve(), _normalised(root))


def load_config(path: str | Path) -> MatchWinnerConfig:
    """Read and validate the YAML file at ``path``."""
    path = Path(path)
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigurationError(f"cannot read {path}: {exc.strerror}") from exc
    except yaml.YAMLError as exc:
        raise ConfigurationError(f"{path} is not valid YAML: {exc}") from exc
    return parse_config(document, path.parent)
