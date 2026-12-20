"""Configuration of the ground-truth replay.

Every value that differs per environment or that the user tunes between runs (source locations,
thresholds, runtime limits) is read from the YAML file; this module only loads, validates and
hands the values out. It holds no defaults and no secrets. Object storage is not configured here:
a silver source on the lake is a bucket-relative ``silver.lake_prefix``, and the connection comes
from ``cs_platform_common.lake_access`` (the ``OVH_S3_*`` contract of docs/development.md#configuration-and-secrets).
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Optional, Tuple

import yaml

SILVER_FORMATS = ("delta", "parquet")
_ENV_REFERENCE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


class ConfigError(ValueError):
    """The configuration file is missing a value or holds an invalid one."""


@dataclass(frozen=True)
class SilverSource:
    """Exactly one of ``base_uri`` (a local directory) and ``lake_prefix`` (a prefix in the lake bucket)."""

    base_uri: Optional[str]
    lake_prefix: Optional[str]
    format: str


@dataclass(frozen=True)
class HltvSource:
    player_map_performances: str
    matches: str
    steam_identities: Optional[str]


@dataclass(frozen=True)
class Thresholds:
    both_exact_pct_min: float
    backup_restore_both_exact_pct_min: float
    undocumented_tally_mismatch_maps_max: int
    empty_round_maps_max: int
    prelive_row_maps_max: int
    partition_out_of_range_maps_max: int
    team_id_outside_match_maps_max: int
    team_id_on_both_sides_maps_max: int
    multiple_team_ids_per_side_maps_max: int


@dataclass(frozen=True)
class Runtime:
    threads: int
    memory_limit: str
    temp_directory: str


@dataclass(frozen=True)
class ReplayConfig:
    silver: SilverSource
    hltv: HltvSource
    tally_exceptions_file: Optional[str]
    prelive_check_tables: Tuple[str, ...]
    thresholds: Thresholds
    runtime: Runtime
    max_listed_maps: int


def _expand_env(value: Any, env: Mapping[str, str]) -> Any:
    if isinstance(value, str):

        def replace(match: "re.Match[str]") -> str:
            name = match.group(1)
            if name not in env or env[name] == "":
                raise ConfigError(f"environment variable {name} referenced by the configuration is not set")
            return env[name]

        return _ENV_REFERENCE.sub(replace, value)
    if isinstance(value, dict):
        return {key: _expand_env(item, env) for key, item in value.items()}
    if isinstance(value, list):
        return [_expand_env(item, env) for item in value]
    return value


def _section(raw: Mapping[str, Any], name: str) -> Mapping[str, Any]:
    section = raw.get(name)
    if not isinstance(section, dict):
        raise ConfigError(f"configuration section '{name}' is missing or is not a mapping")
    return section


def _required(section: Mapping[str, Any], section_name: str, key: str) -> Any:
    if key not in section or section[key] is None:
        raise ConfigError(f"configuration value '{section_name}.{key}' is required")
    return section[key]


def _text(section: Mapping[str, Any], section_name: str, key: str) -> str:
    value = _required(section, section_name, key)
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"configuration value '{section_name}.{key}' must be a non-empty string")
    return value


def _optional_text(section: Mapping[str, Any], section_name: str, key: str) -> Optional[str]:
    if key not in section:
        raise ConfigError(f"configuration value '{section_name}.{key}' must be present (use null when unused)")
    value = section[key]
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"configuration value '{section_name}.{key}' must be null or a non-empty string")
    return value


def _number(section: Mapping[str, Any], section_name: str, key: str, *, integer: bool) -> Any:
    value = _required(section, section_name, key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"configuration value '{section_name}.{key}' must be a number")
    if integer:
        if int(value) != value or value < 0:
            raise ConfigError(f"configuration value '{section_name}.{key}' must be a non-negative integer")
        return int(value)
    if not 0 <= value <= 100:
        raise ConfigError(f"configuration value '{section_name}.{key}' must be a percentage between 0 and 100")
    return float(value)


def parse_config(raw: Mapping[str, Any], env: Optional[Mapping[str, str]] = None) -> ReplayConfig:
    """Validate a configuration mapping (already parsed from YAML) and return it typed."""

    if not isinstance(raw, dict):
        raise ConfigError("configuration must be a mapping")
    expanded = _expand_env(raw, os.environ if env is None else env)

    if "s3" in expanded:
        raise ConfigError(
            "the 's3' section is no longer supported: object storage comes from lake_access; "
            "set silver.lake_prefix for a silver source in the lake"
        )

    silver_raw = _section(expanded, "silver")
    base_uri = _optional_text(silver_raw, "silver", "base_uri")
    lake_prefix = _optional_text(silver_raw, "silver", "lake_prefix")
    if (base_uri is None) == (lake_prefix is None):
        raise ConfigError("exactly one of silver.base_uri (local directory) and silver.lake_prefix must be set")
    if base_uri is not None and "://" in base_uri:
        raise ConfigError("silver.base_uri must be a local directory; use silver.lake_prefix for the lake")
    silver = SilverSource(
        base_uri=None if base_uri is None else base_uri.rstrip("/"),
        lake_prefix=None if lake_prefix is None else lake_prefix.strip("/"),
        format=_text(silver_raw, "silver", "format"),
    )
    if silver.format not in SILVER_FORMATS:
        raise ConfigError(f"silver.format must be one of {SILVER_FORMATS}, got '{silver.format}'")

    hltv_raw = _section(expanded, "hltv")
    hltv = HltvSource(
        player_map_performances=_text(hltv_raw, "hltv", "player_map_performances"),
        matches=_text(hltv_raw, "hltv", "matches"),
        steam_identities=_optional_text(hltv_raw, "hltv", "steam_identities"),
    )
    for name in ("player_map_performances", "matches", "steam_identities"):
        location = getattr(hltv, name)
        if location is not None and "://" in location:
            raise ConfigError(f"hltv.{name} must be a local export file, got '{location}'")

    tables = expanded.get("prelive_check_tables")
    if not isinstance(tables, list) or not tables or not all(isinstance(t, str) and t for t in tables):
        raise ConfigError("configuration value 'prelive_check_tables' must be a non-empty list of table names")

    thresholds_raw = _section(expanded, "thresholds")
    thresholds = Thresholds(
        both_exact_pct_min=_number(thresholds_raw, "thresholds", "both_exact_pct_min", integer=False),
        backup_restore_both_exact_pct_min=_number(
            thresholds_raw, "thresholds", "backup_restore_both_exact_pct_min", integer=False
        ),
        undocumented_tally_mismatch_maps_max=_number(
            thresholds_raw, "thresholds", "undocumented_tally_mismatch_maps_max", integer=True
        ),
        empty_round_maps_max=_number(thresholds_raw, "thresholds", "empty_round_maps_max", integer=True),
        prelive_row_maps_max=_number(thresholds_raw, "thresholds", "prelive_row_maps_max", integer=True),
        partition_out_of_range_maps_max=_number(
            thresholds_raw, "thresholds", "partition_out_of_range_maps_max", integer=True
        ),
        team_id_outside_match_maps_max=_number(
            thresholds_raw, "thresholds", "team_id_outside_match_maps_max", integer=True
        ),
        team_id_on_both_sides_maps_max=_number(
            thresholds_raw, "thresholds", "team_id_on_both_sides_maps_max", integer=True
        ),
        multiple_team_ids_per_side_maps_max=_number(
            thresholds_raw, "thresholds", "multiple_team_ids_per_side_maps_max", integer=True
        ),
    )

    runtime_raw = _section(expanded, "runtime")
    runtime = Runtime(
        threads=_number(runtime_raw, "runtime", "threads", integer=True),
        memory_limit=_text(runtime_raw, "runtime", "memory_limit"),
        temp_directory=_text(runtime_raw, "runtime", "temp_directory"),
    )
    if runtime.threads < 1:
        raise ConfigError("runtime.threads must be at least 1")

    report_raw = _section(expanded, "report")
    return ReplayConfig(
        silver=silver,
        hltv=hltv,
        tally_exceptions_file=_optional_text(expanded, "<root>", "tally_exceptions_file"),
        prelive_check_tables=tuple(tables),
        thresholds=thresholds,
        runtime=runtime,
        max_listed_maps=_number(report_raw, "report", "max_listed_maps", integer=True),
    )


def load_config(path: str, env: Optional[Mapping[str, str]] = None) -> ReplayConfig:
    """Read and validate the YAML configuration at ``path``."""

    config_path = Path(path)
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if isinstance(raw, dict) and isinstance(raw.get("tally_exceptions_file"), str):
        # A relative exceptions file sits next to the configuration file, not next to the caller.
        exceptions = Path(raw["tally_exceptions_file"])
        if not exceptions.is_absolute():
            raw["tally_exceptions_file"] = str((config_path.resolve().parent / exceptions))
    return parse_config(raw, env)
