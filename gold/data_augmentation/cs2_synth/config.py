from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
import json
from typing import Any, Mapping


IDENTITY_MODES = ("fictitious", "conditioned")
OUTPUT_FORMATS = ("parquet",)


class ConfigError(ValueError):
    """Raised when synthetic generator configuration is invalid."""


@dataclass(frozen=True)
class SoftRuleConfig:
    enabled: bool = True
    default_tolerance: float = 0.25
    fail_on_drift: bool = False
    tolerance_overrides: Mapping[str, float] = field(default_factory=dict)

    def validated(self) -> "SoftRuleConfig":
        if self.default_tolerance < 0:
            raise ConfigError("soft_rules.default_tolerance must be nonnegative.")
        for key, value in self.tolerance_overrides.items():
            if not isinstance(key, str) or not key.strip():
                raise ConfigError("soft_rules.tolerance_overrides keys must be non-empty strings.")
            if float(value) < 0:
                raise ConfigError(
                    f"soft_rules.tolerance_overrides[{key!r}] must be nonnegative."
                )
        return self

    def tolerance_for(self, table: str, metric: str) -> float:
        keys = (
            f"{table}.{metric}",
            metric,
            table,
            "*",
        )
        for key in keys:
            if key in self.tolerance_overrides:
                return float(self.tolerance_overrides[key])
        return float(self.default_tolerance)


@dataclass(frozen=True)
class RareCaseConfig:
    clutch_multiplier: float = 1.0
    eco_win_multiplier: float = 1.0
    defuse_multiplier: float = 1.0
    opening_duel_multiplier: float = 1.0
    multikill_multiplier: float = 1.0
    late_trade_multiplier: float = 1.0
    overtime_multiplier: float = 1.0

    def validated(self) -> "RareCaseConfig":
        for field_name, value in asdict(self).items():
            if float(value) < 0:
                raise ConfigError(f"rare_cases.{field_name} must be nonnegative.")
            if float(value) > 25:
                raise ConfigError(f"rare_cases.{field_name} must be <= 25.")
        return self


@dataclass(frozen=True)
class SyntheticConfig:
    catalog: str = "main"
    schema: str = "gold"
    matches: int = 1000
    seed: int = 42
    identity_mode: str = "fictitious"
    out: Path = Path("data/synthetic/gold")
    output_format: str = "parquet"
    profile_path: Path | None = None
    report_only: bool = False
    generate_silver: bool = False
    preserve_real_ids: bool = False
    soft_rules: SoftRuleConfig = field(default_factory=SoftRuleConfig)
    rare_cases: RareCaseConfig = field(default_factory=RareCaseConfig)

    def validated(self) -> "SyntheticConfig":
        if not self.catalog.strip():
            raise ConfigError("catalog must be a non-empty string.")
        if not self.schema.strip():
            raise ConfigError("schema must be a non-empty string.")
        if self.matches <= 0:
            raise ConfigError("matches must be greater than zero.")
        if self.identity_mode not in IDENTITY_MODES:
            raise ConfigError(
                f"identity_mode must be one of: {', '.join(IDENTITY_MODES)}."
            )
        if self.output_format not in OUTPUT_FORMATS:
            raise ConfigError(
                f"output_format must be one of: {', '.join(OUTPUT_FORMATS)}."
            )
        if self.generate_silver:
            raise ConfigError("silver generation is not supported in v1.")
        if self.preserve_real_ids and self.identity_mode != "conditioned":
            raise ConfigError("preserve_real_ids is only meaningful for conditioned mode.")
        self.soft_rules.validated()
        self.rare_cases.validated()
        return self

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["out"] = str(self.out)
        payload["profile_path"] = (
            None if self.profile_path is None else str(self.profile_path)
        )
        payload["format"] = payload.pop("output_format")
        return payload

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "SyntheticConfig":
        values = dict(raw)
        if "format" in values and "output_format" not in values:
            values["output_format"] = values.pop("format")
        if "out" in values:
            values["out"] = Path(_as_non_empty_string(values["out"], "out"))
        if "profile_path" in values and values["profile_path"] is not None:
            values["profile_path"] = Path(
                _as_non_empty_string(values["profile_path"], "profile_path")
            )
        if "soft_rules" in values:
            values["soft_rules"] = _soft_rule_config(values["soft_rules"])
        if "rare_cases" in values:
            values["rare_cases"] = _rare_case_config(values["rare_cases"])
        known = set(cls.__dataclass_fields__)
        unknown = sorted(set(values) - known)
        if unknown:
            raise ConfigError(f"Unsupported config field(s): {', '.join(unknown)}.")
        config = cls(**values)
        return config.validated()


def load_config(path: str | Path | None) -> SyntheticConfig:
    if path is None:
        return SyntheticConfig().validated()

    config_path = Path(path)
    if not config_path.exists():
        raise ConfigError(f"Config path does not exist: {config_path}")

    suffix = config_path.suffix.lower()
    with config_path.open("r", encoding="utf-8-sig") as handle:
        if suffix == ".json":
            try:
                raw = json.load(handle)
            except json.JSONDecodeError as exc:
                raise ConfigError(f"Invalid JSON config: {exc}") from exc
        elif suffix in {".yaml", ".yml"}:
            try:
                import yaml  # type: ignore
            except ImportError as exc:
                raise ConfigError("YAML config requires PyYAML.") from exc
            try:
                raw = yaml.safe_load(handle)
            except yaml.YAMLError as exc:
                raise ConfigError(f"Invalid YAML config: {exc}") from exc
        else:
            raise ConfigError("Config files must be .json, .yaml, or .yml.")

    if not isinstance(raw, Mapping):
        raise ConfigError("Top-level config must be a mapping/object.")
    return SyntheticConfig.from_mapping(raw)


def merge_cli_overrides(
    config: SyntheticConfig,
    *,
    catalog: str | None = None,
    schema: str | None = None,
    matches: int | None = None,
    seed: int | None = None,
    identity_mode: str | None = None,
    out: str | Path | None = None,
    output_format: str | None = None,
    profile_path: str | Path | None = None,
    report_only: bool | None = None,
) -> SyntheticConfig:
    updates: dict[str, Any] = {}
    if catalog is not None:
        updates["catalog"] = _as_non_empty_string(catalog, "catalog")
    if schema is not None:
        updates["schema"] = _as_non_empty_string(schema, "schema")
    if matches is not None:
        updates["matches"] = matches
    if seed is not None:
        updates["seed"] = seed
    if identity_mode is not None:
        updates["identity_mode"] = identity_mode
    if out is not None:
        updates["out"] = Path(out)
    if output_format is not None:
        updates["output_format"] = output_format
    if profile_path is not None:
        updates["profile_path"] = Path(profile_path)
    if report_only is not None:
        updates["report_only"] = report_only
    return replace(config, **updates).validated()


def _as_non_empty_string(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{field_name} must be a non-empty string.")
    return value.strip()


def _soft_rule_config(value: Any) -> SoftRuleConfig:
    if isinstance(value, SoftRuleConfig):
        return value.validated()
    if not isinstance(value, Mapping):
        raise ConfigError("soft_rules must be a mapping/object.")
    raw = dict(value)
    known = set(SoftRuleConfig.__dataclass_fields__)
    unknown = sorted(set(raw) - known)
    if unknown:
        raise ConfigError(f"Unsupported soft_rules field(s): {', '.join(unknown)}.")
    overrides = raw.get("tolerance_overrides", {})
    if overrides is None:
        overrides = {}
    if not isinstance(overrides, Mapping):
        raise ConfigError("soft_rules.tolerance_overrides must be a mapping/object.")
    raw["tolerance_overrides"] = {
        str(key): float(value) for key, value in overrides.items()
    }
    return SoftRuleConfig(**raw).validated()


def _rare_case_config(value: Any) -> RareCaseConfig:
    if isinstance(value, RareCaseConfig):
        return value.validated()
    if not isinstance(value, Mapping):
        raise ConfigError("rare_cases must be a mapping/object.")
    raw = dict(value)
    known = set(RareCaseConfig.__dataclass_fields__)
    unknown = sorted(set(raw) - known)
    if unknown:
        raise ConfigError(f"Unsupported rare_cases field(s): {', '.join(unknown)}.")
    return RareCaseConfig(**raw).validated()
