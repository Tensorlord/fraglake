from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from pathlib import Path
from numbers import Integral
from typing import Any, Mapping

from .registry import COMPONENT_REGISTRY, METRIC_REGISTRY, MetricDefinition, validate_metric_registry


DEFAULT_PLAYER_STRENGTH_CONFIG_PATH = Path(__file__).resolve().with_name("config").joinpath("player_strength_v1.yaml")
_INTEGER_STRING_PATTERN = re.compile(r"^[+-]?\d+$")


class PlayerStrengthConfigError(ValueError):
    """Raised when player-strength rating config content is missing or invalid."""


@dataclass(frozen=True)
class DashboardScaleConfig:
    mu_multiplier: float
    mu_offset: float
    conservative_sigma_multiplier: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "mu_multiplier": self.mu_multiplier,
            "mu_offset": self.mu_offset,
            "conservative_sigma_multiplier": self.conservative_sigma_multiplier,
        }


@dataclass(frozen=True)
class ProvisionalThresholdsConfig:
    min_matches: int
    min_observations: int
    max_days_since_update: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "min_matches": self.min_matches,
            "min_observations": self.min_observations,
            "max_days_since_update": self.max_days_since_update,
        }


@dataclass(frozen=True)
class ComponentCorrelationConfig:
    """One (a, b) -> rho entry of the cross-component Pearson correlation matrix.

    Values feed the covariance-aware overall-sigma pooling in views.py
    (Sigma_ij = rho_ij * sigma_i * sigma_j).  These are render-time constants
    only: they are DELIBERATELY excluded from PlayerStrengthConfig.to_dict()
    so config_hash stays pinned at 550312aa (making rho/fill hash-tracked is a
    separate, signed-off task).
    """

    a: str
    b: str
    rho: float


@dataclass(frozen=True)
class MissingComponentFillConfig:
    """Missing-component prior fills (2x initial_sigma widening heuristic).

    kalman_sigma fills an absent component's sigma in Kalman units; the
    dashboard_uncertainty variant fills the dashboard-units block.  Like the
    correlations above, these are render-time constants excluded from the
    config_hash payload.
    """

    kalman_sigma: float
    dashboard_uncertainty: float


@dataclass(frozen=True)
class MetricConfig:
    metric_id: str
    component: str
    enabled: bool
    weight: float
    min_opportunities: int
    source_column: str
    direction: str
    default_opportunity_column: str
    requires_event_state: bool
    optional: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_id": self.metric_id,
            "component": self.component,
            "enabled": self.enabled,
            "weight": self.weight,
            "min_opportunities": self.min_opportunities,
            "source_column": self.source_column,
            "direction": self.direction,
            "default_opportunity_column": self.default_opportunity_column,
            "requires_event_state": self.requires_event_state,
            "optional": self.optional,
        }


@dataclass(frozen=True)
class ComponentConfig:
    component_id: str
    enabled: bool
    include_in_overall: bool
    overall_weight: float
    metrics: tuple[MetricConfig, ...]

    def enabled_metrics(self) -> tuple[MetricConfig, ...]:
        return tuple(metric for metric in self.metrics if metric.enabled)

    def to_dict(self) -> dict[str, Any]:
        return {
            "component_id": self.component_id,
            "enabled": self.enabled,
            "include_in_overall": self.include_in_overall,
            "overall_weight": self.overall_weight,
            "metrics": [metric.to_dict() for metric in sorted(self.metrics, key=lambda metric: metric.metric_id)],
        }


@dataclass(frozen=True)
class PlayerStrengthConfig:
    rating_version: str
    config_hash: str
    initial_mu: float
    initial_sigma: float
    max_sigma: float
    inactivity_drift_per_day: float
    z_clip: float
    dashboard_scale: DashboardScaleConfig
    provisional_thresholds: ProvisionalThresholdsConfig
    components: dict[str, ComponentConfig]
    # Render-time covariance constants (cross-component rho matrix + missing-
    # component fills).  These are REAL parsed config fields but are kept OUT of
    # to_dict() / the canonicalized hash payload on purpose, so moving the old
    # views.py module constants (_COMPONENT_RHO / _MISSING_*_FILL) into config
    # does NOT change config_hash (stays 550312aa).  Making them hash-tracked is
    # a separate, signed-off task.
    component_correlations: tuple[ComponentCorrelationConfig, ...]
    missing_component_fill: MissingComponentFillConfig
    source_config_path: str
    # gold_schema_version tags the gold-layer input schema used when building
    # the rating.  Including it in the canonicalized hash payload ensures that
    # ratings derived from different gold schemas get distinct config_hashes,
    # making the hash honestly reflect the input (not just the model params).
    # Set to "canonical_identity_2026_06" for the canonical gold that introduced
    # dim_players / dim_team and unified
    # player_canonical_name resolution via those dims.
    # NOTE: this field is hash METADATA only -- it does not affect any rating
    # math; it only changes the computed config_hash so different gold schemas
    # cannot silently share a hash.  Changing or clearing the YAML value changes
    # the computed hash (drift is caught by the rebuild-from-repo regression
    # test).  The pre-canonical-gold ratings used hash 19daee, which predates
    # this field existing in the to_dict() payload at all.
    gold_schema_version: str = ""

    def enabled_component_ids(self) -> tuple[str, ...]:
        return tuple(
            component_id
            for component_id in sorted(self.components)
            if self.components[component_id].enabled
        )

    def enabled_metric_ids(self) -> tuple[str, ...]:
        metric_ids: list[str] = []
        for component_id in sorted(self.components):
            metric_ids.extend(metric.metric_id for metric in self.components[component_id].enabled_metrics())
        return tuple(metric_ids)

    def to_dict(self, *, include_hash: bool = True) -> dict[str, Any]:
        payload = {
            "rating_version": self.rating_version,
            "gold_schema_version": self.gold_schema_version,
            "initial_mu": self.initial_mu,
            "initial_sigma": self.initial_sigma,
            "max_sigma": self.max_sigma,
            "inactivity_drift_per_day": self.inactivity_drift_per_day,
            "z_clip": self.z_clip,
            "dashboard_scale": self.dashboard_scale.to_dict(),
            "provisional_thresholds": self.provisional_thresholds.to_dict(),
            "components": {
                component_id: self.components[component_id].to_dict() for component_id in sorted(self.components)
            },
        }
        if include_hash:
            payload["config_hash"] = self.config_hash
        return payload


def _load_yaml_or_json(content: str, source: str) -> dict[str, Any]:
    try:
        import yaml  # type: ignore
    except ImportError:
        yaml = None

    parsed: Any
    if yaml is not None:
        parsed = yaml.safe_load(content)
    else:
        try:
            parsed = json.loads(content)
        except json.JSONDecodeError as exc:
            raise PlayerStrengthConfigError(
                "Missing dependency PyYAML and config is not JSON-compatible YAML. "
                f"Install pyyaml or use JSON-compatible YAML in {source}."
            ) from exc

    if parsed is None:
        return {}
    if not isinstance(parsed, dict):
        raise PlayerStrengthConfigError(f"Player-strength config must be a mapping/object: {source}")
    return parsed


def _parse_bool(value: Any, field_name: str) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        raise PlayerStrengthConfigError(f"{field_name} must be a boolean.")
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    raise PlayerStrengthConfigError(f"{field_name} must be a boolean.")


def _require_mapping(value: Any, field_name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise PlayerStrengthConfigError(f"{field_name} must be a mapping/object.")
    return value


def _reject_unknown_keys(payload: Mapping[str, Any], allowed_keys: set[str], field_name: str) -> None:
    unexpected = sorted(str(key) for key in payload.keys() if str(key) not in allowed_keys)
    if unexpected:
        raise PlayerStrengthConfigError(f"{field_name} contains unexpected keys: {unexpected}")


def _required_text(value: Any, field_name: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise PlayerStrengthConfigError(f"{field_name} must be set.")
    return text


def _positive_float(value: Any, field_name: str, *, allow_zero: bool = False) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise PlayerStrengthConfigError(f"{field_name} must be a number.") from exc
    if allow_zero:
        if parsed < 0:
            raise PlayerStrengthConfigError(f"{field_name} must be zero or positive.")
    elif parsed <= 0:
        raise PlayerStrengthConfigError(f"{field_name} must be positive.")
    return parsed


def _finite_float(value: Any, field_name: str) -> float:
    """Parse a finite float (may be negative or zero, e.g. a Pearson rho)."""
    if isinstance(value, bool):
        raise PlayerStrengthConfigError(f"{field_name} must be a number.")
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise PlayerStrengthConfigError(f"{field_name} must be a number.") from exc
    if parsed != parsed or parsed in (float("inf"), float("-inf")):
        raise PlayerStrengthConfigError(f"{field_name} must be a finite number.")
    return parsed


def _int_threshold(value: Any, field_name: str) -> int:
    if isinstance(value, bool):
        raise PlayerStrengthConfigError(f"{field_name} must be an integer.")

    if isinstance(value, Integral):
        parsed = int(value)
    elif isinstance(value, str):
        normalized = value.strip()
        if not _INTEGER_STRING_PATTERN.fullmatch(normalized):
            raise PlayerStrengthConfigError(f"{field_name} must be an integer.")
        parsed = int(normalized)
    else:
        try:
            normalized_decimal = Decimal(str(value))
        except (InvalidOperation, ValueError) as exc:
            raise PlayerStrengthConfigError(f"{field_name} must be an integer.") from exc
        if normalized_decimal != normalized_decimal.to_integral_value():
            raise PlayerStrengthConfigError(f"{field_name} must be an integer.")
        parsed = int(normalized_decimal)
    if parsed <= 0:
        raise PlayerStrengthConfigError(f"{field_name} must be positive.")
    return parsed


def _metric_from_payload(
    *,
    component_id: str,
    metric_id: str,
    metric_payload: Mapping[str, Any],
    metric_registry: Mapping[str, MetricDefinition],
) -> MetricConfig:
    _reject_unknown_keys(
        metric_payload,
        {"enabled", "weight", "min_opportunities"},
        f"components.{component_id}.metrics.{metric_id}",
    )
    if metric_id not in metric_registry:
        raise PlayerStrengthConfigError(f"Unknown metric '{metric_id}' configured under component '{component_id}'.")
    metric_definition = metric_registry[metric_id]
    if metric_definition.component != component_id:
        raise PlayerStrengthConfigError(
            f"Metric '{metric_id}' belongs to component '{metric_definition.component}', not '{component_id}'."
        )

    enabled = _parse_bool(metric_payload.get("enabled"), f"components.{component_id}.metrics.{metric_id}.enabled")
    weight = _positive_float(
        metric_payload.get("weight"),
        f"components.{component_id}.metrics.{metric_id}.weight",
        allow_zero=not enabled,
    )
    min_opportunities = _int_threshold(
        metric_payload.get("min_opportunities"),
        f"components.{component_id}.metrics.{metric_id}.min_opportunities",
    )

    if not enabled and weight != 0:
        raise PlayerStrengthConfigError(
            f"Disabled metric '{metric_id}' must have weight 0.0 so enabled-weight sums stay explicit."
        )

    return MetricConfig(
        metric_id=metric_id,
        component=component_id,
        enabled=enabled,
        weight=weight,
        min_opportunities=min_opportunities,
        source_column=metric_definition.source_column,
        direction=metric_definition.direction,
        default_opportunity_column=metric_definition.default_opportunity_column,
        requires_event_state=metric_definition.requires_event_state,
        optional=metric_definition.optional,
    )


def _component_from_payload(
    *,
    component_id: str,
    component_payload: Mapping[str, Any],
    metric_registry: Mapping[str, MetricDefinition],
) -> ComponentConfig:
    _reject_unknown_keys(
        component_payload,
        {"enabled", "include_in_overall", "overall_weight", "metrics"},
        f"components.{component_id}",
    )
    if component_id not in COMPONENT_REGISTRY:
        raise PlayerStrengthConfigError(f"Unknown component '{component_id}' configured in player-strength config.")

    enabled = _parse_bool(component_payload.get("enabled"), f"components.{component_id}.enabled")
    include_in_overall = _parse_bool(
        component_payload.get("include_in_overall"),
        f"components.{component_id}.include_in_overall",
    )
    overall_weight = _positive_float(
        component_payload.get("overall_weight"),
        f"components.{component_id}.overall_weight",
        allow_zero=not include_in_overall,
    )
    if not include_in_overall and overall_weight != 0:
        raise PlayerStrengthConfigError(
            f"Component '{component_id}' is excluded from overall, so overall_weight must be 0.0."
        )

    raw_metrics = _require_mapping(component_payload.get("metrics"), f"components.{component_id}.metrics")
    if not raw_metrics:
        raise PlayerStrengthConfigError(f"Component '{component_id}' must define at least one metric.")

    metrics = tuple(
        _metric_from_payload(
            component_id=component_id,
            metric_id=metric_id,
            metric_payload=_require_mapping(metric_payload, f"components.{component_id}.metrics.{metric_id}"),
            metric_registry=metric_registry,
        )
        for metric_id, metric_payload in sorted(raw_metrics.items())
    )

    enabled_metrics = tuple(metric for metric in metrics if metric.enabled)
    if enabled and not enabled_metrics:
        raise PlayerStrengthConfigError(f"Enabled component '{component_id}' must have at least one enabled metric.")

    enabled_metric_weight_sum = sum(metric.weight for metric in enabled_metrics)
    if enabled and abs(enabled_metric_weight_sum - 1.0) > 1e-9:
        raise PlayerStrengthConfigError(
            f"Enabled metric weights for component '{component_id}' must sum to 1.0; "
            f"got {enabled_metric_weight_sum:.12f}."
        )

    return ComponentConfig(
        component_id=component_id,
        enabled=enabled,
        include_in_overall=include_in_overall,
        overall_weight=overall_weight,
        metrics=metrics,
    )


def _dashboard_scale_from_payload(payload: Mapping[str, Any]) -> DashboardScaleConfig:
    _reject_unknown_keys(
        payload,
        {"mu_multiplier", "mu_offset", "conservative_sigma_multiplier"},
        "dashboard_scale",
    )
    return DashboardScaleConfig(
        mu_multiplier=_positive_float(payload.get("mu_multiplier"), "dashboard_scale.mu_multiplier"),
        mu_offset=float(payload.get("mu_offset", 0.0)),
        conservative_sigma_multiplier=_positive_float(
            payload.get("conservative_sigma_multiplier"),
            "dashboard_scale.conservative_sigma_multiplier",
        ),
    )


def _provisional_thresholds_from_payload(payload: Mapping[str, Any]) -> ProvisionalThresholdsConfig:
    _reject_unknown_keys(
        payload,
        {"min_matches", "min_observations", "max_days_since_update"},
        "provisional_thresholds",
    )
    return ProvisionalThresholdsConfig(
        min_matches=_int_threshold(payload.get("min_matches"), "provisional_thresholds.min_matches"),
        min_observations=_int_threshold(
            payload.get("min_observations"),
            "provisional_thresholds.min_observations",
        ),
        max_days_since_update=_int_threshold(
            payload.get("max_days_since_update"),
            "provisional_thresholds.max_days_since_update",
        ),
    )


def _component_correlations_from_payload(payload: Any) -> tuple[ComponentCorrelationConfig, ...]:
    if not isinstance(payload, (list, tuple)):
        raise PlayerStrengthConfigError(
            "component_correlations must be a list of {a, b, rho} entries."
        )
    if not payload:
        raise PlayerStrengthConfigError("component_correlations must define at least one entry.")

    entries: list[ComponentCorrelationConfig] = []
    seen: set[frozenset[str]] = set()
    for index, entry in enumerate(payload):
        field_name = f"component_correlations[{index}]"
        entry_map = _require_mapping(entry, field_name)
        _reject_unknown_keys(entry_map, {"a", "b", "rho"}, field_name)
        a = _required_text(entry_map.get("a"), f"{field_name}.a")
        b = _required_text(entry_map.get("b"), f"{field_name}.b")
        for label, component_id in (("a", a), ("b", b)):
            if component_id not in COMPONENT_REGISTRY:
                raise PlayerStrengthConfigError(
                    f"{field_name}.{label} references unknown component '{component_id}'."
                )
        if a == b:
            raise PlayerStrengthConfigError(
                f"{field_name} must correlate two distinct components; got '{a}' twice."
            )
        pair = frozenset((a, b))
        if pair in seen:
            raise PlayerStrengthConfigError(
                f"{field_name} duplicates the correlation pair {sorted(pair)}."
            )
        seen.add(pair)
        rho = _finite_float(entry_map.get("rho"), f"{field_name}.rho")
        entries.append(ComponentCorrelationConfig(a=a, b=b, rho=rho))
    return tuple(entries)


def _missing_component_fill_from_payload(payload: Mapping[str, Any]) -> MissingComponentFillConfig:
    _reject_unknown_keys(
        payload,
        {"kalman_sigma", "dashboard_uncertainty"},
        "missing_component_fill",
    )
    return MissingComponentFillConfig(
        kalman_sigma=_positive_float(
            payload.get("kalman_sigma"),
            "missing_component_fill.kalman_sigma",
        ),
        dashboard_uncertainty=_positive_float(
            payload.get("dashboard_uncertainty"),
            "missing_component_fill.dashboard_uncertainty",
        ),
    )


def canonicalize_player_strength_config(config: PlayerStrengthConfig) -> str:
    return json.dumps(config.to_dict(include_hash=False), sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def player_strength_config_hash(config: PlayerStrengthConfig) -> str:
    return hashlib.sha256(canonicalize_player_strength_config(config).encode("utf-8")).hexdigest()


def load_player_strength_config(
    config_path: str | Path | None = None,
    *,
    metric_registry: Mapping[str, MetricDefinition] | None = None,
) -> PlayerStrengthConfig:
    cfg_path = Path(config_path) if config_path is not None else DEFAULT_PLAYER_STRENGTH_CONFIG_PATH
    if not cfg_path.exists():
        raise PlayerStrengthConfigError(f"Player-strength config file not found: {cfg_path}")
    parsed = _load_yaml_or_json(cfg_path.read_text(encoding="utf-8"), str(cfg_path))
    return load_player_strength_config_from_mapping(
        parsed,
        source=str(cfg_path.resolve()),
        metric_registry=metric_registry,
    )


def load_player_strength_config_from_mapping(
    payload: Mapping[str, Any],
    *,
    source: str = "<memory>",
    metric_registry: Mapping[str, MetricDefinition] | None = None,
) -> PlayerStrengthConfig:
    registry = dict(METRIC_REGISTRY if metric_registry is None else metric_registry)
    validate_metric_registry(metric_registry=registry)
    _reject_unknown_keys(
        payload,
        {
            "rating_version",
            "gold_schema_version",
            "config_hash",
            "initial_mu",
            "initial_sigma",
            "max_sigma",
            "inactivity_drift_per_day",
            "z_clip",
            "dashboard_scale",
            "provisional_thresholds",
            "component_correlations",
            "missing_component_fill",
            "components",
        },
        "config",
    )

    rating_version = _required_text(payload.get("rating_version"), "rating_version")
    gold_schema_version = str(payload.get("gold_schema_version") or "").strip()
    initial_mu = _positive_float(payload.get("initial_mu"), "initial_mu")
    initial_sigma = _positive_float(payload.get("initial_sigma"), "initial_sigma")
    max_sigma = _positive_float(payload.get("max_sigma"), "max_sigma")
    inactivity_drift_per_day = _positive_float(
        payload.get("inactivity_drift_per_day"),
        "inactivity_drift_per_day",
    )
    z_clip = _positive_float(payload.get("z_clip"), "z_clip")
    if max_sigma < initial_sigma:
        raise PlayerStrengthConfigError("max_sigma must be greater than or equal to initial_sigma.")

    dashboard_scale = _dashboard_scale_from_payload(
        _require_mapping(payload.get("dashboard_scale"), "dashboard_scale")
    )
    provisional_thresholds = _provisional_thresholds_from_payload(
        _require_mapping(payload.get("provisional_thresholds"), "provisional_thresholds")
    )
    component_correlations = _component_correlations_from_payload(payload.get("component_correlations"))
    missing_component_fill = _missing_component_fill_from_payload(
        _require_mapping(payload.get("missing_component_fill"), "missing_component_fill")
    )

    raw_components = _require_mapping(payload.get("components"), "components")
    if not raw_components:
        raise PlayerStrengthConfigError("components must define at least one component.")

    components = {
        component_id: _component_from_payload(
            component_id=component_id,
            component_payload=_require_mapping(component_payload, f"components.{component_id}"),
            metric_registry=registry,
        )
        for component_id, component_payload in sorted(raw_components.items())
    }

    overall_enabled_weights = [
        component.overall_weight
        for component in components.values()
        if component.enabled and component.include_in_overall
    ]
    overall_weight_sum = sum(overall_enabled_weights)
    if abs(overall_weight_sum - 1.0) > 1e-9:
        raise PlayerStrengthConfigError(
            f"Enabled overall component weights must sum to 1.0; got {overall_weight_sum:.12f}."
        )

    config = PlayerStrengthConfig(
        rating_version=rating_version,
        config_hash="",
        initial_mu=initial_mu,
        initial_sigma=initial_sigma,
        max_sigma=max_sigma,
        inactivity_drift_per_day=inactivity_drift_per_day,
        z_clip=z_clip,
        dashboard_scale=dashboard_scale,
        provisional_thresholds=provisional_thresholds,
        components=components,
        component_correlations=component_correlations,
        missing_component_fill=missing_component_fill,
        source_config_path=source,
        gold_schema_version=gold_schema_version,
    )
    config_hash = player_strength_config_hash(config)
    provided_config_hash = str(payload.get("config_hash", "") or "").strip()
    if provided_config_hash and provided_config_hash != config_hash:
        raise PlayerStrengthConfigError(
            f"config_hash does not match normalized config payload: expected {config_hash}, got {provided_config_hash}."
        )
    final_config = replace(config, config_hash=config_hash)
    if not final_config.config_hash:
        raise PlayerStrengthConfigError("config_hash must be present after config normalization.")
    return final_config
