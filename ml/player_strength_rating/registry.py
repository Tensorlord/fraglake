from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


ALLOWED_METRIC_DIRECTIONS = frozenset(("higher_is_better", "lower_is_better"))


@dataclass(frozen=True)
class ComponentDefinition:
    component_id: str
    display_name: str
    include_in_overall_by_default: bool
    optional: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "component_id": self.component_id,
            "display_name": self.display_name,
            "include_in_overall_by_default": self.include_in_overall_by_default,
            "optional": self.optional,
        }


@dataclass(frozen=True)
class MetricDefinition:
    metric_id: str
    component: str
    source_column: str
    direction: str
    default_opportunity_column: str
    requires_event_state: bool
    optional: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_id": self.metric_id,
            "component": self.component,
            "source_column": self.source_column,
            "direction": self.direction,
            "default_opportunity_column": self.default_opportunity_column,
            "requires_event_state": self.requires_event_state,
            "optional": self.optional,
        }


COMPONENT_REGISTRY: dict[str, ComponentDefinition] = {
    "combat": ComponentDefinition(
        component_id="combat",
        display_name="Combat",
        include_in_overall_by_default=True,
    ),
    "opening": ComponentDefinition(
        component_id="opening",
        display_name="Opening",
        include_in_overall_by_default=True,
    ),
    "trading": ComponentDefinition(
        component_id="trading",
        display_name="Trading",
        include_in_overall_by_default=True,
    ),
    "utility": ComponentDefinition(
        component_id="utility",
        display_name="Utility",
        include_in_overall_by_default=True,
    ),
    "clutch": ComponentDefinition(
        component_id="clutch",
        display_name="Clutch",
        include_in_overall_by_default=True,
    ),
    "sniping": ComponentDefinition(
        component_id="sniping",
        display_name="Sniping",
        include_in_overall_by_default=False,
        optional=True,
    ),
}


METRIC_REGISTRY: dict[str, MetricDefinition] = {
    "kills_per_round": MetricDefinition(
        metric_id="kills_per_round",
        component="combat",
        source_column="kills_per_round",
        direction="higher_is_better",
        default_opportunity_column="rounds_played",
        requires_event_state=False,
    ),
    "damage_per_round": MetricDefinition(
        metric_id="damage_per_round",
        component="combat",
        source_column="damage_per_round",
        direction="higher_is_better",
        default_opportunity_column="rounds_played",
        requires_event_state=False,
    ),
    "survival_rate": MetricDefinition(
        metric_id="survival_rate",
        component="combat",
        source_column="survival_rate",
        direction="higher_is_better",
        default_opportunity_column="rounds_played",
        requires_event_state=False,
    ),
    "opening_kill_rate": MetricDefinition(
        metric_id="opening_kill_rate",
        component="opening",
        source_column="opening_kill_rate",
        direction="higher_is_better",
        default_opportunity_column="opening_duel_opportunities",
        requires_event_state=False,
    ),
    "opening_death_rate": MetricDefinition(
        metric_id="opening_death_rate",
        component="opening",
        source_column="opening_death_rate",
        direction="lower_is_better",
        default_opportunity_column="opening_duel_opportunities",
        requires_event_state=False,
    ),
    "trade_kill_conversion_rate": MetricDefinition(
        metric_id="trade_kill_conversion_rate",
        component="trading",
        source_column="trade_kill_conversion_rate",
        direction="higher_is_better",
        default_opportunity_column="trade_kill_opportunities",
        requires_event_state=False,
    ),
    "traded_death_rate": MetricDefinition(
        metric_id="traded_death_rate",
        component="trading",
        source_column="traded_death_rate",
        direction="lower_is_better",
        default_opportunity_column="trade_death_opportunities",
        requires_event_state=False,
    ),
    "flash_assists_per_round": MetricDefinition(
        metric_id="flash_assists_per_round",
        component="utility",
        source_column="flash_assists_per_round",
        direction="higher_is_better",
        default_opportunity_column="utility_opportunities",
        requires_event_state=True,
    ),
    "utility_damage_per_round": MetricDefinition(
        metric_id="utility_damage_per_round",
        component="utility",
        source_column="utility_damage_per_round",
        direction="higher_is_better",
        default_opportunity_column="utility_opportunities",
        requires_event_state=True,
    ),
    "clutch_win_rate": MetricDefinition(
        metric_id="clutch_win_rate",
        component="clutch",
        source_column="clutch_win_rate",
        direction="higher_is_better",
        default_opportunity_column="clutch_opportunities",
        requires_event_state=False,
    ),
    "multikill_conversion_rate": MetricDefinition(
        metric_id="multikill_conversion_rate",
        component="clutch",
        source_column="multikill_conversion_rate",
        direction="higher_is_better",
        default_opportunity_column="multikill_opportunities",
        requires_event_state=False,
    ),
    "awp_kill_share": MetricDefinition(
        metric_id="awp_kill_share",
        component="sniping",
        source_column="awp_kill_share",
        direction="higher_is_better",
        default_opportunity_column="awp_kill_opportunities",
        requires_event_state=False,
        optional=True,
    ),
    "sniper_duel_win_rate": MetricDefinition(
        metric_id="sniper_duel_win_rate",
        component="sniping",
        source_column="sniper_duel_win_rate",
        direction="higher_is_better",
        default_opportunity_column="sniper_duel_opportunities",
        requires_event_state=True,
        optional=True,
    ),
}


def validate_metric_registry(
    metric_registry: Mapping[str, MetricDefinition] | None = None,
    component_registry: Mapping[str, ComponentDefinition] | None = None,
) -> None:
    registry = dict(METRIC_REGISTRY if metric_registry is None else metric_registry)
    components = dict(COMPONENT_REGISTRY if component_registry is None else component_registry)
    if not registry:
        raise ValueError("Metric registry cannot be empty.")

    mismatched_metric_ids = sorted(
        metric_key for metric_key, metric in registry.items() if metric_key != metric.metric_id
    )
    if mismatched_metric_ids:
        raise ValueError(
            "Metric registry keys must match MetricDefinition.metric_id for entries: "
            f"{mismatched_metric_ids}"
        )

    unknown_components = sorted(metric.component for metric in registry.values() if metric.component not in components)
    if unknown_components:
        raise ValueError(f"Metric registry contains unknown component ids: {unknown_components}")

    invalid_directions = sorted(
        metric.metric_id for metric in registry.values() if metric.direction not in ALLOWED_METRIC_DIRECTIONS
    )
    if invalid_directions:
        raise ValueError(f"Metric registry contains invalid directions for metrics: {invalid_directions}")

    duplicate_sources = {}
    for metric in registry.values():
        duplicate_sources.setdefault((metric.component, metric.source_column), []).append(metric.metric_id)
    collisions = {
        f"{component}:{source}": sorted(metric_ids)
        for (component, source), metric_ids in duplicate_sources.items()
        if len(metric_ids) > 1
    }
    if collisions:
        raise ValueError(f"Metric registry source columns must be unique per component: {collisions}")


def get_metric_definition(metric_id: str) -> MetricDefinition:
    try:
        return METRIC_REGISTRY[metric_id]
    except KeyError as exc:
        raise KeyError(f"Unknown player-strength metric id: {metric_id}") from exc


def list_metric_definitions(component: str | None = None) -> tuple[MetricDefinition, ...]:
    metric_ids = sorted(METRIC_REGISTRY)
    metrics = tuple(METRIC_REGISTRY[metric_id] for metric_id in metric_ids)
    if component is None:
        return metrics
    return tuple(metric for metric in metrics if metric.component == component)


def component_registry_snapshot() -> dict[str, dict[str, Any]]:
    return {component_id: COMPONENT_REGISTRY[component_id].to_dict() for component_id in sorted(COMPONENT_REGISTRY)}


def metric_registry_snapshot() -> dict[str, dict[str, Any]]:
    return {metric_id: METRIC_REGISTRY[metric_id].to_dict() for metric_id in sorted(METRIC_REGISTRY)}
