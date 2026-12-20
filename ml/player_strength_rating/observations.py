from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from string import Template
from typing import Mapping

from .config import MetricConfig, load_player_strength_config


DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_TEMPLATE_PATH = (
    Path(__file__).resolve().with_name("player_strength_metric_observations.sql.template")
)
DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_SQL_PATH = (
    Path(__file__).resolve().with_name("player_strength_metric_observations.sql")
)


@dataclass(frozen=True)
class MetricObservationSqlSpec:
    actual_value_expression: str
    opportunities_expression: str
    effective_n_expression: str
    observed_condition: str
    availability_reason_expression: str


METRIC_OBSERVATION_SQL_SPECS: Mapping[str, MetricObservationSqlSpec] = {
    "kills_per_round": MetricObservationSqlSpec(
        actual_value_expression="base.kills_per_round",
        opportunities_expression="CAST(base.rounds_played AS DOUBLE)",
        effective_n_expression="CAST(base.rounds_played AS DOUBLE)",
        observed_condition="base.rounds_played > 0",
        availability_reason_expression=(
            "CASE WHEN base.rounds_played > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_rounds_played' END"
        ),
    ),
    "damage_per_round": MetricObservationSqlSpec(
        actual_value_expression="base.damage_per_round",
        opportunities_expression="CAST(base.rounds_played AS DOUBLE)",
        effective_n_expression="CAST(base.rounds_played AS DOUBLE)",
        observed_condition="base.rounds_played > 0",
        availability_reason_expression=(
            "CASE WHEN base.rounds_played > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_rounds_played' END"
        ),
    ),
    "survival_rate": MetricObservationSqlSpec(
        actual_value_expression="base.survival_rate",
        opportunities_expression="CAST(base.rounds_played AS DOUBLE)",
        effective_n_expression="CAST(base.rounds_played AS DOUBLE)",
        observed_condition="base.rounds_played > 0",
        availability_reason_expression=(
            "CASE WHEN base.rounds_played > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_rounds_played' END"
        ),
    ),
    "opening_kill_rate": MetricObservationSqlSpec(
        actual_value_expression="base.opening_kill_rate",
        opportunities_expression="CAST(base.opening_duel_opportunities AS DOUBLE)",
        effective_n_expression="CAST(base.opening_duel_opportunities AS DOUBLE)",
        observed_condition="base.opening_duel_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.opening_duel_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_opening_duel_opportunities' END"
        ),
    ),
    "opening_death_rate": MetricObservationSqlSpec(
        actual_value_expression="base.opening_death_rate",
        opportunities_expression="CAST(base.opening_duel_opportunities AS DOUBLE)",
        effective_n_expression="CAST(base.opening_duel_opportunities AS DOUBLE)",
        observed_condition="base.opening_duel_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.opening_duel_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_opening_duel_opportunities' END"
        ),
    ),
    "trade_kill_conversion_rate": MetricObservationSqlSpec(
        actual_value_expression="base.trade_kill_conversion_rate",
        opportunities_expression="CAST(base.trade_kill_opportunities AS DOUBLE)",
        effective_n_expression="CAST(base.trade_kill_opportunities AS DOUBLE)",
        observed_condition="base.trade_kill_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.trade_kill_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_trade_kill_opportunities' END"
        ),
    ),
    "traded_death_rate": MetricObservationSqlSpec(
        actual_value_expression="base.traded_death_rate",
        opportunities_expression="CAST(base.trade_death_opportunities AS DOUBLE)",
        effective_n_expression="CAST(base.trade_death_opportunities AS DOUBLE)",
        observed_condition="base.trade_death_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.trade_death_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_trade_death_opportunities' END"
        ),
    ),
    "flash_assists_per_round": MetricObservationSqlSpec(
        actual_value_expression="base.flash_assists_per_round",
        opportunities_expression=(
            "CASE "
            "WHEN base.utility_source_rows > 0 THEN CAST(base.utility_opportunities AS DOUBLE) "
            "ELSE CAST(0 AS DOUBLE) END"
        ),
        effective_n_expression=(
            "CASE "
            "WHEN base.utility_source_rows > 0 THEN CAST(base.utility_opportunities AS DOUBLE) "
            "ELSE CAST(0 AS DOUBLE) END"
        ),
        observed_condition="base.utility_source_rows > 0 AND base.utility_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.utility_source_rows = 0 THEN 'missing_utility_event_state' "
            "WHEN base.utility_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_utility_opportunities' END"
        ),
    ),
    "utility_damage_per_round": MetricObservationSqlSpec(
        actual_value_expression="base.utility_damage_per_round",
        opportunities_expression=(
            "CASE "
            "WHEN base.utility_source_rows > 0 THEN CAST(base.utility_opportunities AS DOUBLE) "
            "ELSE CAST(0 AS DOUBLE) END"
        ),
        effective_n_expression=(
            "CASE "
            "WHEN base.utility_source_rows > 0 THEN CAST(base.utility_opportunities AS DOUBLE) "
            "ELSE CAST(0 AS DOUBLE) END"
        ),
        observed_condition="base.utility_source_rows > 0 AND base.utility_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.utility_source_rows = 0 THEN 'missing_utility_event_state' "
            "WHEN base.utility_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_utility_opportunities' END"
        ),
    ),
    "clutch_win_rate": MetricObservationSqlSpec(
        actual_value_expression="base.clutch_win_rate",
        opportunities_expression="CAST(base.clutch_opportunities AS DOUBLE)",
        effective_n_expression="CAST(base.clutch_opportunities AS DOUBLE)",
        observed_condition="base.clutch_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.clutch_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_clutch_opportunities' END"
        ),
    ),
    "multikill_conversion_rate": MetricObservationSqlSpec(
        actual_value_expression="base.multikill_conversion_rate",
        opportunities_expression="CAST(base.multikill_opportunities AS DOUBLE)",
        effective_n_expression="CAST(base.multikill_opportunities AS DOUBLE)",
        observed_condition="base.multikill_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.multikill_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_multikill_opportunities' END"
        ),
    ),
    "awp_kill_share": MetricObservationSqlSpec(
        actual_value_expression="base.awp_kill_share",
        opportunities_expression="CAST(base.awp_kill_opportunities AS DOUBLE)",
        effective_n_expression="CAST(base.awp_kill_opportunities AS DOUBLE)",
        observed_condition="base.awp_kill_opportunities > 0",
        availability_reason_expression=(
            "CASE "
            "WHEN base.awp_kill_opportunities > 0 THEN CAST(NULL AS VARCHAR) "
            "ELSE 'no_awp_kill_opportunities' END"
        ),
    ),
}


def _render_metric_select(metric: MetricConfig) -> str:
    spec = METRIC_OBSERVATION_SQL_SPECS[metric.metric_id]
    return "\n".join(
        [
            "    SELECT",
            "        base.rating_version,",
            "        base.config_hash,",
            "        base.match_id,",
            "        base.map_partition,",
            "        base.match_key,",
            "        base.match_date,",
            "        base.match_datetime,",
            "        base.map_name,",
            "        base.event_key,",
            "        base.event_name,",
            "        base.player_steam_id,",
            "        base.player_hltv_id,",
            "        base.player_canonical_name,",
            "        base.player_identity_status,",
            "        base.player_name,",
            f"        '{metric.component}' AS component,",
            f"        '{metric.metric_id}' AS metric_id,",
            "        base.observation_context,",
            "        base.side_context,",
            "        base.player_team_hltv_id,",
            "        base.player_team_name,",
            "        base.opponent_team_hltv_id,",
            "        base.opponent_team_name,",
            f"        CASE WHEN {spec.observed_condition} THEN {spec.actual_value_expression} ELSE CAST(NULL AS DOUBLE) END AS actual_value,",
            f"        {spec.opportunities_expression} AS opportunities,",
            f"        {spec.effective_n_expression} AS effective_n,",
            f"        CASE WHEN {spec.observed_condition} THEN TRUE ELSE FALSE END AS is_observed,",
            f"        {spec.availability_reason_expression} AS availability_reason,",
            # Team ranking context columns (as-of, strict < match_date).
            "        base.team_rank_asof,",
            "        base.team_points_asof,",
            "        base.team_rank_is_observed,",
            "        base.team_rank_availability_reason,",
            "        base.opponent_rank_asof,",
            "        base.opponent_points_asof,",
            "        base.opponent_rank_is_observed,",
            "        base.opponent_rank_availability_reason",
            "    FROM base_observations AS base",
        ]
    )


def render_player_strength_metric_observations_sql(
    config_path: str | Path | None = None,
    *,
    template_path: str | Path | None = None,
) -> str:
    config = load_player_strength_config(config_path)
    template = Template(
        Path(template_path or DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_TEMPLATE_PATH).read_text(encoding="utf-8")
    )
    enabled_metrics: list[MetricConfig] = []
    for component_id in sorted(config.components):
        enabled_metrics.extend(config.components[component_id].enabled_metrics())
    metric_rows = "\n    UNION ALL\n".join(_render_metric_select(metric) for metric in enabled_metrics)
    return template.substitute(
        rating_version=config.rating_version,
        config_hash=config.config_hash,
        metric_rows=metric_rows,
    )


def write_player_strength_metric_observations_sql(
    config_path: str | Path | None = None,
    *,
    output_path: str | Path | None = None,
    template_path: str | Path | None = None,
) -> Path:
    destination = Path(output_path or DEFAULT_PLAYER_STRENGTH_OBSERVATIONS_SQL_PATH)
    sql_text = render_player_strength_metric_observations_sql(config_path, template_path=template_path)
    destination.write_text(sql_text, encoding="utf-8")
    return destination
