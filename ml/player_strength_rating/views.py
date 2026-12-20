from __future__ import annotations

from pathlib import Path
from string import Template

from .config import PlayerStrengthConfig, load_player_strength_config
from .publish import (
    PLAYER_STRENGTH_HISTORY_RELATION,
    PlayerStrengthPublishConfig,
    resolve_player_strength_history_relation,
)


DEFAULT_PLAYER_STRENGTH_HISTORY_TABLE = PLAYER_STRENGTH_HISTORY_RELATION
DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH = Path(__file__).resolve().with_name("player_strength_views.sql.template")
DEFAULT_PLAYER_STRENGTH_VIEWS_SQL_PATH = Path(__file__).resolve().with_name("player_strength_views.sql")
PREFERRED_COMPONENT_ORDER: tuple[str, ...] = (
    "combat",
    "opening",
    "trading",
    "utility",
    "clutch",
    "sniping",
)

# ---------------------------------------------------------------------------
# Cross-component Pearson rho matrix + missing-component fills.
#
# These render-time constants (measured, n=1089) now live in the
# config YAML (component_correlations / missing_component_fill) and are parsed
# onto PlayerStrengthConfig.component_correlations / .missing_component_fill.
# They are DELIBERATELY excluded from config_hash (see config.py) so this
# code->config move keeps config_hash pinned at 550312aa and the rendered SQL
# byte-identical.
#
# Used for covariance-aware overall sigma pooling:  var = w' Sigma w
# where Sigma_ij = rho_ij * sigma_i * sigma_j.  Re-measure after major rebuilds.
# Lookup is symmetric over the stored (a, b) pairs.
#
# NOTE (NIT): the combat-utility pair has rho = -0.000 (measured ~zero), so its
# cross-term contributes nothing and is SKIPPED by _weighted_uncertainty_expression
# (rho == 0.0 guard) -- 9 of the 10 off-diagonal terms are rendered. Harmless; the
# pair is kept in the table for documentation/symmetry. The other three utility
# pairs (|rho|<0.06) ARE rendered for completeness.
#
# Missing-component prior: 2x initial_sigma (wide/low-precision prior).  The 2x
# multiplier is a chosen HEURISTIC widening (NOT fit/derived): a missing component
# is genuinely uncertain, and filling with initial_sigma understates uncertainty
# for an absent slot while the rest of the overall is informed. Kalman units:
# 2 * 8.333 = 16.666; dashboard units: 2 * 20.0 = 40.0.
# ---------------------------------------------------------------------------


def _enabled_component_ids(config: PlayerStrengthConfig) -> tuple[str, ...]:
    enabled = {
        component_id
        for component_id, component in config.components.items()
        if component.enabled
    }
    ordered = [component_id for component_id in PREFERRED_COMPONENT_ORDER if component_id in enabled]
    ordered.extend(sorted(component_id for component_id in enabled if component_id not in ordered))
    return tuple(ordered)


def _overall_component_ids(config: PlayerStrengthConfig) -> tuple[str, ...]:
    return tuple(
        component_id
        for component_id in _enabled_component_ids(config)
        if config.components[component_id].include_in_overall
    )


def _weighted_sum_expression(config: PlayerStrengthConfig, column_name: str, default_value: float) -> str:
    parts = [
        (
            "SUM(CASE "
            f"WHEN history_source.component = '{component_id}' THEN "
            f"{config.components[component_id].overall_weight:.12f} * COALESCE(history_source.{column_name}, {default_value:.12f}) "
            "ELSE 0.0 END)"
        )
        for component_id in _overall_component_ids(config)
    ]
    return " + ".join(parts) if parts else "0.0"


def _rho_lookup(config: PlayerStrengthConfig) -> dict[tuple[str, str], float]:
    """Build a symmetric (c1, c2) -> rho lookup from config.component_correlations."""
    lookup: dict[tuple[str, str], float] = {}
    for entry in config.component_correlations:
        lookup[(entry.a, entry.b)] = entry.rho
        lookup[(entry.b, entry.a)] = entry.rho
    return lookup


def _get_rho(config: PlayerStrengthConfig, c1: str, c2: str) -> float:
    """Look up measured cross-component Pearson rho (symmetric, zero if not in config)."""
    return _rho_lookup(config).get((c1, c2), 0.0)


def _weighted_uncertainty_expression(
    config: PlayerStrengthConfig,
    column_name: str,
    default_value: float,   # kept for API compat; overridden by config.missing_component_fill
) -> str:
    """
    Covariance-aware pooled sigma:  SQRT(GREATEST(w' * Sigma * w, 0))
    where Sigma_ij = rho_ij * sigma_i * sigma_j.

    - default_value parameter retained for API compatibility but the actual fill
      values come from config.missing_component_fill (keyed by column_name).
    - Uses GREATEST(..., 0) guard so numerical negatives from very small negative
      rho cross-terms cannot produce a NaN under SQRT.
    """
    # Choose the right missing-component fill value by column family
    if column_name == "dashboard_uncertainty":
        missing_fill = config.missing_component_fill.dashboard_uncertainty
    else:
        # sigma or any future uncertainty column in Kalman units
        missing_fill = config.missing_component_fill.kalman_sigma

    comp_ids = _overall_component_ids(config)
    w = {c: config.components[c].overall_weight for c in comp_ids}

    # Helper: SQL expression that reads sigma_c from the aggregated group
    def sigma_expr(c: str) -> str:
        return (
            f"COALESCE(SUM(CASE WHEN history_source.component = '{c}' "
            f"THEN history_source.{column_name} END), {missing_fill:.12f})"
        )

    terms: list[str] = []

    # Diagonal terms: (w_i * sigma_i)^2
    for c in comp_ids:
        terms.append(f"POW({w[c]:.12f} * {sigma_expr(c)}, 2)")

    # Off-diagonal cross terms: 2 * w_i * w_j * rho_ij * sigma_i * sigma_j
    comp_list = list(comp_ids)
    for i, c1 in enumerate(comp_list):
        for j, c2 in enumerate(comp_list):
            if j <= i:
                continue
            rho = _get_rho(config, c1, c2)
            if rho == 0.0:
                continue  # skip exact-zero terms
            coeff = 2.0 * w[c1] * w[c2] * rho
            terms.append(
                f"{coeff:.12f} * {sigma_expr(c1)} * {sigma_expr(c2)}"
            )

    inner = "\n      + ".join(terms)
    return f"SQRT(GREATEST(\n      {inner}\n      , 0.0))"


def _history_component_rows_union(config: PlayerStrengthConfig) -> str:
    component_select = "\n".join(
        [
            "SELECT",
            "    rating_version,",
            "    config_hash,",
            "    match_id,",
            "    match_key,",
            "    match_date,",
            "    match_datetime,",
            "    event_key,",
            "    event_name,",
            "    player_steam_id,",
            "    player_hltv_id,",
            "    player_canonical_name,",
            "    player_identity_status,",
            "    player_name,",
            "    component,",
            "    CAST(mu AS DOUBLE) AS mu,",
            "    CAST(sigma AS DOUBLE) AS sigma,",
            "    CAST(dashboard_rating AS DOUBLE) AS dashboard_rating,",
            "    CAST(dashboard_uncertainty AS DOUBLE) AS dashboard_uncertainty,",
            "    CAST(conservative_rating AS DOUBLE) AS conservative_rating,",
            "    CAST(history_depth AS BIGINT) AS history_depth,",
            "    CAST(observation_count AS DOUBLE) AS observation_count,",
            "    CAST(days_since_update AS DOUBLE) AS days_since_update,",
            "    CAST(is_provisional AS BOOLEAN) AS is_provisional,",
            "    CAST(last_update_match_datetime AS TIMESTAMP WITH TIME ZONE) AS last_update_match_datetime,",
            "    CAST(source_map_count AS BIGINT) AS source_map_count,",
            "    CAST(source_snapshot_row_count AS BIGINT) AS source_snapshot_row_count",
            "FROM history_source",
        ]
    )
    overall_rating_expr = _weighted_sum_expression(
        config,
        "dashboard_rating",
        config.dashboard_scale.mu_offset,
    )
    overall_uncertainty_expr = _weighted_uncertainty_expression(
        config,
        "dashboard_uncertainty",
        config.dashboard_scale.mu_multiplier,
    )
    overall_select = "\n".join(
        [
            "SELECT",
            "    rating_version,",
            "    config_hash,",
            "    match_id,",
            "    match_key,",
            "    match_date,",
            "    match_datetime,",
            "    event_key,",
            "    event_name,",
            "    player_steam_id,",
            "    player_hltv_id,",
            "    player_canonical_name,",
            "    player_identity_status,",
            "    player_name,",
            "    'overall' AS component,",
            f"    CAST({_weighted_sum_expression(config, 'mu', config.initial_mu)} AS DOUBLE) AS mu,",
            f"    CAST({_weighted_uncertainty_expression(config, 'sigma', config.initial_sigma)} AS DOUBLE) AS sigma,",
            f"    CAST({overall_rating_expr} AS DOUBLE) AS dashboard_rating,",
            f"    CAST({overall_uncertainty_expr} AS DOUBLE) AS dashboard_uncertainty,",
            (
                "    CAST("
                f"({overall_rating_expr}) - "
                f"({config.dashboard_scale.conservative_sigma_multiplier:.12f} * ({overall_uncertainty_expr})) "
                "AS DOUBLE) AS conservative_rating,"
            ),
            "    CAST(MIN(history_depth) AS BIGINT) AS history_depth,",
            "    CAST(MIN(observation_count) AS DOUBLE) AS observation_count,",
            "    CAST(MAX(days_since_update) AS DOUBLE) AS days_since_update,",
            "    CASE WHEN MAX(CASE WHEN is_provisional THEN 1 ELSE 0 END) = 1 THEN TRUE ELSE FALSE END AS is_provisional,",
            "    CAST(MIN(last_update_match_datetime) AS TIMESTAMP WITH TIME ZONE) AS last_update_match_datetime,",
            "    CAST(MAX(source_map_count) AS BIGINT) AS source_map_count,",
            "    CAST(MAX(source_snapshot_row_count) AS BIGINT) AS source_snapshot_row_count",
            "FROM history_source",
            "WHERE component IN (" + ", ".join(f"'{component_id}'" for component_id in _overall_component_ids(config)) + ")",
            "GROUP BY",
            "    rating_version,",
            "    config_hash,",
            "    match_id,",
            "    match_key,",
            "    match_date,",
            "    match_datetime,",
            "    event_key,",
            "    event_name,",
            "    player_steam_id,",
            "    player_hltv_id,",
            "    player_canonical_name,",
            "    player_identity_status,",
            "    player_name",
        ]
    )
    return f"{component_select}\nUNION ALL\n{overall_select}"


def _current_component_columns(config: PlayerStrengthConfig) -> str:
    scopes = ("overall", *_enabled_component_ids(config))
    lines: list[str] = []
    for scope in scopes:
        lines.extend(
            [
                f"    CAST(MAX(CASE WHEN component = '{scope}' THEN dashboard_rating END) AS DOUBLE) AS {scope}_rating,",
                f"    CAST(MAX(CASE WHEN component = '{scope}' THEN dashboard_uncertainty END) AS DOUBLE) AS {scope}_uncertainty,",
                f"    CAST(MAX(CASE WHEN component = '{scope}' THEN conservative_rating END) AS DOUBLE) AS {scope}_conservative_rating,",
                f"    CAST(MAX(CASE WHEN component = '{scope}' THEN history_depth END) AS BIGINT) AS {scope}_history_depth,",
                (
                    f"    CASE WHEN COALESCE(MAX(CASE WHEN component = '{scope}' "
                    "AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END "
                    f"AS {scope}_is_provisional,"
                ),
            ]
        )
    lines[-1] = lines[-1].rstrip(",")
    return "\n".join(lines)


def _ml_scope_feature_columns(config: PlayerStrengthConfig) -> str:
    scopes = ("overall", *_enabled_component_ids(config))
    lines: list[str] = []
    for scope in scopes:
        prefix = f"{scope}_"
        component_present = f"COALESCE(MAX(CASE WHEN prior.component = '{scope}' THEN 1 ELSE 0 END), 0)"
        last_update_expr = f"MAX(CASE WHEN prior.component = '{scope}' THEN prior.last_update_match_datetime END)"
        history_depth_expr = f"COALESCE(MAX(CASE WHEN prior.component = '{scope}' THEN prior.history_depth END), 0)"
        observation_count_expr = f"COALESCE(MAX(CASE WHEN prior.component = '{scope}' THEN prior.observation_count END), 0.0)"
        days_since_update_expr = (
            f"CASE WHEN {last_update_expr} IS NULL THEN CAST(NULL AS DOUBLE) "
            f"ELSE CAST(date_diff('second', {last_update_expr}, prior.match_datetime) AS DOUBLE) / 86400.0 END"
        )
        lines.extend(
            [
                f"    CAST(COALESCE(MAX(CASE WHEN prior.component = '{scope}' THEN prior.mu END), {config.initial_mu:.12f}) AS DOUBLE) AS {prefix}prior_mu,",
                f"    CAST(COALESCE(MAX(CASE WHEN prior.component = '{scope}' THEN prior.sigma END), {config.initial_sigma:.12f}) AS DOUBLE) AS {prefix}prior_sigma,",
                f"    CAST({history_depth_expr} AS BIGINT) AS {prefix}history_depth,",
                f"    CAST({days_since_update_expr} AS DOUBLE) AS {prefix}days_since_update,",
                (
                    f"    CASE WHEN {component_present} = 1 THEN FALSE ELSE TRUE END "
                    f"AS {prefix}rating_missing,"
                ),
                (
                    "    CASE "
                    f"WHEN {last_update_expr} IS NULL THEN TRUE "
                    f"WHEN {history_depth_expr} < {int(config.provisional_thresholds.min_matches)} THEN TRUE "
                    f"WHEN {observation_count_expr} < {float(config.provisional_thresholds.min_observations):.12f} THEN TRUE "
                    f"WHEN ({days_since_update_expr}) > {float(config.provisional_thresholds.max_days_since_update):.12f} THEN TRUE "
                    f"ELSE FALSE END AS {prefix}is_provisional,"
                ),
            ]
        )
    lines[-1] = lines[-1].rstrip(",")
    return "\n".join(lines)


def resolve_default_player_strength_history_table(
    publish_config: PlayerStrengthPublishConfig | None = None,
) -> str:
    if publish_config is None:
        return DEFAULT_PLAYER_STRENGTH_HISTORY_TABLE
    return resolve_player_strength_history_relation(publish_config)


def render_player_strength_rating_views_sql(
    config_path: str | Path | None = None,
    *,
    template_path: str | Path | None = None,
    history_table: str | None = None,
    publish_config: PlayerStrengthPublishConfig | None = None,
) -> str:
    config = load_player_strength_config(config_path)
    template = Template(Path(template_path or DEFAULT_PLAYER_STRENGTH_VIEWS_TEMPLATE_PATH).read_text(encoding="utf-8"))
    return template.substitute(
        rating_version=config.rating_version,
        config_hash=config.config_hash,
        history_table=history_table or resolve_default_player_strength_history_table(publish_config),
        history_rows_union=_history_component_rows_union(config),
        current_component_columns=_current_component_columns(config),
        ml_scope_feature_columns=_ml_scope_feature_columns(config),
    )


def write_player_strength_rating_views_sql(
    config_path: str | Path | None = None,
    *,
    output_path: str | Path | None = None,
    template_path: str | Path | None = None,
    history_table: str | None = None,
    publish_config: PlayerStrengthPublishConfig | None = None,
) -> Path:
    destination = Path(output_path or DEFAULT_PLAYER_STRENGTH_VIEWS_SQL_PATH)
    sql_text = render_player_strength_rating_views_sql(
        config_path,
        template_path=template_path,
        history_table=history_table,
        publish_config=publish_config,
    )
    destination.write_text(sql_text, encoding="utf-8")
    return destination
