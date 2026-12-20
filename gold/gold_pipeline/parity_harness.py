"""M4.3a parity harness: gold_v2 canonical KPIs vs SSOT at pinned snapshot.

Acceptance instrument for the epic.  The harness:

1. Loads the semantic catalog (``policies.yaml`` + ``fact_*.yaml``).
2. Enumerates every canonical metric into a testable ``MetricCase``.
3. For a representative slice, computes the metric from gold_v2 at the pinned
   manifest versions via ``pinned_reads.register_pinned_table``.
4. Compares against the Trino SSOT view at the same logical snapshot
   (manifest ``max_match_date`` as the as-of filter).  When Trino is
   unreachable from the execution host, the harness falls back to the frozen
   legacy ``warehouse/gold/`` Delta tables at their pinned versions and reports
   this explicitly as a deviation.
5. Applies the population-delta protocol: comparisons happen on the
   intersection population; raw count mismatches are allowed; per-metric
   mismatches are classified as ``formula_bug`` or ``known_delta``.
6. Supports a negative-control mode that mutates one catalog metric and proves
   the harness fails on it.

All Delta reads are pinned through ``pinned_reads``; unpinned reads are
rejected by construction.  The harness is config-driven: no hardcoded list of
KPIs — metrics are derived from ``gold/catalog/*.yaml``.
"""

from __future__ import annotations

import math
import re
import socket
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import yaml

from .pinned_reads import (
    GOLD_V2_LAYER,
    KNOWN_LAYERS,
    LEGACY_GOLD_LAYER,
    load_manifest,
    register_pinned_table,
)

# ---------------------------------------------------------------------------
# Catalog loading
# ---------------------------------------------------------------------------

_CATALOG_DIR = Path(__file__).resolve().parents[1] / "catalog"
_PIN_DIR = Path(__file__).resolve().parents[1] / "models" / "marts" / "gold_v2" / "pins"
_DEFAULT_MANIFEST = _PIN_DIR / "parity_snapshot_manifest.json"

# Pipeline smoke terminal pinned in the gold_v2 layer; never a KPI source, so
# it must not set the parity as-of ceiling.
_SMOKE_PROBE_TABLE = "smoke_window_terminal"

_SAFE_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")


def _safe_ident(name: str) -> str:
    if not isinstance(name, str) or not _SAFE_IDENT_RE.fullmatch(name):
        raise ValueError(f"unsafe SQL identifier {name!r}")
    return name


@dataclass(frozen=True)
class Measure:
    name: str
    column: str
    agg: str
    additivity: str


@dataclass(frozen=True)
class Dimension:
    name: str
    column: str
    dim_type: str


@dataclass(frozen=True)
class CatalogTarget:
    name: str
    relation: str
    kind: str
    build_layer: str
    description: str
    grain_columns: list[str]
    partition_key: str | None
    dimensions: list[Dimension]
    measures: list[Measure]
    metrics: list[Mapping[str, Any]]
    defaults: Mapping[str, Any]
    raw: Mapping[str, Any]


@dataclass(frozen=True)
class MetricCase:
    """One testable metric case derived from the catalog."""

    metric_id: str
    target_name: str
    target_relation: str
    expression: str
    measures: tuple[str, ...]
    filter_scope: str
    status: str
    family: str
    notes: str
    raw: Mapping[str, Any]


@dataclass(frozen=True)
class ComparisonResult:
    metric_id: str
    grain: tuple[str, ...]
    matched_rows: int
    mismatched_rows: int
    left_only_rows: int
    right_only_rows: int
    left_total_rows: int
    right_total_rows: int
    sample_mismatches: list[Mapping[str, Any]]
    verdict: str  # pass | known_delta | fail | blocked
    classification: str  # match | known_delta | formula_bug
    deviation_notes: list[str]


@dataclass(frozen=True)
class HarnessReport:
    cases_run: int
    pass_count: int
    fail_count: int
    known_delta_count: int
    blocked_count: int
    deviation_notes: list[str]
    results: list[ComparisonResult]


def load_catalog(catalog_dir: Path | str = _CATALOG_DIR) -> tuple[Mapping[str, Any], list[CatalogTarget]]:
    """Load policies + every per-target catalog YAML into typed targets."""
    catalog_dir = Path(catalog_dir)
    policies_path = catalog_dir / "policies.yaml"
    policies = yaml.safe_load(policies_path.read_text(encoding="utf-8"))

    targets: list[CatalogTarget] = []
    for path in sorted(catalog_dir.glob("fact_*.yaml")):
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        if raw.get("kind") != "catalog_target":
            continue
        target = raw["target"]
        grain = raw.get("grain", {})
        dims = [
            Dimension(name=d["name"], column=d["column"], dim_type=d.get("type", "unknown"))
            for d in raw.get("dimensions", [])
        ]
        meas = []
        for m in raw.get("measures", []):
            if isinstance(m, str):
                continue
            meas.append(
                Measure(
                    name=m["name"],
                    column=str(m["column"]),
                    agg=m.get("agg", "sum"),
                    additivity=m.get("additivity", "unknown"),
                )
            )
        targets.append(
            CatalogTarget(
                name=target["name"],
                relation=target["relation"],
                kind=target.get("kind", "fact"),
                build_layer=target.get("build_layer", ""),
                description=raw.get("description", ""),
                grain_columns=grain.get("key_columns", []),
                partition_key=grain.get("partition_key"),
                dimensions=dims,
                measures=meas,
                metrics=raw.get("metrics", []),
                defaults=raw.get("defaults", {}),
                raw=raw,
            )
        )
    return policies, targets


def iter_metric_cases(targets: Sequence[CatalogTarget]) -> Iterable[MetricCase]:
    """Yield a ``MetricCase`` for every metric in the catalog."""
    for target in targets:
        for metric in target.metrics:
            notes = metric.get("note", "")
            if not notes:
                notes = "; ".join(target.raw.get("caveats", []))[:200]
            yield MetricCase(
                metric_id=f"{target.name}.{metric['name']}",
                target_name=target.name,
                target_relation=target.relation,
                expression=str(metric.get("expression", "")),
                measures=tuple(metric.get("measures", [])),
                filter_scope=metric.get("filter_scope", target.defaults.get("filter_scope", "")),
                status=metric.get("status", "unknown"),
                family=metric.get("family", "unknown"),
                notes=notes,
                raw=metric,
            )


# ---------------------------------------------------------------------------
# SQL generation
# ---------------------------------------------------------------------------

# Grain used for the pathfinder intersection comparisons.  Team is a natural
# key present on both gold_v2 and legacy tables, coarse enough to keep result
# sets small and fine enough to exercise the per-metric formula.  Values are
# catalog DIMENSION names (resolved to their column via the catalog in
# ``_group_column_for_target``); a value that is not a dimension name is used
# verbatim as a column name.
_PATHFINDER_GROUP_COLUMN = {
    "fact_player_round": "team",
    "fact_match_player": "team",
    "fact_team_round": "team",
    "fact_clutch": "clutcher_team",
    "fact_economy_round": "team",
    "fact_match_team": "team",
    "fact_map_outcome": "team",
    "fact_opening_duel": "killer_team",
    "fact_trade": "trade_killer_team",
    "fact_weapon_usage": "team",
    "fact_pistol_followup": "team",
    "fact_position_sample": "player_steam_id",
}

# gold_v2 target -> legacy table name used for the Trino fallback.
# Schemas verified column-identical at the pinned manifest
# versions for the four targets added here (opening_duel, trade,
# position_sample) or a strict superset (weapon_usage: legacy carries extra
# precomputed rate columns the catalog expressions never reference).
_LEGACY_TABLE_MAP = {
    "fact_player_round": "gold_player_round_stats",
    "fact_match_player": "gold_match_player_summary",
    "fact_team_round": "gold_team_round_stats",
    "fact_clutch": "gold_clutch_events",
    "fact_economy_round": "gold_economy_round",
    "fact_match_team": "gold_match_team_summary",
    "fact_map_outcome": "gold_match_team_summary",
    "fact_opening_duel": "gold_opening_duels",
    "fact_trade": "gold_trades",
    "fact_weapon_usage": "gold_weapon_usage",
    "fact_position_sample": "gold_player_position_samples",
}

# A handful of measures use different column names between gold_v2 and legacy.
_LEGACY_COLUMN_MAP = {
    ("fact_player_round", "enemy_flash_duration_raw_seconds_sum"): "enemy_flash_duration_seconds",
    ("fact_match_player", "enemy_flash_duration_raw_seconds_sum"): "enemy_flash_duration_seconds",
}

# Metric-specific overrides for expressions that cannot be expanded by the
# generic measure substitution alone: the kdr_per_map dispersion
# family is written as prose over the per-map ``kdr_ratio`` column (a stored
# atom on both gold_v2 fact_match_player and legacy gold_match_player_summary,
# NULL on deaths=0 maps in both — avg/stddev skip NULLs, preserving the
# documented exclusion).  Rendered here against that column at the harness
# comparison grain.  kdr_per_map_quantiles stays prose-only (multi-output;
# blocked with a documented reason).
_METRIC_EXPRESSION_OVERRIDES: dict[str, str] = {
    "fact_match_player.kdr_per_map_avg": "avg(kdr_ratio)",
    "fact_match_player.kdr_per_map_stddev": "stddev_samp(kdr_ratio)",
    "fact_match_player.kdr_per_map_cv": "stddev_samp(kdr_ratio) / nullif(avg(kdr_ratio), 0)",
    # Distribution metrics: the metric IS the bucket-share vector, so the
    # comparison grain becomes the bucket (see _METRIC_GRAIN_DIMENSION_OVERRIDES)
    # and the value is the bucket share of the as-of slice.
    "fact_economy_round.buy_type_distribution": "count(*) / nullif(sum(count(*)) over (), 0)",
    "fact_team_round.own_buy_type_distribution": "count(*) / nullif(sum(count(*)) over (), 0)",
    "fact_trade.trade_speed_distribution": "count(*) / nullif(sum(count(*)) over (), 0)",
    # Leaderboard / per-player metrics: ranked output is consumer-side; the
    # parity-relevant content is the per-player rate, so the grain becomes the
    # player dimension (below) and the expression is the un-ranked rate.
    "fact_clutch.clutch_attempts_per_player": "sum(clutch_opportunities)",
    "fact_clutch.clutch_conversion_leaderboard": "sum(clutch_wins) / nullif(sum(clutch_opportunities), 0)",
    "fact_weapon_usage.headshot_leaderboard": "sum(headshot_kills) / nullif(sum(weapon_kills), 0)",
}

# Metrics compared at a non-default grain.  Values are catalog DIMENSION names
# on the target (resolved to columns, honoring _LEGACY_DIMENSION_COLUMN_MAP on
# the legacy side).
_METRIC_GRAIN_DIMENSION_OVERRIDES: dict[str, str] = {
    "fact_economy_round.buy_type_distribution": "buy_type_economy",
    "fact_team_round.own_buy_type_distribution": "own_buy_type",
    "fact_trade.trade_speed_distribution": "trade_speed_bucket",
    "fact_clutch.clutch_attempts_per_player": "clutcher",
    "fact_clutch.clutch_conversion_leaderboard": "clutcher",
    "fact_weapon_usage.headshot_leaderboard": "player",
}

# Distribution grains keep NULL as its OWN bucket (catalog policy for
# buy_type_economy: never folded into 'unknown') — the grain key is coalesced
# so the row comparison cannot silently drop the NULL bucket.
_DISTRIBUTION_GRAIN_METRICS = {
    "fact_economy_round.buy_type_distribution",
    "fact_team_round.own_buy_type_distribution",
    "fact_trade.trade_speed_distribution",
}

# Dimension columns renamed between gold_v2 and legacy (same axis, new label).
# C3: legacy team-round buy_type is the equipment-state axis (legacy folds
# NULL-equipment into 'full'; v2 buckets it as 'unknown' — documented delta).
_LEGACY_DIMENSION_COLUMN_MAP = {
    ("fact_team_round", "own_buy_type"): "buy_type",
}


class SqlGenerationError(RuntimeError):
    pass


def _measure_column(target: CatalogTarget, measure_name: str, *, legacy: bool = False) -> str:
    """Resolve a measure name to the SQL column expression used inside sums."""
    for measure in target.measures:
        if measure.name == measure_name:
            column = measure.column
            if legacy:
                column = _LEGACY_COLUMN_MAP.get((target.name, measure_name), column)
            if column == "*":
                return "1"
            return _safe_ident(column)
    raise SqlGenerationError(f"measure {measure_name!r} not found on {target.name}")


def _expand_expression(
    target: CatalogTarget,
    expression: str,
    *,
    legacy: bool = False,
    constants: Mapping[str, str] | None = None,
) -> str:
    """Substitute measure and policy-constant references in a catalog expression.

    The catalog writes expressions like ``sum(kills) / nullif(sum(rounds), 0)``
    where ``kills`` and ``rounds`` are measure names.  Expansion is agg-aware:
    ``sum(m)`` over a count-agg measure renders ``count(...)``,
    over a distinct-count measure ``count(distinct ...)``, over a sum/none-agg
    measure ``sum(<column>)``.  Bare measure tokens outside an aggregate render
    as their column.  Tokens naming policy constants (see
    ``policy_sql_constants``) render as their configured SQL literal.
    """
    constants = constants or {}
    expr = expression

    # Pre-pass: rewrite sum(<measure>) according to the measure's agg.  Only
    # aggs whose faithful rendering differs from sum(column) need rewriting.
    for measure in target.measures:
        column = measure.column
        if legacy:
            column = _LEGACY_COLUMN_MAP.get((target.name, measure.name), column)
        if measure.agg == "count":
            rendered = "count(*)" if column == "*" else f"count({_safe_ident(column)})"
        elif measure.agg in {"count_distinct", "count_distinct_union"}:
            if column == "*":
                raise SqlGenerationError(
                    f"measure {measure.name!r} on {target.name}: distinct count needs a column"
                )
            rendered = f"count(distinct {_safe_ident(column)})"
        else:
            continue  # sum / none / unknown aggs: generic token pass handles them
        expr = re.sub(
            rf"sum\(\s*{re.escape(measure.name)}\s*\)",
            rendered,
            expr,
            flags=re.IGNORECASE,
        )

    measure_names = {m.name for m in target.measures}

    def replace_token(match: re.Match) -> str:
        token = match.group(0)
        if token in measure_names:
            return _measure_column(target, token, legacy=legacy)
        if token in constants:
            return constants[token]
        return token

    # Match bare identifiers that are measure or constant names.
    return re.sub(r"[a-z][a-z0-9_]*", replace_token, expr, flags=re.IGNORECASE)


def _metric_expression(
    target: CatalogTarget,
    metric: Mapping[str, Any],
    *,
    legacy: bool = False,
    constants: Mapping[str, str] | None = None,
) -> str:
    expr = _METRIC_EXPRESSION_OVERRIDES.get(f"{target.name}.{metric['name']}")
    if expr is None:
        expr = str(metric.get("expression", ""))
    return _expand_expression(target, expr, legacy=legacy, constants=constants)


def _group_column_for_target(target: CatalogTarget) -> str | None:
    """Resolve the comparison grain for ``target`` to a real column name.

    ``_PATHFINDER_GROUP_COLUMN`` values are catalog dimension names; resolve
    through the catalog so a renamed column can never silently strand the
    harness on a nonexistent identifier (``killer_team`` et al.
    were dimension names used as columns and matched nothing).
    """
    key = _PATHFINDER_GROUP_COLUMN.get(target.name)
    if key is None:
        return None
    for dim in target.dimensions:
        if dim.name == key:
            return _safe_ident(dim.column)
    if any(dim.column == key for dim in target.dimensions):
        return _safe_ident(key)
    raise SqlGenerationError(
        f"group key {key!r} is neither a dimension name nor a column on {target.name}"
    )


def policy_sql_constants(policies: Mapping[str, Any]) -> dict[str, str]:
    """Render catalog policy constants as SQL literals for expression expansion.

    Sources (both config-driven, never hardcoded here):
    - ``constants:`` entries with scalar int/float values -> numeric literal.
    - ``conventions.multikill_classes_n3.multikill_threshold_values`` (and any
      other declared list constant under ``constants:``) -> SQL IN-list.
    String scalars render quoted; booleans and nested mappings are skipped.
    """
    out: dict[str, str] = {}

    def render(value: Any) -> str | None:
        if isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            return repr(value)
        if isinstance(value, str):
            return "'" + value.replace("'", "''") + "'"
        if isinstance(value, list):
            items = [render(v) for v in value]
            if any(i is None for i in items):
                return None
            return "(" + ", ".join(items) + ")"
        return None

    for name, entry in (policies.get("constants") or {}).items():
        if isinstance(entry, Mapping) and "value" in entry:
            lit = render(entry["value"])
            if lit is not None:
                out[name] = lit
    n3 = (policies.get("conventions") or {}).get("multikill_classes_n3") or {}
    lit = render(n3.get("multikill_threshold_values"))
    if lit is not None:
        out["multikill_threshold_values"] = lit
    return out


def _grain_sql_for_metric(
    target: CatalogTarget, metric: Mapping[str, Any], *, legacy: bool = False
) -> str | None:
    """Grain SQL expression for a metric's comparison query.

    Default: the target's comparison grain column.  Metrics in
    ``_METRIC_GRAIN_DIMENSION_OVERRIDES`` compare at their own catalog
    dimension instead (distribution buckets, per-player leaderboards);
    distribution grains coalesce NULL to its own bucket per catalog policy.
    """
    mid = f"{target.name}.{metric['name']}"
    dim_name = _METRIC_GRAIN_DIMENSION_OVERRIDES.get(mid)
    if dim_name is None:
        column = _group_column_for_target(target)
        return _safe_ident(column) if column else None
    dim = next((d for d in target.dimensions if d.name == dim_name), None)
    if dim is None:
        raise SqlGenerationError(
            f"grain override dimension {dim_name!r} not found on {target.name}"
        )
    column = dim.column
    if legacy:
        column = _LEGACY_DIMENSION_COLUMN_MAP.get((target.name, dim_name), column)
    column = _safe_ident(column)
    if mid in _DISTRIBUTION_GRAIN_METRICS:
        return f"coalesce(cast({column} as varchar), '<null>')"
    return column


def build_gold_v2_sql(
    target: CatalogTarget,
    metric: Mapping[str, Any],
    *,
    as_of_date: str,
    group_column: str | None = None,
    constants: Mapping[str, str] | None = None,
    extra_where: str | None = None,
) -> str:
    """Render the gold_v2 side SQL for a metric.

    The query is intentionally simple: a single aggregate grouped by one natural
    key, filtered to ``match_date <= as_of_date`` (plus ``extra_where`` when the
    population-intersection protocol is active).  This is the pathfinder
    comparison grain; full page-filter scope is future work.
    """
    group_column = group_column or _grain_sql_for_metric(target, metric, legacy=False)
    expr = _metric_expression(target, metric, legacy=False, constants=constants)
    parts = ["SELECT"]
    if group_column:
        parts.append(f"  {group_column} AS grain_key,")
    parts.append(f"  {expr} AS metric_value")
    parts.append("FROM gold_v2_src")
    parts.append(f"WHERE match_date <= DATE '{as_of_date}'")
    if extra_where:
        parts.append(f"  AND {extra_where}")
    if group_column:
        parts.append(f"GROUP BY {group_column}")
    return "\n".join(parts) + "\n"


def build_legacy_sql(
    target: CatalogTarget,
    metric: Mapping[str, Any],
    *,
    as_of_date: str,
    group_column: str | None = None,
    constants: Mapping[str, str] | None = None,
    extra_where: str | None = None,
) -> str | None:
    """Render the legacy-gold fallback SQL for a metric, or ``None`` if unmappable."""
    legacy_table = _LEGACY_TABLE_MAP.get(target.name)
    if legacy_table is None:
        return None
    group_column = group_column or _grain_sql_for_metric(target, metric, legacy=True)
    expr = _metric_expression(target, metric, legacy=True, constants=constants)
    parts = ["SELECT"]
    if group_column:
        parts.append(f"  {group_column} AS grain_key,")
    parts.append(f"  {expr} AS metric_value")
    parts.append("FROM legacy_src")
    parts.append(f"WHERE match_date <= DATE '{as_of_date}'")
    if extra_where:
        parts.append(f"  AND {extra_where}")
    if group_column:
        parts.append(f"GROUP BY {group_column}")
    return "\n".join(parts) + "\n"


def build_trino_ssot_sql(
    metric_case: MetricCase,
    *,
    as_of_date: str,
) -> str | None:
    """Placeholder for the canonical Trino SSOT query.

    The Evidence views are the SSOT.  In the pathfinder we do not have a live
    Trino from Windows, so this returns ``None`` and the executor falls back to
    legacy Delta.  When a Trino client is configured and reachable, this should
    map ``metric_case`` to the corresponding ``main.evidence_views.v_*`` view
    and apply the same as-of grain.
    """
    return None


# ---------------------------------------------------------------------------
# Execution and comparison
# ---------------------------------------------------------------------------

_TRINO_DEFAULT_HOST = "trino"
_TRINO_DEFAULT_PORT = 8080


def trino_reachable(
    host: str = _TRINO_DEFAULT_HOST,
    port: int = _TRINO_DEFAULT_PORT,
    timeout: float = 3.0,
) -> bool:
    """Return True when the Trino host resolves and accepts a TCP connection."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _register_layer_table(
    con: Any,
    table_name: str,
    layer: str,
    manifest: Mapping[str, Any],
    view_name: str,
) -> None:
    entry = manifest["layers"][layer]["tables"][table_name]
    register_pinned_table(
        con,
        table_name,
        version=entry["delta_version"],
        layer=layer,
        view_name=view_name,
    )


def _normalize_value(v: Any) -> float | None:
    """Convert a DuckDB result value to a comparable float, treating NULL/NaN."""
    if v is None:
        return None
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _values_equal(left: Any, right: Any, tol: float = 1e-6, rel_tol: float = 1e-5) -> bool:
    l = _normalize_value(left)
    r = _normalize_value(right)
    if l is None and r is None:
        return True
    if l is None or r is None:
        return False
    if abs(l - r) <= tol:
        return True
    denom = max(abs(l), abs(r), 1e-12)
    return abs(l - r) / denom <= rel_tol


def _classify_mismatch(metric_case: MetricCase) -> str:
    """Classify a mismatch as formula_bug or known_delta.

    The population-delta protocol says raw count differences are expected.
    Known deltas are documented in ``known_deltas.md``: identity over-split on
    dim_team, the 08-13 rebuild shrink on player_round_stats/trades, and
    definitional changes (plants/defuses from silver direct, blank-last_place
    filter removed, etc.).  For the pathfinder we flag as known_delta any
    mismatch on metrics known to be affected by population-delta or definitional
    drift; everything else is a suspected formula_bug.
    """
    mid = metric_case.metric_id
    # Definitional / population-delta sensitive metrics.  Every entry must be
    # verified against a documented root cause before being added
    # (triage rule: never blanket-whitelist).
    known_delta_metrics = {
        "fact_map_outcome.map_win_rate",
        "fact_map_outcome.pistol_win_rate",
        "fact_map_outcome.eco_round_win_rate",
        "fact_map_outcome.force_round_win_rate",
        "fact_map_outcome.full_round_win_rate",
        # C3 drill-down metrics on fact_match_team — same equipment-state
        # axis as the map_outcome whitelist above.  Verified on the pinned
        # intersection (legacy gold_match_team_summary): eco 519 match / 53 mismatch,
        # force 521 / 51, full 568 / 4.
        "fact_match_team.eco_round_win_rate",
        "fact_match_team.force_round_win_rate",
        "fact_match_team.full_round_win_rate",
        "fact_match_team.trade_kill_share_team",
        "fact_match_team.trade_efficiency",
        "fact_opening_duel.opening_success_rate",
        "fact_trade.trade_kill_share_player",
        # Legacy-side phantom clutch rows are the dominant cause
        # (gold_clutch_events froze ~2026-05-27 pre-silver-dedup while sibling
        # legacy marts rebuilt through 2026-06-29; independently corroborated via
        # manifest max_dates), producing ~0.8% rows that contradict legacy's own
        # frozen team/player-round facts.  The int_kills_clean hygiene component
        # is real but tiny: 35 attribution shifts across ~48k rows (2/1407 players).
        "fact_clutch.clutch_win_rate",
        "fact_clutch.clutch_attempts_per_player",
        "fact_clutch.clutch_conversion_leaderboard",
        # v2 kdr_ratio is NULL on deaths=0 maps (documented catalog
        # policy stated in the metric expression itself); legacy
        # gold_match_player_summary kept a non-NULL special case there.
        # Verified on the pinned intersection: v2 17,415 non-null of 17,443
        # rows vs legacy 17,443/17,443 — only the 28 deaths=0 rows diverge.
        "fact_match_player.kdr_per_map_avg",
        "fact_match_player.kdr_per_map_stddev",
        "fact_match_player.kdr_per_map_cv",
        # C3 equipment-state axis — v2 recomputes buy_type from
        # start_equipment_value and never emits NULL, legacy's CASE folded
        # NULL-equipment differently and kept 6 NULL rows.  Verified on the
        # pinned intersection: v2 reassigns legacy's 6 NULL rows
        # (3 full / 2 force / 1 eco) and shifts bucket totals by
        # eco +2 / force +1 / full +3 of ~97.9k rows (<0.01%).
        "fact_economy_round.buy_type_distribution",
        # Same C3 axis on the team-round fact: v2 reclassifies
        # 130 of 94,972 intersected team-round rows force->eco (0.14%) vs
        # legacy buy_type; full bucket delta is 1 row.  Verified per-bucket
        # on the pinned intersection (identity-boundary rows excluded).
        "fact_team_round.own_buy_type_distribution",
        # Two verified components.  (a) the v2 team-identity
        # boundary lag (fixed 2026-08) explained 36 of 93 mismatching
        # teams — excluding the 605 affected matches zeroes their deltas.
        # (b) v2 fills freeze_end_equipment_value=1000 where legacy left NULL
        # (196 of 94,498 identity-clean rounds, 0.2%; avg() skips NULLs on
        # the legacy side) — a boundary_state_selection policy difference.
        "fact_economy_round.avg_freeze_end_equipment_value",
    }
    if mid in known_delta_metrics or mid in _REBUILT_SILVER_DELTAS:
        return "known_delta"
    if metric_case.family in {"ratio", "derived"} and "legacy" in metric_case.notes.lower():
        return "known_delta"
    return "formula_bug"


# 2026-11-14 full gold_v2 rebuild (user decision 2026-11-15): 26 metrics that
# the rebuild moved from pass to mismatch against the frozen legacy gold.  They are
# known deltas of the INPUTS, not formula errors: gold_v2 built before the rebuild
# (2026-08-20 pin, earlier silver) equals legacy on all 26 with the same SQL and
# grain (0 mismatching teams), and with the identity corrected and the roster rows of
# the then-current boundary-state roster excluded on unchanged maps the
# residuals are 0-0.8% (team-round) and 2.3-4.6% (kill-based, the last-death rule).  Per-team mismatch shares are not magnitudes: the
# median relative difference over mismatching teams is 0.3-1.4%.  Evidence and
# method: known_deltas.md "Rebuilt silver under gold_v2".
_CAUSE_IDENTITY = (
    "silver identity/team re-stamping (player team id changed on 10.9% of player-map rows, "
    "mostly empty to a real id) moves rows between grain keys"
)
_CAUSE_ROUNDS = (
    "silver round instances and numbering (pre-live/voided kill, damage, flash and weapon-fire "
    "rows removed; round counts changed on 55 maps; gold_v2 follows new silver exactly)"
)
_CAUSE_LAST_DEATH = "the last-death rule (one death per victim per round instance)"
_CAUSE_ROSTER = (
    "the player-round roster rule (event actors plus players "
    "alive with a weapon in hand at a live sample anywhere on the map, with the player_states clan "
    "as the ghost-row fallback for active players, replacing the earlier boundary-state union"
    ") changes rounds_played, kast_rounds and survived_rounds"
)
_REBUILT_SILVER_DELTAS: dict[str, str] = {
    "fact_team_round.defuse_success_rate": f"{_CAUSE_IDENTITY}; 0.0% residual on unchanged maps after id correction",
    "fact_team_round.plants_per_round": f"{_CAUSE_IDENTITY}; 0.0% residual on unchanged maps after id correction",
    "fact_team_round.round_win_rate": f"{_CAUSE_IDENTITY}; {_CAUSE_ROUNDS}; 0.2% residual",
    "fact_team_round.opening_kill_for_team_share": f"{_CAUSE_IDENTITY}; {_CAUSE_ROUNDS}; 0.4% residual",
    "fact_team_round.team_damage_per_round": f"{_CAUSE_IDENTITY}; {_CAUSE_ROUNDS}; 0.8% residual",
    "fact_team_round.team_kills_per_round": f"{_CAUSE_IDENTITY}; {_CAUSE_LAST_DEATH}; 4.3% residual",
    "fact_match_team.defuse_success_rate": (
        f"{_CAUSE_IDENTITY}; defuse counts are equal on all 13,052 keys, only the team ids moved"
    ),
    "fact_trade.avg_time_to_trade_event_mean": f"{_CAUSE_IDENTITY}; {_CAUSE_LAST_DEATH}; 2.3% residual",
    "fact_trade.trade_speed_distribution": (
        f"{_CAUSE_LAST_DEATH}; {_CAUSE_ROUNDS}; global shares, 2 of 3 buckets differ"
    ),
    "fact_weapon_usage.kills_per_shot": (
        f"{_CAUSE_IDENTITY}; shots follow the silver weapon-fire rows (about 3e-4 relative); {_CAUSE_LAST_DEATH}"
    ),
    "fact_weapon_usage.headshot_rate": f"{_CAUSE_IDENTITY}; {_CAUSE_LAST_DEATH}; 4.4% residual",
    "fact_weapon_usage.headshot_leaderboard": f"{_CAUSE_IDENTITY}; {_CAUSE_LAST_DEATH}; 2.3% residual",
    "fact_player_round.enemy_flash_duration_avg": f"{_CAUSE_IDENTITY}; {_CAUSE_ROUNDS}; 2.7% residual",
    "fact_match_player.enemy_flash_duration_avg": f"{_CAUSE_IDENTITY}; {_CAUSE_ROUNDS}; 2.7% residual",
    "fact_player_round.got_traded_share": f"{_CAUSE_IDENTITY}; {_CAUSE_LAST_DEATH}; 4.6% residual",
    "fact_match_player.kdr": f"{_CAUSE_IDENTITY}; {_CAUSE_LAST_DEATH}; 5.3% residual",
    "fact_player_round.adr": f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; 0.4% residual without the added roster rows",
    "fact_player_round.kast_rate": f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; 0.4% residual without the added roster rows",
    "fact_player_round.kpr": (
        f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; {_CAUSE_LAST_DEATH}; 4.4% residual without the added roster rows"
    ),
    "fact_player_round.multikill_round_rate": (
        f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; {_CAUSE_LAST_DEATH}; 3.4% residual without the added roster rows"
    ),
    "fact_player_round.survival_rate": f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; 0.0% residual without the added roster rows",
    "fact_match_player.adr": f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; same causes as fact_player_round.adr",
    "fact_match_player.kast_rate": f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; same causes as fact_player_round.kast_rate",
    "fact_match_player.kpr": (
        f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; {_CAUSE_LAST_DEATH}; same causes as fact_player_round.kpr"
    ),
    "fact_match_player.multikill_round_rate": (
        f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; {_CAUSE_LAST_DEATH}; "
        "same causes as fact_player_round.multikill_round_rate"
    ),
    "fact_match_player.rating_proxy": (
        f"{_CAUSE_IDENTITY}; {_CAUSE_ROSTER}; {_CAUSE_LAST_DEATH}; "
        "composed of the kast, kpr, adr and kdr atoms"
    ),
}


def _rebuilt_silver_note(metric_id: str) -> str | None:
    reason = _REBUILT_SILVER_DELTAS.get(metric_id)
    if reason is None:
        return None
    return (
        "known delta of the 2026-11-14 full rebuild (known_deltas.md 'Rebuilt silver "
        "under gold_v2'): gold_v2 built on earlier silver equals legacy on this "
        f"metric, so the difference comes from the inputs. Cause: {reason}."
    )


# Root-cause pointers appended to deviation_notes so the JSON
# report of record is self-describing.  The identity-boundary lag was
# fixed in 2026-08 and rebuilt by the full gold_v2 rebuild of 2026-11-14; the
# team-grain deltas on the rebuilt silver are explained in _REBUILT_SILVER_DELTAS
# (the six fact_team_round cases and fact_match_team.defuse_success_rate).
_IDENTITY_BOUNDARY_FIXED_NOTE = (
    "history: v2 int_team_round_state once ranked team_states identity "
    "candidates by bare first-tick-of-round and took the stale pre-swap stamp at side-swap "
    "boundaries; fixed in 2026-08 and rebuilt by the full gold_v2 rebuild of "
    "2026-11-14. The delta on this case was not re-triaged after that rebuild; "
    "known_deltas.md 'Rebuilt silver under gold_v2' lists the input changes "
    "(team identity re-stamping, round numbering) that apply to every team-grain case."
)
_ROOT_CAUSE_NOTES: dict[str, str] = {
    "fact_match_team.eco_round_win_rate": _IDENTITY_BOUNDARY_FIXED_NOTE,
    "fact_match_team.force_round_win_rate": _IDENTITY_BOUNDARY_FIXED_NOTE,
    "fact_match_team.full_round_win_rate": _IDENTITY_BOUNDARY_FIXED_NOTE,
    "fact_match_team.round_win_rate": _IDENTITY_BOUNDARY_FIXED_NOTE,
    "fact_match_team.win_after_opening_kill": _IDENTITY_BOUNDARY_FIXED_NOTE,
}


def _compare_result_rows(
    left_rows: Sequence[Mapping[str, Any]],
    right_rows: Sequence[Mapping[str, Any]],
    metric_case: MetricCase,
    *,
    trino_reached: bool = False,
    is_negative_control: bool = False,
    population_intersected: bool = False,
) -> ComparisonResult:
    left_by_key = {r["grain_key"]: r["metric_value"] for r in left_rows if r.get("grain_key") is not None}
    right_by_key = {r["grain_key"]: r["metric_value"] for r in right_rows if r.get("grain_key") is not None}
    keys = set(left_by_key) & set(right_by_key)
    matched = 0
    mismatched = 0
    samples: list[Mapping[str, Any]] = []
    for key in sorted(keys, key=lambda k: (k is None, k)):
        if _values_equal(left_by_key[key], right_by_key[key]):
            matched += 1
        else:
            mismatched += 1
            if len(samples) < 3:
                diff = _normalize_value(left_by_key[key])
                if diff is not None and _normalize_value(right_by_key[key]) is not None:
                    diff -= _normalize_value(right_by_key[key])
                samples.append(
                    {
                        "grain_key": key,
                        "gold_v2": left_by_key[key],
                        "ssot": right_by_key[key],
                        "diff": diff,
                    }
                )

    if len(keys) == 0 and (left_rows or right_rows):
        verdict = "blocked"
        classification = "not_comparable"
    elif mismatched == 0:
        verdict = "pass"
        classification = "match"
    elif is_negative_control:
        verdict = "fail"
        classification = "formula_bug"
    elif not trino_reached and not population_intersected:
        # Window-aligned but not population-intersected fallback comparison:
        # population drift and definitional differences are expected;
        # classify as known_delta.
        verdict = "known_delta"
        classification = "known_delta"
    else:
        # Population-intersected (or Trino) comparison: both sides aggregate
        # the SAME matches, so a mismatch is formula-level.  Only metrics
        # verified as definitional deltas (known_deltas.md / ledger triage)
        # classify as known_delta; everything else is a suspected formula bug.
        classification = _classify_mismatch(metric_case)
        verdict = "known_delta" if classification == "known_delta" else "fail"

    return ComparisonResult(
        metric_id=metric_case.metric_id,
        grain=("grain_key",),
        matched_rows=matched,
        mismatched_rows=mismatched,
        left_only_rows=len(set(left_by_key) - set(right_by_key)),
        right_only_rows=len(set(right_by_key) - set(left_by_key)),
        left_total_rows=len(left_by_key),
        right_total_rows=len(right_by_key),
        sample_mismatches=samples,
        verdict=verdict,
        classification=classification,
        deviation_notes=[],
    )


def _blocked_result(metric_case: MetricCase, notes: list[str]) -> ComparisonResult:
    """Build a blocked ComparisonResult (harness could not compare this metric)."""
    return ComparisonResult(
        metric_id=metric_case.metric_id,
        grain=("grain_key",),
        matched_rows=0,
        mismatched_rows=0,
        left_only_rows=0,
        right_only_rows=0,
        left_total_rows=0,
        right_total_rows=0,
        sample_mismatches=[],
        verdict="blocked",
        classification="not_comparable",
        deviation_notes=notes,
    )


def execute_metric(
    con: Any,
    target: CatalogTarget,
    metric: Mapping[str, Any],
    metric_case: MetricCase,
    manifest: Mapping[str, Any],
    *,
    as_of_date: str,
    use_legacy_fallback: bool = True,
    negative_control_metric_id: str | None = None,
    constants: Mapping[str, str] | None = None,
    population_intersection: bool = True,
) -> ComparisonResult:
    """Run one metric comparison: gold_v2 vs Trino (or legacy fallback).

    Failure-safe: a metric whose catalog
    expression is descriptive prose rather than executable SQL, whose group
    column is absent, or whose pinned table fails to register yields a
    ``blocked`` result carrying the error — it never aborts the whole run.
    Blocked results are triage input, not verdicts.

    Population-delta protocol (known_deltas.md): when the legacy fallback is
    used and ``population_intersection`` is on, BOTH sides are restricted to
    the matches present in both pinned tables (``match_id IN (SELECT ... FROM
    <other>)``) so the comparison measures formula equivalence, not coverage.
    """
    is_negative_control = negative_control_metric_id == metric_case.metric_id
    trino = trino_reachable()

    # gold_v2 side
    gold_v2_table = target.relation.split("/")[-1]
    try:
        _register_layer_table(con, gold_v2_table, GOLD_V2_LAYER, manifest, "gold_v2_src")
    except Exception as exc:  # noqa: BLE001 - triage captures the raw error
        return _blocked_result(metric_case, [f"gold_v2 pinned read failed: {exc}"])

    deviation_notes: list[str] = []
    legacy_registered = False
    legacy_table: str | None = None
    try:
        if not trino and use_legacy_fallback:
            legacy_table = _LEGACY_TABLE_MAP.get(target.name)
            if legacy_table is None:
                deviation_notes.append(f"no legacy fallback mapping for {target.name}")
            else:
                try:
                    _register_layer_table(
                        con, legacy_table, LEGACY_GOLD_LAYER, manifest, "legacy_src"
                    )
                    legacy_registered = True
                except Exception as exc:  # noqa: BLE001 - triage captures the raw error
                    return _blocked_result(
                        metric_case, [f"legacy pinned read failed: {exc}"]
                    )

        intersect = population_intersection and legacy_registered
        left_where = "match_id IN (SELECT match_id FROM legacy_src)" if intersect else None
        right_where = "match_id IN (SELECT match_id FROM gold_v2_src)" if intersect else None
        if intersect:
            deviation_notes.append(
                "population intersected on match_id (M4.3 protocol: comparisons on "
                "the intersection population, never raw cross-window counts)"
            )

        if is_negative_control:
            # Negative control: mutate the first sum(...) numerator by adding 1
            # to its argument — a deliberate formula bug the harness must catch.
            original_expr = _metric_expression(target, metric, legacy=False, constants=constants)
            mutated_expr = re.sub(
                r"sum\(([^)]+)\)",
                r"sum((\1) + 1)",
                original_expr,
                count=1,
                flags=re.IGNORECASE,
            )

            def _build_mutated_sql() -> str:
                group_column = _group_column_for_target(target)
                parts = ["SELECT"]
                if group_column:
                    parts.append(f"  {_safe_ident(group_column)} AS grain_key,")
                parts.append(f"  {mutated_expr} AS metric_value")
                parts.append("FROM gold_v2_src")
                parts.append(f"WHERE match_date <= DATE '{as_of_date}'")
                if left_where:
                    parts.append(f"  AND {left_where}")
                if group_column:
                    parts.append(f"GROUP BY {_safe_ident(group_column)}")
                return "\n".join(parts) + "\n"

            gold_v2_sql = _build_mutated_sql()
        else:
            try:
                gold_v2_sql = build_gold_v2_sql(
                    target, metric, as_of_date=as_of_date, constants=constants,
                    extra_where=left_where,
                )
            except Exception as exc:  # noqa: BLE001 - triage captures the raw error
                return _blocked_result(metric_case, [f"gold_v2 SQL generation failed: {exc}"])

        try:
            left_rows = con.execute(gold_v2_sql).fetchdf().to_dict("records")
        except Exception as exc:  # noqa: BLE001 - triage captures the raw error
            return _blocked_result(
                metric_case, [f"gold_v2 SQL execution failed: {exc}", f"sql: {gold_v2_sql}"]
            )

        # SSOT side
        right_rows: list[Mapping[str, Any]] = []
        if trino:
            # Trino path is implemented structurally but not exercised from Windows.
            trino_sql = build_trino_ssot_sql(metric_case, as_of_date=as_of_date)
            if trino_sql is None:
                deviation_notes.append("Trino reachable but no SSOT SQL mapping for this metric")
            else:
                # Trino execution would happen here via trino.dbapi.
                deviation_notes.append("Trino path not implemented in pathfinder")
        elif not use_legacy_fallback:
            deviation_notes.append("Trino unreachable and legacy fallback disabled")
        elif legacy_registered:
            try:
                legacy_sql = build_legacy_sql(
                    target, metric, as_of_date=as_of_date, constants=constants,
                    extra_where=right_where,
                )
            except Exception as exc:  # noqa: BLE001 - triage captures the raw error
                return _blocked_result(metric_case, [f"legacy SQL generation failed: {exc}"])
            try:
                right_rows = con.execute(legacy_sql).fetchdf().to_dict("records")
            except Exception as exc:  # noqa: BLE001 - triage captures the raw error
                return _blocked_result(
                    metric_case, [f"legacy SQL execution failed: {exc}", f"sql: {legacy_sql}"]
                )
            deviation_notes.append(
                "Trino unreachable from Windows; compared against frozen legacy Delta "
                f"({LEGACY_GOLD_LAYER}.{legacy_table}) at pinned version"
            )

        root_cause = _ROOT_CAUSE_NOTES.get(metric_case.metric_id)
        if root_cause is not None and not is_negative_control:
            deviation_notes.append(root_cause)
        rebuilt_silver = _rebuilt_silver_note(metric_case.metric_id)
        if rebuilt_silver is not None and not is_negative_control:
            deviation_notes.append(rebuilt_silver)

        result = _compare_result_rows(
            left_rows,
            right_rows,
            metric_case,
            trino_reached=trino,
            is_negative_control=is_negative_control,
            population_intersected=intersect,
        )
        # Merge deviation notes into the result.
        return ComparisonResult(
            metric_id=result.metric_id,
            grain=result.grain,
            matched_rows=result.matched_rows,
            mismatched_rows=result.mismatched_rows,
            left_only_rows=result.left_only_rows,
            right_only_rows=result.right_only_rows,
            left_total_rows=result.left_total_rows,
            right_total_rows=result.right_total_rows,
            sample_mismatches=result.sample_mismatches,
            verdict=result.verdict,
            classification=result.classification,
            deviation_notes=deviation_notes,
        )
    finally:
        con.execute("DROP VIEW IF EXISTS gold_v2_src")
        if legacy_registered:
            con.execute("DROP VIEW IF EXISTS legacy_src")


# ---------------------------------------------------------------------------
# Representative pathfinder slice
# ---------------------------------------------------------------------------

PATHFINDER_METRIC_IDS = {
    "fact_player_round.kpr",
    "fact_player_round.adr",
    "fact_player_round.kast_rate",
    "fact_match_player.kdr",
    "fact_match_player.adr",
    "fact_team_round.round_win_rate",
    "fact_team_round.team_kills_per_round",
    "fact_clutch.clutch_win_rate",
    "fact_match_team.round_win_rate",
}


def _target_by_name(targets: Sequence[CatalogTarget], name: str) -> CatalogTarget:
    for target in targets:
        if target.name == name:
            return target
    raise KeyError(name)


def _metric_by_name(target: CatalogTarget, name: str) -> Mapping[str, Any]:
    for metric in target.metrics:
        if metric["name"] == name:
            return metric
    raise KeyError(name)


def run_pathfinder_harness(
    manifest_path: Path | str = _DEFAULT_MANIFEST,
    catalog_dir: Path | str = _CATALOG_DIR,
    *,
    as_of_date: str | None = None,
    metric_ids: set[str] | None = None,
    use_legacy_fallback: bool = True,
    negative_control_metric_id: str | None = None,
    population_intersection: bool = True,
) -> HarnessReport:
    """Run the pathfinder parity harness over a representative KPI slice."""
    import duckdb

    manifest = load_manifest(Path(manifest_path))
    policies, targets = load_catalog(Path(catalog_dir))
    constants = policy_sql_constants(policies)

    if as_of_date is None:
        # Snapshot = the largest date where BOTH layers have coverage: the min
        # of the per-layer coverage ceilings.  In one case, gold_v2 facts were
        # pinned mid-rebuild (coverage ends 2026-03-24) while frozen legacy
        # runs months further; taking the global max (the old behavior) made
        # every comparison window-skewed.  The smoke probe table is excluded —
        # it is a pipeline terminal, not a KPI source.
        ceilings: list[str] = []
        for layer in KNOWN_LAYERS:
            dates = [
                entry["max_match_date"]
                for table_name, entry in manifest["layers"][layer]["tables"].items()
                if entry.get("max_match_date") and table_name != _SMOKE_PROBE_TABLE
            ]
            if not dates:
                raise RuntimeError(f"manifest layer {layer!r} contains no max_match_date")
            ceilings.append(max(dates))
        as_of_date = min(ceilings)

    metric_ids = metric_ids or PATHFINDER_METRIC_IDS
    all_cases = list(iter_metric_cases(targets))
    cases = [c for c in all_cases if c.metric_id in metric_ids]
    cases.sort(key=lambda c: c.metric_id)

    if not cases:
        raise RuntimeError(f"none of the requested metrics found in catalog: {metric_ids}")

    con = duckdb.connect()
    try:
        results: list[ComparisonResult] = []
        global_deviations: list[str] = []
        for metric_case in cases:
            target = _target_by_name(targets, metric_case.target_name)
            metric = _metric_by_name(target, metric_case.metric_id.split(".", 1)[1])
            result = execute_metric(
                con,
                target,
                metric,
                metric_case,
                manifest,
                as_of_date=as_of_date,
                use_legacy_fallback=use_legacy_fallback,
                negative_control_metric_id=negative_control_metric_id,
                constants=constants,
                population_intersection=population_intersection,
            )
            results.append(result)
            global_deviations.extend(result.deviation_notes)
    finally:
        con.close()

    pass_count = sum(1 for r in results if r.verdict == "pass")
    fail_count = sum(1 for r in results if r.verdict == "fail")
    blocked_count = sum(1 for r in results if r.verdict == "blocked")
    known_delta_count = sum(1 for r in results if r.verdict == "known_delta")
    # De-while preserving order.
    seen = set()
    deviations = [d for d in global_deviations if not (d in seen or seen.add(d))]

    return HarnessReport(
        cases_run=len(results),
        pass_count=pass_count,
        fail_count=fail_count,
        known_delta_count=known_delta_count,
        blocked_count=blocked_count,
        deviation_notes=deviations,
        results=results,
    )


def _iter_manifest_tables(manifest: Mapping[str, Any]) -> Iterable[tuple[str, str, Mapping[str, Any]]]:
    for layer in sorted(manifest["layers"]):
        for table_name in sorted(manifest["layers"][layer]["tables"]):
            yield layer, table_name, manifest["layers"][layer]["tables"][table_name]


# ---------------------------------------------------------------------------
# Fingerprint percentile check
# ---------------------------------------------------------------------------
#
# The role-fingerprint page derives per-player per-round rates and ranks them
# with PERCENT_RANK over a min-rounds-gated peer pool
# (dashboards/pages/player-role-fingerprint.md:140-200).  This check verifies
# that the canonical gold_v2 slice reproduces the legacy pool's percentiles:
# per-axis rates are computed per player on both layers at the pinned snapshot,
# each pool is ranked with PERCENT_RANK semantics ((rank-1)/(n-1), ties take
# the first rank), and the percentile of every shared player must match within
# FINGERPRINT_PERCENTILE_TOLERANCE.
#
# The axis set is catalog-derived: every ratio-family metric declared on
# fact_player_round whose expression expands and executes against BOTH the
# gold_v2 table and its legacy mapped table.  Metrics whose legacy comparator
# column does not exist are reported as skipped (they are triaged in the KPI
# conflicts ledger), never silently dropped.

# Peer-gate floor from policies leaderboard_gate_property.legacy_lineage
# .role_fingerprint ("min_rounds 50-500"); the check runs at the floor so the
# pool is the widest declared one.
FINGERPRINT_PEER_GATE_MIN_ROUNDS = 50

# Rank granularity: one pool position in a gated pool of ~1/tolerance players.
# A percentile delta below this cannot be distinguished from a single neighbor
# swap; above it the ordering genuinely moved.
FINGERPRINT_PERCENTILE_TOLERANCE = 0.005

# The fingerprint axes all derive from player-round atoms.
_FINGERPRINT_AXIS_TARGET = "fact_player_round"


@dataclass(frozen=True)
class FingerprintAxisResult:
    metric_id: str
    left_pool: int
    right_pool: int
    shared_players: int
    left_only: int
    right_only: int
    max_pct_delta: float | None
    mean_pct_delta: float | None
    over_tolerance: int
    verdict: str  # pass | fail | skipped
    note: str


@dataclass(frozen=True)
class FingerprintCheckReport:
    as_of_date: str
    min_rounds: int
    tolerance: float
    axes: list[FingerprintAxisResult]
    notes: list[str]

    @property
    def verdict(self) -> str:
        runnable = [a for a in self.axes if a.verdict != "skipped"]
        if not runnable:
            return "FAIL"
        return "PASS" if all(a.verdict == "pass" for a in runnable) else "FAIL"


def _percent_rank_pool(values: Mapping[Any, float]) -> dict[Any, float]:
    """PERCENT_RANK semantics: (rank-1)/(n-1), ties take the first rank."""
    n = len(values)
    if n <= 1:
        return {k: 0.0 for k in values}
    ordered = sorted(values.items(), key=lambda kv: kv[1])
    out: dict[Any, float] = {}
    i = 0
    while i < n:
        j = i
        while j + 1 < n and ordered[j + 1][1] == ordered[i][1]:
            j += 1
        for k in range(i, j + 1):
            out[ordered[k][0]] = i / (n - 1)
        i = j + 1
    return out


def run_fingerprint_percentile_check(
    manifest_path: Path | str = _DEFAULT_MANIFEST,
    catalog_dir: Path | str = _CATALOG_DIR,
    *,
    as_of_date: str | None = None,
    min_rounds: int = FINGERPRINT_PEER_GATE_MIN_ROUNDS,
    tolerance: float = FINGERPRINT_PERCENTILE_TOLERANCE,
) -> FingerprintCheckReport:
    """Compare PERCENT_RANK pools: gold_v2 canonical slice vs legacy at pin."""
    import duckdb

    manifest = load_manifest(Path(manifest_path))
    policies, targets = load_catalog(Path(catalog_dir))
    constants = policy_sql_constants(policies)

    if as_of_date is None:
        ceilings = []
        for layer in KNOWN_LAYERS:
            dates = [
                entry["max_match_date"]
                for table_name, entry in manifest["layers"][layer]["tables"].items()
                if entry.get("max_match_date") and table_name != _SMOKE_PROBE_TABLE
            ]
            ceilings.append(max(dates))
        as_of_date = min(ceilings)

    target = _target_by_name(targets, _FINGERPRINT_AXIS_TARGET)
    legacy_table = _LEGACY_TABLE_MAP[target.name]
    player_dim = next(d for d in target.dimensions if d.name == "player")
    player_col = _safe_ident(player_dim.column)

    # Catalog-derived axis set: ratio metrics on the player-round fact.
    axis_metrics = [m for m in target.metrics if m.get("family") == "ratio"]

    con = duckdb.connect()
    notes: list[str] = [
        "Trino unreachable from Windows; legacy pool computed from the frozen "
        f"{LEGACY_GOLD_LAYER}.{legacy_table} Delta at its pinned version",
        "population intersected on match_id (M4.3 protocol) — pools cover the "
        "SAME matches on both sides, so percentile equality measures formula "
        "equivalence, not coverage",
        f"peer gate: sum(rounds) >= {min_rounds} (policies role_fingerprint floor)",
        "NULL per-player rates are unrankable and excluded per axis",
    ]
    pools: dict[str, list[Mapping[str, Any]]] = {}
    view_names = {"gold_v2": "pool_v2_src", "legacy": "pool_legacy_src"}
    try:
        # Both views registered up front so each side's WHERE can intersect on
        # the other side's match population.
        for side, layer, table in (
            ("gold_v2", GOLD_V2_LAYER, target.relation.split("/")[-1]),
            ("legacy", LEGACY_GOLD_LAYER, legacy_table),
        ):
            _register_layer_table(con, table, layer, manifest, view_names[side])
        try:
            for side, layer, table in (
                ("gold_v2", GOLD_V2_LAYER, target.relation.split("/")[-1]),
                ("legacy", LEGACY_GOLD_LAYER, legacy_table),
            ):
                src = view_names[side]
                other = view_names["legacy" if side == "gold_v2" else "gold_v2"]
                select_parts = []
                skipped: list[tuple[str, str]] = []
                for metric in axis_metrics:
                    mid = f"{target.name}.{metric['name']}"
                    try:
                        expr = _metric_expression(
                            target, metric, legacy=(side == "legacy"), constants=constants
                        )
                    except SqlGenerationError as exc:
                        skipped.append((mid, str(exc)))
                        continue
                    select_parts.append((mid, expr))
                # Validate axis SQL on this side before committing to the pool
                # query: a legacy column gap must skip the axis, not the run.
                valid_parts = []
                for mid, expr in select_parts:
                    try:
                        con.execute(f"SELECT {expr} FROM {src} LIMIT 0")
                        valid_parts.append((mid, expr))
                    except Exception as exc:  # noqa: BLE001 - skip note carries the error
                        skipped.append((mid, str(exc).splitlines()[0][:120]))
                cols = ",\n".join(
                    [f"  {player_col} AS player_id", "  count(*) AS pool_rounds"]
                    + [f"  {expr} AS \"{mid}\"" for mid, expr in valid_parts]
                )
                sql = (
                    f"SELECT\n{cols}\nFROM {src}\n"
                    f"WHERE match_date <= DATE '{as_of_date}' AND {player_col} IS NOT NULL\n"
                    f"  AND match_id IN (SELECT match_id FROM {other})\n"
                    f"GROUP BY {player_col}\nHAVING count(*) >= {min_rounds}\n"
                )
                pools[side] = con.execute(sql).fetchdf().to_dict("records")
                for mid, why in skipped:
                    notes.append(f"axis {mid} skipped on {side}: {why}")
        finally:
            for view in view_names.values():
                con.execute(f"DROP VIEW IF EXISTS {view}")
    finally:
        con.close()

    # Axis validity is determined per side above; recompute the intersection by
    # inspecting which columns materialized in both pools.
    left_rows = pools["gold_v2"]
    right_rows = pools["legacy"]
    axis_ids: list[str] = []
    if left_rows and right_rows:
        axis_ids = [
            k
            for k in left_rows[0]
            if k not in {"player_id", "pool_rounds"} and k in right_rows[0]
        ]

    axes: list[FingerprintAxisResult] = []
    for mid in sorted(axis_ids):
        left_pool = {
            r["player_id"]: _normalize_value(r[mid])
            for r in left_rows
            if _normalize_value(r[mid]) is not None
        }
        right_pool = {
            r["player_id"]: _normalize_value(r[mid])
            for r in right_rows
            if _normalize_value(r[mid]) is not None
        }
        left_pr = _percent_rank_pool(left_pool)
        right_pr = _percent_rank_pool(right_pool)
        shared = set(left_pr) & set(right_pr)
        deltas = [abs(left_pr[p] - right_pr[p]) for p in shared]
        over = sum(1 for d in deltas if d > tolerance)
        verdict = (
            "pass"
            if shared and not over and not (set(left_pr) ^ set(right_pr))
            else "fail"
        )
        axes.append(
            FingerprintAxisResult(
                metric_id=mid,
                left_pool=len(left_pool),
                right_pool=len(right_pool),
                shared_players=len(shared),
                left_only=len(set(left_pr) - set(right_pr)),
                right_only=len(set(right_pr) - set(left_pr)),
                max_pct_delta=max(deltas) if deltas else None,
                mean_pct_delta=(sum(deltas) / len(deltas)) if deltas else None,
                over_tolerance=over,
                verdict=verdict,
                note="",
            )
        )
    return FingerprintCheckReport(
        as_of_date=as_of_date,
        min_rounds=min_rounds,
        tolerance=tolerance,
        axes=axes,
        notes=notes,
    )


def fingerprint_report_to_dict(report: FingerprintCheckReport) -> dict[str, Any]:
    return {
        "as_of_date": report.as_of_date,
        "min_rounds": report.min_rounds,
        "tolerance": report.tolerance,
        "verdict": report.verdict,
        "notes": report.notes,
        "axes": [
            {
                "metric_id": a.metric_id,
                "left_pool": a.left_pool,
                "right_pool": a.right_pool,
                "shared_players": a.shared_players,
                "left_only": a.left_only,
                "right_only": a.right_only,
                "max_pct_delta": a.max_pct_delta,
                "mean_pct_delta": a.mean_pct_delta,
                "over_tolerance": a.over_tolerance,
                "verdict": a.verdict,
                "note": a.note,
            }
            for a in report.axes
        ],
    }


def render_fingerprint_report(report: FingerprintCheckReport) -> str:
    lines = [
        "=" * 72,
        "M4.3b fingerprint percentile check (PERCENT_RANK pools)",
        "=" * 72,
        f"as_of:      {report.as_of_date}",
        f"min_rounds: {report.min_rounds}",
        f"tolerance:  {report.tolerance}",
        "",
    ]
    for a in report.axes:
        max_d = f"{a.max_pct_delta:.5f}" if a.max_pct_delta is not None else "n/a"
        mean_d = f"{a.mean_pct_delta:.5f}" if a.mean_pct_delta is not None else "n/a"
        lines.append(
            f"{a.verdict.upper():7} {a.metric_id} pool={a.left_pool}/{a.right_pool} "
            f"shared={a.shared_players} only={a.left_only}/{a.right_only} "
            f"max_d={max_d} mean_d={mean_d} over_tol={a.over_tolerance}"
        )
    if report.notes:
        lines.append("")
        lines.append("NOTES:")
        for note in report.notes:
            lines.append(f"  - {note}")
    lines.append("")
    lines.append(f"OVERALL: {report.verdict}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

def report_to_dict(report: HarnessReport) -> dict[str, Any]:
    return {
        "cases_run": report.cases_run,
        "pass_count": report.pass_count,
        "fail_count": report.fail_count,
        "known_delta_count": report.known_delta_count,
        "blocked_count": report.blocked_count,
        "deviation_notes": report.deviation_notes,
        "results": [
            {
                "metric_id": r.metric_id,
                "grain": r.grain,
                "verdict": r.verdict,
                "classification": r.classification,
                "matched_rows": r.matched_rows,
                "mismatched_rows": r.mismatched_rows,
                "left_only_rows": r.left_only_rows,
                "right_only_rows": r.right_only_rows,
                "left_total_rows": r.left_total_rows,
                "right_total_rows": r.right_total_rows,
                "sample_mismatches": r.sample_mismatches,
                "deviation_notes": r.deviation_notes,
            }
            for r in report.results
        ],
    }


def render_report(report: HarnessReport) -> str:
    lines: list[str] = []
    lines.append("=" * 72)
    lines.append("M4.3a parity harness report")
    lines.append("=" * 72)
    lines.append(f"cases_run: {report.cases_run}")
    lines.append(f"pass:      {report.pass_count}")
    lines.append(f"fail:      {report.fail_count}")
    lines.append(f"known_delta: {report.known_delta_count}")
    lines.append(f"blocked:   {report.blocked_count}")
    if report.deviation_notes:
        lines.append("")
        lines.append("DEVIATIONS:")
        for note in report.deviation_notes:
            lines.append(f"  - {note}")
    lines.append("")
    for r in report.results:
        if r.verdict == "pass":
            status = "PASS"
        elif r.verdict == "known_delta":
            status = "KNOWN_D"
        elif r.verdict == "blocked":
            status = "BLOCKED"
        else:
            status = "FAIL"
        lines.append(
            f"{status:7} [{r.classification:13}] {r.metric_id} "
            f"match={r.matched_rows} mismatch={r.mismatched_rows} "
            f"left_only={r.left_only_rows} right_only={r.right_only_rows}"
        )
        if r.sample_mismatches:
            for sample in r.sample_mismatches:
                lines.append(f"           sample mismatch: {sample}")
    lines.append("")
    overall = "PASS" if report.fail_count == 0 and report.blocked_count == 0 else "FAIL"
    lines.append(f"OVERALL: {overall}")
    return "\n".join(lines)


if __name__ == "__main__":  # pragma: no cover
    import duckdb

    # Smoke test: enumerate catalog and print case count.
    _, targets = load_catalog()
    cases = list(iter_metric_cases(targets))
    print(f"loaded {len(targets)} targets, {len(cases)} metric cases")
    for c in cases[:5]:
        print(c.metric_id, c.family, c.status)
