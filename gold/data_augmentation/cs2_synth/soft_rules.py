from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date, datetime
from typing import Any, Iterable, Mapping, Sequence

from .config import SyntheticConfig


@dataclass(frozen=True)
class SoftRuleMetric:
    table: str
    metric: str
    observed: Any
    target: Any
    generated: Any
    drift: float | None
    tolerance: float
    status: str
    severity: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_soft_rule_report(
    table_records: Mapping[str, Iterable[Mapping[str, Any]]],
    *,
    profile: Mapping[str, Any] | None = None,
    config: SyntheticConfig | None = None,
) -> dict[str, Any]:
    config = (config or SyntheticConfig()).validated()
    tables = {table: [dict(row) for row in rows] for table, rows in table_records.items()}
    metrics = _build_metrics(tables, profile=profile, config=config)
    return {
        "artifact_type": "cs2_synth.soft_rule_report",
        "version": 1,
        "status": _report_status(metrics),
        "soft_rule_config": config.soft_rules.to_dict()
        if hasattr(config.soft_rules, "to_dict")
        else asdict(config.soft_rules),
        "rare_case_config": asdict(config.rare_cases),
        "metrics": [metric.to_dict() for metric in metrics],
    }


def soft_rule_findings(
    soft_rule_report: Mapping[str, Any],
) -> tuple[Mapping[str, Any], ...]:
    findings = []
    for metric in soft_rule_report.get("metrics", ()):
        if not isinstance(metric, Mapping):
            continue
        if metric.get("status") not in {"drift", "failed"}:
            continue
        findings.append(
            {
                "severity": metric.get("severity", "soft_warning"),
                "rule": "soft_rule.distribution_drift",
                "table": metric.get("table"),
                "column": None,
                "message": (
                    f"{metric.get('metric')} drift {metric.get('drift')} "
                    f"exceeds tolerance {metric.get('tolerance')}."
                ),
                "context": dict(metric),
            }
        )
    return tuple(findings)


def _build_metrics(
    tables: Mapping[str, list[dict[str, Any]]],
    *,
    profile: Mapping[str, Any] | None,
    config: SyntheticConfig,
) -> tuple[SoftRuleMetric, ...]:
    metric_specs: list[tuple[str, str, Any, Any, str]] = [
        ("gold_player_round_stats", "map_distribution", _distribution(_match_map_values(tables, "map_name")), _target_distribution(profile, "map_name"), "distribution"),
        ("gold_player_round_stats", "event_name_distribution", _distribution(_match_map_values(tables, "event_name")), _target_distribution(profile, "event_name"), "distribution"),
        ("gold_player_round_stats", "event_key_distribution", _distribution(_match_map_values(tables, "event_key")), _target_distribution(profile, "event_key"), "distribution"),
        ("gold_player_round_stats", "match_date_distribution", _distribution(_date_bucket_values(_match_map_values(tables, "match_date"))), _target_distribution(profile, "match_date"), "distribution"),
        ("gold_player_round_stats", "round_count_distribution", _round_count_distribution(tables), _target_round_counts(profile), "distribution"),
        ("gold_team_round_stats", "side_balance", _distribution(row.get("side_name") for row in tables.get("gold_team_round_stats", ())), _target_distribution(profile, "side_name"), "distribution"),
        ("gold_economy_round", "buy_type_distribution", _distribution(row.get("buy_type") for row in tables.get("gold_economy_round", ())), _target_distribution(profile, "buy_type", table_name="gold_economy_round"), "distribution"),
        ("gold_objective_events", "objective_outcome_distribution", _distribution(row.get("objective_outcome") for row in tables.get("gold_objective_events", ())), _target_distribution(profile, "objective_outcome", table_name="gold_objective_events"), "distribution"),
        ("gold_round_timeline_summary", "timeline_profile_distribution", _distribution(row.get("round_timeline_profile") for row in tables.get("gold_round_timeline_summary", ())), _target_distribution(profile, "round_timeline_profile", table_name="gold_round_timeline_summary"), "distribution"),
        ("gold_clutch_events", "clutch_label_distribution", _distribution(row.get("clutch_state_label") for row in tables.get("gold_clutch_events", ())), _target_distribution(profile, "clutch_state_label", table_name="gold_clutch_events"), "distribution"),
        ("gold_clutch_events", "clutch_win_rate", _rate(tables.get("gold_clutch_events", ()), "clutch_win"), _target_numeric(profile, "clutch_win", table_name="gold_clutch_events"), "scalar"),
        ("gold_trades", "trade_bucket_distribution", _distribution(row.get("trade_speed_bucket") for row in tables.get("gold_trades", ())), _target_distribution(profile, "trade_speed_bucket", table_name="gold_trades"), "distribution"),
        ("gold_trades", "avg_time_to_trade_seconds", _average(row.get("time_to_trade_seconds") for row in tables.get("gold_trades", ())), _target_numeric(profile, "time_to_trade_seconds", table_name="gold_trades"), "scalar"),
        ("gold_weapon_usage", "weapon_distribution", _distribution(row.get("weapon") for row in tables.get("gold_weapon_usage", ())), _target_distribution(profile, "weapon", table_name="gold_weapon_usage"), "distribution"),
        ("gold_weapon_usage", "weapon_class_distribution", _distribution(row.get("weapon_class_name") for row in tables.get("gold_weapon_usage", ())), _target_distribution(profile, "weapon_class_name", table_name="gold_weapon_usage"), "distribution"),
        ("gold_weapon_usage", "headshot_rate", _safe_rate(sum(_as_int(row.get("headshot_kills")) for row in tables.get("gold_weapon_usage", ())), sum(_as_int(row.get("kills")) for row in tables.get("gold_weapon_usage", ()))), _target_numeric(profile, "headshot_rate", table_name="gold_weapon_usage"), "scalar"),
        ("gold_damage_sources", "avg_damage", _average(row.get("total_damage") for row in tables.get("gold_damage_sources", ())), _target_numeric(profile, "total_damage", table_name="gold_damage_sources"), "scalar"),
        ("gold_damage_sources", "damage_weapon_class_distribution", _distribution(row.get("weapon_class_name") for row in tables.get("gold_damage_sources", ())), _target_distribution(profile, "weapon_class_name", table_name="gold_damage_sources"), "distribution"),
        ("gold_utility_impact", "avg_grenades_thrown", _average(row.get("grenades_thrown") for row in tables.get("gold_utility_impact", ())), _target_numeric(profile, "grenades_thrown", table_name="gold_utility_impact"), "scalar"),
        ("gold_utility_impact", "flash_assist_rate", _safe_rate(sum(_as_int(row.get("flash_assists")) for row in tables.get("gold_utility_impact", ())), len(tables.get("gold_utility_impact", ()))), _target_numeric(profile, "flash_assists", table_name="gold_utility_impact"), "scalar"),
        ("gold_player_round_stats", "player_economy_null_rate", _null_rate(tables.get("gold_player_round_stats", ()), ("start_money", "start_equipment_value", "end_money", "end_equipment_value")), _target_null_rate(profile, "gold_player_round_stats"), "scalar"),
        ("gold_clutch_events", "identity_status_resolved_rate", _rate(tables.get("gold_clutch_events", ()), "clutcher_player_resolved"), _target_numeric(profile, "clutcher_player_resolved", table_name="gold_clutch_events"), "scalar"),
        ("gold_player_round_stats", "skill_conditioned_kills_avg", _average(row.get("kills") for row in tables.get("gold_player_round_stats", ())), _target_numeric(profile, "kills", table_name="gold_player_round_stats"), "scalar"),
        ("gold_player_round_stats", "skill_conditioned_deaths_avg", _average(row.get("deaths") for row in tables.get("gold_player_round_stats", ())), _target_numeric(profile, "deaths", table_name="gold_player_round_stats"), "scalar"),
        ("gold_player_round_stats", "skill_conditioned_adr_avg", _average(row.get("damage_dealt") for row in tables.get("gold_player_round_stats", ())), _target_numeric(profile, "damage_dealt", table_name="gold_player_round_stats"), "scalar"),
        ("gold_player_round_stats", "skill_conditioned_kast_rate", _rate(tables.get("gold_player_round_stats", ()), "kast"), _target_numeric(profile, "kast", table_name="gold_player_round_stats"), "scalar"),
        ("gold_player_round_stats", "skill_conditioned_opening_attempt_rate", _safe_rate(sum(1 for row in tables.get("gold_player_round_stats", ()) if row.get("opening_kill") or row.get("opening_death")), len(tables.get("gold_player_round_stats", ()))), _target_numeric(profile, "opening_duel_attempt", table_name="gold_player_round_stats"), "scalar"),
        ("gold_team_round_stats", "team_skill_conditioned_win_rate", _rate(tables.get("gold_team_round_stats", ()), "round_won"), _target_numeric(profile, "round_won", table_name="gold_team_round_stats"), "scalar"),
        ("gold_team_round_stats", "team_skill_conditioned_damage_avg", _average(row.get("damage_dealt") for row in tables.get("gold_team_round_stats", ())), _target_numeric(profile, "damage_dealt", table_name="gold_team_round_stats"), "scalar"),
        ("gold_team_round_stats", "team_skill_conditioned_opening_conversion_rate", _safe_rate(sum(1 for row in tables.get("gold_team_round_stats", ()) if row.get("opening_kills") and row.get("round_won")), sum(_as_int(row.get("opening_kills")) for row in tables.get("gold_team_round_stats", ()))), _target_numeric(profile, "opening_conversion_rate", table_name="gold_match_team_summary"), "scalar"),
    ]
    return tuple(
        _metric(table, metric, generated, target, kind=kind, config=config)
        for table, metric, generated, target, kind in metric_specs
    )


def _metric(
    table: str,
    metric: str,
    generated: Any,
    target: Any,
    *,
    kind: str,
    config: SyntheticConfig,
) -> SoftRuleMetric:
    tolerance = config.soft_rules.tolerance_for(table, metric)
    drift = None if target in (None, {}) else (
        _distribution_drift(generated, target) if kind == "distribution" else abs(float(generated) - float(target))
    )
    if drift is None:
        status = "reference_missing"
    elif drift <= tolerance:
        status = "passed"
    else:
        status = "failed" if config.soft_rules.fail_on_drift else "drift"
    return SoftRuleMetric(
        table=table,
        metric=metric,
        observed=target,
        target=target,
        generated=generated,
        drift=drift,
        tolerance=tolerance,
        status=status,
        severity="soft_failure" if status == "failed" else ("soft_warning" if status == "drift" else "info"),
    )


def _report_status(metrics: Sequence[SoftRuleMetric]) -> str:
    if any(metric.status == "failed" for metric in metrics):
        return "failed"
    if any(metric.status == "drift" for metric in metrics):
        return "drift"
    return "passed"


def _distribution(values: Iterable[Any]) -> dict[str, float]:
    cleaned = [str(value) for value in values if value is not None]
    total = len(cleaned)
    if not total:
        return {}
    counts = Counter(cleaned)
    return {key: count / total for key, count in sorted(counts.items())}


def _distribution_drift(generated: Mapping[str, float], target: Mapping[str, float]) -> float:
    keys = set(generated) | set(target)
    return sum(abs(float(generated.get(key, 0.0)) - float(target.get(key, 0.0))) for key in keys) / 2.0


def _match_map_values(tables: Mapping[str, list[dict[str, Any]]], column: str) -> list[Any]:
    seen = set()
    values = []
    for row in tables.get("gold_player_round_stats", ()):
        key = (row.get("match_id"), row.get("match_map_id"))
        if key in seen:
            continue
        seen.add(key)
        values.append(row.get(column))
    return values


def _date_bucket_values(values: Iterable[Any]) -> list[str]:
    buckets = []
    for value in values:
        parsed = _date_value(value)
        buckets.append(parsed.isoformat()[:7] if parsed is not None else str(value))
    return buckets


def _round_count_distribution(tables: Mapping[str, list[dict[str, Any]]]) -> dict[str, float]:
    counts: dict[tuple[Any, Any], set[int]] = {}
    for row in tables.get("gold_player_round_stats", ()):
        counts.setdefault((row.get("match_id"), row.get("match_map_id")), set()).add(_as_int(row.get("round_num")))
    return _distribution(len(rounds) for rounds in counts.values())


def _target_distribution(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    table_name: str | None = None,
) -> dict[str, float] | None:
    column = _profile_column(profile, column_name, table_name=table_name)
    values = column.get("categorical_values", ()) if isinstance(column, Mapping) else ()
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)):
        return None
    weighted = {
        str(item["value"]): _item_weight(item)
        for item in values
        if isinstance(item, Mapping) and item.get("value") is not None
    }
    total = sum(weighted.values())
    if total <= 0:
        return None
    return {key: value / total for key, value in sorted(weighted.items())}


def _target_round_counts(profile: Mapping[str, Any] | None) -> dict[str, float] | None:
    if not isinstance(profile, Mapping):
        return None
    raw = profile.get("round_count_distribution", profile.get("match_rounds"))
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return None
    weighted = {
        str(int(item["rounds"])): _item_weight(item)
        for item in raw
        if isinstance(item, Mapping) and item.get("rounds") is not None
    }
    total = sum(weighted.values())
    if total <= 0:
        return None
    return {key: value / total for key, value in sorted(weighted.items())}


def _target_numeric(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    table_name: str | None = None,
) -> float | None:
    column = _profile_column(profile, column_name, table_name=table_name)
    if not isinstance(column, Mapping):
        return None
    distribution = column.get("distribution")
    if isinstance(distribution, Mapping):
        for key in ("avg", "mean", "p50"):
            if distribution.get(key) is not None:
                return _as_float(distribution[key])
    for key in ("avg", "mean", "p50"):
        if column.get(key) is not None:
            return _as_float(column[key])
    return None


def _target_null_rate(
    profile: Mapping[str, Any] | None,
    table_name: str,
) -> float | None:
    if not isinstance(profile, Mapping):
        return None
    table = profile.get("tables", {}).get(table_name) if isinstance(profile.get("tables"), Mapping) else None
    columns = table.get("columns", {}) if isinstance(table, Mapping) else {}
    rates = []
    for column_name in ("start_money", "start_equipment_value", "end_money", "end_equipment_value"):
        column = columns.get(column_name) if isinstance(columns, Mapping) else None
        if isinstance(column, Mapping) and column.get("null_rate") is not None:
            rates.append(_as_float(column["null_rate"]))
    return sum(rates) / len(rates) if rates else None


def _profile_column(
    profile: Mapping[str, Any] | None,
    column_name: str,
    *,
    table_name: str | None = None,
) -> Mapping[str, Any] | None:
    if not isinstance(profile, Mapping):
        return None
    tables = profile.get("tables", {})
    if not isinstance(tables, Mapping):
        return None
    table_items = [(table_name, tables.get(table_name))] if table_name else list(tables.items())
    for _, table in table_items:
        if not isinstance(table, Mapping):
            continue
        columns = table.get("columns", {})
        if isinstance(columns, Mapping) and isinstance(columns.get(column_name), Mapping):
            return columns[column_name]
    return None


def _rate(rows: Iterable[Mapping[str, Any]], column_name: str) -> float:
    items = list(rows)
    return _safe_rate(sum(1 for row in items if bool(row.get(column_name))), len(items))


def _null_rate(rows: Iterable[Mapping[str, Any]], column_names: Sequence[str]) -> float:
    total = 0
    nulls = 0
    for row in rows:
        for column in column_names:
            total += 1
            if row.get(column) is None:
                nulls += 1
    return _safe_rate(nulls, total)


def _average(values: Iterable[Any]) -> float:
    numeric = [_as_float(value) for value in values if value is not None]
    return sum(numeric) / len(numeric) if numeric else 0.0


def _safe_rate(numerator: int | float, denominator: int | float) -> float:
    return float(numerator) / float(denominator) if denominator else 0.0


def _item_weight(item: Mapping[str, Any]) -> float:
    try:
        weight = float(item.get("count", item.get("weight", 1.0)))
    except (TypeError, ValueError):
        return 1.0
    return weight if weight > 0 else 1.0


def _as_int(value: Any) -> int:
    if value is None:
        return 0
    return int(value)


def _as_float(value: Any) -> float:
    if value is None:
        return 0.0
    return float(value)


def _date_value(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None
