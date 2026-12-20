from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import json
from typing import Any


class ConfigError(ValueError):
    """Raised when the pipeline config is invalid."""


_DQ_CHECK_TYPES = {
    "not_null",
    "not_blank",
    "unique",
    "range",
    "domain",
    "referential",
    "no_rejected_maps_written",
}


@dataclass(frozen=True)
class DqCheckConfig:
    name: str
    check_type: str
    action: str | None = None
    columns: tuple[str, ...] = ()
    column: str | None = None
    min_value: float | None = None
    max_value: float | None = None
    allowed_values: tuple[str, ...] = ()
    reference_table: str | None = None
    reference_columns: tuple[str, ...] = ()
    filter_predicate: str | None = None


@dataclass(frozen=True)
class GuardrailThresholdConfig:
    warn: float
    fail: float


@dataclass(frozen=True)
class GuardrailConfig:
    enabled: bool
    baseline_lookback_runs: int
    min_baseline_runs: int
    runtime_growth_ratio: GuardrailThresholdConfig
    row_delta_change_ratio: GuardrailThresholdConfig
    min_baseline_row_delta: float


@dataclass(frozen=True)
class ModelConfig:
    name: str
    sql_file: Path
    enabled: bool = True
    depends_on: tuple[str, ...] = ()
    watermark_column: str = "match_date"
    unique_keys: tuple[str, ...] = ()
    dq_policy: str = "warn"
    dq_business_keys: tuple[str, ...] = ()
    dq_checks: tuple[DqCheckConfig, ...] = ()


@dataclass(frozen=True)
class PipelineConfig:
    pipeline_name: str
    version: str
    timezone: str
    late_arrival_policy: str
    source_catalog: str
    source_schema: str
    stage_schema: str
    mart_schema: str
    powerbi_schema: str
    offsets_table: str
    runs_table: str
    model_runs_table: str
    dq_events_table: str
    dq_metrics_table: str
    rejected_maps_table: str | None
    lookback_days: int
    late_arrival_days: int
    query_timeout_seconds: int
    max_retries: int
    retry_backoff_seconds: float
    retry_backoff_multiplier: float
    run_summary_dir: Path
    guardrails: GuardrailConfig
    models: tuple[ModelConfig, ...]


def load_config(path: str | Path) -> PipelineConfig:
    config_path = Path(path).resolve()
    raw = _load_raw_config(config_path)
    return _parse_config(raw, config_path.parent)


def _load_raw_config(config_path: Path) -> dict[str, Any]:
    if not config_path.exists():
        raise ConfigError(f"Config path does not exist: {config_path}")

    suffix = config_path.suffix.lower()
    if suffix == ".json":
        with config_path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    elif suffix in {".yaml", ".yml"}:
        try:
            import yaml  # type: ignore
        except ImportError as exc:
            raise ConfigError(
                "YAML config requires PyYAML. Install pyyaml or use a .json config."
            ) from exc
        with config_path.open("r", encoding="utf-8") as handle:
            data = yaml.safe_load(handle)
    else:
        raise ConfigError(
            f"Unsupported config extension '{suffix}'. Use .json, .yaml, or .yml."
        )

    if not isinstance(data, dict):
        raise ConfigError("Top-level config must be a mapping/object.")

    return data


def _parse_config(raw: dict[str, Any], base_dir: Path) -> PipelineConfig:
    pipeline = _as_dict(raw, "pipeline")
    source = _as_dict(raw, "source")
    target = _as_dict(raw, "target")
    incremental = _as_dict(raw, "incremental")
    performance_raw = raw.get("performance", {})
    if performance_raw is None:
        performance_raw = {}
    if not isinstance(performance_raw, dict):
        raise ConfigError("'performance' must be an object when provided.")
    guardrails_raw = raw.get("guardrails", {})
    if guardrails_raw is None:
        guardrails_raw = {}
    if not isinstance(guardrails_raw, dict):
        raise ConfigError("'guardrails' must be an object when provided.")

    model_defs = raw.get("models")
    if not isinstance(model_defs, list) or not model_defs:
        raise ConfigError("'models' must be a non-empty list.")

    models: list[ModelConfig] = []
    seen_names: set[str] = set()
    for model_raw in model_defs:
        if not isinstance(model_raw, dict):
            raise ConfigError("Every model entry must be an object.")
        model = _parse_model(model_raw, base_dir)
        if model.name in seen_names:
            raise ConfigError(f"Duplicate model name '{model.name}' in config.")
        seen_names.add(model.name)
        models.append(model)

    lookback_days = _as_int(incremental.get("lookback_days", 0), "incremental.lookback_days")
    late_arrival_days = _as_int(
        incremental.get("late_arrival_days", 0), "incremental.late_arrival_days"
    )
    if lookback_days < 0 or late_arrival_days < 0:
        raise ConfigError("lookback_days and late_arrival_days must be >= 0.")

    query_timeout_seconds = _as_int(
        performance_raw.get("query_timeout_seconds", 1800),
        "performance.query_timeout_seconds",
    )
    max_retries = _as_int(performance_raw.get("max_retries", 2), "performance.max_retries")
    retry_backoff_seconds = _as_float(
        performance_raw.get("retry_backoff_seconds", 2.0),
        "performance.retry_backoff_seconds",
    )
    retry_backoff_multiplier = _as_float(
        performance_raw.get("retry_backoff_multiplier", 2.0),
        "performance.retry_backoff_multiplier",
    )
    run_summary_dir = _as_non_empty_string(
        performance_raw.get("run_summary_dir", "run_summaries"),
        "performance.run_summary_dir",
    )
    guardrails = _parse_guardrails_config(guardrails_raw)

    if query_timeout_seconds <= 0:
        raise ConfigError("performance.query_timeout_seconds must be > 0.")
    if max_retries < 0:
        raise ConfigError("performance.max_retries must be >= 0.")
    if retry_backoff_seconds <= 0:
        raise ConfigError("performance.retry_backoff_seconds must be > 0.")
    if retry_backoff_multiplier < 1:
        raise ConfigError("performance.retry_backoff_multiplier must be >= 1.")

    return PipelineConfig(
        pipeline_name=_as_non_empty_string(pipeline.get("name"), "pipeline.name"),
        version=_as_non_empty_string(pipeline.get("version", "1.0.0"), "pipeline.version"),
        timezone=_as_non_empty_string(pipeline.get("timezone", "UTC"), "pipeline.timezone"),
        late_arrival_policy=_as_non_empty_string(
            incremental.get("late_arrival_policy", "lookback_reprocess"),
            "incremental.late_arrival_policy",
        ),
        source_catalog=_as_non_empty_string(source.get("catalog"), "source.catalog"),
        source_schema=_as_non_empty_string(source.get("schema"), "source.schema"),
        stage_schema=_as_non_empty_string(target.get("stage_schema"), "target.stage_schema"),
        mart_schema=_as_non_empty_string(target.get("mart_schema"), "target.mart_schema"),
        powerbi_schema=_as_non_empty_string(
            target.get("powerbi_schema"), "target.powerbi_schema"
        ),
        offsets_table=_as_non_empty_string(
            incremental.get("offsets_table"), "incremental.offsets_table"
        ),
        runs_table=_as_non_empty_string(incremental.get("runs_table"), "incremental.runs_table"),
        model_runs_table=_as_non_empty_string(
            incremental.get("model_runs_table", "main.logs.gold_pipeline_model_runs"),
            "incremental.model_runs_table",
        ),
        dq_events_table=_as_non_empty_string(
            incremental.get("dq_events_table"), "incremental.dq_events_table"
        ),
        dq_metrics_table=_as_non_empty_string(
            incremental.get("dq_metrics_table"), "incremental.dq_metrics_table"
        ),
        rejected_maps_table=_as_optional_non_empty_string(
            incremental.get("rejected_maps_table"),
            "incremental.rejected_maps_table",
        ),
        lookback_days=lookback_days,
        late_arrival_days=late_arrival_days,
        query_timeout_seconds=query_timeout_seconds,
        max_retries=max_retries,
        retry_backoff_seconds=retry_backoff_seconds,
        retry_backoff_multiplier=retry_backoff_multiplier,
        run_summary_dir=(base_dir / run_summary_dir).resolve(),
        guardrails=guardrails,
        models=tuple(models),
    )


def _parse_model(model_raw: dict[str, Any], base_dir: Path) -> ModelConfig:
    name = _as_non_empty_string(model_raw.get("name"), "models[].name")
    sql_file = _as_non_empty_string(model_raw.get("sql_file"), f"models[{name}].sql_file")
    enabled = model_raw.get("enabled", True)
    if not isinstance(enabled, bool):
        raise ConfigError(f"'models[{name}].enabled' must be a boolean.")
    depends_on = _as_string_tuple(model_raw.get("depends_on", []), f"models[{name}].depends_on")
    unique_keys = _as_string_tuple(model_raw.get("unique_keys", []), f"models[{name}].unique_keys")
    dq_policy = "warn"
    dq_business_keys = unique_keys
    dq_checks: tuple[DqCheckConfig, ...] = ()

    dq_raw = model_raw.get("dq")
    if dq_raw is not None:
        if not isinstance(dq_raw, dict):
            raise ConfigError(f"'models[{name}].dq' must be an object when provided.")

        dq_policy = _as_policy(dq_raw.get("policy", "warn"), f"models[{name}].dq.policy")
        dq_business_keys = _as_string_tuple(
            dq_raw.get("business_keys", list(unique_keys)),
            f"models[{name}].dq.business_keys",
        )

        checks_raw = dq_raw.get("checks", [])
        if not isinstance(checks_raw, list):
            raise ConfigError(f"'models[{name}].dq.checks' must be a list.")
        dq_checks = tuple(
            _parse_dq_check(check_raw, model_name=name, index=index)
            for index, check_raw in enumerate(checks_raw)
        )

    resolved_sql_file = (base_dir / sql_file).resolve()
    if not resolved_sql_file.exists():
        raise ConfigError(f"SQL file for model '{name}' does not exist: {resolved_sql_file}")

    return ModelConfig(
        name=name,
        sql_file=resolved_sql_file,
        enabled=enabled,
        depends_on=depends_on,
        watermark_column=_as_non_empty_string(
            model_raw.get("watermark_column", "match_date"),
            f"models[{name}].watermark_column",
        ),
        unique_keys=unique_keys,
        dq_policy=dq_policy,
        dq_business_keys=dq_business_keys,
        dq_checks=dq_checks,
    )


def _parse_dq_check(
    check_raw: Any,
    *,
    model_name: str,
    index: int,
) -> DqCheckConfig:
    field_prefix = f"models[{model_name}].dq.checks[{index}]"
    if not isinstance(check_raw, dict):
        raise ConfigError(f"'{field_prefix}' must be an object.")

    check_type = _as_non_empty_string(check_raw.get("type"), f"{field_prefix}.type").lower()
    if check_type not in _DQ_CHECK_TYPES:
        raise ConfigError(
            f"'{field_prefix}.type' must be one of: "
            f"{', '.join(sorted(_DQ_CHECK_TYPES))}."
        )

    name = _as_non_empty_string(
        check_raw.get("name", f"{check_type}_{index + 1}"),
        f"{field_prefix}.name",
    )

    action_raw = check_raw.get("action")
    action = _as_policy(action_raw, f"{field_prefix}.action") if action_raw is not None else None

    columns = _as_string_tuple(check_raw.get("columns", []), f"{field_prefix}.columns")
    column_raw = check_raw.get("column")
    column = (
        _as_non_empty_string(column_raw, f"{field_prefix}.column")
        if column_raw is not None
        else None
    )

    min_value_raw = check_raw.get("min")
    min_value = (
        _as_float(min_value_raw, f"{field_prefix}.min")
        if min_value_raw is not None
        else None
    )
    max_value_raw = check_raw.get("max")
    max_value = (
        _as_float(max_value_raw, f"{field_prefix}.max")
        if max_value_raw is not None
        else None
    )

    allowed_values = _as_string_tuple(
        check_raw.get("allowed_values", []),
        f"{field_prefix}.allowed_values",
    )
    reference_table_raw = check_raw.get("reference_table")
    reference_table = (
        _as_non_empty_string(reference_table_raw, f"{field_prefix}.reference_table")
        if reference_table_raw is not None
        else None
    )
    reference_columns = _as_string_tuple(
        check_raw.get("reference_columns", []),
        f"{field_prefix}.reference_columns",
    )
    filter_predicate_raw = check_raw.get("filter_predicate")
    filter_predicate = (
        _as_non_empty_string(filter_predicate_raw, f"{field_prefix}.filter_predicate")
        if filter_predicate_raw is not None
        else None
    )

    if check_type in {"not_null", "not_blank", "unique"} and not columns:
        raise ConfigError(f"'{field_prefix}.columns' must contain at least one column for {check_type}.")
    if check_type in {"range", "domain"} and not column:
        raise ConfigError(f"'{field_prefix}.column' is required for {check_type}.")
    if check_type == "range" and min_value is None and max_value is None:
        raise ConfigError(f"'{field_prefix}' range checks require at least one of min/max.")
    if check_type == "domain" and not allowed_values:
        raise ConfigError(f"'{field_prefix}.allowed_values' must contain at least one value.")
    if check_type == "referential":
        if not columns:
            raise ConfigError(f"'{field_prefix}.columns' must contain local join columns.")
        if not reference_table:
            raise ConfigError(f"'{field_prefix}.reference_table' is required for referential checks.")
        if not reference_columns:
            raise ConfigError(
                f"'{field_prefix}.reference_columns' must contain reference join columns."
            )
        if len(columns) != len(reference_columns):
            raise ConfigError(
                f"'{field_prefix}' must have the same number of columns and reference_columns."
            )
    if check_type == "no_rejected_maps_written":
        if columns != ("match_id", "map_partition"):
            raise ConfigError(
                f"'{field_prefix}.columns' must be exactly [match_id, map_partition] "
                "for no_rejected_maps_written checks."
            )

    return DqCheckConfig(
        name=name,
        check_type=check_type,
        action=action,
        columns=columns,
        column=column,
        min_value=min_value,
        max_value=max_value,
        allowed_values=allowed_values,
        reference_table=reference_table,
        reference_columns=reference_columns,
        filter_predicate=filter_predicate,
    )


def _as_dict(raw: dict[str, Any], key: str) -> dict[str, Any]:
    value = raw.get(key)
    if not isinstance(value, dict):
        raise ConfigError(f"'{key}' must be an object.")
    return value


def _as_non_empty_string(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"'{field_name}' must be a non-empty string.")
    return value.strip()


def _as_optional_non_empty_string(value: Any, field_name: str) -> str | None:
    if value is None:
        return None
    return _as_non_empty_string(value, field_name)


def _as_string_tuple(value: Any, field_name: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        raise ConfigError(f"'{field_name}' must be a list of strings.")
    items: list[str] = []
    for item in value:
        items.append(_as_non_empty_string(item, field_name))
    return tuple(items)


def _as_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"'{field_name}' must be an integer.")
    return value


def _as_float(value: Any, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"'{field_name}' must be a number.")
    return float(value)


def _as_policy(value: Any, field_name: str) -> str:
    policy = _as_non_empty_string(value, field_name).lower()
    if policy not in {"warn", "fail"}:
        raise ConfigError(f"'{field_name}' must be either 'warn' or 'fail'.")
    return policy


def _parse_guardrails_config(raw: dict[str, Any]) -> GuardrailConfig:
    enabled = raw.get("enabled", True)
    if not isinstance(enabled, bool):
        raise ConfigError("'guardrails.enabled' must be a boolean.")

    baseline_lookback_runs = _as_int(
        raw.get("baseline_lookback_runs", 20),
        "guardrails.baseline_lookback_runs",
    )
    min_baseline_runs = _as_int(
        raw.get("min_baseline_runs", 5),
        "guardrails.min_baseline_runs",
    )
    min_baseline_row_delta = _as_float(
        raw.get("min_baseline_row_delta", 100.0),
        "guardrails.min_baseline_row_delta",
    )
    if baseline_lookback_runs < 1:
        raise ConfigError("'guardrails.baseline_lookback_runs' must be >= 1.")
    if min_baseline_runs < 1:
        raise ConfigError("'guardrails.min_baseline_runs' must be >= 1.")
    if min_baseline_runs > baseline_lookback_runs:
        raise ConfigError(
            "'guardrails.min_baseline_runs' must be <= 'guardrails.baseline_lookback_runs'."
        )
    if min_baseline_row_delta < 0:
        raise ConfigError("'guardrails.min_baseline_row_delta' must be >= 0.")

    runtime_growth_ratio = _parse_guardrail_threshold(
        raw.get("runtime_growth_ratio"),
        field_name="guardrails.runtime_growth_ratio",
        default_warn=1.5,
        default_fail=2.0,
        minimum_warn=1.0,
    )
    row_delta_change_ratio = _parse_guardrail_threshold(
        raw.get("row_delta_change_ratio"),
        field_name="guardrails.row_delta_change_ratio",
        default_warn=0.75,
        default_fail=1.5,
        minimum_warn=0.0,
    )

    return GuardrailConfig(
        enabled=enabled,
        baseline_lookback_runs=baseline_lookback_runs,
        min_baseline_runs=min_baseline_runs,
        runtime_growth_ratio=runtime_growth_ratio,
        row_delta_change_ratio=row_delta_change_ratio,
        min_baseline_row_delta=min_baseline_row_delta,
    )


def _parse_guardrail_threshold(
    raw: Any,
    *,
    field_name: str,
    default_warn: float,
    default_fail: float,
    minimum_warn: float,
) -> GuardrailThresholdConfig:
    if raw is None:
        warn = default_warn
        fail = default_fail
    else:
        if not isinstance(raw, dict):
            raise ConfigError(f"'{field_name}' must be an object when provided.")
        warn = _as_float(raw.get("warn", default_warn), f"{field_name}.warn")
        fail = _as_float(raw.get("fail", default_fail), f"{field_name}.fail")

    if warn < minimum_warn:
        raise ConfigError(f"'{field_name}.warn' must be >= {minimum_warn}.")
    if fail < warn:
        raise ConfigError(f"'{field_name}.fail' must be >= '{field_name}.warn'.")
    return GuardrailThresholdConfig(warn=warn, fail=fail)
