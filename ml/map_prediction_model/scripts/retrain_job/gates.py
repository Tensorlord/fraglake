"""Release-gate re-evaluation (concern 4 of the retrain_job package split).

Pure code motion: every function/class here was moved verbatim from
``scripts/retrain_job.py``. This is where challenger-vs-production release
gates get evaluated per v2 target (primary metric, calibration, slice
guardrails, data-quality, rolling-backtest, registry reference) and rolled
up into the overall ``build_comparison_report`` dict.

``GateResult`` is the uniform pass/fail reducer landed -- kept
intact here, unchanged.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, NamedTuple, Optional

from .constants import DEFAULT_TARGETS, DEFAULT_V2_DATA_QUALITY_GATE_CONFIG, RELEASE_GATE_V2_TARGETS
from .utils import _as_mapping, _dedupe_preserve_order, _parse_bool, _to_float


def _target_primary_metric(report: Mapping[str, Any], target: str) -> Dict[str, Any]:
    node = (report.get("targets") or {}).get(target) or {}
    target_spec = node.get("target_spec") or {}
    metric_name = str(target_spec.get("primary_metric") or "")
    best_model = str(node.get("best_model") or "")
    challenger_metric = _to_float(node.get("best_model_test_primary_metric"))

    if challenger_metric is None and metric_name and best_model:
        for model_row in node.get("models", []) or []:
            if str(model_row.get("model")) != best_model:
                continue
            challenger_metric = _to_float((model_row.get("test") or {}).get(metric_name))
            if challenger_metric is not None:
                break

    calibration_node = node.get("calibration") or {}
    calibration_ece = _to_float(calibration_node.get("expected_calibration_error"))
    calibration_max_error = _to_float(calibration_node.get("max_calibration_error"))
    slice_metrics = node.get("slice_metrics") or {}

    return {
        "metric_name": metric_name,
        "best_model": best_model,
        "primary_metric_value": challenger_metric,
        "calibration_ece": calibration_ece,
        "calibration_max_error": calibration_max_error,
        "slice_metrics": slice_metrics,
    }


def _target_payload(report: Optional[Mapping[str, Any]], target: str) -> Dict[str, Any]:
    if report is None:
        return {}
    targets = report.get("targets") or {}
    if not isinstance(targets, Mapping):
        return {}
    node = targets.get(target) or {}
    return dict(node) if isinstance(node, Mapping) else {}


def _extract_mlflow_metadata(report: Mapping[str, Any]) -> Dict[str, Any]:
    mlflow_node = report.get("mlflow") or {}
    if not isinstance(mlflow_node, Mapping):
        mlflow_node = {}
    return {
        "enabled": mlflow_node.get("enabled"),
        "run_id": mlflow_node.get("run_id"),
        "run_name": mlflow_node.get("run_name"),
        "experiment_name": mlflow_node.get("experiment_name"),
        "tracking_uri": mlflow_node.get("tracking_uri"),
        "registry_uri": mlflow_node.get("registry_uri"),
        "config_path": mlflow_node.get("config_path"),
        "registered_models": mlflow_node.get("registered_models"),
    }


def _extract_reproducibility_metadata(report: Mapping[str, Any]) -> Dict[str, Any]:
    node = report.get("reproducibility") or {}
    if not isinstance(node, Mapping):
        return {}
    return {
        "metadata_version": node.get("metadata_version"),
        "training_data": node.get("training_data"),
        "feature_schema": node.get("feature_schema"),
        "package_versions": node.get("package_versions"),
        "mlflow": node.get("mlflow"),
    }


def _extract_target_registry_reference(report: Mapping[str, Any], target: str) -> Dict[str, Any]:
    if target not in RELEASE_GATE_V2_TARGETS:
        return {"status": "skipped", "reason": "non_v2_target"}

    targets = report.get("targets") or {}
    target_node = targets.get(target) if isinstance(targets, Mapping) else None
    registration = target_node.get("mlflow_registration") if isinstance(target_node, Mapping) else None
    if not isinstance(registration, Mapping) or not registration:
        registered_models = (report.get("mlflow") or {}).get("registered_models") if isinstance(report.get("mlflow"), Mapping) else None
        registration = registered_models.get(target) if isinstance(registered_models, Mapping) else None

    if not isinstance(registration, Mapping) or not registration:
        return {
            "status": "fail",
            "target": target,
            "missing_fields": [
                "registered_model_name",
                "registered_model_version",
                "model_uri",
                "run_id",
            ],
            "reason": "missing_mlflow_registration",
        }

    required_fields = ("registered_model_name", "registered_model_version", "model_uri", "run_id")
    missing_fields = [field for field in required_fields if registration.get(field) in (None, "")]
    return {
        "status": "pass" if not missing_fields else "fail",
        "target": target,
        "registered_model_name": registration.get("registered_model_name"),
        "registered_model_version": registration.get("registered_model_version"),
        "model_uri": registration.get("model_uri"),
        "run_id": registration.get("run_id"),
        "missing_fields": missing_fields,
    }


def _target_gate_section(section: Mapping[str, Any], target: str) -> Dict[str, Any]:
    merged = {str(k): v for k, v in section.items() if k != "target_thresholds"}
    target_thresholds = section.get("target_thresholds") or {}
    if isinstance(target_thresholds, Mapping):
        target_node = target_thresholds.get(target) or {}
        if isinstance(target_node, Mapping):
            merged.update(dict(target_node))
    return merged


def _threshold_check(
    *,
    observed: Optional[float],
    threshold: Optional[float],
    comparison: str,
) -> Dict[str, Any]:
    if threshold is None:
        return {"configured": False, "pass": True}
    passed = observed is not None and observed <= threshold
    return {
        "configured": True,
        "observed": observed,
        "threshold": threshold,
        "comparison": comparison,
        "pass": passed,
    }


def _slice_regressions(
    *,
    challenger_slices: Mapping[str, Any],
    production_slices: Mapping[str, Any],
    dimensions: Iterable[str],
    metric_name: str,
    max_metric_increase: float,
) -> Dict[str, Any]:
    regressions: List[Dict[str, Any]] = []
    compared_slice_count = 0

    for dimension in dimensions:
        challenger_dim = (challenger_slices.get(dimension) or {}).get("metrics") or {}
        production_dim = (production_slices.get(dimension) or {}).get("metrics") or {}
        for bucket in sorted(set(challenger_dim.keys()) & set(production_dim.keys())):
            challenger_metric = _to_float((challenger_dim.get(bucket) or {}).get(metric_name))
            production_metric = _to_float((production_dim.get(bucket) or {}).get(metric_name))
            if challenger_metric is None or production_metric is None:
                continue
            compared_slice_count += 1
            delta = challenger_metric - production_metric
            if delta > max_metric_increase:
                regressions.append(
                    {
                        "dimension": str(dimension),
                        "bucket": str(bucket),
                        "metric": metric_name,
                        "challenger": challenger_metric,
                        "production": production_metric,
                        "delta": delta,
                    }
                )

    return {
        "compared_slice_count": compared_slice_count,
        "regressed_slice_count": len(regressions),
        "regressions": regressions,
    }


def _data_quality_gate_config(gates_config: Mapping[str, Any], target: str) -> Dict[str, Any]:
    configured = _target_gate_section(_as_mapping(gates_config.get("data_quality")), target)
    merged = dict(DEFAULT_V2_DATA_QUALITY_GATE_CONFIG)
    merged.update(configured)
    return merged


def _profile_status_failure(prefix: str, node: Mapping[str, Any]) -> Optional[str]:
    status = str(node.get("status") or "").strip().lower()
    if status in {"fail", "failed", "error"}:
        return f"{prefix}_status_{status}"
    if node.get("passed") is False or node.get("pass") is False:
        return f"{prefix}_passed_false"
    return None


def _check_minimum_count(
    *,
    value: Any,
    minimum: Any,
    missing_failure: str,
    low_failure: str,
) -> Dict[str, Any]:
    observed = _to_float(value)
    threshold = _to_float(minimum)
    if threshold is None:
        return {"configured": False, "pass": True, "observed": observed}
    if observed is None:
        return {
            "configured": True,
            "pass": False,
            "observed": None,
            "threshold": threshold,
            "failure": missing_failure,
        }
    return {
        "configured": True,
        "pass": observed >= threshold,
        "observed": observed,
        "threshold": threshold,
        "failure": None if observed >= threshold else low_failure,
    }


def _target_data_quality_profile(
    *,
    training_report: Mapping[str, Any],
    target: str,
    target_node: Mapping[str, Any],
    gate_config: Mapping[str, Any],
) -> Dict[str, Any]:
    if target not in RELEASE_GATE_V2_TARGETS:
        return {"status": "skipped", "pass": True, "reason": "non_v2_target"}

    data_quality = _as_mapping(training_report.get("data_quality"))
    target_metrics = _as_mapping(data_quality.get("target_metrics"))
    global_metrics = _as_mapping(data_quality.get("global_metrics"))

    profile = target_node.get("data_quality")
    if not isinstance(profile, Mapping):
        profile = target_metrics.get(target)
    if not isinstance(profile, Mapping):
        return {
            "status": "fail",
            "pass": False,
            "reason": "missing_data_quality_profile",
            "profile": {},
        }

    failures: List[str] = []
    checks: Dict[str, Any] = {}
    explicit_failure = _profile_status_failure("explicit", profile)
    if explicit_failure:
        failures.append(explicit_failure)

    row_count_check = _check_minimum_count(
        value=target_node.get("row_count", profile.get("row_count", profile.get("input_row_count"))),
        minimum=gate_config.get("min_input_row_count"),
        missing_failure="input_row_count_missing",
        low_failure="input_row_count_below_threshold",
    )
    train_count_check = _check_minimum_count(
        value=target_node.get("train_row_count", profile.get("train_row_count")),
        minimum=gate_config.get("min_train_row_count"),
        missing_failure="train_row_count_missing",
        low_failure="train_row_count_below_threshold",
    )
    test_count_check = _check_minimum_count(
        value=target_node.get("test_row_count", profile.get("test_row_count")),
        minimum=gate_config.get("min_test_row_count"),
        missing_failure="test_row_count_missing",
        low_failure="test_row_count_below_threshold",
    )
    input_rows = {
        "row_count": row_count_check,
        "train_row_count": train_count_check,
        "test_row_count": test_count_check,
    }
    checks["input_rows"] = input_rows
    for count_check in input_rows.values():
        if count_check.get("failure"):
            failures.append(str(count_check["failure"]))

    freshness = _as_mapping(profile.get("label_freshness"))
    if not freshness:
        freshness = _as_mapping(profile.get("freshness"))
    if not freshness:
        freshness = _as_mapping(global_metrics.get("label_freshness"))
    if not freshness:
        freshness = _as_mapping(global_metrics.get("freshness"))

    freshness_required = _parse_bool(gate_config.get("require_label_freshness", True))
    max_label_staleness_hours = _to_float(freshness.get("max_label_staleness_hours"))
    if max_label_staleness_hours is None:
        max_label_staleness_hours = _to_float(freshness.get("max_data_staleness_hours"))
    if max_label_staleness_hours is None:
        max_label_staleness_hours = _to_float(gate_config.get("max_label_staleness_hours"))
    observed_label_staleness_hours = _to_float(freshness.get("observed_label_staleness_hours"))
    if observed_label_staleness_hours is None:
        observed_label_staleness_hours = _to_float(freshness.get("observed_data_staleness_hours"))
    label_freshness = {
        "configured": bool(freshness),
        "required": freshness_required,
        "pass": True,
        "latest_label_datetime_utc": freshness.get("latest_label_datetime_utc")
        or freshness.get("latest_match_datetime_utc"),
        "observed_label_staleness_hours": observed_label_staleness_hours,
        "max_label_staleness_hours": max_label_staleness_hours,
    }
    freshness_failure = _profile_status_failure("label_freshness", freshness)
    if freshness_required and not freshness:
        label_freshness["pass"] = False
        failures.append("label_freshness_missing")
    elif freshness_failure:
        label_freshness["pass"] = False
        failures.append(freshness_failure)
    elif (
        max_label_staleness_hours is not None
        and (observed_label_staleness_hours is None or observed_label_staleness_hours > max_label_staleness_hours)
    ):
        label_freshness["pass"] = False
        failures.append("label_freshness_stale")
    checks["label_freshness"] = label_freshness
    checks["delayed_labels"] = {
        "status": "current" if label_freshness["pass"] else "stale_or_missing",
        "pass": label_freshness["pass"],
        "latest_label_datetime_utc": label_freshness["latest_label_datetime_utc"],
        "observed_label_staleness_hours": observed_label_staleness_hours,
        "max_label_staleness_hours": max_label_staleness_hours,
    }

    category_drift = profile.get("category_drift")
    if isinstance(category_drift, Mapping):
        if category_drift.get("skipped") is True:
            failures.append("category_drift_skipped")
        max_tvd = _to_float(category_drift.get("max_total_variation_distance"))
        max_new_category_rate = _to_float(category_drift.get("max_new_category_rate"))
        columns = category_drift.get("columns") or {}
        if isinstance(columns, Mapping):
            for column_name, column_node in columns.items():
                if not isinstance(column_node, Mapping):
                    continue
                tvd = _to_float(column_node.get("total_variation_distance"))
                new_rate = _to_float(column_node.get("new_category_rate"))
                if max_tvd is not None and tvd is not None and tvd > max_tvd:
                    failures.append(f"{column_name}.total_variation_distance")
                if max_new_category_rate is not None and new_rate is not None and new_rate > max_new_category_rate:
                    failures.append(f"{column_name}.new_category_rate")

    active_pool_required = _parse_bool(gate_config.get("require_active_map_pool", True))
    active_pool = _as_mapping(profile.get("v2_active_pool"))
    if not active_pool:
        active_pool = _as_mapping(profile.get("active_map_pool"))
    active_pool_check = {
        "configured": bool(active_pool),
        "required": active_pool_required,
        "pass": True,
        "active_maps": active_pool.get("active_maps") or [],
        "observed_candidate_maps": active_pool.get("observed_candidate_maps") or [],
        "unexpected_candidate_maps": active_pool.get("unexpected_candidate_maps") or [],
        "unexpected_row_rate": _to_float(active_pool.get("unexpected_row_rate")),
        "max_unexpected_row_rate": _to_float(active_pool.get("max_unexpected_row_rate")),
        "legacy_row_rate": _to_float(active_pool.get("legacy_row_rate")),
        "max_legacy_row_rate": _to_float(active_pool.get("max_legacy_row_rate")),
    }
    active_failure = _profile_status_failure("active_map_pool", active_pool)
    if active_pool_required and not active_pool:
        active_pool_check["pass"] = False
        failures.append("active_map_pool_missing")
    elif active_failure:
        active_pool_check["pass"] = False
        failures.append(active_failure)
    elif active_pool.get("enabled") is False:
        active_pool_check["pass"] = False
        failures.append("active_map_pool_disabled")
    else:
        unexpected_rate = active_pool_check["unexpected_row_rate"]
        max_unexpected_rate = active_pool_check["max_unexpected_row_rate"]
        legacy_rate = active_pool_check["legacy_row_rate"]
        max_legacy_rate = active_pool_check["max_legacy_row_rate"]
        if max_unexpected_rate is not None and unexpected_rate is not None and unexpected_rate > max_unexpected_rate:
            active_pool_check["pass"] = False
            failures.append("active_map_pool_unexpected_rows")
        if max_legacy_rate is not None and legacy_rate is not None and legacy_rate > max_legacy_rate:
            active_pool_check["pass"] = False
            failures.append("active_map_pool_legacy_rows")
    checks["active_map_pool"] = active_pool_check

    completeness_required = _parse_bool(gate_config.get("require_target_completeness", True))
    completeness = _as_mapping(profile.get("target_completeness"))
    if not completeness:
        completeness = {
            "row_count": row_count_check.get("observed"),
            "train_row_count": train_count_check.get("observed"),
            "test_row_count": test_count_check.get("observed"),
            "label_col": (_as_mapping(target_node.get("target_spec"))).get("label_col"),
        }
    completeness_check = {
        "configured": bool(completeness),
        "required": completeness_required,
        "pass": True,
        "profile": dict(completeness),
    }
    completeness_failure = _profile_status_failure("target_completeness", completeness)
    if completeness_required and not completeness:
        completeness_check["pass"] = False
        failures.append("target_completeness_missing")
    elif completeness_failure:
        completeness_check["pass"] = False
        failures.append(completeness_failure)
    if any(not count_check.get("pass") for count_check in (row_count_check, train_count_check, test_count_check)):
        completeness_check["pass"] = False

    leftover_completeness = _as_mapping(profile.get("leftover_completeness"))
    if leftover_completeness:
        match_coverage = _to_float(leftover_completeness.get("match_coverage_rate"))
        min_match_coverage = _to_float(leftover_completeness.get("min_match_coverage_rate"))
        incomplete_rate = _to_float(leftover_completeness.get("incomplete_match_rate"))
        max_incomplete_rate = _to_float(leftover_completeness.get("max_incomplete_match_rate"))
        if min_match_coverage is not None and match_coverage is not None and match_coverage < min_match_coverage:
            completeness_check["pass"] = False
            failures.append("target_completeness_match_coverage")
        if max_incomplete_rate is not None and incomplete_rate is not None and incomplete_rate > max_incomplete_rate:
            completeness_check["pass"] = False
            failures.append("target_completeness_incomplete_matches")

    starter_coverage = _as_mapping(profile.get("starter_coverage"))
    if starter_coverage:
        group_coverage = _to_float(starter_coverage.get("group_coverage_rate"))
        min_group_coverage = _to_float(starter_coverage.get("min_group_coverage_rate"))
        if min_group_coverage is not None and group_coverage is not None and group_coverage < min_group_coverage:
            completeness_check["pass"] = False
            failures.append("target_completeness_starter_coverage")

    group_integrity = _as_mapping(profile.get("group_label_integrity"))
    for split_name, split_node in group_integrity.items():
        if not isinstance(split_node, Mapping):
            continue
        split_failure = _profile_status_failure(f"group_label_integrity_{split_name}", split_node)
        invalid_rate = _to_float(split_node.get("invalid_group_rate"))
        max_invalid_rate = _to_float(split_node.get("max_invalid_group_rate"))
        if split_failure:
            completeness_check["pass"] = False
            failures.append(split_failure)
        if max_invalid_rate is not None and invalid_rate is not None and invalid_rate > max_invalid_rate:
            completeness_check["pass"] = False
            failures.append(f"target_completeness_invalid_groups_{split_name}")
    checks["target_completeness"] = completeness_check

    failures = _dedupe_preserve_order(failures)
    return {
        "status": "fail" if failures else "pass",
        "pass": not failures,
        "reason": None if not failures else "data_quality_gate_failed",
        "failures": failures,
        "checks": checks,
        "profile": dict(profile),
    }


def _target_rolling_backtest_gate(
    *,
    target: str,
    target_node: Mapping[str, Any],
    primary_metric_value: Optional[float],
) -> Dict[str, Any]:
    if target not in RELEASE_GATE_V2_TARGETS:
        return {"status": "skipped", "pass": True, "reason": "non_v2_target"}

    fold_count = int(_to_float(target_node.get("rolling_backtest_fold_count")) or 0)
    windows = target_node.get("rolling_backtest_windows") or []
    if not isinstance(windows, list):
        windows = []
    failures: List[str] = []
    if fold_count <= 0:
        failures.append("missing_rolling_backtest_folds")
    if primary_metric_value is None:
        failures.append("missing_rolling_backtest_primary_metric")

    return {
        "status": "fail" if failures else "pass",
        "pass": not failures,
        "fold_count": fold_count,
        "window_count": len(windows),
        "primary_metric_value": primary_metric_value,
        "failures": failures,
    }


class GateResult(NamedTuple):
    """Uniform representation of a single release-gate outcome.

    ``passed`` carries the boolean pass/fail decision; ``detail`` optionally
    carries the richer payload (a sub-dict, etc.) already emitted elsewhere in
    the evaluation dict for that gate. This is a pure bookkeeping abstraction:
    it does not change what gets emitted, only how the final pass/fail
    booleans are reduced (via ``all(...)`` over a list of ``GateResult``s
    instead of a hand-written ``and`` chain).

    Note: Only `passed` is consumed by the ``all(...)`` reducer. `name` and
    `detail` are retained deliberately for readability and future diagnostics
    (not dead code).
    """

    name: str
    passed: bool
    detail: Any = None


def _build_target_gate_evaluation(
    *,
    target: str,
    challenger_metrics: Mapping[str, Any],
    production_metrics: Optional[Mapping[str, Any]],
    challenger_training_report: Mapping[str, Any],
    challenger_target_node: Mapping[str, Any],
    gates_config: Mapping[str, Any],
) -> Dict[str, Any]:
    primary_cfg = gates_config.get("primary_metric") or {}
    calibration_cfg = _target_gate_section(gates_config.get("calibration") or {}, target)
    slice_cfg = gates_config.get("slice_metrics") or {}

    min_relative_improvement = _to_float(primary_cfg.get("min_relative_improvement"))
    if min_relative_improvement is None:
        min_relative_improvement = 0.0

    max_ece_increase = _to_float(calibration_cfg.get("max_ece_increase"))
    if max_ece_increase is None:
        max_ece_increase = 0.0
    max_calibration_error_increase = _to_float(calibration_cfg.get("max_max_error_increase"))
    max_ece = _to_float(calibration_cfg.get("max_ece"))
    max_calibration_error = _to_float(calibration_cfg.get("max_max_error"))

    max_metric_increase = _to_float(slice_cfg.get("max_metric_increase"))
    if max_metric_increase is None:
        max_metric_increase = 0.0

    max_regressed_slices = slice_cfg.get("max_regressed_slices", 0)
    try:
        max_regressed_slices = int(max_regressed_slices)
    except (TypeError, ValueError):
        max_regressed_slices = 0

    critical_dimensions = slice_cfg.get("critical_dimensions") or []
    if not isinstance(critical_dimensions, list):
        critical_dimensions = []
    slice_metric_name = str(slice_cfg.get("metric") or "binary_logloss")

    challenger_primary = _to_float(challenger_metrics.get("primary_metric_value"))
    production_primary = _to_float((production_metrics or {}).get("primary_metric_value"))
    challenger_ece = _to_float(challenger_metrics.get("calibration_ece"))
    production_ece = _to_float((production_metrics or {}).get("calibration_ece"))
    challenger_max_error = _to_float(challenger_metrics.get("calibration_max_error"))
    production_max_error = _to_float((production_metrics or {}).get("calibration_max_error"))

    primary_gate_pass = False
    calibration_gate_pass = False
    slice_gate_pass = False
    baseline_available = production_metrics is not None

    required_improvement = None
    absolute_delta = None
    if baseline_available and challenger_primary is not None and production_primary is not None:
        required_improvement = abs(production_primary) * float(min_relative_improvement)
        absolute_delta = challenger_primary - production_primary
        observed_improvement = production_primary - challenger_primary
        primary_gate_pass = observed_improvement >= required_improvement

    ece_delta_threshold = None if production_ece is None else production_ece + float(max_ece_increase)
    ece_delta_check = _threshold_check(
        observed=challenger_ece,
        threshold=ece_delta_threshold if baseline_available else None,
        comparison="challenger_ece <= production_ece + max_ece_increase",
    )
    if baseline_available and (challenger_ece is None or production_ece is None):
        ece_delta_check.update(
            {
                "configured": True,
                "pass": False,
                "reason": "missing_challenger_or_production_ece",
            }
        )
    ece_absolute_check = _threshold_check(
        observed=challenger_ece,
        threshold=max_ece,
        comparison="challenger_ece <= max_ece",
    )
    max_error_delta_threshold = (
        None
        if production_max_error is None or max_calibration_error_increase is None
        else production_max_error + float(max_calibration_error_increase)
    )
    max_error_delta_check = _threshold_check(
        observed=challenger_max_error,
        threshold=max_error_delta_threshold if baseline_available else None,
        comparison="challenger_max_calibration_error <= production_max_calibration_error + max_max_error_increase",
    )
    if (
        baseline_available
        and max_calibration_error_increase is not None
        and (challenger_max_error is None or production_max_error is None)
    ):
        max_error_delta_check.update(
            {
                "configured": True,
                "pass": False,
                "reason": "missing_challenger_or_production_max_calibration_error",
            }
        )
    max_error_absolute_check = _threshold_check(
        observed=challenger_max_error,
        threshold=max_calibration_error,
        comparison="challenger_max_calibration_error <= max_max_error",
    )
    calibration_gate_pass = (
        baseline_available
        and ece_delta_check["pass"]
        and ece_absolute_check["pass"]
        and max_error_delta_check["pass"]
        and max_error_absolute_check["pass"]
    )

    slice_comparison = _slice_regressions(
        challenger_slices=challenger_metrics.get("slice_metrics") or {},
        production_slices=(production_metrics or {}).get("slice_metrics") or {},
        dimensions=critical_dimensions,
        metric_name=slice_metric_name,
        max_metric_increase=float(max_metric_increase),
    )
    if baseline_available:
        slice_gate_pass = slice_comparison["regressed_slice_count"] <= max_regressed_slices

    data_quality_gate = _target_data_quality_profile(
        training_report=challenger_training_report,
        target=target,
        target_node=challenger_target_node,
        gate_config=_data_quality_gate_config(gates_config, target),
    )
    rolling_backtest_gate = _target_rolling_backtest_gate(
        target=target,
        target_node=challenger_target_node,
        primary_metric_value=challenger_primary,
    )

    target_gate_results = [
        GateResult("baseline_available", baseline_available),
        GateResult("primary_metric", primary_gate_pass),
        GateResult("calibration", calibration_gate_pass),
        GateResult("slice_guardrail", slice_gate_pass),
        GateResult("data_quality", data_quality_gate["pass"], data_quality_gate),
        GateResult("rolling_backtest", rolling_backtest_gate["pass"], rolling_backtest_gate),
    ]
    all_gates_pass = all(gate.passed for gate in target_gate_results)

    return {
        "target": target,
        "baseline_available": baseline_available,
        "metric_name": challenger_metrics.get("metric_name"),
        "primary_metric": {
            "challenger": challenger_primary,
            "production": production_primary,
            "absolute_delta": absolute_delta,
            "required_relative_improvement": min_relative_improvement,
            "required_absolute_improvement": required_improvement,
            "pass": primary_gate_pass,
        },
        "calibration_ece": {
            "challenger": challenger_ece,
            "production": production_ece,
            "max_allowed_increase": max_ece_increase,
            "max_allowed_value": max_ece,
            "delta_check": ece_delta_check,
            "absolute_check": ece_absolute_check,
            "pass": ece_delta_check["pass"] and ece_absolute_check["pass"],
        },
        "calibration_max_error": {
            "challenger": challenger_max_error,
            "production": production_max_error,
            "max_allowed_increase": max_calibration_error_increase,
            "max_allowed_value": max_calibration_error,
            "delta_check": max_error_delta_check,
            "absolute_check": max_error_absolute_check,
            "pass": max_error_delta_check["pass"] and max_error_absolute_check["pass"],
        },
        "calibration": {
            "thresholds": {
                "max_ece_increase": max_ece_increase,
                "max_ece": max_ece,
                "max_max_error_increase": max_calibration_error_increase,
                "max_max_error": max_calibration_error,
            },
            "pass": calibration_gate_pass,
        },
        "slice_guardrail": {
            "metric": slice_metric_name,
            "critical_dimensions": critical_dimensions,
            "max_metric_increase": max_metric_increase,
            "max_regressed_slices": max_regressed_slices,
            "comparison": slice_comparison,
            "pass": slice_gate_pass,
        },
        "data_quality": data_quality_gate,
        "rolling_backtest": rolling_backtest_gate,
        "all_gates_pass": all_gates_pass,
    }


def build_comparison_report(
    *,
    generated_at_utc: str,
    run_id: str,
    config_snapshot: Mapping[str, str],
    scheduler: Mapping[str, Any],
    challenger_training_report: Mapping[str, Any],
    production_training_report: Optional[Mapping[str, Any]],
    production_report_path: Path,
    gates_config: Mapping[str, Any],
    promotion_policy: Mapping[str, Any],
) -> Dict[str, Any]:
    configured_targets = gates_config.get("targets") or list(DEFAULT_TARGETS)
    if not isinstance(configured_targets, list) or not configured_targets:
        configured_targets = list(DEFAULT_TARGETS)
    target_names = [str(t) for t in configured_targets]
    challenger_mlflow = _extract_mlflow_metadata(challenger_training_report)
    challenger_reproducibility = _extract_reproducibility_metadata(challenger_training_report)
    production_mlflow = (
        _extract_mlflow_metadata(production_training_report) if production_training_report is not None else None
    )
    production_reproducibility = (
        _extract_reproducibility_metadata(production_training_report) if production_training_report is not None else None
    )

    target_evaluations: Dict[str, Any] = {}
    for target in target_names:
        challenger_metrics = _target_primary_metric(challenger_training_report, target)
        challenger_target_node = _target_payload(challenger_training_report, target)
        production_metrics = (
            _target_primary_metric(production_training_report, target) if production_training_report is not None else None
        )
        target_evaluations[target] = _build_target_gate_evaluation(
            target=target,
            challenger_metrics=challenger_metrics,
            production_metrics=production_metrics,
            challenger_training_report=challenger_training_report,
            challenger_target_node=challenger_target_node,
            gates_config=gates_config,
        )
        target_evaluations[target]["registry_reference"] = _extract_target_registry_reference(
            challenger_training_report,
            target,
        )
        target_evaluations[target]["model_versions"] = {
            "candidate": target_evaluations[target]["registry_reference"],
            "baseline": (
                _extract_target_registry_reference(production_training_report, target)
                if production_training_report is not None
                else {"status": "missing", "target": target, "reason": "production_or_baseline_report_missing"}
            ),
        }

    all_targets_primary_pass = all(node["primary_metric"]["pass"] for node in target_evaluations.values())
    all_targets_calibration_pass = all(node["calibration"]["pass"] for node in target_evaluations.values())
    all_targets_slice_pass = all(node["slice_guardrail"]["pass"] for node in target_evaluations.values())
    all_targets_data_quality_pass = all(node["data_quality"]["pass"] for node in target_evaluations.values())
    all_targets_rolling_backtest_pass = all(node["rolling_backtest"]["pass"] for node in target_evaluations.values())
    all_targets_registry_reference_pass = all(
        (node.get("registry_reference") or {}).get("status") in {"pass", "skipped"}
        for node in target_evaluations.values()
    )
    production_available = production_training_report is not None
    all_targets_all_gates_pass = all(node["all_gates_pass"] for node in target_evaluations.values())

    overall_gate_results = [
        GateResult("production_baseline_available", production_available),
        GateResult("all_targets_gates", all_targets_all_gates_pass),
        GateResult("all_targets_registry_reference", all_targets_registry_reference_pass),
    ]
    all_targets_pass = all(gate.passed for gate in overall_gate_results)
    auto_promotion_allowed = _parse_bool(promotion_policy.get("auto_promotion_allowed", False))

    if all_targets_pass and auto_promotion_allowed:
        recommendation_action = "promote_automatically"
    elif all_targets_pass:
        recommendation_action = "manual_promotion_review_required"
    else:
        recommendation_action = "do_not_promote"

    report = {
        "generated_at_utc": generated_at_utc,
        "run_id": run_id,
        "config_snapshot": dict(config_snapshot),
        "scheduler": dict(scheduler),
        "challenger": {
            "trained_at_utc": challenger_training_report.get("trained_at_utc"),
            "mlflow": challenger_mlflow,
            "reproducibility": challenger_reproducibility,
        },
        "production_baseline": {
            "available": production_available,
            "training_report_path": str(production_report_path.resolve()),
            "trained_at_utc": None if production_training_report is None else production_training_report.get("trained_at_utc"),
            "mlflow": production_mlflow,
            "reproducibility": production_reproducibility,
        },
        "targets": target_evaluations,
        "go_no_go_fields": {
            "production_baseline_available": production_available,
            "all_targets_data_quality_pass": all_targets_data_quality_pass,
            "all_targets_rolling_backtest_pass": all_targets_rolling_backtest_pass,
            "all_targets_primary_metric_pass": all_targets_primary_pass,
            "all_targets_calibration_pass": all_targets_calibration_pass,
            "all_targets_slice_guardrail_pass": all_targets_slice_pass,
            "all_targets_registry_reference_pass": all_targets_registry_reference_pass,
        },
        "promotion_recommendation": {
            "gate_decision": "go" if all_targets_pass else "no_go",
            "all_targets_pass": all_targets_pass,
            "evaluated_targets": target_names,
            "auto_promotion_allowed": auto_promotion_allowed,
            "action": recommendation_action,
            "requires_manual_approval": _parse_bool(promotion_policy.get("requires_manual_approval", True)),
        },
    }
    return report


def _target_gate_failure_reasons(target_eval: Mapping[str, Any]) -> List[str]:
    reasons: List[str] = []
    if not target_eval.get("baseline_available"):
        reasons.append("production_or_baseline_report_missing")
    primary = target_eval.get("primary_metric") or {}
    if isinstance(primary, Mapping) and not primary.get("pass"):
        reasons.append("primary_metric_gate_failed")
    data_quality = target_eval.get("data_quality") or {}
    if isinstance(data_quality, Mapping) and not data_quality.get("pass"):
        failures = data_quality.get("failures") or []
        if failures:
            reasons.extend([f"data_quality:{failure}" for failure in failures])
        else:
            reasons.append(str(data_quality.get("reason") or "data_quality_gate_failed"))
    rolling = target_eval.get("rolling_backtest") or {}
    if isinstance(rolling, Mapping) and not rolling.get("pass"):
        failures = rolling.get("failures") or []
        reasons.extend([f"rolling_backtest:{failure}" for failure in failures] or ["rolling_backtest_gate_failed"])
    calibration = target_eval.get("calibration") or {}
    if isinstance(calibration, Mapping) and not calibration.get("pass"):
        ece = target_eval.get("calibration_ece") or {}
        max_error = target_eval.get("calibration_max_error") or {}
        if isinstance(ece, Mapping) and not ece.get("pass"):
            reasons.append("calibration_ece_gate_failed")
        if isinstance(max_error, Mapping) and not max_error.get("pass"):
            reasons.append("calibration_max_error_gate_failed")
        if not reasons or reasons[-1] not in {"calibration_ece_gate_failed", "calibration_max_error_gate_failed"}:
            reasons.append("calibration_gate_failed")
    slices = target_eval.get("slice_guardrail") or {}
    if isinstance(slices, Mapping) and not slices.get("pass"):
        reasons.append("slice_guardrail_gate_failed")
    registry = target_eval.get("registry_reference") or {}
    if isinstance(registry, Mapping) and registry.get("status") == "fail":
        missing = registry.get("missing_fields") or []
        if missing:
            reasons.append(f"candidate_registry_reference_missing:{','.join(str(field) for field in missing)}")
        else:
            reasons.append("candidate_registry_reference_missing")
    return _dedupe_preserve_order(reasons)
