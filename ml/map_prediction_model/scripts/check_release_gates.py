#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from env_bootstrap import load_project_env

load_project_env()


DEFAULT_TRAINING_REPORT = Path("map_prediction_model/reports/production_training_report.json")
DEFAULT_BACKTEST_SUMMARY = Path("map_prediction_model/reports/backtest_summary.json")
V2_TARGETS = ("team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2")
DEFAULT_V2_CALIBRATION_THRESHOLDS = {
    "team_pick_unordered_v2": {"max_ece": 0.05, "max_max_error": 0.20},
    "team_pick_ordered_v2": {"max_ece": 0.05, "max_max_error": 0.20},
    "leftover_v2": {"max_ece": 0.05, "max_max_error": 0.20},
}
REQUIRED_REPRODUCIBILITY_PACKAGES = ("python", "scikit-learn", "numpy", "pandas", "mlflow")


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _load_json(path: Path) -> Dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        loaded = json.load(handle)
    if not isinstance(loaded, dict):
        raise ValueError(f"Expected JSON object in {path}, got {type(loaded).__name__}.")
    return loaded


def _find_model_metric(
    target_payload: Dict[str, Any],
    model_name: str,
    metric_key: str,
) -> Optional[float]:
    models = target_payload.get("models", [])
    if not isinstance(models, list):
        return None
    for row in models:
        if not isinstance(row, dict):
            continue
        if str(row.get("model")) != model_name:
            continue
        test_metrics = row.get("test", {})
        if not isinstance(test_metrics, dict):
            return None
        metric_value = test_metrics.get(metric_key)
        if metric_value is None:
            return None
        return float(metric_value)
    return None


def _resolve_v2_targets(
    training_report: Dict[str, Any],
    explicit_targets: Optional[List[str]] = None,
) -> List[str]:
    if explicit_targets:
        invalid_targets = [target for target in explicit_targets if target not in V2_TARGETS]
        if invalid_targets:
            raise ValueError(
                f"Unsupported v2 release-gate target(s): {invalid_targets}. "
                f"Expected only: {list(V2_TARGETS)}."
            )
        return list(dict.fromkeys(explicit_targets))
    targets = training_report.get("targets", {})
    if not isinstance(targets, dict):
        return []
    return [target for target in V2_TARGETS if target in targets]


def evaluate_v2_artifact_metadata_gate(
    training_report: Dict[str, Any],
    *,
    target_names: Optional[List[str]] = None,
) -> Dict[str, Any]:
    targets = training_report.get("targets", {})
    if not isinstance(targets, dict):
        raise ValueError("training_report.targets must be an object.")

    reproducibility = training_report.get("reproducibility", {})
    if not isinstance(reproducibility, dict):
        reproducibility = {}
    training_data = reproducibility.get("training_data", {})
    feature_schema = reproducibility.get("feature_schema", {})
    package_versions = reproducibility.get("package_versions", {})

    checks: List[Dict[str, Any]] = []
    failures: List[str] = []
    selected_targets = _resolve_v2_targets(training_report, target_names)

    missing_training_data = [
        key
        for key in ("train_view", "window_start_utc", "window_end_utc", "row_count", "match_count")
        if not isinstance(training_data, dict) or training_data.get(key) in (None, "")
    ]
    missing_feature_schema = [
        key
        for key in ("feature_contract_hash", "feature_profile_hash", "feature_columns", "scoring_schema")
        if not isinstance(feature_schema, dict) or feature_schema.get(key) in (None, "", [])
    ]
    missing_packages = [
        package
        for package in REQUIRED_REPRODUCIBILITY_PACKAGES
        if not isinstance(package_versions, dict) or not package_versions.get(package)
    ]
    if selected_targets and missing_training_data:
        failures.append(f"Missing reproducibility.training_data fields: {missing_training_data}.")
    if selected_targets and missing_feature_schema:
        failures.append(f"Missing reproducibility.feature_schema fields: {missing_feature_schema}.")
    if selected_targets and missing_packages:
        failures.append(f"Missing reproducibility.package_versions entries: {missing_packages}.")

    for target_name in selected_targets:
        target_payload = targets.get(target_name)
        if not isinstance(target_payload, dict):
            failures.append(f"Missing target payload: {target_name}")
            continue
        registration = target_payload.get("mlflow_registration", {})
        if not isinstance(registration, dict) or not registration:
            failures.append(f"{target_name}: missing mlflow_registration metadata.")
            continue
        missing_registration_fields = [
            field
            for field in ("registered_model_name", "registered_model_version", "model_uri", "run_id")
            if registration.get(field) in (None, "")
        ]
        if missing_registration_fields:
            failures.append(f"{target_name}: missing mlflow_registration fields {missing_registration_fields}.")
        checks.append(
            {
                "target": target_name,
                "registered_model_name": registration.get("registered_model_name"),
                "registered_model_version": registration.get("registered_model_version"),
                "model_uri": registration.get("model_uri"),
                "run_id": registration.get("run_id"),
                "status": "fail" if missing_registration_fields else "pass",
            }
        )

    return {
        "status": "pass" if not failures else "fail",
        "checks": checks,
        "failures": failures,
    }


def evaluate_v2_calibration_gate(
    training_report: Dict[str, Any],
    *,
    thresholds_by_target: Optional[Dict[str, Dict[str, float]]] = None,
    target_names: Optional[List[str]] = None,
) -> Dict[str, Any]:
    targets = training_report.get("targets", {})
    if not isinstance(targets, dict):
        raise ValueError("training_report.targets must be an object.")

    thresholds = thresholds_by_target or DEFAULT_V2_CALIBRATION_THRESHOLDS
    selected_targets = _resolve_v2_targets(training_report, target_names)
    checks: List[Dict[str, Any]] = []
    failures: List[str] = []

    for target_name in selected_targets:
        target_payload = targets.get(target_name)
        if not isinstance(target_payload, dict):
            failures.append(f"Missing target payload: {target_name}")
            continue
        calibration = target_payload.get("calibration", {})
        if not isinstance(calibration, dict):
            failures.append(f"{target_name}: missing calibration payload.")
            continue

        target_thresholds = thresholds.get(target_name, {})
        max_ece = float(target_thresholds.get("max_ece", DEFAULT_V2_CALIBRATION_THRESHOLDS[target_name]["max_ece"]))
        max_max_error = float(
            target_thresholds.get(
                "max_max_error",
                DEFAULT_V2_CALIBRATION_THRESHOLDS[target_name]["max_max_error"],
            )
        )
        observed_ece = calibration.get("expected_calibration_error")
        observed_max_error = calibration.get("max_calibration_error")
        if observed_ece is None or observed_max_error is None:
            failures.append(f"{target_name}: missing expected_calibration_error or max_calibration_error.")
            continue
        observed_ece = float(observed_ece)
        observed_max_error = float(observed_max_error)
        passed = observed_ece <= max_ece and observed_max_error <= max_max_error
        if not passed:
            failures.append(
                f"{target_name}: calibration exceeds thresholds "
                f"(ece={observed_ece:.6f} <= {max_ece:.6f}, "
                f"max_error={observed_max_error:.6f} <= {max_max_error:.6f})."
            )
        checks.append(
            {
                "target": target_name,
                "expected_calibration_error": observed_ece,
                "max_calibration_error": observed_max_error,
                "max_ece": max_ece,
                "max_max_error": max_max_error,
                "status": "pass" if passed else "fail",
            }
        )

    return {
        "status": "pass" if not failures else "fail",
        "checks": checks,
        "failures": failures,
    }


def evaluate_benchmark_gate(
    training_report: Dict[str, Any],
    *,
    benchmark_model_name: str = "logit",
    max_metric_delta: float = 0.0,
) -> Dict[str, Any]:
    targets = training_report.get("targets", {})
    if not isinstance(targets, dict):
        raise ValueError("training_report.targets must be an object.")

    checks: List[Dict[str, Any]] = []
    failures: List[str] = []

    for target_name in ("occurrence", "decider"):
        target_payload = targets.get(target_name)
        if not isinstance(target_payload, dict):
            failures.append(f"Missing target payload: {target_name}")
            continue

        target_spec = target_payload.get("target_spec", {})
        metric_key = str(target_spec.get("primary_metric", "")).strip()
        best_model = str(target_payload.get("best_model", "")).strip()
        if not metric_key or not best_model:
            failures.append(f"{target_name}: missing primary metric or best model.")
            continue

        best_metric = _find_model_metric(target_payload, best_model, metric_key)
        benchmark_metric = _find_model_metric(target_payload, benchmark_model_name, metric_key)
        if best_metric is None:
            failures.append(
                f"{target_name}: unable to resolve {metric_key} for best model {best_model!r}."
            )
            continue
        if benchmark_metric is None:
            failures.append(
                f"{target_name}: unable to resolve {metric_key} for benchmark model {benchmark_model_name!r}."
            )
            continue

        observed_delta = float(best_metric - benchmark_metric)
        passed = observed_delta <= float(max_metric_delta)
        if not passed:
            failures.append(
                f"{target_name}: best model regression {observed_delta:.6f} exceeds max allowed delta {max_metric_delta:.6f}."
            )

        checks.append(
            {
                "target": target_name,
                "metric": metric_key,
                "best_model": best_model,
                "benchmark_model": benchmark_model_name,
                "best_metric": best_metric,
                "benchmark_metric": benchmark_metric,
                "observed_delta": observed_delta,
                "max_allowed_delta": float(max_metric_delta),
                "status": "pass" if passed else "fail",
            }
        )

    return {
        "status": "pass" if not failures else "fail",
        "benchmark_model": benchmark_model_name,
        "checks": checks,
        "failures": failures,
    }


def evaluate_drift_gate(training_report: Dict[str, Any]) -> Dict[str, Any]:
    data_quality = training_report.get("data_quality", {})
    if not isinstance(data_quality, dict):
        raise ValueError("training_report.data_quality must be an object.")
    target_metrics = data_quality.get("target_metrics", {})
    if not isinstance(target_metrics, dict):
        raise ValueError("training_report.data_quality.target_metrics must be an object.")

    checks: List[Dict[str, Any]] = []
    failures: List[str] = []

    for target_name in ("occurrence", "decider"):
        payload = target_metrics.get(target_name)
        if not isinstance(payload, dict):
            failures.append(f"Missing data_quality.target_metrics.{target_name}.")
            continue

        category_drift = payload.get("category_drift", {})
        if not isinstance(category_drift, dict):
            failures.append(f"{target_name}: missing category_drift payload.")
            continue
        if category_drift.get("skipped"):
            failures.append(f"{target_name}: category_drift gate was skipped.")
            continue

        max_tvd = float(category_drift.get("max_total_variation_distance", 0.0))
        max_new_rate = float(category_drift.get("max_new_category_rate", 0.0))
        columns = category_drift.get("columns", {})
        if not isinstance(columns, dict) or not columns:
            failures.append(f"{target_name}: empty category_drift.columns.")
            continue

        for column_name, metrics in columns.items():
            if not isinstance(metrics, dict):
                failures.append(f"{target_name}.{column_name}: invalid metric payload.")
                continue
            observed_tvd = float(metrics.get("total_variation_distance", 0.0))
            observed_new_rate = float(metrics.get("new_category_rate", 0.0))
            passed = observed_tvd <= max_tvd and observed_new_rate <= max_new_rate
            if not passed:
                failures.append(
                    f"{target_name}.{column_name}: drift exceeds thresholds "
                    f"(tvd={observed_tvd:.6f} <= {max_tvd:.6f}, new_category_rate={observed_new_rate:.6f} <= {max_new_rate:.6f})."
                )
            checks.append(
                {
                    "target": target_name,
                    "column": column_name,
                    "observed_total_variation_distance": observed_tvd,
                    "observed_new_category_rate": observed_new_rate,
                    "max_total_variation_distance": max_tvd,
                    "max_new_category_rate": max_new_rate,
                    "status": "pass" if passed else "fail",
                }
            )

    return {
        "status": "pass" if not failures else "fail",
        "checks": checks,
        "failures": failures,
    }


def evaluate_temporal_gate(
    backtest_summary: Optional[Dict[str, Any]],
    *,
    min_eligible_months: int = 3,
    max_row_binary_logloss_range: float = 0.20,
    max_adjacent_map_share_shift_tvd: float = 0.35,
) -> Dict[str, Any]:
    if backtest_summary is None:
        failure = "Missing backtest summary; temporal stability gate cannot be evaluated."
        return {
            "status": "fail",
            "checks": [],
            "failures": [failure],
        }

    targets = backtest_summary.get("targets", {})
    if not isinstance(targets, dict):
        raise ValueError("backtest_summary.targets must be an object.")

    checks: List[Dict[str, Any]] = []
    failures: List[str] = []

    for target_name in ("occurrence", "decider"):
        target_payload = targets.get(target_name)
        if not isinstance(target_payload, dict):
            failures.append(f"Missing backtest_summary.targets.{target_name}.")
            continue

        temporal = target_payload.get("temporal_stability", {})
        if not isinstance(temporal, dict):
            failures.append(f"{target_name}: missing temporal_stability payload.")
            continue

        stability_summary = temporal.get("stability_summary", {})
        if not isinstance(stability_summary, dict):
            failures.append(f"{target_name}: missing temporal_stability.stability_summary payload.")
            continue

        eligible_month_count = int(temporal.get("eligible_month_count", 0))
        if eligible_month_count < int(min_eligible_months):
            checks.append(
                {
                    "target": target_name,
                    "eligible_month_count": eligible_month_count,
                    "min_eligible_months": int(min_eligible_months),
                    "status": "insufficient_history",
                }
            )
            continue

        observed_logloss_range = float(stability_summary.get("row_binary_logloss_range", 0.0))
        observed_shift_tvd = float(stability_summary.get("max_adjacent_map_share_shift_tvd", 0.0))
        performance_instability = observed_logloss_range > float(max_row_binary_logloss_range)
        seasonality_shift = observed_shift_tvd > float(max_adjacent_map_share_shift_tvd)
        passed = not (performance_instability and seasonality_shift)
        if not passed:
            failures.append(
                f"{target_name}: temporal instability exceeded joint thresholds "
                f"(row_binary_logloss_range={observed_logloss_range:.6f} <= {max_row_binary_logloss_range:.6f}, "
                f"max_adjacent_map_share_shift_tvd={observed_shift_tvd:.6f} <= {max_adjacent_map_share_shift_tvd:.6f})."
            )

        checks.append(
            {
                "target": target_name,
                "eligible_month_count": eligible_month_count,
                "min_eligible_months": int(min_eligible_months),
                "observed_row_binary_logloss_range": observed_logloss_range,
                "max_row_binary_logloss_range": float(max_row_binary_logloss_range),
                "observed_max_adjacent_map_share_shift_tvd": observed_shift_tvd,
                "max_adjacent_map_share_shift_tvd": float(max_adjacent_map_share_shift_tvd),
                "performance_instability_exceeded": performance_instability,
                "seasonality_shift_exceeded": seasonality_shift,
                "status": "pass" if passed else "fail",
            }
        )

    return {
        "status": "pass" if not failures else "fail",
        "checks": checks,
        "failures": failures,
    }


# Per-map popularity baseline keys emitted by train_map1_model into
# backtest_summary.json -> targets.<target>.baseline_comparisons.<key>.
POPULARITY_BASELINE_KEYS = (
    "popularity_global",
    "popularity_team_role",
    "popularity_leftover",
)


def evaluate_popularity_baseline_gate(
    backtest_summary: Optional[Dict[str, Any]],
    *,
    target_names: Optional[List[str]] = None,
    require_beat: bool = False,
) -> Dict[str, Any]:
    """Record the model-vs-popularity-baseline delta per v2 target.

    Reads the popularity baseline comparisons that train_map1_model writes into
    ``backtest_summary.targets.<target>.baseline_comparisons``. The delta is
    always surfaced so a shortfall (model not beating raw map popularity) is
    visible. It only *fails* the gate when ``require_beat`` is set, keeping this
    a reporting slot rather than a hard default gate.
    """
    checks: List[Dict[str, Any]] = []
    failures: List[str] = []
    informational: List[str] = []

    if backtest_summary is None:
        return {
            "status": "pass",
            "require_beat": bool(require_beat),
            "checks": [],
            "failures": [],
            "informational": ["Missing backtest summary; popularity baseline delta not available."],
        }

    targets = backtest_summary.get("targets", {})
    if not isinstance(targets, dict):
        raise ValueError("backtest_summary.targets must be an object.")

    selected_targets = target_names if target_names else [t for t in V2_TARGETS if t in targets]

    for target_name in selected_targets:
        target_payload = targets.get(target_name)
        if not isinstance(target_payload, dict):
            informational.append(f"{target_name}: not present in backtest summary.")
            continue
        comparisons = target_payload.get("baseline_comparisons", {})
        if not isinstance(comparisons, dict):
            comparisons = {}
        popularity_comparisons = {
            key: comparisons[key]
            for key in POPULARITY_BASELINE_KEYS
            if isinstance(comparisons.get(key), dict)
        }
        if not popularity_comparisons:
            informational.append(f"{target_name}: no popularity baseline comparison recorded.")
            continue

        for baseline_key, comparison in popularity_comparisons.items():
            beats = bool(comparison.get("beats_baseline", False))
            margin = comparison.get("improvement_margin")
            model_metric = comparison.get("model_metric")
            baseline_metric = comparison.get("baseline_metric")
            primary_metric = comparison.get("primary_metric")
            status = "pass" if beats else ("fail" if require_beat else "below_baseline")
            checks.append(
                {
                    "target": target_name,
                    "baseline": baseline_key,
                    "primary_metric": primary_metric,
                    "model_metric": model_metric,
                    "baseline_metric": baseline_metric,
                    "improvement_margin": margin,
                    "beats_baseline": beats,
                    "require_beat": bool(require_beat),
                    "status": status,
                }
            )
            if not beats:
                message = (
                    f"{target_name}: model did not beat {baseline_key} baseline "
                    f"(model_{primary_metric}={model_metric}, baseline_{primary_metric}={baseline_metric}, "
                    f"margin={margin})."
                )
                if require_beat:
                    failures.append(message)
                else:
                    informational.append(message)

    return {
        "status": "pass" if not failures else "fail",
        "require_beat": bool(require_beat),
        "checks": checks,
        "failures": failures,
        "informational": informational,
    }


def evaluate_release_gates(
    *,
    training_report: Dict[str, Any],
    backtest_summary: Optional[Dict[str, Any]] = None,
    benchmark_model_name: str = "logit",
    max_metric_delta: float = 0.0,
    temporal_min_eligible_months: int = 3,
    temporal_max_row_binary_logloss_range: float = 0.20,
    temporal_max_adjacent_map_share_shift_tvd: float = 0.35,
    v2_calibration_thresholds: Optional[Dict[str, Dict[str, float]]] = None,
    v2_targets: Optional[List[str]] = None,
    require_beat_popularity_baseline: bool = False,
) -> Dict[str, Any]:
    benchmark_gate = evaluate_benchmark_gate(
        training_report,
        benchmark_model_name=benchmark_model_name,
        max_metric_delta=max_metric_delta,
    )
    drift_gate = evaluate_drift_gate(training_report)
    temporal_gate = evaluate_temporal_gate(
        backtest_summary,
        min_eligible_months=temporal_min_eligible_months,
        max_row_binary_logloss_range=temporal_max_row_binary_logloss_range,
        max_adjacent_map_share_shift_tvd=temporal_max_adjacent_map_share_shift_tvd,
    )
    v2_calibration_gate = evaluate_v2_calibration_gate(
        training_report,
        thresholds_by_target=v2_calibration_thresholds,
        target_names=v2_targets,
    )
    v2_artifact_metadata_gate = evaluate_v2_artifact_metadata_gate(
        training_report,
        target_names=v2_targets,
    )
    popularity_baseline_gate = evaluate_popularity_baseline_gate(
        backtest_summary,
        target_names=v2_targets,
        require_beat=require_beat_popularity_baseline,
    )

    failures = (
        list(benchmark_gate["failures"])
        + list(drift_gate["failures"])
        + list(temporal_gate["failures"])
        + list(v2_calibration_gate["failures"])
        + list(v2_artifact_metadata_gate["failures"])
        + list(popularity_baseline_gate["failures"])
    )
    status = "pass" if not failures else "fail"

    return {
        "status": status,
        "generated_at_utc": _utc_now_iso(),
        "gates": {
            "benchmark": benchmark_gate,
            "drift": drift_gate,
            "temporal": temporal_gate,
            "v2_calibration": v2_calibration_gate,
            "v2_artifact_metadata": v2_artifact_metadata_gate,
            "popularity_baseline": popularity_baseline_gate,
        },
        "failures": failures,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate release promotion gates from training report metrics."
    )
    parser.add_argument(
        "--training-report",
        default=str(DEFAULT_TRAINING_REPORT),
        help=f"Path to training_report.json (default: {DEFAULT_TRAINING_REPORT}).",
    )
    parser.add_argument(
        "--backtest-summary",
        default=str(DEFAULT_BACKTEST_SUMMARY),
        help=(
            "Optional path to backtest_summary.json for audit traceability. "
            f"Default: {DEFAULT_BACKTEST_SUMMARY}"
        ),
    )
    parser.add_argument(
        "--benchmark-model",
        default="logit",
        help="Benchmark model expected as release baseline (default: logit).",
    )
    parser.add_argument(
        "--max-metric-delta",
        type=float,
        default=0.0,
        help=(
            "Max allowed (best - benchmark) delta for lower-is-better metrics. "
            "Default: 0.0."
        ),
    )
    parser.add_argument(
        "--temporal-min-eligible-months",
        type=int,
        default=3,
        help="Minimum eligible months required before temporal stability thresholds are enforced.",
    )
    parser.add_argument(
        "--temporal-max-row-binary-logloss-range",
        type=float,
        default=0.20,
        help="Max allowed monthly row-binary-logloss range before temporal instability is flagged.",
    )
    parser.add_argument(
        "--temporal-max-adjacent-map-share-shift-tvd",
        type=float,
        default=0.35,
        help="Max allowed adjacent-month actual map-share TVD before seasonality shift is flagged.",
    )
    parser.add_argument(
        "--v2-targets",
        default="",
        help="Comma-separated v2 targets to enforce calibration and artifact metadata gates for. Defaults to v2 targets present in the report.",
    )
    parser.add_argument(
        "--v2-calibration-thresholds-json",
        default="",
        help="Optional JSON object of per-v2-target calibration thresholds with max_ece and max_max_error.",
    )
    parser.add_argument(
        "--require-beat-popularity-baseline",
        action="store_true",
        help=(
            "Fail the release gate if any v2 target's best model does not beat the per-map "
            "popularity baseline on the rolling backtest. Default off (the delta is always "
            "recorded and surfaced, but does not fail the gate)."
        ),
    )
    parser.add_argument(
        "--output",
        default=".gate-results/release_gate_results.json",
        help="Output JSON path for gate results.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    training_report_path = Path(args.training_report)
    if not training_report_path.exists():
        raise SystemExit(f"Missing training report: {training_report_path}")

    training_report = _load_json(training_report_path)
    backtest_summary_path = Path(args.backtest_summary)
    backtest_summary_exists = backtest_summary_path.exists()
    backtest_summary = _load_json(backtest_summary_path) if backtest_summary_exists else None
    v2_targets = [token.strip() for token in str(args.v2_targets).split(",") if token.strip()] or None
    v2_thresholds = None
    if str(args.v2_calibration_thresholds_json).strip():
        parsed_thresholds = json.loads(str(args.v2_calibration_thresholds_json))
        if not isinstance(parsed_thresholds, dict):
            raise SystemExit("--v2-calibration-thresholds-json must decode to an object.")
        v2_thresholds = parsed_thresholds

    gate_result = evaluate_release_gates(
        training_report=training_report,
        backtest_summary=backtest_summary,
        benchmark_model_name=args.benchmark_model,
        max_metric_delta=float(args.max_metric_delta),
        temporal_min_eligible_months=int(args.temporal_min_eligible_months),
        temporal_max_row_binary_logloss_range=float(args.temporal_max_row_binary_logloss_range),
        temporal_max_adjacent_map_share_shift_tvd=float(args.temporal_max_adjacent_map_share_shift_tvd),
        v2_calibration_thresholds=v2_thresholds,
        v2_targets=v2_targets,
        require_beat_popularity_baseline=bool(args.require_beat_popularity_baseline),
    )
    gate_result["inputs"] = {
        "training_report": str(training_report_path),
        "backtest_summary": str(backtest_summary_path),
        "backtest_summary_exists": backtest_summary_exists,
        "benchmark_model": args.benchmark_model,
        "max_metric_delta": float(args.max_metric_delta),
        "temporal_min_eligible_months": int(args.temporal_min_eligible_months),
        "temporal_max_row_binary_logloss_range": float(args.temporal_max_row_binary_logloss_range),
        "temporal_max_adjacent_map_share_shift_tvd": float(args.temporal_max_adjacent_map_share_shift_tvd),
        "v2_targets": v2_targets,
        "v2_calibration_thresholds": v2_thresholds or DEFAULT_V2_CALIBRATION_THRESHOLDS,
        "require_beat_popularity_baseline": bool(args.require_beat_popularity_baseline),
    }

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as handle:
        json.dump(gate_result, handle, indent=2)

    print(json.dumps(gate_result, indent=2))
    if gate_result["status"] != "pass":
        raise SystemExit(2)


if __name__ == "__main__":
    main()
