"""Experiment-matrix materialization + format-transfer decision reporting
(concern 1 of the retrain_job package split).

Pure code motion: every function here was moved verbatim from
``scripts/retrain_job.py``. Covers expanding an ``experiment_matrix`` config
block into concrete run combinations, summarizing per-combo training
results, ranking/championing per target, and the downstream pooled
format-transfer viability decision report + its markdown rendering.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

from .constants import (
    DEFAULT_EXPERIMENT_MATRIX_MAX_COMBINATIONS,
    FORMAT_TRANSFER_REQUIRED_SLICES,
    FORMAT_TRANSFER_TARGETS,
    REPO_ROOT,
)
from .utils import (
    _canonical_json,
    _dedupe_preserve_order,
    _load_json,
    _parse_bool,
    _slugify_identifier,
    _split_cli_tokens,
    _to_float,
    resolve_path,
)


def _parse_model_hyperparameters_json(raw: Any) -> Dict[str, Dict[str, Any]]:
    if raw in (None, ""):
        return {}
    payload = raw
    if isinstance(raw, str):
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError("training.args.model_hyperparams_json must be a JSON object keyed by model name.") from exc
    if payload is None:
        return {}
    if not isinstance(payload, Mapping):
        raise ValueError("training.args.model_hyperparams_json must be a JSON object keyed by model name.")

    normalized: Dict[str, Dict[str, Any]] = {}
    for model_name, params in payload.items():
        key = str(model_name).strip()
        if not key:
            continue
        if params is None:
            normalized[key] = {}
            continue
        if not isinstance(params, Mapping):
            raise ValueError(f"training.args.model_hyperparams_json.{key} must be a mapping/object.")
        normalized[key] = dict(params)
    return normalized


def build_experiment_run_tags(
    *,
    run_id: str,
    combo_id: str,
    target: str,
    model: str,
    hparam_set: str,
    hparams: Mapping[str, Any],
    feature_profile: str,
    weighting_regime: str,
) -> Dict[str, str]:
    return {
        "matrix_parent_run_id": run_id,
        "matrix_combo_id": combo_id,
        "matrix_mode": "true",
        "target": str(target),
        "model": str(model),
        "hparam_set": str(hparam_set),
        "hparams": _canonical_json(dict(hparams)),
        "feature_profile": str(feature_profile),
        "weighting_regime": str(weighting_regime),
    }


def materialize_experiment_matrix(
    *,
    config: Mapping[str, Any],
    training_args: Mapping[str, Any],
) -> Optional[Dict[str, Any]]:
    raw_matrix = config.get("experiment_matrix")
    if raw_matrix is None:
        return None
    if not isinstance(raw_matrix, Mapping):
        raise ValueError("experiment_matrix must be a mapping/object")
    if not _parse_bool(raw_matrix.get("enabled", False)):
        return None

    targets = _dedupe_preserve_order(_split_cli_tokens(raw_matrix.get("targets") or training_args.get("targets")))
    if not targets:
        raise ValueError("experiment_matrix requires at least one target")

    models = _dedupe_preserve_order(_split_cli_tokens(raw_matrix.get("models") or training_args.get("models")))
    if not models:
        raise ValueError("experiment_matrix requires at least one model")

    raw_feature_profiles = raw_matrix.get("feature_profiles")
    default_feature_profile = str(training_args.get("feature_profile") or "full")
    default_include = _split_cli_tokens(training_args.get("include_features"))
    default_exclude = _split_cli_tokens(training_args.get("exclude_features"))
    feature_profiles: List[Dict[str, Any]] = []
    if raw_feature_profiles is None:
        feature_profiles = [
            {
                "name": default_feature_profile,
                "feature_profile": training_args.get("feature_profile"),
                "include_features": default_include,
                "exclude_features": default_exclude,
            }
        ]
    else:
        if not isinstance(raw_feature_profiles, list) or not raw_feature_profiles:
            raise ValueError("experiment_matrix.feature_profiles must be a non-empty list")
        for index, entry in enumerate(raw_feature_profiles, start=1):
            if isinstance(entry, str):
                feature_profiles.append(
                    {
                        "name": entry.strip(),
                        "feature_profile": entry.strip(),
                        "include_features": [],
                        "exclude_features": [],
                    }
                )
                continue
            if not isinstance(entry, Mapping):
                raise ValueError("experiment_matrix.feature_profiles entries must be strings or mappings")
            profile_name = str(entry.get("name") or entry.get("feature_profile") or f"profile_{index}").strip()
            if not profile_name:
                raise ValueError("experiment_matrix.feature_profiles entries must define a non-empty name")
            feature_profiles.append(
                {
                    "name": profile_name,
                    "feature_profile": entry.get("feature_profile"),
                    "include_features": _split_cli_tokens(entry.get("include_features")),
                    "exclude_features": _split_cli_tokens(entry.get("exclude_features")),
                }
            )

    raw_weighting_regimes = raw_matrix.get("weighting_regimes")
    default_weighting_regime = str(training_args.get("sample_weighting_regime") or "uniform").strip() or "uniform"
    if raw_weighting_regimes is None:
        weighting_regimes = [default_weighting_regime]
    else:
        weighting_regimes = _dedupe_preserve_order(_split_cli_tokens(raw_weighting_regimes))
        if not weighting_regimes:
            raise ValueError("experiment_matrix.weighting_regimes must resolve at least one regime")

    default_hyperparameters = _parse_model_hyperparameters_json(training_args.get("model_hyperparams_json"))
    raw_hparam_sets = raw_matrix.get("hyperparameter_sets") or {}
    if not isinstance(raw_hparam_sets, Mapping):
        raise ValueError("experiment_matrix.hyperparameter_sets must be a mapping/object")

    hyperparameter_sets: Dict[str, List[Dict[str, Any]]] = {}
    for model_name in models:
        model_sets = raw_hparam_sets.get(model_name)
        if model_sets is None:
            hyperparameter_sets[model_name] = [
                {
                    "name": "default",
                    "params": dict(default_hyperparameters.get(model_name, {})),
                }
            ]
            continue
        if not isinstance(model_sets, list) or not model_sets:
            raise ValueError(f"experiment_matrix.hyperparameter_sets.{model_name} must be a non-empty list")
        normalized_sets: List[Dict[str, Any]] = []
        for index, entry in enumerate(model_sets, start=1):
            if not isinstance(entry, Mapping):
                raise ValueError(f"experiment_matrix.hyperparameter_sets.{model_name} entries must be mappings")
            set_name = str(entry.get("name") or f"set_{index}").strip()
            params = entry.get("params") or {}
            if not isinstance(params, Mapping):
                raise ValueError(f"experiment_matrix.hyperparameter_sets.{model_name}.{set_name}.params must be a mapping/object")
            normalized_sets.append({"name": set_name, "params": dict(params)})
        hyperparameter_sets[model_name] = normalized_sets

    combinations: List[Dict[str, Any]] = []
    for target in targets:
        for model in models:
            model_sets = hyperparameter_sets.get(model, [])
            for hparam_set in model_sets:
                for profile in feature_profiles:
                    for weighting_regime in weighting_regimes:
                        combo_label = "__".join(
                            [
                                f"target-{target}",
                                f"model-{model}",
                                f"hparams-{hparam_set['name']}",
                                f"profile-{profile['name']}",
                                f"weighting-{weighting_regime}",
                            ]
                        )
                        combinations.append(
                            {
                                "combo_id": _slugify_identifier(combo_label),
                                "target": target,
                                "model": model,
                                "hparam_set": str(hparam_set["name"]),
                                "hparams": dict(hparam_set["params"]),
                                "feature_profile": str(profile["name"]),
                                "weighting_regime": str(weighting_regime),
                                "feature_profile_args": {
                                    "feature_profile": profile.get("feature_profile"),
                                    "include_features": list(profile.get("include_features") or []),
                                    "exclude_features": list(profile.get("exclude_features") or []),
                                },
                            }
                        )

    max_combinations_raw = raw_matrix.get("max_combinations", DEFAULT_EXPERIMENT_MATRIX_MAX_COMBINATIONS)
    try:
        max_combinations = int(max_combinations_raw)
    except (TypeError, ValueError):
        raise ValueError("experiment_matrix.max_combinations must be an integer") from None
    if max_combinations < 1:
        raise ValueError("experiment_matrix.max_combinations must be >= 1")
    if len(combinations) > max_combinations:
        raise ValueError(
            f"experiment_matrix expands to {len(combinations)} combinations, "
            f"which exceeds max_combinations={max_combinations}"
        )

    return {
        "targets": targets,
        "models": models,
        "feature_profiles": feature_profiles,
        "weighting_regimes": weighting_regimes,
        "hyperparameter_sets": hyperparameter_sets,
        "max_combinations": max_combinations,
        "combinations": combinations,
    }


def summarize_experiment_run(
    *,
    combo: Mapping[str, Any],
    combo_run_dir: Path,
    training_report: Mapping[str, Any],
    command: List[str],
) -> Dict[str, Any]:
    target = str(combo["target"])
    target_node = (training_report.get("targets") or {}).get(target) or {}
    if not isinstance(target_node, Mapping):
        target_node = {}

    primary_metric_name = str(((target_node.get("target_spec") or {}).get("primary_metric")) or "")
    primary_metric_value = _to_float(target_node.get("best_model_test_primary_metric"))
    calibration_ece = _to_float(((target_node.get("calibration") or {}).get("expected_calibration_error")))
    report_feature_profile = training_report.get("feature_profile") or {}
    if not isinstance(report_feature_profile, Mapping):
        report_feature_profile = {}

    mlflow_meta = training_report.get("mlflow") or {}
    if not isinstance(mlflow_meta, Mapping):
        mlflow_meta = {}
    sample_weighting = training_report.get("sample_weighting") or {}
    if not isinstance(sample_weighting, Mapping):
        sample_weighting = {}

    return {
        "combo_id": combo["combo_id"],
        "target": target,
        "model": combo["model"],
        "hparam_set": combo["hparam_set"],
        "hparams": dict(combo.get("hparams") or {}),
        "feature_profile": combo["feature_profile"],
        "weighting_regime": combo.get("weighting_regime") or sample_weighting.get("regime") or "uniform",
        "feature_profile_base": report_feature_profile.get("base_profile"),
        "feature_profile_hash": report_feature_profile.get("feature_profile_hash"),
        "primary_metric_name": primary_metric_name,
        "primary_metric_value": primary_metric_value,
        "calibration_ece": calibration_ece,
        "best_model": target_node.get("best_model"),
        "slice_metrics": dict(target_node.get("slice_metrics") or {}),
        "train_command": command,
        "training_report_path": str((combo_run_dir / "training_artifacts" / "training_report.json").resolve()),
        "combo_run_directory": str(combo_run_dir.resolve()),
        "mlflow": {
            "run_id": mlflow_meta.get("run_id"),
            "run_name": mlflow_meta.get("run_name"),
            "experiment_name": mlflow_meta.get("experiment_name"),
        },
    }


def build_experiment_matrix_report(
    *,
    generated_at_utc: str,
    run_id: str,
    config_snapshot: Mapping[str, str],
    matrix_definition: Mapping[str, Any],
    results: Sequence[Mapping[str, Any]],
) -> Dict[str, Any]:
    rankings_by_target: Dict[str, List[Dict[str, Any]]] = {}
    champions_by_target: Dict[str, Dict[str, Any]] = {}

    grouped: Dict[str, List[Mapping[str, Any]]] = {}
    for row in results:
        grouped.setdefault(str(row["target"]), []).append(row)

    for target, rows in grouped.items():
        metric_name = str(rows[0].get("primary_metric_name") or "")
        lower_is_better = metric_name.endswith("logloss") or metric_name.endswith("brier")
        sortable = [row for row in rows if _to_float(row.get("primary_metric_value")) is not None]
        ordered = sorted(
            sortable,
            key=lambda row: float(row["primary_metric_value"]),
            reverse=not lower_is_better,
        )
        rankings_by_target[target] = [
            {
                "rank": index + 1,
                "combo_id": row["combo_id"],
                "model": row["model"],
                "hparam_set": row["hparam_set"],
                "feature_profile": row["feature_profile"],
                "weighting_regime": row.get("weighting_regime"),
                "primary_metric_name": row["primary_metric_name"],
                "primary_metric_value": row["primary_metric_value"],
                "mlflow_run_id": (row.get("mlflow") or {}).get("run_id"),
            }
            for index, row in enumerate(ordered)
        ]
        if ordered:
            best = ordered[0]
            champions_by_target[target] = {
                "combo_id": best["combo_id"],
                "model": best["model"],
                "hparam_set": best["hparam_set"],
                "feature_profile": best["feature_profile"],
                "weighting_regime": best.get("weighting_regime"),
                "primary_metric_name": best["primary_metric_name"],
                "primary_metric_value": best["primary_metric_value"],
                "mlflow_run_id": (best.get("mlflow") or {}).get("run_id"),
            }

    return {
        "generated_at_utc": generated_at_utc,
        "run_id": run_id,
        "config_snapshot": dict(config_snapshot),
        "matrix_definition": {
            "targets": list(matrix_definition.get("targets") or []),
            "models": list(matrix_definition.get("models") or []),
            "feature_profiles": list(matrix_definition.get("feature_profiles") or []),
            "weighting_regimes": list(matrix_definition.get("weighting_regimes") or []),
            "hyperparameter_sets": dict(matrix_definition.get("hyperparameter_sets") or {}),
            "max_combinations": matrix_definition.get("max_combinations"),
            "combination_count": len(list(matrix_definition.get("combinations") or [])),
        },
        "results": [dict(row) for row in results],
        "rankings_by_target": rankings_by_target,
        "champions_by_target": champions_by_target,
    }


def _metric_lower_is_better(metric_name: str) -> bool:
    normalized = str(metric_name or "").strip().lower()
    return normalized.endswith("logloss") or normalized.endswith("brier") or normalized.endswith("error")


def _classify_metric_delta(
    *,
    metric_name: str,
    challenger_value: Optional[float],
    baseline_value: Optional[float],
    neutral_margin: float = 0.0025,
) -> str:
    if challenger_value is None or baseline_value is None:
        return "unknown"
    delta = float(challenger_value) - float(baseline_value)
    if _metric_lower_is_better(metric_name):
        if delta <= -neutral_margin:
            return "improves"
        if delta >= neutral_margin:
            return "harms"
        return "neutral"
    if delta >= neutral_margin:
        return "improves"
    if delta <= -neutral_margin:
        return "harms"
    return "neutral"


def _sorted_metric_rows(rows: Sequence[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
    if not rows:
        return []
    metric_name = str(rows[0].get("primary_metric_name") or "")
    lower_is_better = _metric_lower_is_better(metric_name)
    sortable = [row for row in rows if _to_float(row.get("primary_metric_value")) is not None]
    return sorted(
        sortable,
        key=lambda row: float(row["primary_metric_value"]),
        reverse=not lower_is_better,
    )


def _best_result(rows: Sequence[Mapping[str, Any]]) -> Optional[Mapping[str, Any]]:
    ordered = _sorted_metric_rows(rows)
    return ordered[0] if ordered else None


def _load_target_report(result: Mapping[str, Any]) -> Dict[str, Any]:
    training_report_path = Path(str(result.get("training_report_path") or "")).resolve()
    training_report = _load_json(training_report_path)
    target_name = str(result.get("target") or "")
    target_node = (training_report.get("targets") or {}).get(target_name) or {}
    if not isinstance(target_node, Mapping):
        target_node = {}
    return {
        "training_report_path": str(training_report_path),
        "training_report": training_report,
        "target": dict(target_node),
    }


def _resolve_low_confidence_threshold(training_report: Mapping[str, Any], target_node: Mapping[str, Any]) -> int:
    evaluation_node = training_report.get("evaluation") or {}
    if not isinstance(evaluation_node, Mapping):
        evaluation_node = {}
    backtest_cfg = evaluation_node.get("backtest_config") or {}
    if not isinstance(backtest_cfg, Mapping):
        backtest_cfg = {}
    slice_min_samples = _to_float(backtest_cfg.get("slice_min_samples"))
    min_test_matches = _to_float(backtest_cfg.get("min_test_matches"))
    if slice_min_samples is None:
        best_of_node = (target_node.get("slice_metrics") or {}).get("best_of") or {}
        slice_min_samples = _to_float(best_of_node.get("min_samples_per_slice"))
    return int(max(slice_min_samples or 50.0, min_test_matches or 0.0, 100.0))


def _build_result_identity(result: Mapping[str, Any]) -> Dict[str, Any]:
    return {
        "combo_id": result.get("combo_id"),
        "model": result.get("model"),
        "hparam_set": result.get("hparam_set"),
        "feature_profile": result.get("feature_profile"),
        "weighting_regime": result.get("weighting_regime"),
        "primary_metric_name": result.get("primary_metric_name"),
        "primary_metric_value": result.get("primary_metric_value"),
        "training_report_path": result.get("training_report_path"),
        "mlflow": dict(result.get("mlflow") or {}),
    }


def _slice_metric_value(slice_node: Mapping[str, Any], metric_name: str) -> Optional[float]:
    return _to_float(slice_node.get(metric_name))


def _build_best_of_slice_assessments(
    *,
    target_name: str,
    champion_result: Mapping[str, Any],
    champion_target_node: Mapping[str, Any],
    champion_training_report: Mapping[str, Any],
    baseline_result: Optional[Mapping[str, Any]],
    baseline_target_node: Optional[Mapping[str, Any]],
) -> Dict[str, Any]:
    slice_metric_name = "binary_logloss"
    required_formats = FORMAT_TRANSFER_REQUIRED_SLICES.get(target_name, tuple())
    champion_slices = (((champion_target_node.get("slice_metrics") or {}).get("best_of") or {}).get("metrics") or {})
    if not isinstance(champion_slices, Mapping):
        champion_slices = {}
    baseline_slices = (
        (((baseline_target_node or {}).get("slice_metrics") or {}).get("best_of") or {}).get("metrics") or {}
    )
    if not isinstance(baseline_slices, Mapping):
        baseline_slices = {}

    low_confidence_threshold = _resolve_low_confidence_threshold(champion_training_report, champion_target_node)
    slices: Dict[str, Any] = {}
    for format_name in required_formats:
        champion_slice = champion_slices.get(format_name) or {}
        if not isinstance(champion_slice, Mapping):
            champion_slice = {}
        baseline_slice = baseline_slices.get(format_name) or {}
        if not isinstance(baseline_slice, Mapping):
            baseline_slice = {}
        champion_metric = _slice_metric_value(champion_slice, slice_metric_name)
        baseline_metric = _slice_metric_value(baseline_slice, slice_metric_name)
        row_count = int(_to_float(champion_slice.get("row_count")) or 0)
        confidence = "low" if row_count < low_confidence_threshold else "high"
        delta_vs_baseline = None
        if champion_metric is not None and baseline_metric is not None:
            delta_vs_baseline = float(champion_metric) - float(baseline_metric)
        slices[format_name] = {
            "status": _classify_metric_delta(
                metric_name=slice_metric_name,
                challenger_value=champion_metric,
                baseline_value=baseline_metric,
            ),
            "metric_name": slice_metric_name,
            "confidence": confidence,
            "low_confidence_row_threshold": int(low_confidence_threshold),
            "champion": {
                "combo_id": champion_result.get("combo_id"),
                "metric_value": champion_metric,
                "row_count": row_count,
                "positive_count": int(_to_float(champion_slice.get("positive_count")) or 0),
                "positive_rate": _to_float(champion_slice.get("positive_rate")),
            },
            "bo3_dominated_baseline": None
            if baseline_result is None
            else {
                "combo_id": baseline_result.get("combo_id"),
                "metric_value": baseline_metric,
                "row_count": int(_to_float(baseline_slice.get("row_count")) or 0),
                "positive_count": int(_to_float(baseline_slice.get("positive_count")) or 0),
                "positive_rate": _to_float(baseline_slice.get("positive_rate")),
            },
            "delta_vs_bo3_dominated_baseline": delta_vs_baseline,
        }
    return {
        "metric_name": slice_metric_name,
        "required_formats": list(required_formats),
        "slices": slices,
    }


def _build_candidate_map_slice_summary(target_node: Mapping[str, Any]) -> Dict[str, Any]:
    candidate_map_node = ((target_node.get("slice_metrics") or {}).get("candidate_map") or {})
    raw_metrics = candidate_map_node.get("metrics") or {}
    if not isinstance(raw_metrics, Mapping):
        raw_metrics = {}
    rows: List[Dict[str, Any]] = []
    for candidate_map, metrics in raw_metrics.items():
        if not isinstance(metrics, Mapping):
            continue
        rows.append(
            {
                "candidate_map": str(candidate_map),
                "binary_logloss": _to_float(metrics.get("binary_logloss")),
                "row_count": int(_to_float(metrics.get("row_count")) or 0),
                "positive_count": int(_to_float(metrics.get("positive_count")) or 0),
                "positive_rate": _to_float(metrics.get("positive_rate")),
            }
        )
    rows.sort(key=lambda row: (float(row["binary_logloss"]) if row["binary_logloss"] is not None else float("inf"), row["candidate_map"]))
    return {
        "metric_name": "binary_logloss",
        "slice_count": int(candidate_map_node.get("slice_count") or len(rows)),
        "slices": rows,
    }


def _summarize_match_format_effect(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    paired: Dict[tuple[str, str, str], Dict[str, Mapping[str, Any]]] = {}
    for row in rows:
        key = (
            str(row.get("model") or ""),
            str(row.get("hparam_set") or ""),
            str(row.get("weighting_regime") or "uniform"),
        )
        paired.setdefault(key, {})[str(row.get("feature_profile") or "")] = row

    comparisons: List[Dict[str, Any]] = []
    for (model, hparam_set, weighting_regime), variants in sorted(paired.items()):
        with_match_format = variants.get("full")
        without_match_format = variants.get("no_match_format")
        if with_match_format is None or without_match_format is None:
            continue
        metric_name = str(with_match_format.get("primary_metric_name") or without_match_format.get("primary_metric_name") or "")
        with_value = _to_float(with_match_format.get("primary_metric_value"))
        without_value = _to_float(without_match_format.get("primary_metric_value"))
        delta = None if with_value is None or without_value is None else float(with_value) - float(without_value)
        comparisons.append(
            {
                "model": model,
                "hparam_set": hparam_set,
                "weighting_regime": weighting_regime,
                "metric_name": metric_name,
                "with_match_format_combo_id": with_match_format.get("combo_id"),
                "without_match_format_combo_id": without_match_format.get("combo_id"),
                "with_match_format_metric_value": with_value,
                "without_match_format_metric_value": without_value,
                "delta_with_minus_without": delta,
                "status": _classify_metric_delta(
                    metric_name=metric_name,
                    challenger_value=with_value,
                    baseline_value=without_value,
                ),
            }
        )

    metric_name = str(comparisons[0].get("metric_name") or "") if comparisons else ""
    mean_delta = None
    if comparisons:
        delta_values = [float(item["delta_with_minus_without"]) for item in comparisons if item["delta_with_minus_without"] is not None]
        if delta_values:
            mean_delta = float(sum(delta_values) / len(delta_values))
    status = _classify_metric_delta(
        metric_name=metric_name,
        challenger_value=mean_delta,
        baseline_value=0.0,
    ) if mean_delta is not None else "unknown"
    return {
        "status": status,
        "paired_comparison_count": len(comparisons),
        "comparison_metric_name": metric_name,
        "mean_delta_with_minus_without": mean_delta,
        "pairwise_status_counts": {
            "improves": sum(1 for item in comparisons if item["status"] == "improves"),
            "neutral": sum(1 for item in comparisons if item["status"] == "neutral"),
            "harms": sum(1 for item in comparisons if item["status"] == "harms"),
            "unknown": sum(1 for item in comparisons if item["status"] == "unknown"),
        },
        "comparisons": comparisons,
    }


def _build_target_decision_summary(
    *,
    target_name: str,
    champion_result: Mapping[str, Any],
    best_of_slices: Mapping[str, Any],
    match_format_effect: Mapping[str, Any],
    calibration_summary: Mapping[str, Any],
) -> Dict[str, Any]:
    applicable_formats = FORMAT_TRANSFER_REQUIRED_SLICES.get(target_name, tuple())
    slice_nodes = best_of_slices.get("slices") or {}
    if not isinstance(slice_nodes, Mapping):
        slice_nodes = {}

    harmful_high_confidence = [
        format_name
        for format_name in applicable_formats
        if (slice_nodes.get(format_name) or {}).get("status") == "harms"
        and (slice_nodes.get(format_name) or {}).get("confidence") == "high"
    ]
    low_confidence_formats = [
        format_name
        for format_name in applicable_formats
        if (slice_nodes.get(format_name) or {}).get("confidence") == "low"
    ]
    missing_formats = [format_name for format_name in applicable_formats if format_name not in slice_nodes]
    calibration_status = _classify_metric_delta(
        metric_name="expected_calibration_error",
        challenger_value=_to_float(calibration_summary.get("champion_ece")),
        baseline_value=_to_float(calibration_summary.get("bo3_dominated_baseline_ece")),
    )

    if harmful_high_confidence:
        viability = "not_viable"
    elif missing_formats or low_confidence_formats:
        viability = "provisional"
    else:
        viability = "viable"

    return {
        "status": viability,
        "champion_combo_id": champion_result.get("combo_id"),
        "bo1_vs_bo3_dominated_baseline": (slice_nodes.get("Bo1") or {}).get("status", "not_applicable"),
        "bo5_vs_bo3_dominated_baseline": (slice_nodes.get("Bo5") or {}).get("status", "not_applicable"),
        "calibration_vs_bo3_dominated_baseline": calibration_status,
        "match_format_effect": match_format_effect.get("status"),
        "high_confidence_regressions": harmful_high_confidence,
        "low_confidence_formats": low_confidence_formats,
        "missing_formats": missing_formats,
    }


def build_format_transfer_decision_report(
    *,
    matrix_report: Mapping[str, Any],
) -> Dict[str, Any]:
    results = [row for row in (matrix_report.get("results") or []) if isinstance(row, Mapping)]
    results_by_target: Dict[str, List[Mapping[str, Any]]] = {}
    for row in results:
        target_name = str(row.get("target") or "")
        results_by_target.setdefault(target_name, []).append(row)

    target_reports: Dict[str, Any] = {}
    methodology: Dict[str, Any] = {
        "evaluation_protocol": "rolling_time_window_backtest",
        "bo3_dominated_baseline_definition": "best pooled experiment per target using weighting_regime=uniform",
        "match_format_assessment_definition": (
            "paired comparison of feature_profile=full versus feature_profile=no_match_format "
            "within the same target/model/hparam_set/weighting_regime"
        ),
    }

    for target_name in FORMAT_TRANSFER_TARGETS:
        target_rows = results_by_target.get(target_name) or []
        if not target_rows:
            continue
        champion_result = _best_result(target_rows)
        if champion_result is None:
            continue
        champion_loaded = _load_target_report(champion_result)
        champion_training_report = champion_loaded["training_report"]
        champion_target_node = champion_loaded["target"]

        baseline_result = _best_result(
            [row for row in target_rows if str(row.get("weighting_regime") or "uniform") == "uniform"]
        )
        baseline_target_node: Optional[Mapping[str, Any]] = None
        if baseline_result is not None:
            baseline_loaded = _load_target_report(baseline_result)
            baseline_target_node = baseline_loaded["target"]

        best_of_slices = _build_best_of_slice_assessments(
            target_name=target_name,
            champion_result=champion_result,
            champion_target_node=champion_target_node,
            champion_training_report=champion_training_report,
            baseline_result=baseline_result,
            baseline_target_node=baseline_target_node,
        )
        calibration_summary = {
            "champion_ece": _to_float(((champion_target_node.get("calibration") or {}).get("expected_calibration_error"))),
            "bo3_dominated_baseline_ece": _to_float(
                (((baseline_target_node or {}).get("calibration") or {}).get("expected_calibration_error"))
            ),
            "delta_vs_bo3_dominated_baseline": None,
        }
        if (
            calibration_summary["champion_ece"] is not None
            and calibration_summary["bo3_dominated_baseline_ece"] is not None
        ):
            calibration_summary["delta_vs_bo3_dominated_baseline"] = (
                float(calibration_summary["champion_ece"]) - float(calibration_summary["bo3_dominated_baseline_ece"])
            )

        match_format_effect = _summarize_match_format_effect(target_rows)
        candidate_map_slices = _build_candidate_map_slice_summary(champion_target_node)
        decision = _build_target_decision_summary(
            target_name=target_name,
            champion_result=champion_result,
            best_of_slices=best_of_slices,
            match_format_effect=match_format_effect,
            calibration_summary=calibration_summary,
        )

        evaluation_node = champion_training_report.get("evaluation") or {}
        if not isinstance(evaluation_node, Mapping):
            evaluation_node = {}
        methodology["evaluation_protocol"] = str(evaluation_node.get("protocol") or methodology["evaluation_protocol"])

        target_reports[target_name] = {
            "champion": _build_result_identity(champion_result),
            "bo3_dominated_baseline": None if baseline_result is None else _build_result_identity(baseline_result),
            "decision": decision,
            "best_of_slices": best_of_slices,
            "candidate_map_slices": candidate_map_slices,
            "calibration_summary": calibration_summary,
            "match_format_effect": match_format_effect,
            "evaluation_context": {
                "training_report_path": champion_loaded["training_report_path"],
                "rolling_backtest_fold_count": int(champion_target_node.get("rolling_backtest_fold_count") or 0),
                "rolling_backtest_windows": list(champion_target_node.get("rolling_backtest_windows") or []),
                "backtest_config": dict(evaluation_node.get("backtest_config") or {}),
                "best_model": champion_target_node.get("best_model"),
                "best_model_test_primary_metric": champion_target_node.get("best_model_test_primary_metric"),
            },
        }

    return {
        "generated_at_utc": matrix_report.get("generated_at_utc"),
        "run_id": matrix_report.get("run_id"),
        "config_snapshot": dict(matrix_report.get("config_snapshot") or {}),
        "source_experiment_matrix_summary": {
            "run_id": matrix_report.get("run_id"),
            "target_count": len(target_reports),
        },
        "methodology": methodology,
        "targets": target_reports,
    }


def render_format_transfer_decision_markdown(report: Mapping[str, Any]) -> str:
    lines: List[str] = []
    lines.append("# Format-Transfer Decision Report")
    lines.append("")
    lines.append("## Run Metadata")
    lines.append(f"- `run_id`: `{report.get('run_id')}`")
    lines.append(f"- `generated_at_utc`: `{report.get('generated_at_utc')}`")
    methodology = report.get("methodology") or {}
    lines.append(f"- `evaluation_protocol`: `{methodology.get('evaluation_protocol')}`")
    lines.append("")

    targets = report.get("targets") or {}
    if not isinstance(targets, Mapping):
        targets = {}
    for target_name, node in targets.items():
        if not isinstance(node, Mapping):
            continue
        decision = node.get("decision") or {}
        champion = node.get("champion") or {}
        baseline = node.get("bo3_dominated_baseline") or {}
        calibration = node.get("calibration_summary") or {}
        match_format = node.get("match_format_effect") or {}
        best_of = (node.get("best_of_slices") or {}).get("slices") or {}
        candidate_map_rows = (node.get("candidate_map_slices") or {}).get("slices") or []

        lines.append(f"## {target_name}")
        lines.append(f"- pooled viability: `{decision.get('status')}`")
        lines.append(f"- champion: `{champion.get('combo_id')}` ({champion.get('model')}, `{champion.get('feature_profile')}`, `{champion.get('weighting_regime')}`)")
        if baseline:
            lines.append(
                f"- BO3-dominated baseline: `{baseline.get('combo_id')}` ({baseline.get('model')}, `{baseline.get('feature_profile')}`, `{baseline.get('weighting_regime')}`)"
            )
        lines.append(f"- `match_format` effect: `{match_format.get('status')}`")
        lines.append(
            f"- calibration ECE delta vs baseline: `{calibration.get('delta_vs_bo3_dominated_baseline')}`"
        )
        lines.append("")
        lines.append("### Format Slices")
        lines.append("| Format | Status vs baseline | Confidence | Champion row_count | Champion binary_logloss | Baseline binary_logloss |")
        lines.append("| --- | --- | --- | ---: | ---: | ---: |")
        for format_name in FORMAT_TRANSFER_REQUIRED_SLICES.get(str(target_name), tuple()):
            slice_node = best_of.get(format_name) or {}
            champion_node = slice_node.get("champion") or {}
            baseline_node = slice_node.get("bo3_dominated_baseline") or {}
            lines.append(
                "| {format_name} | {status} | {confidence} | {row_count} | {champion_metric} | {baseline_metric} |".format(
                    format_name=format_name,
                    status=slice_node.get("status", "unknown"),
                    confidence=slice_node.get("confidence", "unknown"),
                    row_count=champion_node.get("row_count", "n/a"),
                    champion_metric=champion_node.get("metric_value", "n/a"),
                    baseline_metric=baseline_node.get("metric_value", "n/a"),
                )
            )
        lines.append("")
        lines.append("### Candidate Map Slices")
        lines.append("| Candidate Map | binary_logloss | row_count | confidence |")
        lines.append("| --- | ---: | ---: | --- |")
        low_conf_threshold = 0
        for slice_node in best_of.values():
            threshold = int((slice_node or {}).get("low_confidence_row_threshold") or 0)
            if threshold > low_conf_threshold:
                low_conf_threshold = threshold
        for item in candidate_map_rows:
            if not isinstance(item, Mapping):
                continue
            confidence = "low" if int(item.get("row_count") or 0) < low_conf_threshold else "high"
            lines.append(
                f"| {item.get('candidate_map')} | {item.get('binary_logloss')} | {item.get('row_count')} | {confidence} |"
            )
        lines.append("")

    return "\n".join(lines) + "\n"


def _looks_like_ephemeral_matrix_run(run_id: str) -> bool:
    normalized = str(run_id).strip().lower()
    if os.getenv("PYTEST_CURRENT_TEST"):
        return True
    return any(marker in normalized for marker in ("smoke", "pytest"))


def _resolve_format_transfer_report_path(
    *,
    reports_cfg: Mapping[str, Any],
    config_key: str,
    default_path: Path,
    run_dir: Path,
    run_id_value: str,
) -> Path:
    configured_path = reports_cfg.get(config_key)
    if configured_path:
        return resolve_path(str(configured_path), anchor_dir=REPO_ROOT)
    if _looks_like_ephemeral_matrix_run(run_id_value):
        return run_dir / default_path.name
    return default_path
