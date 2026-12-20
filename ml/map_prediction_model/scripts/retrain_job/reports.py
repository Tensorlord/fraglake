"""Training-report merging (concern 3 of the retrain_job package split).

Pure code motion: ``merge_training_reports`` was moved verbatim from
``scripts/retrain_job.py``. It combines the per-target training reports
produced by one-target-per-run training plans (see ``plan.py``) into a
single merged report shape.
"""
from __future__ import annotations

import copy
from typing import Any, Dict, Mapping, Sequence

from .utils import _to_float


def merge_training_reports(report_entries: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    if not report_entries:
        raise ValueError("No training reports were provided for merge")
    if len(report_entries) == 1:
        return copy.deepcopy(dict(report_entries[0]["report"]))

    first_report = copy.deepcopy(dict(report_entries[0]["report"]))
    merged_targets: Dict[str, Any] = {}
    merged_registered_models: Dict[str, Any] = {}
    merged_data_quality_target_metrics: Dict[str, Any] = {}
    target_report_refs: Dict[str, Any] = {}
    run_ids_by_target: Dict[str, Any] = {}
    total_row_count = 0

    for entry in report_entries:
        report_path = str(entry["path"])
        report = entry["report"]
        if not isinstance(report, Mapping):
            raise ValueError(f"Training report is not a mapping/object: {report_path}")
        total_row_count += int(_to_float(report.get("total_row_count")) or 0)
        report_mlflow = report.get("mlflow") or {}
        if not isinstance(report_mlflow, Mapping):
            report_mlflow = {}
        report_repro = report.get("reproducibility") or {}
        if not isinstance(report_repro, Mapping):
            report_repro = {}
        report_targets = report.get("targets") or {}
        if not isinstance(report_targets, Mapping):
            report_targets = {}
        for target_name, target_node in report_targets.items():
            target_key = str(target_name)
            copied_target = copy.deepcopy(dict(target_node or {}))
            copied_target["training_report_path"] = report_path
            merged_targets[target_key] = copied_target
            target_report_refs[target_key] = {
                "path": report_path,
                "train_view": report.get("train_view"),
                "mlflow_run_id": report_mlflow.get("run_id"),
                "mlflow_run_name": report_mlflow.get("run_name"),
                "reproducibility": copy.deepcopy(dict(report_repro)),
            }
            run_ids_by_target[target_key] = report_mlflow.get("run_id")
        registered = report_mlflow.get("registered_models") or {}
        if isinstance(registered, Mapping):
            merged_registered_models.update(copy.deepcopy(dict(registered)))
        report_data_quality = report.get("data_quality") or {}
        if isinstance(report_data_quality, Mapping):
            report_target_metrics = report_data_quality.get("target_metrics") or {}
            if isinstance(report_target_metrics, Mapping):
                merged_data_quality_target_metrics.update(copy.deepcopy(dict(report_target_metrics)))

    first_report["train_view"] = "multiple_target_specific_views"
    first_report["total_row_count"] = total_row_count
    first_report["targets"] = merged_targets
    first_report["target_training_reports"] = target_report_refs

    mlflow_meta = copy.deepcopy(dict(first_report.get("mlflow") or {}))
    mlflow_meta["run_id"] = None
    mlflow_meta["run_name"] = None
    mlflow_meta["run_ids_by_target"] = run_ids_by_target
    mlflow_meta["registered_models"] = merged_registered_models
    first_report["mlflow"] = mlflow_meta

    data_quality = copy.deepcopy(dict(first_report.get("data_quality") or {}))
    if merged_data_quality_target_metrics:
        data_quality["target_metrics"] = merged_data_quality_target_metrics
        first_report["data_quality"] = data_quality

    repro = copy.deepcopy(dict(first_report.get("reproducibility") or {}))
    repro["training_data"] = {
        "train_view": "multiple_target_specific_views",
        "target_report_paths": {target: ref["path"] for target, ref in target_report_refs.items()},
    }
    repro["target_training_reports"] = target_report_refs
    repro["mlflow"] = copy.deepcopy(mlflow_meta)
    first_report["reproducibility"] = repro
    return first_report
