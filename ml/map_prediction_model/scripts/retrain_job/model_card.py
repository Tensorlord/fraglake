"""Model-card rendering (concern 5 of the retrain_job package split).

Pure code motion: ``render_model_card`` (the challenger-vs-production model
card) and ``render_v2_target_model_card`` (the per-target v2 release-bundle
model card) were moved verbatim from ``scripts/retrain_job.py``. Both are
pure string formatting over already-computed report dicts -- no dependency on
any other retrain_job module.
"""
from __future__ import annotations

import json
from typing import Any, List, Mapping


def render_model_card(
    *,
    comparison_report: Mapping[str, Any],
    challenger_training_report: Mapping[str, Any],
    run_command: List[str],
) -> str:
    challenger_node = comparison_report.get("challenger") or {}
    mlflow_meta = challenger_node.get("mlflow") or {}
    if not isinstance(mlflow_meta, Mapping):
        mlflow_meta = {}
    reproducibility = challenger_node.get("reproducibility") or {}
    if not isinstance(reproducibility, Mapping):
        reproducibility = {}
    training_data = reproducibility.get("training_data") or {}
    if not isinstance(training_data, Mapping):
        training_data = {}
    feature_schema = reproducibility.get("feature_schema") or {}
    if not isinstance(feature_schema, Mapping):
        feature_schema = {}
    package_versions = reproducibility.get("package_versions") or {}
    if not isinstance(package_versions, Mapping):
        package_versions = {}

    lines: List[str] = []
    lines.append("# Map Prediction Model Card")
    lines.append("")
    lines.append("## Run Metadata")
    lines.append(f"- `run_id`: `{comparison_report.get('run_id')}`")
    lines.append(f"- `generated_at_utc`: `{comparison_report.get('generated_at_utc')}`")
    lines.append(f"- `trained_at_utc`: `{challenger_training_report.get('trained_at_utc')}`")
    lines.append(f"- `config_snapshot_sha256`: `{(comparison_report.get('config_snapshot') or {}).get('sha256')}`")
    lines.append(f"- `config_snapshot_path`: `{(comparison_report.get('config_snapshot') or {}).get('path')}`")
    lines.append(f"- `train_command`: `{ ' '.join(run_command) }`")
    lines.append(f"- `mlflow_run_id`: `{mlflow_meta.get('run_id')}`")
    lines.append(f"- `mlflow_run_name`: `{mlflow_meta.get('run_name')}`")
    lines.append(f"- `mlflow_experiment_name`: `{mlflow_meta.get('experiment_name')}`")
    lines.append(f"- `mlflow_tracking_uri`: `{mlflow_meta.get('tracking_uri')}`")
    lines.append(f"- `mlflow_registry_uri`: `{mlflow_meta.get('registry_uri')}`")
    lines.append(f"- `training_window_start_utc`: `{training_data.get('window_start_utc')}`")
    lines.append(f"- `training_window_end_utc`: `{training_data.get('window_end_utc')}`")
    lines.append(f"- `feature_contract_hash`: `{feature_schema.get('feature_contract_hash')}`")
    lines.append(f"- `feature_profile_hash`: `{feature_schema.get('feature_profile_hash')}`")
    lines.append(f"- `package_versions`: `{json.dumps(dict(package_versions), sort_keys=True)}`")
    lines.append("")
    lines.append("## Data + Evaluation Context")
    lines.append(f"- `train_view`: `{challenger_training_report.get('train_view')}`")
    lines.append(f"- `total_row_count`: `{challenger_training_report.get('total_row_count')}`")
    lines.append(f"- `evaluation_protocol`: `{((challenger_training_report.get('evaluation') or {}).get('protocol'))}`")
    lines.append("")
    lines.append("## Challenger vs Production")
    lines.append("| Target | Primary Metric | Challenger | Production | Delta (challenger-production) | Primary Gate | Calibration Gate | Slice Gate |")
    lines.append("|---|---|---:|---:|---:|---|---|---|")

    targets = comparison_report.get("targets") or {}
    for target in sorted(targets.keys()):
        node = targets[target] or {}
        primary = node.get("primary_metric") or {}
        calibration_gate = node.get("calibration") or {}
        slice_guardrail = node.get("slice_guardrail") or {}
        lines.append(
            "| {target} | {metric} | {challenger} | {production} | {delta} | {primary_gate} | {cal_gate} | {slice_gate} |".format(
                target=target,
                metric=node.get("metric_name") or "",
                challenger=primary.get("challenger"),
                production=primary.get("production"),
                delta=primary.get("absolute_delta"),
                primary_gate="pass" if primary.get("pass") else "fail",
                cal_gate="pass" if calibration_gate.get("pass") else "fail",
                slice_gate="pass" if slice_guardrail.get("pass") else "fail",
            )
        )

    recommendation = comparison_report.get("promotion_recommendation") or {}
    go_no_go = comparison_report.get("go_no_go_fields") or {}
    lines.append("")
    lines.append("## Promotion Recommendation")
    lines.append(f"- `gate_decision`: `{recommendation.get('gate_decision')}`")
    lines.append(f"- `action`: `{recommendation.get('action')}`")
    lines.append(f"- `auto_promotion_allowed`: `{recommendation.get('auto_promotion_allowed')}`")
    lines.append(f"- `production_baseline_available`: `{go_no_go.get('production_baseline_available')}`")
    lines.append(f"- `all_targets_data_quality_pass`: `{go_no_go.get('all_targets_data_quality_pass')}`")
    lines.append(f"- `all_targets_rolling_backtest_pass`: `{go_no_go.get('all_targets_rolling_backtest_pass')}`")
    lines.append(f"- `all_targets_primary_metric_pass`: `{go_no_go.get('all_targets_primary_metric_pass')}`")
    lines.append(f"- `all_targets_calibration_pass`: `{go_no_go.get('all_targets_calibration_pass')}`")
    lines.append(f"- `all_targets_slice_guardrail_pass`: `{go_no_go.get('all_targets_slice_guardrail_pass')}`")
    lines.append("")
    lines.append("## Notes")
    lines.append("- This model card is generated automatically by `scripts/retrain_job.py`.")
    lines.append("- Promotion remains gated by explicit go/no-go fields and registry workflow policy.")
    lines.append("")
    return "\n".join(lines)


def render_v2_target_model_card(bundle: Mapping[str, Any]) -> str:
    promotion = bundle.get("promotion_summary") or {}
    handoff = bundle.get("promotion_handoff") or {}
    candidate = bundle.get("candidate_model") or {}
    baseline = bundle.get("baseline_model") or {}
    backtest = bundle.get("backtest_report") or {}
    calibration = bundle.get("calibration_report") or {}
    slices = bundle.get("slice_report") or {}
    gate_status = promotion.get("gate_status") or {}

    lines = [
        f"# Map Prediction v2 Model Card: {bundle.get('target')}",
        "",
        "## Release Decision",
        f"- `schema_version`: `{bundle.get('schema_version')}`",
        f"- `run_id`: `{bundle.get('run_id')}`",
        f"- `generated_at_utc`: `{bundle.get('generated_at_utc')}`",
        f"- `gate_decision`: `{promotion.get('gate_decision')}`",
        f"- `recommendation`: `{promotion.get('recommendation')}`",
        f"- `failed_reasons`: `{json.dumps(promotion.get('failed_reasons') or [], sort_keys=True)}`",
        f"- `delayed_label_status`: `{json.dumps(promotion.get('delayed_label_status') or {}, sort_keys=True)}`",
        "",
        "## Model Versions",
        f"- `candidate_model_name`: `{candidate.get('registered_model_name')}`",
        f"- `candidate_model_version`: `{candidate.get('registered_model_version')}`",
        f"- `candidate_model_uri`: `{candidate.get('model_uri')}`",
        f"- `current_production_or_baseline_model_name`: `{baseline.get('registered_model_name')}`",
        f"- `current_production_or_baseline_version`: `{baseline.get('registered_model_version')}`",
        f"- `current_production_or_baseline_uri`: `{baseline.get('model_uri')}`",
        "",
        "## Promotion Handoff",
        f"- `status`: `{handoff.get('status')}`",
        f"- `action`: `{handoff.get('action')}`",
        f"- `promote_command_allowed`: `{handoff.get('promote_command_allowed')}`",
        f"- `candidate_matches_current`: `{handoff.get('candidate_matches_current')}`",
        f"- `reason`: `{handoff.get('reason')}`",
        "",
        "## Gate Summary",
        f"- `data_quality`: `{gate_status.get('data_quality')}`",
        f"- `delayed_labels`: `{gate_status.get('delayed_labels')}`",
        f"- `rolling_backtest`: `{gate_status.get('rolling_backtest')}`",
        f"- `primary_metric`: `{gate_status.get('primary_metric')}`",
        f"- `calibration`: `{gate_status.get('calibration')}`",
        f"- `slices`: `{gate_status.get('slices')}`",
        f"- `registry_reference`: `{gate_status.get('registry_reference')}`",
        "",
        "## Backtest",
        f"- `best_model`: `{backtest.get('best_model')}`",
        f"- `rolling_backtest_fold_count`: `{backtest.get('rolling_backtest_fold_count')}`",
        f"- `primary_metric`: `{json.dumps(backtest.get('primary_metric') or {}, sort_keys=True)}`",
        "",
        "## Calibration",
        f"- `gate`: `{json.dumps(calibration.get('gate') or {}, sort_keys=True)}`",
        f"- `expected_calibration_error`: `{json.dumps(calibration.get('expected_calibration_error') or {}, sort_keys=True)}`",
        f"- `max_calibration_error`: `{json.dumps(calibration.get('max_calibration_error') or {}, sort_keys=True)}`",
        "",
        "## Slice Guardrails",
        f"- `gate`: `{json.dumps(slices.get('gate') or {}, sort_keys=True)}`",
        "",
        "## Notes",
        "- Legacy occurrence, decider, and ordered_matrix models are historical context only for this v2 release decision.",
        "- Promotion remains manual unless registry workflow policy explicitly allows automation.",
        "",
    ]
    return "\n".join(lines)
