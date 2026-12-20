# ruff: noqa: F401 -- this package entrypoint re-exports the split modules'
# symbols (see the docstring below); the imports are its public surface.
"""Map-prediction v2 retraining orchestrator (package entrypoint).

Pure code motion: this used to be the single-file
``scripts/retrain_job.py`` module (~3.2k lines, 6 concerns). It is now split
into a ``retrain_job/`` package -- see ``constants.py``, ``utils.py``,
``matrix.py``, ``plan.py``, ``reports.py``, ``gates.py``, ``model_card.py``,
and ``bundle.py`` for the extracted concerns. This ``__init__.py`` re-exports
every public (and monkeypatch-pinned private) symbol so
``from ...scripts.retrain_job import X`` and
``monkeypatch.setattr(retrain_job, "X", ...)`` keep working unchanged, and it
retains the CLI/orchestration glue (``parse_args``, ``execute_training_command``,
``run_experiment_matrix_job``, ``run_retraining_job``, ``main``) so that
unqualified references to monkeypatch-pinned names (``load_retraining_config``,
``execute_training_command``) inside those functions resolve through this
module's own namespace at call time -- required for
``monkeypatch.setattr(rj, "execute_training_command", fake)`` (see
``tests/test_retrain_job.py``) to actually take effect.

NOTE: ``SCRIPT_DIR`` must still resolve to the ``scripts/`` directory. Since
this file now lives one level deeper (``scripts/retrain_job/__init__.py``
instead of ``scripts/retrain_job.py``), that computation moved to
``constants.py`` with one extra ``.parent`` -- see that module.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

LOGGER = logging.getLogger(__name__)

from .constants import (
    ACTIVE_RETRAINING_TARGETS,
    ALL_V2_TARGET_SELECTOR,
    DEFAULT_COMPARISON_PATH,
    DEFAULT_CONFIG_PATH,
    DEFAULT_EXPERIMENT_MATRIX_MAX_COMBINATIONS,
    DEFAULT_EXPERIMENT_MATRIX_REPORT_PATH,
    DEFAULT_FORMAT_TRANSFER_DECISION_MARKDOWN_PATH,
    DEFAULT_FORMAT_TRANSFER_DECISION_REPORT_PATH,
    DEFAULT_MODEL_CARD_PATH,
    DEFAULT_PRODUCTION_REPORT_PATH,
    DEFAULT_RUN_HISTORY_DIR,
    DEFAULT_TARGETS,
    DEFAULT_V2_DATA_QUALITY_GATE_CONFIG,
    DEFAULT_V2_RELEASE_BUNDLE_DIR,
    FORMAT_TRANSFER_REQUIRED_SLICES,
    FORMAT_TRANSFER_TARGETS,
    PROJECT_DIR,
    RELEASE_GATE_V2_TARGETS,
    REPO_ROOT,
    RETIRED_RETRAINING_TARGETS,
    RETRAINING_TRIGGER_REASONS,
    SCRIPT_DIR,
    V2_RELEASE_BUNDLE_REQUIRED_KEYS,
    V2_RELEASE_BUNDLE_SCHEMA_VERSION,
)
from .utils import (
    _as_mapping,
    _canonical_json,
    _dedupe_preserve_order,
    _load_json,
    _merge_env_json_object,
    _parse_bool,
    _slugify_identifier,
    _split_cli_tokens,
    _to_float,
    _utc_iso,
    _utc_now,
    _write_json,
    resolve_path,
)
from .reports import merge_training_reports
from .model_card import render_model_card, render_v2_target_model_card
from .gates import (
    GateResult,
    _build_target_gate_evaluation,
    _check_minimum_count,
    _data_quality_gate_config,
    _extract_mlflow_metadata,
    _extract_reproducibility_metadata,
    _extract_target_registry_reference,
    _profile_status_failure,
    _slice_regressions,
    _target_data_quality_profile,
    _target_gate_failure_reasons,
    _target_gate_section,
    _target_payload,
    _target_primary_metric,
    _target_rolling_backtest_gate,
    _threshold_check,
    build_comparison_report,
)
from .bundle import (
    _build_v2_promotion_handoff,
    _model_reference_from_registry,
    _portable_v2_release_bundle_path,
    build_v2_release_report_bundles,
    validate_v2_release_bundle_schema,
    write_v2_release_report_bundles,
)
from .matrix import (
    _best_result,
    _build_best_of_slice_assessments,
    _build_candidate_map_slice_summary,
    _build_result_identity,
    _build_target_decision_summary,
    _classify_metric_delta,
    _load_target_report,
    _looks_like_ephemeral_matrix_run,
    _metric_lower_is_better,
    _parse_model_hyperparameters_json,
    _resolve_format_transfer_report_path,
    _resolve_low_confidence_threshold,
    _slice_metric_value,
    _sorted_metric_rows,
    _summarize_match_format_effect,
    build_experiment_matrix_report,
    build_experiment_run_tags,
    build_format_transfer_decision_report,
    materialize_experiment_matrix,
    render_format_transfer_decision_markdown,
    summarize_experiment_run,
)
from .plan import (
    _is_experiment_matrix_enabled,
    _load_yaml_or_json,
    _normalize_optional_text,
    _targets_from_run_specs,
    _validate_no_retired_retraining_targets,
    _validate_optional_utc_timestamp,
    _value_to_cli_args,
    apply_retraining_operation_metadata,
    apply_retraining_target_filter,
    build_retraining_operation_metadata,
    build_training_command,
    build_training_command_plan,
    config_snapshot_hash,
    load_retraining_config,
    materialize_training_run_specs,
    validate_active_retraining_config,
    write_config_snapshot,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run scheduled retraining with pinned config snapshot and emit "
            "model card + challenger-vs-production report."
        )
    )
    parser.add_argument(
        "--config",
        default=str(DEFAULT_CONFIG_PATH),
        help=f"Path to retraining config YAML/JSON (default: {DEFAULT_CONFIG_PATH})",
    )
    parser.add_argument("--run-id", default=None, help="Optional run id override (default: UTC timestamp).")
    parser.add_argument(
        "--skip-training",
        action="store_true",
        help="Skip train_map1_model execution and only regenerate comparison/model-card from existing artifacts.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Materialize the retraining command plan and config snapshot without executing training.",
    )
    parser.add_argument(
        "--target",
        choices=(ALL_V2_TARGET_SELECTOR, *ACTIVE_RETRAINING_TARGETS),
        default=ALL_V2_TARGET_SELECTOR,
        help="V2 target selector for manual operations; use all_v2 for the scheduled/default target set.",
    )
    parser.add_argument(
        "--trigger-reason",
        choices=RETRAINING_TRIGGER_REASONS,
        default="scheduled",
        help="Operational reason for the retraining run, recorded in the config snapshot and MLflow tags.",
    )
    parser.add_argument(
        "--backfill-window-start-utc",
        default=None,
        help="Optional UTC ISO-8601 start for a manual backfill window, recorded as run metadata.",
    )
    parser.add_argument(
        "--backfill-window-end-utc",
        default=None,
        help="Optional UTC ISO-8601 end for a manual backfill window, recorded as run metadata.",
    )
    parser.add_argument(
        "--map-pool-change-id",
        default=None,
        help="Optional map-pool change reference for manual map-pool-change retraining.",
    )
    parser.add_argument(
        "--incident-id",
        default=None,
        help="Optional incident identifier for incident-driven retraining.",
    )
    parser.add_argument(
        "--operator-note",
        default=None,
        help="Optional short operator note recorded with the retraining run metadata.",
    )
    return parser.parse_args()


def execute_training_command(*, command: List[str], env: Mapping[str, str], cwd: Path) -> subprocess.CompletedProcess[str]:
    LOGGER.info("Executing training command: %s (cwd=%s)", command, cwd)
    try:
        completed = subprocess.run(
            command,
            cwd=str(cwd),
            env=dict(env),
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=True,
            check=True,
        )
    except subprocess.CalledProcessError:
        LOGGER.exception("Training command failed: %s", command)
        raise
    LOGGER.info("Training command completed successfully: %s", command)
    return completed


def run_experiment_matrix_job(
    *,
    cfg: Mapping[str, Any],
    run_id_value: str,
    generated_at_utc: str,
    run_dir: Path,
    config_snapshot: Mapping[str, str],
    skip_training: bool,
) -> Dict[str, str]:
    training_cfg = cfg.get("training") or {}
    if not isinstance(training_cfg, Mapping):
        raise ValueError("training must be a mapping/object")
    training_args = training_cfg.get("args") or {}
    if not isinstance(training_args, Mapping):
        raise ValueError("training.args must be a mapping/object")

    matrix_definition = materialize_experiment_matrix(config=cfg, training_args=training_args)
    if matrix_definition is None:
        raise ValueError("experiment_matrix is not enabled")
    LOGGER.info(
        "Starting experiment matrix job run_id=%s with %d combination(s)",
        run_id_value,
        len(matrix_definition["combinations"]),
    )

    training_env = training_cfg.get("env") or {}
    if not isinstance(training_env, Mapping):
        raise ValueError("training.env must be a mapping/object")

    base_training_args = dict(training_args)
    base_training_env = {str(k): str(v) for k, v in training_env.items() if v is not None}
    base_env = dict(os.environ)
    base_env.update(base_training_env)

    results: List[Dict[str, Any]] = []
    matrix_runs_dir = run_dir / "matrix_runs"
    matrix_runs_dir.mkdir(parents=True, exist_ok=True)

    for index, combo in enumerate(matrix_definition["combinations"], start=1):
        LOGGER.info(
            "Running experiment matrix combo %d/%d: combo_id=%s target=%s model=%s",
            index,
            len(matrix_definition["combinations"]),
            combo.get("combo_id"),
            combo.get("target"),
            combo.get("model"),
        )
        combo_dir = matrix_runs_dir / f"{index:03d}_{combo['combo_id']}"
        combo_dir.mkdir(parents=True, exist_ok=True)
        artifacts_dir = combo_dir / "training_artifacts"
        reports_dir = combo_dir / "training_reports"
        artifacts_dir.mkdir(parents=True, exist_ok=True)
        reports_dir.mkdir(parents=True, exist_ok=True)

        combo_args = dict(base_training_args)
        combo_args["targets"] = combo["target"]
        combo_args["models"] = combo["model"]
        profile_args = combo.get("feature_profile_args") or {}
        if profile_args.get("feature_profile") is not None:
            combo_args["feature_profile"] = profile_args.get("feature_profile")
        else:
            combo_args.pop("feature_profile", None)
        include_features = list(profile_args.get("include_features") or [])
        exclude_features = list(profile_args.get("exclude_features") or [])
        combo_args["include_features"] = include_features
        combo_args["exclude_features"] = exclude_features
        combo_args["sample_weighting_regime"] = combo.get("weighting_regime") or combo_args.get("sample_weighting_regime")
        combo_args["model_hyperparams_json"] = {str(combo["model"]): dict(combo.get("hparams") or {})}

        combo_training_cfg = {
            "args": combo_args,
            "env": dict(base_training_env),
        }
        command = build_training_command(
            training_config=combo_training_cfg,
            output_dir=artifacts_dir,
            reports_dir=reports_dir,
        )

        env = dict(base_env)
        env["MAP_MODEL_MLFLOW_RUN_TAGS_JSON"] = _merge_env_json_object(
            env,
            "MAP_MODEL_MLFLOW_RUN_TAGS_JSON",
            build_experiment_run_tags(
                run_id=run_id_value,
                combo_id=str(combo["combo_id"]),
                target=str(combo["target"]),
                model=str(combo["model"]),
                hparam_set=str(combo["hparam_set"]),
                hparams=combo.get("hparams") or {},
                feature_profile=str(combo["feature_profile"]),
                weighting_regime=str(combo.get("weighting_regime") or "uniform"),
            ),
        )

        stdout_path = combo_dir / "train_stdout.log"
        stderr_path = combo_dir / "train_stderr.log"
        if skip_training:
            stdout_path.write_text("Training skipped (--skip-training).\n", encoding="utf-8")
            stderr_path.write_text("", encoding="utf-8")
        else:
            try:
                completed = execute_training_command(command=command, env=env, cwd=REPO_ROOT)
            except subprocess.CalledProcessError as exc:
                LOGGER.error(
                    "Experiment matrix combo %d/%d training command failed with returncode=%s",
                    index,
                    len(matrix_definition["combinations"]),
                    exc.returncode,
                )
                stdout_path.write_text(exc.stdout or "", encoding="utf-8")
                stderr_path.write_text(exc.stderr or "", encoding="utf-8")
                raise
            stdout_path.write_text(completed.stdout, encoding="utf-8")
            stderr_path.write_text(completed.stderr, encoding="utf-8")

        training_report_path = artifacts_dir / "training_report.json"
        if not training_report_path.exists():
            raise FileNotFoundError(
                "Experiment matrix training report was not produced at expected path: "
                f"{training_report_path}. Verify train_map1_model execution."
            )
        training_report = _load_json(training_report_path)
        results.append(
            summarize_experiment_run(
                combo=combo,
                combo_run_dir=combo_dir,
                training_report=training_report,
                command=command,
            )
        )

    reports_cfg = cfg.get("reports") or {}
    matrix_report = build_experiment_matrix_report(
        generated_at_utc=generated_at_utc,
        run_id=run_id_value,
        config_snapshot=config_snapshot,
        matrix_definition=matrix_definition,
        results=results,
    )
    matrix_report_out_path = resolve_path(
        str(reports_cfg.get("experiment_matrix_summary_path", DEFAULT_EXPERIMENT_MATRIX_REPORT_PATH)),
        anchor_dir=REPO_ROOT,
    )
    _write_json(matrix_report_out_path, matrix_report)
    _write_json(run_dir / "experiment_matrix_summary.json", matrix_report)

    format_transfer_report = build_format_transfer_decision_report(matrix_report=matrix_report)
    decision_report_out_path = _resolve_format_transfer_report_path(
        reports_cfg=reports_cfg,
        config_key="format_transfer_decision_report_path",
        default_path=DEFAULT_FORMAT_TRANSFER_DECISION_REPORT_PATH,
        run_dir=run_dir,
        run_id_value=run_id_value,
    )
    decision_markdown_out_path = _resolve_format_transfer_report_path(
        reports_cfg=reports_cfg,
        config_key="format_transfer_decision_markdown_path",
        default_path=DEFAULT_FORMAT_TRANSFER_DECISION_MARKDOWN_PATH,
        run_dir=run_dir,
        run_id_value=run_id_value,
    )
    _write_json(decision_report_out_path, format_transfer_report)
    _write_json(run_dir / "format_transfer_decision_report.json", format_transfer_report)
    decision_markdown = render_format_transfer_decision_markdown(format_transfer_report)
    decision_markdown_out_path.parent.mkdir(parents=True, exist_ok=True)
    decision_markdown_out_path.write_text(decision_markdown, encoding="utf-8")
    (run_dir / "format_transfer_decision_report.md").write_text(decision_markdown, encoding="utf-8")

    LOGGER.info("Completed experiment matrix job run_id=%s", run_id_value)
    return {
        "run_id": run_id_value,
        "config_snapshot_path": config_snapshot["path"],
        "experiment_matrix_summary_path": str(matrix_report_out_path.resolve()),
        "format_transfer_decision_report_path": str(decision_report_out_path.resolve()),
        "format_transfer_decision_markdown_path": str(decision_markdown_out_path.resolve()),
        "run_directory": str(run_dir.resolve()),
    }


def run_retraining_job(
    *,
    config_path: str,
    run_id: Optional[str],
    skip_training: bool,
    dry_run: bool = False,
    target: str = ALL_V2_TARGET_SELECTOR,
    trigger_reason: str = "scheduled",
    backfill_window_start_utc: Optional[str] = None,
    backfill_window_end_utc: Optional[str] = None,
    map_pool_change_id: Optional[str] = None,
    incident_id: Optional[str] = None,
    operator_note: Optional[str] = None,
) -> Dict[str, str]:
    LOGGER.info(
        "Starting retraining job config_path=%s target=%s trigger_reason=%s dry_run=%s",
        config_path,
        target,
        trigger_reason,
        dry_run,
    )
    cfg = load_retraining_config(config_path)
    validate_active_retraining_config(cfg)
    operation_metadata = build_retraining_operation_metadata(
        target_selector=target,
        trigger_reason=trigger_reason,
        backfill_window_start_utc=backfill_window_start_utc,
        backfill_window_end_utc=backfill_window_end_utc,
        map_pool_change_id=map_pool_change_id,
        incident_id=incident_id,
        operator_note=operator_note,
    )
    cfg = apply_retraining_target_filter(cfg, target)
    cfg = apply_retraining_operation_metadata(cfg, operation_metadata)
    config_source = Path(config_path).resolve()
    anchor_dir = REPO_ROOT

    now = _utc_now()
    run_id_value = run_id or now.strftime("%Y%m%dT%H%M%SZ")
    generated_at_utc = _utc_iso(now)

    reports_cfg = cfg.get("reports") or {}
    run_history_dir = resolve_path(
        str(reports_cfg.get("run_history_dir", DEFAULT_RUN_HISTORY_DIR)),
        anchor_dir=anchor_dir,
    )
    run_dir = run_history_dir / run_id_value
    run_dir.mkdir(parents=True, exist_ok=True)

    config_snapshot = write_config_snapshot(
        run_dir=run_dir,
        config=cfg,
        config_source_path=config_source,
        generated_at_utc=generated_at_utc,
    )

    training_cfg = cfg.get("training") or {}
    training_plan = build_training_command_plan(training_config=training_cfg, run_dir=run_dir)
    training_plan_path = run_dir / "training_command_plan.json"
    _write_json(
        training_plan_path,
        {
            "generated_at_utc": generated_at_utc,
            "run_id": run_id_value,
            "config_snapshot": config_snapshot,
            "training_runs": training_plan,
        },
    )
    if dry_run:
        LOGGER.info("Retraining job run_id=%s completed as dry-run (no training executed).", run_id_value)
        return {
            "run_id": run_id_value,
            "config_snapshot_path": config_snapshot["path"],
            "training_command_plan_path": str(training_plan_path.resolve()),
            "run_directory": str(run_dir.resolve()),
        }

    if materialize_experiment_matrix(config=cfg, training_args=(cfg.get("training") or {}).get("args") or {}) is not None:
        return run_experiment_matrix_job(
            cfg=cfg,
            run_id_value=run_id_value,
            generated_at_utc=generated_at_utc,
            run_dir=run_dir,
            config_snapshot=config_snapshot,
            skip_training=skip_training,
        )

    env = dict(os.environ)
    report_entries: List[Dict[str, Any]] = []
    for plan_entry in training_plan:
        command = [str(part) for part in plan_entry["command"]]
        run_env = dict(env)
        run_env.update({str(k): str(v) for k, v in (plan_entry.get("env") or {}).items() if v is not None})
        stdout_path = Path(str(plan_entry["stdout_path"]))
        stderr_path = Path(str(plan_entry["stderr_path"]))
        stdout_path.parent.mkdir(parents=True, exist_ok=True)
        if skip_training:
            stdout_path.write_text("Training skipped (--skip-training).\n", encoding="utf-8")
            stderr_path.write_text("", encoding="utf-8")
        else:
            try:
                completed = execute_training_command(command=command, env=run_env, cwd=anchor_dir)
            except subprocess.CalledProcessError as exc:
                LOGGER.error(
                    "Retraining job run_id=%s training command failed with returncode=%s",
                    run_id_value,
                    exc.returncode,
                )
                stdout_path.write_text(exc.stdout or "", encoding="utf-8")
                stderr_path.write_text(exc.stderr or "", encoding="utf-8")
                raise
            stdout_path.write_text(completed.stdout or "", encoding="utf-8")
            stderr_path.write_text(completed.stderr or "", encoding="utf-8")

        training_report_path = Path(str(plan_entry["training_report_path"]))
        if not training_report_path.exists():
            raise FileNotFoundError(
                "Challenger training report was not produced at expected path: "
                f"{training_report_path}. Verify train_map1_model execution."
            )
        report_entries.append({"path": str(training_report_path.resolve()), "report": _load_json(training_report_path)})

    challenger_training_report = merge_training_reports(report_entries)
    challenger_report_path = run_dir / "training_report_merged.json"
    _write_json(challenger_report_path, challenger_training_report)

    baseline_cfg = cfg.get("baselines") or {}
    production_report_path = resolve_path(
        str(baseline_cfg.get("production_training_report_path", DEFAULT_PRODUCTION_REPORT_PATH)),
        anchor_dir=anchor_dir,
    )
    production_training_report: Optional[Dict[str, Any]] = None
    if production_report_path.exists():
        production_training_report = _load_json(production_report_path)

    comparison_report = build_comparison_report(
        generated_at_utc=generated_at_utc,
        run_id=run_id_value,
        config_snapshot=config_snapshot,
        scheduler=cfg.get("scheduler") or {},
        challenger_training_report=challenger_training_report,
        production_training_report=production_training_report,
        production_report_path=production_report_path,
        gates_config=cfg.get("promotion_gates") or {},
        promotion_policy=cfg.get("promotion_policy") or {},
    )

    comparison_out_path = resolve_path(
        str(reports_cfg.get("comparison_report_path", DEFAULT_COMPARISON_PATH)),
        anchor_dir=anchor_dir,
    )
    model_card_out_path = resolve_path(
        str(reports_cfg.get("model_card_path", DEFAULT_MODEL_CARD_PATH)),
        anchor_dir=anchor_dir,
    )

    _write_json(comparison_out_path, comparison_report)
    _write_json(run_dir / "challenger_vs_prod.json", comparison_report)

    model_card_text = render_model_card(
        comparison_report=comparison_report,
        challenger_training_report=challenger_training_report,
        run_command=(
            [str(part) for part in training_plan[0]["command"]]
            if len(training_plan) == 1
            else ["see", str(training_plan_path.resolve())]
        ),
    )
    model_card_out_path.parent.mkdir(parents=True, exist_ok=True)
    model_card_out_path.write_text(model_card_text, encoding="utf-8")
    (run_dir / "model_card.md").write_text(model_card_text, encoding="utf-8")

    v2_bundles = build_v2_release_report_bundles(
        comparison_report=comparison_report,
        challenger_training_report=challenger_training_report,
        production_training_report=production_training_report,
    )
    v2_bundle_dir = resolve_path(
        str(reports_cfg.get("v2_release_bundle_dir", DEFAULT_V2_RELEASE_BUNDLE_DIR)),
        anchor_dir=anchor_dir,
    )
    v2_bundle_paths = write_v2_release_report_bundles(bundle_dir=v2_bundle_dir, bundles=v2_bundles)
    run_v2_bundle_paths = write_v2_release_report_bundles(bundle_dir=run_dir / "v2_release_bundles", bundles=v2_bundles)

    LOGGER.info("Completed retraining job run_id=%s", run_id_value)
    return {
        "run_id": run_id_value,
        "config_snapshot_path": config_snapshot["path"],
        "comparison_report_path": str(comparison_out_path.resolve()),
        "model_card_path": str(model_card_out_path.resolve()),
        "v2_release_bundle_index_path": v2_bundle_paths["index_path"],
        "run_v2_release_bundle_index_path": run_v2_bundle_paths["index_path"],
        "run_directory": str(run_dir.resolve()),
        "challenger_training_report_path": str(challenger_report_path.resolve()),
        "training_command_plan_path": str(training_plan_path.resolve()),
    }


def main() -> None:
    args = parse_args()
    try:
        result = run_retraining_job(
            config_path=args.config,
            run_id=args.run_id,
            skip_training=bool(args.skip_training),
            dry_run=bool(args.dry_run),
            target=args.target,
            trigger_reason=args.trigger_reason,
            backfill_window_start_utc=args.backfill_window_start_utc,
            backfill_window_end_utc=args.backfill_window_end_utc,
            map_pool_change_id=args.map_pool_change_id,
            incident_id=args.incident_id,
            operator_note=args.operator_note,
        )
    except (ValueError, FileNotFoundError, subprocess.CalledProcessError) as exc:
        LOGGER.exception("Retraining job failed: %s", exc)
        print(
            json.dumps(
                {
                    "status": "error",
                    "error": {
                        "code": "retraining_failed",
                        "message": str(exc),
                    },
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        raise SystemExit(2) from exc

    print(
        json.dumps(
            {
                "status": "ok",
                "result": result,
            },
            indent=2,
        )
    )
