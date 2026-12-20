"""Release-bundle writing (concern 6 of the retrain_job package split).

Pure code motion: every function here was moved verbatim from
``scripts/retrain_job.py``. This assembles + validates + writes the v2
release-decision bundle (report_bundle.json / model_card.md / backtest /
calibration / slice / promotion_comparison files per target, plus the
index) from a ``build_comparison_report`` output (see ``gates.py``).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Mapping, Optional

from .constants import (
    PROJECT_DIR,
    RELEASE_GATE_V2_TARGETS,
    V2_RELEASE_BUNDLE_REQUIRED_KEYS,
    V2_RELEASE_BUNDLE_SCHEMA_VERSION,
)
from .gates import _target_gate_failure_reasons, _target_payload
from .model_card import render_v2_target_model_card
from .utils import _parse_bool, _write_json


def _model_reference_from_registry(reference: Mapping[str, Any], *, source: str) -> Dict[str, Any]:
    return {
        "source": source,
        "status": reference.get("status"),
        "target": reference.get("target"),
        "registered_model_name": reference.get("registered_model_name"),
        "registered_model_version": reference.get("registered_model_version"),
        "model_uri": reference.get("model_uri"),
        "run_id": reference.get("run_id"),
        "reason": reference.get("reason"),
        "missing_fields": reference.get("missing_fields") or [],
    }


def _build_v2_promotion_handoff(
    *,
    candidate_reference: Mapping[str, Any],
    baseline_reference: Mapping[str, Any],
    target_pass: bool,
    recommendation: str,
) -> Dict[str, Any]:
    candidate_version = candidate_reference.get("registered_model_version")
    baseline_version = baseline_reference.get("registered_model_version")
    candidate = str(candidate_version).strip() if candidate_version is not None else ""
    baseline = str(baseline_version).strip() if baseline_version is not None else ""
    candidate_matches_current = bool(candidate and baseline and candidate == baseline)

    if not target_pass:
        status = "not_promotable"
        action = "do_not_promote"
        promote_command_allowed = False
        reason = "release gates did not pass"
    elif candidate_matches_current:
        status = "already_current_no_op"
        action = "do_not_run_promote_v2_model"
        promote_command_allowed = False
        reason = "candidate registry version already matches the current production or rollback version"
    else:
        status = "promotable_candidate"
        action = recommendation
        promote_command_allowed = True
        reason = "candidate registry version differs from the current production or rollback version"

    return {
        "status": status,
        "action": action,
        "promote_command_allowed": promote_command_allowed,
        "candidate_matches_current": candidate_matches_current,
        "candidate_model_version": candidate_version,
        "current_production_or_baseline_version": baseline_version,
        "reason": reason,
    }


def build_v2_release_report_bundles(
    *,
    comparison_report: Mapping[str, Any],
    challenger_training_report: Mapping[str, Any],
    production_training_report: Optional[Mapping[str, Any]],
) -> Dict[str, Dict[str, Any]]:
    targets = comparison_report.get("targets") or {}
    if not isinstance(targets, Mapping):
        return {}

    bundles: Dict[str, Dict[str, Any]] = {}
    for target in RELEASE_GATE_V2_TARGETS:
        target_eval = targets.get(target)
        if not isinstance(target_eval, Mapping):
            continue
        challenger_target = _target_payload(challenger_training_report, target)
        production_target = _target_payload(production_training_report, target)
        model_versions = target_eval.get("model_versions") or {}
        candidate_reference = model_versions.get("candidate") or target_eval.get("registry_reference") or {}
        baseline_reference = model_versions.get("baseline") or {}
        if not isinstance(candidate_reference, Mapping):
            candidate_reference = {}
        if not isinstance(baseline_reference, Mapping):
            baseline_reference = {}
        data_quality_report = target_eval.get("data_quality") or {}
        data_quality_checks = data_quality_report.get("checks") if isinstance(data_quality_report, Mapping) else {}
        if not isinstance(data_quality_checks, Mapping):
            data_quality_checks = {}
        delayed_label_status = data_quality_checks.get("delayed_labels") or {}

        failed_reasons = _target_gate_failure_reasons(target_eval)
        target_pass = bool(target_eval.get("all_gates_pass"))
        recommendation = (
            "manual_promotion_review_required"
            if target_pass and not _parse_bool((comparison_report.get("promotion_recommendation") or {}).get("auto_promotion_allowed"))
            else "promote_automatically"
            if target_pass
            else "do_not_promote"
        )
        promotion_handoff = _build_v2_promotion_handoff(
            candidate_reference=candidate_reference,
            baseline_reference=baseline_reference,
            target_pass=target_pass,
            recommendation=recommendation,
        )

        bundle = {
            "schema_version": V2_RELEASE_BUNDLE_SCHEMA_VERSION,
            "report_type": "v2_release_decision_bundle",
            "target": target,
            "generated_at_utc": comparison_report.get("generated_at_utc"),
            "run_id": comparison_report.get("run_id"),
            "candidate_model": _model_reference_from_registry(candidate_reference, source="challenger_training_report"),
            "baseline_model": _model_reference_from_registry(
                baseline_reference,
                source="production_or_baseline_training_report",
            ),
            "promotion_summary": {
                "candidate_registered_model_name": (candidate_reference or {}).get("registered_model_name"),
                "candidate_registered_model_version": (candidate_reference or {}).get("registered_model_version"),
                "candidate_model_uri": (candidate_reference or {}).get("model_uri"),
                "candidate_run_id": (candidate_reference or {}).get("run_id"),
                "gate_decision": "go" if target_pass else "no_go",
                "recommendation": recommendation,
                "failed_reasons": failed_reasons,
                "delayed_label_status": dict(delayed_label_status) if isinstance(delayed_label_status, Mapping) else {},
                "gate_status": {
                    "data_quality": bool(data_quality_report.get("pass")) if isinstance(data_quality_report, Mapping) else False,
                    "delayed_labels": bool(
                        (delayed_label_status or {}).get("pass")
                    ) if isinstance(delayed_label_status, Mapping) else False,
                    "rolling_backtest": bool((target_eval.get("rolling_backtest") or {}).get("pass")),
                    "primary_metric": bool((target_eval.get("primary_metric") or {}).get("pass")),
                    "calibration": bool((target_eval.get("calibration") or {}).get("pass")),
                    "slice": bool((target_eval.get("slice_guardrail") or {}).get("pass")),
                    "slices": bool((target_eval.get("slice_guardrail") or {}).get("pass")),
                    "registry_reference": (target_eval.get("registry_reference") or {}).get("status") == "pass",
                },
            },
            "promotion_handoff": promotion_handoff,
            "backtest_report": {
                "target_spec": challenger_target.get("target_spec") or {},
                "best_model": challenger_target.get("best_model"),
                "primary_metric": target_eval.get("primary_metric") or {},
                "rolling_backtest": target_eval.get("rolling_backtest") or {},
                "rolling_backtest_fold_count": challenger_target.get("rolling_backtest_fold_count"),
                "rolling_backtest_windows": challenger_target.get("rolling_backtest_windows") or [],
                "baseline_backtests": challenger_target.get("baseline_backtests") or {},
                "baseline_comparison": challenger_target.get("baseline_comparison") or {},
                "baseline_comparisons": challenger_target.get("baseline_comparisons") or {},
                "temporal_stability": challenger_target.get("temporal_stability") or {},
            },
            "calibration_report": {
                "gate": target_eval.get("calibration") or {},
                "expected_calibration_error": target_eval.get("calibration_ece") or {},
                "max_calibration_error": target_eval.get("calibration_max_error") or {},
                "candidate": challenger_target.get("calibration") or {},
                "baseline": production_target.get("calibration") or {},
            },
            "slice_report": {
                "gate": target_eval.get("slice_guardrail") or {},
                "candidate": challenger_target.get("slice_metrics") or {},
                "baseline": production_target.get("slice_metrics") or {},
            },
            "promotion_comparison": {
                "candidate_model_version": (candidate_reference or {}).get("registered_model_version"),
                "current_production_or_baseline_version": (baseline_reference or {}).get("registered_model_version"),
                "candidate": _model_reference_from_registry(candidate_reference, source="challenger_training_report"),
                "production_or_baseline": _model_reference_from_registry(
                    baseline_reference,
                    source="production_or_baseline_training_report",
                ),
                "target_gate_evaluation": dict(target_eval),
                "promotion_handoff": dict(promotion_handoff),
            },
            "data_quality_report": data_quality_report,
        }
        validate_v2_release_bundle_schema(bundle)
        bundles[target] = bundle

    return bundles


def validate_v2_release_bundle_schema(bundle: Mapping[str, Any]) -> None:
    missing = [key for key in V2_RELEASE_BUNDLE_REQUIRED_KEYS if key not in bundle]
    if missing:
        raise ValueError(f"v2 release bundle missing required top-level keys: {missing}")
    if bundle.get("schema_version") != V2_RELEASE_BUNDLE_SCHEMA_VERSION:
        raise ValueError(
            "Unsupported v2 release bundle schema_version: "
            f"{bundle.get('schema_version')!r}"
        )
    target = str(bundle.get("target") or "")
    if target not in RELEASE_GATE_V2_TARGETS:
        raise ValueError(f"Unsupported v2 release bundle target: {target}")
    for section in (
        "candidate_model",
        "baseline_model",
        "promotion_summary",
        "promotion_handoff",
        "backtest_report",
        "calibration_report",
        "slice_report",
        "promotion_comparison",
    ):
        if not isinstance(bundle.get(section), Mapping):
            raise ValueError(f"v2 release bundle section must be an object: {section}")


def write_v2_release_report_bundles(
    *,
    bundle_dir: Path,
    bundles: Mapping[str, Mapping[str, Any]],
) -> Dict[str, Any]:
    bundle_dir.mkdir(parents=True, exist_ok=True)
    targets: Dict[str, Any] = {}
    index_targets: Dict[str, Any] = {}
    for target, bundle in bundles.items():
        validate_v2_release_bundle_schema(bundle)
        target_dir = bundle_dir / str(target)
        target_dir.mkdir(parents=True, exist_ok=True)
        paths = {
            "report_bundle_json": target_dir / "report_bundle.json",
            "model_card_md": target_dir / "model_card.md",
            "backtest_report_json": target_dir / "backtest_report.json",
            "calibration_report_json": target_dir / "calibration_report.json",
            "slice_report_json": target_dir / "slice_report.json",
            "promotion_comparison_json": target_dir / "promotion_comparison.json",
        }
        _write_json(paths["report_bundle_json"], bundle)
        paths["model_card_md"].write_text(render_v2_target_model_card(bundle), encoding="utf-8")
        _write_json(paths["backtest_report_json"], bundle["backtest_report"])
        _write_json(paths["calibration_report_json"], bundle["calibration_report"])
        _write_json(paths["slice_report_json"], bundle["slice_report"])
        _write_json(paths["promotion_comparison_json"], bundle["promotion_comparison"])
        targets[str(target)] = {key: str(path.resolve()) for key, path in paths.items()}
        index_targets[str(target)] = {
            key: _portable_v2_release_bundle_path(path=path, bundle_dir=bundle_dir)
            for key, path in paths.items()
        }

    index = {
        "schema_version": V2_RELEASE_BUNDLE_SCHEMA_VERSION,
        "report_type": "v2_release_bundle_index",
        "target_count": len(index_targets),
        "targets": index_targets,
    }
    _write_json(bundle_dir / "report_bundle_index.json", index)
    return {"index_path": str((bundle_dir / "report_bundle_index.json").resolve()), "targets": targets}


def _portable_v2_release_bundle_path(*, path: Path, bundle_dir: Path) -> str:
    resolved_path = path.resolve()
    try:
        return resolved_path.relative_to(PROJECT_DIR.parent.resolve()).as_posix()
    except ValueError:
        return resolved_path.relative_to(bundle_dir.resolve()).as_posix()
