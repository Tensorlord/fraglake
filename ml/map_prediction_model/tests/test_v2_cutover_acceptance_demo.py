from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

import pytest


SCRIPT_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import run_v2_cutover_acceptance_demo as demo


# Registry versions of the last registered v2 release (release bundles of 2026-05-18, before
# a retraining replaced the committed bundles with unregistered no-go output): candidate, baseline.
LAST_REGISTERED_RELEASE_VERSIONS = {
    "team_pick_unordered_v2": ("4", "3"),
    "team_pick_ordered_v2": ("1", "1"),
    "leftover_v2": ("3", "2"),
}
REGISTERED_MODEL_NAMES = {
    "team_pick_unordered_v2": "cs_map_prediction_team_pick_unordered_v2",
    "team_pick_ordered_v2": "cs_map_prediction_team_pick_ordered_v2",
    "leftover_v2": "cs_map_prediction_leftover_v2",
}


def _model_ref(target: str, version: str) -> dict[str, Any]:
    name = REGISTERED_MODEL_NAMES[target]
    return {
        "target": target,
        "registered_model_name": name,
        "registered_model_version": version,
        "model_uri": f"models:/{name}/{version}",
    }


def _release_bundle(target: str) -> dict[str, Any]:
    """A passing release bundle for ``target`` with the last registered release's versions."""
    candidate_version, baseline_version = LAST_REGISTERED_RELEASE_VERSIONS[target]
    same_version = candidate_version == baseline_version
    return {
        "schema_version": "map_prediction.v2_release_bundle.v1",
        "report_type": "v2_release_bundle",
        "target": target,
        "candidate_model": _model_ref(target, candidate_version),
        "baseline_model": _model_ref(target, baseline_version),
        "promotion_summary": {
            "gate_decision": "go",
            "recommendation": "manual_promotion_review_required",
            "failed_reasons": [],
            "gate_status": {
                "data_quality": True,
                "rolling_backtest": True,
                "primary_metric": True,
                "calibration": True,
                "slice": True,
                "registry_reference": True,
            },
        },
        "promotion_handoff": {
            "status": "already_current_no_op" if same_version else "promotable_candidate",
            "action": "do_not_run_promote_v2_model" if same_version else "manual_promotion_review_required",
            "promote_command_allowed": not same_version,
            "candidate_matches_current": same_version,
            "candidate_model_version": candidate_version,
            "current_production_or_baseline_version": baseline_version,
        },
    }


def _write_release_bundles(root: Path, bundles: dict[str, dict[str, Any]]) -> Path:
    index = {
        "schema_version": "map_prediction.v2_release_bundle.v1",
        "report_type": "v2_release_bundle_index",
        "target_count": len(bundles),
        "targets": {target: {"report_bundle_json": f"{target}/report_bundle.json"} for target in bundles},
    }
    root.mkdir(parents=True, exist_ok=True)
    (root / "report_bundle_index.json").write_text(json.dumps(index), encoding="utf-8")
    for target, bundle in bundles.items():
        (root / target).mkdir()
        (root / target / "report_bundle.json").write_text(json.dumps(bundle), encoding="utf-8")
    return root


@pytest.fixture
def release_bundle_root(tmp_path: Path) -> Path:
    bundles = {target: _release_bundle(target) for target in demo.ACTIVE_V2_TARGETS}
    return _write_release_bundles(tmp_path / "v2_release_bundles", bundles)


def _release_bundle_check(results: list[demo.CheckResult]) -> demo.CheckResult:
    return next(result for result in results if result.name == "release_bundles_and_registry_refs")


def test_v2_cutover_acceptance_demo_passes(release_bundle_root: Path) -> None:
    results = demo.run_checks(release_bundle_root)

    assert all(result.status == "pass" for result in results)
    assert [result.name for result in results] == [
        "active_http_routes",
        "retired_http_routes",
        "retired_cli_contract",
        "desktop_smoke",
        "retraining_config",
        "release_bundles_and_registry_refs",
        "promotion_and_rollback_runbooks",
        "artifact_cleanup_policy",
    ]


def test_v2_cutover_acceptance_demo_documents_blocker_policy(release_bundle_root: Path) -> None:
    rendered = demo.render_markdown(demo.run_checks(release_bundle_root))

    assert "POST /predict/team-pick/unordered-v2" in rendered
    assert "model_family_retired" in rendered
    assert "promote_v2_model.py --dry-run rollback" in rendered
    assert "team_pick_unordered_v2: promotable candidate 4 over current/rollback 3" in rendered
    assert "team_pick_ordered_v2: already-current no-op handoff" in rendered
    assert "do not call promote_v2_model.py promote with identical versions" in rendered
    assert "leftover_v2: promotable candidate 3 over current/rollback 2" in rendered
    assert "No blockers were found by this static and in-process checklist" in rendered


def test_ordered_v2_same_version_bundle_requires_noop_handoff() -> None:
    bundle = _release_bundle("team_pick_ordered_v2")

    assert bundle["candidate_model"]["registered_model_version"] == bundle["baseline_model"]["registered_model_version"]
    evidence = demo._release_bundle_promotion_evidence("team_pick_ordered_v2", bundle)

    assert "already-current no-op handoff" in evidence
    assert bundle["promotion_handoff"]["action"] == "do_not_run_promote_v2_model"
    assert bundle["promotion_handoff"]["promote_command_allowed"] is False


def _no_go(bundle: dict[str, Any]) -> None:
    bundle["promotion_summary"]["gate_decision"] = "no_go"


def _failed_calibration_gate(bundle: dict[str, Any]) -> None:
    bundle["promotion_summary"]["gate_status"]["calibration"] = False


def _unregistered_candidate(bundle: dict[str, Any]) -> None:
    bundle["candidate_model"]["registered_model_name"] = None


def _same_version_promotable_handoff(bundle: dict[str, Any]) -> None:
    bundle["promotion_handoff"]["status"] = "promotable_candidate"


@pytest.mark.parametrize(
    ("target", "break_bundle"),
    [
        ("leftover_v2", _no_go),
        ("team_pick_unordered_v2", _failed_calibration_gate),
        ("leftover_v2", _unregistered_candidate),
        ("team_pick_ordered_v2", _same_version_promotable_handoff),
    ],
)
def test_release_bundle_check_blocks_unreleasable_bundle(tmp_path: Path, target: str, break_bundle) -> None:
    bundles = {name: _release_bundle(name) for name in demo.ACTIVE_V2_TARGETS}
    break_bundle(bundles[target])
    root = _write_release_bundles(tmp_path / "v2_release_bundles", bundles)

    results = demo.run_checks(root)

    check = _release_bundle_check(results)
    assert check.status == "fail"
    assert check.blockers
    assert "Result: fail." in demo.render_markdown(results)


def test_release_bundle_check_requires_every_active_target_in_index(tmp_path: Path) -> None:
    bundles = {name: _release_bundle(name) for name in demo.ACTIVE_V2_TARGETS if name != "leftover_v2"}
    root = _write_release_bundles(tmp_path / "v2_release_bundles", bundles)

    assert _release_bundle_check(demo.run_checks(root)).status == "fail"
