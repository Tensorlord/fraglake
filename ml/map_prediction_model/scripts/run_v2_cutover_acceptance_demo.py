#!/usr/bin/env python3
"""Executable v2-only cutover acceptance checklist."""

from __future__ import annotations

import argparse
from dataclasses import dataclass, asdict
from functools import partial
import json
from pathlib import Path
import sys
from typing import Any, Callable, Mapping


SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
DEFAULT_RELEASE_BUNDLE_ROOT = PROJECT_DIR / "reports" / "v2_release_bundles"
for path in (PROJECT_DIR, SCRIPT_DIR):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))


ACTIVE_V2_TARGETS = (
    "team_pick_unordered_v2",
    "team_pick_ordered_v2",
    "leftover_v2",
)
ACTIVE_V2_ROUTES = (
    "/predict/team-pick/unordered-v2",
    "/predict/team-pick/ordered-v2",
    "/predict/leftover-v2",
)
RETIRED_ROUTES = ("/predict", "/predict/ordered")
RETIRED_CLI_MODES = ("legacy", "ordered")
EXPECTED_REGISTERED_MODELS = {
    "team_pick_unordered_v2": "cs_map_prediction_team_pick_unordered_v2",
    "team_pick_ordered_v2": "cs_map_prediction_team_pick_ordered_v2",
    "leftover_v2": "cs_map_prediction_leftover_v2",
}


@dataclass(frozen=True)
class CheckResult:
    name: str
    status: str
    evidence: list[str]
    blockers: list[str]


def _pass(name: str, *evidence: str) -> CheckResult:
    return CheckResult(name=name, status="pass", evidence=list(evidence), blockers=[])


def _fail(name: str, exc: BaseException) -> CheckResult:
    return CheckResult(name=name, status="fail", evidence=[], blockers=[f"{type(exc).__name__}: {exc}"])


def _load_json(path: Path) -> dict[str, Any]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise AssertionError(f"Expected JSON object in {path}")
    return payload


def _model_version(model_ref: Mapping[str, Any]) -> str:
    return str(model_ref.get("registered_model_version") or "").strip()


def _release_bundle_promotion_evidence(target: str, bundle: Mapping[str, Any]) -> str:
    candidate_version = _model_version(bundle.get("candidate_model") or {})
    baseline_version = _model_version(bundle.get("baseline_model") or {})
    handoff = bundle.get("promotion_handoff") or {}
    if not isinstance(handoff, Mapping):
        raise AssertionError(f"{target} promotion_handoff must be an object")

    if candidate_version and baseline_version and candidate_version == baseline_version:
        assert handoff.get("status") == "already_current_no_op", (
            f"{target} same-version bundle must document an already-current/no-op handoff"
        )
        assert handoff.get("action") == "do_not_run_promote_v2_model", (
            f"{target} same-version bundle must not request promote_v2_model.py promote"
        )
        assert handoff.get("promote_command_allowed") is False, (
            f"{target} same-version bundle must forbid promote command execution"
        )
        assert handoff.get("candidate_matches_current") is True
        return (
            f"{target}: already-current no-op handoff for registry version {candidate_version}; "
            "do not call promote_v2_model.py promote with identical versions."
        )

    if handoff:
        assert handoff.get("status") == "promotable_candidate", f"{target} handoff status was {handoff.get('status')!r}"
        assert handoff.get("promote_command_allowed") is True, f"{target} handoff did not permit a distinct-version promote"
    return f"{target}: promotable candidate {candidate_version} over current/rollback {baseline_version}."


def _valid_request() -> dict[str, Any]:
    return {
        "match_datetime": "2026-03-01 18:00:00",
        "best_of": 3,
        "match_format": "Online",
        "team_x_hltv_id": 6665,
        "team_y_hltv_id": 4608,
    }


def _valid_ordered_request() -> dict[str, Any]:
    payload = _valid_request()
    payload["starting_team"] = "team_x"
    return payload


def check_active_http_routes() -> CheckResult:
    import service_app
    import v2_inference_client

    post_routes = {
        route.path
        for route in service_app.app.routes
        if "POST" in getattr(route, "methods", set()) and str(route.path).startswith("/predict")
    }
    retired_routes = set(RETIRED_ROUTES)
    active_routes = post_routes - retired_routes
    assert active_routes == set(ACTIVE_V2_ROUTES), f"active prediction routes were {sorted(active_routes)}"
    assert retired_routes.issubset(post_routes), f"missing retired compatibility routes: {sorted(retired_routes - post_routes)}"
    assert set(v2_inference_client.V2_TARGET_ROUTES.values()) == set(ACTIVE_V2_ROUTES)
    assert {target.value for target in v2_inference_client.V2InferenceTarget} == set(ACTIVE_V2_TARGETS)
    return _pass(
        "active_http_routes",
        "Active prediction routes: " + ", ".join(f"POST {route}" for route in ACTIVE_V2_ROUTES),
        "Retired compatibility stubs remain present but are excluded from the active route set.",
    )


def check_retired_http_routes() -> CheckResult:
    from fastapi.testclient import TestClient

    import predict_match_maps as pmm
    import service_app

    client = TestClient(service_app.app)
    probes = (
        ("/predict", _valid_request(), "legacy"),
        ("/predict/ordered", _valid_ordered_request(), pmm.ORDERED_TARGET),
    )
    for route, payload, retired_family in probes:
        response = client.post(route, json=payload)
        assert response.status_code == 410, f"{route} returned {response.status_code}"
        detail = response.json()["detail"]
        assert detail["code"] == pmm.RETIRED_MODEL_FAMILY_ERROR_CODE
        assert detail["retired_family"] == retired_family
        assert detail["replacement"]["http_routes"] == list(ACTIVE_V2_ROUTES)
        assert detail["replacement"]["cli_modes"] == list(ACTIVE_V2_TARGETS)
    return _pass(
        "retired_http_routes",
        "POST /predict and POST /predict/ordered return HTTP 410 with code model_family_retired.",
    )


def check_retired_cli_contract() -> CheckResult:
    import predict_match_maps as pmm

    for mode in RETIRED_CLI_MODES:
        try:
            pmm.ensure_inference_mode_not_retired(mode)
        except pmm.PredictionContractError as exc:
            assert exc.code == pmm.RETIRED_MODEL_FAMILY_ERROR_CODE
            assert exc.details["replacement"]["cli_modes"] == list(ACTIVE_V2_TARGETS)
            assert exc.details["replacement"]["http_routes"] == list(ACTIVE_V2_ROUTES)
        else:
            raise AssertionError(f"{mode} did not fail before artifact resolution")
    return _pass(
        "retired_cli_contract",
        "CLI legacy and ordered modes fail through the shared model_family_retired contract before artifact resolution.",
    )


def check_desktop_smoke() -> CheckResult:
    from desktop_app.presenter import AVAILABLE_MODES, DesktopFormInput, UserVisibleError, V2DesktopPresenter
    import v2_inference_client as client_mod

    assert AVAILABLE_MODES == ACTIVE_V2_TARGETS

    class FakeClient:
        def __init__(self, _config: client_mod.V2InferenceClientConfig) -> None:
            pass

        def predict(
            self,
            target: client_mod.V2InferenceTarget,
            request: client_mod.V2PredictionRequest,
            *,
            starting_team: str | None = None,
        ) -> client_mod.V2PredictionResponse:
            if target == client_mod.V2InferenceTarget.TEAM_PICK_ORDERED_V2:
                assert starting_team == "team_x"
            else:
                assert starting_team is None
            metadata = client_mod.ModelReferenceMetadata(
                target=target,
                model_source="mlflow_registry",
                registered_model_name=EXPECTED_REGISTERED_MODELS[target.value],
                resolved_version="demo",
                requested_alias="production",
                requested_version=None,
                current_stage="Production",
                model_uri=f"models:/{EXPECTED_REGISTERED_MODELS[target.value]}/demo",
                registry_stage="Production",
                prediction={"prediction_count": 1},
            )
            if target == client_mod.V2InferenceTarget.LEFTOVER_V2:
                predictions = [client_mod.LeftoverPrediction(candidate_map="Ancient", probability=0.61, rank=1)]
            else:
                predictions = [
                    client_mod.TeamPickPrediction(
                        team_role="team_x",
                        candidate_map="Ancient",
                        probability=0.61,
                        rank=1,
                    )
                ]
            return client_mod.V2PredictionResponse(
                target=target,
                request=request.to_payload(),
                metadata=metadata,
                predictions=predictions,
                invariants={"rank_tie_break": "candidate_map_ascending"},
            )

        def close(self) -> None:
            pass

    presenter = V2DesktopPresenter(client_factory=FakeClient)
    for mode in ACTIVE_V2_TARGETS:
        result = presenter.predict(
            DesktopFormInput(
                mode=mode,
                match_datetime="2026-03-01 18:00:00",
                best_of="3",
                match_format="Online",
                team_x_hltv_id="6665",
                team_y_hltv_id="4608",
                starting_team="team_x",
            )
        )
        assert not isinstance(result, UserVisibleError), result.formatted()
        assert result.mode == mode
        assert result.metadata.model_source == "mlflow_registry"
        assert result.rows[0].candidate_map == "Ancient"
    return _pass(
        "desktop_smoke",
        "Desktop presenter exposes exactly the three v2 modes and executes a sample prediction for each.",
    )


def check_retraining_config() -> CheckResult:
    import retrain_job

    config_path = PROJECT_DIR / "config" / "retraining.yaml"
    config = _load_json(config_path)
    retrain_job.validate_active_retraining_config(config)
    run_targets = [run["args"]["targets"] for run in config["training"]["runs"]]
    assert tuple(run_targets) == ACTIVE_V2_TARGETS
    assert tuple(config["promotion_gates"]["targets"]) == ACTIVE_V2_TARGETS
    assert config["promotion_policy"]["auto_promotion_allowed"] is False
    return _pass(
        "retraining_config",
        "Dry-run target plan validates as one run per active v2 target with manual promotion only.",
        "Command: python -m map_prediction_model.scripts.retrain_job --config map_prediction_model/config/retraining.yaml --dry-run",
    )


def check_release_bundles_and_registry_refs(release_bundle_root: Path) -> CheckResult:
    index = _load_json(release_bundle_root / "report_bundle_index.json")
    assert index["schema_version"] == "map_prediction.v2_release_bundle.v1"
    assert set(index["targets"]) == set(ACTIVE_V2_TARGETS), (
        f"release bundle index lists targets {sorted(index['targets'])}, expected {sorted(ACTIVE_V2_TARGETS)}"
    )

    promotion_evidence: list[str] = []
    for target in ACTIVE_V2_TARGETS:
        bundle = _load_json(release_bundle_root / target / "report_bundle.json")
        assert bundle["target"] == target
        summary = bundle["promotion_summary"]
        assert summary["gate_decision"] == "go", (
            f"{target} gate_decision is {summary['gate_decision']!r}; failed_reasons: {summary.get('failed_reasons')}"
        )
        assert summary["recommendation"] == "manual_promotion_review_required"
        assert summary["failed_reasons"] == []
        assert bundle["candidate_model"]["registered_model_name"] == EXPECTED_REGISTERED_MODELS[target], (
            f"{target} candidate is not a registered {EXPECTED_REGISTERED_MODELS[target]} version"
        )
        assert str(bundle["candidate_model"]["model_uri"]).startswith(f"models:/{EXPECTED_REGISTERED_MODELS[target]}/")
        assert bundle["baseline_model"]["registered_model_name"] == EXPECTED_REGISTERED_MODELS[target], (
            f"{target} baseline is not a registered {EXPECTED_REGISTERED_MODELS[target]} version"
        )
        for gate_name in ("data_quality", "rolling_backtest", "calibration", "registry_reference"):
            assert summary["gate_status"][gate_name] is True, f"{target} gate {gate_name} did not pass"
        promotion_evidence.append(_release_bundle_promotion_evidence(target, bundle))
    return _pass(
        "release_bundles_and_registry_refs",
        "All three v2 release bundles contain passing gates and MLflow models:/ registry references.",
        *promotion_evidence,
    )


def check_promotion_and_rollback_runbooks() -> CheckResult:
    import registry_loader

    assert tuple(registry_loader.V2_TARGETS) == ACTIVE_V2_TARGETS
    promotion_text = (PROJECT_DIR / "docs" / "registry_promotion_workflow.md").read_text(encoding="utf-8")
    rollback_text = (PROJECT_DIR / "docs" / "runbooks" / "rollback.md").read_text(encoding="utf-8")
    for target in ACTIVE_V2_TARGETS:
        assert target in promotion_text
        assert target in rollback_text
    for retired in ("occurrence", "decider", "ordered_matrix"):
        assert retired in promotion_text
    assert "not eligible for this v2 promotion path" in promotion_text
    promotion_lower = promotion_text.lower()
    assert "manual" in promotion_lower and "approv" in promotion_lower
    assert "promote_v2_model.py --dry-run rollback" in rollback_text
    return _pass(
        "promotion_and_rollback_runbooks",
        "Promotion and rollback workflows are v2-only, manual, and registry-version based.",
        "Rollback dry-run command: python map_prediction_model/scripts/promote_v2_model.py --dry-run rollback",
    )


def check_artifact_cleanup_policy() -> CheckResult:
    artifacts_dir = PROJECT_DIR / "artifacts"
    joblibs = sorted(path for path in artifacts_dir.rglob("*.joblib") if path.is_file())
    assert joblibs == [], f"committed/generated artifact path contains joblibs: {joblibs}"
    readme_text = (artifacts_dir / "README.md").read_text(encoding="utf-8")
    normalized_readme = " ".join(readme_text.lower().split())
    assert "generated" in readme_text.lower()
    assert "do not commit" in normalized_readme
    return _pass(
        "artifact_cleanup_policy",
        "map_prediction_model/artifacts contains no .joblib files and is documented as generated output only.",
    )


def _checks(release_bundle_root: Path) -> tuple[tuple[str, Callable[[], CheckResult]], ...]:
    return (
        ("active_http_routes", check_active_http_routes),
        ("retired_http_routes", check_retired_http_routes),
        ("retired_cli_contract", check_retired_cli_contract),
        ("desktop_smoke", check_desktop_smoke),
        ("retraining_config", check_retraining_config),
        (
            "release_bundles_and_registry_refs",
            partial(check_release_bundles_and_registry_refs, release_bundle_root),
        ),
        ("promotion_and_rollback_runbooks", check_promotion_and_rollback_runbooks),
        ("artifact_cleanup_policy", check_artifact_cleanup_policy),
    )


def run_checks(release_bundle_root: Path = DEFAULT_RELEASE_BUNDLE_ROOT) -> list[CheckResult]:
    """Run the checklist; release bundles are read from ``release_bundle_root``."""
    results: list[CheckResult] = []
    for name, check in _checks(release_bundle_root):
        try:
            results.append(check())
        except Exception as exc:
            results.append(_fail(name, exc))
    return results


def render_markdown(results: list[CheckResult]) -> str:
    lines = ["# V2 Cutover Acceptance Demo", ""]
    for result in results:
        mark = "x" if result.status == "pass" else " "
        lines.append(f"- [{mark}] `{result.name}`: `{result.status}`")
        for evidence in result.evidence:
            lines.append(f"  - {evidence}")
        for blocker in result.blockers:
            lines.append(f"  - BLOCKER: {blocker}")
    lines.append("")
    if all(result.status == "pass" for result in results):
        lines.append("Result: pass. No blockers were found by this static and in-process checklist.")
    else:
        lines.append("Result: fail. File a follow-up task for each blocker above.")
    return "\n".join(lines)


def render_json(results: list[CheckResult]) -> str:
    payload = {
        "status": "pass" if all(result.status == "pass" for result in results) else "fail",
        "active_v2_targets": list(ACTIVE_V2_TARGETS),
        "active_v2_routes": list(ACTIVE_V2_ROUTES),
        "checks": [asdict(result) for result in results],
    }
    return json.dumps(payload, indent=2, sort_keys=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--format", choices=("markdown", "json"), default="markdown")
    parser.add_argument(
        "--release-bundle-root",
        type=Path,
        default=DEFAULT_RELEASE_BUNDLE_ROOT,
        help="Directory holding report_bundle_index.json and <target>/report_bundle.json "
        "(default: the committed map_prediction_model/reports/v2_release_bundles).",
    )
    args = parser.parse_args()

    results = run_checks(args.release_bundle_root)
    if args.format == "json":
        print(render_json(results))
    else:
        print(render_markdown(results))
    return 0 if all(result.status == "pass" for result in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
