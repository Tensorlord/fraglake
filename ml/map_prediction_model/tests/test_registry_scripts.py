import json
from pathlib import Path
import sys

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import promote_model as promote_script
import promote_v2_model as promote_v2_script
import rollback_model as rollback_script


def test_promote_script_main_emits_action_json(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    calls: list[dict] = []

    def _fake_promote_model(**kwargs):
        calls.append(kwargs)
        return [{"target": kwargs["target"], "version": kwargs.get("version") or "latest"}]

    monkeypatch.setattr(promote_script, "promote_model", _fake_promote_model)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "promote_model.py",
            "--reason",
            "release approved",
            "--target",
            "all",
            "--dry-run",
        ],
    )

    with pytest.warns(DeprecationWarning, match="promote_v2_model"):
        promote_script.main()
    captured = capsys.readouterr()
    payload = json.loads(captured.out)

    assert payload["status"] == "ok"
    assert payload["action"] == "promote"
    assert [row["target"] for row in payload["actions"]] == ["occurrence", "decider"]
    assert len(calls) == 2
    assert calls[0]["dry_run"] is True
    assert "deprecated" in captured.err.lower()
    assert "promote_v2_model" in captured.err


def test_rollback_script_main_emits_action_json(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    calls: list[dict] = []

    def _fake_rollback_model(**kwargs):
        calls.append(kwargs)
        return [{"target": kwargs["target"], "restore_version": kwargs.get("restore_version") or "auto"}]

    monkeypatch.setattr(rollback_script, "rollback_model", _fake_rollback_model)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "rollback_model.py",
            "--reason",
            "incident mitigation",
            "--target",
            "occurrence",
            "--restore-version-occurrence",
            "4",
        ],
    )

    with pytest.warns(DeprecationWarning, match="promote_v2_model"):
        rollback_script.main()
    captured = capsys.readouterr()
    payload = json.loads(captured.out)

    assert payload["status"] == "ok"
    assert payload["action"] == "rollback"
    assert payload["actions"][0]["target"] == "occurrence"
    assert len(calls) == 1
    assert calls[0]["restore_version"] == "4"
    assert "deprecated" in captured.err.lower()
    assert "promote_v2_model" in captured.err


def test_promote_v2_script_promote_requires_bundle_and_emits_action_json(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bundle_path = tmp_path / "report_bundle.json"
    bundle_path.write_text(
        json.dumps(
            {
                "target": "leftover_v2",
                "candidate_model": {
                    "registered_model_name": "leftover_model",
                    "registered_model_version": "3",
                    "model_uri": "models:/leftover_model/3",
                    "run_id": "run-3",
                },
                "baseline_model": {
                    "registered_model_version": "2",
                },
                "promotion_summary": {
                    "candidate_registered_model_name": "leftover_model",
                    "candidate_registered_model_version": "3",
                    "candidate_model_uri": "models:/leftover_model/3",
                    "candidate_run_id": "run-3",
                    "gate_decision": "go",
                    "recommendation": "manual_promotion_review_required",
                    "failed_reasons": [],
                    "gate_status": {
                        "data_quality": True,
                        "rolling_backtest": True,
                        "calibration": True,
                        "slice": True,
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    calls: list[dict] = []

    def _fake_promote_v2_model(**kwargs):
        calls.append(kwargs)
        return [{"target": kwargs["target"], "candidate_version": kwargs["candidate_version"]}]

    monkeypatch.setattr(promote_v2_script, "promote_v2_model", _fake_promote_v2_model)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "promote_v2_model.py",
            "--dry-run",
            "promote",
            "--target",
            "leftover_v2",
            "--candidate-version",
            "3",
            "--previous-version",
            "2",
            "--release-bundle",
            str(bundle_path),
            "--approver-note",
            "release approved",
        ],
    )

    promote_v2_script.main()
    captured = capsys.readouterr()
    payload = json.loads(captured.out)

    assert payload["status"] == "ok"
    assert payload["action"] == "promote"
    assert payload["actions"][0]["candidate_version"] == "3"
    assert len(calls) == 1
    assert calls[0]["gate_summary"]["target"] == "leftover_v2"
    assert calls[0]["gate_summary"]["previous_registered_model_version"] == "2"
    assert calls[0]["dry_run"] is True


def test_promote_v2_script_rollback_emits_action_json(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: list[dict] = []

    def _fake_rollback_v2_model(**kwargs):
        calls.append(kwargs)
        return [{"target": kwargs["target"], "restore_version": kwargs["restore_version"]}]

    monkeypatch.setattr(promote_v2_script, "rollback_v2_model", _fake_rollback_v2_model)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "promote_v2_model.py",
            "--dry-run",
            "rollback",
            "--target",
            "team_pick_unordered_v2",
            "--current-version",
            "4",
            "--restore-version",
            "3",
            "--approver-note",
            "rollback approved",
        ],
    )

    promote_v2_script.main()
    captured = capsys.readouterr()
    payload = json.loads(captured.out)

    assert payload["status"] == "ok"
    assert payload["action"] == "rollback"
    assert payload["actions"][0]["restore_version"] == "3"
    assert len(calls) == 1
    assert calls[0]["current_version"] == "4"


def test_promote_script_warn_deprecated_emits_deprecation_warning_and_stderr(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.warns(DeprecationWarning, match="promote_v2_model"):
        promote_script.warn_deprecated()

    err = capsys.readouterr().err
    assert "deprecated" in err.lower()
    assert "scripts/promote_model.py" in err
    assert "promote_v2_model" in err
    # Must not change or weaken any gate requirement -- the notice is
    # informational-only, so promote_model must remain importable/callable
    # (this module already imported cleanly to reach this point).
    assert promote_script.V1_DEPRECATION_MESSAGE in err


def test_rollback_script_warn_deprecated_emits_deprecation_warning_and_stderr(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.warns(DeprecationWarning, match="promote_v2_model"):
        rollback_script.warn_deprecated()

    err = capsys.readouterr().err
    assert "deprecated" in err.lower()
    assert "scripts/rollback_model.py" in err
    assert "promote_v2_model" in err
    assert rollback_script.V1_DEPRECATION_MESSAGE in err
