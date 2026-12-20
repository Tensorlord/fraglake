"""Phase 2.2: error-path regression for train_map1_model.main()'s
try/finally MLflow-run-closing behavior.

This is the companion regression to
the success-path golden (``test_train_map1_main_golden.py``): that
golden pins the happy path (tracker call sequence incl. the terminal
``close(status="FINISHED")``). This file pins the OTHER half of the
contract: when an exception is raised between tracker
creation and the original ``tracker.close(status="FINISHED")`` call site,
main() must still close the run -- with ``status="FAILED"`` -- and the
original exception must propagate UNCHANGED (same type + message), not be
swallowed or replaced.

Hermetic-by-construction, same mechanism as the golden:
  * ``train_map1_model.MlflowTracker`` is replaced by an in-process
    recording double (imported from the golden test module) so no real
    MLflow backend is touched.
  * The training frame is supplied via the existing
    ``--training-frame-parquet`` bypass (no real DB query).
  * The two DB-touching veto-profile helpers are monkeypatched to return
    small deterministic in-memory frames.
  * The failure is injected by monkeypatching
    ``train_map1_model.raise_on_data_quality_violations`` to
    unconditionally raise a ``DataQualityGateError`` with a known message
    -- this is a real, in-repo exception type raised inside the try-block
    region added between tracker creation and the original
    close call site, so it exercises the real finally-clause wiring
    rather than a synthetic stand-in exception type.

This test does NOT modify the golden test file or any other existing
test/fixture file (non-goal: do not edit existing tests).
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm  # noqa: E402

from test_train_map1_main_golden import (  # noqa: E402
    _RecordingTracker,
    _build_occurrence_training_frame,
)

_INJECTED_MESSAGE = "injected-mid-run-failure: global dataset gate boom"


def test_main_closes_tracker_failed_and_reraises_original_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output_dir = tmp_path / "artifacts"
    reports_dir = tmp_path / "reports"
    parquet_path = tmp_path / "train.parquet"

    df = _build_occurrence_training_frame()
    df.to_parquet(parquet_path, index=False)

    tracker_holder: dict[str, _RecordingTracker] = {}

    def _tracker_factory(*args: Any, **kwargs: Any) -> _RecordingTracker:
        tracker = _RecordingTracker(*args, **kwargs)
        tracker_holder["tracker"] = tracker
        return tracker

    def _fake_veto_action_profile(db_url: str) -> pd.DataFrame:
        return pd.DataFrame({"action_type_l": ["removed", "picked", "left_over"], "rows": [10, 10, 10]})

    def _fake_veto_format_audit_profile(db_url: str) -> pd.DataFrame:
        columns = [
            "match_key",
            "best_of",
            "match_format",
            "veto_step_count",
            "ban_step_count",
            "pick_step_count",
            "leftover_step_count",
            "malformed_step_count",
            "observed_action_template",
            "expected_action_template",
            "exclusion_reason",
            "is_trainable_veto_match",
        ]
        return pd.DataFrame(columns=columns)

    def _raise_data_quality_gate_error(violations: Any, scope: str) -> None:
        # Fires inside the try/finally region (after tracker
        # creation, before the original tracker.close(status="FINISHED")
        # call site), regardless of whether real violations were found --
        # this is the same call site main() already uses in the success
        # path (see the golden's tracker_calls fixture), just forced to
        # raise unconditionally here.
        raise tmm.DataQualityGateError(_INJECTED_MESSAGE)

    monkeypatch.setattr(tmm, "MlflowTracker", _tracker_factory)
    monkeypatch.setattr(tmm, "load_veto_action_profile", _fake_veto_action_profile)
    monkeypatch.setattr(tmm, "load_veto_format_audit_profile", _fake_veto_format_audit_profile)
    monkeypatch.setattr(tmm, "raise_on_data_quality_violations", _raise_data_quality_gate_error)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "train_map1_model.py",
            "--db-url",
            "postgresql://map_model_train_rw@localhost/fake_unused_db",
            "--training-frame-parquet",
            str(parquet_path),
            "--output-dir",
            str(output_dir),
            "--reports-dir",
            str(reports_dir),
            "--targets",
            "occurrence",
            "--models",
            "logit",
            "--test-fraction",
            "0.2",
            "--min-test-matches",
            "5",
            "--backtest-train-window-matches",
            "20",
            "--backtest-test-window-matches",
            "10",
            "--backtest-stride-matches",
            "10",
            "--backtest-min-train-matches",
            "10",
            "--backtest-min-test-matches",
            "5",
            "--slice-min-samples",
            "5",
            "--calibration-bins",
            "5",
        ],
    )

    with pytest.raises(tmm.DataQualityGateError) as exc_info:
        tmm.main()

    # The ORIGINAL exception must propagate unchanged: same type, same
    # message -- not swallowed, not wrapped, not replaced by a different
    # error raised while closing the run.
    assert str(exc_info.value) == _INJECTED_MESSAGE

    tracker = tracker_holder["tracker"]
    assert tracker.calls, "tracker double never received any calls -- factory monkeypatch did not apply"

    # The run must have been closed exactly once, and closed FAILED (not
    # FINISHED, and not left open / never closed).
    close_calls = [c for c in tracker.calls if c["method"] == "close"]
    assert len(close_calls) == 1, f"expected exactly one close() call, got {close_calls}"
    assert close_calls[0]["status"] == "FAILED"

    # close() must be the LAST recorded call: nothing past the raise point
    # (e.g. the report-building / artifact-logging calls that follow the
    # data-quality gate in the success path) should have executed.
    assert tracker.calls[-1]["method"] == "close"
    assert tracker.calls[-1]["status"] == "FAILED"
