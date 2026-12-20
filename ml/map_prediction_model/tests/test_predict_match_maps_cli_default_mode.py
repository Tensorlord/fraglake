"""Characterization test (fail-first) for the Phase-1 default-inference-mode
bug in predict_match_maps.py (Fix 1.2).

Bug: the CLI's --inference-mode default is "legacy"
(``os.getenv("MAP_MODEL_INFERENCE_MODE", "legacy")``), and "legacy" is a
member of RETIRED_INFERENCE_MODES. So running the CLI with NO
--inference-mode flag (the common/live case) hits
``ensure_inference_mode_not_retired`` and fails with a
``model_family_retired`` PredictionContractError, instead of dispatching to
the live v2 default target (``run_team_pick_unordered_v2_prediction`` at
predict_match_maps.py, reached via run_prediction's
``TEAM_PICK_UNORDERED_V2_TARGET`` branch).

This test is the INVERSE of the existing contract test
``test_cli_retired_modes_emit_explicit_error_before_prediction_dispatch`` in
test_predict_match_maps_contract.py (the ``_unexpected_prediction`` guard at
lines ~158-162), which asserts that *explicitly requesting* a retired mode
(``--inference-mode legacy`` / ``--inference-mode ordered``) must fail before
dispatch. Here we assert the opposite: requesting NOTHING (the default)
should NOT hit the retired path at all -- it should dispatch straight to the
live unordered-v2 prediction target.

This test encodes the FIXED behavior and therefore MUST FAIL on
current code. Do NOT fix the underlying bug here; it is tracked separately. Do NOT
touch any existing test file, including test_predict_match_maps_contract.py.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest

PROJECT_DIR = Path(__file__).resolve().parents[1]
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

import predict_match_maps as pmm  # noqa: E402


def test_default_inference_mode_dispatches_to_unordered_v2_not_retired_legacy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Running the CLI with NO --inference-mode flag should dispatch to
    run_team_pick_unordered_v2_prediction (the live default target), not to
    the retired legacy model_family_retired path and not to any DB-backed
    prediction path.

    On current (unfixed) code this FAILS: main() raises SystemExit(2) with a
    model_family_retired error (because the CLI's --inference-mode default
    resolves to "legacy", which is a retired mode), so the sentinel below is
    never reached.
    """

    # Hermetic: ignore any MAP_MODEL_INFERENCE_MODE set in the surrounding
    # environment so this test always exercises the CLI's true default,
    # independent of dev/CI env configuration.
    monkeypatch.delenv("MAP_MODEL_INFERENCE_MODE", raising=False)

    reached: dict[str, int] = {"count": 0}

    def _sentinel_unordered_v2(args: Any):
        reached["count"] += 1
        raise AssertionError("sentinel run_team_pick_unordered_v2_prediction reached")

    monkeypatch.setattr(pmm, "run_team_pick_unordered_v2_prediction", _sentinel_unordered_v2)

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "predict_match_maps.py",
            "--match-datetime",
            "2026-03-01 18:00:00",
            "--best-of",
            "3",
            "--team-x-hltv-id",
            "6665",
            "--team-y-hltv-id",
            "4608",
        ],
    )

    # Once Fix 1.2 lands, main() should reach the sentinel and propagate its
    # AssertionError (the sentinel is monkeypatched to raise, not return, so
    # we can prove dispatch reachability without a real prediction run). On
    # current (unfixed) code this raises SystemExit(2) instead (the default
    # --inference-mode resolves to the retired "legacy" family), which
    # pytest.raises below does NOT catch, so the test fails for that reason
    # -- not a silent pass.
    with pytest.raises(AssertionError, match="sentinel"):
        pmm.main()

    assert reached["count"] == 1, (
        "Fix 1.2 (default --inference-mode routing) not yet applied: running "
        "the CLI with no --inference-mode flag should dispatch to "
        "run_team_pick_unordered_v2_prediction (the live v2 default target), "
        "but current code's default mode resolves to the retired 'legacy' "
        "family and fails with model_family_retired before prediction "
        "dispatch ever runs."
    )
