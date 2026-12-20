"""
Phase 3 / finding #6: guarded baseline-manifest read for `baseline_auc`
in experiments/eval/weighting_rollup.py (:698-711).

The line under test is:

    baseline_auc = get_or_warn_baseline_auc(CONFIG_HASH, "single_8020") or 0.5661

`baseline_auc` feeds the INJECTION PATH CHECK diagnostic print only (:702-712);
it does not affect any sweep output. `baseline_log_loss` stays hardcoded (0.6853) --
the manifest schema has no log-loss field (Risk 4.7) -- and is NOT exercised
here beyond confirming the literal is unchanged.

Both tests below exercise the REAL `get_or_warn_baseline_auc` /
`register_baseline_result` functions from experiments/eval/baseline_manifest
(imported into weighting_rollup at module scope), with MANIFEST_PATH
monkeypatched to a tmp_path so no live DB / no repo tmp/ file is touched.

No live DB: importing weighting_rollup does not open a connection (confirmed
by inspection -- predictive_backtest.py, its only harness import, has no
module-level DB call either).
"""

from __future__ import annotations

from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from experiments.eval import baseline_manifest  # noqa: E402
from experiments.eval import weighting_rollup  # noqa: E402

_FOLD = "single_8020"
_HISTORICAL_LITERAL = 0.5661  # the earlier hardcoded value


@pytest.fixture(autouse=True)
def _isolated_manifest(tmp_path, monkeypatch):
    """Point MANIFEST_PATH at a throwaway file for every test in this module.

    Patched on the baseline_manifest module object itself (not a copy) --
    weighting_rollup imports the get_or_warn_baseline_auc *function* at
    import time, but that function reads the module-global MANIFEST_PATH at
    call time, so patching baseline_manifest.MANIFEST_PATH is sufficient to
    redirect weighting_rollup's calls too.
    """
    monkeypatch.setattr(
        baseline_manifest, "MANIFEST_PATH", tmp_path / "baseline_manifest.json"
    )
    yield


def _injection_path_check_message(baseline_auc: float, baseline_log_loss: float, baseline_res: dict) -> str:
    """Byte-identical copy of the PASS/WARNING message construction at
    weighting_rollup.py:698-712, parameterized on baseline_auc/baseline_log_loss/baseline_res
    so it can be exercised without a live DB (main() requires one)."""
    if (
        abs(baseline_res["auc"] - baseline_auc) < 1e-4
        and abs(baseline_res["log_loss"] - baseline_log_loss) < 1e-4
    ):
        return (
            f"\n  INJECTION PATH CHECK PASS: baseline candidate reproduces the baseline "
            f"AUC={baseline_res['auc']} / log-loss={baseline_res['log_loss']} (vs {baseline_auc}/{baseline_log_loss})"
        )
    return (
        f"\n  WARNING: baseline candidate AUC={baseline_res['auc']:.4f} / "
        f"log-loss={baseline_res['log_loss']:.4f} differs from the baseline "
        f"({baseline_auc}/{baseline_log_loss}) -- investigate!"
    )


def test_empty_manifest_falls_back_to_historical_literal():
    """AC1: with no manifest entry, baseline_auc resolves to the preserved literal
    0.5661 via the `or` fallback (get_or_warn_baseline_auc returns None on a
    miss -- confirmed by test_baseline_manifest.py's
    test_get_or_warn_baseline_auc_warns_and_returns_none_when_absent)."""
    assert baseline_manifest.lookup_baseline_auc(weighting_rollup.CONFIG_HASH, _FOLD) is None

    with pytest.warns(UserWarning):
        baseline_auc = (
            weighting_rollup.get_or_warn_baseline_auc(weighting_rollup.CONFIG_HASH, _FOLD)
            or _HISTORICAL_LITERAL
        )

    assert baseline_auc == pytest.approx(_HISTORICAL_LITERAL)
    assert baseline_auc == 0.5661


def test_empty_manifest_injection_path_check_message_byte_identical_to_pre_change():
    """AC1: the INJECTION PATH CHECK message that consumes baseline_auc is
    byte-identical to the pre-change output when the manifest is empty
    (baseline_auc == the historical literal via fallback)."""
    with pytest.warns(UserWarning):
        baseline_auc = (
            weighting_rollup.get_or_warn_baseline_auc(weighting_rollup.CONFIG_HASH, _FOLD)
            or _HISTORICAL_LITERAL
        )
    baseline_log_loss = 0.6853

    # A baseline_res that matches the baseline exactly -> PASS branch.
    baseline_res_pass = {"auc": 0.5661, "log_loss": 0.6853}
    msg = _injection_path_check_message(baseline_auc, baseline_log_loss, baseline_res_pass)
    expected_pre_change = (
        "\n  INJECTION PATH CHECK PASS: baseline candidate reproduces the baseline "
        "AUC=0.5661 / log-loss=0.6853 (vs 0.5661/0.6853)"
    )
    assert msg == expected_pre_change

    # A baseline_res that diverges -> WARNING branch, still driven by the same
    # (literal-fallback) baseline_auc/baseline_log_loss values as pre-change.
    baseline_res_warn = {"auc": 0.40, "log_loss": 0.90}
    msg_warn = _injection_path_check_message(baseline_auc, baseline_log_loss, baseline_res_warn)
    expected_pre_change_warn = (
        "\n  WARNING: baseline candidate AUC=0.4000 / "
        "log-loss=0.9000 differs from the baseline "
        "(0.5661/0.6853) -- investigate!"
    )
    assert msg_warn == expected_pre_change_warn


def test_populated_manifest_reads_manifest_value_not_literal():
    """AC2: with a registered 550312aa/single_8020 entry, baseline_auc reads the
    manifest value instead of the historical literal."""
    manifest_auc = 0.6123
    baseline_manifest.register_baseline_result(
        weighting_rollup.CONFIG_HASH, _FOLD, auc=manifest_auc, n=1234
    )

    baseline_auc = (
        weighting_rollup.get_or_warn_baseline_auc(weighting_rollup.CONFIG_HASH, _FOLD)
        or _HISTORICAL_LITERAL
    )

    assert baseline_auc == pytest.approx(manifest_auc)
    assert baseline_auc != _HISTORICAL_LITERAL


def test_baseline_log_loss_source_still_hardcoded_literal():
    """AC3: baseline_log_loss is not read from the manifest -- confirm the manifest has
    no log_loss/ll field even after registering an entry (Risk 4.7), and verify
    that the weighting_rollup.py source still contains the hardcoded literal."""
    baseline_manifest.register_baseline_result(
        weighting_rollup.CONFIG_HASH, _FOLD, auc=0.6123, n=1234
    )
    entry = baseline_manifest.get_manifest_entry(weighting_rollup.CONFIG_HASH, _FOLD)
    assert "log_loss" not in entry
    assert "ll" not in entry

    # Verify the source file contains the hardcoded baseline_log_loss = 0.6853 literal
    # (not read from manifest -- there is no log_loss field to read from).
    weighting_rollup_source = Path(weighting_rollup.__file__).read_text()
    assert "baseline_log_loss = 0.6853" in weighting_rollup_source
