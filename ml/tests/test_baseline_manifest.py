"""
Present-practice coverage lock for
experiments/eval/baseline_manifest.py's overwrite gate (:234-293,
register_baseline_result).

No coverage previously existed for this module in ml/tests/ -- this file adds
it, mirroring the style of test_player_strength_publish_platform_pg_env_override.py
(sys.path bootstrap, monkeypatch for isolation, no live DB/network).

The manifest lives on disk at MANIFEST_PATH (tmp/baseline_manifest.json by
default); every test here monkeypatches that module attribute to a tmp_path so
runs are hermetic and never touch the repo's real tmp/ manifest file.
"""

from __future__ import annotations

from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from experiments.eval import baseline_manifest  # noqa: E402

_HASH_A = "aaaaaaaa" + "0" * 56
_HASH_B = "bbbbbbbb" + "0" * 56
_FOLD = "single_8020"


@pytest.fixture(autouse=True)
def _isolated_manifest(tmp_path, monkeypatch):
    """Point MANIFEST_PATH at a throwaway file for every test in this module."""
    monkeypatch.setattr(baseline_manifest, "MANIFEST_PATH", tmp_path / "baseline_manifest.json")
    yield


def test_register_new_entry_writes_manifest():
    baseline_manifest.register_baseline_result(_HASH_A, _FOLD, auc=0.5661, n=1916)

    assert baseline_manifest.lookup_baseline_auc(_HASH_A, _FOLD) == pytest.approx(0.5661)
    entry = baseline_manifest.get_manifest_entry(_HASH_A, _FOLD)
    assert entry["config_hash"] == _HASH_A
    assert entry["fold_scheme"] == _FOLD
    assert entry["n"] == 1916


def test_register_baseline_result_raises_on_overwrite_by_default():
    """The HARD auto-update rule: a second call with an auc that differs by
    more than 1e-6 from the existing baseline for the SAME key
    (config_hash[:8], fold_scheme), without overwrite=True, must raise
    ValueError -- this auc-difference-based gate prevents unintended overwrites
    of production baseline entries."""
    baseline_manifest.register_baseline_result(_HASH_A, _FOLD, auc=0.5661, n=1916)

    with pytest.raises(ValueError, match="refusing to overwrite"):
        baseline_manifest.register_baseline_result(_HASH_A, _FOLD, auc=0.60, n=2000)

    # Original entry must be UNCHANGED after the rejected overwrite attempt.
    assert baseline_manifest.lookup_baseline_auc(_HASH_A, _FOLD) == pytest.approx(0.5661)


def test_register_baseline_result_overwrite_true_replaces_entry():
    baseline_manifest.register_baseline_result(_HASH_A, _FOLD, auc=0.5661, n=1916)
    baseline_manifest.register_baseline_result(_HASH_A, _FOLD, auc=0.60, n=2000, overwrite=True)

    assert baseline_manifest.lookup_baseline_auc(_HASH_A, _FOLD) == pytest.approx(0.60)


def test_register_baseline_result_idempotent_rewrite_same_value_does_not_raise():
    """Re-writing the SAME value (within 1e-6 float-repr tolerance) must NOT
    raise, even without overwrite=True -- this is the idempotent re-run case."""
    baseline_manifest.register_baseline_result(_HASH_A, _FOLD, auc=0.5661, n=1916)
    # Should not raise: same value, tiny float noise.
    baseline_manifest.register_baseline_result(_HASH_A, _FOLD, auc=0.5661 + 1e-9, n=1916)

    assert baseline_manifest.lookup_baseline_auc(_HASH_A, _FOLD) == pytest.approx(0.5661)


def test_different_config_hash_is_a_different_key_no_collision():
    """Two different config_hash values under the same fold_scheme must not
    collide or interfere -- confirms the key is (config_hash[:8], fold_scheme)."""
    baseline_manifest.register_baseline_result(_HASH_A, _FOLD, auc=0.55, n=100)
    baseline_manifest.register_baseline_result(_HASH_B, _FOLD, auc=0.65, n=200)

    assert baseline_manifest.lookup_baseline_auc(_HASH_A, _FOLD) == pytest.approx(0.55)
    assert baseline_manifest.lookup_baseline_auc(_HASH_B, _FOLD) == pytest.approx(0.65)


def test_lookup_missing_entry_returns_none():
    assert baseline_manifest.lookup_baseline_auc(_HASH_A, _FOLD) is None


def test_get_or_warn_baseline_auc_warns_and_returns_none_when_absent():
    with pytest.warns(UserWarning):
        result = baseline_manifest.get_or_warn_baseline_auc(_HASH_A, _FOLD)
    assert result is None
