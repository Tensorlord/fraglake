"""
Present-practice coverage lock for
experiments/eval/significance.py's baseline-prediction cache (:404-521),
specifically the MD5 fingerprint stale-cache-warn behavior in
persist_baseline_preds().

No coverage previously existed for this module in ml/tests/ -- this file adds
it, mirroring the style of test_player_strength_publish_platform_pg_env_override.py
(sys.path bootstrap, monkeypatch for isolation, no live DB/network).

The cache lives on disk under CACHE_DIR (tmp/baseline_preds/ by default);
every test here monkeypatches that module attribute to a tmp_path so runs are
hermetic and never touch the repo's real tmp/ cache.
"""

from __future__ import annotations

from pathlib import Path
import sys

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from experiments.eval import significance  # noqa: E402

_HASH = "550312aa" + "0" * 56
_FOLD = "single_8020"


@pytest.fixture(autouse=True)
def _isolated_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(significance, "CACHE_DIR", tmp_path)
    yield


def _arrays(seed: int, n: int = 40):
    rng = np.random.default_rng(seed)
    y_true = (rng.random(n) > 0.5).astype(np.int8)
    prob = rng.random(n)
    return y_true, prob


def test_persist_then_load_round_trips():
    y_true, prob = _arrays(seed=1)
    path = significance.persist_baseline_preds(_HASH, y_true, prob, fold_scheme=_FOLD)
    assert path.exists()

    y_loaded, prob_loaded = significance.load_baseline_preds(_HASH, fold_scheme=_FOLD)
    np.testing.assert_array_equal(y_loaded, y_true)
    np.testing.assert_allclose(prob_loaded, prob)


def test_persist_baseline_preds_stale_cache_warns_and_does_not_overwrite(capsys):
    """The MD5 fingerprint stale-cache detector (:432-448): re-persisting with
    DIFFERENT y_true (different fingerprint) and overwrite=False must print a
    stale-cache WARNING and leave the ORIGINAL cached data untouched."""
    y_true_1, prob_1 = _arrays(seed=1)
    y_true_2, prob_2 = _arrays(seed=2)
    # Ensure the two y_true arrays actually differ (guards a flaky RNG collision).
    assert not np.array_equal(y_true_1, y_true_2)

    path_1 = significance.persist_baseline_preds(_HASH, y_true_1, prob_1, fold_scheme=_FOLD)
    capsys.readouterr()  # discard output from the first (fresh) persist

    path_2 = significance.persist_baseline_preds(_HASH, y_true_2, prob_2, fold_scheme=_FOLD)
    captured = capsys.readouterr()

    assert path_2 == path_1
    assert "stale baseline cache" in captured.out
    assert "fingerprint changed" in captured.out

    # File must be UNCHANGED -- still holds the first persist's data.
    y_loaded, prob_loaded = significance.load_baseline_preds(_HASH, fold_scheme=_FOLD)
    np.testing.assert_array_equal(y_loaded, y_true_1)


def test_persist_baseline_preds_same_fingerprint_no_warning(capsys):
    """Re-persisting with the SAME y_true (identical fingerprint) must NOT
    trigger the stale-cache warning."""
    y_true, prob = _arrays(seed=3)
    significance.persist_baseline_preds(_HASH, y_true, prob, fold_scheme=_FOLD)
    capsys.readouterr()

    significance.persist_baseline_preds(_HASH, y_true, prob, fold_scheme=_FOLD)
    captured = capsys.readouterr()

    assert "stale baseline cache" not in captured.out


def test_persist_baseline_preds_overwrite_true_replaces_data():
    y_true_1, prob_1 = _arrays(seed=4)
    y_true_2, prob_2 = _arrays(seed=5)
    assert not np.array_equal(y_true_1, y_true_2)

    significance.persist_baseline_preds(_HASH, y_true_1, prob_1, fold_scheme=_FOLD)
    significance.persist_baseline_preds(_HASH, y_true_2, prob_2, fold_scheme=_FOLD, overwrite=True)

    y_loaded, _ = significance.load_baseline_preds(_HASH, fold_scheme=_FOLD)
    np.testing.assert_array_equal(y_loaded, y_true_2)


def test_y_true_fingerprint_deterministic_and_sensitive_to_content():
    y_true_a = np.array([0, 1, 0, 1], dtype=np.int8)
    y_true_b = np.array([0, 1, 0, 1], dtype=np.int8)
    y_true_c = np.array([1, 1, 0, 1], dtype=np.int8)

    fp_a1 = significance._y_true_fingerprint(y_true_a)
    fp_a2 = significance._y_true_fingerprint(y_true_a)
    fp_b = significance._y_true_fingerprint(y_true_b)
    fp_c = significance._y_true_fingerprint(y_true_c)

    assert fp_a1 == fp_a2  # deterministic
    assert fp_a1 == fp_b  # content-equal arrays -> same fingerprint
    assert fp_a1 != fp_c  # different content -> different fingerprint


def test_load_baseline_preds_absent_returns_none():
    assert significance.load_baseline_preds(_HASH, fold_scheme=_FOLD) is None
