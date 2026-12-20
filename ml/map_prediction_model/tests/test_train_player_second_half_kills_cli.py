"""Characterization tests (fail-first) for the two Phase-1 CLI bugs in
train_player_second_half_kills_model.py.

Bug (Fix 1.1): the CLI's ``_resolve_trino_config`` builds a value and
passes it to ``load_training_frame_for_cli(..., trino_config=...)``, but
``load_training_frame_for_cli`` only accepts a ``duckdb_config`` keyword
(dead Trino plumbing left behind by the DuckDB migration). This raises a
``TypeError`` on EVERY invocation of the CLI's ``main()``, regardless of
whether ``--input-cache`` is supplied, because the keyword mismatch is
resolved at call-binding time -- before the real ``load_training_frame_for_cli``
body (and therefore ``resolve_player_second_half_kills_duckdb_config``) ever
executes.

These tests encode the FIXED behavior and therefore MUST FAIL
on current code:

* case (a) proves the ``--input-cache`` smoke path should not raise a
  ``TypeError`` and should return 0.
* case (b) proves that in the non-cache path, control should actually reach
  ``resolve_player_second_half_kills_duckdb_config`` -- something case (a)
  cannot see, because case (a) never exercises the DuckDB-config resolution
  branch at all.

Do NOT fix the underlying bug here; it is tracked separately. Do NOT touch any
existing test file.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

PROJECT_DIR = Path(__file__).resolve().parents[1]
SCRIPT_DIR = PROJECT_DIR / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

import train_player_second_half_kills_model as train_cli  # noqa: E402
import player_second_half_kills_training as psh_training  # noqa: E402


def _stub_training_outcome() -> SimpleNamespace:
    """A minimal stand-in for training.TrainingOutcome sufficient for main()'s
    readiness check and json.dumps(...) call. We stub out the actual GPU/CPU
    training + artifact-writing machinery because this test is only
    characterizing the CLI's --input-cache dispatch plumbing (Fix 1.1 / R-A),
    not the full training pipeline (which is covered elsewhere)."""

    return SimpleNamespace(
        report={
            "readiness": {"best_gpu_challenger_beats_dummy": True},
        }
    )


def test_input_cache_run_does_not_raise_typeerror_and_returns_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Case (a): with --input-cache pointed at a tiny parquet fixture, main()
    should not raise TypeError and should return 0.

    On current (unfixed) code this FAILS because main() actually raises
    TypeError: load_training_frame_for_cli() got an unexpected keyword
    argument 'trino_config' -- the CLI passes a dead trino_config kwarg to a
    function that only accepts duckdb_config, and this happens at
    call-binding time regardless of --input-cache being supplied.
    """

    cache_path = tmp_path / "tiny_second_half_kills_cache.parquet"
    tiny_frame = pd.DataFrame(
        {
            "first_half_kills": [2, 3, 1, 4, 0, 2, 3, 1],
            "player_second_half_kills": [1, 2, 0, 3, 1, 1, 2, 0],
        }
    )
    tiny_frame.to_parquet(cache_path)

    # Stub out the heavy training + artifact-writing machinery: this test is
    # characterizing the CLI's --input-cache dispatch plumbing (R-A), not the
    # full GPU/CPU training pipeline.
    stub_calls: dict[str, Any] = {"train": 0, "write": 0}

    def _stub_train(df, *, config, dataset_source):
        stub_calls["train"] += 1
        assert dataset_source["source_type"] == "cache"
        return _stub_training_outcome()

    def _stub_write(outcome, output_dir):
        stub_calls["write"] += 1
        return outcome

    monkeypatch.setattr(train_cli, "train_player_second_half_kills_models", _stub_train)
    monkeypatch.setattr(train_cli, "write_training_artifacts", _stub_write)

    try:
        rc = train_cli.main(
            [
                "--models",
                "dummy",
                "--input-cache",
                str(cache_path),
            ]
        )
    except TypeError as exc:
        pytest.fail(
            "main() raised TypeError on the --input-cache path (Fix 1.1 / R-A "
            f"regression not yet fixed): {exc}"
        )

    assert rc == 0
    assert stub_calls["train"] == 1
    assert stub_calls["write"] == 1


def test_non_cache_run_reaches_duckdb_config_resolver_sentinel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case (b): in the non-cache path, main() should reach
    resolve_player_second_half_kills_duckdb_config (via load_training_frame_for_cli)
    to resolve the DuckDB dataset source.

    This is the part of R-A that case (a) cannot see: --input-cache short-
    circuits load_training_frame_for_cli() before it would ever call
    resolve_player_second_half_kills_duckdb_config(), so only a non-cache run
    can prove that resolver is reachable.

    On current (unfixed) code this FAILS: main() raises
    TypeError: load_training_frame_for_cli() got an unexpected keyword
    argument 'trino_config' before the real load_training_frame_for_cli body
    (and therefore resolve_player_second_half_kills_duckdb_config) ever runs,
    so the sentinel below is never invoked.
    """

    # Note: post Fix 1.1, the dead trino_config kwarg and the
    # _resolve_trino_config() call that built it were removed from main().
    # The non-cache path now calls load_training_frame_for_cli() directly
    # with only duckdb_config, so it reaches
    # resolve_player_second_half_kills_duckdb_config without any
    # trino-config resolution step in between.
    reached: dict[str, int] = {"count": 0}

    def _sentinel_duckdb_config(*args: Any, **kwargs: Any):
        reached["count"] += 1
        raise AssertionError("sentinel resolve_player_second_half_kills_duckdb_config reached")

    monkeypatch.setattr(
        psh_training,
        "resolve_player_second_half_kills_duckdb_config",
        _sentinel_duckdb_config,
    )

    # Once Fix 1.1 lands, main() should reach the sentinel and propagate its
    # AssertionError (the sentinel is monkeypatched to raise, not return, so
    # we can prove reachability without needing the real DuckDB config path).
    # On current (unfixed) code this raises a non-matching TypeError instead
    # (the dead trino_config kwarg mismatch), which pytest.raises below does
    # NOT catch, so the test fails for that reason -- not a silent pass.
    with pytest.raises(AssertionError, match="sentinel"):
        train_cli.main(["--models", "dummy"])

    assert reached["count"] == 1, (
        "Fix 1.1 (R-A) not yet applied: the non-cache CLI path should reach "
        "resolve_player_second_half_kills_duckdb_config via "
        "load_training_frame_for_cli, but current code short-circuits with a "
        "TypeError from the dead trino_config kwarg before the DuckDB config "
        "resolver is ever called."
    )
