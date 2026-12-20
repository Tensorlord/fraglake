"""Import-safety test for scripts/build_extended_fixture.py.

Before the main()-wrap, the entire module body executed at import time:
a `git show` subprocess call, an `exec()` of the fetched source, and disk
writes that OVERWROTE the committed fixture_input.parquet + both golden
pickles. That made the module import-unsafe (any bare `import
scripts.build_extended_fixture`, e.g. from test collection or IDE tooling,
would silently corrupt committed test fixtures and shell out to git).

After the main()-wrap, importing the module must be a pure no-op: no git
subprocess call, no filesystem writes. The executable behavior only runs
via `if __name__ == "__main__": main()`, i.e. when invoked directly as a
script.

This test would FAIL against the pre-wrap version of the module (import
alone would call `git show` and rewrite the 3 fixture files).
"""
from __future__ import annotations

import hashlib
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "tests" / "data"

FIXTURE_FILES = [
    DATA_DIR / "engine_vectorization_fixture_base.parquet",
    DATA_DIR / "engine_vectorization_fixture_input.parquet",
    DATA_DIR / "engine_vectorization_golden_comp.pkl",
    DATA_DIR / "engine_vectorization_golden_hist.pkl",
]


def _hash_file(path: Path) -> str:
    return hashlib.md5(path.read_bytes()).hexdigest()


def test_import_makes_no_git_call_and_writes_no_files(monkeypatch: pytest.MonkeyPatch) -> None:
    """Importing scripts.build_extended_fixture must not call git or touch fixtures."""
    sys.path.insert(0, str(ROOT))

    # Ensure a clean (re-)import regardless of prior test-collection state.
    sys.modules.pop("scripts.build_extended_fixture", None)
    sys.modules.pop("scripts", None)
    sys.modules.pop("old_engine", None)

    # Any subprocess.check_output call during import (e.g. the `git show`
    # used to fetch the OLD engine source) must raise, proving the
    # git-show/exec block did not run at import time.
    def _forbidden_check_output(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            f"subprocess.check_output was called during import with args={args!r} "
            "kwargs={kwargs!r} -- the module body must only run inside main()"
        )

    monkeypatch.setattr(subprocess, "check_output", _forbidden_check_output)

    # Snapshot fixture file hashes + mtimes before import.
    before = {
        str(p): (_hash_file(p), p.stat().st_mtime_ns)
        for p in FIXTURE_FILES
        if p.exists()
    }
    assert before, "Expected fixture files to exist before the import-safety check"

    import importlib

    importlib.import_module("scripts.build_extended_fixture")

    after = {
        str(p): (_hash_file(p), p.stat().st_mtime_ns)
        for p in FIXTURE_FILES
        if p.exists()
    }

    assert before == after, (
        "Importing scripts.build_extended_fixture must not modify any fixture "
        "file (hash+mtime must be unchanged)"
    )
