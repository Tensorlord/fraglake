"""Prompt-change policy gate.

Every prompt / answer-template data file under
``cs2_analytics_agent/data/{prompts,answers}/`` has its sha256 content hash
registered in ``tests/data/prompt_hash_expectations.json``. This test fails
CI whenever a data file's content changes without a matching, CONSCIOUS
update to the expectations file, and whenever a new/renamed/removed data
file is not reflected there.

Updating a prompt or answer template is expected to require:
  1. Editing the data file itself.
  2. Re-running this test to see the new hash it computed.
  3. Deliberately updating ``prompt_hash_expectations.json`` with that hash.
  4. Re-running the mocked eval suite (``cs2-agent eval run --mode mocked
     --suite all``) to confirm the prompt/template change did not silently
     change eval outcomes.

A silent, unreviewed prompt edit (e.g. from an unrelated refactor accidentally
touching a data file) is caught here instead of shipping unnoticed.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import cs2_analytics_agent

_PACKAGE_DATA_DIR = Path(cs2_analytics_agent.__file__).resolve().parent / "data"
_EXPECTATIONS_PATH = Path(__file__).resolve().parent / "data" / "prompt_hash_expectations.json"
_TRACKED_SUBDIRS = ("prompts", "answers")


def _current_file_hashes() -> dict[str, str]:
    hashes: dict[str, str] = {}
    for subdir in _TRACKED_SUBDIRS:
        directory = _PACKAGE_DATA_DIR / subdir
        for path in sorted(directory.iterdir()):
            if path.is_file():
                rel_key = f"{subdir}/{path.name}"
                hashes[rel_key] = hashlib.sha256(path.read_bytes()).hexdigest()
    return hashes


def _registered_file_hashes() -> dict[str, str]:
    with _EXPECTATIONS_PATH.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    return dict(payload["files"])


def test_prompt_data_files_match_registered_expectations() -> None:
    current = _current_file_hashes()
    registered = _registered_file_hashes()

    unregistered = sorted(set(current) - set(registered))
    assert not unregistered, (
        "New/renamed prompt or answer data file(s) are not registered in "
        f"{_EXPECTATIONS_PATH}: {unregistered}. Add their sha256 hash to the "
        "expectations file after a conscious review of the change, then "
        "re-run the mocked eval suite."
    )

    orphaned = sorted(set(registered) - set(current))
    assert not orphaned, (
        f"{_EXPECTATIONS_PATH} references file(s) that no longer exist: "
        f"{orphaned}. Remove the stale entries."
    )

    mismatched = sorted(
        key for key in current if current[key] != registered.get(key)
    )
    assert not mismatched, (
        "Prompt/answer data file content changed without a registered hash "
        f"update in {_EXPECTATIONS_PATH}: {mismatched}. If this change is "
        "intentional, update the registered hash for the listed file(s) and "
        "re-run `cs2-agent eval run --mode mocked --suite all` to confirm the "
        "mocked eval report is unaffected."
    )


def test_registered_expectations_cover_every_tracked_subdir() -> None:
    """Guard against a whole subdirectory silently going untracked."""
    registered = _registered_file_hashes()
    for subdir in _TRACKED_SUBDIRS:
        assert any(key.startswith(f"{subdir}/") for key in registered), (
            f"No files registered for tracked data subdirectory {subdir!r}; "
            "expectations file may be stale or the subdirectory is empty."
        )
