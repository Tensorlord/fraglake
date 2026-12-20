"""The local-only check: the pointer file of a checkout is never committed, and is not part of the tree."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from public_tree_guard import guard
from public_tree_guard.tests import tree_builder as tb

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")

POINTER = "CLAUDE.md"


@pytest.fixture
def root(tmp_path: Path) -> Path:
    root = tb.build_valid_tree(tmp_path / "tree")
    subprocess.run(["git", "init", "-q", str(root)], check=True, capture_output=True)
    return root


def run(root: Path) -> guard.Report:
    return guard.run(root, tb.empty_allowlist(), secrets_runner=lambda _root: tb.NO_SECRETS_REPORT)


def exclude_locally(root: Path, name: str) -> None:
    exclude = root / ".git" / "info" / "exclude"
    exclude.parent.mkdir(parents=True, exist_ok=True)
    with exclude.open("a", encoding="utf-8") as handle:
        handle.write(f"{name}\n")


def test_valid_checkout_passes(root: Path) -> None:
    assert run(root).findings == []


def test_pointer_that_git_would_commit_fails(root: Path) -> None:
    tb.write(root, POINTER, "Pointer to the private rules.\n")

    report = run(root)

    assert "local-only" in {finding.check for finding in report.findings}
    assert ("local-only", POINTER, 0) in {(f.check, f.path, f.line) for f in report.findings}


def test_excluded_pointer_passes_and_is_not_read(root: Path) -> None:
    tb.write(root, POINTER, f"Contains {tb.private_address()} on purpose.\n")
    exclude_locally(root, POINTER)

    assert run(root).findings == []


def test_directory_that_is_no_checkout_has_no_local_only_finding(tmp_path: Path) -> None:
    root = tb.build_valid_tree(tmp_path / "plain")
    tb.write(root, POINTER, "Pointer.\n")

    assert "local-only" not in {finding.check for finding in run(root).findings}
