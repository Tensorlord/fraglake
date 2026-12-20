"""The guard on this repository's own tree, the acceptance of its main branch."""

from __future__ import annotations

import pytest

from public_tree_guard import allowlist as allowlist_module
from public_tree_guard import guard, registry_pin
from public_tree_guard.tests.conftest import REPO_ROOT


def shipped_allowlist() -> allowlist_module.AllowList:
    return allowlist_module.load(allowlist_module.ALLOWLIST_FILE, set(guard.ALLOWLISTABLE_CHECKS))


def test_repository_tree_passes_the_text_and_structure_checks() -> None:
    report = guard.run(REPO_ROOT, shipped_allowlist(), skip=["secrets", "registry-pin"])

    assert [finding.render() for finding in report.findings] == []


def test_repository_registry_pin_matches_the_registry() -> None:
    pytest.importorskip("pydantic")
    pytest.importorskip("yaml")

    assert registry_pin.check(REPO_ROOT) == []
