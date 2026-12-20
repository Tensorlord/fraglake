"""The registry pin check runs only where the registry packages are; missing dependencies are an error."""

from __future__ import annotations

from pathlib import Path

import pytest

from public_tree_guard import guard, registry_pin
from public_tree_guard.tests import tree_builder as tb


@pytest.fixture
def root(tmp_path: Path) -> Path:
    root = tb.build_valid_tree(tmp_path / "tree")
    for source in registry_pin.PACKAGE_SOURCES:
        (root / source).mkdir(parents=True)
    return root


def run(root: Path, runner) -> guard.Report:
    return guard.run(
        root,
        tb.empty_allowlist(),
        secrets_runner=lambda _root: tb.NO_SECRETS_REPORT,
        registry_runner=runner,
    )


def test_matching_pin_passes(root: Path) -> None:
    assert run(root, lambda _root: 0).findings == []


def test_mismatching_pin_fails(root: Path) -> None:
    report = run(root, lambda _root: 1)

    assert [(f.check, f.line) for f in report.findings] == [("registry-pin", 0)]


def test_missing_dependencies_are_an_error_not_a_finding(root: Path) -> None:
    with pytest.raises(registry_pin.RegistryCheckError):
        run(root, lambda _root: registry_pin.EXIT_DEPENDENCIES_MISSING)


def test_tree_without_the_registry_packages_is_not_checked(tmp_path: Path) -> None:
    root = tb.build_valid_tree(tmp_path / "tree")

    def never(_root: Path) -> int:
        raise AssertionError("the loader must not run")

    assert run(root, never).findings == []
