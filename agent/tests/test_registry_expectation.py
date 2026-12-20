"""Tests for L4's registry-drift boot tripwire.

The parity test pins the committed expectation to L2's real lock file (the
same property the CI lockfile gate checks); the mismatch tests prove the
assertion fails closed AT BOOT (via the composition choke point every
governed surface calls), naming both the expected and installed values.
"""

from __future__ import annotations

import importlib.metadata
from pathlib import Path

import pytest
from scripts.release import release_lib

import cs2_semantic_registry
from cs2_analytics_agent import (
    _registry_expectation as expectation,
    composition,
    registry_expectation,
)
from cs2_analytics_agent.settings import RetrievalSettings
from cs2_semantic_registry import catalog as l2_catalog

AGENT_ROOT = Path(__file__).resolve().parents[1]


def test_committed_expectation_matches_l2s_shipped_lock() -> None:
    """Parity: L4's committed expectation IS L2's current registry.lock.json."""
    payload = release_lib.load_registry_lock_payload(AGENT_ROOT)
    assert payload["registry_version"] == expectation.EXPECTED_REGISTRY_VERSION
    assert payload["checksum"] == expectation.EXPECTED_REGISTRY_LOCK_CHECKSUM
    # And it agrees with what the installed L2 loaded at import time.
    installed = l2_catalog.REGISTRY_LOCK
    assert installed.registry_version == expectation.EXPECTED_REGISTRY_VERSION
    assert installed.checksum == expectation.EXPECTED_REGISTRY_LOCK_CHECKSUM


def test_boot_assertion_passes_against_installed_l2() -> None:
    registry_expectation.assert_installed_registry_matches_expectation()


def test_boot_assertion_fires_on_checksum_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        expectation,
        "EXPECTED_REGISTRY_LOCK_CHECKSUM",
        "0" * 64,
    )
    with pytest.raises(RuntimeError, match="mismatched wheel set"):
        registry_expectation.assert_installed_registry_matches_expectation()


def test_boot_assertion_fires_on_version_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(expectation, "EXPECTED_REGISTRY_VERSION", "1999.01.v1")
    with pytest.raises(RuntimeError, match="mismatched wheel set"):
        registry_expectation.assert_installed_registry_matches_expectation()


def test_boot_assertion_reads_lock_at_call_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """A swapped-in L2 lock (the drift case) is seen, not a stale from-import."""
    drifted = l2_catalog.RegistryLock(
        registry_version=expectation.EXPECTED_REGISTRY_VERSION,
        checksum="f" * 64,
        metric_count=l2_catalog.REGISTRY_LOCK.metric_count,
        accepted_count=l2_catalog.REGISTRY_LOCK.accepted_count,
    )
    monkeypatch.setattr(l2_catalog, "REGISTRY_LOCK", drifted)
    with pytest.raises(RuntimeError, match="mismatched wheel set"):
        registry_expectation.assert_installed_registry_matches_expectation()


def test_assertion_is_wired_into_the_composition_boot_choke_point(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC7: the failure fires at BOOT (configure_registry_from_settings, which
    create_app / CLI / MCP all call before serving), not at first query."""
    monkeypatch.setattr(expectation, "EXPECTED_REGISTRY_LOCK_CHECKSUM", "0" * 64)
    with pytest.raises(RuntimeError, match="mismatched wheel set"):
        composition.configure_registry_from_settings(RetrievalSettings())


def test_error_message_names_expected_and_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(expectation, "EXPECTED_REGISTRY_LOCK_CHECKSUM", "0" * 64)
    with pytest.raises(RuntimeError) as excinfo:
        registry_expectation.assert_installed_registry_matches_expectation()
    message = str(excinfo.value)
    assert "0" * 64 in message  # the expectation L4 carries
    assert l2_catalog.REGISTRY_LOCK.checksum in message  # what is actually installed


def test_boot_assertion_is_content_level_by_design(monkeypatch: pytest.MonkeyPatch) -> None:
    """The tripwire is CONTENT-level BY DECISION, not version-level.

    It compares the installed L2's registry.lock.json (registry_version +
    content checksum) and deliberately does NOT consult the L2 wheel's
    distribution version (``cs2_semantic_registry.__version__``). This test
    pins that boundary: a wrong distribution version with identical lock
    content must NOT fire, because the registry content is what queries run
    against, while the wheel version is already pinned at install time (L4's
    ``==`` requirement, the one-commit Dockerfile build, the no-clobber
    publish guard). Rationale: docs/deployment/release_pipeline.md (gate 3 in
    §4, and §9). If you WANT a version-level assertion here, revisit that
    decision first instead of "fixing" this test.
    """
    wrong_version = "0.0.0+deliberately-wrong"
    monkeypatch.setattr(cs2_semantic_registry, "__version__", wrong_version)
    # Also poison the importlib.metadata path, so a future version-level
    # check via importlib.metadata.version("cs2-semantic-registry") could not
    # bypass the pin and leave this test green.
    real_version = importlib.metadata.version

    def fake_version(distribution_name: str) -> str:
        if distribution_name == "cs2-semantic-registry":
            return wrong_version
        return real_version(distribution_name)

    monkeypatch.setattr(importlib.metadata, "version", fake_version)
    registry_expectation.assert_installed_registry_matches_expectation()  # must not raise
