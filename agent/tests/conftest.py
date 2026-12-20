"""Shared pytest fixtures for the cs2-analytics-agent test suite.

autouse_reset_registry_cache
    Resets the module-level SemanticMetricRegistry singleton before every test
    so that tests that monkeypatch DEFAULT_METRICS or REGISTRY_VERSION always
    get a freshly-built registry and never see a stale cached instance.

    This fixture has no observable side-effect on tests that do NOT patch the
    catalog: get_registry() will simply rebuild once (MISS) on first call and
    then serve the cached instance for subsequent calls within the same test.

_reset_health_cache_between_tests
    Resets the module-level HealthCache singleton before every test so that
    tests that exercise the HEALTH_CONTRACT cache layer do not see stale
    results from prior tests.

    This fixture has no observable side-effect on tests that do not exercise
    the health cache path.

_reset_scoped_context_cache_between_tests
    Resets the module-level ScopedContextCache singleton before every test so
    that tests that exercise the SCOPED_CONTEXT cache layer do not see stale
    results from prior tests.

    This fixture has no observable side-effect on tests that do not exercise
    the scoped-context cache path.

_reset_provider_metadata_cache_between_tests
    Resets the module-level ProviderMetadataCache singleton before every test
    so that tests that exercise the PROVIDER_METADATA cache layer do not see
    stale results from prior tests.

    This fixture has no observable side-effect on tests that do not exercise
    the provider-metadata cache path.

_reset_compiled_query_cache_between_tests
    Resets the module-level CompiledQueryCache singleton before every test so
    that tests that exercise the COMPILED_QUERY cache layer do not see stale
    results from prior tests.

    This fixture has no observable side-effect on tests that do not exercise
    the compiled-query cache path.

IMPORTANT: Cache max_entries are construction-time-only singletons that are NOT
reset by the clear() calls in these fixtures. They are designed to survive
test-to-test and can only be reconfigured via composition.reconfigure_caches().
Tests that set custom max_entries via Settings(cache=CacheSettings(...)) MUST
restore defaults in a finally block to avoid leaking cap changes to later tests.
See test_composition.py for the pattern.
"""

from __future__ import annotations

import pytest

from cs2_analytics_agent.health_cache import reset_health_cache
from cs2_analytics_agent.provider_metadata_cache import reset_provider_metadata_cache
from cs2_analytics_agent.scoped_context_cache import reset_scoped_context_cache
from cs2_metric_compiler.compiled_query_cache import reset_compiled_query_cache
from cs2_semantic_registry import reset_registry_cache


@pytest.fixture(autouse=True)
def _reset_registry_cache_between_tests() -> None:
    """Ensure a clean registry cache state at the start of every test."""
    reset_registry_cache()


@pytest.fixture(autouse=True)
def _reset_health_cache_between_tests() -> None:
    """Ensure a clean health cache state at the start of every test."""
    reset_health_cache()


@pytest.fixture(autouse=True)
def _reset_scoped_context_cache_between_tests() -> None:
    """Ensure a clean scoped-context cache state at the start of every test."""
    reset_scoped_context_cache()


@pytest.fixture(autouse=True)
def _reset_provider_metadata_cache_between_tests() -> None:
    """Ensure a clean provider-metadata cache state at the start of every test."""
    reset_provider_metadata_cache()


@pytest.fixture(autouse=True)
def _reset_compiled_query_cache_between_tests() -> None:
    """Ensure a clean compiled-query cache state at the start of every test."""
    reset_compiled_query_cache()
