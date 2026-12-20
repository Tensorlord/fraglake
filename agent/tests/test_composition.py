"""Wiring-equivalence tests for the composition root.

These tests assert that ``composition.build_executor`` / ``build_planner`` /
``metric_query_safety_error`` reproduce the exact wiring each surface (API,
CLI, MCP, eval runner) previously hand-rolled -- with ONE deliberate,
documented exception: the MCP surface previously never wired a result cache
into its default executor, and now (via the shared composition root) it does.
That gain is asserted explicitly, not silently absorbed.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from cs2_analytics_agent import composition
from cs2_analytics_agent.planner import MetricPlanner
from cs2_analytics_agent.provider_metadata_cache import (
    get_provider_metadata_cache,
    reset_provider_metadata_cache,
)
from cs2_analytics_agent.result_cache import ResultCache
from cs2_analytics_agent.scoped_context_cache import (
    get_scoped_context_cache,
    reset_scoped_context_cache,
)
from cs2_analytics_agent.settings import CacheSettings, Settings
from cs2_metric_compiler.compiled_query_cache import (
    get_compiled_query_cache,
    reset_compiled_query_cache,
)
from cs2_metric_compiler.compiler import CompiledMetricQuery
from cs2_metric_contracts.contracts import (
    CacheLayer,
    CacheStatus,
    Dimension,
    MetricQuery,
    MetricResult,
    QueryDialect,
    QueryEngineMetadata,
    RedactedError,
    ResultSummary,
    SafetyClassification,
    TimeWindow,
)
from cs2_semantic_registry import get_registry


class FakeExecutor:
    """Minimal MetricResultExecutor double; never touches a real query engine."""

    def __init__(self) -> None:
        self.compiled_queries: list[CompiledMetricQuery] = []

    def execute(self, compiled: CompiledMetricQuery) -> MetricResult:
        self.compiled_queries.append(compiled)
        return MetricResult(
            metric_query_id=compiled.compiled_query.metric_query_id,
            rows=[{"player": "Vexa", "value": 1}],
            result_summary=ResultSummary(
                row_count=1,
                top_rows_summary=[{"player": "Vexa", "value": 1}],
                result_hash="hash",
                truncated=False,
            ),
            metric_provenance=compiled.metric_provenance,
            caveats=compiled.metric_provenance.caveats,
            validation_status="validated",
            sql_hash=compiled.compiled_query.sql_hash,
            query_engine_metadata=QueryEngineMetadata(
                engine="mocked_query_engine",
                engine_version="test-v1",
                query_id="test-query",
                dialect=QueryDialect.TRINO,
                elapsed_ms=1,
                rows_returned=1,
            ),
        )


def _metric_query(
    *, safety_classification: SafetyClassification = SafetyClassification.SAFE_METRIC_QUERY
) -> MetricQuery:
    registry = get_registry()
    metric_ids = ["player.opening_success_rate"]
    return MetricQuery(
        metric_ids=metric_ids,
        metric_versions={
            metric_id: registry.get_metric(metric_id, include_staged=True).version
            for metric_id in metric_ids
        },
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=5,
        registry_checksum=registry.checksum,
        safety_classification=safety_classification,
    )


# ---------------------------------------------------------------------------
# build_executor: canonical (API-form) executor wiring
# ---------------------------------------------------------------------------


def test_build_executor_wires_result_cache_when_cache_enabled() -> None:
    """AC: canonical executor = API form (result_cache + environment threaded)."""
    settings = Settings(
        environment="staging",
        cache=CacheSettings(enabled=True, result_ttl_seconds=300),
    )

    executor = composition.build_executor(settings)

    assert isinstance(executor, composition.LazyQueryEngineExecutor)
    assert executor._result_cache is not None
    assert isinstance(executor._result_cache, ResultCache)
    assert executor._environment == "staging"


def test_build_executor_omits_result_cache_when_cache_disabled() -> None:
    settings = Settings(cache=CacheSettings(enabled=False))

    executor = composition.build_executor(settings)

    assert isinstance(executor, composition.LazyQueryEngineExecutor)
    assert executor._result_cache is None


def test_build_executor_threads_health_diagnostic_cap_from_observability_settings() -> None:
    from cs2_analytics_agent.settings import ObservabilitySettings

    settings = Settings(observability=ObservabilitySettings(health_diagnostic_max_len=77))

    executor = composition.build_executor(settings)

    assert isinstance(executor, composition.LazyQueryEngineExecutor)
    assert executor._health_diagnostic_max_len == 77


def test_build_executor_prefers_explicitly_supplied_result_cache() -> None:
    settings = Settings(cache=CacheSettings(enabled=True, result_ttl_seconds=300))
    override_cache = ResultCache(ttl_seconds=1, max_entries=1)

    executor = composition.build_executor(settings, result_cache=override_cache)

    assert isinstance(executor, composition.LazyQueryEngineExecutor)
    assert executor._result_cache is override_cache


# ---------------------------------------------------------------------------
# build_planner: matches pre-refactor per-surface construction
# ---------------------------------------------------------------------------


def test_build_planner_defaults_match_previous_hand_rolled_construction() -> None:
    """Equivalent to the pre-refactor api.py/cli.py `_build_planner` bodies."""
    settings = Settings()
    executor = FakeExecutor()

    planner = composition.build_planner(settings, executor)

    assert isinstance(planner, MetricPlanner)
    assert planner.executor is executor
    assert planner.provider_settings is settings.provider
    expected_staged = settings.semantic_registry.include_staged_metrics
    assert planner.include_staged_metrics == expected_staged
    assert planner.compiler.dialect == settings.query_engine.dialect
    assert planner.compiler.include_staged_metrics == expected_staged


def test_build_planner_honors_planner_factory_override() -> None:
    settings = Settings()
    executor = FakeExecutor()
    captured: list[tuple[Settings, Any]] = []

    def factory(settings_arg: Settings, executor_arg: Any) -> MetricPlanner:
        captured.append((settings_arg, executor_arg))
        return MetricPlanner(provider_settings=settings_arg.provider, executor=executor_arg)

    planner = composition.build_planner(settings, executor, planner_factory=factory)

    assert captured == [(settings, executor)]
    assert planner.executor is executor


def test_build_planner_include_staged_metrics_override_takes_precedence() -> None:
    """Needed by evals.runner.run_eval_suite: always exercise staged metrics."""
    settings = Settings()  # semantic_registry.include_staged_metrics defaults to False
    executor = FakeExecutor()

    planner = composition.build_planner(settings, executor, include_staged_metrics=True)

    assert planner.include_staged_metrics is True
    assert planner.compiler.include_staged_metrics is True


# ---------------------------------------------------------------------------
# metric_query_safety_error: dedup of api.py/mcp.py verbatim duplicate
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("classification", "expected_kind"),
    [
        (SafetyClassification.SAFE_METRIC_QUERY, None),
        (SafetyClassification.UNSAFE, "unsafe_request"),
        (SafetyClassification.NEEDS_CLARIFICATION, "clarification_required"),
        (SafetyClassification.UNCLASSIFIED, "unsupported_metric"),
        (SafetyClassification.UNSUPPORTED, "unsupported_metric"),
    ],
)
def test_metric_query_safety_error_matches_previous_duplicated_logic(
    classification: SafetyClassification, expected_kind: str | None
) -> None:
    query = _metric_query(safety_classification=classification)

    error = composition.metric_query_safety_error(query)

    if expected_kind is None:
        assert error is None
    else:
        assert isinstance(error, RedactedError)
        assert error.kind == expected_kind


# ---------------------------------------------------------------------------
# reconfigure_caches: orphaned max_entries settings + reconfigure hook
# ---------------------------------------------------------------------------


def test_reconfigure_caches_applies_custom_max_entries_to_all_three_singletons() -> None:
    cache_settings = CacheSettings(
        compiled_query_max_entries=7,
        scoped_context_max_entries=9,
        provider_metadata_max_entries=3,
    )

    composition.reconfigure_caches(cache_settings)

    try:
        assert get_compiled_query_cache().max_entries == 7
        assert get_scoped_context_cache().max_entries == 9
        assert get_provider_metadata_cache().max_entries == 3
    finally:
        # Restore process-wide defaults so other tests are unaffected.
        composition.reconfigure_caches(CacheSettings())


def test_reconfigure_caches_survives_clear_only_reset_fixtures() -> None:
    """The reconfigured cap must NOT be undone by the clear()-only autouse fixtures."""
    cache_settings = CacheSettings(compiled_query_max_entries=11)
    composition.reconfigure_caches(cache_settings)
    try:
        assert get_compiled_query_cache().max_entries == 11
        # Simulate what tests/conftest.py's autouse fixture does: clear() only.
        reset_compiled_query_cache()
        reset_scoped_context_cache()
        reset_provider_metadata_cache()
        assert get_compiled_query_cache().max_entries == 11
    finally:
        composition.reconfigure_caches(CacheSettings())


# ---------------------------------------------------------------------------
# Compiled-query + scoped-context caches wired at the composition
# root, shipped disabled (per-layer TTL defaults are 0 -- R8)
# ---------------------------------------------------------------------------


def _enabled_cache_settings() -> CacheSettings:
    """CacheSettings with both newly wired layers explicitly enabled."""
    return CacheSettings(
        compiled_query_ttl_seconds=3600,
        scoped_context_ttl_seconds=3600,
    )


def test_build_planner_wires_cache_settings_into_compiler_and_planner() -> None:
    """AC1: both caches are reachable from the composition-root-built planner."""
    settings = Settings()

    planner = composition.build_planner(settings, FakeExecutor())

    assert planner.cache_settings is settings.cache
    assert planner.compiler._cache_settings is settings.cache


def test_direct_planner_fallback_compiler_receives_cache_settings() -> None:
    """R1 nit guard: the ``compiler or MetricSqlCompiler(...)`` fallback path.

    Every other wiring test passes an explicit compiler, so a regression
    dropping ``cache_settings`` from the fallback construction would go
    green. Construct a MetricPlanner WITHOUT an explicit compiler and assert
    the internally-constructed fallback compiler got the same settings.
    """
    cache_settings = _enabled_cache_settings()

    planner = MetricPlanner(cache_settings=cache_settings, executor=FakeExecutor())

    assert planner.cache_settings is cache_settings
    assert planner.compiler._cache_settings is cache_settings


def test_build_planner_default_settings_ship_both_caches_disabled() -> None:
    """AC3 + R8 regression guard: default settings -> DISABLED, no entries.

    Previously the caches were unreachable (no cache_settings threaded,
    compile() returned a None meta on the legacy path). After wiring, the
    observable contract is: DISABLED status on every call, zero cache entries
    created, and the compiled output byte-identical across calls -- i.e. no
    behaviour change beyond the now-present DISABLED metadata.
    """
    settings = Settings()
    planner = composition.build_planner(settings, FakeExecutor())

    compiled1, meta1 = planner.compiler.compile(_metric_query())
    compiled2, meta2 = planner.compiler.compile(_metric_query())

    assert meta1 is not None and meta1.layer == CacheLayer.COMPILED_QUERY
    assert meta2 is not None and meta2.layer == CacheLayer.COMPILED_QUERY
    assert meta1.status == CacheStatus.DISABLED
    assert meta2.status == CacheStatus.DISABLED
    # Byte-identical output across calls (no cache involvement either way).
    assert (
        compiled1.compiled_query.internal_sql.get_secret_value()
        == compiled2.compiled_query.internal_sql.get_secret_value()
    )

    _, scoped_meta1 = planner.context_selector.select(
        "opening success rate",
        registry=planner.registry,
        cache_settings=planner.cache_settings,
    )
    _, scoped_meta2 = planner.context_selector.select(
        "opening success rate",
        registry=planner.registry,
        cache_settings=planner.cache_settings,
    )

    assert scoped_meta1 is not None and scoped_meta1.layer == CacheLayer.SCOPED_CONTEXT
    assert scoped_meta2 is not None
    assert scoped_meta1.status == CacheStatus.DISABLED
    assert scoped_meta2.status == CacheStatus.DISABLED

    # No entries were created on either layer.
    assert get_compiled_query_cache().size() == 0
    assert get_scoped_context_cache().size() == 0


def test_build_planner_enabled_cache_second_compile_is_hit_with_age() -> None:
    """AC2: with caching enabled, the second identical compile is a HIT with age."""
    settings = Settings(cache=_enabled_cache_settings())
    planner = composition.build_planner(settings, FakeExecutor())

    _, miss_meta = planner.compiler.compile(_metric_query())
    assert miss_meta is not None and miss_meta.status == CacheStatus.MISS

    _, hit_meta = planner.compiler.compile(_metric_query())
    assert hit_meta is not None and hit_meta.status == CacheStatus.HIT
    assert hit_meta.cache_age_seconds is not None
    assert hit_meta.cache_age_seconds >= 0

    _, scoped_miss = planner.context_selector.select(
        "opening success rate",
        registry=planner.registry,
        cache_settings=planner.cache_settings,
    )
    assert scoped_miss is not None and scoped_miss.status == CacheStatus.MISS

    _, scoped_hit = planner.context_selector.select(
        "opening success rate",
        registry=planner.registry,
        cache_settings=planner.cache_settings,
    )
    assert scoped_hit is not None and scoped_hit.status == CacheStatus.HIT
    assert scoped_hit.cache_age_seconds is not None
    assert scoped_hit.cache_age_seconds >= 0


def test_compiled_cache_hit_refreshes_metric_query_id() -> None:
    """AC4 negative control: a HIT must not serve a stale metric_query_id.

    Two HITs for the same query shape must carry the CURRENT request's
    query_id each time -- if the refresh-on-HIT were dropped, both hits would
    serve the first (stored) request's id and this test fails.
    """
    settings = Settings(cache=_enabled_cache_settings())
    planner = composition.build_planner(settings, FakeExecutor())

    query1 = _metric_query()
    planner.compiler.compile(query1)  # MISS -- stores the entry under query1's id

    query2 = _metric_query()
    hit2, hit2_meta = planner.compiler.compile(query2)
    query3 = _metric_query()
    hit3, hit3_meta = planner.compiler.compile(query3)

    assert hit2_meta is not None and hit2_meta.status == CacheStatus.HIT
    assert hit3_meta is not None and hit3_meta.status == CacheStatus.HIT

    hit2_id = hit2.compiled_query.metric_query_id
    hit3_id = hit3.compiled_query.metric_query_id
    # Each HIT serves the CURRENT request's id ...
    assert hit2_id == query2.query_id
    assert hit3_id == query3.query_id
    # ... so two hits produce two different ids, and neither is the stale
    # id of the request that populated the cache.
    assert hit2_id != hit3_id
    assert query1.query_id not in (hit2_id, hit3_id)
    # The metadata twin is refreshed too (audit attribution uses both).
    assert hit2.metadata.metric_query_id == query2.query_id
    assert hit3.metadata.metric_query_id == query3.query_id
