"""Tests for the COMPILED_QUERY cache layer.

Acceptance criteria covered
---------------------------
AC1  New compiled-query cache implements CacheLayer.COMPILED_QUERY with TTL +
     LRU + deep-copy isolation, mirroring scoped_context_cache.py conventions.
AC2  Key = (metric_ids_hash, versions_hash, dialect, registry_checksum,
     query_inputs_hash).  A registry_checksum change yields a MISS (never a
     stale HIT).  Key is built BEFORE _render_sql (pre-compile keying).
AC3  Injected into MetricSqlCompiler so MetricSqlCompiler.compile() consults
     the cache; a HIT returns the cached CompiledMetricQuery and skips the
     expensive compile work.
AC4  Emits HIT/MISS via CacheMetadata (layer=COMPILED_QUERY).
     CacheMetadata does NOT contain raw SQL (cache_key_hash = abbreviated hash).
AC5  Honors cache.enabled=false (no caching, reports DISABLED) and
     compiled_query_ttl_seconds<=0 (disabled).
AC6  New targeted tests pass (modeled on test_scoped_context_cache.py).
AC7  Never-raise: cache failures degrade to MISS, never propagate.
AC8  Autouse reset fixture prevents cross-test pollution.
AC9  Only successful compilations are cached (no negative caching).
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from threading import Barrier
from typing import Any

import pytest

import cs2_metric_compiler.compiled_query_cache as _cq_module
from cs2_analytics_agent.settings import CacheSettings
from cs2_metric_compiler.compiled_query_cache import (
    CompiledQueryCache,
    build_compiled_query_cache_key,
    get_compiled_query_cache,
)
from cs2_metric_compiler.compiler import CompiledMetricQuery, MetricSqlCompiler
from cs2_metric_compiler.validator import MetricValidationError
from cs2_metric_contracts.contracts import (
    CacheLayer,
    CacheStatus,
    Dimension,
    MetricFilter,
    MetricQuery,
    QueryDialect,
    SafetyClassification,
    TimeWindow,
)
from cs2_semantic_registry import get_registry

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _settings(
    ttl: int = 86400,
    cache_enabled: bool = True,
) -> CacheSettings:
    return CacheSettings(compiled_query_ttl_seconds=ttl, enabled=cache_enabled)


def _make_query(
    metric_id: str = "player.opening_success_rate",
    *,
    grain: str = "player_match",
    filters: list[MetricFilter] | None = None,
) -> MetricQuery:
    registry = get_registry()
    return MetricQuery(
        metric_ids=[metric_id],
        metric_versions={metric_id: "1"},
        dimensions=[Dimension(name="player")],
        filters=filters or [],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain=grain,
        limit=100,
        registry_checksum=registry.checksum,
        # Governed-query fixture — classify SAFE explicitly (the contract
        # default is now fail-closed UNCLASSIFIED).
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )


def _make_compiler(settings: CacheSettings | None = None) -> MetricSqlCompiler:
    return MetricSqlCompiler(
        dialect=QueryDialect.TRINO,
        cache_settings=settings,
    )


def _compile_with_settings(
    settings: CacheSettings,
    query: MetricQuery | None = None,
) -> tuple[CompiledMetricQuery, Any]:
    """Compile a query with caching enabled and return (result, meta)."""
    if query is None:
        query = _make_query()
    compiler = _make_compiler(settings)
    return compiler.compile(query)


# ---------------------------------------------------------------------------
# AC1: Unit tests for CompiledQueryCache class
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheUnit:
    """Direct unit tests for the CompiledQueryCache class (AC1)."""

    def _make_entry(self) -> CompiledMetricQuery:
        """Build a real CompiledMetricQuery for use as a cache value."""
        result, _ = _make_compiler().compile(_make_query())
        return result

    def test_get_miss_on_empty_cache(self) -> None:
        cache = CompiledQueryCache()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        assert cache.get(key, ttl_seconds=86400) is None

    def test_set_then_get_returns_copy(self) -> None:
        """AC1: set then get returns a deep copy, not the same object."""
        cache = CompiledQueryCache()
        entry = self._make_entry()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        cache.set(key, entry)
        hit = cache.get(key, ttl_seconds=86400)
        assert hit is not None
        assert hit is not entry  # deep copy

    def test_ttl_zero_returns_none(self) -> None:
        """ttl_seconds=0 in get() -> always returns None (disabled)."""
        cache = CompiledQueryCache()
        entry = self._make_entry()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        cache.set(key, entry)
        assert cache.get(key, ttl_seconds=0) is None

    def test_expiry_evicts_entry(self) -> None:
        """Entry expired (stored_at backdated) -> get returns None (AC1 TTL)."""
        cache = CompiledQueryCache()
        entry = self._make_entry()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        cache.set(key, entry)
        with cache._lock:
            cache._store[key].stored_at = time.monotonic() - 20.0
        assert cache.get(key, ttl_seconds=10) is None

    def test_lru_eviction_when_at_capacity(self) -> None:
        """AC1: When max_entries reached, LRU entry is evicted."""
        cache = CompiledQueryCache(max_entries=3)
        registry = get_registry()
        # Build 4 different queries -> 4 different keys.
        queries = [
            _make_query(grain=f"grain_{i}")
            for i in range(4)
        ]
        keys = [
            build_compiled_query_cache_key(
                q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
            )
            for q in queries
        ]
        entry = self._make_entry()
        # Fill to capacity.
        for i in range(3):
            cache.set(keys[i], entry)
        # Access key[0] to make it most-recently used (LRU is now key[1]).
        cache.get(keys[0], ttl_seconds=86400)
        # Insert key[3]: capacity exceeded -> LRU (key[1]) should be evicted.
        cache.set(keys[3], entry)
        assert cache.get(keys[1], ttl_seconds=86400) is None
        assert cache.get(keys[0], ttl_seconds=86400) is not None
        assert cache.get(keys[3], ttl_seconds=86400) is not None

    def test_max_entries_validation(self) -> None:
        """max_entries < 1 -> ValueError."""
        with pytest.raises(ValueError, match="max_entries"):
            CompiledQueryCache(max_entries=0)

    def test_age_seconds_returns_float(self) -> None:
        """age_seconds returns a non-None float for a fresh entry."""
        cache = CompiledQueryCache()
        entry = self._make_entry()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        cache.set(key, entry)
        age = cache.age_seconds(key, ttl_seconds=86400)
        assert age is not None
        assert age >= 0.0

    def test_age_seconds_none_for_expired(self) -> None:
        cache = CompiledQueryCache()
        entry = self._make_entry()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        cache.set(key, entry)
        with cache._lock:
            cache._store[key].stored_at = time.monotonic() - 10.0
        assert cache.age_seconds(key, ttl_seconds=5) is None

    def test_age_seconds_none_for_ttl_zero(self) -> None:
        """age_seconds with ttl_seconds=0 returns None (disabled)."""
        cache = CompiledQueryCache()
        entry = self._make_entry()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        cache.set(key, entry)
        assert cache.age_seconds(key, ttl_seconds=0) is None

    def test_clear_removes_all_entries(self) -> None:
        cache = CompiledQueryCache()
        entry = self._make_entry()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        cache.set(key, entry)
        cache.clear()
        assert cache.get(key, ttl_seconds=86400) is None
        assert cache.size() == 0

    def test_size_reflects_entry_count(self) -> None:
        cache = CompiledQueryCache()
        assert cache.size() == 0
        registry = get_registry()
        entry = self._make_entry()
        key1 = build_compiled_query_cache_key(
            _make_query(grain="g1"),
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
        )
        key2 = build_compiled_query_cache_key(
            _make_query(grain="g2"),
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
        )
        cache.set(key1, entry)
        assert cache.size() == 1
        cache.set(key2, entry)
        assert cache.size() == 2

    def test_no_ttl_property_on_instance(self) -> None:
        """CompiledQueryCache singleton has no ttl_seconds attribute (stateless TTL)."""
        cache = CompiledQueryCache()
        assert not hasattr(cache, "ttl_seconds"), (
            "ttl_seconds must NOT be on the instance; it is supplied per-call"
        )


# ---------------------------------------------------------------------------
# AC2: Key composition and checksum invalidation
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheKeyComposition:
    """AC2: Key correctness — different checksum or query always yields a different key."""

    def test_key_is_a_tuple_of_strings(self) -> None:
        """Assert the key SHAPE invariant (a tuple of plain
        strings), not a hardcoded element count -- the element count is an
        implementation detail that legitimately grows (e.g. when
        compiler_checksum was appended) whenever a new cache-invalidation dimension is
        consciously added."""
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        assert isinstance(key, tuple)
        assert all(isinstance(part, str) for part in key)

    def test_different_checksum_yields_different_key(self) -> None:
        q = _make_query()
        key_a = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum="chk001"
        )
        key_b = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum="chk002"
        )
        assert key_a != key_b

    def test_different_dialect_yields_different_key(self) -> None:
        q = _make_query()
        registry = get_registry()
        key_a = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        key_b = build_compiled_query_cache_key(
            q, dialect=QueryDialect.DUCKDB, registry_checksum=registry.checksum
        )
        assert key_a != key_b

    def test_different_metric_ids_yield_different_key(self) -> None:
        registry = get_registry()
        q_a = _make_query("player.opening_success_rate")
        q_b = _make_query("player.sniper_opening_pick_rate")
        key_a = build_compiled_query_cache_key(
            q_a, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        key_b = build_compiled_query_cache_key(
            q_b, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        assert key_a != key_b

    def test_different_time_window_yields_different_key(self) -> None:
        registry = get_registry()
        q_a = MetricQuery(
            metric_ids=["player.opening_success_rate"],
            metric_versions={"player.opening_success_rate": "1"},
            dimensions=[],
            filters=[],
            time_window=TimeWindow(start=date(2026, 1, 1), end=date(2026, 1, 31)),
            grain="player_match",
            limit=100,
            registry_checksum=registry.checksum,
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )
        q_b = MetricQuery(
            metric_ids=["player.opening_success_rate"],
            metric_versions={"player.opening_success_rate": "1"},
            dimensions=[],
            filters=[],
            time_window=TimeWindow(start=date(2026, 2, 1), end=date(2026, 2, 28)),
            grain="player_match",
            limit=100,
            registry_checksum=registry.checksum,
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )
        key_a = build_compiled_query_cache_key(
            q_a, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        key_b = build_compiled_query_cache_key(
            q_b, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        assert key_a != key_b

    def test_checksum_change_yields_miss_not_stale_hit(self) -> None:
        """AC2: A registry_checksum change must produce a MISS (different key)."""
        cache = CompiledQueryCache()
        q = _make_query()
        result, _ = _make_compiler().compile(q)
        key_v1 = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum="checksum_v1"
        )
        cache.set(key_v1, result)

        key_v2 = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum="checksum_v2"
        )
        assert cache.get(key_v2, ttl_seconds=86400) is None

    def test_key_contains_no_raw_sql(self) -> None:
        """AC4: Key is a tuple of hashes/dialect strings — no raw SQL fragments."""
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        key_str = str(key)
        # No SQL keywords should appear in the key.
        assert "SELECT" not in key_str
        assert "FROM" not in key_str
        assert "WHERE" not in key_str

    def test_key_first_component_is_sha256_hex(self) -> None:
        """The metric_ids_hash component is a 64-char lowercase hex SHA-256."""
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        assert len(key[0]) == 64
        assert all(c in "0123456789abcdef" for c in key[0])

    def test_same_query_same_key_deterministic(self) -> None:
        """Same query + dialect + checksum always yields the same key."""
        q = _make_query()
        key1 = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum="chk001"
        )
        key2 = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum="chk001"
        )
        assert key1 == key2


# ---------------------------------------------------------------------------
# AC3: MetricSqlCompiler.compile() integration — HIT skips _render_sql
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheCompilerIntegration:
    """AC3: Cache is wired into MetricSqlCompiler.compile(); HIT skips compile work."""

    def test_compile_returns_tuple_with_settings(self) -> None:
        """compile() returns (CompiledMetricQuery, CacheMetadata) when cache_settings given."""
        settings = _settings()
        result, meta = _compile_with_settings(settings)
        assert isinstance(result, CompiledMetricQuery)
        assert meta is not None

    def test_compile_returns_tuple_without_settings(self) -> None:
        """compile() returns (CompiledMetricQuery, None) when no cache_settings (legacy)."""
        compiler = _make_compiler(settings=None)
        result, meta = compiler.compile(_make_query())
        assert isinstance(result, CompiledMetricQuery)
        assert meta is None

    def test_first_call_is_miss(self) -> None:
        """AC4: First call -> MISS."""
        settings = _settings()
        _, meta = _compile_with_settings(settings)
        assert meta is not None
        assert meta.layer == CacheLayer.COMPILED_QUERY
        assert meta.status == CacheStatus.MISS

    def test_second_call_within_ttl_is_hit(self) -> None:
        """AC3 + AC4: Second call within TTL -> HIT; the compile result is cached."""
        settings = _settings()
        q = _make_query()
        compiler = _make_compiler(settings)
        result1, meta1 = compiler.compile(q)
        assert meta1 is not None and meta1.status == CacheStatus.MISS

        result2, meta2 = compiler.compile(q)
        assert meta2 is not None
        assert meta2.layer == CacheLayer.COMPILED_QUERY
        assert meta2.status == CacheStatus.HIT
        # HIT must return an equivalent compiled query.
        assert result2.compiled_query.sql_hash == result1.compiled_query.sql_hash

    def test_hit_metadata_has_key_hash(self) -> None:
        """HIT CacheMetadata.cache_key_hash is present and abbreviated (no raw SQL)."""
        settings = _settings()
        q = _make_query()
        compiler = _make_compiler(settings)
        compiler.compile(q)
        _, meta2 = compiler.compile(q)
        assert meta2 is not None
        assert meta2.status == CacheStatus.HIT
        assert meta2.cache_key_hash is not None
        # cache_key_hash is abbreviated (first 16 chars of metric_ids_hash).
        assert meta2.cache_key_hash is not None
        assert len(meta2.cache_key_hash) == 16
        # Must not contain raw SQL.
        assert "SELECT" not in (meta2.cache_key_hash or "")

    def test_hit_metadata_has_age(self) -> None:
        """HIT CacheMetadata.cache_age_seconds is a non-negative integer."""
        settings = _settings()
        q = _make_query()
        compiler = _make_compiler(settings)
        compiler.compile(q)
        _, meta2 = compiler.compile(q)
        assert meta2 is not None
        assert meta2.status == CacheStatus.HIT
        assert meta2.cache_age_seconds is not None
        assert meta2.cache_age_seconds >= 0

    def test_hit_returns_deep_copy_not_same_object(self) -> None:
        """AC1: HIT returns a deep copy — mutating it does not corrupt the cache."""
        settings = _settings()
        q = _make_query()
        compiler = _make_compiler(settings)
        result1, _ = compiler.compile(q)
        result2, meta = compiler.compile(q)
        assert meta is not None and meta.status == CacheStatus.HIT
        # Deep copy: not the same object.
        assert result1 is not result2

    def test_ttl_expiry_yields_miss(self) -> None:
        """After TTL expiry, the next call returns MISS (re-compile)."""
        # Use a short TTL (10 s) so we can backdate by 20 s and be clearly expired.
        settings = CacheSettings(compiled_query_ttl_seconds=10, enabled=True)
        q = _make_query()
        compiler = _make_compiler(settings)
        _, meta1 = compiler.compile(q)
        assert meta1 is not None and meta1.status == CacheStatus.MISS

        # Backdate every stored entry far beyond the 10-second TTL.
        cache = get_compiled_query_cache()
        with cache._lock:
            for stored_entry in list(cache._store.values()):
                stored_entry.stored_at = time.monotonic() - 20.0

        # Use the SAME compiler instance (same dialect + registry) to hit same key.
        _, meta2 = compiler.compile(q)
        assert meta2 is not None
        # The backdated entry (20 s old) is older than TTL (10 s) -> MISS.
        assert meta2.status == CacheStatus.MISS

    def test_different_query_is_separate_cache_entry(self) -> None:
        """Different queries produce separate cache entries."""
        settings = _settings()
        # Both player_match-grain metrics.
        q1 = _make_query("player.opening_success_rate", grain="player_match")
        q2 = _make_query("player.sniper_opening_pick_rate", grain="player_match")
        compiler = _make_compiler(settings)
        _, m1 = compiler.compile(q1)
        assert m1 is not None and m1.status == CacheStatus.MISS

        _, m2 = compiler.compile(q2)
        assert m2 is not None and m2.status == CacheStatus.MISS

        _, m3 = compiler.compile(q1)
        assert m3 is not None and m3.status == CacheStatus.HIT

    def test_checksum_change_yields_miss(self) -> None:
        """AC2: Changing registry_checksum in the query always yields a MISS."""
        registry = get_registry()
        q_v1 = _make_query()
        settings = _settings()
        compiler = _make_compiler(settings)
        _, m1 = compiler.compile(q_v1)
        assert m1 is not None and m1.status == CacheStatus.MISS

        # Build a query with a different registry_checksum (simulates registry bump).
        q_v2 = MetricQuery(
            metric_ids=q_v1.metric_ids,
            metric_versions=q_v1.metric_versions,
            dimensions=q_v1.dimensions,
            filters=q_v1.filters,
            time_window=q_v1.time_window,
            grain=q_v1.grain,
            limit=q_v1.limit,
            registry_checksum="totally_different_checksum_v2",
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )
        # We use a custom compiler that won't fail on checksum mismatch by using
        # the same registry; but the cache key differs so it must be a MISS.
        key1 = build_compiled_query_cache_key(
            q_v1, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        key2 = build_compiled_query_cache_key(
            q_v2, dialect=QueryDialect.TRINO, registry_checksum="totally_different_checksum_v2"
        )
        assert key1 != key2, "Different checksums must produce different keys"

    def test_pre_compile_key_design_no_sql_in_key(self) -> None:
        """AC2: Key is built before _render_sql — contains no SQL output."""
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        key_str = str(key)
        # Key must not contain rendered SQL identifiers.
        assert "player_opening_success_rate" not in key_str
        assert "opening_attempts" not in key_str


# ---------------------------------------------------------------------------
# Finding A: HIT refreshes metric_query_id to the current request's id
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheHitIdRefresh:
    """Finding A: On a cache HIT the returned CompiledMetricQuery carries the
    CURRENT request's query_id, not the original cached one.  The stored cache
    entry must remain pristine so every subsequent HIT gets its own id.
    """

    def test_hit_metric_query_id_equals_current_request(self) -> None:
        """A HIT must return the current request's query_id, not the first request's."""
        settings = _settings()
        compiler = _make_compiler(settings)

        q1 = _make_query()
        q2 = _make_query()
        # q1 and q2 have different query_ids (default_factory UUID) but
        # identical cache-key inputs, so the second compile is a HIT.
        assert q1.query_id != q2.query_id, "Each MetricQuery must have a unique query_id"

        result1, meta1 = compiler.compile(q1)
        assert meta1 is not None and meta1.status == CacheStatus.MISS
        first_id = result1.compiled_query.metric_query_id
        assert first_id == q1.query_id

        result2, meta2 = compiler.compile(q2)
        assert meta2 is not None and meta2.status == CacheStatus.HIT

        # The HIT result must carry q2's query_id, not q1's.
        assert result2.compiled_query.metric_query_id == q2.query_id
        assert result2.compiled_query.metric_query_id != q1.query_id
        # metadata.metric_query_id must also be refreshed.
        assert result2.metadata.metric_query_id == q2.query_id
        assert result2.metadata.metric_query_id != q1.query_id

    def test_hit_id_differs_from_first_request_id(self) -> None:
        """The refreshed id on a HIT must differ from the original cached id."""
        settings = _settings()
        compiler = _make_compiler(settings)

        q1 = _make_query()
        q2 = _make_query()

        result1, _ = compiler.compile(q1)
        result2, meta2 = compiler.compile(q2)
        assert meta2 is not None and meta2.status == CacheStatus.HIT

        # result2 id must not equal result1's original id.
        assert result2.compiled_query.metric_query_id != result1.compiled_query.metric_query_id

    def test_stored_entry_remains_pristine_across_multiple_hits(self) -> None:
        """The stored cache entry is never mutated; each HIT gets its own id."""
        settings = _settings()
        compiler = _make_compiler(settings)

        q1 = _make_query()
        q2 = _make_query()
        q3 = _make_query()
        assert q1.query_id != q2.query_id != q3.query_id

        # Populate the cache with q1 (MISS).
        result1, meta1 = compiler.compile(q1)
        assert meta1 is not None and meta1.status == CacheStatus.MISS

        # First HIT: q2 should get q2's id.
        result2, meta2 = compiler.compile(q2)
        assert meta2 is not None and meta2.status == CacheStatus.HIT
        assert result2.compiled_query.metric_query_id == q2.query_id

        # Second HIT: q3 should get q3's id (NOT q2's or q1's).
        result3, meta3 = compiler.compile(q3)
        assert meta3 is not None and meta3.status == CacheStatus.HIT
        assert result3.compiled_query.metric_query_id == q3.query_id
        assert result3.compiled_query.metric_query_id != q2.query_id
        assert result3.compiled_query.metric_query_id != q1.query_id

        # Verify isolation: none of the three results share an id.
        ids = {
            result1.compiled_query.metric_query_id,
            result2.compiled_query.metric_query_id,
            result3.compiled_query.metric_query_id,
        }
        assert len(ids) == 3, "Each request must have a distinct metric_query_id"

    def test_hit_does_not_mutate_stored_entry(self) -> None:
        """Peek into the store directly: the stored entry's id is the original MISS id."""
        settings = _settings()
        compiler = _make_compiler(settings)
        registry = get_registry()

        q1 = _make_query()
        q2 = _make_query()

        # First compile (MISS) stores q1's id.
        result1, _ = compiler.compile(q1)
        original_id = result1.compiled_query.metric_query_id
        assert original_id == q1.query_id

        # Build the same cache key q1 would use. Must include compiler_checksum:
        # the real compile() call site stamps the live
        # compiler_fingerprint.COMPILER_SOURCE_CHECKSUM into the key, so a
        # manually rebuilt key omitting it would look up the wrong entry.
        from cs2_metric_compiler.compiler_fingerprint import COMPILER_SOURCE_CHECKSUM

        key = build_compiled_query_cache_key(
            q1,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            compiler_checksum=COMPILER_SOURCE_CHECKSUM,
        )

        # Snapshot the stored entry's id BEFORE the HIT.
        cache = get_compiled_query_cache()
        with cache._lock:
            stored_before = cache._store[key].compiled.compiled_query.metric_query_id

        # Trigger a HIT with q2.
        result2, meta2 = compiler.compile(q2)
        assert meta2 is not None and meta2.status == CacheStatus.HIT

        # The stored entry must still hold the original id.
        with cache._lock:
            stored_after = cache._store[key].compiled.compiled_query.metric_query_id

        assert stored_before == original_id
        assert stored_after == original_id
        # The returned HIT copy has q2's id, not the stored original.
        assert result2.compiled_query.metric_query_id == q2.query_id
        assert result2.compiled_query.metric_query_id != stored_after


# ---------------------------------------------------------------------------
# Finding B: include_staged_metrics in the cache key
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheIncludeStagedKey:
    """Finding B: include_staged_metrics is part of the cache key.

    Rationale: Keying in the bool is cheap (one string field added to the
    6-tuple) and completely prevents cross-contamination if two compilers
    with different include_staged_metrics settings ever share this singleton.
    Documentation-only approach would leave a silent correctness hazard.
    """

    def test_include_staged_true_vs_false_yield_different_keys(self) -> None:
        """include_staged=True and False must produce different cache keys."""
        q = _make_query()
        registry = get_registry()
        key_false = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            include_staged_metrics=False,
        )
        key_true = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            include_staged_metrics=True,
        )
        assert key_false != key_true

    def test_include_staged_is_sixth_element_of_key(self) -> None:
        """The sixth key element encodes the include_staged_metrics flag."""
        q = _make_query()
        registry = get_registry()
        key_false = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            include_staged_metrics=False,
        )
        key_true = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            include_staged_metrics=True,
        )
        # Elements 0-4 must be identical; only element 5 differs.
        assert key_false[:5] == key_true[:5]
        assert key_false[5] != key_true[5]

    def test_compiler_include_staged_false_stored_separately_from_true(self) -> None:
        """Two compilers with different include_staged get separate cache entries."""
        settings = _settings()
        compiler_unstaged = MetricSqlCompiler(
            dialect=QueryDialect.TRINO,
            cache_settings=settings,
            include_staged_metrics=False,
        )
        compiler_staged = MetricSqlCompiler(
            dialect=QueryDialect.TRINO,
            cache_settings=settings,
            include_staged_metrics=True,
        )
        q = _make_query()

        # Both compilers must see MISS (separate keys).
        _, m1 = compiler_unstaged.compile(q)
        assert m1 is not None and m1.status == CacheStatus.MISS

        _, m2 = compiler_staged.compile(q)
        # A different key -> also a MISS (never a stale HIT from the other compiler).
        assert m2 is not None and m2.status == CacheStatus.MISS

        # Each compiler's second call hits its own entry.
        _, m1b = compiler_unstaged.compile(q)
        assert m1b is not None and m1b.status == CacheStatus.HIT

        _, m2b = compiler_staged.compile(q)
        assert m2b is not None and m2b.status == CacheStatus.HIT


# ---------------------------------------------------------------------------
# CompiledQueryMetadata.compiler_checksum
# ---------------------------------------------------------------------------


class TestCompiledQueryMetadataCompilerChecksum:
    """The production compile site populates
    CompiledQueryMetadata.compiler_checksum with the live
    compiler_fingerprint.COMPILER_SOURCE_CHECKSUM; the field defaults to ""
    so the eval-runner's separate construction site keeps validating."""

    def test_production_compile_populates_live_compiler_checksum(self) -> None:
        from cs2_metric_compiler.compiler_fingerprint import COMPILER_SOURCE_CHECKSUM

        result, _ = _make_compiler().compile(_make_query())
        assert result.metadata.compiler_checksum == COMPILER_SOURCE_CHECKSUM
        assert result.metadata.compiler_checksum != ""

    def test_compiled_query_metadata_default_is_empty_string(self) -> None:
        """AC2: a caller that omits compiler_checksum (e.g. evals/runner.py's
        _compiled_query_metadata, which has no compiler instance in scope)
        must not hit a required-field ValidationError."""
        from cs2_metric_contracts.contracts import CompiledQueryMetadata, QueryDialect

        metadata = CompiledQueryMetadata(
            metric_query_id="mq1",
            dialect=QueryDialect.TRINO,
            template_id="tmpl1",
            template_version="1",
            sql_hash="a" * 16,
            bind_parameter_hash="not_recorded_by_eval_runner",
            registry_checksum="chk",
            read_only=True,
        )
        assert metadata.compiler_checksum == ""


# ---------------------------------------------------------------------------
# compiler_checksum in the cache key
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheCompilerChecksumKey:
    """compiler_checksum is threaded into the composite key.

    Invariant under test: a CHANGED compiler_checksum changes the key (the
    exact tuple length/position is an implementation detail asserted
    separately, not re-derived here as a magic number).
    """

    def test_different_compiler_checksum_yields_different_key(self) -> None:
        """AC1 invariant: changing compiler_checksum changes the key."""
        q = _make_query()
        registry = get_registry()
        key_a = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            compiler_checksum="compiler_checksum_v1",
        )
        key_b = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            compiler_checksum="compiler_checksum_v2",
        )
        assert key_a != key_b

    def test_same_compiler_checksum_yields_same_key(self) -> None:
        """Paired positive control: an UNCHANGED compiler_checksum (all else
        equal) must not itself perturb the key."""
        q = _make_query()
        registry = get_registry()
        key_a = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            compiler_checksum="stable_checksum",
        )
        key_b = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            compiler_checksum="stable_checksum",
        )
        assert key_a == key_b

    def test_compiler_checksum_defaults_to_empty_string(self) -> None:
        """AC1: compiler_checksum has a SAFE DEFAULT so earlier call
        sites that never pass it keep building a valid key unchanged."""
        q = _make_query()
        registry = get_registry()
        key_without = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        key_with_empty = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            compiler_checksum="",
        )
        assert key_without == key_with_empty

    def test_compiler_checksum_does_not_change_other_key_elements(self) -> None:
        """Changing ONLY compiler_checksum must not perturb any other element
        of the key (isolation of the new dimension from the pre-existing
        ones)."""
        q = _make_query()
        registry = get_registry()
        key_a = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            compiler_checksum="checksum_v1",
        )
        key_b = build_compiled_query_cache_key(
            q,
            dialect=QueryDialect.TRINO,
            registry_checksum=registry.checksum,
            compiler_checksum="checksum_v2",
        )
        assert key_a[:-1] == key_b[:-1]
        assert key_a[-1] != key_b[-1]

    def test_compiler_compile_call_site_threads_live_compiler_checksum(self) -> None:
        """AC1: the single MetricSqlCompiler.compile() call site passes the
        LIVE compiler_fingerprint.COMPILER_SOURCE_CHECKSUM into the key -- a
        registry/query-identical request compiled with a DIFFERENT live
        compiler checksum must be a MISS, not a stale HIT."""
        from unittest.mock import patch

        import cs2_metric_compiler.compiler as _compiler_module

        settings = _settings()
        q = _make_query()
        compiler = _make_compiler(settings)

        with patch.object(_compiler_module, "COMPILER_SOURCE_CHECKSUM", "checksum_a"):
            _, meta1 = compiler.compile(q)
        assert meta1 is not None and meta1.status == CacheStatus.MISS

        with patch.object(_compiler_module, "COMPILER_SOURCE_CHECKSUM", "checksum_a"):
            _, meta2 = compiler.compile(q)
        assert meta2 is not None and meta2.status == CacheStatus.HIT

        with patch.object(_compiler_module, "COMPILER_SOURCE_CHECKSUM", "checksum_b"):
            _, meta3 = compiler.compile(q)
        assert meta3 is not None and meta3.status == CacheStatus.MISS, (
            "a changed live compiler checksum must invalidate the cache entry"
        )


# ---------------------------------------------------------------------------
# AC4: CacheMetadata does NOT expose raw SQL
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheSensitiveDataBoundary:
    """AC4: CacheMetadata never contains raw SQL."""

    def test_miss_meta_has_no_sql(self) -> None:
        """MISS CacheMetadata contains no raw SQL."""
        settings = _settings()
        _, meta = _compile_with_settings(settings)
        assert meta is not None
        meta_json = meta.model_dump_json()
        # SQL keywords that appear in rendered output must not be present.
        assert "FROM" not in meta_json
        assert "SELECT" not in meta_json

    def test_hit_meta_has_no_sql(self) -> None:
        """HIT CacheMetadata contains no raw SQL in cache_key_hash."""
        settings = _settings()
        q = _make_query()
        compiler = _make_compiler(settings)
        compiler.compile(q)
        _, meta = compiler.compile(q)
        assert meta is not None and meta.status == CacheStatus.HIT
        meta_json = meta.model_dump_json()
        assert "SELECT" not in meta_json
        assert "FROM" not in meta_json

    def test_cache_key_hash_is_abbreviated_not_full_sql(self) -> None:
        """cache_key_hash is 16-char hex prefix, not a SQL fragment."""
        settings = _settings()
        q = _make_query()
        compiler = _make_compiler(settings)
        compiler.compile(q)
        _, meta = compiler.compile(q)
        assert meta is not None
        ckh = meta.cache_key_hash
        assert ckh is not None
        assert len(ckh) == 16
        assert all(c in "0123456789abcdef" for c in ckh)

    def test_module_docstring_mentions_sensitive_data_boundary(self) -> None:
        """AC4: The module docstring documents the sensitive-data boundary."""
        doc = _cq_module.__doc__
        assert doc is not None
        lower = doc.lower()
        assert "never" in lower
        # The docstring mentions the SQL storage/exposure distinction.
        assert "sql" in lower


# ---------------------------------------------------------------------------
# AC5: cache.enabled=False -> DISABLED
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheDisabled:
    """AC5: cache.enabled=False or ttl<=0 reports DISABLED."""

    def test_cache_enabled_false_reports_disabled(self) -> None:
        """cache.enabled=False -> status DISABLED, no caching."""
        settings = _settings(cache_enabled=False)
        _, meta = _compile_with_settings(settings)
        assert meta is not None
        assert meta.status == CacheStatus.DISABLED
        assert meta.layer == CacheLayer.COMPILED_QUERY

    def test_disabled_never_hits_on_second_call(self) -> None:
        """When cache.enabled=False, consecutive calls both report DISABLED."""
        settings = _settings(cache_enabled=False)
        q = _make_query()
        compiler = _make_compiler(settings)
        _, meta1 = compiler.compile(q)
        _, meta2 = compiler.compile(q)
        assert meta1 is not None and meta1.status == CacheStatus.DISABLED
        assert meta2 is not None and meta2.status == CacheStatus.DISABLED

    def test_ttl_zero_treated_as_disabled(self) -> None:
        """compiled_query_ttl_seconds=0 -> cache_enabled gate is False -> DISABLED."""
        settings = _settings(ttl=0)
        _, meta = _compile_with_settings(settings)
        assert meta is not None
        assert meta.status == CacheStatus.DISABLED

    def test_no_settings_returns_none_meta(self) -> None:
        """Legacy call without cache_settings -> second return value is None."""
        compiler = _make_compiler(settings=None)
        result, meta = compiler.compile(_make_query())
        assert meta is None
        assert isinstance(result, CompiledMetricQuery)


# ---------------------------------------------------------------------------
# AC7: Never-raise — cache failures degrade to MISS
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheNeverRaise:
    """AC7: Cache failures degrade to miss, never propagate."""

    def test_get_never_raises_on_corrupt_store(self) -> None:
        """CompiledQueryCache.get must not raise even if the store raises."""
        cache = CompiledQueryCache()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        with cache._lock:
            cache._store[key] = None  # type: ignore[assignment]
        # Must not raise.
        result = cache.get(key, ttl_seconds=86400)
        assert result is None

    def test_set_never_raises_on_broken_store(self) -> None:
        """CompiledQueryCache.set must not raise even if the store operation fails."""
        cache = CompiledQueryCache()

        class BrokenDict(dict):  # type: ignore[type-arg]
            def __setitem__(self, k: Any, v: Any) -> None:
                raise RuntimeError("forced set failure")

        cache._store = BrokenDict()  # type: ignore[assignment]
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        entry, _ = _make_compiler().compile(q)
        cache.set(key, entry)  # Must not raise.

    def test_age_seconds_never_raises_on_missing_key(self) -> None:
        cache = CompiledQueryCache()
        q = _make_query(grain="nonexistent")
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        result = cache.age_seconds(key, ttl_seconds=86400)
        assert result is None


# ---------------------------------------------------------------------------
# Thread-safety
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheThreadSafety:
    """Thread-safe: concurrent compile calls work correctly."""

    def test_concurrent_calls_do_not_corrupt_cache(self) -> None:
        """Under concurrent calls, cache must remain consistent."""
        cache = CompiledQueryCache()
        registry = get_registry()
        q = _make_query()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        entry, _ = _make_compiler().compile(q)
        n_threads = 16
        barrier = Barrier(n_threads)

        def worker() -> None:
            barrier.wait()
            cache.set(key, entry)
            result = cache.get(key, ttl_seconds=86400)
            assert result is None or isinstance(result, CompiledMetricQuery)

        with ThreadPoolExecutor(max_workers=n_threads) as pool:
            futures = [pool.submit(worker) for _ in range(n_threads)]
            for f in futures:
                f.result()

        assert cache.get(key, ttl_seconds=86400) is not None

    def test_singleton_identity_stable_across_calls(self) -> None:
        """get_compiled_query_cache() returns the same object every call."""
        c1 = get_compiled_query_cache()
        c2 = get_compiled_query_cache()
        assert c1 is c2


# ---------------------------------------------------------------------------
# AC8: Autouse reset fixture prevents cross-test pollution
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheResetIsolation:
    """AC8: The autouse conftest fixture prevents cross-test cache pollution."""

    def test_cache_is_empty_at_test_start(self) -> None:
        """At the start of this test the module-level cache must be empty."""
        cache = _cq_module._compiled_query_cache
        with cache._lock:
            assert len(cache._store) == 0, (
                "compiled-query cache must be empty at test start (autouse reset)"
            )

    def test_populated_in_one_test_does_not_bleed_to_next(self) -> None:
        """Populate the cache; the NEXT test starts empty."""
        settings = _settings()
        _compile_with_settings(settings)
        cache = get_compiled_query_cache()
        with cache._lock:
            assert len(cache._store) >= 1, "cache must have been populated in this test"
        # After this test the autouse fixture clears the cache.


# ---------------------------------------------------------------------------
# AC9: No negative caching — only successful compilations are cached
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheNoNegativeCaching:
    """AC9: Errors are never cached; only successful CompiledMetricQuery values."""

    def test_validation_error_not_cached(self) -> None:
        """A MetricValidationError from compile() must not be stored in the cache."""
        settings = _settings()
        registry = get_registry()
        # Build a query with a non-existent metric to trigger validation failure.
        bad_query = MetricQuery(
            metric_ids=["nonexistent.metric"],
            metric_versions={"nonexistent.metric": "1"},
            dimensions=[],
            filters=[],
            grain="player_match",
            limit=100,
            registry_checksum=registry.checksum,
            # Classify SAFE so the failure is triggered by the unknown
            # metric (the intent of this test), not the classification gate.
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )
        compiler = _make_compiler(settings)
        with pytest.raises((MetricValidationError, Exception)):
            compiler.compile(bad_query)

        # The cache must be empty (no negative caching).
        cache = get_compiled_query_cache()
        assert cache.size() == 0

    def test_successful_compile_is_cached(self) -> None:
        """A successful compilation IS cached and returned as HIT on next call."""
        settings = _settings()
        q = _make_query()
        compiler = _make_compiler(settings)
        _, meta1 = compiler.compile(q)
        assert meta1 is not None and meta1.status == CacheStatus.MISS

        _, meta2 = compiler.compile(q)
        assert meta2 is not None and meta2.status == CacheStatus.HIT

    def test_cache_size_zero_after_error(self) -> None:
        """After a compile error the cache size remains 0."""
        settings = _settings()
        registry = get_registry()
        bad_query = MetricQuery(
            metric_ids=["bad.metric.id"],
            metric_versions={"bad.metric.id": "99"},
            dimensions=[],
            filters=[],
            grain="player_match",
            limit=100,
            registry_checksum=registry.checksum,
            # Classify SAFE so the failure is triggered by the unknown
            # metric (the intent of this test), not the classification gate.
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )
        compiler = _make_compiler(settings)
        import contextlib

        with contextlib.suppress(Exception):
            compiler.compile(bad_query)
        assert get_compiled_query_cache().size() == 0


# ---------------------------------------------------------------------------
# Per-call TTL (stateless) design
# ---------------------------------------------------------------------------


class TestCompiledQueryCacheStatelessTTL:
    """The TTL is per-call (stateless), not baked into the singleton constructor."""

    def test_get_takes_ttl_seconds_param(self) -> None:
        import inspect

        cache = CompiledQueryCache()
        sig = inspect.signature(cache.get)
        assert "ttl_seconds" in sig.parameters

    def test_age_seconds_takes_ttl_seconds_param(self) -> None:
        import inspect

        cache = CompiledQueryCache()
        sig = inspect.signature(cache.age_seconds)
        assert "ttl_seconds" in sig.parameters

    def test_constructor_has_no_ttl_param(self) -> None:
        import inspect

        sig = inspect.signature(CompiledQueryCache.__init__)
        assert "ttl_seconds" not in sig.parameters

    def test_per_call_ttl_different_values_respected(self) -> None:
        """Same singleton can serve different TTLs without restart."""
        cache = CompiledQueryCache()
        q = _make_query()
        registry = get_registry()
        key = build_compiled_query_cache_key(
            q, dialect=QueryDialect.TRINO, registry_checksum=registry.checksum
        )
        entry, _ = _make_compiler().compile(q)
        cache.set(key, entry)

        # Backdate to 200s old.
        with cache._lock:
            cache._store[key].stored_at = time.monotonic() - 200.0

        # ttl=100 -> expired.
        assert cache.get(key, ttl_seconds=100) is None
        # Re-set fresh.
        cache.set(key, entry)
        # ttl=86400 -> live.
        assert cache.get(key, ttl_seconds=86400) is not None

    def test_get_compiled_query_cache_takes_no_params(self) -> None:
        import inspect

        sig = inspect.signature(get_compiled_query_cache)
        assert len(sig.parameters) == 0
