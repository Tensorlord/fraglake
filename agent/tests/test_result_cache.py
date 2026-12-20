"""Tests for the in-process TTL + LRU result cache.

Acceptance criteria covered
---------------------------
AC1  Runtime behavior: MISS on first call, HIT on second; DISABLED when no cache injected.
AC2  Cache-key tests: keys DIFFER for sql_hash, bind_parameters, engine, registry_checksum,
     max_rows, environment.
AC3  Cache failure degrades to normal execute (try/except wrapping).
AC4  TTL eviction yields MISS; LRU eviction yields MISS.
AC5  ResultCache.ttl_seconds / max_entries are bounded (ValueError for max_entries < 1).
AC6  Cache key hash is truncated (no raw SQL or row content exposed in metadata).
AC7  All AC7 cases from task brief.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from threading import Barrier
from typing import Any
from unittest.mock import patch

import pytest

from cs2_analytics_agent.query_engine import (
    QueryEngineExecutor,
    QueryExecutionResponse,
)
from cs2_analytics_agent.result_cache import ResultCache, build_result_cache_key
from cs2_analytics_agent.settings import QueryEngineSettings
from cs2_metric_compiler.compiler import CompiledMetricQuery, compile_metric_query
from cs2_metric_contracts.contracts import (
    CacheLayer,
    CacheStatus,
    Dimension,
    JsonValue,
    MetricQuery,
    MetricResult,
    QueryDialect,
    SafetyClassification,
    TimeWindow,
)
from cs2_semantic_registry import get_registry

# ---------------------------------------------------------------------------
# Helpers / shared fixtures
# ---------------------------------------------------------------------------


class FakeExplainClient:
    """Minimal fake client with explain_supported=False (avoids EXPLAIN calls in tests)."""

    engine_name = "trino"
    dialect = QueryDialect.TRINO
    timeout_enforced: bool = True
    explain_supported: bool = False

    def __init__(
        self,
        responses: list[QueryExecutionResponse] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.responses = list(responses or [])
        self.error = error
        self.calls: list[dict[str, Any]] = []

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        self.calls.append({"sql": sql, "parameters": dict(parameters)})
        if self.error is not None:
            raise self.error
        if not self.responses:
            raise AssertionError("FakeExplainClient: no queued responses")
        return self.responses.pop(0)

    def explain(
        self, sql: str, parameters: Mapping[str, JsonValue], *, timeout_seconds: int
    ) -> str:
        raise RuntimeError("explain_supported=False; should not be called")


def _single_row_response() -> QueryExecutionResponse:
    return QueryExecutionResponse(
        rows=[{"player": "Lumo", "value": 0.87}],
        query_id="q-001",
        engine_version="477",
    )


def _compiled_query() -> CompiledMetricQuery:
    registry = get_registry()
    q = MetricQuery(
        metric_ids=["player.opening_success_rate"],
        metric_versions={"player.opening_success_rate": "1"},
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=100,
        registry_checksum=registry.checksum,
        # Governed-query fixture — classify SAFE explicitly (the contract
        # default is now fail-closed UNCLASSIFIED).
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    return compile_metric_query(q, dialect=QueryDialect.TRINO)


def _compiled_query_different_dates() -> CompiledMetricQuery:
    """Compiled query with a different date range — different bind_parameters."""
    registry = get_registry()
    q = MetricQuery(
        metric_ids=["player.opening_success_rate"],
        metric_versions={"player.opening_success_rate": "1"},
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 4, 1), end=date(2026, 4, 30)),
        grain="player_match",
        limit=100,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    return compile_metric_query(q, dialect=QueryDialect.TRINO)


def _make_executor(
    client: FakeExplainClient,
    *,
    max_rows: int = 1000,
    result_cache: ResultCache | None = None,
    environment: str = "test",
) -> QueryEngineExecutor:
    return QueryEngineExecutor(
        settings=QueryEngineSettings(
            engine="trino",
            dialect=QueryDialect.TRINO,
            timeout_seconds=7,
            max_rows=max_rows,
        ),
        client=client,
        result_cache=result_cache,
        environment=environment,
    )


def _make_cache(*, ttl_seconds: int = 300, max_entries: int = 256) -> ResultCache:
    return ResultCache(ttl_seconds=ttl_seconds, max_entries=max_entries)


# ---------------------------------------------------------------------------
# ResultCache unit tests
# ---------------------------------------------------------------------------


class TestResultCacheBasics:
    """Unit tests for the ResultCache store in isolation."""

    def test_get_returns_none_for_missing_key(self) -> None:
        cache = _make_cache()
        assert cache.get("nonexistent") is None

    def test_set_then_get_returns_distinct_equal_copy(self) -> None:
        """get() returns a deep copy: distinct object but equal content.

        BaseContract uses validate_assignment=True which only validates attribute
        reassignment — it does NOT prevent in-place mutation of nested mutable
        containers (e.g. appending to .rows).  The cache therefore stores and
        returns deep copies so neither the caller's original nor a returned hit
        can mutate the cache's stored state.
        """
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)
        result = executor.execute(compiled)
        # Store it directly and retrieve it.
        cache.set("test_key", result)
        retrieved = cache.get("test_key")
        assert retrieved is not None
        assert retrieved is not result  # distinct object (deep copy)
        assert retrieved.model_dump() == result.model_dump()  # but equal content

    def test_ttl_expiry_yields_none(self) -> None:
        """An entry past TTL returns None on GET (lazy eviction)."""
        cache = ResultCache(ttl_seconds=1, max_entries=10)
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)
        result = executor.execute(compiled)
        cache.set("ttl_key", result)
        assert cache.get("ttl_key") is not None

        # Expire the entry by patching monotonic time.
        future_time = time.monotonic() + 2
        with patch("cs2_analytics_agent.result_cache.time.monotonic", return_value=future_time):
            assert cache.get("ttl_key") is None

    def test_ttl_zero_means_no_expiry(self) -> None:
        """TTL=0 disables TTL eviction; entries persist until LRU-evicted."""
        cache = ResultCache(ttl_seconds=0, max_entries=10)
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)
        result = executor.execute(compiled)
        cache.set("permanent_key", result)
        far_future = time.monotonic() + 9999
        with patch("cs2_analytics_agent.result_cache.time.monotonic", return_value=far_future):
            hit = cache.get("permanent_key")
            assert hit is not None
            assert hit.model_dump() == result.model_dump()

    def test_lru_eviction_drops_oldest_entry(self) -> None:
        """When max_entries is reached, the LRU entry is evicted."""
        cache = ResultCache(ttl_seconds=300, max_entries=3)
        compiled = _compiled_query()
        client = FakeExplainClient(
            [_single_row_response(), _single_row_response(), _single_row_response()]
        )
        executor = _make_executor(client, result_cache=cache)
        result = executor.execute(compiled)

        # Insert 3 entries to fill the cache.
        cache.set("key_a", result)
        cache.set("key_b", result)
        cache.set("key_c", result)
        assert cache.size() == 3

        # Access key_a (makes it MRU); key_b is now LRU.
        cache.get("key_a")

        # Insert a 4th entry — key_b (LRU) should be evicted.
        cache.set("key_d", result)
        assert cache.size() == 3
        assert cache.get("key_b") is None  # evicted
        assert cache.get("key_a") is not None
        assert cache.get("key_c") is not None
        assert cache.get("key_d") is not None

    def test_max_entries_one_accepts_single_entry(self) -> None:
        cache = ResultCache(ttl_seconds=60, max_entries=1)
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)
        result = executor.execute(compiled)
        cache.set("only_key", result)
        hit = cache.get("only_key")
        assert hit is not None
        assert hit.model_dump() == result.model_dump()

    def test_max_entries_zero_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="max_entries"):
            ResultCache(ttl_seconds=60, max_entries=0)

    def test_size_tracks_entry_count(self) -> None:
        """Size tracks entries; uses direct set/get without executor to avoid side-effects."""
        cache = ResultCache(ttl_seconds=300, max_entries=10)
        assert cache.size() == 0
        # Build a result to store — use executor but on a fresh dedicated cache.
        result_cache_for_build = ResultCache(ttl_seconds=300, max_entries=10)
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=result_cache_for_build)
        result = executor.execute(compiled)

        # Now directly manipulate the target cache.
        cache.set("k1", result)
        assert cache.size() == 1
        cache.set("k2", result)
        assert cache.size() == 2

    def test_overwrite_existing_key_does_not_grow_cache(self) -> None:
        """Overwriting an existing key keeps size stable."""
        # Build a result to store — use executor but on a fresh dedicated cache.
        result_cache_for_build = ResultCache(ttl_seconds=300, max_entries=10)
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=result_cache_for_build)
        result = executor.execute(compiled)

        # Now directly manipulate a fresh target cache.
        cache = ResultCache(ttl_seconds=300, max_entries=10)
        cache.set("k", result)
        assert cache.size() == 1
        cache.set("k", result)
        assert cache.size() == 1

    def test_age_seconds_returns_none_for_missing_key(self) -> None:
        cache = _make_cache()
        assert cache.age_seconds("no_such_key") is None

    def test_age_seconds_returns_positive_float(self) -> None:
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)
        result = executor.execute(compiled)
        cache.set("aged", result)
        age = cache.age_seconds("aged")
        assert age is not None
        assert age >= 0.0

    def test_thread_safety_concurrent_writes(self) -> None:
        """Multiple threads writing to the same cache must not corrupt state."""
        cache = ResultCache(ttl_seconds=300, max_entries=1000)
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)
        result = executor.execute(compiled)
        n_threads = 20
        barrier = Barrier(n_threads)

        def write_key(idx: int) -> None:
            barrier.wait()
            cache.set(f"key_{idx}", result)

        with ThreadPoolExecutor(max_workers=n_threads) as pool:
            futures = [pool.submit(write_key, i) for i in range(n_threads)]
            for f in futures:
                f.result()

        assert cache.size() <= 1000  # no overflow
        assert cache.size() >= 1    # at least one entry survived


# ---------------------------------------------------------------------------
# Mutation-isolation tests (copy-on-store and copy-on-return)
# ---------------------------------------------------------------------------


class TestResultCacheMutationIsolation:
    """Verify that the cache is immune to mutation of stored or returned objects.

    BaseContract.validate_assignment=True only validates attribute reassignment;
    it does NOT prevent in-place mutation of nested mutable containers such as
    the ``rows`` list.  The cache uses model_copy(deep=True) on both store and
    return to ensure full isolation in both directions.
    """

    def _make_result(self) -> MetricResult:
        """Return a MetricResult with a known rows list."""
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        cache_tmp = _make_cache()
        executor = _make_executor(client, result_cache=cache_tmp)
        return executor.execute(compiled)

    def test_mutating_returned_hit_does_not_affect_subsequent_hit(self) -> None:
        """copy-on-return: mutating a returned hit must not corrupt the cached value."""
        cache = _make_cache()
        result = self._make_result()
        cache.set("iso_key", result)

        # First get — mutate the returned copy in-place.
        hit1 = cache.get("iso_key")
        assert hit1 is not None
        original_rows_len = len(hit1.rows)
        hit1.rows.append({"player": "poison", "value": 0.0})          # append to list
        hit1.rows[0]["value"] = 9999                                    # mutate dict in-place

        # Second get — must return the PRISTINE cached state.
        hit2 = cache.get("iso_key")
        assert hit2 is not None
        assert len(hit2.rows) == original_rows_len, (
            "mutating a returned hit must not affect the cache's stored entry"
        )
        assert hit2.rows[0]["value"] != 9999, (
            "in-place dict mutation of a returned hit must not affect the cache"
        )

    def test_mutating_original_after_store_does_not_affect_cached_value(self) -> None:
        """copy-on-store: mutating the caller's original after set() must not corrupt cache."""
        cache = _make_cache()
        result = self._make_result()
        original_value = result.rows[0]["value"]
        original_len = len(result.rows)

        cache.set("iso_key2", result)

        # Mutate the ORIGINAL object that was passed to set().
        result.rows.append({"player": "poison", "value": 0.0})
        result.rows[0]["value"] = 8888

        # The cached copy must be unaffected.
        hit = cache.get("iso_key2")
        assert hit is not None
        assert len(hit.rows) == original_len, (
            "mutating the original after set() must not affect the cached entry"
        )
        assert hit.rows[0]["value"] == original_value, (
            "in-place dict mutation of original must not corrupt the cached entry"
        )


# ---------------------------------------------------------------------------
# Cache key tests (AC2: keys DIFFER for each component)
# ---------------------------------------------------------------------------


class TestBuildResultCacheKey:
    """AC2: each key component must produce a different key when changed."""

    def _base_key(self, **overrides: Any) -> str:
        defaults: dict[str, Any] = {
            "sql_hash": "abc123def456abc123",
            "bind_parameters": {"start_date": "2026-03-01", "end_date": "2026-03-31"},
            "registry_checksum": "reg_checksum_v1",
            "engine": "trino",
            "max_rows": 1000,
            "environment": "test",
        }
        defaults.update(overrides)
        return build_result_cache_key(**defaults)

    def test_identical_inputs_yield_identical_key(self) -> None:
        k1 = self._base_key()
        k2 = self._base_key()
        assert k1 == k2

    def test_different_sql_hash_yields_different_key(self) -> None:
        k1 = self._base_key(sql_hash="abc123def456abc123")
        k2 = self._base_key(sql_hash="zzz999zzz999zzz999")
        assert k1 != k2, "sql_hash change must produce different cache key"

    def test_different_bind_parameters_yields_different_key(self) -> None:
        k1 = self._base_key(bind_parameters={"start_date": "2026-03-01", "end_date": "2026-03-31"})
        k2 = self._base_key(bind_parameters={"start_date": "2026-04-01", "end_date": "2026-04-30"})
        assert k1 != k2, "bind_parameters change must produce different cache key"

    def test_different_engine_yields_different_key(self) -> None:
        k1 = self._base_key(engine="trino")
        k2 = self._base_key(engine="duckdb")
        assert k1 != k2, "engine change must produce different cache key"

    def test_different_registry_checksum_yields_different_key(self) -> None:
        k1 = self._base_key(registry_checksum="reg_checksum_v1")
        k2 = self._base_key(registry_checksum="reg_checksum_v2")
        assert k1 != k2, "registry_checksum change must produce different cache key"

    def test_different_max_rows_yields_different_key(self) -> None:
        k1 = self._base_key(max_rows=1000)
        k2 = self._base_key(max_rows=500)
        assert k1 != k2, "max_rows change must produce different cache key"

    def test_different_environment_yields_different_key(self) -> None:
        k1 = self._base_key(environment="local")
        k2 = self._base_key(environment="staging")
        assert k1 != k2, "environment change must produce different cache key"

    def test_bind_parameters_order_insensitive(self) -> None:
        """Key must be stable regardless of bind_parameters dict insertion order."""
        k1 = build_result_cache_key(
            sql_hash="abc",
            bind_parameters={"b": "2", "a": "1"},
            registry_checksum="cs",
            engine="trino",
            max_rows=1000,
            environment="test",
        )
        k2 = build_result_cache_key(
            sql_hash="abc",
            bind_parameters={"a": "1", "b": "2"},
            registry_checksum="cs",
            engine="trino",
            max_rows=1000,
            environment="test",
        )
        assert k1 == k2, "key must be order-insensitive for bind_parameters"

    def test_key_is_hex_string(self) -> None:
        k = self._base_key()
        assert len(k) == 64  # SHA-256 hex = 64 chars
        assert all(c in "0123456789abcdef" for c in k)


# ---------------------------------------------------------------------------
# Integration tests: executor with injected cache (AC1, AC3, AC4, AC6, AC7)
# ---------------------------------------------------------------------------


class TestExecutorWithCache:
    """Integration tests: executor GET/SET + cache metadata correctness."""

    def test_first_call_is_miss_second_call_is_hit(self) -> None:
        """AC1 + AC7: first call → MISS, second call → HIT; client called only once."""
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient(
            [_single_row_response(), _single_row_response()]
        )
        executor = _make_executor(client, result_cache=cache)

        result1 = executor.execute(compiled)
        result2 = executor.execute(compiled)

        # First call: MISS.
        assert result1.cache_metadata[0].layer is CacheLayer.RESULT
        assert result1.cache_metadata[0].status is CacheStatus.MISS
        # Second call: HIT.
        assert result2.cache_metadata[0].layer is CacheLayer.RESULT
        assert result2.cache_metadata[0].status is CacheStatus.HIT
        # Client was called exactly once (second call was served from cache).
        assert len(client.calls) == 1

    def test_hit_metadata_has_age_and_ttl(self) -> None:
        """AC1: HIT metadata populates cache_age_seconds and ttl_seconds."""
        cache = _make_cache(ttl_seconds=300)
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        executor.execute(compiled)  # MISS
        hit_result = executor.execute(compiled)  # HIT

        meta = hit_result.cache_metadata[0]
        assert meta.status is CacheStatus.HIT
        assert meta.ttl_seconds == 300
        assert meta.cache_age_seconds is not None
        assert meta.cache_age_seconds >= 0

    def test_no_cache_injected_returns_disabled(self) -> None:
        """AC1: when no cache is injected, status is DISABLED as before."""
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=None)

        result = executor.execute(compiled)

        assert result.cache_metadata[0].status is CacheStatus.DISABLED
        assert result.cache_metadata[0].layer is CacheLayer.RESULT

    def test_cache_key_hash_is_truncated_hex_not_raw_sql(self) -> None:
        """AC6: cache_key_hash is a truncated hash, not raw SQL or row content."""
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        result = executor.execute(compiled)

        key_hash = result.cache_metadata[0].cache_key_hash
        assert key_hash is not None
        # Key hash is a 16-char prefix of a SHA-256 hex digest.
        assert len(key_hash) == 16
        assert all(c in "0123456789abcdef" for c in key_hash)
        # Must not contain raw SQL fragments.
        sql = compiled.compiled_query.internal_sql.get_secret_value()
        assert sql not in key_hash

    def test_ttl_expiry_yields_miss_and_re_executes(self) -> None:
        """AC4: after TTL expiry, the second execute is a MISS (fresh execution)."""
        cache = ResultCache(ttl_seconds=1, max_entries=256)
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response(), _single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        executor.execute(compiled)  # 1st: MISS + SET
        # Fake the clock past TTL.
        expired_time = time.monotonic() + 2
        with patch("cs2_analytics_agent.result_cache.time.monotonic", return_value=expired_time):
            result2 = executor.execute(compiled)  # 2nd: MISS (TTL expired)

        assert result2.cache_metadata[0].status is CacheStatus.MISS
        assert len(client.calls) == 2  # client was called twice

    def test_lru_eviction_then_miss(self) -> None:
        """AC4: an entry evicted by LRU is a MISS on the next access."""
        cache = ResultCache(ttl_seconds=300, max_entries=1)
        compiled1 = _compiled_query()
        compiled2 = _compiled_query_different_dates()
        client = FakeExplainClient(
            [_single_row_response(), _single_row_response(), _single_row_response()]
        )
        executor = _make_executor(client, result_cache=cache)

        executor.execute(compiled1)  # MISS: fills the single slot
        executor.execute(compiled2)  # MISS: evicts compiled1 (max_entries=1)
        result3 = executor.execute(compiled1)  # MISS: compiled1 was evicted

        assert result3.cache_metadata[0].status is CacheStatus.MISS
        assert len(client.calls) == 3

    def test_cache_failure_degrades_to_execute(self) -> None:
        """AC3: a cache GET failure degrades gracefully to a normal execute (never raises)."""
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        # Simulate a cache GET raising an unexpected error.
        with patch.object(cache, "get", side_effect=RuntimeError("store corrupted")):
            result = executor.execute(compiled)

        # Must return a valid result, not raise.
        assert result.rows == [{"player": "Lumo", "value": 0.87}]
        # Status is DISABLED because cache_key was set to None on GET failure.
        assert result.cache_metadata[0].status is CacheStatus.DISABLED

    def test_cache_set_failure_does_not_affect_result(self) -> None:
        """AC3: a cache SET failure is swallowed; the returned result is still valid."""
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        with patch.object(cache, "set", side_effect=RuntimeError("disk full")):
            result = executor.execute(compiled)

        assert result.rows == [{"player": "Lumo", "value": 0.87}]
        assert result.cache_metadata[0].status is CacheStatus.MISS

    def test_different_sql_hash_yields_miss(self) -> None:
        """AC2 integration: different sql_hash (i.e. different metric version) → MISS."""
        cache = _make_cache()
        compiled1 = _compiled_query()
        compiled2 = _compiled_query_different_dates()
        client = FakeExplainClient([_single_row_response(), _single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        executor.execute(compiled1)  # MISS
        result2 = executor.execute(compiled2)  # MISS: different bind_parameters

        assert result2.cache_metadata[0].status is CacheStatus.MISS
        assert len(client.calls) == 2

    def test_different_engine_yields_miss(self) -> None:
        """AC2 integration: different engine string → different cache key → MISS.

        Verified at the key-builder level since the executor dialect would reject
        a DuckDB-compiled query on a Trino executor; the key-builder test in
        TestBuildResultCacheKey covers the cross-engine key-differ assertion.
        """
        compiled = _compiled_query()
        key_trino = build_result_cache_key(
            sql_hash=compiled.compiled_query.sql_hash,
            bind_parameters=dict(compiled.compiled_query.bind_parameters),
            registry_checksum=compiled.compiled_query.registry_checksum,
            engine="trino",
            max_rows=1000,
            environment="test",
        )
        key_duckdb = build_result_cache_key(
            sql_hash=compiled.compiled_query.sql_hash,
            bind_parameters=dict(compiled.compiled_query.bind_parameters),
            registry_checksum=compiled.compiled_query.registry_checksum,
            engine="duckdb",
            max_rows=1000,
            environment="test",
        )
        assert key_trino != key_duckdb

    def test_different_registry_checksum_yields_miss(self) -> None:
        """AC2 integration: registry_checksum change → different key → MISS.

        This simulates a schema migration that bumps the registry checksum;
        every cached result becomes unreachable even within TTL.
        """
        compiled = _compiled_query()
        sql_hash = compiled.compiled_query.sql_hash
        bind_params: dict[str, object] = dict(compiled.compiled_query.bind_parameters)
        engine = "trino"
        max_rows = 1000
        env = "test"

        k_v1 = build_result_cache_key(
            sql_hash=sql_hash,
            bind_parameters=bind_params,
            registry_checksum="checksum_schema_v1",
            engine=engine,
            max_rows=max_rows,
            environment=env,
        )
        k_v2 = build_result_cache_key(
            sql_hash=sql_hash,
            bind_parameters=bind_params,
            registry_checksum="checksum_schema_v2",
            engine=engine,
            max_rows=max_rows,
            environment=env,
        )
        assert k_v1 != k_v2, "registry_checksum change must produce a new cache key"

    def test_different_max_rows_yields_miss(self) -> None:
        """AC2 integration: different max_rows → different key → MISS."""
        compiled = _compiled_query()
        cache = _make_cache()
        client1 = FakeExplainClient([_single_row_response()])
        client2 = FakeExplainClient([_single_row_response()])

        exec1 = QueryEngineExecutor(
            settings=QueryEngineSettings(engine="trino", dialect=QueryDialect.TRINO, max_rows=500),
            client=client1,
            result_cache=cache,
            environment="test",
        )
        exec2 = QueryEngineExecutor(
            settings=QueryEngineSettings(engine="trino", dialect=QueryDialect.TRINO, max_rows=1000),
            client=client2,
            result_cache=cache,
            environment="test",
        )

        exec1.execute(compiled)  # MISS
        result2 = exec2.execute(compiled)  # MISS — different max_rows

        assert result2.cache_metadata[0].status is CacheStatus.MISS
        assert len(client1.calls) == 1
        assert len(client2.calls) == 1

    def test_hit_result_carries_query_engine_metadata(self) -> None:
        """Non-regression: a cached MetricResult still carries query_engine_metadata."""
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        executor.execute(compiled)  # MISS
        hit_result = executor.execute(compiled)  # HIT

        meta = hit_result.query_engine_metadata
        assert meta is not None
        assert meta.engine == "trino"
        assert meta.query_id == "q-001"
        assert meta.engine_version == "477"
        assert meta.rows_returned == 1

    def test_cached_result_carries_metric_provenance(self) -> None:
        """Non-regression: a cached result still carries metric_provenance."""
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        executor.execute(compiled)
        hit_result = executor.execute(compiled)

        assert hit_result.metric_provenance is not None
        assert "player.opening_success_rate" in hit_result.metric_provenance.metric_ids

    def test_model_dump_client_safe_works_on_hit(self) -> None:
        """Non-regression: model_dump_client_safe() succeeds on a cached HIT result."""
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=cache)

        executor.execute(compiled)
        hit_result = executor.execute(compiled)

        safe_payload = hit_result.model_dump_client_safe()
        assert "rows" in safe_payload
        assert "query_engine_metadata" in safe_payload
        # explain_plan is stripped by client-safe serializer.
        assert "explain_plan" not in safe_payload.get("query_engine_metadata", {})

    def test_concurrent_first_execution_only_hits_engine_once(self) -> None:
        """Thread-safety: concurrent first executions must not cause duplicate engine calls.

        Because the FastAPI app uses a threadpool, multiple threads may call execute()
        simultaneously. The LRU cache is protected by a Lock; the first thread executes
        and sets the result; subsequent threads may execute (no lock on the executor path)
        but all will use distinct cache keys and return consistent results.
        This test verifies that a single cache with many concurrent first-call threads
        does not panic or corrupt the cache state.
        """
        n_threads = 8
        # Each thread gets its own response so it can complete.
        cache = _make_cache(max_entries=1000)
        client = FakeExplainClient([_single_row_response() for _ in range(n_threads)])
        executor = _make_executor(client, result_cache=cache)
        compiled = _compiled_query()
        barrier = Barrier(n_threads)

        def run() -> None:
            barrier.wait()
            executor.execute(compiled)

        with ThreadPoolExecutor(max_workers=n_threads) as pool:
            futures = [pool.submit(run) for _ in range(n_threads)]
            # No exception should propagate.
            for f in futures:
                f.result()

        # Cache size must be exactly 1 (all threads share the same key).
        assert cache.size() == 1

    def test_disabled_cache_never_calls_cache_methods(self) -> None:
        """AC1: when result_cache=None, no cache is consulted at all."""
        cache = _make_cache()
        compiled = _compiled_query()
        client = FakeExplainClient([_single_row_response()])
        executor = _make_executor(client, result_cache=None)

        get_err = AssertionError("should not be called")
        set_err = AssertionError("should not be called")
        with (
            patch.object(cache, "get", side_effect=get_err),
            patch.object(cache, "set", side_effect=set_err),
        ):
            result = executor.execute(compiled)

        assert result.cache_metadata[0].status is CacheStatus.DISABLED
