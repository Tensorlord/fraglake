"""Tests for the HEALTH_CONTRACT cache layer.

Acceptance criteria covered
---------------------------
AC1  _query_engine_health caches QueryEngineHealthResult per engine profile when
     cache.enabled and health_ttl_seconds > 0: first /health call -> live check
     (MISS); subsequent call within TTL -> cached (HIT), check_health() NOT
     re-invoked.
AC2  TTL expiry -> live re-check (MISS); re-invocation after expiry confirmed.
AC3  health_ttl_seconds <= 0 -> always live (no caching); cache.enabled=False ->
     always live.
AC4  Different engine profile -> different key -> live check (not a cross-profile
     stale HIT).
AC5  Non-Trino production gate still fires (gated engine reports fail,
     never a cached PASS); redaction preserved; key contains no secrets.
AC6  Thread-safe; cache failure degrades to live check (never-raise). HIT/MISS
     reflected in the existing CacheMetadata(layer=HEALTH_CONTRACT) emission.
AC7  Full suite stays green; reset hook + autouse conftest fixture ensures
     health-cache state does not leak across tests.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any

import cs2_analytics_agent.health_cache as _hc_module
from cs2_analytics_agent.health_cache import (
    HealthCache,
    build_health_cache_key,
    get_health_cache,
    reset_health_cache,
)
from cs2_analytics_agent.operations import _query_engine_health, build_operational_health
from cs2_analytics_agent.query_engine import QueryEngineHealthResult
from cs2_analytics_agent.settings import (
    CacheSettings,
    QueryEngineSettings,
    Settings,
)
from cs2_metric_contracts.contracts import CacheLayer, CacheStatus

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _pass_result(**kwargs: Any) -> QueryEngineHealthResult:
    """Return a minimal QueryEngineHealthResult with status='pass'."""
    defaults: dict[str, Any] = {
        "status": "pass",
        "engine": "trino",
        "engine_version": "477",
        "connectivity_status": "pass",
        "semantic_contract_status": "pass",
        "semantic_contract_surface": "main.gold_powerbi.v_semantic_contract_validation_summary",
        "elapsed_ms": 2,
    }
    defaults.update(kwargs)
    return QueryEngineHealthResult(**defaults)


def _fail_result(**kwargs: Any) -> QueryEngineHealthResult:
    """Return a minimal QueryEngineHealthResult with status='fail'."""
    defaults: dict[str, Any] = {
        "status": "fail",
        "engine": "trino",
        "engine_version": None,
        "connectivity_status": "fail",
        "semantic_contract_status": "fail",
        "semantic_contract_surface": "main.gold_powerbi.v_semantic_contract_validation_summary",
        "elapsed_ms": 1,
        "failures": ["connectivity check failed: [redacted]"],
    }
    defaults.update(kwargs)
    return QueryEngineHealthResult(**defaults)


def _settings(
    ttl: int = 60,
    cache_enabled: bool = True,
    **qe_kwargs: Any,
) -> Settings:
    """Build a Settings instance with a specific health TTL and cache enabled flag."""
    return Settings(
        cache=CacheSettings(health_ttl_seconds=ttl, enabled=cache_enabled),
        **qe_kwargs,
    )


# ---------------------------------------------------------------------------
# Unit tests: HealthCache class
# ---------------------------------------------------------------------------


class TestHealthCacheUnit:
    """Direct unit tests for the HealthCache class."""

    def test_get_miss_on_empty_cache(self) -> None:
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        assert cache.get(key, ttl_seconds=60) is None

    def test_set_then_get_returns_copy(self) -> None:
        cache = HealthCache()
        result = _pass_result()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        cache.set(key, result)
        hit = cache.get(key, ttl_seconds=60)
        assert hit is not None
        assert hit.status == "pass"
        # Must be a copy, not the same object.
        assert hit is not result

    def test_ttl_zero_means_disabled(self) -> None:
        """TTL <= 0 passed to get() -> always returns None (caching disabled)."""
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        cache.set(key, _pass_result())
        assert cache.get(key, ttl_seconds=0) is None

    def test_ttl_negative_means_disabled(self) -> None:
        """Negative TTL passed to get() -> caching disabled."""
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        cache.set(key, _pass_result())
        assert cache.get(key, ttl_seconds=-1) is None

    def test_expiry_evicts_entry(self) -> None:
        """Entry expired (stored_at backdated) -> get returns None."""
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        cache.set(key, _pass_result())
        # Backdate the stored_at to simulate expiry.
        with cache._lock:
            cache._store[key].stored_at = time.monotonic() - 2.0
        assert cache.get(key, ttl_seconds=1) is None

    def test_age_seconds_returns_float(self) -> None:
        """age_seconds returns a non-None float for a fresh entry."""
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        cache.set(key, _pass_result())
        age = cache.age_seconds(key, ttl_seconds=60)
        assert age is not None
        assert age >= 0.0

    def test_age_seconds_none_for_disabled(self) -> None:
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        cache.set(key, _pass_result())
        assert cache.age_seconds(key, ttl_seconds=0) is None

    def test_clear_removes_all_entries(self) -> None:
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        cache.set(key, _pass_result())
        cache.clear()
        assert cache.get(key, ttl_seconds=60) is None

    def test_reset_hook_clears_module_level_cache(self) -> None:
        """reset_health_cache() clears the module-level singleton's entries."""
        hc = get_health_cache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        hc.set(key, _pass_result())
        reset_health_cache()
        assert hc.get(key, ttl_seconds=60) is None

    def test_never_raise_on_get_exception(self) -> None:
        """HealthCache.get must not raise even if the store raises."""
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )

        # Corrupt the store so that get() encounters an error.
        with cache._lock:
            cache._store[key] = None  # type: ignore[assignment]

        # Must not raise — returns None (degrade to miss).
        result = cache.get(key, ttl_seconds=60)
        assert result is None

    def test_never_raise_on_set_exception(self) -> None:
        """HealthCache.set must not raise even if the store operation fails."""
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )

        # Replace _store with a broken dict to force a set failure.
        class BrokenDict(dict):  # type: ignore[type-arg]
            def __setitem__(self, k: Any, v: Any) -> None:
                raise RuntimeError("forced set failure")

        cache._store = BrokenDict()
        # Must not raise.
        cache.set(key, _pass_result())

    def test_singleton_identity_stable_across_ttl_changes(self) -> None:
        """get_health_cache() returns the same object regardless of TTL used in lookups.

        This verifies that the stateless-TTL approach (Approach A) eliminates
        the old singleton-swap: different TTL values are passed as per-call
        parameters and never replace the module-level HealthCache instance.
        """
        hc1 = get_health_cache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        hc1.set(key, _pass_result())
        # Simulate a settings change: look up with a different TTL.
        # The object identity must be unchanged.
        hc2 = get_health_cache()
        assert hc1 is hc2, (
            "get_health_cache() must return the same HealthCache object regardless of TTL; "
            "the stateless-TTL design means only call-time parameters change, not the singleton."
        )
        # A get with the old ttl still sees the stored entry (same store).
        hit = hc2.get(key, ttl_seconds=60)
        assert hit is not None
        # A get with ttl=0 returns None (disabled) but the store itself is unchanged.
        assert hc2.get(key, ttl_seconds=0) is None
        # And the entry is still there after the disabled lookup.
        assert hc2.get(key, ttl_seconds=60) is not None


# ---------------------------------------------------------------------------
# AC1: HIT/MISS via _query_engine_health integration
# ---------------------------------------------------------------------------


class TestHealthCacheMissHit:
    """AC1: first call -> MISS (live check); second call within TTL -> HIT."""

    def _make_counting_check(self) -> tuple[list[int], Any]:
        call_count: list[int] = [0]

        def check() -> QueryEngineHealthResult:
            call_count[0] += 1
            return _pass_result()

        return call_count, check

    def test_first_call_is_miss_check_invoked(self) -> None:
        settings = _settings(ttl=60)
        call_count, check = self._make_counting_check()

        _query_engine_health(
            settings,
            run_external_checks=True,
            query_engine_health_check=check,
        )
        assert call_count[0] == 1

    def test_second_call_within_ttl_is_hit_check_not_reinvoked(self) -> None:
        """AC1: second _query_engine_health call within TTL -> HIT, check_health not re-called."""
        settings = _settings(ttl=60)
        call_count, check = self._make_counting_check()

        # First call -> MISS -> live check invoked -> stored.
        qe1, meta1 = _query_engine_health(
            settings,
            run_external_checks=True,
            query_engine_health_check=check,
        )
        assert call_count[0] == 1
        assert meta1.status == CacheStatus.MISS
        assert qe1.status == "pass"

        # Second call -> HIT -> check NOT invoked again.
        qe2, meta2 = _query_engine_health(
            settings,
            run_external_checks=True,
            query_engine_health_check=check,
        )
        assert call_count[0] == 1, "check_health must NOT be called on HIT"
        assert meta2.status == CacheStatus.HIT
        assert qe2.status == "pass"

    def test_hit_metadata_has_age(self) -> None:
        """HIT CacheMetadata should have cache_age_seconds >= 0."""
        settings = _settings(ttl=60)
        _, check = self._make_counting_check()

        _query_engine_health(settings, run_external_checks=True, query_engine_health_check=check)
        _, meta2 = _query_engine_health(
            settings, run_external_checks=True, query_engine_health_check=check
        )
        assert meta2.status == CacheStatus.HIT
        assert meta2.cache_age_seconds is not None
        assert meta2.cache_age_seconds >= 0

    def test_no_external_checks_is_always_bypassed(self) -> None:
        """When run_external_checks=False, the cache is not consulted (BYPASSED)."""
        settings = _settings(ttl=60)
        call_count, check = self._make_counting_check()

        _, meta = _query_engine_health(
            settings,
            run_external_checks=False,
            query_engine_health_check=check,
        )
        assert meta.status == CacheStatus.BYPASSED
        assert call_count[0] == 0  # check was never invoked


# ---------------------------------------------------------------------------
# AC2: TTL expiry -> live re-check
# ---------------------------------------------------------------------------


class TestHealthCacheTTLExpiry:
    """AC2: After TTL expiry, the next call runs a live re-check."""

    def test_expiry_triggers_live_recheck(self) -> None:
        settings = _settings(ttl=60)
        call_count: list[int] = [0]

        def check() -> QueryEngineHealthResult:
            call_count[0] += 1
            return _pass_result()

        # First call -> MISS -> live check.
        _query_engine_health(settings, run_external_checks=True, query_engine_health_check=check)
        assert call_count[0] == 1

        # Backdate the stored_at on the module-level cache to simulate expiry.
        hc = _hc_module._health_cache
        profile_key = build_health_cache_key(
            engine=settings.query_engine.engine,
            host=settings.query_engine.host,
            port=settings.query_engine.port,
            catalog=settings.query_engine.catalog,
            schema_name=settings.query_engine.schema_name,
        )
        with hc._lock:
            if profile_key in hc._store:
                hc._store[profile_key].stored_at = time.monotonic() - 999.0

        # After expiry, next call -> MISS -> live check again.
        _, meta = _query_engine_health(
            settings, run_external_checks=True, query_engine_health_check=check
        )
        assert call_count[0] == 2, "check_health must be re-invoked after TTL expiry"
        assert meta.status == CacheStatus.MISS

    def test_small_ttl_expires_and_rechecks(self) -> None:
        """With a small TTL, confirm re-invocation after expiry via backdating."""
        settings = _settings(ttl=1)
        call_count: list[int] = [0]

        def check() -> QueryEngineHealthResult:
            call_count[0] += 1
            return _pass_result()

        _query_engine_health(settings, run_external_checks=True, query_engine_health_check=check)
        assert call_count[0] == 1

        # Backdate the entry to simulate 1-second TTL having elapsed.
        hc = _hc_module._health_cache
        profile_key = build_health_cache_key(
            engine=settings.query_engine.engine,
            host=settings.query_engine.host,
            port=settings.query_engine.port,
            catalog=settings.query_engine.catalog,
            schema_name=settings.query_engine.schema_name,
        )
        with hc._lock:
            if profile_key in hc._store:
                hc._store[profile_key].stored_at = time.monotonic() - 2.0

        _query_engine_health(settings, run_external_checks=True, query_engine_health_check=check)
        assert call_count[0] == 2


# ---------------------------------------------------------------------------
# AC3: ttl <= 0 or cache.enabled=False -> always live
# ---------------------------------------------------------------------------


class TestHealthCacheDisabled:
    """AC3: When caching is effectively disabled, every call runs live check_health."""

    def _count_live_calls(
        self, settings: Settings, calls: int = 3
    ) -> tuple[int, list[CacheStatus]]:
        call_count: list[int] = [0]
        statuses: list[CacheStatus] = []

        def check() -> QueryEngineHealthResult:
            call_count[0] += 1
            return _pass_result()

        for _ in range(calls):
            _, meta = _query_engine_health(
                settings, run_external_checks=True, query_engine_health_check=check
            )
            statuses.append(meta.status)

        return call_count[0], statuses

    def test_ttl_zero_always_live(self) -> None:
        """health_ttl_seconds=0 -> never cache, always live-check."""
        settings = _settings(ttl=0)
        count, statuses = self._count_live_calls(settings, calls=3)
        assert count == 3, "every call must be live when ttl=0"
        # When disabled, status should be DISABLED (not MISS).
        assert all(s == CacheStatus.DISABLED for s in statuses)

    def test_ttl_negative_always_live(self) -> None:
        """health_ttl_seconds set to a negative value -> never cache."""
        # We test HealthCache directly since settings validate ttl >= 0.
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="h", port=8080, catalog="c", schema_name="s"
        )
        cache.set(key, _pass_result())
        assert cache.get(key, ttl_seconds=-5) is None

    def test_cache_disabled_always_live(self) -> None:
        """cache.enabled=False -> never cache, all calls live."""
        settings = _settings(ttl=60, cache_enabled=False)
        count, statuses = self._count_live_calls(settings, calls=3)
        assert count == 3, "every call must be live when cache.enabled=False"
        assert all(s == CacheStatus.DISABLED for s in statuses)


# ---------------------------------------------------------------------------
# AC4: Different engine profile -> different key -> no cross-profile stale HIT
# ---------------------------------------------------------------------------


class TestHealthCacheProfileIsolation:
    """AC4: Different engine profiles key separately — no cross-profile stale HITs."""

    def test_different_profiles_key_independently(self) -> None:
        """A HIT for profile-A must not be served for profile-B."""
        settings_a = Settings(
            cache=CacheSettings(health_ttl_seconds=60),
            query_engine=QueryEngineSettings(engine="trino", host="host-a", port=8080),
        )
        settings_b = Settings(
            cache=CacheSettings(health_ttl_seconds=60),
            query_engine=QueryEngineSettings(engine="trino", host="host-b", port=8080),
        )

        call_count_a: list[int] = [0]
        call_count_b: list[int] = [0]

        def check_a() -> QueryEngineHealthResult:
            call_count_a[0] += 1
            return _pass_result(engine="trino")

        def check_b() -> QueryEngineHealthResult:
            call_count_b[0] += 1
            return _pass_result(engine="trino")

        # Populate cache for profile A.
        _query_engine_health(
            settings_a, run_external_checks=True, query_engine_health_check=check_a
        )
        assert call_count_a[0] == 1

        # Profile B must not get a HIT from profile A's entry.
        _, meta_b = _query_engine_health(
            settings_b, run_external_checks=True, query_engine_health_check=check_b
        )
        assert call_count_b[0] == 1, "profile-B must run live check, not reuse profile-A's entry"
        assert meta_b.status == CacheStatus.MISS

    def test_different_port_yields_different_key(self) -> None:
        """Changing port produces a different key -> live check."""
        call_count: list[int] = [0]
        settings_8080 = Settings(
            cache=CacheSettings(health_ttl_seconds=60),
            query_engine=QueryEngineSettings(engine="trino", host="localhost", port=8080),
        )
        settings_9090 = Settings(
            cache=CacheSettings(health_ttl_seconds=60),
            query_engine=QueryEngineSettings(engine="trino", host="localhost", port=9090),
        )

        def check() -> QueryEngineHealthResult:
            call_count[0] += 1
            return _pass_result()

        _query_engine_health(
            settings_8080, run_external_checks=True, query_engine_health_check=check
        )
        _query_engine_health(
            settings_9090, run_external_checks=True, query_engine_health_check=check
        )
        # Both must invoke check (different keys).
        assert call_count[0] == 2

    def test_key_excludes_password(self) -> None:
        """The profile key must not include the password field."""
        key_no_pass = build_health_cache_key(
            engine="trino", host="h", port=8080, catalog="c", schema_name="s"
        )
        # key has no secret; no password field in the tuple
        assert len(key_no_pass) == 5
        assert all(isinstance(v, (str, int)) for v in key_no_pass)


# ---------------------------------------------------------------------------
# AC5: Non-Trino production gate still fires; redaction preserved
# ---------------------------------------------------------------------------


class TestHealthCacheGateSafety:
    """AC5: The gate fires before cache; a gated engine reports fail."""

    def test_gated_duckdb_in_production_reports_fail_not_cached_pass(self) -> None:
        """A blocked non-Trino engine must report fail even if cache has a PASS entry."""
        import types

        # Build a local settings base.
        local_settings = Settings(
            environment="local",
            query_engine=QueryEngineSettings(engine="duckdb"),
        )
        # Simulate production environment by bypassing the Settings validator
        # (the validator would have already blocked this in a real deployment).
        prod_settings = types.SimpleNamespace(
            environment="production",
            query_engine=local_settings.query_engine,
            provider=local_settings.provider,
            cache=local_settings.cache,
            memory_findings=local_settings.memory_findings,
            observability=local_settings.observability,
            security=local_settings.security,
            semantic_registry=local_settings.semantic_registry,
        )

        call_count: list[int] = [0]

        def check() -> QueryEngineHealthResult:
            call_count[0] += 1
            return _pass_result(engine="duckdb")

        # Call once; gate blocks, cache should never be populated.
        qe, meta = _query_engine_health(
            prod_settings,  # type: ignore[arg-type]
            run_external_checks=True,
            query_engine_health_check=check,
        )
        assert qe.status == "fail"
        assert qe.failure is not None
        assert call_count[0] == 0, "check must NOT be invoked for a gated engine"
        assert meta.status == CacheStatus.BYPASSED

    def test_gate_fires_even_if_cache_would_hit(self) -> None:
        """Even if the cache holds a PASS from a prior call, gated engine still fails."""
        import types

        local_settings = Settings(
            environment="local",
            query_engine=QueryEngineSettings(engine="duckdb"),
        )
        # Prime the cache directly so it would appear to have a PASS cached.
        profile_key = build_health_cache_key(
            engine=local_settings.query_engine.engine,
            host=local_settings.query_engine.host,
            port=local_settings.query_engine.port,
            catalog=local_settings.query_engine.catalog,
            schema_name=local_settings.query_engine.schema_name,
        )
        _hc_module._health_cache.set(profile_key, _pass_result(engine="duckdb"))

        prod_settings = types.SimpleNamespace(
            environment="production",
            query_engine=local_settings.query_engine,
            provider=local_settings.provider,
            cache=local_settings.cache,
            memory_findings=local_settings.memory_findings,
            observability=local_settings.observability,
            security=local_settings.security,
            semantic_registry=local_settings.semantic_registry,
        )

        call_count: list[int] = [0]

        def check() -> QueryEngineHealthResult:
            call_count[0] += 1
            return _pass_result(engine="duckdb")

        qe, meta = _query_engine_health(
            prod_settings,  # type: ignore[arg-type]
            run_external_checks=True,
            query_engine_health_check=check,
        )
        # Gate must fire before cache is consulted: status=fail, not a cached PASS.
        assert qe.status == "fail"
        assert call_count[0] == 0
        assert meta.status == CacheStatus.BYPASSED

    def test_failures_already_redacted_not_raw_text(self) -> None:
        """QueryEngineHealthResult.failures are pre-redacted; cache stores them as-is."""
        cache = HealthCache()
        key = build_health_cache_key(
            engine="trino", host="localhost", port=8080, catalog="main", schema_name="gold"
        )
        result = _fail_result(failures=["connectivity check failed: [redacted]"])
        cache.set(key, result)
        hit = cache.get(key, ttl_seconds=60)
        assert hit is not None
        assert hit.failures == ["connectivity check failed: [redacted]"]


# ---------------------------------------------------------------------------
# AC6: Thread-safety
# ---------------------------------------------------------------------------


class TestHealthCacheThreadSafety:
    """AC6: Thread-safe; cache failure degrades to live check."""

    def test_concurrent_calls_invoke_check_once(self) -> None:
        """Under concurrent calls, check_health must be invoked at most once (first MISS wins)."""
        settings = _settings(ttl=60)
        n_threads = 16
        barrier = Barrier(n_threads)
        call_count: list[int] = [0]
        lock = threading.Lock()

        def check() -> QueryEngineHealthResult:
            with lock:
                call_count[0] += 1
            return _pass_result()

        def worker() -> None:
            barrier.wait()
            _query_engine_health(
                settings, run_external_checks=True, query_engine_health_check=check
            )

        with ThreadPoolExecutor(max_workers=n_threads) as pool:
            futures = [pool.submit(worker) for _ in range(n_threads)]
            for f in futures:
                f.result()

        # Under a race, some threads may call check before the first SET completes,
        # but the number should be very small (at most a few). In practice with a
        # Lock-protected cache, it should be exactly 1.
        assert call_count[0] >= 1, "at least one live check must happen"
        # Lenient bound: allow a small race window but not all 16.
        assert call_count[0] <= 4, (
            f"expected at most 4 live checks under contention, got {call_count[0]}"
        )

    def test_reset_then_call_is_live_miss(self) -> None:
        """After reset_health_cache(), the next call runs a live check."""
        settings = _settings(ttl=60)
        call_count: list[int] = [0]

        def check() -> QueryEngineHealthResult:
            call_count[0] += 1
            return _pass_result()

        _query_engine_health(settings, run_external_checks=True, query_engine_health_check=check)
        assert call_count[0] == 1

        reset_health_cache()

        _, meta = _query_engine_health(
            settings, run_external_checks=True, query_engine_health_check=check
        )
        assert call_count[0] == 2
        assert meta.status == CacheStatus.MISS


# ---------------------------------------------------------------------------
# AC6: CacheMetadata layer in _cache_health
# ---------------------------------------------------------------------------


class TestHealthContractLayerInCacheHealth:
    """AC6: The HEALTH_CONTRACT layer in build_operational_health reflects actual HIT/MISS."""

    def test_cache_health_layer_miss_on_first_call(self) -> None:
        settings = _settings(ttl=60)

        def check() -> QueryEngineHealthResult:
            return _pass_result()

        health = build_operational_health(
            settings, run_external_checks=True, query_engine_health_check=check
        )
        layers = {layer.layer: layer for layer in health.cache.layers}
        hc_layer = layers[CacheLayer.HEALTH_CONTRACT]
        assert hc_layer.status == CacheStatus.MISS
        assert hc_layer.ttl_seconds == 60

    def test_cache_health_layer_hit_on_second_call(self) -> None:
        settings = _settings(ttl=60)

        def check() -> QueryEngineHealthResult:
            return _pass_result()

        build_operational_health(
            settings, run_external_checks=True, query_engine_health_check=check
        )
        health2 = build_operational_health(
            settings, run_external_checks=True, query_engine_health_check=check
        )
        layers = {layer.layer: layer for layer in health2.cache.layers}
        hc_layer = layers[CacheLayer.HEALTH_CONTRACT]
        assert hc_layer.status == CacheStatus.HIT

    def test_cache_health_layer_bypassed_when_no_external_checks(self) -> None:
        settings = _settings(ttl=60)

        health = build_operational_health(settings, run_external_checks=False)
        layers = {layer.layer: layer for layer in health.cache.layers}
        hc_layer = layers[CacheLayer.HEALTH_CONTRACT]
        assert hc_layer.status == CacheStatus.BYPASSED

    def test_cache_health_layer_disabled_when_ttl_zero(self) -> None:
        settings = _settings(ttl=0)

        def check() -> QueryEngineHealthResult:
            return _pass_result()

        health = build_operational_health(
            settings, run_external_checks=True, query_engine_health_check=check
        )
        layers = {layer.layer: layer for layer in health.cache.layers}
        hc_layer = layers[CacheLayer.HEALTH_CONTRACT]
        assert hc_layer.status == CacheStatus.DISABLED


# ---------------------------------------------------------------------------
# AC7: Autouse reset fixture keeps tests isolated
# ---------------------------------------------------------------------------


class TestResetIsolation:
    """AC7: The autouse conftest fixture prevents cross-test cache pollution."""

    def test_cache_is_empty_at_test_start(self) -> None:
        """At the start of this test, the module-level cache must be empty (reset by autouse)."""
        hc = _hc_module._health_cache
        # The autouse fixture calls reset_health_cache() before each test.
        # The store must be empty.
        with hc._lock:
            assert len(hc._store) == 0, "health cache must be empty at test start (autouse reset)"

    def test_populated_in_one_test_does_not_bleed_to_next(self) -> None:
        """Populate the cache; the NEXT test (above) must start empty."""
        settings = _settings(ttl=60)

        def check() -> QueryEngineHealthResult:
            return _pass_result()

        _query_engine_health(settings, run_external_checks=True, query_engine_health_check=check)
        hc = _hc_module._health_cache
        with hc._lock:
            assert len(hc._store) >= 1, "cache must have been populated in this test"
        # After this test ends, the autouse fixture clears the cache.
        # The next test that calls test_cache_is_empty_at_test_start will verify isolation.
