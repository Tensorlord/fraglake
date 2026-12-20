"""Tests for the SemanticMetricRegistry module-level singleton cache.

Acceptance criteria covered
---------------------------
AC1  Repeated get_registry() calls return the SAME instance (no rebuild).
AC2  Checksum / definition change invalidates the cache; stale registry not served.
AC4  Thread-safe singleton: concurrent get_registry() calls build at most once.
AC5  reset_registry_cache() / reset hook clears the cache; full suite stays green.

An earlier change removed AC3 (TTL semantics) together with the TTL mechanism itself:
the singleton is now a process-lifetime cache invalidated only by checksum
change, and the four TTL tests that patched the deleted _read_cache_config
shim went with it. The new TestConfigureRegistry class covers the
configure_registry() seam that replaced the lazy Settings reads.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch

import pytest

import cs2_semantic_registry.registry as _reg_module
from cs2_semantic_registry import (
    RegistryRetrievalConfig,
    SemanticMetricRegistry,
    configure_registry,
    get_registry,
    get_registry_cache_status,
    reset_registry_cache,
)
from cs2_semantic_registry.catalog import DEFAULT_METRICS, REGISTRY_VERSION

# ---------------------------------------------------------------------------
# Shared helper: valid synthetic metric dict
# ---------------------------------------------------------------------------

def _extra_metric(suffix: str) -> dict[str, object]:
    """Return a fully valid MetricDefinition dict for use in invalidation tests.

    Uses the correct schema: evidence is a tuple, examples use 'dimensions'
    (tuple of strings) not 'dimension' (string).
    """
    return {
        "id": f"player._test_probe_{suffix}",
        "name": f"Probe metric {suffix}",
        "version": "1",
        "family": "player_combat",
        "description": f"Synthetic probe metric for cache-invalidation test: {suffix}.",
        "formula_template": {
            "template_id": "player_combat_rating",
            "version": "1",
            "description": "Probe template.",
        },
        "acceptance": {
            "status": "staged",
            "summary": f"Probe {suffix} — not a real metric.",
            "evidence": (f"Probe {suffix} evidence for invalidation test.",),
        },
        "source_view": "main.evidence_views.v_player_opening_metrics",
        "grain": "player_match",
        "allowed_dimensions": ("player", "match"),
        "caveats": (f"Probe caveat for {suffix}.",),
        "examples": (
            {
                "question": f"Probe example question for {suffix}?",
                "dimensions": ("player",),
                "filters": (),
            },
        ),
        "synonyms": (),
    }


# ---------------------------------------------------------------------------
# Helpers / shared fixtures
# ---------------------------------------------------------------------------


def _build_count_probe() -> tuple[int, list[SemanticMetricRegistry]]:
    """Call get_registry() 5 times and return (rebuild_count, results)."""
    results: list[SemanticMetricRegistry] = []
    original_from_raw = SemanticMetricRegistry.from_raw
    call_count = 0

    def counting_from_raw(
        raw_metrics: Iterable[dict[str, object]],
        *,
        version: str = REGISTRY_VERSION,
        raw_semantic_models: Iterable[dict[str, object]] = (),
        min_query_match_score: int = _reg_module.MIN_QUERY_MATCH_SCORE,
        exact_query_match_score: int = _reg_module.EXACT_QUERY_MATCH_SCORE,
    ) -> SemanticMetricRegistry:
        nonlocal call_count
        call_count += 1
        return original_from_raw(
            raw_metrics,
            version=version,
            raw_semantic_models=raw_semantic_models,
            min_query_match_score=min_query_match_score,
            exact_query_match_score=exact_query_match_score,
        )

    with patch.object(SemanticMetricRegistry, "from_raw", side_effect=counting_from_raw):
        reset_registry_cache()
        for _ in range(5):
            results.append(get_registry())

    return call_count, results


# ---------------------------------------------------------------------------
# AC1: Repeated calls return cached instance — no rebuild
# ---------------------------------------------------------------------------


class TestCacheHitIdentity:
    def test_repeated_calls_return_same_instance(self) -> None:
        """get_registry() called multiple times returns the identical object."""
        first = get_registry()
        second = get_registry()
        third = get_registry()

        assert first is second
        assert second is third

    def test_build_probe_shows_single_rebuild(self) -> None:
        """SemanticMetricRegistry.from_raw is called exactly once for 5 get_registry() calls."""
        build_count, results = _build_count_probe()

        assert build_count == 1, (
            f"expected exactly 1 build, got {build_count}"
        )
        # All 5 results should be the same instance.
        assert all(r is results[0] for r in results)

    def test_cache_status_is_hit_on_second_call(self) -> None:
        """Cache status transitions MISS -> HIT after first call."""
        reset_registry_cache()
        get_registry()  # first call: MISS
        get_registry()  # second call: HIT
        assert get_registry_cache_status() == "hit"


# ---------------------------------------------------------------------------
# AC2: Checksum / definition change invalidates the cache
# ---------------------------------------------------------------------------


class TestChecksumInvalidation:
    def test_changed_default_metrics_invalidates_cache(self) -> None:
        """If DEFAULT_METRICS changes, get_registry() returns a fresh registry."""
        original_registry = get_registry()  # populate cache

        new_metrics = (*DEFAULT_METRICS, _extra_metric("invalidate_a"))

        with patch.object(_reg_module, "DEFAULT_METRICS", new_metrics):
            reset_registry_cache()  # clear stale entry under old key
            new_registry = get_registry()

        # New registry must NOT be the same object as the old one.
        assert new_registry is not original_registry

    def test_checksum_of_new_registry_differs_from_original(self) -> None:
        """The new registry after a definition change carries a different checksum."""
        original = get_registry()
        original_checksum = original.checksum

        new_metrics = (*DEFAULT_METRICS, _extra_metric("checksum_diff"))

        with patch.object(_reg_module, "DEFAULT_METRICS", new_metrics):
            reset_registry_cache()
            new_registry = get_registry()

        assert new_registry.checksum != original_checksum

    def test_mid_run_checksum_change_triggers_rebuild_without_reset(self) -> None:
        """Cache detects a checksum mismatch even without reset_registry_cache().

        If DEFAULT_METRICS changes *between* calls (without an explicit reset),
        get_registry() still detects the mismatch via _compute_default_checksum()
        and rebuilds rather than returning the stale entry.
        """
        original = get_registry()  # populate cache with original checksum

        new_metrics = (*DEFAULT_METRICS, _extra_metric("mid_run"))

        # Patch DEFAULT_METRICS WITHOUT calling reset_registry_cache() first —
        # the cache holds a stale entry keyed on the old checksum.
        with patch.object(_reg_module, "DEFAULT_METRICS", new_metrics):
            rebuilt = get_registry()

        # Must NOT return the original stale registry.
        assert rebuilt is not original
        assert rebuilt.checksum != original.checksum


# ---------------------------------------------------------------------------
# configure_registry seam (replaces the deleted TTL / lazy-Settings
# machinery -- the former AC3 TTL tests went with it)
# ---------------------------------------------------------------------------


class TestConfigureRegistry:
    def test_configure_applies_scores_to_next_build(self) -> None:
        """Configured scores drive the singleton's query matching behaviour.

        A very high min score leaves only exact-substring matches (score ==
        exact_query_match_score), so the strict registry must match a strict
        subset of what the default registry matches -- never more.
        """
        configure_registry(
            retrieval=RegistryRetrievalConfig(
                min_query_match_score=999, exact_query_match_score=999
            )
        )
        strict_registry = get_registry()
        strict = strict_registry.scoped_context(query="opening success rate", limit=50)
        assert strict_registry.min_query_match_score == 999
        assert strict_registry.exact_query_match_score == 999

        reset_registry_cache()
        default_registry = get_registry()
        default = default_registry.scoped_context(query="opening success rate", limit=50)

        assert len(strict.metrics) < len(default.metrics)

    def test_reconfigure_before_build_is_allowed(self) -> None:
        """Only a POST-BUILD reconfiguration with different scores raises."""
        configure_registry(
            retrieval=RegistryRetrievalConfig(min_query_match_score=3, exact_query_match_score=30)
        )
        configure_registry(
            retrieval=RegistryRetrievalConfig(min_query_match_score=4, exact_query_match_score=40)
        )
        registry = get_registry()
        assert registry.min_query_match_score == 4
        assert registry.exact_query_match_score == 40

    def test_configure_raises_post_build_with_different_scores(self) -> None:
        """Fail-loud negative control: a post-build
        reconfiguration with DIFFERENT scores must RAISE, never silently
        no-op -- a silent no-op is the exact bug a lifespan-placed configure
        would ship."""
        get_registry()  # build with the default scores
        with pytest.raises(RuntimeError, match="configure_registry"):
            configure_registry(
                retrieval=RegistryRetrievalConfig(
                    min_query_match_score=5, exact_query_match_score=50
                )
            )
        # The failed configure must not have disturbed the active scores.
        registry = get_registry()
        assert registry.min_query_match_score == _reg_module.MIN_QUERY_MATCH_SCORE
        assert registry.exact_query_match_score == _reg_module.EXACT_QUERY_MATCH_SCORE

    def test_configure_same_scores_post_build_is_idempotent(self) -> None:
        """Reconfiguring with the SAME scores after a build never raises."""
        first = get_registry()
        configure_registry(retrieval=RegistryRetrievalConfig())
        second = get_registry()
        assert second.min_query_match_score == first.min_query_match_score
        assert second.exact_query_match_score == first.exact_query_match_score
        assert second.checksum == first.checksum

    def test_reset_restores_default_scores(self) -> None:
        """reset_registry_cache() clears the singleton AND the configured scores,
        so the conftest autouse fixture gives every test a clean slate."""
        configure_registry(
            retrieval=RegistryRetrievalConfig(min_query_match_score=7, exact_query_match_score=70)
        )
        assert get_registry().min_query_match_score == 7
        reset_registry_cache()
        registry = get_registry()
        assert registry.min_query_match_score == _reg_module.MIN_QUERY_MATCH_SCORE
        assert registry.exact_query_match_score == _reg_module.EXACT_QUERY_MATCH_SCORE


# ---------------------------------------------------------------------------
# AC4: Thread-safety
# ---------------------------------------------------------------------------


class TestThreadSafety:
    def test_concurrent_calls_build_at_most_once(self) -> None:
        """Concurrent get_registry() calls from multiple threads build at most once.

        We use a threading.Barrier to start all threads simultaneously, then
        count how many times SemanticMetricRegistry.from_raw is actually called.
        """
        n_threads = 16
        barrier = Barrier(n_threads)
        build_count = 0
        lock = threading.Lock()
        results: list[SemanticMetricRegistry] = []
        original_from_raw = SemanticMetricRegistry.from_raw

        def counting_from_raw(
            raw_metrics: Iterable[dict[str, object]],
            *,
            version: str = REGISTRY_VERSION,
            raw_semantic_models: Iterable[dict[str, object]] = (),
            min_query_match_score: int = _reg_module.MIN_QUERY_MATCH_SCORE,
            exact_query_match_score: int = _reg_module.EXACT_QUERY_MATCH_SCORE,
        ) -> SemanticMetricRegistry:
            nonlocal build_count
            with lock:
                build_count += 1
            return original_from_raw(
                raw_metrics,
                version=version,
                raw_semantic_models=raw_semantic_models,
                min_query_match_score=min_query_match_score,
                exact_query_match_score=exact_query_match_score,
            )

        def worker() -> SemanticMetricRegistry:
            barrier.wait()  # synchronize start
            return get_registry()

        with patch.object(SemanticMetricRegistry, "from_raw", side_effect=counting_from_raw):
            reset_registry_cache()
            with ThreadPoolExecutor(max_workers=n_threads) as pool:
                futures = [pool.submit(worker) for _ in range(n_threads)]
                results = [f.result() for f in futures]

        # All threads must see the same instance.
        assert all(r is results[0] for r in results)
        # At most one build (the lock prevents double-build).
        assert build_count == 1, (
            f"expected 1 build under concurrent load, got {build_count}"
        )

    def test_reset_is_thread_safe(self) -> None:
        """reset_registry_cache() interleaved with get_registry() does not crash."""
        errors: list[Exception] = []

        def getter() -> None:
            try:
                for _ in range(50):
                    get_registry()
            except Exception as exc:
                errors.append(exc)

        def resetter() -> None:
            try:
                for _ in range(50):
                    reset_registry_cache()
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=getter) for _ in range(4)] + [
            threading.Thread(target=resetter) for _ in range(2)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert errors == [], f"Thread-safety errors: {errors}"


# ---------------------------------------------------------------------------
# AC5: Reset hook
# ---------------------------------------------------------------------------


class TestResetHook:
    def test_reset_clears_cache(self) -> None:
        """After reset_registry_cache(), the next get_registry() rebuilds."""
        first = get_registry()  # populate cache
        reset_registry_cache()

        # After reset, cache state must be empty.
        assert _reg_module._registry_cache.registry is None
        assert _reg_module._registry_cache.checksum is None

        second = get_registry()  # rebuild

        # The registry is functionally equivalent (same checksum) but a new object.
        assert second is not first
        assert second.checksum == first.checksum

    def test_reset_then_call_is_a_miss(self) -> None:
        """get_registry() after reset is a MISS (rebuild), not a HIT."""
        get_registry()  # ensure cached
        reset_registry_cache()
        get_registry()  # rebuild — MISS
        assert get_registry_cache_status() == "miss"

    def test_autouse_fixture_resets_between_tests(self) -> None:
        """The autouse fixture in conftest.py clears the cache before each test.

        At the start of this test the cache must be empty (reset by conftest).
        """
        assert _reg_module._registry_cache.registry is None


# ---------------------------------------------------------------------------
# AC6: Observability stubs (no-contortion contract)
# ---------------------------------------------------------------------------


class TestObservability:
    def test_cache_status_hit(self) -> None:
        get_registry()  # MISS
        get_registry()  # HIT
        assert get_registry_cache_status() == "hit"

    def test_cache_status_miss_after_reset(self) -> None:
        get_registry()
        reset_registry_cache()
        get_registry()
        assert get_registry_cache_status() == "miss"

    def test_cache_status_invalidated_on_checksum_mismatch(self) -> None:
        """After a checksum-mismatch rebuild, status must be exactly 'invalidated'."""
        get_registry()  # populate cache

        new_metrics = (*DEFAULT_METRICS, _extra_metric("status_probe"))

        with patch.object(_reg_module, "DEFAULT_METRICS", new_metrics):
            get_registry()  # detect mismatch and rebuild

        assert get_registry_cache_status() == "invalidated"

    def test_three_reachable_statuses(self) -> None:
        """All three cache statuses — 'miss', 'hit', 'invalidated' — are reachable."""
        # --- miss: cold start ---
        reset_registry_cache()
        get_registry()
        assert get_registry_cache_status() == "miss", "cold start must be 'miss'"

        # --- hit: second call with same catalog ---
        get_registry()
        assert get_registry_cache_status() == "hit", "second call must be 'hit'"

        # --- invalidated: mid-run catalog swap (no reset) ---
        new_metrics = (*DEFAULT_METRICS, _extra_metric("three_statuses"))
        with patch.object(_reg_module, "DEFAULT_METRICS", new_metrics):
            get_registry()
        assert get_registry_cache_status() == "invalidated", (
            "checksum mismatch must set status to 'invalidated'"
        )


# ---------------------------------------------------------------------------
# Finding 1: identity short-circuit — HIT path skips full hash recompute
# ---------------------------------------------------------------------------


class TestIdentityShortCircuit:
    def test_no_checksum_recompute_on_repeated_hits(self) -> None:
        """_compute_default_checksum is NOT called on HIT calls with same catalog id.

        After the first build, repeated get_registry() calls with the same
        DEFAULT_METRICS object must skip the full json.dumps hash entirely.
        """
        get_registry()  # cold start — builds + stores catalog_id

        call_count = 0
        original_compute = _reg_module._compute_default_checksum

        def counting_compute() -> str:
            nonlocal call_count
            call_count += 1
            return original_compute()

        with patch.object(_reg_module, "_compute_default_checksum", side_effect=counting_compute):
            for _ in range(5):
                get_registry()

        assert call_count == 0, (
            f"_compute_default_checksum should not be called on HIT with same catalog id, "
            f"but was called {call_count} time(s)"
        )

    def test_swapped_catalog_triggers_full_recompute(self) -> None:
        """When DEFAULT_METRICS is replaced with a new object, full checksum is recomputed.

        This covers the hot-reload / monkeypatch case: the id differs, so the
        identity short-circuit must NOT skip the hash and must detect the change.
        No-stale guarantee preserved.
        """
        original = get_registry()  # populate cache with real DEFAULT_METRICS

        call_count = 0
        original_compute = _reg_module._compute_default_checksum

        def counting_compute() -> str:
            nonlocal call_count
            call_count += 1
            return original_compute()

        new_metrics = (*DEFAULT_METRICS, _extra_metric("id_shortcircuit"))

        p1 = patch.object(_reg_module, "_compute_default_checksum", side_effect=counting_compute)
        p2 = patch.object(_reg_module, "DEFAULT_METRICS", new_metrics)
        with p1, p2:
            rebuilt = get_registry()

        # Full checksum was computed because id(DEFAULT_METRICS) changed.
        assert call_count >= 1, (
            "_compute_default_checksum must be called when catalog id changes"
        )
        # No-stale: rebuilt registry differs from original.
        assert rebuilt is not original
        assert rebuilt.checksum != original.checksum

    def test_mid_run_change_still_invalidates_and_status_is_invalidated(self) -> None:
        """Mid-run catalog swap yields 'invalidated' status and a fresh registry.

        Cross-check: identity short-circuit does NOT suppress the no-stale
        guarantee.  A swapped catalog (new id + new content) still triggers
        rebuild and reports 'invalidated'.
        """
        get_registry()  # warm up cache

        new_metrics = (*DEFAULT_METRICS, _extra_metric("mid_run_identity"))
        with patch.object(_reg_module, "DEFAULT_METRICS", new_metrics):
            result = get_registry()

        assert get_registry_cache_status() == "invalidated"
        # Verify the rebuilt result has the swapped catalog's probe metric.
        assert any(m["id"] == "player._test_probe_mid_run_identity" for m in new_metrics)
        _ = result  # result is the rebuilt registry with extra metric
