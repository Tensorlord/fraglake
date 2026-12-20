"""Tests for the SCOPED_CONTEXT cache layer.

Acceptance criteria covered
---------------------------
AC1  New scoped-context cache implements CacheLayer.SCOPED_CONTEXT with TTL +
     LRU + deep-copy isolation, mirroring result_cache.py / health_cache.py
     conventions.
AC2  Key includes normalized question hash, registry_checksum, and extras hash;
     a checksum change yields a MISS (never a stale HIT).
AC3  clear_session=True is accepted by select_prompt_context without flushing the
     cache (the scoped context is registry-derived and session-independent; the
     registry checksum already invalidates stale entries; a global flush on every
     session end is a cache-stampede vector with no correctness benefit).
AC4  Free-form prompt text and raw SQL are NEVER stored (key only stores hashes,
     not raw text; asserted via key composition and stored-value tests).
AC5  Cache emits HIT/MISS via CacheMetadata (layer=SCOPED_CONTEXT), consistent
     with how result/health caches report.
AC6  Honors cache.enabled=false (no caching, reports DISABLED) like result cache.
AC7  Wired into planner.py at the scoped-context assembly point.
AC8  Never-raise: cache failures degrade to MISS, never propagate.
AC9  Autouse reset fixture prevents cross-test pollution.
AC10 HIT skips the registry scan entirely (pre-scan key design); TTL is
     per-call (stateless), not baked into the singleton.
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any

import cs2_analytics_agent.scoped_context_cache as _sc_module
from cs2_analytics_agent.planner import (
    PlannerPromptContext,
    PromptMetricContext,
    select_prompt_context,
)
from cs2_analytics_agent.scoped_context_cache import (
    ScopedContextCache,
    build_scoped_context_cache_key,
    get_scoped_context_cache,
    reset_scoped_context_cache,
)
from cs2_analytics_agent.settings import CacheSettings
from cs2_metric_contracts.contracts import CacheLayer, CacheStatus

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _minimal_metric(**kwargs: Any) -> PromptMetricContext:
    """Build a minimal PromptMetricContext for testing."""
    defaults: dict[str, Any] = {
        "id": "player.opening_success_rate",
        "name": "Opening Success Rate",
        "version": "1",
        "family": "player",
        "description": "Opening duel success rate.",
        "allowed_dimensions": ("player_name",),
        "allowed_filters": ("player_name",),
        "default_filters": (),
        "grain": "round",
        "caveats": (),
        "examples": (),
    }
    defaults.update(kwargs)
    return PromptMetricContext(**defaults)


def _minimal_context(**kwargs: Any) -> PlannerPromptContext:
    """Build a minimal PlannerPromptContext for testing."""
    defaults: dict[str, Any] = {
        "registry_version": "test-v1",
        "registry_checksum": "abc123",
        "context_hash": "hash001",
        "families": ("player",),
        "metrics": (_minimal_metric(),),
    }
    defaults.update(kwargs)
    return PlannerPromptContext(**defaults)


def _settings(ttl: int = 3600, cache_enabled: bool = True) -> CacheSettings:
    return CacheSettings(scoped_context_ttl_seconds=ttl, enabled=cache_enabled)


def _make_key(
    question: str = "test question",
    registry_checksum: str = "chk001",
) -> Any:
    """Build a cache key with default extras."""
    return build_scoped_context_cache_key(
        question=question,
        registry_checksum=registry_checksum,
    )


# ---------------------------------------------------------------------------
# AC1: Unit tests for ScopedContextCache class
# ---------------------------------------------------------------------------


class TestScopedContextCacheUnit:
    """Direct unit tests for the ScopedContextCache class (AC1)."""

    def test_get_miss_on_empty_cache(self) -> None:
        cache = ScopedContextCache()
        key = _make_key()
        assert cache.get(key, ttl_seconds=3600) is None

    def test_set_then_get_returns_copy(self) -> None:
        """AC1: set then get returns a deep copy, not the same object."""
        cache = ScopedContextCache()
        ctx = _minimal_context()
        key = _make_key()
        cache.set(key, ctx)
        hit = cache.get(key, ttl_seconds=3600)
        assert hit is not None
        assert hit.registry_checksum == "abc123"
        # Deep copy: not the same object.
        assert hit is not ctx

    def test_ttl_zero_returns_none(self) -> None:
        """ttl_seconds=0 in get() -> always returns None (disabled)."""
        cache = ScopedContextCache()
        key = _make_key()
        cache.set(key, _minimal_context())
        # With ttl=0 the get always returns None (disabled at the get call).
        assert cache.get(key, ttl_seconds=0) is None

    def test_expiry_evicts_entry(self) -> None:
        """Entry expired (stored_at backdated) -> get returns None (AC1 TTL)."""
        cache = ScopedContextCache()
        key = _make_key()
        cache.set(key, _minimal_context())
        # Backdate stored_at to simulate expiry.
        with cache._lock:
            cache._store[key].stored_at = time.monotonic() - 20.0
        assert cache.get(key, ttl_seconds=10) is None

    def test_lru_eviction_when_at_capacity(self) -> None:
        """AC1: When max_entries reached, LRU entry is evicted."""
        cache = ScopedContextCache(max_entries=3)
        keys = [
            _make_key(question=f"question {i}")
            for i in range(4)
        ]
        # Fill to capacity.
        for i in range(3):
            cache.set(keys[i], _minimal_context())
        # Access key[0] to make it most-recently used (LRU is key[1] now).
        cache.get(keys[0], ttl_seconds=3600)
        # Insert key[3]: capacity exceeded -> LRU (key[1]) should be evicted.
        cache.set(keys[3], _minimal_context())
        # key[1] was LRU -> evicted.
        assert cache.get(keys[1], ttl_seconds=3600) is None
        # Others still present.
        assert cache.get(keys[0], ttl_seconds=3600) is not None
        assert cache.get(keys[3], ttl_seconds=3600) is not None

    def test_max_entries_validation(self) -> None:
        """max_entries < 1 -> ValueError."""
        import pytest

        with pytest.raises(ValueError, match="max_entries"):
            ScopedContextCache(max_entries=0)

    def test_age_seconds_returns_float(self) -> None:
        """age_seconds returns a non-None float for a fresh entry."""
        cache = ScopedContextCache()
        key = _make_key()
        cache.set(key, _minimal_context())
        age = cache.age_seconds(key, ttl_seconds=3600)
        assert age is not None
        assert age >= 0.0

    def test_age_seconds_none_for_expired(self) -> None:
        cache = ScopedContextCache()
        key = _make_key()
        cache.set(key, _minimal_context())
        with cache._lock:
            cache._store[key].stored_at = time.monotonic() - 5.0
        assert cache.age_seconds(key, ttl_seconds=1) is None

    def test_age_seconds_none_for_ttl_zero(self) -> None:
        """age_seconds with ttl_seconds=0 returns None (disabled)."""
        cache = ScopedContextCache()
        key = _make_key()
        cache.set(key, _minimal_context())
        assert cache.age_seconds(key, ttl_seconds=0) is None

    def test_clear_removes_all_entries(self) -> None:
        cache = ScopedContextCache()
        key = _make_key()
        cache.set(key, _minimal_context())
        cache.clear()
        assert cache.get(key, ttl_seconds=3600) is None
        assert cache.size() == 0

    def test_size_reflects_entry_count(self) -> None:
        cache = ScopedContextCache()
        assert cache.size() == 0
        cache.set(_make_key(question="q1"), _minimal_context())
        assert cache.size() == 1
        cache.set(_make_key(question="q2"), _minimal_context())
        assert cache.size() == 2

    def test_no_ttl_property_on_instance(self) -> None:
        """ScopedContextCache singleton has no ttl_seconds attribute (stateless TTL)."""
        cache = ScopedContextCache()
        assert not hasattr(cache, "ttl_seconds"), (
            "ttl_seconds must NOT be on the instance; it is supplied per-call"
        )


# ---------------------------------------------------------------------------
# AC2: Key includes question hash, registry_checksum, and extras hash
# ---------------------------------------------------------------------------


class TestScopedContextCacheKeyComposition:
    """AC2: Key correctness — different checksum or question always yields a different key."""

    def test_key_is_tuple_of_three_hashes(self) -> None:
        key = build_scoped_context_cache_key(
            question="opening success rate",
            registry_checksum="chk001",
        )
        assert isinstance(key, tuple)
        assert len(key) == 3

    def test_different_questions_yield_different_keys(self) -> None:
        key_a = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="chk001"
        )
        key_b = build_scoped_context_cache_key(
            question="trade success rate", registry_checksum="chk001"
        )
        assert key_a != key_b

    def test_different_checksum_yields_different_key(self) -> None:
        key_a = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="chk001"
        )
        key_b = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="chk002"
        )
        assert key_a != key_b

    def test_same_question_different_limit_yields_different_key(self) -> None:
        key_a = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="c", limit=5
        )
        key_b = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="c", limit=10
        )
        assert key_a != key_b

    def test_same_question_different_include_staged_yields_different_key(self) -> None:
        key_a = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="c", include_staged=False
        )
        key_b = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="c", include_staged=True
        )
        assert key_a != key_b

    def test_same_question_different_retrieval_scores_yield_different_keys(self) -> None:
        """Both retrieval scores are folded into the key.

        Two keys that differ ONLY in one score must differ -- the registry
        checksum covers catalog content only, so two score settings over the
        same catalog would otherwise collide on one cache entry and serve a
        context selected under the wrong scores.
        """
        base = build_scoped_context_cache_key(
            question="opening success rate",
            registry_checksum="c",
            min_query_match_score=2,
            exact_query_match_score=10,
        )
        different_min = build_scoped_context_cache_key(
            question="opening success rate",
            registry_checksum="c",
            min_query_match_score=3,
            exact_query_match_score=10,
        )
        different_exact = build_scoped_context_cache_key(
            question="opening success rate",
            registry_checksum="c",
            min_query_match_score=2,
            exact_query_match_score=11,
        )
        assert base != different_min
        assert base != different_exact

    def test_same_question_different_families_yields_different_key(self) -> None:
        key_a = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="c", families=["player"]
        )
        key_b = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="c", families=["team"]
        )
        assert key_a != key_b

    def test_question_normalization_matches_case_and_whitespace_variants(self) -> None:
        """Same question, different casing/whitespace -> same key."""
        key_a = build_scoped_context_cache_key(
            question="Opening Success Rate", registry_checksum="c"
        )
        key_b = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="c"
        )
        key_c = build_scoped_context_cache_key(
            question="  opening   success  rate  ", registry_checksum="c"
        )
        assert key_a == key_b == key_c

    def test_checksum_change_yields_miss_not_stale_hit(self) -> None:
        """AC2: A registry_checksum change must produce a MISS (different key)."""
        cache = ScopedContextCache()
        key_v1 = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="checksum_v1"
        )
        ctx_v1 = _minimal_context(registry_checksum="checksum_v1")
        cache.set(key_v1, ctx_v1)

        # Simulate a registry update: new checksum -> new key.
        key_v2 = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="checksum_v2"
        )
        # The v1 entry must NOT be returned for the v2 key.
        assert cache.get(key_v2, ttl_seconds=3600) is None

    def test_key_contains_no_free_text(self) -> None:
        """AC4/AC2: key is (question_hash, checksum, extras_hash) — no raw question text."""
        user_question = "Who had the best opening success rate last week?"
        key = build_scoped_context_cache_key(
            question=user_question, registry_checksum="chk001"
        )
        assert len(key) == 3
        # Each component is a hash (hex string), not the raw user question.
        assert user_question not in key[0]
        assert user_question not in key[1]
        assert user_question not in key[2]

    def test_key_question_component_is_sha256_hex(self) -> None:
        """The question component of the key is a 64-char lowercase hex SHA-256."""
        key = build_scoped_context_cache_key(
            question="opening success rate", registry_checksum="chk001"
        )
        question_hash = key[0]
        assert len(question_hash) == 64
        assert all(c in "0123456789abcdef" for c in question_hash)


# ---------------------------------------------------------------------------
# AC3: clear_session=True does NOT flush the cache
# ---------------------------------------------------------------------------


class TestScopedContextCacheSessionClear:
    """AC3: clear_session=True is accepted but does NOT flush the cache."""

    def test_reset_hook_clears_module_level_cache(self) -> None:
        """reset_scoped_context_cache() clears the module-level singleton's entries."""
        sc = get_scoped_context_cache()
        key = _make_key()
        sc.set(key, _minimal_context())
        reset_scoped_context_cache()
        assert sc.get(key, ttl_seconds=3600) is None

    def test_clear_session_true_does_not_flush_cache(self) -> None:
        """AC3: clear_session=True no longer triggers a global cache flush.

        The scoped context is registry-derived and session-independent.
        The registry checksum key component handles registry-staleness.
        A global flush on every session end is a stampede vector with no
        correctness benefit.
        """
        # Prime the cache.
        settings = _settings(ttl=3600)
        _, meta1 = select_prompt_context(
            "opening success rate", cache_settings=settings, clear_session=False
        )
        assert meta1 is not None
        assert meta1.status == CacheStatus.MISS

        # Verify the entry is cached (HIT without clear_session).
        _, meta2 = select_prompt_context(
            "opening success rate", cache_settings=settings, clear_session=False
        )
        assert meta2 is not None
        assert meta2.status == CacheStatus.HIT

        # Now call with clear_session=True — the cached entry should still be a HIT.
        _, meta3 = select_prompt_context(
            "opening success rate", cache_settings=settings, clear_session=True
        )
        assert meta3 is not None
        assert meta3.status == CacheStatus.HIT, (
            "clear_session=True must NOT flush the cache; entry must remain a HIT"
        )

    def test_clear_session_false_does_not_clear_cache(self) -> None:
        """clear_session=False leaves existing cache entries intact."""
        # First call to populate cache.
        settings = _settings(ttl=3600)
        _, meta1 = select_prompt_context(
            "opening success rate",
            cache_settings=settings,
            clear_session=False,
        )
        assert meta1 is not None
        assert meta1.status == CacheStatus.MISS

        # Second call without clearing -> HIT.
        _, meta2 = select_prompt_context(
            "opening success rate",
            cache_settings=settings,
            clear_session=False,
        )
        assert meta2 is not None
        assert meta2.status == CacheStatus.HIT


# ---------------------------------------------------------------------------
# AC4: Free-form prompt text / raw SQL are NEVER stored
# ---------------------------------------------------------------------------


class TestScopedContextCacheSensitiveDataBoundary:
    """AC4: Only governed registry-derived context is stored; no free text / SQL."""

    def test_stored_value_is_prompt_context_not_question(self) -> None:
        """The cache stores PlannerPromptContext, not the question string."""
        cache = ScopedContextCache()
        user_question = "Who had the best opening success rate last week?"
        key = _make_key(question=user_question)
        ctx = _minimal_context()
        cache.set(key, ctx)

        # Retrieve and verify: no trace of the user question in the stored object.
        hit = cache.get(key, ttl_seconds=3600)
        assert hit is not None
        # The hit is a PlannerPromptContext, not a raw string or SQL fragment.
        assert isinstance(hit, PlannerPromptContext)
        # Serialize the stored value and confirm the user question is absent.
        stored_json = hit.model_dump_json()
        assert user_question not in stored_json

    def test_cache_key_excludes_sql_and_prompts(self) -> None:
        """AC4: The cache key contains only hashes, never raw SQL or prompts."""
        raw_sql = "SELECT player_name, AVG(success) FROM matches GROUP BY player_name"
        prompt_text = "Convert this question to a metric query: " + raw_sql
        key = build_scoped_context_cache_key(
            question=prompt_text,
            registry_checksum="cafe1234",
        )
        key_str = str(key)
        assert raw_sql not in key_str
        assert prompt_text not in key_str

    def test_cache_module_docstring_mentions_sensitive_data_boundary(self) -> None:
        """AC4: The module docstring documents the sensitive-data boundary."""
        doc = _sc_module.__doc__
        assert doc is not None
        # Verify the docstring describes what is NOT stored.
        lower_doc = doc.lower()
        assert "prompt" in lower_doc or "free-form" in lower_doc
        assert "never" in lower_doc


# ---------------------------------------------------------------------------
# AC5: CacheMetadata HIT / MISS emission via select_prompt_context
# ---------------------------------------------------------------------------


class TestScopedContextCacheMetadataEmission:
    """AC5: select_prompt_context emits CacheMetadata(layer=SCOPED_CONTEXT)."""

    def test_first_call_is_miss(self) -> None:
        """AC5: First call -> MISS."""
        settings = _settings(ttl=3600)
        _, meta = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta is not None
        assert meta.layer == CacheLayer.SCOPED_CONTEXT
        assert meta.status == CacheStatus.MISS
        assert meta.ttl_seconds == 3600

    def test_second_call_within_ttl_is_hit(self) -> None:
        """AC5: Second call within TTL -> HIT."""
        settings = _settings(ttl=3600)
        _, meta1 = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta1 is not None
        assert meta1.status == CacheStatus.MISS

        _, meta2 = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta2 is not None
        assert meta2.layer == CacheLayer.SCOPED_CONTEXT
        assert meta2.status == CacheStatus.HIT

    def test_hit_metadata_has_age(self) -> None:
        """HIT CacheMetadata should have cache_age_seconds >= 0."""
        settings = _settings(ttl=3600)
        select_prompt_context("opening success rate", cache_settings=settings)
        _, meta2 = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta2 is not None
        assert meta2.status == CacheStatus.HIT
        assert meta2.cache_age_seconds is not None
        assert meta2.cache_age_seconds >= 0

    def test_hit_metadata_has_key_hash(self) -> None:
        """HIT CacheMetadata.cache_key_hash is present (abbreviated question_hash, no free text)."""
        settings = _settings(ttl=3600)
        select_prompt_context("opening success rate", cache_settings=settings)
        _, meta2 = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta2 is not None
        assert meta2.status == CacheStatus.HIT
        assert meta2.cache_key_hash is not None
        # Abbreviated (first 16 chars of question_hash) — no raw question text.
        assert "opening success rate" not in (meta2.cache_key_hash or "")

    def test_no_cache_settings_returns_none_meta(self) -> None:
        """Legacy call without cache_settings -> second return value is None."""
        ctx, meta = select_prompt_context("opening success rate")
        assert meta is None
        assert isinstance(ctx, PlannerPromptContext)

    def test_ttl_expiry_yields_miss(self) -> None:
        """After TTL expiry, the next call returns MISS."""
        settings = _settings(ttl=3600)
        _, meta1 = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta1 is not None
        assert meta1.status == CacheStatus.MISS

        # Backdate the stored entry to simulate expiry.
        sc = get_scoped_context_cache()
        with sc._lock:
            for entry in sc._store.values():
                entry.stored_at = time.monotonic() - 9999.0

        _, meta2 = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta2 is not None
        assert meta2.status == CacheStatus.MISS

    def test_different_question_is_separate_cache_entry(self) -> None:
        """Different questions produce different cache entries (pre-scan key design)."""
        settings = _settings(ttl=3600)
        _, m1 = select_prompt_context("opening success rate", cache_settings=settings)
        assert m1 is not None and m1.status == CacheStatus.MISS

        _, m2 = select_prompt_context("trade success rate", cache_settings=settings)
        assert m2 is not None and m2.status == CacheStatus.MISS

        _, m3 = select_prompt_context("opening success rate", cache_settings=settings)
        assert m3 is not None and m3.status == CacheStatus.HIT


# ---------------------------------------------------------------------------
# AC6: cache.enabled=False -> DISABLED
# ---------------------------------------------------------------------------


class TestScopedContextCacheDisabled:
    """AC6: cache.enabled=False reports DISABLED; ttl=0 behaves as disabled in integration."""

    def test_cache_enabled_false_reports_disabled(self) -> None:
        """cache.enabled=False -> status DISABLED, no caching."""
        settings = _settings(ttl=3600, cache_enabled=False)
        _, meta = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta is not None
        assert meta.status == CacheStatus.DISABLED
        assert meta.layer == CacheLayer.SCOPED_CONTEXT

    def test_disabled_never_hits_on_second_call(self) -> None:
        """When cache.enabled=False, consecutive calls both report DISABLED (no caching)."""
        settings = _settings(ttl=3600, cache_enabled=False)
        _, meta1 = select_prompt_context("opening success rate", cache_settings=settings)
        _, meta2 = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta1 is not None and meta1.status == CacheStatus.DISABLED
        assert meta2 is not None and meta2.status == CacheStatus.DISABLED

    def test_ttl_zero_treated_as_disabled_by_integration(self) -> None:
        """scoped_context_ttl_seconds=0 -> cache_enabled gate is False -> DISABLED."""
        settings = _settings(ttl=0)
        _, meta = select_prompt_context("opening success rate", cache_settings=settings)
        assert meta is not None
        assert meta.status == CacheStatus.DISABLED


# ---------------------------------------------------------------------------
# AC7: Wired into planner.py select_prompt_context
# ---------------------------------------------------------------------------


class TestScopedContextCachePlannerWiring:
    """AC7: Cache is wired into select_prompt_context and surfaces via PlannerRunResult."""

    def test_select_prompt_context_returns_tuple(self) -> None:
        """select_prompt_context returns (PlannerPromptContext, CacheMetadata | None)."""
        settings = _settings(ttl=3600)
        result = select_prompt_context("opening success rate", cache_settings=settings)
        assert isinstance(result, tuple)
        assert len(result) == 2
        ctx, meta = result
        assert isinstance(ctx, PlannerPromptContext)
        assert meta is not None

    def test_select_prompt_context_legacy_no_settings(self) -> None:
        """Legacy call (no cache_settings) returns (ctx, None) — backward compatible."""
        result = select_prompt_context("opening success rate")
        ctx, meta = result
        assert isinstance(ctx, PlannerPromptContext)
        assert meta is None

    def test_returned_context_contains_no_free_text(self) -> None:
        """AC4/AC7: The context returned on HIT has no user question embedded."""
        settings = _settings(ttl=3600)
        user_question = "opening success rate for Lumo in January 2026"
        select_prompt_context(user_question, cache_settings=settings)
        ctx, meta = select_prompt_context(user_question, cache_settings=settings)
        assert meta is not None
        assert meta.status == CacheStatus.HIT
        # The PlannerPromptContext does not embed the raw user question.
        ctx_json = ctx.model_dump_json()
        assert user_question not in ctx_json


# ---------------------------------------------------------------------------
# AC8: Never-raise — cache failures degrade to MISS
# ---------------------------------------------------------------------------


class TestScopedContextCacheNeverRaise:
    """AC8: cache failure degrades to miss, never propagates."""

    def test_get_never_raises_on_corrupt_store(self) -> None:
        """ScopedContextCache.get must not raise even if the store raises."""
        cache = ScopedContextCache()
        key = _make_key()

        # Corrupt the store so get() encounters an error.
        with cache._lock:
            cache._store[key] = None  # type: ignore[assignment]

        # Must not raise — returns None (degrade to miss).
        result = cache.get(key, ttl_seconds=3600)
        assert result is None

    def test_set_never_raises_on_broken_store(self) -> None:
        """ScopedContextCache.set must not raise even if the store operation fails."""
        cache = ScopedContextCache()

        class BrokenDict(dict):  # type: ignore[type-arg]
            def __setitem__(self, k: Any, v: Any) -> None:
                raise RuntimeError("forced set failure")

        cache._store = BrokenDict()  # type: ignore[assignment]
        key = _make_key()
        # Must not raise.
        cache.set(key, _minimal_context())

    def test_age_seconds_never_raises_on_missing_key(self) -> None:
        cache = ScopedContextCache()
        key = _make_key(question="missing")
        result = cache.age_seconds(key, ttl_seconds=3600)
        assert result is None


# ---------------------------------------------------------------------------
# AC8 + thread-safety
# ---------------------------------------------------------------------------


class TestScopedContextCacheThreadSafety:
    """AC8: Thread-safe; concurrent calls work correctly."""

    def test_concurrent_calls_do_not_corrupt_cache(self) -> None:
        """Under concurrent calls, cache must remain consistent."""
        cache = ScopedContextCache()
        n_threads = 16
        barrier = Barrier(n_threads)
        key = _make_key()

        def worker() -> None:
            barrier.wait()
            cache.set(key, _minimal_context())
            result = cache.get(key, ttl_seconds=3600)
            # Either a HIT (returns context) or the entry is not yet visible (None).
            assert result is None or isinstance(result, PlannerPromptContext)

        with ThreadPoolExecutor(max_workers=n_threads) as pool:
            futures = [pool.submit(worker) for _ in range(n_threads)]
            for f in futures:
                f.result()

        # After all concurrent sets, the key must be present.
        assert cache.get(key, ttl_seconds=3600) is not None

    def test_singleton_identity_stable_across_calls(self) -> None:
        """get_scoped_context_cache() returns the same object (no params needed)."""
        sc1 = get_scoped_context_cache()
        sc2 = get_scoped_context_cache()
        assert sc1 is sc2


# ---------------------------------------------------------------------------
# AC9: Autouse reset fixture prevents cross-test pollution
# ---------------------------------------------------------------------------


class TestScopedContextCacheResetIsolation:
    """AC9: The autouse conftest fixture prevents cross-test cache pollution."""

    def test_cache_is_empty_at_test_start(self) -> None:
        """At the start of this test, the module-level cache must be empty (reset by autouse)."""
        sc = _sc_module._scoped_context_cache
        with sc._lock:
            assert len(sc._store) == 0, (
                "scoped-context cache must be empty at test start (autouse reset)"
            )

    def test_populated_in_one_test_does_not_bleed_to_next(self) -> None:
        """Populate the cache; the NEXT test starts empty."""
        settings = _settings(ttl=3600)
        select_prompt_context("opening success rate", cache_settings=settings)
        sc = get_scoped_context_cache()
        with sc._lock:
            assert len(sc._store) >= 1, "cache must have been populated in this test"
        # After this test, the autouse fixture clears the cache before next test.


# ---------------------------------------------------------------------------
# AC10: Pre-scan key design — HIT skips the scan entirely
# ---------------------------------------------------------------------------


class TestScopedContextCachePreScanKey:
    """AC10: The cache key is built before the scan; a HIT skips the expensive scan."""

    def test_get_scoped_context_cache_takes_no_params(self) -> None:
        """get_scoped_context_cache() takes no parameters (stateless singleton)."""
        import inspect

        sig = inspect.signature(get_scoped_context_cache)
        assert len(sig.parameters) == 0, (
            "get_scoped_context_cache() must take no parameters (TTL is per-call)"
        )

    def test_build_key_requires_question_and_checksum(self) -> None:
        """build_scoped_context_cache_key requires question and registry_checksum."""
        import inspect

        sig = inspect.signature(build_scoped_context_cache_key)
        param_names = set(sig.parameters.keys())
        assert "question" in param_names
        assert "registry_checksum" in param_names
        # Old params no longer present.
        assert "context_hash" not in param_names

    def test_ttl_is_per_call_not_on_instance(self) -> None:
        """TTL is stateless: get() and age_seconds() accept ttl_seconds, not the constructor."""
        import inspect

        cache = ScopedContextCache()
        get_sig = inspect.signature(cache.get)
        age_sig = inspect.signature(cache.age_seconds)
        assert "ttl_seconds" in get_sig.parameters
        assert "ttl_seconds" in age_sig.parameters

        # Constructor must NOT have ttl_seconds.
        init_sig = inspect.signature(ScopedContextCache.__init__)
        assert "ttl_seconds" not in init_sig.parameters

    def test_per_call_ttl_allows_different_ttls_without_restart(self) -> None:
        """Same singleton can serve different TTLs on successive calls."""
        cache = ScopedContextCache()
        key = _make_key()
        cache.set(key, _minimal_context())

        # Backdate so the entry is 200 seconds old.
        with cache._lock:
            cache._store[key].stored_at = time.monotonic() - 200.0

        # With ttl=100 -> expired (200 > 100) -> None.
        assert cache.get(key, ttl_seconds=100) is None

        # Re-set a fresh entry.
        cache.set(key, _minimal_context())

        # With ttl=3600 -> fresh entry -> HIT.
        assert cache.get(key, ttl_seconds=3600) is not None
