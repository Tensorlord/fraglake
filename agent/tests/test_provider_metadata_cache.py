"""Tests for the PROVIDER_METADATA cache layer.

Acceptance criteria covered
---------------------------
AC1  Runtime behavior: MISS on first build_operational_health call (live build),
     HIT on second (cached); CacheMetadata.status transitions correctly.
AC2  cache.enabled=False -> DISABLED; provider metadata always rebuilt live.
AC3  TTL expiry -> MISS (lazy eviction); HIT before expiry.
AC4  Different provider/host/model -> different key -> separate cache entries
     (no cross-identity stale HIT).
AC5  Sensitive-data boundary: api_key is NEVER stored in the cache key or value;
     only stable non-sensitive fields (provider, host, model, timeout, streaming,
     status flags, model_metadata) appear.
AC6  Thread-safe: concurrent get/set from multiple threads does not corrupt state.
AC7  Never-raise: cache failure degrades to live rebuild (miss), never propagates.
AC8  Singleton identity stable: get_provider_metadata_cache() returns the same
     object across calls; reset_provider_metadata_cache() clears entries without
     replacing the singleton.
AC9  Cache emits CacheMetadata(layer=PROVIDER_METADATA) with correct status in
     build_operational_health layers list.
AC10 LRU eviction: when max_entries exceeded, oldest-accessed entry is evicted.
AC11 Live fetch: successful provider fetch is stored in model_metadata and cached;
     a HIT avoids a second network round-trip.
AC12 Live fetch failure: fetch failure degrades gracefully (model_metadata=None);
     ProviderHealth is still returned with correct status flags.
AC13 HIT/MISS reports based on the genuine network round-trip: MISS means a live
     fetch was attempted, HIT means the cached (previously-fetched) metadata was
     served without a network call.
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any
from unittest.mock import patch

from cs2_analytics_agent.operations import (
    ProviderHealth,
    _fetch_provider_model_metadata,
    _provider_health,
    build_operational_health,
)
from cs2_analytics_agent.provider_metadata_cache import (
    ProviderMetadataCache,
    build_provider_metadata_cache_key,
    get_provider_metadata_cache,
    reset_provider_metadata_cache,
)
from cs2_analytics_agent.settings import CacheSettings, Settings
from cs2_metric_contracts.contracts import CacheLayer, CacheStatus

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_provider_health(**kwargs: Any) -> ProviderHealth:
    """Return a minimal ProviderHealth with default values."""
    defaults: dict[str, Any] = {
        "status": "warn",
        "provider": "ollama_cloud",
        "host": "https://ollama.com",
        "model": "gpt-oss:120b",
        "api_key_configured": False,
        "ollama_cloud_configured": True,
        "timeout_seconds": 30,
        "streaming": False,
        "failure": None,
        "model_metadata": None,
    }
    defaults.update(kwargs)
    return ProviderHealth(**defaults)


def _settings(
    ttl: int = 2592000,
    cache_enabled: bool = True,
    **extra: Any,
) -> Settings:
    """Build a Settings instance with a specific provider_metadata TTL and cache flag."""
    return Settings(
        cache=CacheSettings(provider_metadata_ttl_seconds=ttl, enabled=cache_enabled),
        **extra,
    )


# ---------------------------------------------------------------------------
# Unit tests: ProviderMetadataCache class
# ---------------------------------------------------------------------------


class TestProviderMetadataCacheUnit:
    """Direct unit tests for the ProviderMetadataCache class."""

    def test_get_miss_on_empty_cache(self) -> None:
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        assert cache.get(key, ttl_seconds=60) is None

    def test_set_then_get_returns_deep_copy(self) -> None:
        cache = ProviderMetadataCache()
        result = _make_provider_health()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        cache.set(key, result)
        hit = cache.get(key, ttl_seconds=60)
        assert hit is not None
        assert hit.status == "warn"
        # Must be a deep copy — not the same object.
        assert hit is not result

    def test_ttl_zero_means_disabled(self) -> None:
        """TTL <= 0 passed to get() -> always returns None (caching disabled)."""
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        cache.set(key, _make_provider_health())
        assert cache.get(key, ttl_seconds=0) is None

    def test_ttl_negative_means_disabled(self) -> None:
        """Negative TTL passed to get() -> caching disabled."""
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        cache.set(key, _make_provider_health())
        assert cache.get(key, ttl_seconds=-1) is None

    def test_expiry_evicts_entry(self) -> None:
        """Entry expired (stored_at backdated) -> get returns None."""
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        cache.set(key, _make_provider_health())
        # Backdate the stored_at to simulate expiry.
        with cache._lock:
            cache._store[key].stored_at = time.monotonic() - 2.0
        assert cache.get(key, ttl_seconds=1) is None

    def test_fresh_entry_not_expired(self) -> None:
        """A just-stored entry is served as HIT within its TTL window."""
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        cache.set(key, _make_provider_health())
        hit = cache.get(key, ttl_seconds=60)
        assert hit is not None

    def test_age_seconds_returns_float(self) -> None:
        """age_seconds returns a non-None float for a fresh entry."""
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        cache.set(key, _make_provider_health())
        age = cache.age_seconds(key, ttl_seconds=60)
        assert age is not None
        assert age >= 0.0

    def test_age_seconds_none_for_disabled(self) -> None:
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        cache.set(key, _make_provider_health())
        assert cache.age_seconds(key, ttl_seconds=0) is None

    def test_clear_removes_all_entries(self) -> None:
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        cache.set(key, _make_provider_health())
        cache.clear()
        assert cache.get(key, ttl_seconds=60) is None

    def test_reset_hook_clears_module_level_cache(self) -> None:
        """reset_provider_metadata_cache() clears the module-level singleton's entries."""
        pc = get_provider_metadata_cache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        pc.set(key, _make_provider_health())
        reset_provider_metadata_cache()
        assert pc.get(key, ttl_seconds=60) is None

    def test_never_raise_on_get_exception(self) -> None:
        """ProviderMetadataCache.get must not raise even if the store raises."""
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        # Corrupt the store so that get() encounters an error.
        with cache._lock:
            cache._store[key] = None  # type: ignore[assignment]
        # Must not raise — returns None (degrade to miss).
        result = cache.get(key, ttl_seconds=60)
        assert result is None

    def test_never_raise_on_set_exception(self) -> None:
        """ProviderMetadataCache.set must not raise even if the store operation fails."""
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )

        # Replace _store with a broken dict to force a set failure.
        class BrokenDict(dict):  # type: ignore[type-arg]
            def __setitem__(self, k: Any, v: Any) -> None:
                raise RuntimeError("forced set failure")

        cache._store = BrokenDict()  # type: ignore[assignment]
        # Must not raise.
        cache.set(key, _make_provider_health())

    def test_singleton_identity_stable_across_ttl_changes(self) -> None:
        """get_provider_metadata_cache() returns the same object regardless of TTL used in lookups.

        This verifies the stateless-TTL approach: different TTL values are passed as
        per-call parameters and never replace the module-level ProviderMetadataCache
        instance.
        """
        pc1 = get_provider_metadata_cache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        pc1.set(key, _make_provider_health())
        pc2 = get_provider_metadata_cache()
        assert pc1 is pc2, (
            "get_provider_metadata_cache() must return the same ProviderMetadataCache object "
            "regardless of TTL; the stateless-TTL design means only call-time parameters change."
        )

    def test_different_provider_key_yields_different_cache_slot(self) -> None:
        """AC4: different (provider, host, model) -> different cache entries."""
        cache = ProviderMetadataCache()
        key1 = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        key2 = build_provider_metadata_cache_key(
            provider="openai", host="https://api.openai.com", model="gpt-4o"
        )
        cache.set(key1, _make_provider_health(provider="ollama_cloud", model="gpt-oss:120b"))
        cache.set(key2, _make_provider_health(provider="openai", model="gpt-4o"))

        hit1 = cache.get(key1, ttl_seconds=60)
        hit2 = cache.get(key2, ttl_seconds=60)
        assert hit1 is not None and hit1.model == "gpt-oss:120b"
        assert hit2 is not None and hit2.model == "gpt-4o"

    def test_lru_eviction_when_at_capacity(self) -> None:
        """AC10: oldest-accessed entry is evicted when max_entries exceeded."""
        cache = ProviderMetadataCache(max_entries=2)
        key1 = build_provider_metadata_cache_key(
            provider="p1", host="https://h1.example.com", model="m1"
        )
        key2 = build_provider_metadata_cache_key(
            provider="p2", host="https://h2.example.com", model="m2"
        )
        key3 = build_provider_metadata_cache_key(
            provider="p3", host="https://h3.example.com", model="m3"
        )
        cache.set(key1, _make_provider_health(provider="p1", model="m1"))
        cache.set(key2, _make_provider_health(provider="p2", model="m2"))
        # Access key1 to make it most-recently used, so key2 becomes the LRU.
        cache.get(key1, ttl_seconds=60)
        # Adding key3 should evict key2 (LRU).
        cache.set(key3, _make_provider_health(provider="p3", model="m3"))
        assert cache.get(key1, ttl_seconds=60) is not None, "key1 should survive (recently used)"
        assert cache.get(key2, ttl_seconds=60) is None, "key2 should be evicted (LRU)"
        assert cache.get(key3, ttl_seconds=60) is not None, "key3 should be present"

    def test_max_entries_one_is_valid(self) -> None:
        """max_entries=1 is allowed and works correctly."""
        cache = ProviderMetadataCache(max_entries=1)
        assert cache.max_entries == 1

    def test_max_entries_zero_raises(self) -> None:
        """max_entries < 1 must raise ValueError at construction time."""
        import pytest

        with pytest.raises(ValueError, match="max_entries must be >= 1"):
            ProviderMetadataCache(max_entries=0)


# ---------------------------------------------------------------------------
# Sensitive-data boundary tests (AC5)
# ---------------------------------------------------------------------------


class TestSensitiveDataBoundary:
    """Assert that API keys and other sensitive data are NEVER stored or keyed.

    These tests guard the invariant: the cache key and stored value contain
    ONLY stable, non-sensitive provider configuration fields.
    """

    def test_api_key_not_in_cache_key(self) -> None:
        """The cache key must not contain the API key (even if one is configured)."""
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud",
            host="https://ollama.com",
            model="gpt-oss:120b",
        )
        # The key is a tuple of (provider, host, model) — no secrets.
        assert len(key) == 3
        provider_str, _host_str, _model_str = key
        assert "key" not in provider_str.lower()
        assert "secret" not in provider_str.lower()
        # No element should look like an API key (long random string).
        for element in key:
            assert len(element) < 200, "key element suspiciously long for a non-secret field"

    def test_stored_value_has_no_api_key_field(self) -> None:
        """The stored ProviderHealth value must not expose the API key."""
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        ph = _make_provider_health()
        cache.set(key, ph)
        hit = cache.get(key, ttl_seconds=60)
        assert hit is not None
        # ProviderHealth has api_key_configured (bool) but not the raw key itself.
        hit_dict = hit.model_dump(mode="json")
        assert "api_key" not in hit_dict, (
            "ProviderHealth stored in cache must not expose raw api_key; "
            "only api_key_configured (bool) is permitted."
        )
        # Verify only the expected non-sensitive fields are present.
        # model_metadata is a dict of non-sensitive capability fields (context_length,
        # parameter_size, etc.) — it may be None when the live fetch is unavailable.
        expected_fields = {
            "status",
            "provider",
            "host",
            "model",
            "api_key_configured",
            "ollama_cloud_configured",
            "timeout_seconds",
            "streaming",
            "failure",
            "model_metadata",
        }
        assert set(hit_dict.keys()) == expected_fields

    def test_stored_value_fields_are_stable_non_sensitive(self) -> None:
        """Explicitly assert that only stable, non-sensitive config fields are stored.

        This test documents the sensitive-data boundary for the PROVIDER_METADATA
        cache layer and provides a regression guard.

        NEVER stored: api_key, prompts, raw SQL, session data, per-user data.
        ALWAYS stored: provider, host, model, timeout_seconds, streaming, status flags.
        """
        cache = ProviderMetadataCache()
        key = build_provider_metadata_cache_key(
            provider="ollama_cloud", host="https://ollama.com", model="gpt-oss:120b"
        )
        ph = _make_provider_health(
            api_key_configured=True,  # bool flag is OK; raw key is NOT
        )
        cache.set(key, ph)
        hit = cache.get(key, ttl_seconds=60)
        assert hit is not None
        # api_key_configured is a boolean flag (safe to cache).
        assert isinstance(hit.api_key_configured, bool)
        # No raw credential string is accessible via the cache.
        assert not hasattr(hit, "api_key"), (
            "ProviderHealth must not expose a raw api_key attribute; "
            "only api_key_configured (bool) is permitted in the cached object."
        )


# ---------------------------------------------------------------------------
# Integration tests: wired through _provider_health / build_operational_health
# ---------------------------------------------------------------------------


class TestProviderHealthCacheIntegration:
    """Integration tests for the PROVIDER_METADATA cache wired through operations.py."""

    def test_miss_on_first_call(self) -> None:
        """First call to _provider_health -> MISS (live build, stored in cache)."""
        s = _settings(ttl=2592000, cache_enabled=True)
        _, meta = _provider_health(s)
        assert meta.layer == CacheLayer.PROVIDER_METADATA
        assert meta.status == CacheStatus.MISS

    def test_hit_on_second_call(self) -> None:
        """Second call to _provider_health (same provider profile) -> HIT."""
        s = _settings(ttl=2592000, cache_enabled=True)
        _, first_meta = _provider_health(s)
        assert first_meta.status == CacheStatus.MISS

        _, second_meta = _provider_health(s)
        assert second_meta.layer == CacheLayer.PROVIDER_METADATA
        assert second_meta.status == CacheStatus.HIT

    def test_disabled_when_cache_enabled_false(self) -> None:
        """cache.enabled=False -> DISABLED status; live rebuild on every call."""
        s = _settings(ttl=2592000, cache_enabled=False)
        _, meta1 = _provider_health(s)
        assert meta1.status == CacheStatus.DISABLED
        _, meta2 = _provider_health(s)
        assert meta2.status == CacheStatus.DISABLED

    def test_disabled_when_ttl_zero(self) -> None:
        """provider_metadata_ttl_seconds=0 -> DISABLED (never caches)."""
        s = _settings(ttl=0, cache_enabled=True)
        _, meta = _provider_health(s)
        assert meta.status == CacheStatus.DISABLED

    def test_ttl_expiry_yields_miss(self) -> None:
        """AC3: After TTL expiry, the next call is a MISS (lazy eviction)."""
        s = _settings(ttl=1, cache_enabled=True)
        _, first_meta = _provider_health(s)
        assert first_meta.status == CacheStatus.MISS

        # Backdate the stored entry to simulate expiry.
        pc = get_provider_metadata_cache()
        key = build_provider_metadata_cache_key(
            provider=s.provider.provider,
            host=s.provider.host,
            model=s.provider.model,
        )
        with pc._lock:
            if key in pc._store:
                pc._store[key].stored_at = time.monotonic() - 2.0

        _, expired_meta = _provider_health(s)
        assert expired_meta.status == CacheStatus.MISS, (
            "After TTL expiry the cache should return a MISS and rebuild live."
        )

    def test_build_operational_health_reflects_cache_status(self) -> None:
        """AC9: build_operational_health layers list includes PROVIDER_METADATA status."""
        s = _settings(ttl=2592000, cache_enabled=True)
        health1 = build_operational_health(s, run_external_checks=True)
        pm_layers = [
            m for m in health1.cache.layers if m.layer == CacheLayer.PROVIDER_METADATA
        ]
        assert len(pm_layers) == 1
        assert pm_layers[0].status == CacheStatus.MISS

        # Second call -> HIT.
        health2 = build_operational_health(s, run_external_checks=True)
        pm_layers2 = [
            m for m in health2.cache.layers if m.layer == CacheLayer.PROVIDER_METADATA
        ]
        assert pm_layers2[0].status == CacheStatus.HIT

    def test_build_operational_health_disabled(self) -> None:
        """cache.enabled=False -> PROVIDER_METADATA layer shows DISABLED."""
        s = _settings(ttl=2592000, cache_enabled=False)
        health = build_operational_health(s, run_external_checks=True)
        pm_layers = [
            m for m in health.cache.layers if m.layer == CacheLayer.PROVIDER_METADATA
        ]
        assert len(pm_layers) == 1
        assert pm_layers[0].status == CacheStatus.DISABLED

    def test_hit_includes_cache_age(self) -> None:
        """HIT metadata should include a non-negative cache_age_seconds."""
        s = _settings(ttl=2592000, cache_enabled=True)
        _provider_health(s)  # MISS -> stores
        _, hit_meta = _provider_health(s)  # HIT
        assert hit_meta.status == CacheStatus.HIT
        assert hit_meta.cache_age_seconds is not None
        assert hit_meta.cache_age_seconds >= 0

    def test_layer_is_always_present_in_cache_health(self) -> None:
        """The PROVIDER_METADATA layer must always appear in CacheHealth.layers."""
        for cache_enabled in (True, False):
            reset_provider_metadata_cache()
            s = _settings(ttl=2592000, cache_enabled=cache_enabled)
            health = build_operational_health(s, run_external_checks=True)
            layer_names = {m.layer for m in health.cache.layers}
            assert CacheLayer.PROVIDER_METADATA in layer_names, (
                "PROVIDER_METADATA layer missing from CacheHealth "
                f"when cache_enabled={cache_enabled}"
            )


# ---------------------------------------------------------------------------
# Thread-safety tests (AC6)
# ---------------------------------------------------------------------------


class TestThreadSafety:
    """Concurrent get/set from multiple threads must not corrupt state."""

    def test_concurrent_set_and_get(self) -> None:
        """Multiple threads hitting the same cache concurrently must not raise."""
        cache = ProviderMetadataCache(max_entries=10)
        n_threads = 8
        iterations = 20
        barrier = Barrier(n_threads)
        errors: list[BaseException] = []

        def _worker(thread_id: int) -> None:
            try:
                barrier.wait()
                for i in range(iterations):
                    key = build_provider_metadata_cache_key(
                        provider=f"p{thread_id % 3}",
                        host=f"https://h{thread_id % 3}.example.com",
                        model=f"m{i % 4}",
                    )
                    cache.set(key, _make_provider_health())
                    cache.get(key, ttl_seconds=60)
                    cache.age_seconds(key, ttl_seconds=60)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        with ThreadPoolExecutor(max_workers=n_threads) as pool:
            futures = [pool.submit(_worker, i) for i in range(n_threads)]
            for f in futures:
                f.result()

        assert not errors, f"Thread-safety violations: {errors}"

    def test_concurrent_reset_and_get(self) -> None:
        """reset_provider_metadata_cache() called concurrently with get() must not raise."""
        n_threads = 6
        barrier = Barrier(n_threads)
        errors: list[BaseException] = []

        def _worker(thread_id: int) -> None:
            try:
                barrier.wait()
                key = build_provider_metadata_cache_key(
                    provider="ollama_cloud",
                    host="https://ollama.com",
                    model="gpt-oss:120b",
                )
                if thread_id % 2 == 0:
                    reset_provider_metadata_cache()
                else:
                    get_provider_metadata_cache().get(key, ttl_seconds=60)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        with ThreadPoolExecutor(max_workers=n_threads) as pool:
            futures = [pool.submit(_worker, i) for i in range(n_threads)]
            for f in futures:
                f.result()

        assert not errors, f"Thread-safety violations: {errors}"

# ---------------------------------------------------------------------------
# Live fetch tests (AC11, AC12, AC13)
# ---------------------------------------------------------------------------


class TestFetchProviderModelMetadata:
    """Unit tests for _fetch_provider_model_metadata (no real network calls)."""

    def test_returns_none_on_connection_error(self) -> None:
        """AC12: Fetch failure (network unreachable) returns None, never raises."""
        import urllib.error

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            side_effect=urllib.error.URLError("connection refused"),
        ):
            result = _fetch_provider_model_metadata(
                host="https://ollama.com",
                model="gpt-oss:120b",
                api_key=None,
            )
        assert result is None

    def test_returns_none_on_timeout(self) -> None:
        """AC12: Timeout during fetch returns None, never raises."""
        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            side_effect=TimeoutError("timed out"),
        ):
            result = _fetch_provider_model_metadata(
                host="https://ollama.com",
                model="gpt-oss:120b",
                api_key="test-key",
            )
        assert result is None

    def test_returns_none_on_json_decode_error(self) -> None:
        """AC12: Malformed JSON response returns None, never raises."""
        from unittest.mock import MagicMock

        mock_resp = MagicMock()
        mock_resp.read.return_value = b"not-json"
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ):
            result = _fetch_provider_model_metadata(
                host="https://ollama.com",
                model="gpt-oss:120b",
                api_key=None,
            )
        assert result is None

    def test_extracts_non_sensitive_fields_from_response(self) -> None:
        """AC11: Successful fetch extracts stable, non-sensitive model-capability fields."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({
            "details": {
                "parameter_size": "120B",
                "quantization_level": "Q4_K_M",
                "format": "gguf",
                "family": "llama",
            },
            "model_info": {
                "llama.context_length": 131072,
            },
        }).encode()

        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ):
            result = _fetch_provider_model_metadata(
                host="https://ollama.com",
                model="gpt-oss:120b",
                api_key="test-key",
            )

        assert result is not None
        assert result["parameter_size"] == "120B"
        assert result["quantization_level"] == "Q4_K_M"
        assert result["format"] == "gguf"
        assert result["family"] == "llama"
        assert result["context_length"] == 131072
        assert "api_key" not in result
        assert "authorization" not in result
        assert "token" not in result

    def test_does_not_include_api_key_in_returned_metadata(self) -> None:
        """AC13/AC5: api_key is used only for Authorization header, never in result."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({"details": {"parameter_size": "120B"}}).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ):
            result = _fetch_provider_model_metadata(
                host="https://ollama.com",
                model="gpt-oss:120b",
                api_key="super-secret-api-key-12345",
            )

        assert result is not None
        for v in result.values():
            assert "super-secret-api-key-12345" not in str(v)

    def test_returns_none_on_empty_details(self) -> None:
        """Returns None when the response has no useful capability fields."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({"details": {}}).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ):
            result = _fetch_provider_model_metadata(
                host="https://ollama.com",
                model="gpt-oss:120b",
                api_key=None,
            )
        assert result is None


class TestProviderHealthLiveFetchIntegration:
    """Integration tests for the live fetch wired into _provider_health (no real network)."""

    def _settings_with_live_fetch(self, ttl: int = 2592000, cache_enabled: bool = True) -> Settings:
        return Settings(
            cache=CacheSettings(provider_metadata_ttl_seconds=ttl, enabled=cache_enabled),
        )

    def test_successful_fetch_stored_in_model_metadata(self) -> None:
        """AC11: When the fetch succeeds, model_metadata is populated in ProviderHealth."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({
            "details": {"parameter_size": "120B", "quantization_level": "Q4_K_M"},
        }).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ):
            result, meta = _provider_health(self._settings_with_live_fetch())

        assert result.model_metadata is not None
        assert result.model_metadata["parameter_size"] == "120B"
        assert meta.status == CacheStatus.MISS

    def test_fetch_failure_graceful_fallback(self) -> None:
        """AC12: When the fetch fails, model_metadata is None; ProviderHealth is still valid."""
        import urllib.error

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            side_effect=urllib.error.URLError("offline"),
        ):
            result, meta = _provider_health(self._settings_with_live_fetch())

        assert result.model_metadata is None
        assert result.provider == "ollama_cloud"
        assert result.host == "https://ollama.com"
        assert result.model == "gpt-oss:120b"
        assert meta.layer == CacheLayer.PROVIDER_METADATA

    def test_hit_avoids_second_fetch(self) -> None:
        """AC11/AC13: On a HIT, cached metadata is served without a second network round-trip."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({"details": {"parameter_size": "120B"}}).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ):
            result_miss, meta_miss = _provider_health(self._settings_with_live_fetch())
            assert meta_miss.status == CacheStatus.MISS

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
        ) as mock_urlopen_hit:
            result_hit, meta_hit = _provider_health(self._settings_with_live_fetch())
            assert meta_hit.status == CacheStatus.HIT
            mock_urlopen_hit.assert_not_called()

        assert result_hit.model_metadata is not None
        assert result_hit.model_metadata == result_miss.model_metadata

    def test_disabled_cache_still_fetches_live(self) -> None:
        """AC2: When cache is disabled, model_metadata is still fetched live on every call."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({"details": {"parameter_size": "120B"}}).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ) as mock_urlopen:
            _, meta1 = _provider_health(self._settings_with_live_fetch(cache_enabled=False))
            assert meta1.status == CacheStatus.DISABLED
            _, meta2 = _provider_health(self._settings_with_live_fetch(cache_enabled=False))
            assert meta2.status == CacheStatus.DISABLED
            assert mock_urlopen.call_count == 2

    def test_sensitive_data_boundary_with_model_metadata(self) -> None:
        """AC5: model_metadata in ProviderHealth must not contain API keys or secrets."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({
            "details": {
                "parameter_size": "120B",
                "quantization_level": "Q4_K_M",
                "format": "gguf",
                "family": "llama",
            },
        }).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ):
            result, _ = _provider_health(self._settings_with_live_fetch())

        assert result.model_metadata is not None
        dumped = result.model_dump(mode="json")
        for key in (dumped.get("model_metadata") or {}):
            assert "key" not in key.lower()
            assert "secret" not in key.lower()
            assert "token" not in key.lower()
            assert "password" not in key.lower()
        assert "api_key" not in str(dumped.get("model_metadata") or {})

    def test_cache_miss_hit_reports_genuine_round_trip_avoidance(self) -> None:
        """AC13: MISS = live fetch performed; HIT = live fetch skipped (genuine amortization)."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({"details": {"parameter_size": "120B"}}).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        s = self._settings_with_live_fetch()

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ) as mock_net:
            _, miss_meta = _provider_health(s)
            assert miss_meta.status == CacheStatus.MISS
            assert mock_net.call_count == 1, "MISS must perform exactly one live fetch"

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
        ) as mock_net_hit:
            _, hit_meta = _provider_health(s)
            assert hit_meta.status == CacheStatus.HIT
            mock_net_hit.assert_not_called()


# ---------------------------------------------------------------------------
# run_external_checks=False gating tests (review fix)
# ---------------------------------------------------------------------------


class TestRunExternalChecksFalseGating:
    """Assert that run_external_checks=False prevents any outbound network call.

    The cheap path (liveness/readiness probes) must NEVER make a live
    provider-metadata fetch.  These tests verify the gate introduced to mirror
    the HEALTH_CONTRACT / _cache_health BYPASSED convention.
    """

    def test_no_network_call_when_run_external_checks_false_via_provider_health(
        self,
    ) -> None:
        """_provider_health(run_external_checks=False) must make no HTTP call."""
        s = _settings(ttl=2592000, cache_enabled=True)
        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
        ) as mock_urlopen:
            result, meta = _provider_health(s, run_external_checks=False)
            mock_urlopen.assert_not_called()

        assert result.model_metadata is None
        assert meta.layer == CacheLayer.PROVIDER_METADATA
        assert meta.status == CacheStatus.BYPASSED

    def test_no_network_call_when_run_external_checks_false_via_build_operational_health(
        self,
    ) -> None:
        """build_operational_health(run_external_checks=False) — the default —
        must make no outbound provider call and report PROVIDER_METADATA as BYPASSED."""
        s = _settings(ttl=2592000, cache_enabled=True)
        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
        ) as mock_urlopen:
            # Default run_external_checks=False.
            health = build_operational_health(s)
            mock_urlopen.assert_not_called()

        assert health.provider.model_metadata is None
        pm_layers = [
            m for m in health.cache.layers if m.layer == CacheLayer.PROVIDER_METADATA
        ]
        assert len(pm_layers) == 1
        assert pm_layers[0].status == CacheStatus.BYPASSED

    def test_model_metadata_none_when_run_external_checks_false(self) -> None:
        """model_metadata is always None on the cheap path, regardless of cache state."""
        s = _settings(ttl=2592000, cache_enabled=True)
        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
        ):
            _result_ext, _ = _provider_health(s, run_external_checks=True)

        # Cache now has a HIT entry.  Even so, cheap path must not serve cached metadata.
        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
        ) as mock_urlopen:
            result_cheap, meta_cheap = _provider_health(s, run_external_checks=False)
            mock_urlopen.assert_not_called()

        assert result_cheap.model_metadata is None
        assert meta_cheap.status == CacheStatus.BYPASSED

    def test_run_external_checks_true_still_fetches_and_caches(self) -> None:
        """run_external_checks=True still performs the live fetch and caches the HIT."""
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps(
            {"details": {"parameter_size": "120B", "quantization_level": "Q4_K_M"}}
        ).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        s = _settings(ttl=2592000, cache_enabled=True)

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ) as mock_urlopen:
            result_miss, meta_miss = _provider_health(s, run_external_checks=True)
            assert mock_urlopen.call_count == 1
            assert meta_miss.status == CacheStatus.MISS
            assert result_miss.model_metadata is not None
            assert result_miss.model_metadata["parameter_size"] == "120B"

        # Second call — HIT, no second network round-trip.
        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
        ) as mock_urlopen_hit:
            result_hit, meta_hit = _provider_health(s, run_external_checks=True)
            mock_urlopen_hit.assert_not_called()
            assert meta_hit.status == CacheStatus.HIT
            assert result_hit.model_metadata == result_miss.model_metadata

    def test_provider_health_status_flags_correct_on_cheap_path(self) -> None:
        """Static ProviderHealth fields (status, provider, host, model, flags) are
        correctly assembled even when run_external_checks=False."""
        s = _settings(ttl=2592000, cache_enabled=True)
        with patch("cs2_analytics_agent.operations.urllib.request.urlopen"):
            result, meta = _provider_health(s, run_external_checks=False)

        # Default settings: ollama_cloud + no api_key -> warn in non-prod
        assert result.provider == s.provider.provider
        assert result.host == s.provider.host
        assert result.model == s.provider.model
        assert result.model_metadata is None
        assert meta.status == CacheStatus.BYPASSED


# ---------------------------------------------------------------------------
# Negative caching suppression tests (review fix)
# ---------------------------------------------------------------------------


class TestNegativeCachingSuppression:
    """Assert that a failed live fetch is never stored in the PROVIDER_METADATA cache.

    AC1: On a live MISS where the fetch FAILS (returns None) — nothing is stored;
         the next run_external_checks=True call retries the fetch (calls urlopen again).
    AC2: On a live MISS where the fetch SUCCEEDS — the enriched ProviderHealth is
         cached; the immediate next call is a HIT that does NOT call urlopen.
    """

    def test_fetch_fails_then_not_cached_and_retry_attempts_again(self) -> None:
        """AC1 (negative caching): failed fetch is not stored; next call retries urlopen.

        Steps:
        1. First run_external_checks=True call — urlopen raises → model_metadata=None.
           Nothing should be stored in the cache.  Status is MISS (attempt was made).
        2. Second run_external_checks=True call — urlopen raises again → model_metadata=None.
           Must call urlopen (not serve a cached None from step 1).  Status is MISS again.
        """
        import urllib.error

        s = _settings(ttl=2592000, cache_enabled=True)
        reset_provider_metadata_cache()

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            side_effect=urllib.error.URLError("connection refused"),
        ) as mock_urlopen:
            # First call: fetch fails, nothing cached.
            result1, meta1 = _provider_health(s, run_external_checks=True)
            assert result1.model_metadata is None, "model_metadata must be None on fetch failure"
            assert meta1.status == CacheStatus.MISS, (
                "Status must be MISS when the live attempt was made but fetch failed"
            )
            assert mock_urlopen.call_count == 1, "urlopen must be called on first MISS"

        # Verify nothing was stored in the cache.
        key = build_provider_metadata_cache_key(
            provider=s.provider.provider,
            host=s.provider.host,
            model=s.provider.model,
        )
        pc = get_provider_metadata_cache()
        assert pc.get(key, ttl_seconds=2592000) is None, (
            "Nothing should be stored in the cache when the fetch returned None"
        )

        # Second call: urlopen must be invoked again (no cached entry to serve).
        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            side_effect=urllib.error.URLError("still offline"),
        ) as mock_urlopen2:
            result2, meta2 = _provider_health(s, run_external_checks=True)
            assert result2.model_metadata is None
            assert meta2.status == CacheStatus.MISS, (
                "Status must remain MISS on repeated failed fetches (not HIT)"
            )
            assert mock_urlopen2.call_count == 1, (
                "urlopen must be called again on the second call — "
                "a failed fetch must not be served as a cached HIT"
            )

    def test_fetch_fails_result_still_returned_with_correct_flags(self) -> None:
        """AC1 (graceful degradation): ProviderHealth is still valid when fetch fails.

        The result must carry the correct provider identity and status flags even
        when model_metadata is None.
        """
        import urllib.error

        s = _settings(ttl=2592000, cache_enabled=True)
        reset_provider_metadata_cache()

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            side_effect=urllib.error.URLError("timeout"),
        ):
            result, meta = _provider_health(s, run_external_checks=True)

        assert result.model_metadata is None
        assert result.provider == s.provider.provider
        assert result.host == s.provider.host
        assert result.model == s.provider.model
        assert meta.layer == CacheLayer.PROVIDER_METADATA
        assert meta.status == CacheStatus.MISS

    def test_fetch_succeeds_then_cached_and_second_call_is_hit(self) -> None:
        """AC2: successful fetch is stored; second run_external_checks=True call is a HIT.

        Steps:
        1. First call — urlopen returns valid metadata → model_metadata is populated,
           result is stored in cache.  Status = MISS.
        2. Second call — urlopen is NOT called (HIT from cache).  Status = HIT.
           model_metadata from the HIT matches the first call.
        """
        import json as _json
        from unittest.mock import MagicMock

        response_body = _json.dumps({
            "details": {
                "parameter_size": "120B",
                "quantization_level": "Q4_K_M",
                "format": "gguf",
                "family": "llama",
            },
            "model_info": {"llama.context_length": 131072},
        }).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = response_body
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        s = _settings(ttl=2592000, cache_enabled=True)
        reset_provider_metadata_cache()

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            return_value=mock_resp,
        ) as mock_urlopen_miss:
            result_miss, meta_miss = _provider_health(s, run_external_checks=True)
            assert mock_urlopen_miss.call_count == 1, "urlopen must be called exactly once on MISS"
            assert meta_miss.status == CacheStatus.MISS
            assert result_miss.model_metadata is not None
            assert result_miss.model_metadata["parameter_size"] == "120B"

        # Second call must be served from cache — urlopen must NOT be called.
        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
        ) as mock_urlopen_hit:
            result_hit, meta_hit = _provider_health(s, run_external_checks=True)
            mock_urlopen_hit.assert_not_called()

        assert meta_hit.status == CacheStatus.HIT
        assert result_hit.model_metadata is not None
        assert result_hit.model_metadata == result_miss.model_metadata, (
            "Cached HIT metadata must match what was originally fetched"
        )

    def test_failed_fetch_not_labeled_hit(self) -> None:
        """A not-cached failure must never be mislabeled as HIT.

        Validates the labeling invariant: MISS means attempt-was-made (regardless
        of whether model_metadata was populated), HIT means cache was served.
        """
        import urllib.error

        s = _settings(ttl=2592000, cache_enabled=True)
        reset_provider_metadata_cache()

        with patch(
            "cs2_analytics_agent.operations.urllib.request.urlopen",
            side_effect=urllib.error.URLError("blip"),
        ):
            _, meta = _provider_health(s, run_external_checks=True)

        assert meta.status != CacheStatus.HIT, (
            "A failed (not-cached) fetch must NOT be labeled HIT"
        )
        assert meta.status == CacheStatus.MISS
