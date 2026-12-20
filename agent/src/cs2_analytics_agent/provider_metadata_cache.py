"""In-process TTL + LRU cache for stable provider metadata (PROVIDER_METADATA layer).

This module provides ``ProviderMetadataCache``: a thread-safe, in-process TTL + LRU
cache for ``ProviderHealth`` objects produced by ``operations._provider_health()``.

Design decisions
----------------
- Backend: pure-Python ``dict`` + ``collections.OrderedDict`` (LRU) + ``threading.Lock``.
  No new dependencies. No disk I/O. Cache resets on process restart.
- Only the PROVIDER_METADATA cache layer (``CacheLayer.PROVIDER_METADATA``) is implemented.
- Cache key: ``(provider, host, model)`` — the stable identity of the configured provider.
  Secrets (api_key), prompts, raw SQL, per-user data, and session state are NEVER stored
  in this cache or included in the cache key (sensitive-data boundary — see docstring below).
- TTL semantics: ``ttl_seconds > 0`` -> entries expire after that many seconds (lazy
  eviction at GET).  ``ttl_seconds <= 0`` -> caching disabled; every call is treated as a
  MISS.  Stable provider metadata (token limits, capabilities) is config-derived and
  changes only on redeploy — a long TTL (default 30 days) is appropriate.
- LRU eviction: the oldest-accessed entry is dropped when the cache reaches ``max_entries``.
  ``collections.OrderedDict`` is used so ``move_to_end()`` tracks access order in O(1).
- Thread-safety: a single ``threading.Lock`` guards all mutations.
- Never-raise: a cache failure degrades to None (miss), never propagates.
- Copies: the cache stores and returns ``model_copy(deep=True)`` copies so that neither
  the original reference nor a returned HIT can mutate the cached state.  This matches
  the pattern established in ``result_cache.py`` and ``health_cache.py``.
- Stateless TTL: the TTL is NOT baked into the cache instance — callers supply
  ``ttl_seconds`` per call (same pattern as ``HealthCache``).  This means the singleton
  is NEVER swapped at runtime: a settings change takes effect on the next call.

Sensitive-data boundary
-----------------------
ONLY stable, non-sensitive provider configuration is stored:

  - provider name (e.g. "ollama_cloud")     — non-sensitive registry/routing label
  - host URL                                — non-sensitive endpoint identity
  - model identifier                        — non-sensitive model name (e.g. "gpt-oss:120b")
  - timeout_seconds, streaming              — non-sensitive capability flags
  - status, ollama_cloud_configured flags  — non-sensitive health flags

NEVER stored (not in key, not in value):

  - API key / credentials (SecretStr)       — secrets boundary: never crosses the cache
  - raw SQL or compiled queries             — per-request data; lives in RESULT/COMPILED_QUERY
  - provider prompts or responses           — per-request data; must not persist across requests
  - per-user / session data                — user-scoped; not appropriate for a shared cache
  - raw diagnostic messages                — may expose internal paths or PII

Asserting this boundary in tests provides a regression guard.

Operator notes
--------------
- In-process only: cache state is NOT shared across processes and resets on restart.
- TTL: controlled by ``CacheSettings.provider_metadata_ttl_seconds`` (default 2592000 s /
  30 days). Set to 0 (or any non-positive value) to disable provider-metadata caching.
- Max entries: ``provider_metadata_max_entries`` parameter (default 32; most deployments
  run a small, stable set of provider configurations).
- Disable: set ``CS2_AGENT_CACHE__ENABLED=false`` to skip all caching; the caller should
  emit ``CacheStatus.DISABLED`` as it did before this implementation.
- Reset hook: ``reset_provider_metadata_cache()`` clears all entries without replacing
  the singleton. Used by tests via the autouse fixture in conftest.py.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from threading import Lock
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cs2_analytics_agent.operations import ProviderHealth


# ---------------------------------------------------------------------------
# Public key type
# ---------------------------------------------------------------------------

ProviderMetadataCacheKey = tuple[str, str, str]
"""Stable provider-identity key: (provider, host, model).

No secrets (api_key), prompts, raw SQL, or per-user data are included.
A change to any field produces a different key.
"""


def build_provider_metadata_cache_key(
    *,
    provider: str,
    host: str,
    model: str,
) -> ProviderMetadataCacheKey:
    """Build a stable provider-identity key for provider-metadata cache lookups.

    The key encodes the stable identity of the configured provider.  It does NOT
    include secrets (api_key), prompts, raw SQL, session state, or per-user data.

    Parameters
    ----------
    provider:
        The provider type string, e.g. "ollama_cloud".
    host:
        The provider endpoint URL.
    model:
        The model identifier string, e.g. "gpt-oss:120b".
    """
    return (provider, host, model)


# ---------------------------------------------------------------------------
# Internal entry
# ---------------------------------------------------------------------------


class _ProviderMetadataEntry:
    """Internal TTL-tagged + LRU-tracked entry."""

    __slots__ = ("result", "stored_at")

    def __init__(self, result: ProviderHealth, stored_at: float) -> None:
        self.result = result
        self.stored_at = stored_at


# ---------------------------------------------------------------------------
# Cache implementation
# ---------------------------------------------------------------------------


class ProviderMetadataCache:
    """Bounded in-process TTL + LRU cache for ``ProviderHealth`` objects.

    Mirrors the ``HealthCache`` / ``ResultCache`` patterns:
    - Stateless TTL: callers supply ``ttl_seconds`` per call.
    - ``set()`` always stores unconditionally.  The caller must guard against
      setting when caching is disabled (only call ``set()`` when ttl > 0 and
      ``cache.enabled`` is True).
    - LRU eviction when the cache reaches ``max_entries``.
    - Deep copies on store AND return.
    - Single ``threading.Lock``. Never raises.

    SENSITIVE-DATA BOUNDARY:
    Only stable, non-sensitive provider configuration (provider, host, model,
    timeout, streaming, status flags) is stored.  API keys, prompts, raw SQL,
    and per-user data are NEVER stored here.
    """

    def __init__(self, *, max_entries: int = 32) -> None:
        if max_entries < 1:
            raise ValueError(
                f"ProviderMetadataCache max_entries must be >= 1, got {max_entries}"
            )
        self._max_entries = max_entries
        # OrderedDict for O(1) LRU: move_to_end() on access, popitem(last=False) to evict oldest.
        self._store: OrderedDict[ProviderMetadataCacheKey, _ProviderMetadataEntry] = OrderedDict()
        self._lock = Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(
        self, key: ProviderMetadataCacheKey, *, ttl_seconds: int
    ) -> ProviderHealth | None:
        """Return a cached result, or None on a miss (including TTL expiry or disabled).

        Returns None (miss) when:
        - ``ttl_seconds`` <= 0 (caching disabled for this lookup)
        - key not found
        - entry has expired

        Thread-safe. Never raises — cache failure degrades to None (miss).

        Parameters
        ----------
        key:
            Provider-identity cache key built via ``build_provider_metadata_cache_key()``.
        ttl_seconds:
            TTL for this lookup, sourced from ``CacheSettings.provider_metadata_ttl_seconds``.
            Values <= 0 disable caching (always return None).
        """
        try:
            if ttl_seconds <= 0:
                return None
            with self._lock:
                entry = self._store.get(key)
                if entry is None:
                    return None
                if self._is_expired(entry, ttl_seconds):
                    # Lazy TTL eviction: drop the stale entry.
                    del self._store[key]
                    return None
                # LRU: mark as most-recently used.
                self._store.move_to_end(key)
                return entry.result.model_copy(deep=True)
        except Exception:
            # Cache failure must NEVER propagate — degrade to miss.
            return None

    def set(self, key: ProviderMetadataCacheKey, result: ProviderHealth) -> None:
        """Store a result under ``key``.

        If the cache is at capacity, the least-recently-used entry is evicted first.
        Always stores unconditionally.  The caller must guard against setting when
        caching is disabled (only call ``set()`` when ttl > 0 and cache.enabled).

        TTL note: ``set()`` does NOT prune by TTL (no TTL parameter is available here).
        Expired entries that have not been accessed are lazily evicted by ``get()`` on
        the next access.  Until then, they continue to occupy LRU slots and count toward
        the ``max_entries`` cap.  This is intentional: at ``max_entries=32`` (the default)
        and a 30-day TTL, expired-unaccessed entries are expected to be rare and are
        capacity-evicted by normal LRU churn before the cap becomes a concern.

        Thread-safe. Never raises — cache write failure is silently swallowed.
        """
        try:
            with self._lock:
                # If the key already exists, remove it so we can re-insert at the end.
                if key in self._store:
                    del self._store[key]
                else:
                    # No TTL check at set time (caller's TTL is unknown here).
                    # Expired entries are pruned lazily by get().  Cap via LRU: evict
                    # the least-recently-used entry when the store is at capacity.
                    while len(self._store) >= self._max_entries:
                        self._store.popitem(last=False)

                self._store[key] = _ProviderMetadataEntry(
                    result=result.model_copy(deep=True),
                    stored_at=time.monotonic(),
                )
        except Exception:
            # Cache write failure must NEVER propagate.
            pass

    def age_seconds(
        self, key: ProviderMetadataCacheKey, *, ttl_seconds: int
    ) -> float | None:
        """Return the age in seconds of a cached entry, or None if not found/expired/disabled.

        Parameters
        ----------
        key:
            Provider-identity cache key.
        ttl_seconds:
            TTL for this lookup.  Returns None when ttl_seconds <= 0.

        Thread-safe. Never raises.
        """
        try:
            if ttl_seconds <= 0:
                return None
            with self._lock:
                entry = self._store.get(key)
                if entry is None:
                    return None
                if self._is_expired(entry, ttl_seconds):
                    return None
                return time.monotonic() - entry.stored_at
        except Exception:
            return None

    def clear(self) -> None:
        """Remove all entries. Used by the reset hook for test isolation.

        Thread-safe. Never raises.
        """
        try:
            with self._lock:
                self._store.clear()
        except Exception:
            pass

    @property
    def max_entries(self) -> int:
        """The configured maximum number of LRU entries."""
        return self._max_entries

    def configure(self, *, max_entries: int) -> None:
        """Update the ``max_entries`` cap on this singleton in place.

        The object identity is preserved -- only the cap changes. If the new
        cap is smaller than the current entry count, the least-recently-used
        entries are evicted immediately down to the new cap. Thread-safe.
        Raises ``ValueError`` for an invalid (< 1) cap.
        """
        if max_entries < 1:
            raise ValueError(f"ProviderMetadataCache max_entries must be >= 1, got {max_entries}")
        with self._lock:
            self._max_entries = max_entries
            while len(self._store) > self._max_entries:
                self._store.popitem(last=False)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _is_expired(self, entry: _ProviderMetadataEntry, ttl_seconds: int) -> bool:
        """Return True if this entry has passed its TTL. Must be called with lock held."""
        if ttl_seconds <= 0:
            return True
        return (time.monotonic() - entry.stored_at) > ttl_seconds


# ---------------------------------------------------------------------------
# Module-level singleton + reset hook
# ---------------------------------------------------------------------------

# Single long-lived singleton.  The TTL is NOT baked into this object — it is
# supplied per-call by the caller (operations._provider_health reads it from
# settings on every request).  The singleton is NEVER swapped out at runtime:
# only its contents change (via clear() / set()).

_provider_metadata_cache: ProviderMetadataCache = ProviderMetadataCache()
_provider_metadata_cache_lock = Lock()


def get_provider_metadata_cache() -> ProviderMetadataCache:
    """Return the module-level ProviderMetadataCache singleton.

    The singleton object is stable for the lifetime of the process.  The TTL
    is a per-call parameter supplied to ``ProviderMetadataCache.get()`` and
    ``ProviderMetadataCache.age_seconds()`` by the caller.  Use
    ``reset_provider_metadata_cache()`` to clear all cached entries (e.g. in
    tests or for a forced live re-fetch).
    """
    return _provider_metadata_cache


def reset_provider_metadata_cache() -> None:
    """Clear the module-level provider-metadata cache.

    This is the ONE reset mechanism: it clears all stored entries from the
    singleton without replacing the object.  The singleton identity is
    preserved across calls.

    Called by the autouse pytest fixture in conftest.py to prevent cross-test
    cache pollution.  Safe to call from production code to force a live re-fetch.

    Thread-safe. Never raises.
    """
    try:
        with _provider_metadata_cache_lock:
            _provider_metadata_cache.clear()
    except Exception:
        pass


def reconfigure_provider_metadata_cache(*, max_entries: int) -> None:
    """Apply a new ``max_entries`` cap to the module-level singleton in place.

    Called by ``composition.reconfigure_caches()`` after Settings has loaded
    (``CacheSettings.provider_metadata_max_entries``). The singleton identity is
    preserved -- only its cap changes -- so this survives the ``clear()``-only
    autouse reset fixtures in ``conftest.py`` (they never touch ``max_entries``).
    """
    with _provider_metadata_cache_lock:
        _provider_metadata_cache.configure(max_entries=max_entries)
