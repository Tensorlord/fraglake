"""In-process TTL cache for QueryEngineHealthResult (HEALTH_CONTRACT layer).

This module provides ``HealthCache``: a thread-safe, in-process TTL cache for
``QueryEngineHealthResult`` objects produced by ``QueryEngineExecutor.check_health()``.

Design decisions
----------------
- Backend: pure-Python ``dict`` + ``threading.Lock``. No new dependencies.
  No disk I/O. Cache resets on process restart.
- Only the HEALTH_CONTRACT cache layer is implemented here.
- Cache key: a stable engine profile tuple (engine, host, port, catalog,
  schema_name). Secrets (password, api_key) are NEVER included in the key.
  A profile change yields a different key and therefore a MISS.
- TTL semantics: ``ttl_seconds > 0`` -> entries expire after that many seconds
  (lazy eviction at GET). ``ttl_seconds <= 0`` -> caching is disabled; every
  call is treated as a MISS. This is the safer choice for health checks: a
  zero-TTL "cache forever" would mask a newly-unhealthy engine, so we treat
  ttl <= 0 as "do not cache".  The TTL is supplied per-call (not baked into
  the cache instance) so that a settings change is reflected immediately on the
  next ``get()``/``age_seconds()`` call without replacing the singleton object.
- Thread-safety: a single ``threading.Lock`` guards all mutations.
- Never-raise: a cache failure degrades to None (miss), never errors.
- Copies: the cache stores and returns ``model_copy(deep=True)`` copies so that
  neither the original reference nor a returned HIT can mutate cached state.
- Reset hook: ``reset_health_cache()`` clears all entries. Used by tests via
  the autouse fixture in conftest.py to prevent cross-test pollution.

Singleton stability
-------------------
``get_health_cache()`` always returns the same ``HealthCache`` object.  The TTL
is a *per-call* lookup parameter passed to ``get()`` and ``age_seconds()`` by
the caller (``_query_engine_health`` in operations.py).  No code path swaps out
the singleton when the TTL changes; there is exactly one reset mechanism:
``reset_health_cache()``, which clears the store without replacing the object.

Gate-ordering contract
----------------------
The non-Trino production gate must be evaluated BEFORE the cache is
consulted. A gated/blocked engine always reports fail and must never be served
a cached PASS. The cache sits only around the live ``check_health()`` call,
which is only reached AFTER the gate passes.

Redaction contract
------------------
``QueryEngineHealthResult.failures`` are already redacted.  This
module stores and returns those objects as-is; it does NOT introduce additional
raw diagnostic text.

Operator notes
--------------
- TTL: controlled by ``CacheSettings.health_ttl_seconds`` (default 60 s).
  Set to 0 (or any non-positive value) to disable health caching (always live).
- Disable: set ``CS2_AGENT_CACHE__ENABLED=false`` to skip all caching.
- In-process only: cache state is NOT shared across processes and resets on
  every process restart.
"""

from __future__ import annotations

import time
from threading import Lock
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cs2_analytics_agent.query_engine import QueryEngineHealthResult


# ---------------------------------------------------------------------------
# Public key type
# ---------------------------------------------------------------------------

HealthCacheKey = tuple[str, str, int, str, str]
"""Stable engine-profile key: (engine, host, port, catalog, schema_name).

No secrets are included. A change to any field produces a different key.
"""


def build_health_cache_key(
    *,
    engine: str,
    host: str,
    port: int,
    catalog: str,
    schema_name: str,
) -> HealthCacheKey:
    """Build a stable engine-profile key for health-cache lookups.

    The key encodes the identity of the engine being health-checked. It does
    NOT include secrets (password, api_key, bearer tokens).

    Parameters
    ----------
    engine:
        The engine type, e.g. "trino", "duckdb", "clickhouse".
    host:
        The engine host (hostname or IP).
    port:
        The engine port number.
    catalog:
        The engine catalog/database.
    schema_name:
        The engine schema/namespace.
    """
    return (engine, host, port, catalog, schema_name)


# ---------------------------------------------------------------------------
# Internal entry
# ---------------------------------------------------------------------------


class _HealthEntry:
    """Internal TTL-tagged entry."""

    __slots__ = ("result", "stored_at")

    def __init__(self, result: QueryEngineHealthResult, stored_at: float) -> None:
        self.result = result
        self.stored_at = stored_at


# ---------------------------------------------------------------------------
# Cache implementation
# ---------------------------------------------------------------------------


class HealthCache:
    """In-process TTL cache for ``QueryEngineHealthResult`` objects.

    The cache does not store a TTL on the instance.  Instead, callers supply
    ``ttl_seconds`` on each ``get()`` and ``age_seconds()`` call, allowing the
    lookup policy to vary without replacing the singleton object.

    ``set()`` always stores unconditionally; the caller is responsible for
    checking whether caching is enabled (ttl > 0 and cache.enabled) before
    calling ``set()``.
    """

    def __init__(self) -> None:
        self._store: dict[HealthCacheKey, _HealthEntry] = {}
        self._lock = Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(self, key: HealthCacheKey, *, ttl_seconds: int) -> QueryEngineHealthResult | None:
        """Return a cached result, or None on a miss (including TTL expiry).

        Returns None (miss) when:
        - ``ttl_seconds`` <= 0 (caching disabled for this lookup)
        - key not found
        - entry has expired

        Thread-safe. Never raises — cache failure degrades to None (miss).

        Parameters
        ----------
        key:
            Engine-profile cache key built via ``build_health_cache_key()``.
        ttl_seconds:
            TTL for this lookup, sourced from ``CacheSettings.health_ttl_seconds``.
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
                return entry.result.model_copy(deep=True)
        except Exception:
            # Cache failure must NEVER propagate — degrade to miss.
            return None

    def set(self, key: HealthCacheKey, result: QueryEngineHealthResult) -> None:
        """Store a result under ``key``.

        Always stores unconditionally.  The caller must guard against setting
        when caching is disabled (i.e. only call ``set()`` when ttl > 0 and
        ``cache.enabled`` is True).

        Thread-safe. Never raises — cache write failure is silently swallowed.
        """
        try:
            with self._lock:
                self._store[key] = _HealthEntry(
                    result=result.model_copy(deep=True),
                    stored_at=time.monotonic(),
                )
        except Exception:
            # Cache write failure must NEVER propagate.
            pass

    def age_seconds(self, key: HealthCacheKey, *, ttl_seconds: int) -> float | None:
        """Return the age in seconds of a cached entry, or None if not found/expired.

        Parameters
        ----------
        key:
            Engine-profile cache key.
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

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _is_expired(self, entry: _HealthEntry, ttl_seconds: int) -> bool:
        """Return True if this entry has passed its TTL. Must be called with lock held."""
        if ttl_seconds <= 0:
            return True
        return (time.monotonic() - entry.stored_at) > ttl_seconds


# ---------------------------------------------------------------------------
# Module-level singleton + reset hook
# ---------------------------------------------------------------------------

# Single long-lived singleton.  The TTL is NOT baked into this object — it is
# supplied per-call by the caller (operations._query_engine_health reads it
# from settings on every request).  This means the singleton is NEVER swapped
# out at runtime: only its contents change (via clear() / set()).

_health_cache: HealthCache = HealthCache()
_health_cache_lock = Lock()


def get_health_cache() -> HealthCache:
    """Return the module-level HealthCache singleton.

    The singleton object is stable for the lifetime of the process.  The TTL
    is a per-call parameter supplied to ``HealthCache.get()`` and
    ``HealthCache.age_seconds()`` by the caller.  Use ``reset_health_cache()``
    to clear all cached entries (e.g. in tests or for a forced live re-check).
    """
    return _health_cache


def reset_health_cache() -> None:
    """Clear the module-level health cache.

    This is the ONE reset mechanism: it clears all stored entries from the
    singleton without replacing the object.  The singleton identity is
    preserved across calls.

    Called by the autouse pytest fixture in conftest.py to prevent cross-test
    cache pollution. Safe to call from production code to force a live re-check.

    Thread-safe. Never raises.
    """
    try:
        with _health_cache_lock:
            _health_cache.clear()
    except Exception:
        pass
