"""In-process TTL + LRU result cache for governed metric query results.

This module provides ``ResultCache``: a bounded, thread-safe, in-process cache
for ``MetricResult`` objects produced by ``QueryEngineExecutor.execute()``.

Design decisions
----------------
- Backend: pure-Python ``dict`` + ``collections.OrderedDict`` (LRU) + ``threading.Lock``.
  No new dependencies. No disk I/O. Cache resets on process restart.
- Only the RESULT cache layer (``CacheLayer.RESULT``) is implemented here.
  All other layers (compiled_query, scoped_context, semantic_registry, health,
  provider_metadata) remain as planned follow-ups and are NOT implemented.
- Cache key is a composite hash — see ``build_result_cache_key`` for the
  correctness-critical field list. Changing ANY component yields a different key
  and therefore a MISS (never a stale HIT).
- TTL eviction: entries older than ``ttl_seconds`` are treated as misses on the
  next GET. A background eviction sweep is NOT started; eviction happens lazily
  at GET time and eagerly at SET time (prune expired before checking LRU cap).
- LRU eviction: the oldest-accessed entry is dropped when the cache reaches
  ``max_entries``. ``collections.OrderedDict`` is used so move_to_end() tracks
  access order in O(1).
- Thread-safety: a single ``threading.Lock`` guards all mutations. Sync FastAPI
  endpoints run in a threadpool; the semaphore bounds concurrency, but
  the lock is still required because the semaphore does not prevent two threads
  from reading and writing the cache concurrently.
- Sensitive-data boundary: only the governed ``MetricResult`` (rows + summary +
  provenance + metadata) is stored. Raw SQL, provider prompts, session state, and
  free-form user input are NEVER stored in this cache.
- Copies: ``ResultCache`` stores and returns deep copies (``model_copy(deep=True)``)
  so that neither the caller's original reference nor a returned HIT can mutate the
  cache's stored state.  ``BaseContract`` uses ``validate_assignment=True`` which
  validates attribute reassignment but does NOT prevent in-place mutation of nested
  mutable containers (e.g. ``rows`` lists).  Deep copies on both store and return
  are required for correctness.

Operator notes
--------------
- In-process only: cache state is NOT shared across processes or workers and resets
  on every process restart (e.g. after a deploy).
- TTL: controlled by ``CacheSettings.result_ttl_seconds`` (default 300 s / 5 min).
  Set to 0 to disable TTL (entries never expire; only LRU eviction applies).
- Max entries: controlled by ``CacheSettings.result_cache_max_entries`` (default 256).
  Each entry stores a ``MetricResult`` (rows + metadata). Keep this bounded to
  avoid unbounded memory growth. Adjust downward if row payloads are large.
- Disable: set ``CS2_AGENT_CACHE__ENABLED=false`` to skip all caching; the executor
  will return ``CacheStatus.DISABLED`` as it did before this implementation.
- Namespace: the cache is per-process and not namespaced by user/session. Because
  the cache key includes engine, max_rows, registry_checksum, sql_hash, and
  bind_parameters, the same governed query from different users always yields the
  same key. This is correct for governed read-only metric queries (no user-specific
  data), and matches the contract that only governed SQL from the compiler is
  executed.
- Restart-invalidation: a registry schema change bumps ``registry_checksum``, which
  changes every cached key automatically — stale entries from a previous schema are
  unreachable after a checksum bump, even if still within their TTL window.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from threading import Lock
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cs2_metric_contracts.contracts import MetricResult


class _CacheEntry:
    """Internal entry stored in the cache dict."""

    __slots__ = ("result", "stored_at")

    def __init__(self, result: MetricResult, stored_at: float) -> None:
        self.result = result
        self.stored_at = stored_at


class ResultCache:
    """Bounded in-process TTL + LRU cache for governed MetricResult objects.

    Parameters
    ----------
    ttl_seconds:
        Maximum age (seconds) of a cached result before it is treated as a miss.
        Pass 0 to disable TTL eviction (entries live until LRU-evicted).
    max_entries:
        Maximum number of entries. When full, the least-recently-used entry is
        evicted before inserting a new one.  Must be >= 1.
    """

    def __init__(self, *, ttl_seconds: int, max_entries: int) -> None:
        if max_entries < 1:
            raise ValueError(f"ResultCache max_entries must be >= 1, got {max_entries}")
        self._ttl_seconds = ttl_seconds
        self._max_entries = max_entries
        # OrderedDict used as LRU: move_to_end() on access, popitem(last=False) to evict oldest.
        self._store: OrderedDict[str, _CacheEntry] = OrderedDict()
        self._lock = Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(self, key: str) -> MetricResult | None:
        """Return a cached result, or None on a miss (including TTL expiry).

        Thread-safe. Never raises — a cache failure degrades to None (miss).
        """
        try:
            with self._lock:
                entry = self._store.get(key)
                if entry is None:
                    return None
                if self._is_expired(entry):
                    # Lazy TTL eviction: drop the stale entry now.
                    del self._store[key]
                    return None
                # LRU: mark as most-recently used.
                self._store.move_to_end(key)
                return entry.result.model_copy(deep=True)
        except Exception:
            # A cache failure must NEVER propagate — degrade to a miss.
            return None

    def set(self, key: str, result: MetricResult) -> None:
        """Store a result under ``key``.

        If the cache is at capacity, the least-recently-used entry is evicted
        first.  Expired entries are also pruned before checking the LRU cap.
        Thread-safe. Never raises — a cache failure is silently swallowed.
        """
        try:
            with self._lock:
                # If the key already exists, remove it so we can re-insert at the end.
                if key in self._store:
                    del self._store[key]
                else:
                    # Prune all expired entries before checking the LRU cap.
                    self._evict_expired_locked()
                    # If still at capacity after pruning, evict the LRU entry.
                    while len(self._store) >= self._max_entries:
                        self._store.popitem(last=False)

                self._store[key] = _CacheEntry(
                    result=result.model_copy(deep=True),
                    stored_at=time.monotonic(),
                )
        except Exception:
            # A cache write failure must NEVER propagate.
            pass

    def age_seconds(self, key: str) -> float | None:
        """Return the age in seconds of a cached entry, or None if not present / expired.

        Used by the executor to populate ``CacheMetadata.cache_age_seconds``.
        Thread-safe. Never raises.
        """
        try:
            with self._lock:
                entry = self._store.get(key)
                if entry is None:
                    return None
                if self._is_expired(entry):
                    return None
                return time.monotonic() - entry.stored_at
        except Exception:
            return None

    @property
    def ttl_seconds(self) -> int:
        """The configured TTL in seconds."""
        return self._ttl_seconds

    @property
    def max_entries(self) -> int:
        """The configured maximum number of entries."""
        return self._max_entries

    def size(self) -> int:
        """Return the number of entries currently in the store (including possibly expired)."""
        with self._lock:
            return len(self._store)

    # ------------------------------------------------------------------
    # Internal helpers (must be called with self._lock held)
    # ------------------------------------------------------------------

    def _is_expired(self, entry: _CacheEntry) -> bool:
        if self._ttl_seconds == 0:
            return False
        return (time.monotonic() - entry.stored_at) > self._ttl_seconds

    def _evict_expired_locked(self) -> None:
        """Remove all TTL-expired entries. Must be called with self._lock held."""
        if self._ttl_seconds == 0:
            return
        expired_keys = [k for k, e in self._store.items() if self._is_expired(e)]
        for k in expired_keys:
            del self._store[k]


def build_result_cache_key(
    *,
    sql_hash: str,
    bind_parameters: dict[str, object],
    registry_checksum: str,
    engine: str,
    max_rows: int,
    environment: str,
) -> str:
    """Compute the correctness-critical composite cache key for a governed result.

    The key encodes ALL dimensions that can produce a different valid result.
    Changing ANY component must yield a different key (MISS, not stale HIT):

    - ``sql_hash``: the compiled SQL template hash — a metric or version change
      recompiles to a different SQL, producing a new hash.
    - ``bind_parameters``: filter values, date range, grain, etc. — different
      bindings must key differently so a date-range A result is never served
      for a date-range B query.
    - ``registry_checksum``: a registry/schema change bumps the checksum and
      invalidates all cached results automatically, even within TTL.
    - ``engine``: duckdb vs trino vs clickhouse must key differently because
      results may differ across engines for the same SQL.
    - ``max_rows``: a different row cap yields a different result shape.
      ``max_rows`` is process-static (sourced from ``QueryEngineSettings``,
      fixed for the life of the process); changing it requires a restart, which
      resets the in-process cache anyway — so there is no path where a stale
      larger/smaller-shaped result is served for a changed ``max_rows`` within
      one process.
    - ``environment``: local vs staging vs production must key differently
      because they point to different data sources.

    The returned key is a hex-encoded SHA-256 hash of the JSON-serialized
    payload — safe to log (no raw SQL or parameter values are exposed).
    """
    import hashlib
    import json

    payload = {
        "sql_hash": sql_hash,
        # Serialize bind_parameters deterministically by sorting keys.
        # default=str coerces non-JSON-native values (e.g. dates) to their str()
        # form FOR KEYING ONLY — it never affects the executed query or the cached
        # value.  Key distinctness relies on str() being injective for the bind-value
        # types in play (str/int/float/bool/date), which holds for governed metric
        # bind parameters.  A theoretical str()-collision between genuinely-distinct
        # values of other types is out of scope for governed params.
        "bind_parameters": json.dumps(bind_parameters, sort_keys=True, default=str),
        "registry_checksum": registry_checksum,
        "engine": engine,
        "max_rows": max_rows,
        "environment": environment,
    }
    serialized = json.dumps(payload, sort_keys=True)
    return hashlib.sha256(serialized.encode()).hexdigest()
