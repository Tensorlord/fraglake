"""In-process TTL + LRU cache for compiled metric queries (COMPILED_QUERY layer).

This module provides ``CompiledQueryCache``: a bounded, thread-safe, in-process
cache for ``CompiledMetricQuery`` objects produced by
``MetricSqlCompiler.compile()``.

Design decisions
----------------
- Backend: pure-Python ``dict`` + ``collections.OrderedDict`` (LRU) +
  ``threading.Lock``.  No new dependencies.  No disk I/O.  Cache resets on
  process restart.
- Only the COMPILED_QUERY cache layer (``CacheLayer.COMPILED_QUERY``) is
  implemented here.  All other layers remain in their own modules.
- Cache key: ``(metric_ids_hash, versions_hash, dialect, registry_checksum,
  query_inputs_hash, include_staged_str)`` — a composite built BEFORE the
  expensive ``_render_sql`` call.  A cache HIT therefore skips the compile work
  entirely; a MISS runs the compile and stores the result.  Key components:
    * ``metric_ids_hash``    — SHA-256 of the sorted, stable JSON encoding of
      the metric ID list.  Raw metric IDs are NEVER stored in the key directly.
    * ``versions_hash``      — SHA-256 of the sorted metric_versions dict.
    * ``dialect``            — raw dialect string value (e.g. ``"trino"``).
    * ``registry_checksum``  — the raw checksum of the registry, available from
      ``registry.checksum`` without running a compile.  A registry update
      automatically yields a MISS.
    * ``query_inputs_hash``  — SHA-256 of a stable JSON encoding of all
      query-input dimensions that determine the compiled SQL and bind parameters:
      dimensions, filters, time_window, grain, limit, sort.  These are all
      available from the ``MetricQuery`` BEFORE calling ``_render_sql``.
    * ``include_staged_str`` — string representation of the
      ``include_staged_metrics`` flag on the compiler (``"True"`` or
      ``"False"``).  Prevents cross-contamination if two compiler instances
      with different staged-metric visibility share this process-wide singleton.

  This pre-compile keying means a HIT skips the full ``_render_sql`` step
  (string building, bind parameter collection, regex safety check) — precisely
  the expensive work we want to avoid.  This mirrors the pattern where
  keys were built from pre-scan inputs.

- TTL eviction: the TTL is supplied per-call (``ttl_seconds`` parameter to
  ``get()``/``age_seconds()``), NOT baked into the singleton at construction
  time.  This mirrors ``ScopedContextCache``'s stateless per-call TTL pattern so
  that a settings change takes effect on the very next call without a process
  restart or singleton replacement.  Entries older than ``ttl_seconds`` are
  treated as misses on the next GET.  Eviction is lazy at GET time and eager
  (prune expired before LRU cap check) at SET time.
- LRU eviction: the oldest-accessed entry is dropped when the cache reaches
  ``max_entries``.  ``collections.OrderedDict`` is used so ``move_to_end()``
  tracks access order in O(1).
- Thread-safety: a single ``threading.Lock`` guards all mutations.
- Never-raise: a cache failure always degrades to ``None`` (miss), never
  propagates.  Cache failures are transparent to callers.
- Deep-copy isolation: the cache stores and returns deep copies
  (``model_copy(deep=True)``) so that neither the caller's original reference
  nor a returned HIT can mutate the cache's stored state.
- Sensitive-data boundary: ``CompiledMetricQuery`` contains ``internal_sql`` as
  a ``SecretStr`` field — the SQL is stored IN the in-process cache (that is the
  point), but it is NEVER leaked outward:
    * ``CacheMetadata.cache_key_hash`` is an abbreviated hash only (first 16
      chars of the composite key hash); it contains no SQL.
    * This module's public API never returns raw SQL or exposes it beyond the
      ``CompiledMetricQuery`` model itself.
    * Logs and diagnostics only record status (HIT/MISS/DISABLED), never SQL.
- Only successful compilations are cached.  An exception raised during
  ``compile()`` (``MetricCompilationError``, ``MetricValidationError``) is never
  cached — it propagates as-is to the caller.  No negative caching.

Invalidation
------------
- Registry checksum change: the composite key always includes
  ``registry_checksum``.  Any registry update that changes the checksum
  produces a new key automatically — no explicit invalidation is needed.
- ``clear()`` / ``reset_compiled_query_cache()``: called by the test-isolation
  autouse fixture to prevent cross-test pollution.

Operator notes
--------------
- TTL: controlled by ``CacheSettings.compiled_query_ttl_seconds``.  Supplied
  per-call to ``get()``/``age_seconds()`` (stateless pattern).  Set to 0 to
  disable caching (entries never returned; status DISABLED).  The
  shipped DEFAULT is 0 -- the cache is wired at the composition root
  (``composition.build_planner``) but disabled out of the box; enabling it is
  a pure config act (``CS2_AGENT_CACHE__COMPILED_QUERY_TTL_SECONDS=<n>``,
  e.g. 86400 for the pre-wiring suggested value of 24 hours).
- Max entries: controlled by ``CompiledQueryCache.__init__`` parameter (default
  512).  Each entry stores a ``CompiledMetricQuery`` (compiled SQL wrapped in
  SecretStr, metadata, provenance).  512 is a generous ceiling for typical
  metric-query diversity.
- Disable: set ``CS2_AGENT_CACHE__ENABLED=false`` to skip all caching; the
  compiler will return ``CacheStatus.DISABLED`` as it did before this
  implementation.
- In-process only: cache state is NOT shared across processes or workers and
  resets on every process restart.

Cross-user sharing invariant
----------------------------
Entries in this cache are shared across EVERY caller of the process -- all
users, sessions, and tenants hit the same singleton and the same keys.  This
is correct ONLY because the governed metric interface has no per-user data
scoping today: no cache-key component carries a user, session, or tenant
identity, and the cached payload (compiled SQL + bind parameters for an
approved metric query) is user-independent -- any principal asking the same
governed question is entitled to the same compiled query.  The day
entitlements, row-level filtering, or any other per-user data scoping is
introduced, EVERY entry in this cache becomes a potential cross-user leak:
the key MUST gain a principal/entitlement component (or the cache must be
bypassed for scoped queries) in the same change that introduces the scoping.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections import OrderedDict
from threading import Lock
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cs2_metric_compiler.compiler import CompiledMetricQuery
    from cs2_metric_contracts.contracts import MetricQuery, QueryDialect

# ---------------------------------------------------------------------------
# Public key type
# ---------------------------------------------------------------------------

CompiledQueryCacheKey = tuple[str, str, str, str, str, str, str]
"""Composite pre-compile key:
(metric_ids_hash, versions_hash, dialect, registry_checksum, query_inputs_hash,
include_staged_str, compiler_checksum).

Built BEFORE the expensive ``_render_sql`` step so that a HIT skips the
compile entirely.  No raw SQL, bind parameters, or user-facing text is ever
included in the key — only hashes and the dialect enum value.

``include_staged_str`` is the string representation of the
``include_staged_metrics`` flag (``"True"`` or ``"False"``).  This prevents
cross-contamination if two ``MetricSqlCompiler`` instances with different
``include_staged_metrics`` settings share the same process-wide singleton
cache.  Today every production call site uses the same process-global value,
but keying the flag in is cheap (one bool → one string) and eliminates the
risk entirely without any semantic change for the common case.

``compiler_checksum`` is the compiler's content-derived
``compiler_fingerprint.COMPILER_SOURCE_CHECKSUM``.  Threading it into the key
means an unreviewed edit to the compiler's declared source set (a bug fix, a
template change) that changes NEITHER the registry checksum NOR any
``MetricQuery`` input still yields a MISS instead of silently serving SQL
compiled by the prior compiler version.  Defaults to ``""`` (a safe default
matching the earlier key shape) so the ~40 existing call sites that build
a key without a compiler in scope keep compiling unchanged.
"""


def _sha256_hex(text: str) -> str:
    """Return the lowercase hex SHA-256 digest of *text* (UTF-8 encoded)."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def build_compiled_query_cache_key(
    query: MetricQuery,
    *,
    dialect: QueryDialect,
    registry_checksum: str,
    include_staged_metrics: bool = False,
    compiler_checksum: str = "",
) -> CompiledQueryCacheKey:
    """Build the composite pre-compile cache key for a compiled-query lookup.

    The key is constructed from ``MetricQuery`` inputs available BEFORE calling
    ``_render_sql``.  A cache HIT skips both ``_render_sql`` and the safety
    check, returning the previously-compiled ``CompiledMetricQuery`` directly.

    Parameters
    ----------
    query:
        The incoming ``MetricQuery``.  The key hashes: metric_ids,
        metric_versions, dimensions, filters, time_window, grain, limit, sort.
        The raw values are NEVER stored in the key — only their hashes.
    dialect:
        The ``QueryDialect`` for this compile request (e.g. TRINO).
    registry_checksum:
        The raw registry checksum from ``registry.checksum``.  Available
        without running a compile.  A checksum change automatically yields a
        MISS.
    include_staged_metrics:
        Whether staged (unpublished) metrics were visible during this compile.
        Included in the key so that two ``MetricSqlCompiler`` instances
        constructed with different ``include_staged_metrics`` values never
        cross-contaminate each other's cache entries.  Defaults to ``False``
        (the production default).
    compiler_checksum:
        The compiler's content-derived ``compiler_fingerprint.
        COMPILER_SOURCE_CHECKSUM``.  Included so a compiler code
        change alone -- with no registry or query-shape change -- invalidates
        every cached entry.  Defaults to ``""`` -- a SAFE DEFAULT so the many
        earlier call sites (and the single production call site's own
        callers before this constant was threaded through) keep compiling
        unchanged.

    Returns
    -------
    CompiledQueryCacheKey
        A seven-element tuple of strings; no raw SQL or query text is stored.
    """
    # Stable JSON encoding of metric IDs (sorted for order independence).
    metric_ids_payload = json.dumps(
        sorted(query.metric_ids),
        sort_keys=True,
        separators=(",", ":"),
    )
    metric_ids_hash = _sha256_hex(metric_ids_payload)

    # Stable JSON encoding of metric versions dict.
    versions_payload = json.dumps(
        query.metric_versions,
        sort_keys=True,
        separators=(",", ":"),
    )
    versions_hash = _sha256_hex(versions_payload)

    # All query inputs that determine what bind parameters will be generated
    # and how the SQL template will be rendered — available pre-compile.
    def _dim_dict(d: object) -> dict[str, object]:
        # Serialize Dimension as its field dict for stable hashing.
        if hasattr(d, "name") and hasattr(d, "grain"):
            return {"grain": d.grain, "name": d.name}
        return {"name": str(d)}

    def _filter_dict(f: object) -> dict[str, object]:
        # Serialize MetricFilter as its field dict for stable hashing.
        if hasattr(f, "field") and hasattr(f, "operator") and hasattr(f, "value"):
            return {
                "field": f.field,
                "operator": str(f.operator),
                "value": f.value,
            }
        return {"filter": str(f)}

    def _sort_dict(s: object) -> dict[str, object]:
        if hasattr(s, "field") and hasattr(s, "direction"):
            return {"direction": str(s.direction), "field": s.field}
        return {"sort": str(s)}

    def _tw_dict(tw: object | None) -> dict[str, object] | None:
        if tw is None:
            return None
        start = getattr(tw, "start", None)
        end = getattr(tw, "end", None)
        return {
            "end": end.isoformat() if end is not None else None,
            "start": start.isoformat() if start is not None else None,
        }

    inputs_payload = json.dumps(
        {
            "dimensions": sorted(
                [_dim_dict(d) for d in query.dimensions],
                key=lambda x: x.get("name", ""),
            ),
            "filters": [_filter_dict(f) for f in query.filters],
            "grain": query.grain,
            "limit": query.limit,
            "sort": [_sort_dict(s) for s in query.sort],
            "time_window": _tw_dict(query.time_window),
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    query_inputs_hash = _sha256_hex(inputs_payload)

    return (
        metric_ids_hash,
        versions_hash,
        str(dialect),
        registry_checksum,
        query_inputs_hash,
        str(include_staged_metrics),
        compiler_checksum,
    )


# ---------------------------------------------------------------------------
# Internal entry
# ---------------------------------------------------------------------------


class _CompiledEntry:
    """Internal timestamp-tagged LRU entry."""

    __slots__ = ("compiled", "stored_at")

    def __init__(self, compiled: CompiledMetricQuery, stored_at: float) -> None:
        self.compiled = compiled
        self.stored_at = stored_at


# ---------------------------------------------------------------------------
# Cache implementation
# ---------------------------------------------------------------------------


class CompiledQueryCache:
    """Bounded in-process TTL + LRU cache for ``CompiledMetricQuery`` objects.

    The TTL is NOT baked into this object — it is supplied per-call by the
    caller via ``get(key, ttl_seconds=...)`` and ``age_seconds(key,
    ttl_seconds=...)``.  This mirrors ``ScopedContextCache``'s stateless
    per-call TTL pattern: a settings change is reflected immediately on the
    next call without replacing the singleton or restarting the process.

    Parameters
    ----------
    max_entries:
        Maximum number of entries.  When full, the least-recently-used entry
        is evicted before inserting a new one.  Must be >= 1.
    """

    def __init__(self, *, max_entries: int = 512) -> None:
        if max_entries < 1:
            raise ValueError(
                f"CompiledQueryCache max_entries must be >= 1, got {max_entries}"
            )
        self._max_entries = max_entries
        # OrderedDict used as LRU: move_to_end() on access, popitem(last=False) to evict oldest.
        self._store: OrderedDict[CompiledQueryCacheKey, _CompiledEntry] = OrderedDict()
        self._lock = Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(
        self, key: CompiledQueryCacheKey, *, ttl_seconds: int
    ) -> CompiledMetricQuery | None:
        """Return a cached ``CompiledMetricQuery``, or None on a miss (including TTL expiry).

        Parameters
        ----------
        key:
            Pre-compile composite key built via ``build_compiled_query_cache_key()``.
        ttl_seconds:
            TTL for this lookup, sourced from
            ``CacheSettings.compiled_query_ttl_seconds``.  Values <= 0 disable
            caching (always return None).

        Thread-safe.  Never raises — a cache failure degrades to None (miss).
        """
        try:
            if ttl_seconds <= 0:
                return None
            with self._lock:
                entry = self._store.get(key)
                if entry is None:
                    return None
                if self._is_expired(entry, ttl_seconds):
                    # Lazy TTL eviction: drop the stale entry now.
                    del self._store[key]
                    return None
                # LRU: mark as most-recently used.
                self._store.move_to_end(key)
                return entry.compiled.model_copy(deep=True)
        except Exception:
            # A cache failure must NEVER propagate — degrade to a miss.
            return None

    def set(self, key: CompiledQueryCacheKey, compiled: CompiledMetricQuery) -> None:
        """Store a ``CompiledMetricQuery`` under ``key``.

        If the cache is at capacity, the least-recently-used entry is evicted
        first.  Thread-safe.  Never raises — a cache write failure is silently
        swallowed.

        Only successful ``CompiledMetricQuery`` values should be passed here;
        error payloads must NEVER be cached (no negative caching).

        Note: ``set()`` does not require a ttl_seconds parameter; the TTL is
        only consulted at ``get()``/``age_seconds()`` time.  This mirrors
        ``ScopedContextCache.set()``.
        """
        try:
            with self._lock:
                # If the key already exists, remove it so we can re-insert at the end.
                if key in self._store:
                    del self._store[key]
                else:
                    # Enforce the LRU cap (no TTL available at set time).
                    while len(self._store) >= self._max_entries:
                        self._store.popitem(last=False)

                self._store[key] = _CompiledEntry(
                    compiled=compiled.model_copy(deep=True),
                    stored_at=time.monotonic(),
                )
        except Exception:
            # A cache write failure must NEVER propagate.
            pass

    def age_seconds(
        self, key: CompiledQueryCacheKey, *, ttl_seconds: int
    ) -> float | None:
        """Return the age in seconds of a cached entry, or None if not present / expired.

        Used to populate ``CacheMetadata.cache_age_seconds``.

        Parameters
        ----------
        key:
            Pre-compile composite key.
        ttl_seconds:
            TTL for this lookup.  Returns None when ttl_seconds <= 0.

        Thread-safe.  Never raises.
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
        """Remove all entries.

        Called by the test-isolation reset hook (autouse pytest fixture in
        conftest.py).  Thread-safe.  Never raises.
        """
        try:
            with self._lock:
                self._store.clear()
        except Exception:
            pass

    @property
    def max_entries(self) -> int:
        """The configured maximum number of entries."""
        return self._max_entries

    def size(self) -> int:
        """Return the number of entries currently in the store (including possibly expired)."""
        with self._lock:
            return len(self._store)

    def configure(self, *, max_entries: int) -> None:
        """Update the ``max_entries`` cap on this singleton in place.

        The object identity is preserved -- only the cap changes. If the new
        cap is smaller than the current entry count, the least-recently-used
        entries are evicted immediately down to the new cap. Thread-safe.
        Raises ``ValueError`` for an invalid (< 1) cap.
        """
        if max_entries < 1:
            raise ValueError(f"CompiledQueryCache max_entries must be >= 1, got {max_entries}")
        with self._lock:
            self._max_entries = max_entries
            while len(self._store) > self._max_entries:
                self._store.popitem(last=False)

    # ------------------------------------------------------------------
    # Internal helpers (must be called with self._lock held)
    # ------------------------------------------------------------------

    @staticmethod
    def _is_expired(entry: _CompiledEntry, ttl_seconds: int) -> bool:
        """Return True if this entry has passed its TTL.  Must be called with lock held."""
        if ttl_seconds <= 0:
            return True
        return (time.monotonic() - entry.stored_at) > ttl_seconds


# ---------------------------------------------------------------------------
# Module-level singleton + reset hook
# ---------------------------------------------------------------------------

# Single long-lived singleton.  The TTL is NOT baked into this object — it is
# supplied per-call by the caller (MetricSqlCompiler reads it from settings on
# every compile request).  This means the singleton is NEVER swapped out at
# runtime: only its contents change (via clear() / set()).  This mirrors the
# ScopedContextCache pattern exactly.

_compiled_query_cache: CompiledQueryCache = CompiledQueryCache()
_compiled_query_cache_lock = Lock()


def get_compiled_query_cache() -> CompiledQueryCache:
    """Return the module-level CompiledQueryCache singleton.

    The singleton object is stable for the lifetime of the process.  The TTL
    is a per-call parameter supplied to ``CompiledQueryCache.get()`` and
    ``CompiledQueryCache.age_seconds()`` by the caller.  Use
    ``reset_compiled_query_cache()`` to clear all cached entries (e.g. in
    tests).

    Returns
    -------
    CompiledQueryCache
        The module-level singleton.
    """
    return _compiled_query_cache


def reset_compiled_query_cache() -> None:
    """Clear the module-level compiled-query cache.

    This is the ONE reset mechanism: it clears all stored entries from the
    singleton without replacing the object.  The singleton identity is
    preserved across calls.

    Called by:
    - The autouse pytest fixture in conftest.py to prevent cross-test cache
      pollution.

    Thread-safe.  Never raises.
    """
    try:
        with _compiled_query_cache_lock:
            _compiled_query_cache.clear()
    except Exception:
        pass


def reconfigure_compiled_query_cache(*, max_entries: int) -> None:
    """Apply a new ``max_entries`` cap to the module-level singleton in place.

    Called by ``composition.reconfigure_caches()`` after Settings has loaded
    (``CacheSettings.compiled_query_max_entries``). The singleton identity is
    preserved -- only its cap changes -- so this survives the ``clear()``-only
    autouse reset fixtures in ``conftest.py`` (they never touch ``max_entries``).
    """
    with _compiled_query_cache_lock:
        _compiled_query_cache.configure(max_entries=max_entries)
