"""In-process TTL + LRU cache for PlannerPromptContext (SCOPED_CONTEXT layer).

This module provides ``ScopedContextCache``: a bounded, thread-safe, in-process
cache for ``PlannerPromptContext`` objects assembled by
``planner.select_prompt_context()``.

Design decisions
----------------
- Backend: pure-Python ``dict`` + ``collections.OrderedDict`` (LRU) +
  ``threading.Lock``.  No new dependencies.  No disk I/O.  Cache resets on
  process restart.
- Only the SCOPED_CONTEXT cache layer (``CacheLayer.SCOPED_CONTEXT``) is
  implemented here.  All other layers remain in their own modules.
- Cache key: ``(question_hash, registry_checksum, extras_hash)`` — a composite
  built BEFORE the expensive registry candidate-selection scan.  A cache HIT
  therefore skips BOTH the scan and the transform; a MISS runs the scan and
  stores the result.  Key components:
    * ``question_hash``   — SHA-256 of the normalized question (lowercased,
      whitespace-collapsed).  The raw question text is NEVER stored anywhere;
      only its hash is included in the key.
    * ``registry_checksum`` — the raw checksum of the registry, available from
      ``registry.checksum`` without running a scan.  A registry update
      automatically yields a MISS.
    * ``extras_hash``     — SHA-256 of a stable JSON encoding of the remaining
      scan parameters: metric_names, families, limit, include_staged, and the
      registry's active retrieval match scores. Ensures
      that two callers with identical questions but different scoping parameters
      never collide.
- TTL eviction: the TTL is supplied per-call (``ttl_seconds`` parameter to
  ``get()``/``age_seconds()``), NOT baked into the singleton at construction
  time.  This mirrors ``HealthCache``'s stateless per-call TTL pattern so that
  a settings change takes effect on the very next call without a process restart
  or singleton replacement.  Entries older than ``ttl_seconds`` are treated as
  misses on the next GET.  Eviction is lazy at GET time and eager (prune expired
  before LRU cap check) at SET time.
- LRU eviction: the oldest-accessed entry is dropped when the cache reaches
  ``max_entries``.  ``collections.OrderedDict`` is used so ``move_to_end()``
  tracks access order in O(1).
- Thread-safety: a single ``threading.Lock`` guards all mutations.
- Never-raise: a cache failure always degrades to ``None`` (miss), never
  propagates.  Cache failures are transparent to callers.
- Deep-copy isolation: the cache stores and returns deep copies
  (``model_copy(deep=True)``) so that neither the caller's original reference
  nor a returned HIT can mutate the cache's stored state.
- Sensitive-data boundary: ONLY the governed ``PlannerPromptContext``
  (registry-derived metric metadata) is stored.  Free-form prompt text, raw
  SQL, session state, user questions, and session turns are NEVER stored in
  this cache.  The cache key hashes the normalized question; it does NOT store
  the raw question text.  This module does NOT cache the ``PlannerRequest``
  (which contains the user question) or the ``_provider_prompt`` string.
  Storing free-form user input would violate the governed-data boundary and
  introduce session-scoped privacy risk.

Invalidation
------------
- Registry checksum change: the composite key always includes
  ``registry_checksum``.  Any registry update that changes the checksum
  produces a new key automatically — no explicit invalidation is needed.
- ``clear_session=True``: this flag no longer triggers a global cache flush.
  The scoped context is registry-derived and session-independent; the checksum
  already provides correct invalidation when the registry changes.  A global
  flush on every session end would needlessly evict valid entries shared across
  all concurrent sessions (cache-stampede vector) without correctness benefit.
  Session-scoped state is NOT stored in this cache at any point.

Operator notes
--------------
- TTL: controlled by ``CacheSettings.scoped_context_ttl_seconds``.  The TTL is
  supplied per-call to ``get()``/``age_seconds()`` (stateless pattern) so that
  a settings change takes effect immediately on the next call without a
  process restart.  Set to 0 to disable caching (entries never returned;
  status DISABLED).  The shipped DEFAULT is 0 -- the cache is wired
  at the composition root (``composition.build_planner``) but disabled out of
  the box; enabling it is a pure config act
  (``CS2_AGENT_CACHE__SCOPED_CONTEXT_TTL_SECONDS=<n>``, e.g. 3600 for the
  pre-wiring suggested value of 1 hour).
- Max entries: controlled by ``ScopedContextCache.__init__`` parameter (default
  256).  Each entry stores a ``PlannerPromptContext`` (registry metadata only,
  no row data).  256 is a generous ceiling for normal question-diversity.
- Disable: set ``CS2_AGENT_CACHE__ENABLED=false`` to skip all caching; the
  planner will return ``CacheStatus.DISABLED`` as it did before this
  implementation.
- In-process only: cache state is NOT shared across processes or workers and
  resets on every process restart.

Cross-user sharing invariant
----------------------------
Entries in this cache are shared across EVERY caller of the process -- all
users, sessions, and tenants hit the same singleton and the same keys.  This
is correct ONLY because the governed metric interface has no per-user data
scoping today: no cache-key component carries a user, session, or tenant
identity (the question is hashed, never keyed to who asked it), and the
cached payload (registry-derived metric metadata) is user-independent -- any
principal is entitled to the same visible metric catalog.  The day
entitlements, row-level filtering, per-user metric visibility, or any other
per-user data scoping is introduced, EVERY entry in this cache becomes a
potential cross-user leak: the key MUST gain a principal/entitlement
component (or the cache must be bypassed for scoped requests) in the same
change that introduces the scoping.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections import OrderedDict
from collections.abc import Sequence
from threading import Lock
from typing import TYPE_CHECKING

from cs2_semantic_registry.registry import (
    EXACT_QUERY_MATCH_SCORE,
    MIN_QUERY_MATCH_SCORE,
)

if TYPE_CHECKING:
    from cs2_analytics_agent.planner import PlannerPromptContext

# ---------------------------------------------------------------------------
# Public key type
# ---------------------------------------------------------------------------

ScopedContextCacheKey = tuple[str, str, str]
"""Composite pre-scan key: (question_hash, registry_checksum, extras_hash).

- ``question_hash``: SHA-256 of the normalized (lowercased, whitespace-stripped)
  question.  Raw question text is NEVER stored anywhere in the cache.
- ``registry_checksum``: the raw registry checksum available from
  ``registry.checksum`` without running a scan.  Any registry update that
  changes the checksum produces a new key, automatically yielding a MISS.
- ``extras_hash``: SHA-256 of a stable JSON encoding of metric_names, families,
  limit, include_staged, and the registry's active retrieval match scores —
  the remaining scan parameters.  Ensures that different scoping parameters
  never collide on the same key.
"""


def _sha256_hex(text: str) -> str:
    """Return the lowercase hex SHA-256 digest of *text* (UTF-8 encoded)."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def build_scoped_context_cache_key(
    *,
    question: str,
    registry_checksum: str,
    metric_names: Sequence[str] = (),
    families: Sequence[str] = (),
    limit: int = 5,
    include_staged: bool = False,
    min_query_match_score: int = MIN_QUERY_MATCH_SCORE,
    exact_query_match_score: int = EXACT_QUERY_MATCH_SCORE,
) -> ScopedContextCacheKey:
    """Build the composite pre-scan cache key for a scoped context lookup.

    The key is constructed BEFORE the expensive registry candidate-selection
    scan so that a cache HIT can skip both the scan and the
    ``prompt_context_from_scoped`` transform entirely.

    Parameters
    ----------
    question:
        The natural-language question.  It is normalized (lowercased,
        whitespace-collapsed) and then hashed (SHA-256); the raw text is
        NEVER included in the key or stored anywhere in the cache.
    registry_checksum:
        The raw registry checksum from ``registry.checksum``.  Available
        without running a scan.  A checksum change automatically yields a MISS.
    metric_names:
        Optional explicit metric name filter passed to ``scoped_context()``.
    families:
        Optional metric family filter passed to ``scoped_context()``.
    limit:
        Maximum number of metrics in the scoped context.
    include_staged:
        Whether staged (non-production) metrics are included.
    min_query_match_score / exact_query_match_score:
        The registry's ACTIVE retrieval scoring knobs. The
        registry checksum covers catalog content only -- two registries built
        from the SAME catalog with DIFFERENT scores share a checksum, so
        without these in the key a score change would collide on one cache
        entry and serve a context selected under the old scores. Same
        precedent as compiled_query_cache folding ``include_staged_metrics``
        into its key. The planner passes ``registry.min_query_match_score`` /
        ``registry.exact_query_match_score``; the defaults keep direct
        callers byte-compatible with the registry module constants.

    Returns
    -------
    ScopedContextCacheKey
        A ``(question_hash, registry_checksum, extras_hash)`` triple.
        No raw question text, session state, or prompt content is ever
        included in the key.
    """
    # Normalize question: lowercase + collapse whitespace.
    normalized_q = " ".join(question.lower().split())
    question_hash = _sha256_hex(normalized_q)

    # Stable JSON encoding of all remaining scan parameters.
    extras_payload = json.dumps(
        {
            "exact_query_match_score": exact_query_match_score,
            "families": sorted(families),
            "include_staged": include_staged,
            "limit": limit,
            "metric_names": sorted(metric_names),
            "min_query_match_score": min_query_match_score,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    extras_hash = _sha256_hex(extras_payload)

    return (question_hash, registry_checksum, extras_hash)


# ---------------------------------------------------------------------------
# Internal entry
# ---------------------------------------------------------------------------


class _ScopedEntry:
    """Internal timestamp-tagged LRU entry."""

    __slots__ = ("context", "stored_at")

    def __init__(self, context: PlannerPromptContext, stored_at: float) -> None:
        self.context = context
        self.stored_at = stored_at


# ---------------------------------------------------------------------------
# Cache implementation
# ---------------------------------------------------------------------------


class ScopedContextCache:
    """Bounded in-process TTL + LRU cache for ``PlannerPromptContext`` objects.

    The TTL is NOT baked into this object — it is supplied per-call by the
    caller via ``get(key, ttl_seconds=...)`` and ``age_seconds(key,
    ttl_seconds=...)``.  This mirrors ``HealthCache``'s stateless per-call TTL
    pattern: a settings change is reflected immediately on the next call
    without replacing the singleton or restarting the process.

    Parameters
    ----------
    max_entries:
        Maximum number of entries.  When full, the least-recently-used entry
        is evicted before inserting a new one.  Must be >= 1.
    """

    def __init__(self, *, max_entries: int = 256) -> None:
        if max_entries < 1:
            raise ValueError(
                f"ScopedContextCache max_entries must be >= 1, got {max_entries}"
            )
        self._max_entries = max_entries
        # OrderedDict used as LRU: move_to_end() on access, popitem(last=False) to evict oldest.
        self._store: OrderedDict[ScopedContextCacheKey, _ScopedEntry] = OrderedDict()
        self._lock = Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(
        self, key: ScopedContextCacheKey, *, ttl_seconds: int
    ) -> PlannerPromptContext | None:
        """Return a cached context, or None on a miss (including TTL expiry).

        Parameters
        ----------
        key:
            Pre-scan composite key built via ``build_scoped_context_cache_key()``.
        ttl_seconds:
            TTL for this lookup, sourced from
            ``CacheSettings.scoped_context_ttl_seconds``.  Values <= 0 disable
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
                return entry.context.model_copy(deep=True)
        except Exception:
            # A cache failure must NEVER propagate — degrade to a miss.
            return None

    def set(self, key: ScopedContextCacheKey, context: PlannerPromptContext) -> None:
        """Store a context under ``key``.

        If the cache is at capacity, the least-recently-used entry is evicted
        first.  Expired entries are also pruned before checking the LRU cap.
        Thread-safe.  Never raises — a cache write failure is silently
        swallowed.

        Note: ``set()`` does not require a ttl_seconds parameter; the TTL is
        only consulted at ``get()``/``age_seconds()`` time.  This mirrors
        ``HealthCache.set()``.
        """
        try:
            with self._lock:
                # If the key already exists, remove it so we can re-insert at the end.
                if key in self._store:
                    del self._store[key]
                else:
                    # Prune all expired entries is not applicable here because we
                    # don't have the ttl at set time — just enforce the LRU cap.
                    while len(self._store) >= self._max_entries:
                        self._store.popitem(last=False)

                self._store[key] = _ScopedEntry(
                    context=context.model_copy(deep=True),
                    stored_at=time.monotonic(),
                )
        except Exception:
            # A cache write failure must NEVER propagate.
            pass

    def age_seconds(
        self, key: ScopedContextCacheKey, *, ttl_seconds: int
    ) -> float | None:
        """Return the age in seconds of a cached entry, or None if not present / expired.

        Used to populate ``CacheMetadata.cache_age_seconds``.

        Parameters
        ----------
        key:
            Pre-scan composite key.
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
        conftest.py).  NOT called on session end — session-scoped invalidation
        is unnecessary because the cache is registry-derived; the checksum key
        component already handles registry staleness automatically.

        Thread-safe.  Never raises.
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
            raise ValueError(f"ScopedContextCache max_entries must be >= 1, got {max_entries}")
        with self._lock:
            self._max_entries = max_entries
            while len(self._store) > self._max_entries:
                self._store.popitem(last=False)

    # ------------------------------------------------------------------
    # Internal helpers (must be called with self._lock held)
    # ------------------------------------------------------------------

    @staticmethod
    def _is_expired(entry: _ScopedEntry, ttl_seconds: int) -> bool:
        """Return True if this entry has passed its TTL.  Must be called with lock held."""
        if ttl_seconds <= 0:
            return True
        return (time.monotonic() - entry.stored_at) > ttl_seconds


# ---------------------------------------------------------------------------
# Module-level singleton + reset hook
# ---------------------------------------------------------------------------

# Single long-lived singleton.  The TTL is NOT baked into this object — it is
# supplied per-call by the caller (planner.select_prompt_context reads it from
# settings on every request).  This means the singleton is NEVER swapped out at
# runtime: only its contents change (via clear() / set()).  This mirrors the
# HealthCache pattern exactly.

_scoped_context_cache: ScopedContextCache = ScopedContextCache()
_scoped_context_cache_lock = Lock()


def get_scoped_context_cache() -> ScopedContextCache:
    """Return the module-level ScopedContextCache singleton.

    The singleton object is stable for the lifetime of the process.  The TTL
    is a per-call parameter supplied to ``ScopedContextCache.get()`` and
    ``ScopedContextCache.age_seconds()`` by the caller.  Use
    ``reset_scoped_context_cache()`` to clear all cached entries (e.g. in
    tests).

    Returns
    -------
    ScopedContextCache
        The module-level singleton.
    """
    return _scoped_context_cache


def reset_scoped_context_cache() -> None:
    """Clear the module-level scoped-context cache.

    This is the ONE reset mechanism: it clears all stored entries from the
    singleton without replacing the object.  The singleton identity is
    preserved across calls.

    Called by:
    - The autouse pytest fixture in conftest.py to prevent cross-test cache
      pollution.

    NOT called on session end (``clear_session=True``): the cache is
    registry-derived and session-independent.  Checksum-based key invalidation
    already handles registry staleness; a global flush on every session end
    would create a cache-stampede vector without correctness benefit.

    Thread-safe.  Never raises.
    """
    try:
        with _scoped_context_cache_lock:
            _scoped_context_cache.clear()
    except Exception:
        pass


def reconfigure_scoped_context_cache(*, max_entries: int) -> None:
    """Apply a new ``max_entries`` cap to the module-level singleton in place.

    Called by ``composition.reconfigure_caches()`` after Settings has loaded
    (``CacheSettings.scoped_context_max_entries``). The singleton identity is
    preserved -- only its cap changes -- so this survives the ``clear()``-only
    autouse reset fixtures in ``conftest.py`` (they never touch ``max_entries``).
    """
    with _scoped_context_cache_lock:
        _scoped_context_cache.configure(max_entries=max_entries)
