# Result Cache Operator Guide

## Overview

The analytics agent now implements a real in-process TTL + LRU result cache for
governed metric query results (the `RESULT` cache layer). When enabled, identical
governed queries served within the TTL window hit the cache instead of re-executing
against the query engine.

## Key properties

| Property | Value |
|---|---|
| Backend | In-process Python dict (OrderedDict LRU) + Lock |
| Persistence | None — cache resets on every process restart |
| Scope | Per-process; NOT shared across workers or restarts |
| Thread-safety | threading.Lock guards all get/set/evict operations |
| Cache layer implemented | `CacheLayer.RESULT` only |
| Other layers | DISABLED / BYPASSED (planned follow-ups) |

## Configuration

All cache settings live under the `CS2_AGENT_CACHE__` prefix:

| Env var | Default | Effect |
|---|---|---|
| `CS2_AGENT_CACHE__ENABLED` | `true` | Master on/off switch for all cache layers |
| `CS2_AGENT_CACHE__RESULT_TTL_SECONDS` | `300` | TTL for result entries (seconds). 0 = no TTL eviction |
| `CS2_AGENT_CACHE__RESULT_CACHE_MAX_ENTRIES` | `256` | LRU entry cap; bounded memory guarantee |

### Disable result caching

Set `CS2_AGENT_CACHE__ENABLED=false` **or** `CS2_AGENT_CACHE__RESULT_TTL_SECONDS=0` to
disable result caching. The executor will report `CacheStatus.DISABLED` as before.

## Cache key composition (correctness-critical)

A cache key is a SHA-256 hash of the following fields:

1. `sql_hash` — compiled SQL template hash (changes on metric/version change)
2. `bind_parameters` — filter values, date range, grain (different filters = different key)
3. `registry_checksum` — registry/schema version (schema migration = all keys invalid)
4. `engine` — duckdb vs trino vs clickhouse
5. `max_rows` — row cap
6. `environment` — local / test / staging / production

Changing ANY of these fields yields a different key (MISS, never a stale HIT).

Only the first 16 hex characters of the SHA-256 hash are exposed in
`CacheMetadata.cache_key_hash` — no raw SQL or parameter values are logged.

## TTL and eviction

- **TTL eviction**: lazy — stale entries are dropped on the next `GET` after their
  TTL expires. No background sweep.
- **LRU eviction**: eager — when the cache reaches `result_cache_max_entries`, the
  least-recently-used entry is dropped before inserting a new one. Expired entries
  are pruned first to maximize space.
- **Restart invalidation**: cache resets entirely on process restart (in-process only).
- **Schema migration invalidation**: a `registry_checksum` bump (e.g., adding a metric
  or changing a view definition) automatically invalidates all keys — stale entries
  become unreachable even within their TTL window, without any manual flush.

## Cache metadata in API responses

`MetricResult.cache_metadata` always includes a `RESULT` layer entry:

- **MISS**: first execution of a governed query; entry is set in cache.
- **HIT**: subsequent execution within TTL; `cache_age_seconds` and `ttl_seconds`
  are populated.
- **DISABLED**: cache is disabled or not configured.

## Safety invariants

- Only governed `MetricResult` objects (rows + summary + provenance + metadata) are
  cached. Raw SQL, provider prompts, session/user state, and free-form text are never
  stored.
- A cache failure (GET or SET) degrades silently to a normal query execution — it
  never changes answer semantics, only latency.
- `MetricResult` is an immutable Pydantic model (`validate_assignment=True` on
  `BaseContract`); shared references between cache hits are safe.
- The `explain_plan` field is operator-only evidence. It is cached inside the full
  `MetricResult` but stripped at the API serialization layer via
  `model_dump_client_safe()` — the cache does not affect this boundary.

## Memory sizing

Each cache entry holds a `MetricResult` with up to `max_rows` rows (default 1000).
At `result_cache_max_entries=256` (default), total memory is bounded by:

```
256 entries × (row payload + metadata) ≈ several MB for typical governed queries
```

Lower `result_cache_max_entries` if row payloads are consistently large (many columns,
many rows). The LRU cap provides a hard memory ceiling regardless of TTL.

## Deferred / planned follow-ups

The following cache layers are planned but not yet implemented. They return
`CacheStatus.BYPASSED` in health checks.

| Layer | Rationale / Design |
|---|---|
| `compiled_query` | In-process LRU keyed on (metric_id, dialect, registry_checksum); avoids re-compilation for repeated NL questions |
| `scoped_context` | Session-scoped planner context; short TTL; keyed on (session_id, registry_checksum) |
| `semantic_registry` | Registry object cache; invalidated on registry_checksum change; replaces repeated `get_registry()` I/O |
| `health` | TTL-based health-check result; avoids per-request engine ping |
| `provider_metadata` | Long-TTL provider model metadata cache |
| Disk persistence | Surviving restarts; requires serialization of MetricResult to disk; governed by `base_dir` + `*_disk_cap_mb` settings |
