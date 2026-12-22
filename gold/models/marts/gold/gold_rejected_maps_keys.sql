{{ config(materialized='table') }}

{#
  SSOT read — gold_rejected_maps_keys
  =======================================================
  Reads the silver.dq_rejected_maps SSOT artifact to materialise the DISTINCT
  (match_id, map_partition) key set of maps rejected for any configured reason.
  This is the shared exclusion set consumed by SQL readers and dbt tests.

  This replaces the prior read of the Trino control-table (main.logs schema)
  maintained by the gold orchestrator. The quarantine is computed
  ONCE at silver write time; this model owns the reason list shared by readers.

  WHY materialize='table':
    MUST be materialized='table' (not view/ephemeral) — Trino inlines views and
    the per-file source fan-out returns (repo lore: stage-limit fix requires real
    tables, not views/ephemerals).

  WHY NOT windowed:
    This model selects the FULL rejected-key set unconditionally. The weekly rebuild
    driver runs `dbt run --select +tag:gold` per window (the window in the environment), which would
    overwrite this table with only the current window's rejected maps (all zero for
    Jun windows since rejected maps are Jan24–May06). If this model were scoped, the
    final no-window `dbt test` would EXISTS-join an empty/stale keys table and PASS
    VACUOUSLY, missing earlier-window leaks. Windowing is applied on the gold SIDE
    inside the test macro (gold_scope_predicate_optional('g')), not here. The full key
    set is tiny (~397 rows) and cheap to rebuild every window.

  match_date is NOT in the output — it is present in silver.dq_rejected_maps but
  unnecessary here: the test's gold_scope_predicate_optional('g') handles all
  windowing. Dropping it keeps the grain clean: DISTINCT (match_id, map_partition).

  Source: silver.dq_rejected_maps (Delta table written by the silver writer).
  SSOT canonical: gold_pipeline/rejected_maps.py CLAN_IDENTITY_SOURCE_COLUMNS.
  Silver rejection reasons are listed once below. Maps flagged
  round_events.map_incomplete join the same shared key set below, so every reader
  excludes them automatically. The reason unresolved_player is not in the list: a
  held match (a player without an HLTV identity) is published like any other, and
  the gold_v2 table held_maps lists its maps for consumers that leave them out. A
  held map with a listed reason as well is excluded for that reason.

  HARD ORDERING REQUIREMENT (silver-first; no fallback):
    silver.dq_rejected_maps MUST be produced by the silver pipeline AND
    registered/visible to Trino (this model reads it via source('silver',
    'dq_rejected_maps')) BEFORE any gold build / test that uses it.  There is no
    re-derivation fallback — the model fails fast if the source is absent.
    Sequence: run silver -> sync Trino metadata for silver.dq_rejected_maps -> run gold.

  CROSS-REPO DRIFT: the silver port (databricks_cs_transformations
    pipeline/rejected_maps_dq.py) must be kept in sync with the canonical column
    set (gold_pipeline/rejected_maps.py CLAN_IDENTITY_SOURCE_COLUMNS) — no shared
    module across repos.

  NOTE: the silver-write step (formerly the databricks_cs_transformations
    repo) is now IN this monorepo at silver/ (legacy Spark dead; live writer is
    DuckDB). silver/ and gold/ are co-located now — prefer a shared column-set
    module over manual cross-dir sync.

  grain: DISTINCT (match_id, map_partition) — ~397 maps as of 2026-06-22.
#}

SELECT DISTINCT
    rm.match_id,
    rm.map_partition
FROM {{ source('silver', 'dq_rejected_maps') }} AS rm
WHERE rm.rejection_reason IN (
    'blank_clan_identity',
    'partition_out_of_range',
    'no_usable_round',
    'foreign_demo',
    'overlapping_recordings',
    'no_state_tables',
    'duplicate_recording',
    'mislabelled_map_name',
    'mislabelled_player_side'
)

UNION

SELECT DISTINCT
    re.match_id,
    re.map_partition
FROM {{ source('silver', 'round_events') }} AS re
WHERE COALESCE(re.map_incomplete, FALSE)
