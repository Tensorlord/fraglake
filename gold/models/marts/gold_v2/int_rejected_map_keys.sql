{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_rejected_map_keys — rejected and incomplete maps of the window
  ============================================================================
  Grain: one map of the window that gold excludes (match_id, map_partition).
  match_date is carried so the key set is window-scoped like every other int.

  This is the window-scoped counterpart of the legacy gold_rejected_maps_keys
  model, which reads all history on every run and stays as it is for the legacy
  marts. Every gold_v2 reader (int_round_base, the leakage test of the gold_v2
  models, the DQ queries of the gold_v2 chain) reads this relation.

  Why windowing is exact: a map has exactly one match_date in every silver table,
  and the rejected-map table is partitioned by that date, so the keys of a window
  are the unwindowed keys restricted to the window's dates. Every reader filters its
  own rows to the same window, so no map is judged against another window's set.

  Sources and reasons (the window slice of silver the run prefetched, see
  gold_pipeline/silver_window_prefetch.py):
  - silver_window.dq_rejected_maps: maps rejected for any configured reason. The
    reason list is the one of gold_rejected_maps_keys; a test keeps both lists equal.
  - silver_window.round_events: maps flagged map_incomplete.
  The reason unresolved_player is not in the list: a held match is published, and
  held_maps lists its maps.
  Both legs carry the window predicate (no full-history read).

  The window is required (gold_scope_predicate, not the optional form): the model
  has no meaning without a window, and a run without one fails before any read.
  ============================================================================
#}

WITH rejected_by_reason AS (
    SELECT
        rm.match_id,
        rm.map_partition,
        rm.match_date
    FROM {{ source('silver_window', 'dq_rejected_maps') }} AS rm
    WHERE {{ gold_scope_predicate('rm') }}
        AND rm.rejection_reason IN (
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
),
incomplete_maps AS (
    SELECT
        re.match_id,
        re.map_partition,
        re.match_date
    FROM {{ source('silver_window', 'round_events') }} AS re
    WHERE {{ gold_scope_predicate('re') }}
        AND COALESCE(re.map_incomplete, FALSE)
)

SELECT
    match_id,
    map_partition,
    match_date
FROM rejected_by_reason

UNION

SELECT
    match_id,
    map_partition,
    match_date
FROM incomplete_maps
