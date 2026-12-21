{{ config(tags=['gold_v2', 'dq'], severity='error') }}

-- A kill is flagged when it precedes live start. On a map with a tick base reset
-- (a split demo) ticks restart in the second demo part, so the map live_start_tick
-- is not comparable with rounds of that part: such a kill is flagged only when it
-- precedes its own round's start_tick (same part). Rejected and incomplete maps are
-- excluded (the window's exclusion set int_rejected_map_keys). The kills are those of the
-- window, the set that excludes them is the set of the same window. The query reads the
-- window slice of silver the run prefetched (silver_window) and requires the window, like the
-- model it reads: a run of the gold_v2 chain always has one, and the exclusion set of
-- another window would flag the kills of maps it does not know.

SELECT
    kills.match_id, kills.map_partition, kills.round_num,
    kills.tick, metadata.live_start_tick, kills.round_start_tick,
    COALESCE(metadata.tick_base_reset, FALSE) AS tick_base_reset
FROM {{ source('silver_window', 'kill_events') }} AS kills
INNER JOIN {{ source('silver_window', 'match_metadata') }} AS metadata
    ON kills.match_id = metadata.match_id
    AND kills.map_partition = metadata.map_partition
WHERE {{ gold_scope_predicate('kills') }}
  AND {{ gold_scope_predicate('metadata') }}
  AND NOT COALESCE(kills.is_aborted_instance, FALSE)
  AND CASE
        WHEN COALESCE(metadata.tick_base_reset, FALSE)
            THEN kills.tick < kills.round_start_tick
        ELSE metadata.live_start_tick IS NOT NULL
            AND kills.tick < metadata.live_start_tick
      END
  AND NOT EXISTS (
        SELECT 1
        FROM {{ ref('int_rejected_map_keys') }} AS rejected
        WHERE rejected.match_id = kills.match_id
          AND rejected.map_partition = kills.map_partition
  )
