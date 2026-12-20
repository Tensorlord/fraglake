{{ config(tags=['gold', 'gold_v2', 'dq'], severity='error') }}

-- A kill is flagged when it precedes live start. On a map with a tick base reset
-- (a split demo) ticks restart in the second demo part, so the map live_start_tick
-- is not comparable with rounds of that part: such a kill is flagged only when it
-- precedes its own round's start_tick (same part). Rejected and incomplete maps are
-- excluded (the shared exclusion set gold_rejected_maps_keys).

SELECT
    kills.match_id, kills.map_partition, kills.round_num,
    kills.tick, metadata.live_start_tick, kills.round_start_tick,
    COALESCE(metadata.tick_base_reset, FALSE) AS tick_base_reset
FROM {{ source('silver', 'kill_events') }} AS kills
INNER JOIN {{ source('silver', 'match_metadata') }} AS metadata
    ON kills.match_id = metadata.match_id
    AND kills.map_partition = metadata.map_partition
WHERE NOT COALESCE(kills.is_aborted_instance, FALSE)
  AND CASE
        WHEN COALESCE(metadata.tick_base_reset, FALSE)
            THEN kills.tick < kills.round_start_tick
        ELSE metadata.live_start_tick IS NOT NULL
            AND kills.tick < metadata.live_start_tick
      END
  AND NOT EXISTS (
        SELECT 1
        FROM {{ ref('gold_rejected_maps_keys') }} AS rejected
        WHERE rejected.match_id = kills.match_id
          AND rejected.map_partition = kills.map_partition
  )
