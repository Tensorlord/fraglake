{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_player_round_stats.
  flash_events_scoped scans stg_silver_flash_events and was referenced 6 times
  (players_in_round x2, player_profile x2, flash_instances, enemy_flash_rows). Each
  inline re-scanned the staging table, a major stage multiplier. Materialized as
  'table' so the scoped flash rows are computed once.
  Windowed via gold_scope_predicate on the flash_events alias and scoped to run-window
  rounds via the run_scope table.
#}

SELECT fe.*
FROM {{ ref('stg_silver_flash_events') }} AS fe
INNER JOIN {{ ref('gold_player_round_stats_run_scope') }} AS rs
    ON fe.match_id = rs.match_id
    AND fe.map_partition = rs.map_partition
    AND fe.round_num = rs.round_num
WHERE {{ gold_scope_predicate('fe') }}
