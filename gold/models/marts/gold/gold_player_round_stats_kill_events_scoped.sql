{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_player_round_stats.
  kill_events_scoped scans the large stg_silver_kill_events and was referenced 7 times
  (players_in_round x3, player_profile x3, kills_clean x1). Each inline re-scanned the
  staging table joined to the round scope, a major stage multiplier. Materialized as
  'table' so the scoped kill rows are computed once.
  Windowed via gold_scope_predicate on the kill_events alias and scoped to run-window
  rounds via the run_scope table.
#}

SELECT ke.*
FROM {{ ref('stg_silver_kill_events') }} AS ke
INNER JOIN {{ ref('gold_player_round_stats_run_scope') }} AS rs
    ON ke.match_id = rs.match_id
    AND ke.map_partition = rs.map_partition
    AND ke.round_num = rs.round_num
WHERE {{ gold_scope_predicate('ke') }}
