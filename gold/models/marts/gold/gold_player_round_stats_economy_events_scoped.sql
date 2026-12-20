{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_player_round_stats.
  economy_events_scoped scans stg_silver_economy_events and was referenced 2 times
  (players_in_round, player_profile). Each inline re-scanned the staging table.
  Materialized as 'table' so the scoped economy rows are computed once.
  Windowed via gold_scope_predicate on the economy_events alias and scoped to
  run-window rounds via the run_scope table.
#}

SELECT ee.*
FROM {{ ref('stg_silver_economy_events') }} AS ee
INNER JOIN {{ ref('gold_player_round_stats_run_scope') }} AS rs
    ON ee.match_id = rs.match_id
    AND ee.map_partition = rs.map_partition
    AND ee.round_num = rs.round_num
WHERE {{ gold_scope_predicate('ee') }}
