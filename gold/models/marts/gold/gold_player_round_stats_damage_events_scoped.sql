{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_player_round_stats.
  damage_events_scoped scans the large stg_silver_damage_events and was referenced 7
  times (players_in_round x2, player_profile x2, damage_dealt, damage_taken,
  grenade_damage). Each inline re-scanned the staging table, a major stage multiplier.
  Materialized as 'table' so the scoped damage rows are computed once.
  Windowed via gold_scope_predicate on the damage_events alias and scoped to run-window
  rounds via the run_scope table.
#}

SELECT de.*
FROM {{ ref('stg_silver_damage_events') }} AS de
INNER JOIN {{ ref('gold_player_round_stats_run_scope') }} AS rs
    ON de.match_id = rs.match_id
    AND de.map_partition = rs.map_partition
    AND de.round_num = rs.round_num
WHERE {{ gold_scope_predicate('de') }}
