{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_team_round_stats.
  team_states_scoped scans the large stg_silver_team_states and was referenced 2 times
  (team_states_ranked, captured_team_states_windowed). Each inline re-scanned the
  staging table. Materialized as 'table' so the scoped rows are computed once.
  Windowed via gold_scope_predicate on the team_states alias and scoped to run-window
  rounds via the run_scope table.
#}

SELECT ts.*
FROM {{ ref('stg_silver_team_states') }} AS ts
INNER JOIN {{ ref('gold_team_round_stats_run_scope') }} AS rs
    ON ts.match_id = rs.match_id
    AND ts.map_partition = rs.map_partition
    AND ts.round_num = rs.round_num
WHERE {{ gold_scope_predicate('ts') }}
