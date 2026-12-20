{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_economy_round.
  team_states_scoped scans the large stg_silver_team_states and was referenced 3
  times inside gold_economy_round (team_round_identity_candidates,
  sampled_start_candidates, sampled_end_candidates). Each inline re-scanned the
  staging table, a major stage multiplier. Materialized as 'table' so the scoped
  team-state rows are computed once.
  Windowed via gold_scope_predicate on the team_states alias (matches the original
  CTE's WHERE clause) and scoped to run-window rounds via the run_scope table.
#}

SELECT ts.*
FROM {{ ref('stg_silver_team_states') }} AS ts
INNER JOIN {{ ref('gold_economy_round_run_scope') }} AS rs
    ON ts.match_id = rs.match_id
    AND ts.map_partition = rs.map_partition
    AND ts.round_num = rs.round_num
WHERE {{ gold_scope_predicate('ts') }}
