{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_economy_round.
  team_event_states_scoped scans stg_silver_team_event_states and was referenced 3
  times inside gold_economy_round (team_round_identity_candidates,
  captured_start_candidates, captured_end_candidates). Each inline re-scanned the
  staging table. Materialized as 'table' so the scoped rows are computed once.
  Windowed via gold_scope_predicate on the team_event_states alias and scoped to
  run-window rounds via the run_scope table.
#}

SELECT tes.*
FROM {{ ref('stg_silver_team_event_states') }} AS tes
INNER JOIN {{ ref('gold_economy_round_run_scope') }} AS rs
    ON tes.match_id = rs.match_id
    AND tes.map_partition = rs.map_partition
    AND tes.round_num = rs.round_num
WHERE {{ gold_scope_predicate('tes') }}
