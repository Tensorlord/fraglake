{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_player_round_stats.
  player_event_states_scoped scans the large stg_silver_player_event_states and was
  referenced 2 times (exact_player_round_start_ranked, exact_player_round_end_ranked).
  Each inline re-scanned the staging table. Materialized as 'table' so the scoped rows
  are computed once.
  Windowed via gold_scope_predicate on the player_event_states alias and scoped to
  run-window rounds via the run_scope table.
#}

SELECT pes.*
FROM {{ ref('stg_silver_player_event_states') }} AS pes
INNER JOIN {{ ref('gold_player_round_stats_run_scope') }} AS rs
    ON pes.match_id = rs.match_id
    AND pes.map_partition = rs.map_partition
    AND pes.round_num = rs.round_num
WHERE {{ gold_scope_predicate('pes') }}
