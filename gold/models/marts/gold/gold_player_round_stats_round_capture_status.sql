{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_player_round_stats.
  round_capture_status was referenced 3 times (exact_player_round_start_ranked,
  exact_player_round_end_ranked, player_round_state). Each inline re-built the
  base_rounds LEFT JOIN event_state_availability scan. Materialized as 'table' so it
  is computed once. Carries match_date (from windowed base_rounds) for window scope.
#}

WITH base_rounds AS (
    SELECT *
    FROM {{ ref('gold_player_round_stats_base_rounds') }}
),
run_scope_maps AS (
    SELECT DISTINCT
        match_id,
        map_partition
    FROM base_rounds
),
event_state_availability_scoped AS (
    SELECT esa.*
    FROM {{ ref('stg_silver_event_state_availability') }} AS esa
    INNER JOIN run_scope_maps AS rm
        ON esa.match_id = rm.match_id
        AND esa.map_partition = rm.map_partition
)

SELECT
    br.match_id,
    br.map_partition,
    br.round_num,
    br.match_date,
    COALESCE(esa.event_state_capture_status, 'unavailable') AS event_state_capture_status,
    COALESCE(esa.has_player_event_states, false) AS has_player_event_states
FROM base_rounds AS br
LEFT JOIN event_state_availability_scoped AS esa
    ON br.match_id = esa.match_id
    AND br.map_partition = esa.map_partition
