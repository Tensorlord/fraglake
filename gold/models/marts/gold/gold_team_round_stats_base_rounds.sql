{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_team_round_stats.
  base_rounds was referenced 4 times (run_scope_rounds, run_scope_maps,
  round_capture_status, and the final SELECT join). Trino inlines each reference,
  re-scanning stg_silver_round_events and re-evaluating the rejected-maps anti-join.
  Materialized as 'table' so it is computed once and read as a 1-stage scan.
  Windowed via gold_scope_predicate on the round-events base alias.
#}

WITH rejected_maps AS (
    {{ gold_rejected_maps_cte() }}
)

SELECT
    r.match_id,
    r.map_partition,
    r.round_num,
    r.winner_team_id,
    r.round_end_reason_name,
    r.objective,
    r.ct_score,
    r.t_score,
    r.match_key,
    r.match_date,
    r.match_datetime,
    r.map_name,
    r.event_key,
    r.event_name,
    r.team1_key,
    r.team2_key,
    r.team1_name,
    r.team2_name,
    r.team1_hltv_id,
    r.team2_hltv_id
FROM {{ ref('stg_silver_round_events') }} AS r
WHERE
    {{ gold_scope_predicate('r') }}
    AND NOT EXISTS (
        SELECT 1
        FROM rejected_maps AS rm
        WHERE r.match_id = rm.match_id
            AND r.map_partition = rm.map_partition
    )
