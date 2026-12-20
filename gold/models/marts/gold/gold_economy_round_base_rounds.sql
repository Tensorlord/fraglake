{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_economy_round.
  base_rounds was referenced 4 times inside gold_economy_round (run_scope_rounds,
  run_scope_maps, freeze_boundaries, round_capture_status). Trino INLINES a CTE on
  every reference, so each inline re-scanned stg_silver_round_events and re-evaluated
  the NOT EXISTS anti-join, multiplying plan stages toward QUERY_HAS_TOO_MANY_STAGES.
  Materialized as 'table' (NOT view/ephemeral — those inline exactly like CTEs and do
  NOT reduce stages) so it is computed once and read as a 1-stage scan.
  Windowed via gold_scope_predicate on the round-events base alias.
#}

WITH rejected_maps AS (
    {{ gold_rejected_maps_cte() }}
)

SELECT
    r.match_id,
    r.map_partition,
    r.round_num,
    r.start_tick,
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
