{{ config(materialized='table') }}

{#
  Intermediate helper view for gold_clutch_events.
  Extracted to avoid Trino QUERY_HAS_TOO_MANY_STAGES (base_rounds was referenced
  9 times inside gold_clutch_events, each inline blowing up the plan).
  Materialized as 'view' so Trino computes it once per query plan.
  NOT ephemeral — ephemeral inlines the CTE and does not reduce stages.
#}

WITH rejected_maps AS (
    {{ gold_rejected_maps_cte() }}
)

SELECT
    match_id,
    map_partition,
    round_num,
    match_key,
    match_date,
    match_datetime,
    map_name,
    event_key,
    event_name,
    team1_key,
    team2_key,
    team1_name,
    team2_name,
    team1_hltv_id,
    team2_hltv_id,
    winner_team_id,
    winner_team,
    round_end_reason_name
FROM {{ ref('stg_silver_round_events') }} AS r
WHERE NOT EXISTS (
    SELECT 1
    FROM rejected_maps AS rm
    WHERE r.match_id = rm.match_id
        AND r.map_partition = rm.map_partition
)
    AND {{ gold_scope_predicate('r') }}
