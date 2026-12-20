{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_team_round_stats.
  exact_team_round_base was referenced 2 times in team_round_base (the UNION ALL body
  and the LEFT JOIN anti-match). It cascades over team_event_states_scoped ->
  team_event_states_freeze_end_ranked (a ROW_NUMBER dedup over the large
  stg_silver_team_event_states), so each inline re-scanned and re-ranked that staging
  table. Materialized as 'table' so that chain is computed once.
  team_event_states is windowed via gold_scope_predicate on its alias and scoped to
  run-window rounds; round_capture_status is the already-windowed intermediate table.
#}

WITH team_event_states_scoped AS (
    SELECT tes.*
    FROM {{ ref('stg_silver_team_event_states') }} AS tes
    INNER JOIN {{ ref('gold_team_round_stats_run_scope') }} AS rs
        ON tes.match_id = rs.match_id
        AND tes.map_partition = rs.map_partition
        AND tes.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('tes') }}
),
team_event_states_freeze_end_ranked AS (
    SELECT
        tes.match_id,
        tes.map_partition,
        tes.round_num,
        tes.team_id,
        tes.team,
        tes.clan_name,
        tes.team_hltv_id,
        tes.team_canonical_name,
        tes.team_identity_status,
        tes.money,
        tes.equipment_value,
        tes.event_id,
        tes.tick,
        ROW_NUMBER() OVER (
            PARTITION BY tes.match_id, tes.map_partition, tes.round_num, tes.team_id
            ORDER BY tes.tick ASC, tes.event_id ASC
        ) AS rn_start
    FROM team_event_states_scoped AS tes
    INNER JOIN {{ ref('gold_team_round_stats_round_capture_status') }} AS rcs
        ON tes.match_id = rcs.match_id
        AND tes.map_partition = rcs.map_partition
        AND tes.round_num = rcs.round_num
        AND rcs.has_team_event_states = true
    WHERE (
        LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
    )
)

SELECT
    tes.match_id,
    tes.map_partition,
    tes.round_num,
    tes.team_id,
    tes.team,
    tes.clan_name,
    tes.team_hltv_id,
    tes.team_canonical_name,
    tes.team_identity_status,
    tes.money AS start_money,
    tes.equipment_value AS start_equipment_value,
    rcs.event_state_capture_status,
    'team_event_states.freeze_time_end' AS start_state_source,
    tes.event_id AS start_state_event_id,
    tes.tick AS start_state_tick,
    CAST(0 AS bigint) AS start_state_tick_delta
FROM team_event_states_freeze_end_ranked AS tes
INNER JOIN {{ ref('gold_team_round_stats_round_capture_status') }} AS rcs
    ON tes.match_id = rcs.match_id
    AND tes.map_partition = rcs.map_partition
    AND tes.round_num = rcs.round_num
WHERE tes.rn_start = 1
