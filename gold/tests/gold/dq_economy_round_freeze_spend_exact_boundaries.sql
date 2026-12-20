{{ config(tags=['gold', 'gold_v2', 'dq'], severity='error') }}

-- Team freeze spend is start minus end money only with both exact freeze boundaries
-- (freeze_time_start, or the round_start fallback on round 1, and freeze_time_end),
-- both money values, the same number of alive players at both boundary rows and a
-- start money not below the end money; otherwise it is NULL. The alive counts are in
-- int_team_round_state, the mart does not expose them (a player missing at
-- one boundary moves the team money by his whole money). On round 1 a start
-- money below 800 per alive player (the CS2 start money, ROUND_ONE_START_MONEY in
-- gold_pipeline/freeze_spend.py) was recorded after purchases, so the spend is NULL.
-- Window-scoped on the mart: int_team_round_state holds only the window, so a
-- mart row of another window would find no counts and be reported.
SELECT
    mart.match_id, mart.map_partition, mart.round_num, mart.team_id,
    mart.freeze_spend
FROM {{ ref('fact_economy_round') }} AS mart
LEFT JOIN {{ ref('int_team_round_state') }} AS state
    ON mart.match_id = state.match_id
    AND mart.map_partition = state.map_partition
    AND mart.round_num = state.round_num
    AND mart.team_id = state.team_id
WHERE {{ gold_scope_predicate_optional('mart') }}
AND mart.freeze_spend IS DISTINCT FROM CASE
    WHEN (
        mart.start_state_source = 'team_event_states.freeze_time_start'
        OR (mart.round_num = 1 AND mart.start_state_source = 'team_event_states.round_start_fallback')
    )
     AND mart.end_state_source = 'team_event_states.freeze_time_end'
     AND mart.freeze_start_money IS NOT NULL AND mart.freeze_end_money IS NOT NULL
     AND state.fs_exact_alive_players = state.fe_exact_alive_players
     AND mart.freeze_start_money >= mart.freeze_end_money
     AND NOT (mart.round_num = 1 AND mart.freeze_start_money < state.fs_exact_alive_players * 800)
    THEN CAST(mart.freeze_start_money - mart.freeze_end_money AS BIGINT)
    ELSE CAST(NULL AS BIGINT) END
