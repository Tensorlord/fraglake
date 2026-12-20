{{ config(tags=['gold', 'gold_v2', 'dq'], severity='error') }}

-- Player freeze spend is NULL unless both exact freeze boundaries and money
-- values exist; otherwise it is freeze_start_money - freeze_end_money. The
-- boundary columns are in int_player_round_state, the mart does not expose them.
-- A freeze start after the freeze end is no boundary: the spend of
-- such a row must be NULL, so a non-NULL spend with start tick > end tick is a row.
-- On round 1 a freeze start money below 800 (the CS2 start money,
-- ROUND_ONE_START_MONEY in gold_pipeline/freeze_spend.py) was recorded after the
-- player's purchases, so the spend is NULL.
-- Window-scoped on the mart: int_player_round_state holds only the window,
-- so a mart row of another window would find no state and be reported.
SELECT
    mart.match_id, mart.map_partition, mart.round_num, mart.player_steam_id,
    mart.freeze_spend
FROM {{ ref('fact_player_round') }} AS mart
LEFT JOIN {{ ref('int_player_round_state') }} AS state
    ON mart.match_id = state.match_id
    AND mart.map_partition = state.map_partition
    AND mart.round_num = state.round_num
    AND mart.player_steam_id = state.player_steam_id
WHERE {{ gold_scope_predicate_optional('mart') }}
AND (
    (mart.freeze_spend IS NOT NULL AND state.freeze_start_tick > state.freeze_end_tick)
    OR mart.freeze_spend IS DISTINCT FROM CASE
    WHEN state.freeze_start_money IS NOT NULL AND state.freeze_end_money IS NOT NULL
     AND state.freeze_start_event_id IS NOT NULL AND state.freeze_end_event_id IS NOT NULL
     AND NOT (mart.round_num = 1 AND state.freeze_start_money < 800)
    THEN CAST(state.freeze_start_money - state.freeze_end_money AS BIGINT)
    ELSE CAST(NULL AS BIGINT) END
)
