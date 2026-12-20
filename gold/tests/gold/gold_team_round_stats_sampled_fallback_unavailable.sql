WITH unavailable_maps AS (
    SELECT
        match_id,
        map_partition,
        COALESCE(event_state_capture_status, 'unavailable') AS event_state_capture_status
    FROM {{ ref('stg_silver_event_state_availability') }}
    WHERE COALESCE(has_team_event_states, false) = false
),
run_scope_rounds AS (
    SELECT DISTINCT
        g.match_id,
        g.map_partition,
        g.round_num
    FROM {{ ref('gold_team_round_stats') }} AS g
    INNER JOIN unavailable_maps AS um
        ON g.match_id = um.match_id
        AND g.map_partition = um.map_partition
),
team_states_scoped AS (
    SELECT ts.*
    FROM {{ ref('stg_silver_team_states') }} AS ts
    INNER JOIN run_scope_rounds AS rs
        ON ts.match_id = rs.match_id
        AND ts.map_partition = rs.map_partition
        AND ts.round_num = rs.round_num
),
freeze_events_scoped AS (
    SELECT fe.*
    FROM {{ ref('stg_silver_freeze_events') }} AS fe
    INNER JOIN run_scope_rounds AS rs
        ON fe.match_id = rs.match_id
        AND fe.map_partition = rs.map_partition
        AND fe.round_num = rs.round_num
),
freeze_end_markers AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        MIN(tick) AS freeze_end_tick
    FROM freeze_events_scoped
    WHERE old_is_freezetime = true
        AND new_is_freezetime = false
    GROUP BY
        match_id,
        map_partition,
        round_num
),
expected_fallback AS (
    SELECT
        ts.match_id,
        ts.map_partition,
        ts.round_num,
        ts.team_id,
        ts.team,
        ts.clan_name,
        ts.money,
        ts.equipment_value,
        ts.tick,
        fm.freeze_end_tick,
        ROW_NUMBER() OVER (
            PARTITION BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id
            ORDER BY
                CASE
                    WHEN fm.freeze_end_tick IS NOT NULL AND ts.tick >= fm.freeze_end_tick THEN 0
                    ELSE 1
                END ASC,
                ts.tick ASC
        ) AS rn_start
    FROM team_states_scoped AS ts
    LEFT JOIN freeze_end_markers AS fm
        ON ts.match_id = fm.match_id
        AND ts.map_partition = fm.map_partition
        AND ts.round_num = fm.round_num
),
selected_fallback AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        team,
        clan_name,
        money,
        equipment_value,
        tick,
        freeze_end_tick
    FROM expected_fallback
    WHERE rn_start = 1
)

SELECT
    g.match_id,
    g.map_partition,
    g.round_num,
    g.team_id,
    g.team_side,
    g.clan_name,
    g.event_state_capture_status,
    g.start_state_source,
    g.start_state_event_id,
    g.start_state_tick,
    g.start_state_tick_delta,
    e.tick AS expected_tick,
    e.freeze_end_tick AS expected_freeze_end_tick
FROM {{ ref('gold_team_round_stats') }} AS g
INNER JOIN unavailable_maps AS um
    ON g.match_id = um.match_id
    AND g.map_partition = um.map_partition
LEFT JOIN selected_fallback AS e
    ON g.match_id = e.match_id
    AND g.map_partition = e.map_partition
    AND g.round_num = e.round_num
    AND g.team_id = e.team_id
WHERE e.team_id IS NULL
    OR g.start_state_source <> 'team_states.sampled_freeze_end'
    OR g.start_state_event_id IS NOT NULL
    OR g.start_state_tick <> e.tick
    OR COALESCE(g.start_state_tick_delta, -9223372036854775808) <>
        CASE
            WHEN e.freeze_end_tick IS NULL THEN CAST(0 AS bigint)
            ELSE CAST(e.tick - e.freeze_end_tick AS bigint)
        END
    OR g.start_money <> e.money
    OR g.start_equipment_value <> e.equipment_value
    OR COALESCE(g.team_side, '') <> COALESCE(e.team, '')
    OR COALESCE(g.clan_name, '') <> COALESCE(e.clan_name, '')
    OR COALESCE(g.event_state_capture_status, '') <> COALESCE(um.event_state_capture_status, '')
