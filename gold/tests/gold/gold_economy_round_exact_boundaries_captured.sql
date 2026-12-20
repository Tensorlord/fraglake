WITH captured_maps AS (
    SELECT
        match_id,
        map_partition,
        event_state_capture_status
    FROM {{ ref('stg_silver_event_state_availability') }}
    WHERE COALESCE(has_team_event_states, false) = true
        AND match_date >= DATE '2026-05-01'
        AND match_date < DATE '2026-06-01'
),
run_scope_rounds AS (
    SELECT DISTINCT
        g.match_id,
        g.map_partition,
        g.round_num
    FROM {{ ref('gold_economy_round') }} AS g
    INNER JOIN captured_maps AS cm
        ON g.match_id = cm.match_id
        AND g.map_partition = cm.map_partition
),
round_events_scoped AS (
    SELECT
        re.match_id,
        re.map_partition,
        re.round_num,
        re.start_tick
    FROM {{ ref('stg_silver_round_events') }} AS re
    INNER JOIN run_scope_rounds AS rs
        ON re.match_id = rs.match_id
        AND re.map_partition = rs.map_partition
        AND re.round_num = rs.round_num
),
freeze_events_scoped AS (
    SELECT fe.*
    FROM {{ ref('stg_silver_freeze_events') }} AS fe
    INNER JOIN run_scope_rounds AS rs
        ON fe.match_id = rs.match_id
        AND fe.map_partition = rs.map_partition
        AND fe.round_num = rs.round_num
),
boundary_ticks AS (
    SELECT
        re.match_id,
        re.map_partition,
        re.round_num,
        re.start_tick AS round_start_tick,
        COALESCE(
            MIN(CASE WHEN fe.old_is_freezetime = false AND fe.new_is_freezetime = true THEN fe.tick END),
            re.start_tick
        ) AS freeze_start_tick,
        COALESCE(
            MIN(CASE WHEN fe.old_is_freezetime = true AND fe.new_is_freezetime = false THEN fe.tick END),
            re.start_tick
        ) AS freeze_end_tick
    FROM round_events_scoped AS re
    LEFT JOIN freeze_events_scoped AS fe
        ON re.match_id = fe.match_id
        AND re.map_partition = fe.map_partition
        AND re.round_num = fe.round_num
    GROUP BY
        re.match_id,
        re.map_partition,
        re.round_num,
        re.start_tick
),
expected_start_ranked AS (
    SELECT
        tes.match_id,
        tes.map_partition,
        tes.round_num,
        tes.team_id,
        tes.team,
        tes.clan_name,
        tes.money,
        tes.equipment_value,
        CAST(tes.event_id AS varchar) AS event_id,
        tes.tick,
        bt.round_start_tick,
        bt.freeze_start_tick,
        CASE
            WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
                OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
            THEN 0
            ELSE 1
        END AS start_boundary_priority,
        ROW_NUMBER() OVER (
            PARTITION BY tes.match_id, tes.map_partition, tes.round_num, tes.team_id
            ORDER BY
                CASE
                    WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
                        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
                    THEN 0
                    ELSE 1
                END ASC,
                tes.tick ASC,
                tes.event_id ASC
        ) AS rn_start
    FROM {{ ref('stg_silver_team_event_states') }} AS tes
    INNER JOIN boundary_ticks AS bt
        ON tes.match_id = bt.match_id
        AND tes.map_partition = bt.map_partition
        AND tes.round_num = bt.round_num
    WHERE (
        LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
        OR LOWER(COALESCE(tes.event_type, '')) = 'round_start'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'round_start'
    )
),
selected_start AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        team,
        clan_name,
        money,
        equipment_value,
        event_id,
        tick,
        CASE
            WHEN start_boundary_priority = 0 THEN 'team_event_states.freeze_time_start'
            ELSE 'team_event_states.round_start_fallback'
        END AS expected_start_source,
        CASE
            WHEN start_boundary_priority IN (0, 1) THEN CAST(0 AS bigint)
            ELSE CAST(NULL AS bigint)
        END AS expected_start_tick_delta
    FROM expected_start_ranked
    WHERE rn_start = 1
),
expected_end_ranked AS (
    SELECT
        tes.match_id,
        tes.map_partition,
        tes.round_num,
        tes.team_id,
        tes.money,
        tes.equipment_value,
        CAST(tes.event_id AS varchar) AS event_id,
        tes.tick,
        bt.round_start_tick,
        bt.freeze_end_tick,
        CASE
            WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
                OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
            THEN 0
            ELSE 1
        END AS end_boundary_priority,
        ROW_NUMBER() OVER (
            PARTITION BY tes.match_id, tes.map_partition, tes.round_num, tes.team_id
            ORDER BY
                CASE
                    WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
                        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
                    THEN 0
                    ELSE 1
                END ASC,
                tes.tick ASC,
                tes.event_id ASC
        ) AS rn_end
    FROM {{ ref('stg_silver_team_event_states') }} AS tes
    INNER JOIN boundary_ticks AS bt
        ON tes.match_id = bt.match_id
        AND tes.map_partition = bt.map_partition
        AND tes.round_num = bt.round_num
    WHERE (
        LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
        OR LOWER(COALESCE(tes.event_type, '')) = 'round_start'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'round_start'
    )
),
selected_end AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        money,
        equipment_value,
        event_id,
        tick,
        CASE
            WHEN end_boundary_priority = 0 THEN 'team_event_states.freeze_time_end'
            ELSE 'team_event_states.round_start_fallback'
        END AS expected_end_source,
        CASE
            WHEN end_boundary_priority IN (0, 1) THEN CAST(0 AS bigint)
            ELSE CAST(NULL AS bigint)
        END AS expected_end_tick_delta
    FROM expected_end_ranked
    WHERE rn_end = 1
)

SELECT
    g.match_id,
    g.map_partition,
    g.round_num,
    g.team_id,
    g.event_state_capture_status,
    g.start_state_source,
    g.start_state_event_id,
    g.start_state_tick,
    g.start_state_tick_delta,
    g.end_state_source,
    g.end_state_event_id,
    g.end_state_tick,
    g.end_state_tick_delta,
    g.buy_type,
    s.event_id AS expected_start_event_id,
    s.tick AS expected_start_tick,
    e.event_id AS expected_end_event_id,
    e.tick AS expected_end_tick
FROM {{ ref('gold_economy_round') }} AS g
INNER JOIN captured_maps AS cm
    ON g.match_id = cm.match_id
    AND g.map_partition = cm.map_partition
LEFT JOIN selected_start AS s
    ON g.match_id = s.match_id
    AND g.map_partition = s.map_partition
    AND g.round_num = s.round_num
    AND g.team_id = s.team_id
LEFT JOIN selected_end AS e
    ON g.match_id = e.match_id
    AND g.map_partition = e.map_partition
    AND g.round_num = e.round_num
    AND g.team_id = e.team_id
WHERE COALESCE(g.event_state_capture_status, '') <> COALESCE(cm.event_state_capture_status, '')
    OR (
        s.event_id IS NOT NULL AND (
            g.start_state_source <> s.expected_start_source
            OR g.start_state_event_id <> s.event_id
            OR g.start_state_tick <> s.tick
            OR COALESCE(g.start_state_tick_delta, -9223372036854775808) <> s.expected_start_tick_delta
            OR g.approximated_freeze_start_team_state_tick <> s.tick
            OR g.freeze_start_money <> s.money
            OR g.freeze_start_equipment_value <> s.equipment_value
            OR COALESCE(g.team, '') <> COALESCE(s.team, '')
            OR COALESCE(g.clan_name, '') <> COALESCE(s.clan_name, '')
            OR g.buy_type IS NULL
        )
    )
    OR (
        s.event_id IS NULL AND (
            g.start_state_source <> 'team_event_states.missing'
            OR g.start_state_event_id IS NOT NULL
            OR g.start_state_tick IS NOT NULL
            OR g.start_state_tick_delta IS NOT NULL
            OR g.approximated_freeze_start_team_state_tick IS NOT NULL
            OR g.freeze_start_money IS NOT NULL
            OR g.freeze_start_equipment_value IS NOT NULL
            OR g.buy_type IS NOT NULL
        )
    )
    OR (
        e.event_id IS NOT NULL AND (
            g.end_state_source <> e.expected_end_source
            OR g.end_state_event_id <> e.event_id
            OR g.end_state_tick <> e.tick
            OR COALESCE(g.end_state_tick_delta, -9223372036854775808) <> e.expected_end_tick_delta
            OR g.approximated_freeze_end_team_state_tick <> e.tick
            OR g.freeze_end_money <> e.money
            OR g.freeze_end_equipment_value <> e.equipment_value
            OR (
                g.start_state_source <> 'team_event_states.missing'
                AND g.buy_type IS NULL
            )
        )
    )
    OR (
        e.event_id IS NULL AND (
            g.end_state_source <> 'team_event_states.missing'
            OR g.end_state_event_id IS NOT NULL
            OR g.end_state_tick IS NOT NULL
            OR g.end_state_tick_delta IS NOT NULL
            OR g.approximated_freeze_end_team_state_tick IS NOT NULL
            OR g.freeze_end_money IS NOT NULL
            OR g.freeze_end_equipment_value IS NOT NULL
            OR g.buy_type IS NOT NULL
        )
    )
