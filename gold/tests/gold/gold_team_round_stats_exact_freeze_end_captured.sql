WITH captured_maps AS (
    SELECT
        match_id,
        map_partition,
        COALESCE(event_state_capture_status, 'unavailable') AS event_state_capture_status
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
    FROM {{ ref('gold_team_round_stats') }} AS g
    INNER JOIN captured_maps AS cm
        ON g.match_id = cm.match_id
        AND g.map_partition = cm.map_partition
),
expected_exact AS (
    SELECT
        tes.match_id,
        tes.map_partition,
        tes.round_num,
        tes.team_id,
        tes.team,
        tes.clan_name,
        tes.money,
        tes.equipment_value,
        tes.event_id,
        tes.tick,
        ROW_NUMBER() OVER (
            PARTITION BY tes.match_id, tes.map_partition, tes.round_num, tes.team_id
            ORDER BY tes.tick ASC, tes.event_id ASC
        ) AS rn_start
    FROM {{ ref('stg_silver_team_event_states') }} AS tes
    INNER JOIN captured_maps AS cm
        ON tes.match_id = cm.match_id
        AND tes.map_partition = cm.map_partition
    WHERE (
        LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
    )
),
selected_exact AS (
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
        tick
    FROM expected_exact
    WHERE rn_start = 1
),
expected_sampled AS (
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
        ROW_NUMBER() OVER (
            PARTITION BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id
            ORDER BY ts.tick ASC
        ) AS rn_start
    FROM {{ ref('stg_silver_team_states') }} AS ts
    INNER JOIN run_scope_rounds AS rs
        ON ts.match_id = rs.match_id
        AND ts.map_partition = rs.map_partition
        AND ts.round_num = rs.round_num
),
selected_sampled AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        team,
        clan_name,
        money,
        equipment_value,
        tick
    FROM expected_sampled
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
    cm.event_state_capture_status AS expected_capture_status,
    e.event_id AS expected_event_id,
    e.tick AS expected_exact_tick,
    s.tick AS expected_sampled_tick
FROM {{ ref('gold_team_round_stats') }} AS g
INNER JOIN captured_maps AS cm
    ON g.match_id = cm.match_id
    AND g.map_partition = cm.map_partition
LEFT JOIN selected_exact AS e
    ON g.match_id = e.match_id
    AND g.map_partition = e.map_partition
    AND g.round_num = e.round_num
    AND g.team_id = e.team_id
LEFT JOIN selected_sampled AS s
    ON g.match_id = s.match_id
    AND g.map_partition = s.map_partition
    AND g.round_num = s.round_num
    AND g.team_id = s.team_id
WHERE COALESCE(g.event_state_capture_status, '') <> COALESCE(cm.event_state_capture_status, '')
    OR (
        e.event_id IS NOT NULL
        AND (
            g.start_state_source <> 'team_event_states.freeze_time_end'
            OR g.start_state_event_id <> e.event_id
            OR g.start_state_tick <> e.tick
            OR COALESCE(g.start_state_tick_delta, -1) <> 0
            OR g.start_money <> e.money
            OR g.start_equipment_value <> e.equipment_value
            OR COALESCE(g.team_side, '') <> COALESCE(e.team, '')
            OR COALESCE(g.clan_name, '') <> COALESCE(e.clan_name, '')
        )
    )
    OR (
        e.event_id IS NULL
        AND (
            s.team_id IS NULL
            OR g.start_state_source <> 'team_states.sampled_round_start'
            OR g.start_state_event_id IS NOT NULL
            OR g.start_state_tick <> s.tick
            OR COALESCE(g.start_state_tick_delta, -1) <> 0
            OR g.start_money <> s.money
            OR g.start_equipment_value <> s.equipment_value
            OR COALESCE(g.team_side, '') <> COALESCE(s.team, '')
            OR COALESCE(g.clan_name, '') <> COALESCE(s.clan_name, '')
        )
    )
