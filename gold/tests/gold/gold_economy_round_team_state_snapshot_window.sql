WITH unavailable_maps AS (
    SELECT
        match_id,
        map_partition,
        COALESCE(event_state_capture_status, 'unavailable') AS event_state_capture_status
    FROM {{ ref('stg_silver_event_state_availability') }}
    WHERE COALESCE(has_team_event_states, false) = false
        AND match_date >= DATE '2026-03-01'
        AND match_date < DATE '2026-04-15'
),
run_scope_rounds AS (
    SELECT DISTINCT
        g.match_id,
        g.map_partition,
        g.round_num,
        g.team_id
    FROM {{ ref('gold_economy_round') }} AS g
    INNER JOIN unavailable_maps AS um
        ON g.match_id = um.match_id
        AND g.map_partition = um.map_partition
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
expected_start AS (
    SELECT
        rs.match_id,
        rs.map_partition,
        rs.round_num,
        rs.team_id,
        min_by(ts.team, ts.tick) FILTER (WHERE ts.tick >= bt.freeze_start_tick) AS next_team,
        max_by(ts.team, ts.tick) FILTER (WHERE ts.tick < bt.freeze_start_tick) AS previous_team,
        min_by(ts.clan_name, ts.tick) FILTER (WHERE ts.tick >= bt.freeze_start_tick) AS next_clan_name,
        max_by(ts.clan_name, ts.tick) FILTER (WHERE ts.tick < bt.freeze_start_tick) AS previous_clan_name,
        min_by(ts.tick, ts.tick) FILTER (WHERE ts.tick >= bt.freeze_start_tick) AS next_start_tick,
        max_by(ts.tick, ts.tick) FILTER (WHERE ts.tick < bt.freeze_start_tick) AS previous_start_tick,
        min_by(ts.money, ts.tick) FILTER (WHERE ts.tick >= bt.freeze_start_tick) AS next_start_money,
        max_by(ts.money, ts.tick) FILTER (WHERE ts.tick < bt.freeze_start_tick) AS previous_start_money,
        min_by(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick >= bt.freeze_start_tick) AS next_start_equipment_value,
        max_by(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick < bt.freeze_start_tick) AS previous_start_equipment_value,
        bt.freeze_start_tick
    FROM run_scope_rounds AS rs
    INNER JOIN boundary_ticks AS bt
        ON rs.match_id = bt.match_id
        AND rs.map_partition = bt.map_partition
        AND rs.round_num = bt.round_num
    LEFT JOIN {{ ref('stg_silver_team_states') }} AS ts
        ON rs.match_id = ts.match_id
        AND rs.map_partition = ts.map_partition
        AND rs.round_num = ts.round_num
        AND rs.team_id = ts.team_id
        AND ts.tick BETWEEN bt.freeze_start_tick - 32 AND bt.freeze_start_tick + 128
    GROUP BY
        rs.match_id,
        rs.map_partition,
        rs.round_num,
        rs.team_id,
        bt.freeze_start_tick
),
expected_end AS (
    SELECT
        rs.match_id,
        rs.map_partition,
        rs.round_num,
        rs.team_id,
        min_by(ts.tick, ts.tick) FILTER (WHERE ts.tick >= bt.freeze_end_tick) AS next_end_tick,
        max_by(ts.tick, ts.tick) FILTER (WHERE ts.tick < bt.freeze_end_tick) AS previous_end_tick,
        min_by(ts.money, ts.tick) FILTER (WHERE ts.tick >= bt.freeze_end_tick) AS next_end_money,
        max_by(ts.money, ts.tick) FILTER (WHERE ts.tick < bt.freeze_end_tick) AS previous_end_money,
        min_by(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick >= bt.freeze_end_tick) AS next_end_equipment_value,
        max_by(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick < bt.freeze_end_tick) AS previous_end_equipment_value,
        bt.freeze_end_tick
    FROM run_scope_rounds AS rs
    INNER JOIN boundary_ticks AS bt
        ON rs.match_id = bt.match_id
        AND rs.map_partition = bt.map_partition
        AND rs.round_num = bt.round_num
    LEFT JOIN {{ ref('stg_silver_team_states') }} AS ts
        ON rs.match_id = ts.match_id
        AND rs.map_partition = ts.map_partition
        AND rs.round_num = ts.round_num
        AND rs.team_id = ts.team_id
        AND ts.tick BETWEEN bt.freeze_end_tick - 32 AND bt.freeze_end_tick + 128
    GROUP BY
        rs.match_id,
        rs.map_partition,
        rs.round_num,
        rs.team_id,
        bt.freeze_end_tick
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
    g.buy_type
FROM {{ ref('gold_economy_round') }} AS g
INNER JOIN unavailable_maps AS um
    ON g.match_id = um.match_id
    AND g.map_partition = um.map_partition
LEFT JOIN expected_start AS s
    ON g.match_id = s.match_id
    AND g.map_partition = s.map_partition
    AND g.round_num = s.round_num
    AND g.team_id = s.team_id
LEFT JOIN expected_end AS e
    ON g.match_id = e.match_id
    AND g.map_partition = e.map_partition
    AND g.round_num = e.round_num
    AND g.team_id = e.team_id
WHERE g.start_state_source <> 'team_states.sampled_freeze_start'
    OR g.start_state_event_id IS NOT NULL
    OR COALESCE(g.start_state_tick, -9223372036854775808) <> COALESCE(COALESCE(s.next_start_tick, s.previous_start_tick), -9223372036854775808)
    OR COALESCE(g.start_state_tick_delta, -9223372036854775808) <>
        COALESCE(
            CASE
                WHEN COALESCE(s.next_start_tick, s.previous_start_tick) IS NULL THEN CAST(NULL AS bigint)
                ELSE CAST(COALESCE(s.next_start_tick, s.previous_start_tick) - s.freeze_start_tick AS bigint)
            END,
            -9223372036854775808
        )
    OR COALESCE(g.approximated_freeze_start_team_state_tick, -9223372036854775808) <> COALESCE(COALESCE(s.next_start_tick, s.previous_start_tick), -9223372036854775808)
    OR COALESCE(g.freeze_start_money, -1) <> COALESCE(COALESCE(s.next_start_money, s.previous_start_money), -1)
    OR COALESCE(g.freeze_start_equipment_value, -1) <> COALESCE(COALESCE(s.next_start_equipment_value, s.previous_start_equipment_value), -1)
    OR COALESCE(g.team, '') <> COALESCE(COALESCE(s.next_team, s.previous_team), '')
    OR COALESCE(g.clan_name, '') <> COALESCE(COALESCE(s.next_clan_name, s.previous_clan_name), '')
    OR g.end_state_source <> 'team_states.sampled_freeze_end'
    OR g.end_state_event_id IS NOT NULL
    OR COALESCE(g.end_state_tick, -9223372036854775808) <> COALESCE(COALESCE(e.next_end_tick, e.previous_end_tick), -9223372036854775808)
    OR COALESCE(g.end_state_tick_delta, -9223372036854775808) <>
        COALESCE(
            CASE
                WHEN COALESCE(e.next_end_tick, e.previous_end_tick) IS NULL THEN CAST(NULL AS bigint)
                ELSE CAST(COALESCE(e.next_end_tick, e.previous_end_tick) - e.freeze_end_tick AS bigint)
            END,
            -9223372036854775808
        )
    OR COALESCE(g.approximated_freeze_end_team_state_tick, -9223372036854775808) <> COALESCE(COALESCE(e.next_end_tick, e.previous_end_tick), -9223372036854775808)
    OR COALESCE(g.freeze_end_money, -1) <> COALESCE(COALESCE(e.next_end_money, e.previous_end_money), -1)
    OR COALESCE(g.freeze_end_equipment_value, -1) <> COALESCE(COALESCE(e.next_end_equipment_value, e.previous_end_equipment_value), -1)
    OR COALESCE(g.buy_type, '__dbt_null__') <> COALESCE(
        CASE
            WHEN COALESCE(COALESCE(e.next_end_equipment_value, e.previous_end_equipment_value), COALESCE(s.next_start_equipment_value, s.previous_start_equipment_value)) IS NULL THEN CAST(NULL AS varchar)
            WHEN COALESCE(COALESCE(e.next_end_equipment_value, e.previous_end_equipment_value), COALESCE(s.next_start_equipment_value, s.previous_start_equipment_value)) < 10000 THEN 'eco'
            WHEN COALESCE(COALESCE(e.next_end_equipment_value, e.previous_end_equipment_value), COALESCE(s.next_start_equipment_value, s.previous_start_equipment_value)) < 20000 THEN 'force'
            ELSE 'full'
        END,
        '__dbt_null__'
    )
    OR COALESCE(g.event_state_capture_status, '') <> COALESCE(um.event_state_capture_status, '')
