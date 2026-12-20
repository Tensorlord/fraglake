WITH date_pruned AS (
    SELECT *
    FROM {{ source('silver', 'bomb_defuses') }}
    WHERE
        {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
        {{ gold_scope_predicate(none) }}
        {%- else -%}
        true
        {%- endif %}
),
run_scope_rounds AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        round_num
    FROM {{ ref('stg_silver_round_events') }}
),
bomb_defuses_scoped AS (
    SELECT
        bd.match_id,
        bd.map_partition,
        bd.round_num,
        bd.match_date,
        LOWER(COALESCE(bd.event_type, '')) AS event_type,
        bd.tick,
        bd.game_time,
        bd.round_start_tick,
        bd.round_time_from_freeze_start,
        bd.round_time_from_freeze_end,
        bd.round_time_from_freeze_end AS defuse_round_time_from_freeze_end,
        bd.round_time_from_freeze_end_source,
        bd.plant_attempt_id,
        bd.is_bomb_planted,
        bd.bomb_plant_tick,
        bd.bomb_time_remaining,
        bd.bomb_time_since_plant,
        bd.bomb_site,
        bd.bomb_site_code,
        bd.start_tick,
        bd.end_tick,
        bd.round_time,
        CASE
            WHEN LOWER(COALESCE(bd.event_type, '')) = 'defuse' THEN 'defused'
            WHEN LOWER(COALESCE(bd.event_type, '')) = 'defuse_aborted' THEN 'aborted'
            WHEN LOWER(COALESCE(bd.event_type, '')) = 'defuse_start' THEN 'started'
            ELSE 'unknown'
        END AS defuse_status,
        COALESCE(bd.start_tick, bd.tick) AS defuse_start_tick,
        CASE
            WHEN LOWER(COALESCE(bd.event_type, '')) IN ('defuse', 'defuse_aborted') THEN bd.tick
            ELSE NULL
        END AS defuse_end_tick,
        CASE
            WHEN LOWER(COALESCE(bd.event_type, '')) = 'defuse'
                AND UPPER(COALESCE(bd.bomb_site, '')) IN ('A', 'B')
                THEN UPPER(bd.bomb_site)
            ELSE NULL
        END AS terminal_bomb_site,
        bd.player_steam_id AS actor_steam_id,
        bd.player_hltv_id AS actor_hltv_id,
        bd.player_name AS actor_name,
        bd.player_clan_name AS actor_clan_name,
        bd.player_last_place_name AS actor_last_place_name,
        bd.player_team AS actor_team,
        bd.player_team_id AS actor_team_id,
        bd.position AS actor_position
    FROM date_pruned AS bd
    INNER JOIN run_scope_rounds AS rs
        ON bd.match_id = rs.match_id
        AND bd.map_partition = rs.map_partition
        AND bd.round_num = rs.round_num
)

SELECT
    *
FROM bomb_defuses_scoped
