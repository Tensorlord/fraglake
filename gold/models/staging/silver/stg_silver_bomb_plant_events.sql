WITH date_pruned AS (
    SELECT *
    FROM {{ source('silver', 'bomb_plant_events') }}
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
bomb_plant_events_scoped AS (
    SELECT
        bpe.match_id,
        bpe.map_partition,
        bpe.round_num,
        bpe.match_date,
        LOWER(COALESCE(bpe.event_type, '')) AS event_type,
        bpe.tick,
        bpe.game_time,
        bpe.round_start_tick,
        bpe.round_time_from_freeze_start,
        bpe.round_time_from_freeze_end,
        bpe.round_time_from_freeze_end AS bomb_plant_round_time_from_freeze_end,
        bpe.round_time_from_freeze_end_source,
        bpe.plant_attempt_id,
        bpe.is_bomb_planted,
        bpe.bomb_plant_tick,
        bpe.bomb_time_remaining,
        bpe.bomb_time_since_plant,
        bpe.bomb_site,
        bpe.bomb_site_code,
        bpe.start_tick,
        bpe.end_tick,
        bpe.round_time,
        CASE
            WHEN LOWER(COALESCE(bpe.event_type, '')) = 'plant' THEN 'planted'
            WHEN LOWER(COALESCE(bpe.event_type, '')) = 'plant_aborted' THEN 'aborted'
            WHEN LOWER(COALESCE(bpe.event_type, '')) = 'plant_start' THEN 'started'
            ELSE 'unknown'
        END AS plant_event_status,
        COALESCE(bpe.start_tick, bpe.tick) AS bomb_plant_start_tick,
        CASE
            WHEN LOWER(COALESCE(bpe.event_type, '')) IN ('plant', 'plant_aborted') THEN bpe.tick
            ELSE NULL
        END AS bomb_plant_end_tick,
        CASE
            WHEN LOWER(COALESCE(bpe.event_type, '')) = 'plant'
                AND UPPER(COALESCE(bpe.bomb_site, '')) IN ('A', 'B')
                THEN UPPER(bpe.bomb_site)
            ELSE NULL
        END AS terminal_bomb_site,
        bpe.player_steam_id AS actor_steam_id,
        bpe.player_hltv_id AS actor_hltv_id,
        bpe.player_name AS actor_name,
        bpe.player_clan_name AS actor_clan_name,
        bpe.player_last_place_name AS actor_last_place_name,
        bpe.player_team AS actor_team,
        bpe.player_team_id AS actor_team_id,
        bpe.position AS actor_position
    FROM date_pruned AS bpe
    INNER JOIN run_scope_rounds AS rs
        ON bpe.match_id = rs.match_id
        AND bpe.map_partition = rs.map_partition
        AND bpe.round_num = rs.round_num
)

SELECT
    *
FROM bomb_plant_events_scoped
