WITH date_pruned AS (
    SELECT *
    FROM {{ source('silver', 'bomb_pickup_drop_events') }}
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
bomb_pickup_drop_events_scoped AS (
    SELECT
        bpde.match_id,
        bpde.map_partition,
        bpde.round_num,
        bpde.match_date,
        bpde.tick,
        bpde.game_time,
        bpde.round_start_tick,
        bpde.round_time_from_freeze_start,
        bpde.round_time_from_freeze_end,
        bpde.round_time_from_freeze_end AS bomb_event_round_time_from_freeze_end,
        bpde.round_time_from_freeze_end_source,
        LOWER(COALESCE(bpde.event_type, '')) AS event_type,
        LOWER(COALESCE(bpde.event_type, '')) AS bomb_pickup_drop_event_type,
        bpde.plant_attempt_id,
        bpde.is_bomb_planted,
        bpde.bomb_plant_tick,
        bpde.bomb_time_remaining,
        bpde.bomb_time_since_plant,
        bpde.bomb_site,
        bpde.bomb_site_code,
        bpde.start_tick,
        bpde.end_tick,
        bpde.round_time,
        bpde.player_steam_id AS actor_steam_id,
        bpde.player_hltv_id AS actor_hltv_id,
        bpde.player_name AS actor_name,
        bpde.player_clan_name AS actor_clan_name,
        bpde.player_last_place_name AS actor_last_place_name,
        bpde.player_team AS actor_team,
        bpde.player_team_id AS actor_team_id,
        bpde.position AS actor_position
    FROM date_pruned AS bpde
    INNER JOIN run_scope_rounds AS rs
        ON bpde.match_id = rs.match_id
        AND bpde.map_partition = rs.map_partition
        AND bpde.round_num = rs.round_num
    WHERE LOWER(COALESCE(bpde.event_type, '')) IN ('pickup', 'drop')
)

SELECT
    *
FROM bomb_pickup_drop_events_scoped
