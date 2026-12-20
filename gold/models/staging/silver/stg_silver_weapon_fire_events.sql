{{ config(materialized='view') }}
select
    src.tick,
    src.match_id,
    src.round_num,
    src.game_time,
    src.round_start_tick,
    src.round_time_from_freeze_start,
    src.round_time_from_freeze_end,
    src.round_time_from_freeze_end_source,
    src.is_bomb_planted,
    src.bomb_plant_tick,
    src.bomb_time_remaining,
    src.bomb_time_since_plant,
    src.shooter_steam_id,
    src.shooter_name,
    src.shooter_clan_name,
    src.shooter_last_place_name,
    src.shooter_pos,
    src.shooter_view_x,
    src.shooter_view_y,
    src.weapon_type,
    src.weapon_class,
    src.ammo_in_clip,
    src.ammo_reserve,
    src.map_partition,
    src.shooter_hltv_id,
    src.match_date,
    src.shooter_team_id,
    src.shooter_team,
    src.weapon,
    src.weapon_class_name
from {{ source('silver', 'weapon_fire_events') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
