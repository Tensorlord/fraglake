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
    src.projectile_id,
    src.entity_id,
    src.thrower_steam_id,
    src.thrower_name,
    src.thrower_clan_name,
    src.thrower_last_place_name,
    src.throw_position,
    src.grenade_type,
    src.explode_position,
    src.explode_tick,
    src.start_tick,
    src.end_tick,
    src.trajectory,
    src.damage_ticks,
    src.map_partition,
    src.thrower_hltv_id,
    src.match_date,
    src.thrower_team_id,
    src.thrower_team,
    src.grenade_name
from {{ source('silver', 'grenade_events') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
