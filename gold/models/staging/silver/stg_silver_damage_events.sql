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
    src.attacker_name,
    src.attacker_clan_name,
    src.attacker_last_place_name,
    src.attacker_pos,
    src.victim_steam_id,
    src.victim_name,
    src.victim_clan_name,
    src.victim_last_place_name,
    src.victim_pos,
    src.weapon_type,
    src.weapon_class,
    src.health_damage,
    src.armor_damage,
    src.health_remaining,
    src.armor_remaining,
    src.hit_group,
    src.map_partition,
    src.attacker_hltv_id,
    src.victim_hltv_id,
    src.match_date,
    src.attacker_steam_id,
    src.attacker_team_id,
    src.attacker_team,
    src.victim_team_id,
    src.victim_team,
    src.hit_group_name,
    src.weapon,
    src.weapon_class_name,
    src.is_team_damage,
    src.is_self_damage,
    src.is_world_damage
from {{ source('silver', 'damage_events') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
