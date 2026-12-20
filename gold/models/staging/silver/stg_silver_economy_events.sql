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
    src.player_steam_id,
    src.player_name,
    src.player_clan_name,
    src.player_last_place_name,
    src.event_type,
    src.item_type,
    src.item_class,
    src.map_partition,
    src.player_hltv_id,
    src.match_date,
    src.player_team_id,
    src.player_team,
    src.item_name,
    src.item_class_name,
    src.item_value,
    src.item_value is not null and src.item_value >= 0 as has_valid_item_value,
    src.round_time,
    src.inventory_snapshot_id,
    src.inventory_snapshot,
    src.inventory_size
from {{ source('silver', 'economy_events') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
