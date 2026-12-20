{{ config(materialized='view') }}
select
    src.event_id,
    src.match_id,
    src.round_num,
    src.tick,
    src.game_time,
    src.round_start_tick,
    src.round_time_from_freeze_start,
    src.round_time_from_freeze_end,
    src.round_time_from_freeze_end_source,
    src.is_bomb_planted,
    src.bomb_plant_tick,
    src.bomb_time_remaining,
    src.bomb_time_since_plant,
    src.event_type,
    src.event_subtype,
    src.source_table,
    src.match_date,
    src.event_key,
    src.event_name,
    src.map_partition
from {{ source('silver', 'event_index') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
