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
    src.old_is_freezetime,
    src.new_is_freezetime,
    src.map_partition,
    src.match_date,
    src.freeze_state_change,
    src.round_time
from {{ source('silver', 'freeze_events') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
