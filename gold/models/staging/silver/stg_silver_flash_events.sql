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
    src.flasher_steam_id,
    src.flasher_name,
    src.flasher_clan_name,
    src.flasher_last_place_name,
    src.flasher_pos,
    src.flashed_steam_id,
    src.flashed_name,
    src.flashed_clan_name,
    src.flashed_last_place_name,
    src.flashed_pos,
    src.flash_duration_raw,
    src.map_partition,
    src.flasher_hltv_id,
    src.flashed_hltv_id,
    src.match_date,
    src.flasher_team_id,
    src.flasher_team,
    src.flashed_team_id,
    src.flashed_team,
    src.flash_duration_seconds,
    src.is_team_flash
from {{ source('silver', 'flash_events') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
