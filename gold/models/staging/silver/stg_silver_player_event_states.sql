{{ config(materialized='view') }}
{#
  VIEW (not a gold_stage table) so a downstream match_date window predicate pushes
  down to the partitioned silver.player_event_states source and PRUNES.
  As a materialized table this dropped the source's match_date partitioning, so
  windowed gold reads full-scanned ~100M rows and hit the dbt-trino 30s read timeout.
  KEEP THIS A PURE PROJECTION — no window functions / aggregations / joins, or
  predicate pushdown breaks and the full scan (and timeout) returns.
#}

select
    src.event_id,
    src.event_type,
    src.event_subtype,
    src.source_table,
    src.tick,
    src.game_time,
    src.match_id,
    src.round_num,
    src.round_time_from_freeze_end,
    src.round_time_from_freeze_end_source,
    src.steam_id_64 as player_steam_id,
    src.player_name,
    src.clan_name as player_clan_name,
    src.player_last_place_name,
    src.position as player_position,
    src.view_x,
    src.view_y,
    src.health,
    src.armor,
    src.armor_type,
    src.has_helmet,
    src.has_defuse_kit,
    src.money,
    src.equipment_value,
    src.active_weapon,
    src.is_alive,
    src.is_ducking,
    src.is_scoped,
    src.is_walking,
    src.is_defusing,
    src.is_planting,
    src.event_key,
    src.event_name,
    src.match_date,
    src.map_partition,
    src.player_hltv_id,
    src.team_id as player_team_id,
    src.team as player_team,
    src.inventory,
    src.player_canonical_name,
    src.player_team_hltv_id,
    src.player_identity_status
from {{ source('silver', 'player_event_states') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
