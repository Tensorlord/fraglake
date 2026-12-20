{{ config(materialized='view') }}
{#
  VIEW (not a gold_stage table) so a downstream match_date window predicate pushes
  down to the partitioned silver.team_event_states source and PRUNES.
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
    src.round_start_tick,
    src.round_time_from_freeze_start,
    src.round_time_from_freeze_end,
    src.round_time_from_freeze_end_source,
    src.score,
    src.money,
    src.equipment_value,
    src.clan_name,
    src.alive_players,
    src.match_date,
    src.event_key,
    src.event_name,
    src.map_partition,
    src.team_id,
    src.team,
    src.team_hltv_id,
    src.team_canonical_name,
    src.team_identity_status
from {{ source('silver', 'team_event_states') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
