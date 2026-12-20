{{ config(materialized='view') }}
{#
  VIEW (not a gold_stage table) so a downstream match_date window predicate pushes
  down to the partitioned silver.team_states source and PRUNES.
  As a materialized table this dropped the source's match_date partitioning, so
  windowed gold reads full-scanned ~100M rows and hit the dbt-trino 30s read timeout.
  KEEP THIS A PURE PROJECTION — no window functions / aggregations / joins, or
  predicate pushdown breaks and the full scan (and timeout) returns.
#}

select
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
    src.team_hltv_id,
    src.team_canonical_name,
    src.team_identity_status,
    src.alive_players,
    src.map_partition,
    src.match_date,
    src.team_id,
    src.team
from {{ source('silver', 'team_states') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
