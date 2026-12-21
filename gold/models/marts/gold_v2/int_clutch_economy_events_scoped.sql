{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_clutch_economy_events_scoped — fact_clutch mart-local scoped read of
  silver.economy_events (specs/fact_clutch.md §2).
  ============================================================================
  Grain: one economy event in an in-scope round (no aggregation — the mart
  collapses the 7-branch roster UNION to (round, player) itself).

  Mart-local scoped ints follow every int rule (specs/int_intermediates.md §2,
  _crosscutting.md pushdown invariant): source('silver_window', ...) only,
  gold_scope_predicate in the FIRST CTE (partition pruning),
  INNER JOIN int_run_scope on round keys (round-scope + rejected-maps
  inheritance).

  Projection: exactly the columns fact_clutch's roster economy branch consumes
  — the per-player identity attribute set (steam/hltv/name/team_id/team/clan).
  Replaces the economy branch of gold_clutch_events_roster.sql:64-80.
  ============================================================================
#}

WITH economy_events_scoped AS (
    SELECT
        ee.match_id,
        ee.map_partition,
        ee.round_num,
        ee.match_date,
        ee.player_steam_id,
        ee.player_hltv_id,
        ee.player_name,
        ee.player_team_id,
        ee.player_team,
        ee.player_clan_name
    FROM {{ source('silver_window', 'economy_events') }} AS ee
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON ee.match_id = rs.match_id
        AND ee.map_partition = rs.map_partition
        AND ee.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('ee') }}
)

SELECT
    *
FROM economy_events_scoped
