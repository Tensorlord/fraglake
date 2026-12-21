{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_player_round_economy_events_scoped — fact_player_round mart-local scoped
  read of silver.economy_events (specs/fact_player_round.md §2).
  ============================================================================
  Grain: one economy event in an in-scope round (no aggregation).

  Same mart-local scoped-int rules as int_player_round_damage_events_scoped
  (see its header). Roster contribution lives in int_players_in_round; this
  read feeds ONLY fact_player_round's player_profile branch (identity
  attributes), so the projection is keys + the identity attribute set.
  Replaces gold_player_round_stats_economy_events_scoped.sql (`ee.*`).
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
