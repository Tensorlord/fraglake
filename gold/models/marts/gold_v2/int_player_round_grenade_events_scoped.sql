{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_player_round_grenade_events_scoped — fact_player_round mart-local scoped
  read of silver.grenade_events (specs/fact_player_round.md §2,
  the utility merge absorbed from gold_utility_impact.py:124-148).
  ============================================================================
  Grain: one grenade event in an in-scope round (no aggregation).

  Same mart-local scoped-int rules as int_player_round_damage_events_scoped
  (see its header). Projection: keys + thrower identity (roster/profile
  contribution is NOT needed — grenade throwers already act elsewhere; the
  mart consumes only throw counts by normalized name) + grenade_name for the
  catalog-owned classification literals (policies.yaml weapon_vocabulary_n6).
  ============================================================================
#}

WITH grenade_events_scoped AS (
    SELECT
        ge.match_id,
        ge.map_partition,
        ge.round_num,
        ge.match_date,
        ge.thrower_steam_id,
        ge.grenade_name
    FROM {{ source('silver_window', 'grenade_events') }} AS ge
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON ge.match_id = rs.match_id
        AND ge.map_partition = rs.map_partition
        AND ge.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('ge') }}
)

SELECT
    *
FROM grenade_events_scoped
