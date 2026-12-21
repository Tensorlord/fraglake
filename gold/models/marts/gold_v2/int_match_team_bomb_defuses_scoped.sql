{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_match_team_bomb_defuses_scoped — fact_match_team mart-local scoped read
  of silver.bomb_defuses (specs/fact_match_team.md §2).
  ============================================================================
  Grain: one bomb-defuse event in an in-scope round (no aggregation).

  Same mart-local scoped-int rules as int_team_round_bomb_defuses_scoped (see
  its header). Absorbs the staging defuse_status derivation; exposes the dedupe
  key columns plus aggregation-internal team id/name keying.

  Projection: round keys + match_date + defuse_status + defuse_start_tick +
  actor steam/team id/name for the COUNT-DISTINCT dedupe key and for
  aggregation-internal keying.
  ============================================================================
#}

WITH bomb_defuses_scoped AS (
    SELECT
        bd.match_id,
        bd.map_partition,
        bd.round_num,
        bd.match_date,
        CASE
            WHEN LOWER(COALESCE(bd.event_type, '')) = 'defuse' THEN 'defused'
            WHEN LOWER(COALESCE(bd.event_type, '')) = 'defuse_aborted' THEN 'aborted'
            WHEN LOWER(COALESCE(bd.event_type, '')) = 'defuse_start' THEN 'started'
            ELSE 'unknown'
        END AS defuse_status,
        COALESCE(bd.start_tick, bd.tick) AS defuse_start_tick,
        bd.player_steam_id AS actor_steam_id,
        bd.player_team_id AS actor_team_id,
        bd.player_team AS actor_team
    FROM {{ source('silver_window', 'bomb_defuses') }} AS bd
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON bd.match_id = rs.match_id
        AND bd.map_partition = rs.map_partition
        AND bd.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('bd') }}
)

SELECT
    *
FROM bomb_defuses_scoped
