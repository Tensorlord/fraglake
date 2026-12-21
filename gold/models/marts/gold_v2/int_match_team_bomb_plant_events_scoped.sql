{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_match_team_bomb_plant_events_scoped — fact_match_team mart-local scoped
  read of silver.bomb_plant_events (specs/fact_match_team.md §2).
  ============================================================================
  Grain: one bomb-plant event in an in-scope round (no aggregation).

  Same mart-local scoped-int rules as int_team_round_bomb_plant_events_scoped
  (see its header). Absorbs the staging plant_event_status derivation and
  exposes the dedupe-key columns (plant_start_tick + actor_steam_id) needed for
  the card §4 plants_attempted concat-key COUNT DISTINCT.

  Projection: round keys + match_date + plant_event_status + plant_start_tick +
  actor steam/team id/name for aggregation-internal keying.
  ============================================================================
#}

WITH bomb_plant_events_scoped AS (
    SELECT
        bpe.match_id,
        bpe.map_partition,
        bpe.round_num,
        bpe.match_date,
        CASE
            WHEN LOWER(COALESCE(bpe.event_type, '')) = 'plant' THEN 'planted'
            WHEN LOWER(COALESCE(bpe.event_type, '')) = 'plant_aborted' THEN 'aborted'
            WHEN LOWER(COALESCE(bpe.event_type, '')) = 'plant_start' THEN 'started'
            ELSE 'unknown'
        END AS plant_event_status,
        COALESCE(bpe.start_tick, bpe.tick) AS plant_start_tick,
        bpe.player_steam_id AS actor_steam_id,
        bpe.player_team_id AS actor_team_id,
        bpe.player_team AS actor_team
    FROM {{ source('silver_window', 'bomb_plant_events') }} AS bpe
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON bpe.match_id = rs.match_id
        AND bpe.map_partition = rs.map_partition
        AND bpe.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('bpe') }}
)

SELECT
    *
FROM bomb_plant_events_scoped
