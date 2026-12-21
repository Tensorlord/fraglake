{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_clutch_flash_events_scoped — fact_clutch mart-local scoped read of
  silver.flash_events (specs/fact_clutch.md §2).
  ============================================================================
  Grain: one flash event in an in-scope round (no aggregation — the mart
  collapses the 7-branch roster UNION to (round, player) itself).

  Same mart-local scoped-int rules as int_clutch_economy_events_scoped (see its
  header): source() + first-CTE gold_scope_predicate + int_run_scope round-key
  join.

  Projection: exactly the columns fact_clutch's two roster flash branches
  consume — the flasher/flashed identity attribute sets (steam/hltv/name/
  team_id/team/clan per role). Replaces the flash branches of
  gold_clutch_events_roster.sql:124-160.
  ============================================================================
#}

WITH flash_events_scoped AS (
    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.match_date,
        fe.flasher_steam_id,
        fe.flasher_hltv_id,
        fe.flasher_name,
        fe.flasher_team_id,
        fe.flasher_team,
        fe.flasher_clan_name,
        fe.flashed_steam_id,
        fe.flashed_hltv_id,
        fe.flashed_name,
        fe.flashed_team_id,
        fe.flashed_team,
        fe.flashed_clan_name
    FROM {{ source('silver_window', 'flash_events') }} AS fe
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON fe.match_id = rs.match_id
        AND fe.map_partition = rs.map_partition
        AND fe.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('fe') }}
)

SELECT
    *
FROM flash_events_scoped
