{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_player_round_flash_events_scoped — fact_player_round mart-local scoped
  read of silver.flash_events (specs/fact_player_round.md §2).
  ============================================================================
  Grain: one flash event in an in-scope round (no aggregation).

  Same mart-local scoped-int rules as int_player_round_damage_events_scoped
  (see its header): source() + first-CTE gold_scope_predicate + int_run_scope
  round-key join.

  Projection: exactly the columns fact_player_round consumes — flash instance
  dedup keys (tick, flasher_steam_id), the enemy-flash determination pair set
  (flasher/flashed team_id + trimmed-name fallback, card §3), both duration
  flavors (flash_duration_seconds for the legacy sum; flash_duration_raw for
  the DD2 raw sum+count atom pair absorbed from gold_utility_impact.py:89-97),
  and the two player_profile branches' identity attributes. Replaces
  gold_player_round_stats_flash_events_scoped.sql (`fe.*`).
  ============================================================================
#}

WITH flash_events_scoped AS (
    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.match_date,
        fe.tick,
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
        fe.flashed_clan_name,
        fe.flash_duration_seconds,
        fe.flash_duration_raw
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
