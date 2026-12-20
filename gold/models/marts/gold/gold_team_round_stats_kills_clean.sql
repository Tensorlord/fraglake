{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_team_round_stats.
  kills_clean was referenced 5 times (kill_counts, death_counts, opening_kill, and
  the trade_kills self-join twice). It scans the large stg_silver_kill_events. Each
  inline re-scanned and re-filtered that staging table, a major stage multiplier.
  Materialized as 'table' so the cleaned kill rows are computed once.
  Windowed via gold_scope_predicate on the kill_events alias and scoped to run-window
  rounds via the run_scope table.
#}

WITH kill_events_scoped AS (
    SELECT ke.*
    FROM {{ ref('stg_silver_kill_events') }} AS ke
    INNER JOIN {{ ref('gold_team_round_stats_run_scope') }} AS rs
        ON ke.match_id = rs.match_id
        AND ke.map_partition = rs.map_partition
        AND ke.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('ke') }}
)

SELECT
    ke.match_id,
    ke.map_partition,
    ke.round_num,
    ke.tick,
    ke.game_time,
    ke.round_time_from_freeze_end AS kill_round_time_from_freeze_end,
    ke.kill_event_key,
    ke.killer_steam_id,
    ke.killer_team_id,
    ke.killer_team,
    ke.victim_steam_id,
    ke.victim_team_id,
    ke.victim_team
FROM kill_events_scoped AS ke
WHERE ke.is_suicide = false
    AND ke.is_team_kill = false
    AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
    AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')
