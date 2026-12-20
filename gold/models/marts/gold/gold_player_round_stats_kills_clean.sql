{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_player_round_stats.
  kills_clean was referenced 6 times (kills_by_player, deaths_by_player,
  assists_by_player, opening_kill, and the trade_deaths self-join twice). It filters
  the scoped kill events. Materialized as 'table' so the cleaned kill rows are computed
  once and each reference becomes a 1-stage scan.
  Sources the already-windowed gold_player_round_stats_kill_events_scoped table.
#}

SELECT
    ke.match_id,
    ke.map_partition,
    ke.round_num,
    ke.tick,
    ke.game_time,
    ke.round_time_from_freeze_end AS kill_round_time_from_freeze_end,
    ke.kill_event_key,
    ke.killer_steam_id,
    ke.killer_team,
    ke.killer_team_id,
    ke.victim_steam_id,
    ke.victim_team,
    ke.assister_steam_id,
    ke.is_headshot
FROM {{ ref('gold_player_round_stats_kill_events_scoped') }} AS ke
WHERE ke.is_suicide = false
    AND ke.is_team_kill = false
    AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
    AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')
