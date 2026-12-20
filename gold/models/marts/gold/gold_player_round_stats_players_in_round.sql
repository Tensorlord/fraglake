{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_player_round_stats.
  players_in_round was referenced 2 times (player_round_state and the final SELECT
  driving table). It is a DISTINCT over an 8-branch UNION ALL across the scoped kill,
  economy, damage, and flash events, so each inline re-scanned all four event sources.
  Materialized as 'table' so the per-round player roster is computed once.
  Sources the already-windowed scoped event intermediate tables.
#}

SELECT DISTINCT
    match_id,
    map_partition,
    round_num,
    player_steam_id
FROM (
    SELECT
        ke.match_id,
        ke.map_partition,
        ke.round_num,
        ke.killer_steam_id AS player_steam_id
    FROM {{ ref('gold_player_round_stats_kill_events_scoped') }} AS ke
    WHERE ke.is_suicide = false
        AND ke.is_team_kill = false
        AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
        AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')

    UNION ALL

    SELECT
        ke.match_id,
        ke.map_partition,
        ke.round_num,
        ke.victim_steam_id AS player_steam_id
    FROM {{ ref('gold_player_round_stats_kill_events_scoped') }} AS ke
    WHERE ke.is_suicide = false
        AND ke.is_team_kill = false
        AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
        AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')

    UNION ALL

    SELECT
        ke.match_id,
        ke.map_partition,
        ke.round_num,
        ke.assister_steam_id AS player_steam_id
    FROM {{ ref('gold_player_round_stats_kill_events_scoped') }} AS ke
    WHERE ke.is_suicide = false
        AND ke.is_team_kill = false
        AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
        AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')

    UNION ALL

    SELECT
        ee.match_id,
        ee.map_partition,
        ee.round_num,
        ee.player_steam_id
    FROM {{ ref('gold_player_round_stats_economy_events_scoped') }} AS ee

    UNION ALL

    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.attacker_steam_id AS player_steam_id
    FROM {{ ref('gold_player_round_stats_damage_events_scoped') }} AS de

    UNION ALL

    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.victim_steam_id AS player_steam_id
    FROM {{ ref('gold_player_round_stats_damage_events_scoped') }} AS de

    UNION ALL

    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.flasher_steam_id AS player_steam_id
    FROM {{ ref('gold_player_round_stats_flash_events_scoped') }} AS fe

    UNION ALL

    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.flashed_steam_id AS player_steam_id
    FROM {{ ref('gold_player_round_stats_flash_events_scoped') }} AS fe
)
WHERE player_steam_id IS NOT NULL
