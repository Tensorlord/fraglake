{{ config(materialized='table') }}

{#
  Intermediate helper view for gold_clutch_events.
  Extracted to avoid Trino QUERY_HAS_TOO_MANY_STAGES (round_player_roster was
  referenced 2 times inside gold_clutch_events, each inline combining 7 UNION ALL
  branches joined against base_rounds, multiplying plan stages significantly).
  Materialized as 'view' so Trino computes it once per query plan.
  NOT ephemeral — ephemeral inlines the CTE and does not reduce stages.
  Scoped via gold_clutch_events_base_rounds (which carries the gold_scope_predicate).
#}

SELECT
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    MAX(player_name) AS player_name,
    MAX(player_hltv_id) AS player_hltv_id,
    MAX(team_id) AS team_id,
    MAX(team) AS team,
    MAX(clan_name) AS clan_name
FROM (
    SELECT
        ke.match_id,
        ke.map_partition,
        ke.round_num,
        ke.killer_steam_id AS player_steam_id,
        ke.killer_name AS player_name,
        ke.killer_hltv_id AS player_hltv_id,
        ke.killer_team_id AS team_id,
        ke.killer_team AS team,
        ke.killer_clan_name AS clan_name
    FROM {{ ref('stg_silver_kill_events') }} AS ke
    INNER JOIN {{ ref('gold_clutch_events_base_rounds') }} AS br
        ON ke.match_id = br.match_id
        AND ke.map_partition = br.map_partition
        AND ke.round_num = br.round_num
    WHERE ke.killer_steam_id IS NOT NULL
        AND ke.killer_team_id IN (2, 3)

    UNION ALL

    SELECT
        ke.match_id,
        ke.map_partition,
        ke.round_num,
        ke.victim_steam_id AS player_steam_id,
        ke.victim_name AS player_name,
        ke.victim_hltv_id AS player_hltv_id,
        ke.victim_team_id AS team_id,
        ke.victim_team AS team,
        ke.victim_clan_name AS clan_name
    FROM {{ ref('stg_silver_kill_events') }} AS ke
    INNER JOIN {{ ref('gold_clutch_events_base_rounds') }} AS br
        ON ke.match_id = br.match_id
        AND ke.map_partition = br.map_partition
        AND ke.round_num = br.round_num
    WHERE ke.victim_steam_id IS NOT NULL
        AND ke.victim_team_id IN (2, 3)

    UNION ALL

    SELECT
        ee.match_id,
        ee.map_partition,
        ee.round_num,
        ee.player_steam_id,
        ee.player_name,
        ee.player_hltv_id,
        ee.player_team_id AS team_id,
        ee.player_team AS team,
        ee.player_clan_name AS clan_name
    FROM {{ ref('stg_silver_economy_events') }} AS ee
    INNER JOIN {{ ref('gold_clutch_events_base_rounds') }} AS br
        ON ee.match_id = br.match_id
        AND ee.map_partition = br.map_partition
        AND ee.round_num = br.round_num
    WHERE ee.player_steam_id IS NOT NULL
        AND ee.player_team_id IN (2, 3)

    UNION ALL

    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.attacker_steam_id AS player_steam_id,
        de.attacker_name AS player_name,
        de.attacker_hltv_id AS player_hltv_id,
        de.attacker_team_id AS team_id,
        de.attacker_team AS team,
        de.attacker_clan_name AS clan_name
    FROM {{ ref('stg_silver_damage_events') }} AS de
    INNER JOIN {{ ref('gold_clutch_events_base_rounds') }} AS br
        ON de.match_id = br.match_id
        AND de.map_partition = br.map_partition
        AND de.round_num = br.round_num
    WHERE de.attacker_steam_id IS NOT NULL
        AND de.attacker_team_id IN (2, 3)

    UNION ALL

    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.victim_steam_id AS player_steam_id,
        de.victim_name AS player_name,
        de.victim_hltv_id AS player_hltv_id,
        de.victim_team_id AS team_id,
        de.victim_team AS team,
        de.victim_clan_name AS clan_name
    FROM {{ ref('stg_silver_damage_events') }} AS de
    INNER JOIN {{ ref('gold_clutch_events_base_rounds') }} AS br
        ON de.match_id = br.match_id
        AND de.map_partition = br.map_partition
        AND de.round_num = br.round_num
    WHERE de.victim_steam_id IS NOT NULL
        AND de.victim_team_id IN (2, 3)

    UNION ALL

    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.flasher_steam_id AS player_steam_id,
        fe.flasher_name AS player_name,
        fe.flasher_hltv_id AS player_hltv_id,
        fe.flasher_team_id AS team_id,
        fe.flasher_team AS team,
        fe.flasher_clan_name AS clan_name
    FROM {{ ref('stg_silver_flash_events') }} AS fe
    INNER JOIN {{ ref('gold_clutch_events_base_rounds') }} AS br
        ON fe.match_id = br.match_id
        AND fe.map_partition = br.map_partition
        AND fe.round_num = br.round_num
    WHERE fe.flasher_steam_id IS NOT NULL
        AND fe.flasher_team_id IN (2, 3)

    UNION ALL

    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.flashed_steam_id AS player_steam_id,
        fe.flashed_name AS player_name,
        fe.flashed_hltv_id AS player_hltv_id,
        fe.flashed_team_id AS team_id,
        fe.flashed_team AS team,
        fe.flashed_clan_name AS clan_name
    FROM {{ ref('stg_silver_flash_events') }} AS fe
    INNER JOIN {{ ref('gold_clutch_events_base_rounds') }} AS br
        ON fe.match_id = br.match_id
        AND fe.map_partition = br.map_partition
        AND fe.round_num = br.round_num
    WHERE fe.flashed_steam_id IS NOT NULL
        AND fe.flashed_team_id IN (2, 3)
) AS roster_rows
GROUP BY match_id, map_partition, round_num, player_steam_id
