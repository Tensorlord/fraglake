"""
gold_player_round_stats - DuckDB + Delta write
Converted from gold_player_round_stats.sql (Trino incremental) to DuckDB Python model.
DuckDB fix: max_by(clan_name, tick) -> arg_max(clan_name, tick).
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_PLAYER_ROUND_STATS_DELTA_PATH",
        gold_delta_path("gold_player_round_stats"),
    )
    storage_options = get_storage_options()

    _refs = {
        "base_rounds": dbt.ref("gold_player_round_stats_base_rounds"),
        "run_scope": dbt.ref("gold_player_round_stats_run_scope"),
        "stg_freeze_events": dbt.ref("stg_silver_freeze_events"),
        "stg_player_states": dbt.ref("stg_silver_player_states"),
        "round_capture_status": dbt.ref("gold_player_round_stats_round_capture_status"),
        "player_event_states_scoped": dbt.ref("gold_player_round_stats_player_event_states_scoped"),
        "players_in_round": dbt.ref("gold_player_round_stats_players_in_round"),
        "kill_events_scoped": dbt.ref("gold_player_round_stats_kill_events_scoped"),
        "kills_clean": dbt.ref("gold_player_round_stats_kills_clean"),
        "economy_events_scoped": dbt.ref("gold_player_round_stats_economy_events_scoped"),
        "damage_events_scoped": dbt.ref("gold_player_round_stats_damage_events_scoped"),
        "flash_events_scoped": dbt.ref("gold_player_round_stats_flash_events_scoped"),
        "dim_players": dbt.ref("dim_players"),
        "dim_team": dbt.ref("dim_team"),
    }
    sql = f"""
    WITH base_rounds AS (
        SELECT * FROM _gprs_base_rounds
    ),
    freeze_events_scoped AS (
        SELECT fe.*
        FROM _gprs_stg_freeze_events AS fe
        INNER JOIN _gprs_run_scope AS rs
            ON fe.match_id = rs.match_id
            AND fe.map_partition = rs.map_partition
            AND fe.round_num = rs.round_num
        WHERE fe.match_date >= DATE '{window_start}' AND fe.match_date <= DATE '{window_end}'
    ),
    player_states_scoped AS (
        SELECT ps.*
        FROM _gprs_stg_player_states AS ps
        INNER JOIN _gprs_run_scope AS rs
            ON ps.match_id = rs.match_id
            AND ps.map_partition = rs.map_partition
            AND ps.round_num = rs.round_num
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
    ),
    player_identity_scoped AS (
        SELECT
            match_id,
            map_partition,
            round_num,
            steam_id_64 AS player_steam_id,
            MAX(player_hltv_id) AS player_hltv_id,
            MAX(player_canonical_name) AS player_canonical_name,
            MAX(player_team_hltv_id) AS player_team_hltv_id,
            MAX(player_identity_status) AS player_identity_status
        FROM player_states_scoped
        WHERE steam_id_64 IS NOT NULL
        GROUP BY match_id, map_partition, round_num, steam_id_64
    ),
    round_capture_status AS (
        SELECT * FROM _gprs_round_capture_status
    ),
    exact_player_round_start_ranked AS (
        SELECT
            pes.match_id, pes.map_partition, pes.round_num, pes.player_steam_id,
            pes.money, pes.equipment_value, pes.event_id, pes.tick,
            ROW_NUMBER() OVER (
                PARTITION BY pes.match_id, pes.map_partition, pes.round_num, pes.player_steam_id
                ORDER BY pes.tick ASC, pes.event_id ASC
            ) AS rn_start
        FROM _gprs_player_event_states_scoped AS pes
        INNER JOIN round_capture_status AS rcs
            ON pes.match_id = rcs.match_id
            AND pes.map_partition = rcs.map_partition
            AND pes.round_num = rcs.round_num
            AND rcs.has_player_event_states = true
        WHERE (
            LOWER(COALESCE(pes.event_type, '')) = 'round_start'
            OR LOWER(COALESCE(pes.event_subtype, '')) = 'round_start'
        )
    ),
    exact_player_round_end_ranked AS (
        SELECT
            pes.match_id, pes.map_partition, pes.round_num, pes.player_steam_id,
            pes.money, pes.equipment_value, pes.is_alive, pes.event_id, pes.tick,
            ROW_NUMBER() OVER (
                PARTITION BY pes.match_id, pes.map_partition, pes.round_num, pes.player_steam_id
                ORDER BY pes.tick ASC, pes.event_id ASC
            ) AS rn_end
        FROM _gprs_player_event_states_scoped AS pes
        INNER JOIN round_capture_status AS rcs
            ON pes.match_id = rcs.match_id
            AND pes.map_partition = rcs.map_partition
            AND pes.round_num = rcs.round_num
            AND rcs.has_player_event_states = true
        WHERE (
            LOWER(COALESCE(pes.event_type, '')) = 'round_end'
            OR LOWER(COALESCE(pes.event_subtype, '')) = 'round_end'
        )
    ),
    round_boundaries AS (
        SELECT
            br.match_id, br.map_partition, br.round_num,
            COALESCE(
                MIN(CASE WHEN fe.old_is_freezetime = true AND fe.new_is_freezetime = false THEN fe.tick END),
                MAX(br.start_tick)
            ) AS freeze_end_tick,
            MAX(br.end_tick) AS end_tick
        FROM base_rounds AS br
        LEFT JOIN freeze_events_scoped AS fe
            ON br.match_id = fe.match_id
            AND br.map_partition = fe.map_partition
            AND br.round_num = fe.round_num
        GROUP BY br.match_id, br.map_partition, br.round_num
    ),
    players_in_round AS (
        SELECT * FROM _gprs_players_in_round
    ),
    player_round_state AS (
        SELECT
            pir.match_id, pir.map_partition, pir.round_num, pir.player_steam_id,
            rcs.event_state_capture_status,
            CASE
                WHEN eps.event_id IS NOT NULL THEN 'player_event_states.round_start'
                WHEN rcs.has_player_event_states = true THEN 'player_event_states.round_start_missing'
                ELSE 'unavailable'
            END AS start_state_source,
            eps.event_id AS start_state_event_id,
            eps.tick AS start_state_tick,
            CASE
                WHEN eps.event_id IS NOT NULL THEN CAST(0 AS bigint)
                ELSE CAST(NULL AS bigint)
            END AS start_state_tick_delta,
            CAST(eps.money AS DOUBLE) AS start_money,
            CAST(eps.equipment_value AS DOUBLE) AS start_equipment_value,
            CASE
                WHEN epe.event_id IS NOT NULL THEN 'player_event_states.round_end'
                WHEN rcs.has_player_event_states = true THEN 'player_event_states.round_end_missing'
                ELSE 'unavailable'
            END AS end_state_source,
            epe.event_id AS end_state_event_id,
            epe.tick AS end_state_tick,
            CASE
                WHEN epe.event_id IS NOT NULL THEN CAST(0 AS bigint)
                ELSE CAST(NULL AS bigint)
            END AS end_state_tick_delta,
            CAST(epe.money AS DOUBLE) AS end_money,
            CAST(epe.equipment_value AS DOUBLE) AS end_equipment_value,
            epe.is_alive AS is_alive_end
        FROM players_in_round AS pir
        INNER JOIN round_capture_status AS rcs
            ON pir.match_id = rcs.match_id
            AND pir.map_partition = rcs.map_partition
            AND pir.round_num = rcs.round_num
        LEFT JOIN exact_player_round_start_ranked AS eps
            ON pir.match_id = eps.match_id
            AND pir.map_partition = eps.map_partition
            AND pir.round_num = eps.round_num
            AND pir.player_steam_id = eps.player_steam_id
            AND eps.rn_start = 1
        LEFT JOIN exact_player_round_end_ranked AS epe
            ON pir.match_id = epe.match_id
            AND pir.map_partition = epe.map_partition
            AND pir.round_num = epe.round_num
            AND pir.player_steam_id = epe.player_steam_id
            AND epe.rn_end = 1
    ),
    player_profile AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            MAX(player_hltv_id) AS player_hltv_id,
            MAX(player_name) AS player_name,
            MAX(player_team_id) AS player_team_id,
            MAX(player_team) AS player_team,
            MAX(clan_name) AS clan_name
        FROM (
            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.killer_steam_id AS player_steam_id,
                ke.killer_hltv_id AS player_hltv_id, ke.killer_name AS player_name,
                ke.killer_team_id AS player_team_id, ke.killer_team AS player_team,
                ke.killer_clan_name AS clan_name
            FROM _gprs_kill_events_scoped AS ke
            WHERE ke.is_suicide = false AND ke.is_team_kill = false
                AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
                AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')

            UNION ALL

            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.victim_steam_id AS player_steam_id,
                ke.victim_hltv_id AS player_hltv_id, ke.victim_name AS player_name,
                ke.victim_team_id AS player_team_id, ke.victim_team AS player_team,
                ke.victim_clan_name AS clan_name
            FROM _gprs_kill_events_scoped AS ke
            WHERE ke.is_suicide = false AND ke.is_team_kill = false
                AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
                AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')

            UNION ALL

            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.assister_steam_id AS player_steam_id,
                ke.assister_hltv_id AS player_hltv_id, ke.assister_name AS player_name,
                CAST(NULL AS integer) AS player_team_id,
                CAST(NULL AS varchar) AS player_team,
                CAST(NULL AS varchar) AS clan_name
            FROM _gprs_kill_events_scoped AS ke
            WHERE ke.is_suicide = false AND ke.is_team_kill = false
                AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
                AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')
                AND ke.assister_steam_id IS NOT NULL

            UNION ALL

            SELECT
                ee.match_id, ee.map_partition, ee.round_num,
                ee.player_steam_id, ee.player_hltv_id, ee.player_name,
                ee.player_team_id, ee.player_team, ee.player_clan_name AS clan_name
            FROM _gprs_economy_events_scoped AS ee

            UNION ALL

            SELECT
                de.match_id, de.map_partition, de.round_num,
                de.attacker_steam_id AS player_steam_id,
                de.attacker_hltv_id AS player_hltv_id, de.attacker_name AS player_name,
                de.attacker_team_id AS player_team_id, de.attacker_team AS player_team,
                de.attacker_clan_name AS clan_name
            FROM _gprs_damage_events_scoped AS de

            UNION ALL

            SELECT
                de.match_id, de.map_partition, de.round_num,
                de.victim_steam_id AS player_steam_id,
                de.victim_hltv_id AS player_hltv_id, de.victim_name AS player_name,
                de.victim_team_id AS player_team_id, de.victim_team AS player_team,
                de.victim_clan_name AS clan_name
            FROM _gprs_damage_events_scoped AS de

            UNION ALL

            SELECT
                fe.match_id, fe.map_partition, fe.round_num,
                fe.flasher_steam_id AS player_steam_id,
                fe.flasher_hltv_id AS player_hltv_id, fe.flasher_name AS player_name,
                fe.flasher_team_id AS player_team_id, fe.flasher_team AS player_team,
                fe.flasher_clan_name AS clan_name
            FROM _gprs_flash_events_scoped AS fe

            UNION ALL

            SELECT
                fe.match_id, fe.map_partition, fe.round_num,
                fe.flashed_steam_id AS player_steam_id,
                fe.flashed_hltv_id AS player_hltv_id, fe.flashed_name AS player_name,
                fe.flashed_team_id AS player_team_id, fe.flashed_team AS player_team,
                fe.flashed_clan_name AS clan_name
            FROM _gprs_flash_events_scoped AS fe
        ) AS p
        WHERE player_steam_id IS NOT NULL
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    kills_clean AS (
        SELECT * FROM _gprs_kills_clean
    ),
    kills_by_player AS (
        SELECT match_id, map_partition, round_num, killer_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS kills
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, killer_steam_id
    ),
    deaths_by_player AS (
        SELECT match_id, map_partition, round_num, victim_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS deaths
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, victim_steam_id
    ),
    assists_by_player AS (
        SELECT match_id, map_partition, round_num, assister_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS assists
        FROM kills_clean
        WHERE assister_steam_id IS NOT NULL
        GROUP BY match_id, map_partition, round_num, assister_steam_id
    ),
    opening_kill AS (
        SELECT match_id, map_partition, round_num,
            killer_steam_id AS opening_killer_steam_id,
            victim_steam_id AS opening_victim_steam_id
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY match_id, map_partition, round_num
                    ORDER BY tick ASC, kill_event_key,
                        COALESCE(CAST(killer_steam_id AS varchar), ''),
                        COALESCE(CAST(victim_steam_id AS varchar), '')
                ) AS rn
            FROM kills_clean
        ) AS ranked
        WHERE rn = 1
    ),
    trade_deaths AS (
        SELECT
            k1.match_id, k1.map_partition, k1.round_num,
            k1.victim_steam_id AS player_steam_id,
            CAST(COUNT(*) AS BIGINT) AS times_traded
        FROM kills_clean AS k1
        INNER JOIN kills_clean AS k2
            ON k1.match_id = k2.match_id
            AND k1.map_partition = k2.map_partition
            AND k1.round_num = k2.round_num
            AND k2.killer_team = k1.victim_team
            AND k2.victim_steam_id = k1.killer_steam_id
            AND k2.tick > k1.tick
            AND k1.kill_round_time_from_freeze_end IS NOT NULL
            AND k2.kill_round_time_from_freeze_end IS NOT NULL
            AND (k2.kill_round_time_from_freeze_end - k1.kill_round_time_from_freeze_end) >= 0.0
            AND (k2.kill_round_time_from_freeze_end - k1.kill_round_time_from_freeze_end) <= 5.0
        GROUP BY k1.match_id, k1.map_partition, k1.round_num, k1.victim_steam_id
    ),
    damage_dealt AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.attacker_steam_id AS player_steam_id,
            CAST(SUM(CASE WHEN de.is_team_damage THEN 0 ELSE de.health_damage END) AS BIGINT) AS damage_dealt,
            CAST(SUM(CASE WHEN de.is_team_damage THEN de.health_damage ELSE 0 END) AS BIGINT) AS team_damage_dealt
        FROM _gprs_damage_events_scoped AS de
        WHERE de.attacker_steam_id IS NOT NULL
        GROUP BY de.match_id, de.map_partition, de.round_num, de.attacker_steam_id
    ),
    damage_taken AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.victim_steam_id AS player_steam_id,
            CAST(SUM(CASE WHEN COALESCE(de.is_team_damage, false) THEN 0 ELSE de.health_damage END) AS BIGINT) AS damage_taken,
            CAST(SUM(CASE WHEN COALESCE(de.is_team_damage, false) THEN de.health_damage ELSE 0 END) AS BIGINT) AS team_damage_taken
        FROM _gprs_damage_events_scoped AS de
        WHERE de.victim_steam_id IS NOT NULL
        GROUP BY de.match_id, de.map_partition, de.round_num, de.victim_steam_id
    ),
    flash_instances AS (
        SELECT DISTINCT
            fe.match_id, fe.map_partition, fe.round_num, fe.tick, fe.flasher_steam_id
        FROM _gprs_flash_events_scoped AS fe
        WHERE fe.flasher_steam_id IS NOT NULL
    ),
    flash_instances_agg AS (
        SELECT match_id, map_partition, round_num, flasher_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS flashes_thrown
        FROM flash_instances
        GROUP BY match_id, map_partition, round_num, flasher_steam_id
    ),
    enemy_flash_rows AS (
        SELECT
            fe.match_id, fe.map_partition, fe.round_num,
            fe.flasher_steam_id AS player_steam_id,
            fe.flash_duration_seconds
        FROM _gprs_flash_events_scoped AS fe
        WHERE fe.flasher_steam_id IS NOT NULL
            AND fe.flashed_steam_id IS NOT NULL
            AND (
                (fe.flasher_team_id IS NOT NULL AND fe.flashed_team_id IS NOT NULL
                    AND fe.flasher_team_id <> fe.flashed_team_id)
                OR (
                    (fe.flasher_team_id IS NULL OR fe.flashed_team_id IS NULL)
                    AND LENGTH(TRIM(COALESCE(fe.flasher_team, ''))) > 0
                    AND LENGTH(TRIM(COALESCE(fe.flashed_team, ''))) > 0
                    AND TRIM(fe.flasher_team) <> TRIM(fe.flashed_team)
                )
            )
    ),
    enemy_flash_agg AS (
        SELECT match_id, map_partition, round_num, player_steam_id,
            CAST(COUNT(*) AS BIGINT) AS enemy_flashes,
            SUM(flash_duration_seconds) AS enemy_flash_duration_seconds
        FROM enemy_flash_rows
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    flash_agg AS (
        SELECT
            fi.match_id, fi.map_partition, fi.round_num, fi.player_steam_id,
            fi.flashes_thrown,
            COALESCE(ef.enemy_flashes, 0) AS enemy_flashes,
            COALESCE(ef.enemy_flash_duration_seconds, 0) AS enemy_flash_duration_seconds
        FROM flash_instances_agg AS fi
        LEFT JOIN enemy_flash_agg AS ef
            ON fi.match_id = ef.match_id AND fi.map_partition = ef.map_partition
            AND fi.round_num = ef.round_num AND fi.player_steam_id = ef.player_steam_id
    ),
    grenade_damage AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.attacker_steam_id AS player_steam_id,
            CAST(SUM(de.health_damage) AS BIGINT) AS grenade_damage
        FROM _gprs_damage_events_scoped AS de
        WHERE de.weapon_class_name = 'Grenade'
        GROUP BY de.match_id, de.map_partition, de.round_num, de.attacker_steam_id
    ),
    -- DuckDB: max_by -> arg_max (Trino dialect fix)
    player_match_clan AS (
        SELECT
            match_id, map_partition, steam_id_64 AS player_steam_id,
            arg_max(clan_name, tick) FILTER (
                WHERE clan_name IS NOT NULL AND TRIM(clan_name) <> ''
            ) AS clan_name
        FROM _gprs_stg_player_states
        WHERE steam_id_64 IS NOT NULL
            AND match_date >= DATE '{window_start}'
            AND match_date <= DATE '{window_end}'
        GROUP BY match_id, map_partition, steam_id_64
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _gprs_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so the LEFT JOIN below cannot multiply player-round rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _gprs_dim_team
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        pir.player_steam_id,
        COALESCE(pis.player_hltv_id, pp.player_hltv_id) AS player_hltv_id,
        COALESCE(
            dpr.canonical_nickname,
            pis.player_canonical_name,
            NULL
        ) AS player_canonical_name,
        pis.player_team_hltv_id,
        dt.canonical_team_name AS team_canonical_name,
        pis.player_identity_status,
        pp.player_name,
        pp.player_name AS player_raw_name,
        pp.player_team_id,
        pp.player_team AS player_side,
        COALESCE(NULLIF(TRIM(pp.clan_name), ''), pmc.clan_name) AS clan_name,
        COALESCE(NULLIF(TRIM(pp.clan_name), ''), pmc.clan_name) AS player_clan_name,
        COALESCE(k.kills, 0) AS kills,
        COALESCE(d.deaths, 0) AS deaths,
        COALESCE(a.assists, 0) AS assists,
        COALESCE(dd.damage_dealt, 0) AS damage_dealt,
        COALESCE(dt.damage_taken, 0) AS damage_taken,
        COALESCE(dd.team_damage_dealt, 0) AS team_damage_dealt,
        COALESCE(dt.team_damage_taken, 0) AS team_damage_taken,
        COALESCE(f.flashes_thrown, 0) AS flashes_thrown,
        COALESCE(f.enemy_flashes, 0) AS enemy_flashes,
        COALESCE(f.enemy_flash_duration_seconds, 0) AS enemy_flash_duration_seconds,
        COALESCE(g.grenade_damage, 0) AS grenade_damage,
        CASE WHEN k.kills IS NOT NULL THEN 1 ELSE 0 END AS has_kill,
        CASE WHEN a.assists IS NOT NULL THEN 1 ELSE 0 END AS has_assist,
        CASE WHEN d.deaths IS NULL THEN 1 ELSE 0 END AS survived,
        CASE WHEN td.times_traded IS NOT NULL THEN 1 ELSE 0 END AS got_traded,
        CASE
            WHEN k.kills IS NOT NULL
                OR a.assists IS NOT NULL
                OR d.deaths IS NULL
                OR td.times_traded IS NOT NULL
                THEN 1
            ELSE 0
        END AS kast_round,
        CASE WHEN ok.opening_killer_steam_id = pir.player_steam_id THEN 1 ELSE 0 END AS opening_kill,
        CASE WHEN ok.opening_victim_steam_id = pir.player_steam_id THEN 1 ELSE 0 END AS opening_death,
        CASE
            WHEN COALESCE(k.kills, 0) >= 5 THEN '5k'
            WHEN COALESCE(k.kills, 0) = 4 THEN '4k'
            WHEN COALESCE(k.kills, 0) = 3 THEN '3k'
            WHEN COALESCE(k.kills, 0) = 2 THEN '2k'
            WHEN COALESCE(k.kills, 0) = 1 THEN '1k'
            ELSE '0k'
        END AS multikill_class,
        prs.start_money, prs.start_equipment_value,
        prs.end_money, prs.end_equipment_value,
        prs.is_alive_end,
        prs.event_state_capture_status,
        prs.start_state_source, prs.start_state_event_id,
        prs.start_state_tick, prs.start_state_tick_delta,
        prs.end_state_source, prs.end_state_event_id,
        prs.end_state_tick, prs.end_state_tick_delta
    FROM players_in_round AS pir
    INNER JOIN base_rounds AS br
        ON pir.match_id = br.match_id AND pir.map_partition = br.map_partition AND pir.round_num = br.round_num
    LEFT JOIN player_round_state AS prs
        ON pir.match_id = prs.match_id AND pir.map_partition = prs.map_partition
        AND pir.round_num = prs.round_num AND pir.player_steam_id = prs.player_steam_id
    LEFT JOIN player_profile AS pp
        ON pir.match_id = pp.match_id AND pir.map_partition = pp.map_partition
        AND pir.round_num = pp.round_num AND pir.player_steam_id = pp.player_steam_id
    LEFT JOIN player_identity_scoped AS pis
        ON pir.match_id = pis.match_id AND pir.map_partition = pis.map_partition
        AND pir.round_num = pis.round_num AND pir.player_steam_id = pis.player_steam_id
    LEFT JOIN kills_by_player AS k
        ON pir.match_id = k.match_id AND pir.map_partition = k.map_partition
        AND pir.round_num = k.round_num AND pir.player_steam_id = k.player_steam_id
    LEFT JOIN deaths_by_player AS d
        ON pir.match_id = d.match_id AND pir.map_partition = d.map_partition
        AND pir.round_num = d.round_num AND pir.player_steam_id = d.player_steam_id
    LEFT JOIN assists_by_player AS a
        ON pir.match_id = a.match_id AND pir.map_partition = a.map_partition
        AND pir.round_num = a.round_num AND pir.player_steam_id = a.player_steam_id
    LEFT JOIN opening_kill AS ok
        ON pir.match_id = ok.match_id AND pir.map_partition = ok.map_partition AND pir.round_num = ok.round_num
    LEFT JOIN trade_deaths AS td
        ON pir.match_id = td.match_id AND pir.map_partition = td.map_partition
        AND pir.round_num = td.round_num AND pir.player_steam_id = td.player_steam_id
    LEFT JOIN damage_dealt AS dd
        ON pir.match_id = dd.match_id AND pir.map_partition = dd.map_partition
        AND pir.round_num = dd.round_num AND pir.player_steam_id = dd.player_steam_id
    LEFT JOIN damage_taken AS dt
        ON pir.match_id = dt.match_id AND pir.map_partition = dt.map_partition
        AND pir.round_num = dt.round_num AND pir.player_steam_id = dt.player_steam_id
    LEFT JOIN flash_agg AS f
        ON pir.match_id = f.match_id AND pir.map_partition = f.map_partition
        AND pir.round_num = f.round_num AND pir.player_steam_id = f.player_steam_id
    LEFT JOIN grenade_damage AS g
        ON pir.match_id = g.match_id AND pir.map_partition = g.map_partition
        AND pir.round_num = g.round_num AND pir.player_steam_id = g.player_steam_id
    LEFT JOIN player_match_clan AS pmc
        ON pir.match_id = pmc.match_id AND pir.map_partition = pmc.map_partition
        AND pir.player_steam_id = pmc.player_steam_id
    LEFT JOIN dim_players_ref AS dpr
        ON COALESCE(pis.player_hltv_id, pp.player_hltv_id) = dpr.hltv_player_id
    LEFT JOIN dim_team_ref AS dt
        ON pis.player_team_hltv_id = dt.hltv_team_id
    WHERE NOT (
        COALESCE(pis.player_hltv_id, pp.player_hltv_id) IS NULL
        AND TRIM(COALESCE(pp.clan_name, '')) = ''
        AND COALESCE(k.kills, 0) = 0
        AND COALESCE(d.deaths, 0) = 0
        AND COALESCE(a.assists, 0) = 0
        AND COALESCE(dd.damage_dealt, 0) = 0
    )
    AND NOT (
        pp.player_team_id IS NULL
        AND TRIM(COALESCE(pp.clan_name, '')) = ''
        AND TRIM(COALESCE(pmc.clan_name, '')) = ''
    )
    """

    with registered_refs(con, "_gprs_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_player_round_stats] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_player_round_stats",
        )

    return arrow_table
