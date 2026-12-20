"""
gold_utility_impact - DuckDB + Delta write
Converted from gold_utility_impact.sql (Trino incremental) to DuckDB Python model.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_UTILITY_IMPACT_DELTA_PATH",
        gold_delta_path("gold_utility_impact"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_round_events": dbt.ref("stg_silver_round_events"),
        "stg_flash_events": dbt.ref("stg_silver_flash_events"),
        "stg_kill_events": dbt.ref("stg_silver_kill_events"),
        "stg_grenade_events": dbt.ref("stg_silver_grenade_events"),
        "stg_damage_events": dbt.ref("stg_silver_damage_events"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
        "dim_players": dbt.ref("dim_players"),
        "stg_player_states": dbt.ref("stg_silver_player_states"),
        "dim_team": dbt.ref("dim_team"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _gui_rejected_maps_keys
    ),
    base_rounds AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id
        FROM _gui_stg_round_events AS r
        WHERE r.match_date >= DATE '{window_start}' AND r.match_date <= DATE '{window_end}'
          AND NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE r.match_id = rm.match_id AND r.map_partition = rm.map_partition
          )
    ),
    flash_events_scoped AS (
        SELECT
            fe.match_id, fe.map_partition, fe.round_num,
            fe.flasher_steam_id AS player_steam_id, fe.flasher_name AS player_name,
            fe.flasher_team_id AS player_team_id, fe.flasher_team AS player_team,
            fe.flasher_clan_name AS player_clan_name, fe.flasher_hltv_id AS player_hltv_id,
            fe.tick, fe.flasher_steam_id, fe.flashed_steam_id,
            fe.flasher_team_id, fe.flasher_team, fe.flashed_team_id, fe.flashed_team,
            COALESCE(fe.flash_duration_raw, 0.0) AS flash_duration_raw,
            COALESCE(fe.flash_duration_seconds, fe.flash_duration_raw, 0.0) AS flash_duration_seconds
        FROM _gui_stg_flash_events AS fe
        INNER JOIN base_rounds AS br
            ON fe.match_id = br.match_id AND fe.map_partition = br.map_partition AND fe.round_num = br.round_num
        WHERE fe.flasher_steam_id IS NOT NULL
    ),
    flash_instances AS (
        SELECT DISTINCT match_id, map_partition, round_num, tick, flasher_steam_id
        FROM flash_events_scoped
    ),
    flash_instances_agg AS (
        SELECT match_id, map_partition, round_num, flasher_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS flashes_thrown
        FROM flash_instances
        GROUP BY match_id, map_partition, round_num, flasher_steam_id
    ),
    enemy_flash_rows AS (
        SELECT match_id, map_partition, round_num, player_steam_id, flash_duration_seconds, flash_duration_raw
        FROM flash_events_scoped
        WHERE flashed_steam_id IS NOT NULL
            AND (
                (flasher_team_id IS NOT NULL AND flashed_team_id IS NOT NULL AND flasher_team_id <> flashed_team_id)
                OR (
                    (flasher_team_id IS NULL OR flashed_team_id IS NULL)
                    AND LENGTH(TRIM(COALESCE(flasher_team, ''))) > 0
                    AND LENGTH(TRIM(COALESCE(flashed_team, ''))) > 0
                    AND TRIM(flasher_team) <> TRIM(flashed_team)
                )
            )
    ),
    enemy_flash_agg AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            CAST(COUNT(*) AS BIGINT) AS enemy_flashes,
            SUM(flash_duration_seconds) AS enemy_flash_duration_seconds,
            AVG(flash_duration_raw) AS enemy_flash_duration_raw_avg_seconds
        FROM enemy_flash_rows
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    flash_agg AS (
        SELECT
            fi.match_id, fi.map_partition, fi.round_num, fi.player_steam_id,
            fi.flashes_thrown,
            COALESCE(ef.enemy_flashes, 0) AS enemy_flashes,
            COALESCE(ef.enemy_flash_duration_seconds, 0.0) AS enemy_flash_duration_seconds,
            ef.enemy_flash_duration_raw_avg_seconds
        FROM flash_instances_agg AS fi
        LEFT JOIN enemy_flash_agg AS ef
            ON fi.match_id = ef.match_id AND fi.map_partition = ef.map_partition
            AND fi.round_num = ef.round_num AND fi.player_steam_id = ef.player_steam_id
    ),
    flash_assists AS (
        SELECT ke.match_id, ke.map_partition, ke.round_num,
            ke.assister_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS flash_assists
        FROM _gui_stg_kill_events AS ke
        INNER JOIN base_rounds AS br
            ON ke.match_id = br.match_id AND ke.map_partition = br.map_partition AND ke.round_num = br.round_num
        WHERE ke.assister_steam_id IS NOT NULL
            AND COALESCE(ke.assisted_flash, false) = true
            AND COALESCE(ke.is_suicide, false) = false
            AND COALESCE(ke.is_team_kill, false) = false
            AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
            AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')
        GROUP BY ke.match_id, ke.map_partition, ke.round_num, ke.assister_steam_id
    ),
    grenade_events_scoped AS (
        SELECT
            ge.match_id, ge.map_partition, ge.round_num,
            ge.thrower_steam_id AS player_steam_id, ge.thrower_name AS player_name,
            ge.thrower_team_id AS player_team_id, ge.thrower_team AS player_team,
            ge.thrower_clan_name AS player_clan_name, ge.thrower_hltv_id AS player_hltv_id,
            LOWER(TRIM(COALESCE(ge.grenade_name, 'unknown'))) AS grenade_name_normalized
        FROM _gui_stg_grenade_events AS ge
        INNER JOIN base_rounds AS br
            ON ge.match_id = br.match_id AND ge.map_partition = br.map_partition AND ge.round_num = br.round_num
        WHERE ge.thrower_steam_id IS NOT NULL
    ),
    grenade_agg AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            CAST(COUNT(*) AS BIGINT) AS grenades_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%flash%' THEN 1 ELSE 0 END) AS BIGINT) AS flash_grenades_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%decoy%' THEN 1 ELSE 0 END) AS BIGINT) AS decoys_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%he grenade%' OR grenade_name_normalized LIKE '%high explosive%' THEN 1 ELSE 0 END) AS BIGINT) AS he_grenades_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%molotov%' THEN 1 ELSE 0 END) AS BIGINT) AS molotovs_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%incendiary%' THEN 1 ELSE 0 END) AS BIGINT) AS incendiary_grenades_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%smoke%' THEN 1 ELSE 0 END) AS BIGINT) AS smokes_thrown
        FROM grenade_events_scoped
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    grenade_damage AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.attacker_steam_id AS player_steam_id,
            MAX(de.attacker_name) AS player_name, MAX(de.attacker_team_id) AS player_team_id,
            MAX(de.attacker_team) AS player_team, MAX(de.attacker_clan_name) AS player_clan_name,
            MAX(de.attacker_hltv_id) AS player_hltv_id,
            CAST(SUM(COALESCE(de.health_damage, 0)) AS BIGINT) AS grenade_damage
        FROM _gui_stg_damage_events AS de
        INNER JOIN base_rounds AS br
            ON de.match_id = br.match_id AND de.map_partition = br.map_partition AND de.round_num = br.round_num
        WHERE de.attacker_steam_id IS NOT NULL
            AND (
                CASE
                    WHEN LENGTH(TRIM(COALESCE(de.weapon_class_name, ''))) = 0 THEN 'Unknown'
                    ELSE CONCAT(UPPER(SUBSTR(TRIM(de.weapon_class_name), 1, 1)), LOWER(SUBSTR(TRIM(de.weapon_class_name), 2)))
                END
            ) = 'Grenade'
            AND COALESCE(de.is_team_damage, false) = false
            AND (de.victim_steam_id IS NULL OR de.attacker_steam_id <> de.victim_steam_id)
        GROUP BY de.match_id, de.map_partition, de.round_num, de.attacker_steam_id
    ),
    players AS (
        SELECT DISTINCT match_id, map_partition, round_num, player_steam_id
        FROM (
            SELECT match_id, map_partition, round_num, player_steam_id FROM flash_events_scoped
            UNION ALL
            SELECT match_id, map_partition, round_num, player_steam_id FROM grenade_events_scoped
            UNION ALL
            SELECT match_id, map_partition, round_num, player_steam_id FROM grenade_damage
            UNION ALL
            SELECT match_id, map_partition, round_num, player_steam_id FROM flash_assists
        ) AS combined_players
    ),
    player_profile AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            MAX(player_name) AS player_name, MAX(player_team_id) AS player_team_id,
            MAX(player_team) AS player_team, MAX(player_clan_name) AS player_clan_name,
            MAX(player_hltv_id) AS player_hltv_id
        FROM (
            SELECT match_id, map_partition, round_num, player_steam_id, player_name, player_team_id, player_team, player_clan_name, player_hltv_id FROM flash_events_scoped
            UNION ALL
            SELECT match_id, map_partition, round_num, player_steam_id, player_name, player_team_id, player_team, player_clan_name, player_hltv_id FROM grenade_events_scoped
            UNION ALL
            SELECT match_id, map_partition, round_num, player_steam_id, player_name, player_team_id, player_team, player_clan_name, player_hltv_id FROM grenade_damage
            UNION ALL
            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.assister_steam_id AS player_steam_id, ke.assister_name AS player_name,
                CAST(NULL AS integer) AS player_team_id, CAST(NULL AS varchar) AS player_team,
                CAST(NULL AS varchar) AS player_clan_name, ke.assister_hltv_id AS player_hltv_id
            FROM _gui_stg_kill_events AS ke
            INNER JOIN base_rounds AS br
                ON ke.match_id = br.match_id AND ke.map_partition = br.map_partition AND ke.round_num = br.round_num
            WHERE ke.assister_steam_id IS NOT NULL AND COALESCE(ke.assisted_flash, false) = true
        ) AS profile_rows
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    player_identity AS (
        -- Identity-resolved per-(round, player) canonical name + status:
        -- silver player_states carries the resolver output; the utility event chains
        -- do not. Window-scoped so the view predicate pushes down to the partitioned
        -- silver source. Keyed on steam id, mirroring the gold_player_round_stats
        -- player_identity_scoped pattern. player_team_hltv_id keys the
        -- row's team canonical to dim_team.
        SELECT
            ps.match_id,
            ps.map_partition,
            ps.round_num,
            ps.steam_id_64 AS player_steam_id,
            MAX(ps.player_canonical_name) AS player_canonical_name,
            MAX(ps.player_identity_status) AS player_identity_status,
            MAX(ps.player_team_hltv_id) AS player_team_hltv_id
        FROM _gui_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
          AND ps.steam_id_64 IS NOT NULL
        GROUP BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _gui_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so the LEFT JOIN below cannot multiply utility rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _gui_dim_team
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        p.player_steam_id, pp.player_name, pp.player_team_id,
        pp.player_team AS player_side, pp.player_clan_name, pp.player_hltv_id,
        COALESCE(dpr.canonical_nickname, pi.player_canonical_name, NULL) AS player_canonical_name,
        pi.player_identity_status,
        pi.player_team_hltv_id,
        COALESCE(dt.canonical_team_name, NULL) AS team_canonical_name,
        COALESCE(fa.flashes_thrown, 0) AS flashes_thrown,
        COALESCE(fa.enemy_flashes, 0) AS enemy_flashes,
        COALESCE(fa.enemy_flash_duration_seconds, 0.0) AS enemy_flash_duration_seconds,
        COALESCE(fa.enemy_flash_duration_raw_avg_seconds, 0.0) AS enemy_flash_duration_raw_avg_seconds,
        COALESCE(fas.flash_assists, 0) AS flash_assists,
        COALESCE(ga.grenades_thrown, 0) AS grenades_thrown,
        COALESCE(ga.flash_grenades_thrown, 0) AS flash_grenades_thrown,
        COALESCE(ga.decoys_thrown, 0) AS decoys_thrown,
        COALESCE(ga.he_grenades_thrown, 0) AS he_grenades_thrown,
        COALESCE(ga.molotovs_thrown, 0) AS molotovs_thrown,
        COALESCE(ga.incendiary_grenades_thrown, 0) AS incendiary_grenades_thrown,
        COALESCE(ga.smokes_thrown, 0) AS smokes_thrown,
        COALESCE(gd.grenade_damage, 0) AS grenade_damage,
        COALESCE(fa.flashes_thrown, 0) + COALESCE(ga.grenades_thrown, 0) AS total_utility_actions
    FROM players AS p
    INNER JOIN base_rounds AS br
        ON p.match_id = br.match_id AND p.map_partition = br.map_partition AND p.round_num = br.round_num
    LEFT JOIN player_profile AS pp
        ON p.match_id = pp.match_id AND p.map_partition = pp.map_partition AND p.round_num = pp.round_num AND p.player_steam_id = pp.player_steam_id
    LEFT JOIN flash_agg AS fa
        ON p.match_id = fa.match_id AND p.map_partition = fa.map_partition AND p.round_num = fa.round_num AND p.player_steam_id = fa.player_steam_id
    LEFT JOIN flash_assists AS fas
        ON p.match_id = fas.match_id AND p.map_partition = fas.map_partition AND p.round_num = fas.round_num AND p.player_steam_id = fas.player_steam_id
    LEFT JOIN grenade_agg AS ga
        ON p.match_id = ga.match_id AND p.map_partition = ga.map_partition AND p.round_num = ga.round_num AND p.player_steam_id = ga.player_steam_id
    LEFT JOIN grenade_damage AS gd
        ON p.match_id = gd.match_id AND p.map_partition = gd.map_partition AND p.round_num = gd.round_num AND p.player_steam_id = gd.player_steam_id
    LEFT JOIN player_identity AS pi
        ON p.match_id = pi.match_id AND p.map_partition = pi.map_partition
        AND p.round_num = pi.round_num AND p.player_steam_id = pi.player_steam_id
    LEFT JOIN dim_players_ref AS dpr
        ON pp.player_hltv_id = dpr.hltv_player_id
    LEFT JOIN dim_team_ref AS dt
        ON pi.player_team_hltv_id = dt.hltv_team_id
    """

    with registered_refs(con, "_gui_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_utility_impact] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_utility_impact",
        )

    return arrow_table
