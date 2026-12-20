"""
gold_weapon_usage - DuckDB + Delta write
Converted from gold_weapon_usage.sql (Trino incremental) to DuckDB Python model.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_WEAPON_USAGE_DELTA_PATH",
        gold_delta_path("gold_weapon_usage"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_round_events": dbt.ref("stg_silver_round_events"),
        "stg_weapon_fire_events": dbt.ref("stg_silver_weapon_fire_events"),
        "stg_kill_events": dbt.ref("stg_silver_kill_events"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
        "dim_players": dbt.ref("dim_players"),
        "stg_player_states": dbt.ref("stg_silver_player_states"),
        "dim_team": dbt.ref("dim_team"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _gwu_rejected_maps_keys
    ),
    base_rounds AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id
        FROM _gwu_stg_round_events AS r
        WHERE r.match_date >= DATE '{window_start}' AND r.match_date <= DATE '{window_end}'
          AND NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE r.match_id = rm.match_id AND r.map_partition = rm.map_partition
          )
    ),
    weapon_fire_scoped AS (
        SELECT
            wf.match_id, wf.map_partition, wf.round_num,
            wf.shooter_steam_id AS player_steam_id,
            wf.shooter_name AS player_name, wf.shooter_team_id AS player_team_id,
            wf.shooter_team AS player_team, wf.shooter_clan_name AS clan_name,
            wf.shooter_hltv_id AS player_hltv_id,
            UPPER(TRIM(COALESCE(wf.weapon, 'UNKNOWN'))) AS weapon,
            CASE
                WHEN LENGTH(TRIM(COALESCE(wf.weapon_class_name, ''))) = 0 THEN 'Unknown'
                ELSE CONCAT(UPPER(SUBSTR(TRIM(wf.weapon_class_name), 1, 1)), LOWER(SUBSTR(TRIM(wf.weapon_class_name), 2)))
            END AS weapon_class_name
        FROM _gwu_stg_weapon_fire_events AS wf
        INNER JOIN base_rounds AS br
            ON wf.match_id = br.match_id AND wf.map_partition = br.map_partition AND wf.round_num = br.round_num
        WHERE wf.shooter_steam_id IS NOT NULL
    ),
    shots_by_weapon AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name,
            CAST(COUNT(*) AS BIGINT) AS shots_fired
        FROM weapon_fire_scoped
        GROUP BY match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name
    ),
    kills_clean AS (
        SELECT
            ke.match_id, ke.map_partition, ke.round_num,
            ke.killer_steam_id AS player_steam_id, ke.killer_name AS player_name,
            ke.killer_team_id AS player_team_id, ke.killer_team AS player_team,
            ke.killer_clan_name AS clan_name, ke.killer_hltv_id AS player_hltv_id,
            UPPER(TRIM(COALESCE(ke.weapon, 'UNKNOWN'))) AS weapon,
            CASE
                WHEN LENGTH(TRIM(COALESCE(ke.weapon_class_name, ''))) = 0 THEN 'Unknown'
                ELSE CONCAT(UPPER(SUBSTR(TRIM(ke.weapon_class_name), 1, 1)), LOWER(SUBSTR(TRIM(ke.weapon_class_name), 2)))
            END AS weapon_class_name,
            COALESCE(ke.is_headshot, false) AS is_headshot
        FROM _gwu_stg_kill_events AS ke
        INNER JOIN base_rounds AS br
            ON ke.match_id = br.match_id AND ke.map_partition = br.map_partition AND ke.round_num = br.round_num
        WHERE ke.killer_steam_id IS NOT NULL
            AND COALESCE(ke.is_suicide, false) = false
            AND COALESCE(ke.is_team_kill, false) = false
            AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
            AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')
    ),
    kills_by_weapon AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name,
            CAST(COUNT(*) AS BIGINT) AS kills,
            CAST(SUM(CASE WHEN is_headshot THEN 1 ELSE 0 END) AS BIGINT) AS headshot_kills
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name
    ),
    player_weapon_activity AS (
        SELECT DISTINCT match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name
        FROM (
            SELECT match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name FROM shots_by_weapon
            UNION ALL
            SELECT match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name FROM kills_by_weapon
        ) AS activity_rows
    ),
    player_profile AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            MAX(player_name) AS player_name, MAX(player_team_id) AS player_team_id,
            MAX(player_team) AS player_team, MAX(clan_name) AS clan_name,
            MAX(player_hltv_id) AS player_hltv_id
        FROM (
            SELECT match_id, map_partition, round_num, player_steam_id, player_name, player_team_id, player_team, clan_name, player_hltv_id FROM weapon_fire_scoped
            UNION ALL
            SELECT match_id, map_partition, round_num, player_steam_id, player_name, player_team_id, player_team, clan_name, player_hltv_id FROM kills_clean
        ) AS profile_rows
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    player_identity AS (
        -- Identity-resolved per-(round, player) canonical name + status:
        -- silver player_states carries the resolver output; the weapon-fire/kill event
        -- chains do not. Window-scoped so the view predicate pushes down to the
        -- partitioned silver source. Keyed on steam id, mirroring the
        -- gold_player_round_stats player_identity_scoped pattern. player_team_hltv_id
        -- keys the row's team canonical to dim_team.
        SELECT
            ps.match_id,
            ps.map_partition,
            ps.round_num,
            ps.steam_id_64 AS player_steam_id,
            MAX(ps.player_canonical_name) AS player_canonical_name,
            MAX(ps.player_identity_status) AS player_identity_status,
            MAX(ps.player_team_hltv_id) AS player_team_hltv_id
        FROM _gwu_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
          AND ps.steam_id_64 IS NOT NULL
        GROUP BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _gwu_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so the LEFT JOIN below cannot multiply weapon rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _gwu_dim_team
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        pwa.player_steam_id, pp.player_name, pp.player_team_id,
        pp.player_team AS player_side, pp.clan_name, pp.clan_name AS player_clan_name,
        pp.player_hltv_id,
        COALESCE(dpr.canonical_nickname, pi.player_canonical_name, NULL) AS player_canonical_name,
        pi.player_identity_status,
        pi.player_team_hltv_id,
        COALESCE(dt.canonical_team_name, NULL) AS team_canonical_name,
        pwa.weapon, pwa.weapon_class_name,
        COALESCE(sbw.shots_fired, 0) AS shots_fired,
        COALESCE(kbw.kills, 0) AS kills,
        COALESCE(kbw.headshot_kills, 0) AS headshot_kills,
        CASE
            WHEN COALESCE(sbw.shots_fired, 0) > 0
                THEN CAST(COALESCE(kbw.kills, 0) AS DOUBLE) / CAST(COALESCE(sbw.shots_fired, 0) AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS kills_per_shot,
        CASE
            WHEN COALESCE(kbw.kills, 0) > 0
                THEN CAST(COALESCE(kbw.headshot_kills, 0) AS DOUBLE) / CAST(COALESCE(kbw.kills, 0) AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS headshot_rate
    FROM player_weapon_activity AS pwa
    INNER JOIN base_rounds AS br
        ON pwa.match_id = br.match_id AND pwa.map_partition = br.map_partition AND pwa.round_num = br.round_num
    LEFT JOIN player_profile AS pp
        ON pwa.match_id = pp.match_id AND pwa.map_partition = pp.map_partition
        AND pwa.round_num = pp.round_num AND pwa.player_steam_id = pp.player_steam_id
    LEFT JOIN shots_by_weapon AS sbw
        ON pwa.match_id = sbw.match_id AND pwa.map_partition = sbw.map_partition
        AND pwa.round_num = sbw.round_num AND pwa.player_steam_id = sbw.player_steam_id
        AND pwa.weapon = sbw.weapon AND pwa.weapon_class_name = sbw.weapon_class_name
    LEFT JOIN kills_by_weapon AS kbw
        ON pwa.match_id = kbw.match_id AND pwa.map_partition = kbw.map_partition
        AND pwa.round_num = kbw.round_num AND pwa.player_steam_id = kbw.player_steam_id
        AND pwa.weapon = kbw.weapon AND pwa.weapon_class_name = kbw.weapon_class_name
    LEFT JOIN player_identity AS pi
        ON pwa.match_id = pi.match_id AND pwa.map_partition = pi.map_partition
        AND pwa.round_num = pi.round_num AND pwa.player_steam_id = pi.player_steam_id
    LEFT JOIN dim_players_ref AS dpr
        ON pp.player_hltv_id = dpr.hltv_player_id
    LEFT JOIN dim_team_ref AS dt
        ON pi.player_team_hltv_id = dt.hltv_team_id
    """

    with registered_refs(con, "_gwu_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_weapon_usage] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_weapon_usage",
        )

    return arrow_table
