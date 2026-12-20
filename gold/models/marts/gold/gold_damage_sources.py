"""
gold_damage_sources - DuckDB + Delta write
Converted from gold_damage_sources.sql (Trino incremental) to DuckDB Python model.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_DAMAGE_SOURCES_DELTA_PATH",
        gold_delta_path("gold_damage_sources"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_round_events": dbt.ref("stg_silver_round_events"),
        "stg_damage_events": dbt.ref("stg_silver_damage_events"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _gds_rejected_maps_keys
    ),
    base_rounds AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id
        FROM _gds_stg_round_events AS r
        WHERE r.match_date >= DATE '{window_start}' AND r.match_date <= DATE '{window_end}'
          AND NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE r.match_id = rm.match_id AND r.map_partition = rm.map_partition
          )
    ),
    damage_events_scoped AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.attacker_steam_id AS player_steam_id,
            de.attacker_name AS player_name,
            de.attacker_team_id AS player_team_id,
            de.attacker_team AS player_team,
            de.attacker_clan_name AS player_clan_name,
            de.attacker_hltv_id AS player_hltv_id,
            UPPER(TRIM(COALESCE(de.weapon, 'UNKNOWN'))) AS weapon,
            CASE
                WHEN LENGTH(TRIM(COALESCE(de.weapon_class_name, ''))) = 0 THEN 'Unknown'
                ELSE CONCAT(
                    UPPER(SUBSTR(TRIM(de.weapon_class_name), 1, 1)),
                    LOWER(SUBSTR(TRIM(de.weapon_class_name), 2))
                )
            END AS weapon_class_name,
            COALESCE(de.health_damage, 0) AS health_damage
        FROM _gds_stg_damage_events AS de
        INNER JOIN base_rounds AS br
            ON de.match_id = br.match_id AND de.map_partition = br.map_partition AND de.round_num = br.round_num
        WHERE de.attacker_steam_id IS NOT NULL
            AND COALESCE(de.is_team_damage, false) = false
            AND (de.victim_steam_id IS NULL OR de.attacker_steam_id <> de.victim_steam_id)
    ),
    player_profile AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            MAX(player_name) AS player_name, MAX(player_team_id) AS player_team_id,
            MAX(player_team) AS player_team, MAX(player_clan_name) AS player_clan_name,
            MAX(player_hltv_id) AS player_hltv_id
        FROM damage_events_scoped
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    weapon_damage AS (
        SELECT
            match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name,
            CAST(SUM(health_damage) AS BIGINT) AS total_damage,
            CAST(COUNT(*) AS BIGINT) AS damage_event_count
        FROM damage_events_scoped
        GROUP BY match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name
    ),
    weapon_ranked AS (
        SELECT
            wd.*,
            ROW_NUMBER() OVER (
                PARTITION BY wd.match_id, wd.map_partition, wd.round_num, wd.player_steam_id
                ORDER BY wd.total_damage DESC, wd.damage_event_count DESC, wd.weapon ASC, wd.weapon_class_name ASC
            ) AS damage_rank
        FROM weapon_damage AS wd
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        wr.player_steam_id, pp.player_name, pp.player_team_id,
        pp.player_team AS player_side, pp.player_clan_name, pp.player_hltv_id,
        wr.weapon, wr.weapon_class_name,
        wr.total_damage, wr.damage_event_count, wr.damage_rank
    FROM weapon_ranked AS wr
    INNER JOIN base_rounds AS br
        ON wr.match_id = br.match_id AND wr.map_partition = br.map_partition AND wr.round_num = br.round_num
    LEFT JOIN player_profile AS pp
        ON wr.match_id = pp.match_id AND wr.map_partition = pp.map_partition
        AND wr.round_num = pp.round_num AND wr.player_steam_id = pp.player_steam_id
    """

    with registered_refs(con, "_gds_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_damage_sources] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_damage_sources",
        )

    return arrow_table
