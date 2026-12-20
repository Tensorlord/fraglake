"""
gold_opening_duels - DuckDB + Delta write
Converted from gold_opening_duels.sql (Trino incremental) to DuckDB Python model.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_OPENING_DUELS_DELTA_PATH",
        gold_delta_path("gold_opening_duels"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_round_events": dbt.ref("stg_silver_round_events"),
        "stg_kill_events": dbt.ref("stg_silver_kill_events"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
        "dim_players": dbt.ref("dim_players"),
        "stg_player_states": dbt.ref("stg_silver_player_states"),
        "dim_team": dbt.ref("dim_team"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _god_rejected_maps_keys
    ),
    base_rounds AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id
        FROM _god_stg_round_events AS r
        WHERE r.match_date >= DATE '{window_start}' AND r.match_date <= DATE '{window_end}'
          AND NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE r.match_id = rm.match_id AND r.map_partition = rm.map_partition
          )
    ),
    kills_clean AS (
        SELECT
            kills.match_id, kills.map_partition, kills.round_num, kills.tick, kills.game_time,
            kills.round_time_from_freeze_end AS kill_round_time_from_freeze_end,
            kills.kill_event_key, kills.killer_steam_id, kills.killer_name,
            kills.killer_team_id, kills.killer_team, kills.killer_clan_name,
            kills.killer_hltv_id,
            NULLIF(TRIM(kills.killer_last_place_name), '') AS killer_last_place_name,
            kills.victim_steam_id, kills.victim_name, kills.victim_team_id,
            kills.victim_team, kills.victim_clan_name, kills.victim_hltv_id,
            NULLIF(TRIM(kills.victim_last_place_name), '') AS victim_last_place_name,
            kills.weapon, kills.weapon_class, kills.weapon_class_id,
            kills.is_headshot, kills.is_wallbang, kills.is_knife_kill
        FROM _god_stg_kill_events AS kills
        INNER JOIN base_rounds AS br
            ON kills.match_id = br.match_id AND kills.map_partition = br.map_partition AND kills.round_num = br.round_num
        WHERE kills.is_suicide = false
            AND kills.is_team_kill = false
            AND UPPER(COALESCE(kills.weapon, '')) NOT IN ('WORLD', 'C4')
            AND NOT (kills.round_num = 1 AND UPPER(COALESCE(kills.weapon, '')) = 'KNIFE')
    ),
    opening_kills AS (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, round_num
                ORDER BY tick ASC, kill_event_key,
                    COALESCE(CAST(killer_steam_id AS varchar), ''),
                    COALESCE(CAST(victim_steam_id AS varchar), '')
            ) AS rn
        FROM kills_clean
    ),
    player_identity AS (
        -- Identity-resolved per-(round, player) canonical name + status:
        -- silver player_states carries the resolver output; the kill-event chain does
        -- not. Window-scoped so the view predicate pushes down to the partitioned
        -- silver source. Keyed on steam id, mirroring the gold_player_round_stats
        -- player_identity_scoped pattern. player_team_hltv_id keys the
        -- per-actor team canonical to dim_team.
        SELECT
            ps.match_id,
            ps.map_partition,
            ps.round_num,
            ps.steam_id_64 AS player_steam_id,
            MAX(ps.player_canonical_name) AS player_canonical_name,
            MAX(ps.player_identity_status) AS player_identity_status,
            MAX(ps.player_team_hltv_id) AS player_team_hltv_id
        FROM _god_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
          AND ps.steam_id_64 IS NOT NULL
        GROUP BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _god_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so LEFT JOINs below cannot multiply opening-duel rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _god_dim_team
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        ok.kill_event_key,
        ok.tick AS opening_kill_tick,
        ok.game_time AS opening_kill_game_time,
        ok.kill_round_time_from_freeze_end AS opening_kill_round_time_from_freeze_end,
        ok.killer_steam_id AS opening_killer_steam_id,
        ok.killer_name AS opening_killer_name,
        ok.killer_team_id AS opening_killer_team_id,
        CASE
            WHEN UPPER(COALESCE(ok.killer_team, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(ok.killer_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS opening_killer_side,
        ok.killer_clan_name AS opening_killer_clan_name,
        ok.killer_hltv_id AS opening_killer_hltv_id,
        COALESCE(dpr_k.canonical_nickname, pi_k.player_canonical_name, NULL) AS opening_killer_canonical_name,
        pi_k.player_identity_status AS opening_killer_identity_status,
        pi_k.player_team_hltv_id AS opening_killer_team_hltv_id,
        COALESCE(dt_k.canonical_team_name, NULL) AS opening_killer_team_canonical_name,
        ok.killer_last_place_name AS opening_killer_last_place_name,
        ok.victim_steam_id AS opening_victim_steam_id,
        ok.victim_name AS opening_victim_name,
        ok.victim_team_id AS opening_victim_team_id,
        CASE
            WHEN UPPER(COALESCE(ok.victim_team, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(ok.victim_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS opening_victim_side,
        ok.victim_clan_name AS opening_victim_clan_name,
        ok.victim_hltv_id AS opening_victim_hltv_id,
        COALESCE(dpr_v.canonical_nickname, pi_v.player_canonical_name, NULL) AS opening_victim_canonical_name,
        pi_v.player_identity_status AS opening_victim_identity_status,
        pi_v.player_team_hltv_id AS opening_victim_team_hltv_id,
        COALESCE(dt_v.canonical_team_name, NULL) AS opening_victim_team_canonical_name,
        ok.victim_last_place_name AS opening_victim_last_place_name,
        ok.weapon AS opening_weapon,
        ok.weapon_class AS opening_weapon_class,
        ok.weapon_class_id AS opening_weapon_class_id,
        ok.is_headshot AS opening_is_headshot,
        ok.is_wallbang AS opening_is_wallbang,
        ok.is_knife_kill AS opening_is_knife_kill
    FROM base_rounds AS br
    INNER JOIN opening_kills AS ok
        ON br.match_id = ok.match_id AND br.map_partition = ok.map_partition
        AND br.round_num = ok.round_num AND ok.rn = 1
    LEFT JOIN dim_players_ref AS dpr_k
        ON ok.killer_hltv_id = dpr_k.hltv_player_id
    LEFT JOIN dim_players_ref AS dpr_v
        ON ok.victim_hltv_id = dpr_v.hltv_player_id
    LEFT JOIN player_identity AS pi_k
        ON br.match_id = pi_k.match_id AND br.map_partition = pi_k.map_partition
        AND br.round_num = pi_k.round_num AND ok.killer_steam_id = pi_k.player_steam_id
    LEFT JOIN player_identity AS pi_v
        ON br.match_id = pi_v.match_id AND br.map_partition = pi_v.map_partition
        AND br.round_num = pi_v.round_num AND ok.victim_steam_id = pi_v.player_steam_id
    LEFT JOIN dim_team_ref AS dt_k
        ON pi_k.player_team_hltv_id = dt_k.hltv_team_id
    LEFT JOIN dim_team_ref AS dt_v
        ON pi_v.player_team_hltv_id = dt_v.hltv_team_id
    WHERE ok.killer_last_place_name IS NOT NULL
        AND ok.victim_last_place_name IS NOT NULL
    """

    with registered_refs(con, "_god_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_opening_duels] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_opening_duels",
        )

    return arrow_table
