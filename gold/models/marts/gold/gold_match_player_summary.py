"""
gold_match_player_summary - DuckDB + Delta write
Converted from gold_match_player_summary.sql (Trino incremental) to DuckDB Python model.
Reads gold_player_round_stats, gold_team_round_stats, gold_utility_impact, gold_rejected_maps_keys.
No is_incremental() guard needed — window dates are always applied via env vars.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_MATCH_PLAYER_SUMMARY_DELTA_PATH",
        gold_delta_path("gold_match_player_summary"),
    )
    storage_options = get_storage_options()

    _refs = {
        "gold_player_round_stats": dbt.ref("gold_player_round_stats"),
        "gold_team_round_stats": dbt.ref("gold_team_round_stats"),
        "gold_utility_impact": dbt.ref("gold_utility_impact"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
        "dim_team": dbt.ref("dim_team"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _gmps_rejected_maps_keys
    ),
    player_rounds AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date,
            CAST(match_datetime AS TIMESTAMP) AS match_datetime,
            map_name, event_key, event_name,
            team1_key, team2_key, team1_name, team2_name, team1_hltv_id, team2_hltv_id,
            player_steam_id, player_hltv_id, player_canonical_name,
            player_team_hltv_id, player_identity_status, player_name, player_raw_name,
            player_team_id, clan_name, player_clan_name,
            kills, deaths, assists, damage_dealt, damage_taken,
            team_damage_dealt, team_damage_taken, flashes_thrown, enemy_flashes,
            enemy_flash_duration_seconds, grenade_damage,
            opening_kill, opening_death, kast_round, survived, got_traded, multikill_class
        FROM _gmps_gold_player_round_stats AS pr
        WHERE NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE pr.match_id = rm.match_id AND pr.map_partition = rm.map_partition
        )
        AND pr.match_date >= DATE '{window_start}' AND pr.match_date <= DATE '{window_end}'
    ),
    team_round_outcomes AS (
        SELECT match_id, map_partition, round_num, team_id, round_won
        FROM _gmps_gold_team_round_stats AS tr
        WHERE NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE tr.match_id = rm.match_id AND tr.map_partition = rm.map_partition
        )
        AND tr.match_date >= DATE '{window_start}' AND tr.match_date <= DATE '{window_end}'
    ),
    utility_by_player AS (
        SELECT
            match_id, map_partition, player_steam_id,
            CAST(SUM(flash_assists) AS BIGINT) AS flash_assists,
            CAST(SUM(grenades_thrown) AS BIGINT) AS grenades_thrown,
            CAST(SUM(total_utility_actions) AS BIGINT) AS total_utility_actions
        FROM _gmps_gold_utility_impact AS ui
        WHERE NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE ui.match_id = rm.match_id AND ui.map_partition = rm.map_partition
        )
        AND ui.match_date >= DATE '{window_start}' AND ui.match_date <= DATE '{window_end}'
        GROUP BY match_id, map_partition, player_steam_id
    ),
    player_rollup AS (
        SELECT
            pr.match_id, pr.map_partition, pr.match_key, pr.match_date,
            MAX(pr.match_datetime) AS match_datetime,
            MAX(pr.map_name) AS map_name, MAX(pr.event_key) AS event_key,
            MAX(pr.event_name) AS event_name, MAX(pr.team1_key) AS team1_key,
            MAX(pr.team2_key) AS team2_key, MAX(pr.team1_name) AS team1_name,
            MAX(pr.team2_name) AS team2_name, MAX(pr.team1_hltv_id) AS team1_hltv_id,
            MAX(pr.team2_hltv_id) AS team2_hltv_id,
            pr.player_steam_id,
            MAX(pr.player_hltv_id) AS player_hltv_id,
            MAX(pr.player_canonical_name) AS player_canonical_name,
            MAX(pr.player_team_hltv_id) AS player_team_hltv_id,
            MAX(pr.player_identity_status) AS player_identity_status,
            MAX(pr.player_name) AS player_name,
            MAX(pr.player_raw_name) AS player_raw_name,
            MAX(pr.player_team_id) AS player_team_id,
            MAX(pr.clan_name) AS clan_name,
            MAX(pr.player_clan_name) AS player_clan_name,
            CAST(COUNT(*) AS BIGINT) AS rounds_played,
            CAST(SUM(COALESCE(tro.round_won, 0)) AS BIGINT) AS rounds_won,
            CAST(SUM(pr.kills) AS BIGINT) AS kills, CAST(SUM(pr.deaths) AS BIGINT) AS deaths, CAST(SUM(pr.assists) AS BIGINT) AS assists,
            CAST(SUM(pr.damage_dealt) AS BIGINT) AS damage_dealt, CAST(SUM(pr.damage_taken) AS BIGINT) AS damage_taken,
            CAST(SUM(pr.team_damage_dealt) AS BIGINT) AS team_damage_dealt,
            CAST(SUM(pr.team_damage_taken) AS BIGINT) AS team_damage_taken,
            CAST(SUM(pr.flashes_thrown) AS BIGINT) AS flashes_thrown,
            CAST(SUM(pr.enemy_flashes) AS BIGINT) AS enemy_flashes,
            SUM(pr.enemy_flash_duration_seconds) AS enemy_flash_duration_seconds,
            CAST(SUM(pr.grenade_damage) AS BIGINT) AS grenade_damage,
            CAST(SUM(pr.opening_kill) AS BIGINT) AS opening_kills,
            CAST(SUM(pr.opening_death) AS BIGINT) AS opening_deaths,
            CAST(SUM(pr.kast_round) AS BIGINT) AS kast_rounds,
            CAST(SUM(pr.survived) AS BIGINT) AS survived_rounds,
            CAST(SUM(pr.got_traded) AS BIGINT) AS got_traded_rounds,
            CAST(SUM(CASE WHEN pr.multikill_class = '2k' THEN 1 ELSE 0 END) AS BIGINT) AS rounds_2k,
            CAST(SUM(CASE WHEN pr.multikill_class = '3k' THEN 1 ELSE 0 END) AS BIGINT) AS rounds_3k,
            CAST(SUM(CASE WHEN pr.multikill_class = '4k' THEN 1 ELSE 0 END) AS BIGINT) AS rounds_4k,
            CAST(SUM(CASE WHEN pr.multikill_class = '5k' THEN 1 ELSE 0 END) AS BIGINT) AS rounds_5k
        FROM player_rounds AS pr
        LEFT JOIN team_round_outcomes AS tro
            ON pr.match_id = tro.match_id AND pr.map_partition = tro.map_partition
            AND pr.round_num = tro.round_num AND pr.player_team_id = tro.team_id
        GROUP BY pr.match_id, pr.map_partition, pr.match_key, pr.match_date, pr.player_steam_id
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so the LEFT JOIN below cannot multiply match-player rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _gmps_dim_team
    )

    SELECT
        prl.match_id, prl.map_partition, prl.match_key, prl.match_date,
        prl.match_datetime, prl.map_name, prl.event_key, prl.event_name,
        prl.team1_key, prl.team2_key, prl.team1_name, prl.team2_name,
        prl.team1_hltv_id, prl.team2_hltv_id,
        prl.player_steam_id, prl.player_hltv_id, prl.player_canonical_name,
        prl.player_team_hltv_id,
        dt.canonical_team_name AS team_canonical_name,
        prl.player_identity_status, prl.player_name,
        prl.player_raw_name, prl.player_team_id, prl.clan_name, prl.player_clan_name,
        prl.rounds_played, prl.rounds_won, prl.kills, prl.deaths, prl.assists,
        prl.damage_dealt, prl.damage_taken, prl.team_damage_dealt, prl.team_damage_taken,
        prl.flashes_thrown, prl.enemy_flashes, prl.enemy_flash_duration_seconds,
        prl.grenade_damage,
        COALESCE(ubp.flash_assists, 0) AS flash_assists,
        COALESCE(ubp.grenades_thrown, 0) AS grenades_thrown,
        COALESCE(ubp.total_utility_actions, 0) AS total_utility_actions,
        prl.opening_kills, prl.opening_deaths, prl.kast_rounds,
        prl.survived_rounds, prl.got_traded_rounds,
        prl.rounds_2k, prl.rounds_3k, prl.rounds_4k, prl.rounds_5k,
        CASE
            WHEN prl.rounds_played > 0
                THEN CAST(prl.damage_dealt AS DOUBLE) / CAST(prl.rounds_played AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS adr,
        CASE
            WHEN prl.rounds_played > 0
                THEN CAST(prl.kast_rounds AS DOUBLE) / CAST(prl.rounds_played AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS kast_rate,
        CASE
            WHEN prl.deaths > 0
                THEN CAST(prl.kills AS DOUBLE) / CAST(prl.deaths AS DOUBLE)
            ELSE CAST(prl.kills AS DOUBLE)
        END AS kdr_ratio,
        (prl.opening_kills + prl.opening_deaths) AS opening_duel_attempts,
        CASE
            WHEN (prl.opening_kills + prl.opening_deaths) > 0
                THEN CAST(prl.opening_kills AS DOUBLE) / CAST((prl.opening_kills + prl.opening_deaths) AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS opening_duel_success_rate,
        CASE
            WHEN prl.rounds_played > 0
                THEN CAST((prl.rounds_2k + prl.rounds_3k + prl.rounds_4k + prl.rounds_5k) AS DOUBLE) / CAST(prl.rounds_played AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS multikill_round_rate
    FROM player_rollup AS prl
    LEFT JOIN utility_by_player AS ubp
        ON prl.match_id = ubp.match_id AND prl.map_partition = ubp.map_partition
        AND prl.player_steam_id = ubp.player_steam_id
    LEFT JOIN dim_team_ref AS dt
        ON prl.player_team_hltv_id = dt.hltv_team_id
    """

    with registered_refs(con, "_gmps_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_match_player_summary] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_match_player_summary",
        )

    return arrow_table
