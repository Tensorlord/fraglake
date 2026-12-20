"""
gold_match_team_summary - DuckDB + Delta write
Converted from gold_match_team_summary.sql (Trino incremental) to DuckDB Python model.
Reads gold_team_round_stats, gold_opening_duels, gold_objective_events, gold_rejected_maps_keys.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_MATCH_TEAM_SUMMARY_DELTA_PATH",
        gold_delta_path("gold_match_team_summary"),
    )
    storage_options = get_storage_options()

    _refs = {
        "gold_team_round_stats": dbt.ref("gold_team_round_stats"),
        "gold_opening_duels": dbt.ref("gold_opening_duels"),
        "gold_objective_events": dbt.ref("gold_objective_events"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _gmts_rejected_maps_keys
    ),
    team_rounds AS (
        SELECT
            match_id, map_partition, round_num,
            match_key, match_date,
            CAST(match_datetime AS TIMESTAMP) AS match_datetime,
            map_name, event_key, event_name,
            team1_key, team2_key, team1_name, team2_name, team1_hltv_id, team2_hltv_id,
            team_id, team_side, team_clan_name,
            COALESCE(
                CONCAT('hltv:', CAST(tr.team_hltv_id AS varchar)),
                NULLIF(TRIM(team_clan_name), '')
            ) AS team_identity_key,
            tr.team_hltv_id, tr.team_canonical_name, tr.team_identity_status,
            kills, deaths, trade_kills, damage_dealt, team_damage,
            plants, defuse_attempts, successful_defuses,
            round_won, opening_kill_for_team, buy_type
        FROM _gmts_gold_team_round_stats AS tr
        WHERE NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE tr.match_id = rm.match_id AND tr.map_partition = rm.map_partition
        )
        AND tr.match_date >= DATE '{window_start}' AND tr.match_date <= DATE '{window_end}'
    ),
    side_ordered_rounds AS (
        SELECT
            tr.*,
            LAG(tr.team_side) OVER (
                PARTITION BY tr.match_id, tr.map_partition, tr.team_identity_key
                ORDER BY tr.round_num
            ) AS previous_team_side
        FROM team_rounds AS tr
    ),
    side_change_rounds AS (
        SELECT
            sor.*,
            CASE
                WHEN sor.previous_team_side IS NULL THEN 1
                WHEN sor.team_side <> sor.previous_team_side THEN 1
                ELSE 0
            END AS side_change_flag
        FROM side_ordered_rounds AS sor
    ),
    stinted_rounds AS (
        SELECT
            scr.*,
            SUM(scr.side_change_flag) OVER (
                PARTITION BY scr.match_id, scr.map_partition, scr.team_identity_key
                ORDER BY scr.round_num
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS side_stint_number
        FROM side_change_rounds AS scr
    ),
    opening_duels_scoped AS (
        SELECT match_id, map_partition, round_num, opening_killer_team_id
        FROM _gmts_gold_opening_duels AS od
        WHERE opening_killer_team_id IS NOT NULL
            AND NOT EXISTS (
                SELECT 1 FROM rejected_maps AS rm
                WHERE od.match_id = rm.match_id AND od.map_partition = rm.map_partition
            )
            AND od.match_date >= DATE '{window_start}' AND od.match_date <= DATE '{window_end}'
    ),
    opening_kills_from_events AS (
        SELECT
            sr.match_id, sr.map_partition, sr.team_identity_key, sr.team_side,
            sr.side_stint_number, CAST(COUNT(*) AS BIGINT) AS opening_kills_from_events
        FROM stinted_rounds AS sr
        INNER JOIN opening_duels_scoped AS od
            ON sr.match_id = od.match_id AND sr.map_partition = od.map_partition
            AND sr.round_num = od.round_num AND sr.team_id = od.opening_killer_team_id
        GROUP BY sr.match_id, sr.map_partition, sr.team_identity_key, sr.team_side, sr.side_stint_number
    ),
    objective_rounds AS (
        SELECT match_id, map_partition, round_num,
            successful_plants, defuse_attempts, successful_defuses
        FROM _gmts_gold_objective_events AS obj
        WHERE NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE obj.match_id = rm.match_id AND obj.map_partition = rm.map_partition
        )
        AND obj.match_date >= DATE '{window_start}' AND obj.match_date <= DATE '{window_end}'
    ),
    team_rollup AS (
        SELECT
            sr.match_id, sr.map_partition, sr.match_key, sr.match_date,
            MAX(sr.match_datetime) AS match_datetime,
            MAX(sr.map_name) AS map_name, MAX(sr.event_key) AS event_key,
            MAX(sr.event_name) AS event_name, MAX(sr.team1_key) AS team1_key,
            MAX(sr.team2_key) AS team2_key, MAX(sr.team1_name) AS team1_name,
            MAX(sr.team2_name) AS team2_name, MAX(sr.team1_hltv_id) AS team1_hltv_id,
            MAX(sr.team2_hltv_id) AS team2_hltv_id,
            sr.team_identity_key,
            MAX(sr.team_hltv_id) AS team_hltv_id,
            MAX(sr.team_canonical_name) AS team_canonical_name,
            MAX(sr.team_identity_status) AS team_identity_status,
            MAX(sr.team_clan_name) AS team_clan_name,
            sr.team_side, sr.side_stint_number,
            MIN(sr.round_num) AS start_round_num, MAX(sr.round_num) AS end_round_num,
            MAX(sr.team_id) AS team_id,
            CAST(COUNT(*) AS BIGINT) AS rounds_played,
            CAST(SUM(sr.round_won) AS BIGINT) AS rounds_won,
            CAST(SUM(CASE WHEN sr.round_won = 0 THEN 1 ELSE 0 END) AS BIGINT) AS rounds_lost,
            CAST(SUM(sr.kills) AS BIGINT) AS kills, CAST(SUM(sr.deaths) AS BIGINT) AS deaths,
            CAST(SUM(sr.trade_kills) AS BIGINT) AS trade_kills,
            CAST(SUM(sr.damage_dealt) AS BIGINT) AS damage_dealt, CAST(SUM(sr.team_damage) AS BIGINT) AS team_damage,
            CAST(SUM(
                CASE WHEN COALESCE(obj.successful_plants, 0) > 0 THEN sr.plants ELSE 0 END
            ) AS BIGINT) AS plants,
            CAST(SUM(
                CASE WHEN COALESCE(obj.defuse_attempts, 0) > 0 THEN sr.defuse_attempts ELSE 0 END
            ) AS BIGINT) AS defuse_attempts,
            CAST(SUM(
                CASE WHEN COALESCE(obj.successful_defuses, 0) > 0 THEN sr.successful_defuses ELSE 0 END
            ) AS BIGINT) AS successful_defuses,
            CAST(SUM(sr.opening_kill_for_team) AS BIGINT) AS opening_kills,
            CAST(SUM(CASE WHEN sr.opening_kill_for_team = 1 AND sr.round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS rounds_won_after_opening_kill,
            CAST(SUM(CASE WHEN sr.buy_type = 'eco' THEN 1 ELSE 0 END) AS BIGINT) AS eco_rounds,
            CAST(SUM(CASE WHEN sr.buy_type = 'eco' AND sr.round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS eco_round_wins,
            CAST(SUM(CASE WHEN sr.buy_type = 'force' THEN 1 ELSE 0 END) AS BIGINT) AS force_rounds,
            CAST(SUM(CASE WHEN sr.buy_type = 'force' AND sr.round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS force_round_wins,
            CAST(SUM(CASE WHEN sr.buy_type = 'full' THEN 1 ELSE 0 END) AS BIGINT) AS full_rounds,
            CAST(SUM(CASE WHEN sr.buy_type = 'full' AND sr.round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS full_round_wins
        FROM stinted_rounds AS sr
        LEFT JOIN objective_rounds AS obj
            ON sr.match_id = obj.match_id AND sr.map_partition = obj.map_partition AND sr.round_num = obj.round_num
        GROUP BY
            sr.match_id, sr.map_partition, sr.match_key, sr.match_date,
            sr.team_identity_key, sr.team_side, sr.side_stint_number
    )

    SELECT
        trl.match_id, trl.map_partition, trl.match_key, trl.match_date,
        trl.match_datetime, trl.map_name, trl.event_key, trl.event_name,
        trl.team1_key, trl.team2_key, trl.team1_name, trl.team2_name,
        trl.team1_hltv_id, trl.team2_hltv_id,
        trl.team_identity_key, trl.team_hltv_id, trl.team_canonical_name,
        trl.team_identity_status, trl.team_id, trl.team_side, trl.team_clan_name,
        trl.side_stint_number, trl.start_round_num, trl.end_round_num,
        trl.rounds_played, trl.rounds_won, trl.rounds_lost,
        trl.kills, trl.deaths, trl.trade_kills, trl.damage_dealt, trl.team_damage,
        trl.plants, trl.defuse_attempts, trl.successful_defuses,
        trl.opening_kills,
        COALESCE(okf.opening_kills_from_events, 0) AS opening_kills_from_events,
        trl.rounds_won_after_opening_kill,
        trl.eco_rounds, trl.eco_round_wins,
        trl.force_rounds, trl.force_round_wins,
        trl.full_rounds, trl.full_round_wins,
        CASE
            WHEN trl.rounds_played > 0
                THEN CAST(trl.rounds_won AS DOUBLE) / CAST(trl.rounds_played AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS round_win_rate,
        CASE
            WHEN trl.deaths > 0
                THEN CAST(trl.trade_kills AS DOUBLE) / CAST(trl.deaths AS DOUBLE)
            ELSE CAST(trl.trade_kills AS DOUBLE)
        END AS trade_efficiency,
        CASE
            WHEN trl.opening_kills > 0
                THEN CAST(trl.rounds_won_after_opening_kill AS DOUBLE) / CAST(trl.opening_kills AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS opening_kill_conversion_rate,
        CASE
            WHEN trl.eco_rounds > 0
                THEN CAST(trl.eco_round_wins AS DOUBLE) / CAST(trl.eco_rounds AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS eco_round_win_rate,
        CASE
            WHEN trl.force_rounds > 0
                THEN CAST(trl.force_round_wins AS DOUBLE) / CAST(trl.force_rounds AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS force_round_win_rate,
        CASE
            WHEN trl.full_rounds > 0
                THEN CAST(trl.full_round_wins AS DOUBLE) / CAST(trl.full_rounds AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS full_round_win_rate,
        CASE
            WHEN trl.defuse_attempts > 0
                THEN CAST(trl.successful_defuses AS DOUBLE) / CAST(trl.defuse_attempts AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS defuse_success_rate
    FROM team_rollup AS trl
    LEFT JOIN opening_kills_from_events AS okf
        ON trl.match_id = okf.match_id AND trl.map_partition = okf.map_partition
        AND trl.team_identity_key = okf.team_identity_key
        AND trl.team_side = okf.team_side AND trl.side_stint_number = okf.side_stint_number
    """

    with registered_refs(con, "_gmts_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_match_team_summary] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_match_team_summary",
        )

    return arrow_table
