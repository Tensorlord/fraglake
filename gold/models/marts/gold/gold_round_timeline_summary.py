"""
gold_round_timeline_summary - DuckDB + Delta write
Converted from gold_round_timeline_summary.sql (Trino incremental) to DuckDB Python model.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_ROUND_TIMELINE_SUMMARY_DELTA_PATH",
        gold_delta_path("gold_round_timeline_summary"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_round_events": dbt.ref("stg_silver_round_events"),
        "stg_freeze_events": dbt.ref("stg_silver_freeze_events"),
        "stg_bomb_plant_events": dbt.ref("stg_silver_bomb_plant_events"),
        "stg_damage_events": dbt.ref("stg_silver_damage_events"),
        "stg_kill_events": dbt.ref("stg_silver_kill_events"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _grts_rejected_maps_keys
    ),
    base_rounds AS (
        SELECT
            match_id, map_partition, round_num, start_tick, end_tick,
            match_key, match_date, match_datetime, map_name, event_key, event_name,
            team1_key, team2_key, team1_name, team2_name, team1_hltv_id, team2_hltv_id,
            round_duration_seconds, winner_team_id, round_end_reason_name, objective
        FROM _grts_stg_round_events AS r
        WHERE r.match_date >= DATE '{window_start}' AND r.match_date <= DATE '{window_end}'
          AND NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE r.match_id = rm.match_id AND r.map_partition = rm.map_partition
          )
    ),
    freeze_end AS (
        SELECT fe.match_id, fe.map_partition, fe.round_num, MIN(fe.tick) AS freeze_end_tick
        FROM _grts_stg_freeze_events AS fe
        INNER JOIN base_rounds AS br
            ON fe.match_id = br.match_id AND fe.map_partition = br.map_partition AND fe.round_num = br.round_num
        WHERE fe.old_is_freezetime = true AND fe.new_is_freezetime = false
        GROUP BY fe.match_id, fe.map_partition, fe.round_num
    ),
    plant_events AS (
        SELECT pe.match_id, pe.map_partition, pe.round_num,
            MIN(pe.bomb_plant_end_tick) AS bomb_plant_tick,
            MIN(pe.round_time_from_freeze_end) AS bomb_plant_round_time_from_freeze_end,
            COALESCE(MAX(pe.terminal_bomb_site), 'UNKNOWN') AS bomb_site
        FROM _grts_stg_bomb_plant_events AS pe
        INNER JOIN base_rounds AS br
            ON pe.match_id = br.match_id AND pe.map_partition = br.map_partition AND pe.round_num = br.round_num
        WHERE pe.event_type = 'plant'
        GROUP BY pe.match_id, pe.map_partition, pe.round_num
    ),
    first_damage AS (
        SELECT de.match_id, de.map_partition, de.round_num,
            MIN(de.tick) AS first_damage_tick,
            MIN(de.round_time_from_freeze_end) AS first_damage_round_time_from_freeze_end
        FROM _grts_stg_damage_events AS de
        INNER JOIN base_rounds AS br
            ON de.match_id = br.match_id AND de.map_partition = br.map_partition AND de.round_num = br.round_num
        GROUP BY de.match_id, de.map_partition, de.round_num
    ),
    first_kill AS (
        SELECT kills.match_id, kills.map_partition, kills.round_num,
            MIN(kills.tick) AS first_kill_tick,
            MIN(kills.round_time_from_freeze_end) AS first_kill_round_time_from_freeze_end
        FROM _grts_stg_kill_events AS kills
        INNER JOIN base_rounds AS br
            ON kills.match_id = br.match_id AND kills.map_partition = br.map_partition AND kills.round_num = br.round_num
        WHERE kills.is_suicide = false AND kills.is_team_kill = false
            AND UPPER(COALESCE(kills.weapon, '')) <> 'WORLD'
            AND NOT (kills.round_num = 1 AND UPPER(COALESCE(kills.weapon, '')) = 'KNIFE')
        GROUP BY kills.match_id, kills.map_partition, kills.round_num
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        br.start_tick AS round_start_tick,
        br.end_tick AS round_end_tick,
        br.round_duration_seconds,
        br.winner_team_id, br.round_end_reason_name, br.objective,
        fe.freeze_end_tick,
        pe.bomb_plant_tick, pe.bomb_plant_round_time_from_freeze_end, pe.bomb_site,
        fd.first_damage_tick, fd.first_damage_round_time_from_freeze_end,
        fk.first_kill_tick, fk.first_kill_round_time_from_freeze_end,
        CASE WHEN pe.bomb_plant_tick IS NOT NULL THEN br.end_tick - pe.bomb_plant_tick ELSE NULL END AS ticks_from_plant_to_end,
        CASE WHEN fe.freeze_end_tick IS NOT NULL AND fd.first_damage_tick IS NOT NULL
            THEN fd.first_damage_tick - fe.freeze_end_tick ELSE NULL
        END AS ticks_from_freeze_end_to_first_damage,
        CASE WHEN fe.freeze_end_tick IS NOT NULL AND fk.first_kill_tick IS NOT NULL
            THEN fk.first_kill_tick - fe.freeze_end_tick ELSE NULL
        END AS ticks_from_freeze_end_to_first_kill,
        CASE
            WHEN pe.bomb_plant_tick IS NOT NULL THEN 'post_plant'
            WHEN fd.first_damage_tick IS NOT NULL THEN 'combat_no_plant'
            ELSE 'slow_or_timeout'
        END AS round_timeline_profile
    FROM base_rounds AS br
    LEFT JOIN freeze_end AS fe ON br.match_id = fe.match_id AND br.map_partition = fe.map_partition AND br.round_num = fe.round_num
    LEFT JOIN plant_events AS pe ON br.match_id = pe.match_id AND br.map_partition = pe.map_partition AND br.round_num = pe.round_num
    LEFT JOIN first_damage AS fd ON br.match_id = fd.match_id AND br.map_partition = fd.map_partition AND br.round_num = fd.round_num
    LEFT JOIN first_kill AS fk ON br.match_id = fk.match_id AND br.map_partition = fk.map_partition AND br.round_num = fk.round_num
    """

    with registered_refs(con, "_grts_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_round_timeline_summary] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_round_timeline_summary",
        )

    return arrow_table
