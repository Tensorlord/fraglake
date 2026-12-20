"""
gold_player_position_density - DuckDB + Delta write
Converted from gold_player_position_density.sql (Trino incremental) to DuckDB Python model.
DuckDB fix: min_by -> arg_min (DuckDB's equivalent).
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_PLAYER_POSITION_DENSITY_DELTA_PATH",
        gold_delta_path("gold_player_position_density"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_player_states": dbt.ref("stg_silver_player_states"),
        "match_player_summary": dbt.ref("gold_match_player_summary"),
        "map_radar_calibration": dbt.ref("map_radar_calibration"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _gppd_rejected_maps_keys
    ),
    position_raw AS (
        SELECT
            ps.match_id, ps.map_partition, ps.round_num, ps.match_date,
            ps.steam_id_64, ps.team AS side, ps.tick,
            ps.round_time_from_freeze_end, ps.position_x, ps.position_y,
            ps.player_canonical_name, ps.player_name
        FROM _gppd_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
            AND ps.is_alive = true
            AND ps.round_time_from_freeze_end IS NOT NULL
            AND ps.round_time_from_freeze_end >= 0.0
            AND ps.steam_id_64 IS NOT NULL
            AND NOT EXISTS (
                SELECT 1 FROM rejected_maps AS rm
                WHERE ps.match_id = rm.match_id AND ps.map_partition = rm.map_partition
            )
    ),
    bucketed AS (
        SELECT
            match_id, map_partition, round_num, match_date, steam_id_64, side,
            CAST(FLOOR(round_time_from_freeze_end / 2.0) AS integer) AS time_bucket,
            arg_min(position_x, tick) AS px,
            arg_min(position_y, tick) AS py,
            arg_min(player_canonical_name, tick) AS player_canonical_name,
            arg_min(player_name, tick) AS player_name
        FROM position_raw
        GROUP BY
            match_id, map_partition, round_num, match_date, steam_id_64, side,
            CAST(FLOOR(round_time_from_freeze_end / 2.0) AS integer)
    ),
    with_map AS (
        SELECT
            b.match_id, b.map_partition, b.match_date,
            b.steam_id_64 AS player_steam_id, b.side, b.px, b.py,
            d.map_name, d.player_team_hltv_id AS team_hltv_id,
            COALESCE(b.player_canonical_name, b.player_name) AS player_name,
            CASE
                WHEN d.player_team_hltv_id = d.team1_hltv_id THEN d.team1_name
                WHEN d.player_team_hltv_id = d.team2_hltv_id THEN d.team2_name
            END AS team_name
        FROM bucketed AS b
        JOIN _gppd_match_player_summary AS d
            ON b.match_id = d.match_id AND b.map_partition = d.map_partition AND b.steam_id_64 = d.player_steam_id
        WHERE d.player_team_hltv_id IS NOT NULL
    ),
    with_bins AS (
        SELECT
            wm.match_id, wm.map_partition, wm.match_date, wm.player_steam_id,
            wm.side, wm.map_name, wm.team_hltv_id, wm.player_name, wm.team_name,
            GREATEST(0, LEAST(255,
                CAST(FLOOR(
                    (wm.px - cal.world_min_x)
                    / NULLIF(CAST(cal.world_max_x - cal.world_min_x AS double), 0.0)
                    * 256.0
                ) AS integer)
            )) AS x_bin,
            GREATEST(0, LEAST(255,
                CAST(FLOOR(
                    (wm.py - cal.world_min_y)
                    / NULLIF(CAST(cal.world_max_y - cal.world_min_y AS double), 0.0)
                    * 256.0
                ) AS integer)
            )) AS y_bin
        FROM with_map AS wm
        JOIN _gppd_map_radar_calibration AS cal ON wm.map_name = cal.map_name
    )

    SELECT
        team_hltv_id, player_steam_id, map_name, side, match_date, x_bin, y_bin,
        CAST(COUNT(*) AS BIGINT) AS samples,
        MAX(COALESCE(player_name, '')) AS player_name,
        MAX(COALESCE(team_name, '')) AS team_name
    FROM with_bins
    GROUP BY team_hltv_id, player_steam_id, map_name, side, match_date, x_bin, y_bin
    """

    with registered_refs(con, "_gppd_", _refs):
        arrow_table = con.sql(sql).arrow().read_all()
        print(f"[gold_player_position_density] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_player_position_density",
        )

    return arrow_table
