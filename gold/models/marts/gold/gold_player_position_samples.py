"""
gold_player_position_samples - DuckDB + Delta write
Converted from gold_player_position_samples.sql (Trino incremental) to DuckDB Python model.
DuckDB fix: min_by replaces Trino min_by (same function, DuckDB supports it natively).

Clock: a sample is the tick whose ``round_time_from_freeze_end`` is nearest at or
after the target offset (10, 25, 40 s after FREEZE END), else the nearest tick before it,
inside a +/-2 s band. Silver ``player_states.round_time_from_freeze_end`` is measured from
freeze end only where ``round_time_from_freeze_end_source = 'freeze_end'``; where the source is
``round_start`` the value counts from the round start (freeze time included), so it is not
comparable to the target. Only ``freeze_end``-sourced states are candidates; a round with no
such state in the band has no sample.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_PLAYER_POSITION_SAMPLES_DELTA_PATH",
        gold_delta_path("gold_player_position_samples"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_round_events": dbt.ref("stg_silver_round_events"),
        "stg_player_states": dbt.ref("stg_silver_player_states"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _gpps_rejected_maps_keys
    ),
    base_rounds AS (
        SELECT match_id, map_partition, round_num, match_date
        FROM _gpps_stg_round_events AS r
        WHERE r.match_date >= DATE '{window_start}' AND r.match_date <= DATE '{window_end}'
          AND NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE r.match_id = rm.match_id AND r.map_partition = rm.map_partition
          )
    ),
    sample_offsets AS (
        SELECT sample_offset_seconds
        FROM (VALUES (10), (25), (40)) AS offsets(sample_offset_seconds)
    ),
    round_targets AS (
        SELECT
            br.match_id, br.map_partition, br.round_num, br.match_date,
            so.sample_offset_seconds,
            CAST(so.sample_offset_seconds AS double) AS target_round_time_from_freeze_end
        FROM base_rounds AS br
        CROSS JOIN sample_offsets AS so
    ),
    player_states_banded AS (
        SELECT
            ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64,
            ps.team_id, ps.team, ps.tick, ps.game_time,
            ps.round_time_from_freeze_end, ps.player_last_place_name
        FROM _gpps_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
            AND ps.steam_id_64 IS NOT NULL
            AND ps.round_time_from_freeze_end IS NOT NULL
            AND ps.round_time_from_freeze_end_source = 'freeze_end'
            AND TRIM(COALESCE(ps.player_last_place_name, '')) <> ''
            AND EXISTS (
                SELECT 1
                FROM sample_offsets AS so
                WHERE ps.round_time_from_freeze_end
                    BETWEEN CAST(so.sample_offset_seconds AS double) - 2.0
                        AND CAST(so.sample_offset_seconds AS double) + 2.0
            )
    ),
    player_state_candidates AS (
        SELECT
            rt.match_id, rt.map_partition, rt.round_num, rt.match_date,
            rt.sample_offset_seconds, rt.target_round_time_from_freeze_end,
            ps.steam_id_64 AS player_steam_id,
            ps.team_id AS player_team_id, ps.team AS player_side,
            ps.tick, ps.game_time, ps.round_time_from_freeze_end,
            ps.round_time_from_freeze_end - rt.target_round_time_from_freeze_end AS sample_time_delta_seconds,
            CASE
                WHEN ps.round_time_from_freeze_end >= rt.target_round_time_from_freeze_end THEN 'nearest_at_or_after'
                ELSE 'nearest_before'
            END AS sample_selection_method,
            ps.player_last_place_name,
            CASE
                WHEN ps.round_time_from_freeze_end >= rt.target_round_time_from_freeze_end
                    THEN ps.round_time_from_freeze_end - rt.target_round_time_from_freeze_end
                ELSE 1000000.0 + rt.target_round_time_from_freeze_end - ps.round_time_from_freeze_end
            END AS sample_selection_rank
        FROM round_targets AS rt
        INNER JOIN player_states_banded AS ps
            ON rt.match_id = ps.match_id AND rt.map_partition = ps.map_partition AND rt.round_num = ps.round_num
            AND ps.round_time_from_freeze_end BETWEEN rt.target_round_time_from_freeze_end - 2.0
                AND rt.target_round_time_from_freeze_end + 2.0
    ),
    selected_samples AS (
        SELECT
            match_id, map_partition, round_num, match_date,
            sample_offset_seconds, target_round_time_from_freeze_end, player_steam_id,
            arg_min(player_team_id, sample_selection_rank) AS player_team_id,
            arg_min(player_side, sample_selection_rank) AS player_side,
            arg_min(tick, sample_selection_rank) AS sampled_tick,
            arg_min(game_time, sample_selection_rank) AS sampled_game_time,
            arg_min(round_time_from_freeze_end, sample_selection_rank) AS sampled_round_time_from_freeze_end,
            arg_min(sample_time_delta_seconds, sample_selection_rank) AS sample_time_delta_seconds,
            arg_min(sample_selection_method, sample_selection_rank) AS sample_selection_method,
            arg_min(player_last_place_name, sample_selection_rank) AS player_last_place_name
        FROM player_state_candidates
        GROUP BY
            match_id, map_partition, round_num, match_date,
            sample_offset_seconds, target_round_time_from_freeze_end, player_steam_id
    )

    SELECT
        match_id, map_partition, round_num, match_date, player_steam_id, player_team_id,
        player_side, sample_offset_seconds, target_round_time_from_freeze_end,
        sampled_tick, sampled_game_time, sampled_round_time_from_freeze_end,
        sample_time_delta_seconds, sample_selection_method, player_last_place_name
    FROM selected_samples
    WHERE TRIM(COALESCE(player_last_place_name, '')) <> ''
    """

    with registered_refs(con, "_gpps_", _refs):
        arrow_table = con.sql(sql).arrow().read_all()
        print(f"[gold_player_position_samples] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_player_position_samples",
        )

    return arrow_table
