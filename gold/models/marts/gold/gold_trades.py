"""
gold_trades - DuckDB + Delta write
Converted from gold_trades.sql (Trino incremental) to DuckDB Python model.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_TRADES_DELTA_PATH",
        gold_delta_path("gold_trades"),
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
        SELECT match_id, map_partition FROM _gt_rejected_maps_keys
    ),
    base_rounds AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id
        FROM _gt_stg_round_events AS r
        WHERE r.match_date >= DATE '{window_start}' AND r.match_date <= DATE '{window_end}'
          AND NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE r.match_id = rm.match_id AND r.map_partition = rm.map_partition
          )
    ),
    kills_clean AS (
        SELECT
            kills.match_id, kills.map_partition, kills.round_num, kills.tick,
            kills.round_time_from_freeze_end AS kill_round_time_from_freeze_end,
            kills.kill_event_key, kills.killer_steam_id, kills.killer_name,
            kills.killer_team_id, kills.killer_team, kills.killer_clan_name,
            kills.killer_hltv_id,
            kills.victim_steam_id, kills.victim_name, kills.victim_team_id,
            kills.victim_team, kills.victim_clan_name, kills.victim_hltv_id,
            kills.weapon, kills.is_headshot
        FROM _gt_stg_kill_events AS kills
        INNER JOIN base_rounds AS br
            ON kills.match_id = br.match_id AND kills.map_partition = br.map_partition AND kills.round_num = br.round_num
        WHERE kills.is_suicide = false AND kills.is_team_kill = false
            AND UPPER(COALESCE(kills.weapon, '')) <> 'WORLD'
            AND NOT (kills.round_num = 1 AND UPPER(COALESCE(kills.weapon, '')) = 'KNIFE')
    ),
    trade_candidates AS (
        SELECT
            k2.match_id, k2.map_partition, k2.round_num,
            CONCAT('trade:', k2.kill_event_key) AS trade_event_key,
            CONCAT('death:', k1.kill_event_key) AS death_event_key,
            k1.tick AS death_tick,
            k1.kill_round_time_from_freeze_end AS death_round_time_from_freeze_end,
            k1.victim_steam_id AS traded_player_steam_id,
            k1.victim_name AS traded_player_name,
            k1.victim_team_id AS traded_player_team_id,
            k1.victim_team AS traded_player_side_raw,
            k1.victim_clan_name AS traded_player_clan_name,
            k1.victim_hltv_id AS traded_player_hltv_id,
            k1.killer_steam_id AS original_killer_steam_id,
            k1.killer_name AS original_killer_name,
            k1.killer_team_id AS original_killer_team_id,
            k1.killer_team AS original_killer_side_raw,
            k1.killer_clan_name AS original_killer_clan_name,
            k1.killer_hltv_id AS original_killer_hltv_id,
            k2.tick AS trade_kill_tick,
            k2.kill_round_time_from_freeze_end AS trade_kill_round_time_from_freeze_end,
            k2.killer_steam_id AS trade_killer_steam_id,
            k2.killer_name AS trade_killer_name,
            k2.killer_team_id AS trade_killer_team_id,
            k2.killer_team AS trade_killer_side_raw,
            k2.killer_clan_name AS trade_killer_clan_name,
            k2.killer_hltv_id AS trade_killer_hltv_id,
            k2.weapon AS trade_weapon,
            k2.is_headshot AS trade_is_headshot,
            k2.kill_round_time_from_freeze_end - k1.kill_round_time_from_freeze_end AS time_to_trade_seconds
        FROM kills_clean AS k2
        INNER JOIN kills_clean AS k1
            ON k2.match_id = k1.match_id AND k2.map_partition = k1.map_partition AND k2.round_num = k1.round_num
            AND k1.killer_steam_id = k2.victim_steam_id
            AND k1.victim_team = k2.killer_team
            AND k2.tick > k1.tick
            AND k1.kill_round_time_from_freeze_end IS NOT NULL
            AND k2.kill_round_time_from_freeze_end IS NOT NULL
            AND (k2.kill_round_time_from_freeze_end - k1.kill_round_time_from_freeze_end) >= 0.0
            AND (k2.kill_round_time_from_freeze_end - k1.kill_round_time_from_freeze_end) <= 5.0
    ),
    trade_pairs AS (
        SELECT
            match_id, map_partition, round_num, trade_event_key, death_event_key,
            death_tick, death_round_time_from_freeze_end,
            traded_player_steam_id, traded_player_name, traded_player_team_id,
            traded_player_side_raw, traded_player_clan_name, traded_player_hltv_id,
            original_killer_steam_id, original_killer_name, original_killer_team_id,
            original_killer_side_raw, original_killer_clan_name, original_killer_hltv_id,
            trade_kill_tick, trade_kill_round_time_from_freeze_end,
            trade_killer_steam_id, trade_killer_name, trade_killer_team_id,
            trade_killer_side_raw, trade_killer_clan_name, trade_killer_hltv_id,
            trade_weapon, trade_is_headshot, time_to_trade_seconds,
            CASE
                WHEN time_to_trade_seconds <= 1.5 THEN 'instant'
                WHEN time_to_trade_seconds <= 3.0 THEN 'fast'
                ELSE 'late'
            END AS trade_speed_bucket,
            -- death_dedup_rank: keeps one trade-kill per death (dedupes ~0.05% duplicate
            -- silver kill_event rows). Does NOT enforce trade_event_key uniqueness —
            -- a single trade kill can avenge multiple teammate deaths (intentional fan-out).
            -- Grain: (trade_event_key, death_event_key) pair, NOT trade_event_key alone.
            -- See schema_event_objective.yml and the trade-window change ("Trade Window 5s + Bridge").
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, round_num, death_event_key
                ORDER BY trade_kill_tick ASC, trade_event_key ASC
            ) AS death_dedup_rank
        FROM trade_candidates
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
        FROM _gt_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
          AND ps.steam_id_64 IS NOT NULL
        GROUP BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _gt_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so LEFT JOINs below cannot multiply trade-pair rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _gt_dim_team
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        tp.trade_event_key, tp.death_event_key,
        tp.death_tick, tp.death_round_time_from_freeze_end,
        tp.traded_player_steam_id, tp.traded_player_name, tp.traded_player_team_id,
        CASE
            WHEN UPPER(COALESCE(tp.traded_player_side_raw, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(tp.traded_player_side_raw, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS traded_player_side,
        tp.traded_player_clan_name,
        tp.traded_player_hltv_id,
        COALESCE(dpr_tp.canonical_nickname, pi_tp.player_canonical_name, NULL) AS traded_player_canonical_name,
        pi_tp.player_identity_status AS traded_player_identity_status,
        pi_tp.player_team_hltv_id AS traded_player_team_hltv_id,
        COALESCE(dt_tp.canonical_team_name, NULL) AS traded_player_team_canonical_name,
        tp.original_killer_steam_id, tp.original_killer_name, tp.original_killer_team_id,
        CASE
            WHEN UPPER(COALESCE(tp.original_killer_side_raw, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(tp.original_killer_side_raw, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS original_killer_side,
        tp.original_killer_clan_name,
        tp.original_killer_hltv_id,
        COALESCE(dpr_ok.canonical_nickname, pi_ok.player_canonical_name, NULL) AS original_killer_canonical_name,
        pi_ok.player_identity_status AS original_killer_identity_status,
        pi_ok.player_team_hltv_id AS original_killer_team_hltv_id,
        COALESCE(dt_ok.canonical_team_name, NULL) AS original_killer_team_canonical_name,
        tp.trade_kill_tick, tp.trade_kill_round_time_from_freeze_end,
        tp.trade_killer_steam_id, tp.trade_killer_name, tp.trade_killer_team_id,
        CASE
            WHEN UPPER(COALESCE(tp.trade_killer_side_raw, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(tp.trade_killer_side_raw, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS trade_killer_side,
        tp.trade_killer_clan_name,
        tp.trade_killer_hltv_id,
        COALESCE(dpr_tk.canonical_nickname, pi_tk.player_canonical_name, NULL) AS trade_killer_canonical_name,
        pi_tk.player_identity_status AS trade_killer_identity_status,
        pi_tk.player_team_hltv_id AS trade_killer_team_hltv_id,
        COALESCE(dt_tk.canonical_team_name, NULL) AS trade_killer_team_canonical_name,
        tp.trade_weapon, tp.trade_is_headshot,
        tp.time_to_trade_seconds, tp.trade_speed_bucket
    FROM base_rounds AS br
    INNER JOIN trade_pairs AS tp
        ON br.match_id = tp.match_id AND br.map_partition = tp.map_partition AND br.round_num = tp.round_num
    LEFT JOIN dim_players_ref AS dpr_tp
        ON tp.traded_player_hltv_id = dpr_tp.hltv_player_id
    LEFT JOIN dim_players_ref AS dpr_ok
        ON tp.original_killer_hltv_id = dpr_ok.hltv_player_id
    LEFT JOIN dim_players_ref AS dpr_tk
        ON tp.trade_killer_hltv_id = dpr_tk.hltv_player_id
    LEFT JOIN player_identity AS pi_tp
        ON br.match_id = pi_tp.match_id AND br.map_partition = pi_tp.map_partition
        AND br.round_num = pi_tp.round_num AND tp.traded_player_steam_id = pi_tp.player_steam_id
    LEFT JOIN player_identity AS pi_ok
        ON br.match_id = pi_ok.match_id AND br.map_partition = pi_ok.map_partition
        AND br.round_num = pi_ok.round_num AND tp.original_killer_steam_id = pi_ok.player_steam_id
    LEFT JOIN player_identity AS pi_tk
        ON br.match_id = pi_tk.match_id AND br.map_partition = pi_tk.map_partition
        AND br.round_num = pi_tk.round_num AND tp.trade_killer_steam_id = pi_tk.player_steam_id
    LEFT JOIN dim_team_ref AS dt_tp
        ON pi_tp.player_team_hltv_id = dt_tp.hltv_team_id
    LEFT JOIN dim_team_ref AS dt_ok
        ON pi_ok.player_team_hltv_id = dt_ok.hltv_team_id
    LEFT JOIN dim_team_ref AS dt_tk
        ON pi_tk.player_team_hltv_id = dt_tk.hltv_team_id
    WHERE tp.death_dedup_rank = 1
    """

    with registered_refs(con, "_gt_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_trades] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_trades",
        )

    return arrow_table
