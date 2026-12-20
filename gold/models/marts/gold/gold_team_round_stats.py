"""
gold_team_round_stats - DuckDB + Delta write
Converted from gold_team_round_stats.sql (Trino incremental) to DuckDB Python model.
Reads gold_player_round_stats (already a DuckDB Python model) for identity reconstruction.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_TEAM_ROUND_STATS_DELTA_PATH",
        gold_delta_path("gold_team_round_stats"),
    )
    storage_options = get_storage_options()

    _refs = {
        "base_rounds": dbt.ref("gold_team_round_stats_base_rounds"),
        "run_scope": dbt.ref("gold_team_round_stats_run_scope"),
        "stg_freeze_events": dbt.ref("stg_silver_freeze_events"),
        "stg_damage_events": dbt.ref("stg_silver_damage_events"),
        "stg_bomb_plant_events": dbt.ref("stg_silver_bomb_plant_events"),
        "stg_bomb_defuses": dbt.ref("stg_silver_bomb_defuses"),
        "round_capture_status": dbt.ref("gold_team_round_stats_round_capture_status"),
        "exact_team_round_base": dbt.ref("gold_team_round_stats_exact_team_round_base"),
        "team_states_scoped": dbt.ref("gold_team_round_stats_team_states_scoped"),
        "kills_clean": dbt.ref("gold_team_round_stats_kills_clean"),
        "gold_player_round_stats": dbt.ref("gold_player_round_stats"),
        "dim_team": dbt.ref("dim_team"),
    }
    sql = f"""
    WITH base_rounds AS (
        SELECT * FROM _gtrs_base_rounds
    ),
    freeze_events_scoped AS (
        SELECT fe.*
        FROM _gtrs_stg_freeze_events AS fe
        INNER JOIN _gtrs_run_scope AS rs
            ON fe.match_id = rs.match_id AND fe.map_partition = rs.map_partition AND fe.round_num = rs.round_num
        WHERE fe.match_date >= DATE '{window_start}' AND fe.match_date <= DATE '{window_end}'
    ),
    damage_events_scoped AS (
        SELECT de.*
        FROM _gtrs_stg_damage_events AS de
        INNER JOIN _gtrs_run_scope AS rs
            ON de.match_id = rs.match_id AND de.map_partition = rs.map_partition AND de.round_num = rs.round_num
        WHERE de.match_date >= DATE '{window_start}' AND de.match_date <= DATE '{window_end}'
    ),
    bomb_plant_events_scoped AS (
        SELECT bp.*
        FROM _gtrs_stg_bomb_plant_events AS bp
        INNER JOIN _gtrs_run_scope AS rs
            ON bp.match_id = rs.match_id AND bp.map_partition = rs.map_partition AND bp.round_num = rs.round_num
        WHERE bp.match_date >= DATE '{window_start}' AND bp.match_date <= DATE '{window_end}'
    ),
    bomb_defuses_scoped AS (
        SELECT bd.*
        FROM _gtrs_stg_bomb_defuses AS bd
        INNER JOIN _gtrs_run_scope AS rs
            ON bd.match_id = rs.match_id AND bd.map_partition = rs.map_partition AND bd.round_num = rs.round_num
        WHERE bd.match_date >= DATE '{window_start}' AND bd.match_date <= DATE '{window_end}'
    ),
    freeze_end_markers AS (
        SELECT match_id, map_partition, round_num, MIN(tick) AS freeze_end_tick
        FROM freeze_events_scoped
        WHERE old_is_freezetime = true AND new_is_freezetime = false
        GROUP BY match_id, map_partition, round_num
    ),
    round_capture_status AS (
        SELECT * FROM _gtrs_round_capture_status
    ),
    exact_team_round_base AS (
        SELECT * FROM _gtrs_exact_team_round_base
    ),
    team_states_ranked AS (
        SELECT
            match_id, map_partition, round_num, team_id, team, clan_name,
            team_hltv_id, team_canonical_name, team_identity_status,
            money, equipment_value, tick, freeze_end_tick,
            CASE
                WHEN freeze_end_tick IS NOT NULL AND tick >= freeze_end_tick THEN 0
                ELSE 1
            END AS freeze_priority
        FROM (
            SELECT
                ts.match_id, ts.map_partition, ts.round_num,
                ts.team_id, ts.team, ts.clan_name,
                ts.team_hltv_id, ts.team_canonical_name, ts.team_identity_status,
                ts.money, ts.equipment_value, ts.tick,
                fm.freeze_end_tick
            FROM _gtrs_team_states_scoped AS ts
            LEFT JOIN freeze_end_markers AS fm
                ON ts.match_id = fm.match_id AND ts.map_partition = fm.map_partition AND ts.round_num = fm.round_num
        ) AS states
    ),
    captured_team_states_windowed AS (
        SELECT
            ts.match_id, ts.map_partition, ts.round_num,
            ts.team_id, ts.team, ts.clan_name,
            ts.team_hltv_id, ts.team_canonical_name, ts.team_identity_status,
            ts.money, ts.equipment_value, ts.tick,
            ROW_NUMBER() OVER (
                PARTITION BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id
                ORDER BY ts.tick ASC
            ) AS rn_start
        FROM _gtrs_team_states_scoped AS ts
        INNER JOIN round_capture_status AS rcs
            ON ts.match_id = rcs.match_id AND ts.map_partition = rcs.map_partition
            AND ts.round_num = rcs.round_num AND rcs.has_team_event_states = true
    ),
    captured_fallback_team_round_base AS (
        SELECT
            ts.match_id, ts.map_partition, ts.round_num,
            ts.team_id, ts.team, ts.clan_name,
            ts.team_hltv_id, ts.team_canonical_name, ts.team_identity_status,
            ts.money AS start_money, ts.equipment_value AS start_equipment_value,
            rcs.event_state_capture_status,
            'team_states.sampled_round_start' AS start_state_source,
            CAST(NULL AS varchar) AS start_state_event_id,
            ts.tick AS start_state_tick,
            CAST(0 AS bigint) AS start_state_tick_delta
        FROM captured_team_states_windowed AS ts
        INNER JOIN round_capture_status AS rcs
            ON ts.match_id = rcs.match_id AND ts.map_partition = rcs.map_partition AND ts.round_num = rcs.round_num
        WHERE ts.rn_start = 1
    ),
    unavailable_team_states_windowed AS (
        SELECT
            match_id, map_partition, round_num, team_id, team, clan_name,
            team_hltv_id, team_canonical_name, team_identity_status,
            money, equipment_value, tick, freeze_end_tick,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, round_num, team_id
                ORDER BY freeze_priority ASC, tick ASC
            ) AS rn_start
        FROM team_states_ranked
    ),
    unavailable_fallback_team_round_base AS (
        SELECT
            ts.match_id, ts.map_partition, ts.round_num,
            ts.team_id, ts.team, ts.clan_name,
            ts.team_hltv_id, ts.team_canonical_name, ts.team_identity_status,
            ts.money AS start_money, ts.equipment_value AS start_equipment_value,
            rcs.event_state_capture_status,
            'team_states.sampled_freeze_end' AS start_state_source,
            CAST(NULL AS varchar) AS start_state_event_id,
            ts.tick AS start_state_tick,
            CASE
                WHEN ts.freeze_end_tick IS NULL THEN CAST(0 AS bigint)
                ELSE CAST(ts.tick - ts.freeze_end_tick AS bigint)
            END AS start_state_tick_delta
        FROM unavailable_team_states_windowed AS ts
        INNER JOIN round_capture_status AS rcs
            ON ts.match_id = rcs.match_id AND ts.map_partition = rcs.map_partition
            AND ts.round_num = rcs.round_num AND rcs.has_team_event_states = false
        WHERE ts.rn_start = 1
    ),
    team_round_base AS (
        SELECT match_id, map_partition, round_num, team_id, team, clan_name,
            team_hltv_id, team_canonical_name, team_identity_status,
            start_money, start_equipment_value, event_state_capture_status,
            start_state_source, start_state_event_id, start_state_tick, start_state_tick_delta
        FROM exact_team_round_base

        UNION ALL

        SELECT fb.match_id, fb.map_partition, fb.round_num, fb.team_id, fb.team, fb.clan_name,
            fb.team_hltv_id, fb.team_canonical_name, fb.team_identity_status,
            fb.start_money, fb.start_equipment_value, fb.event_state_capture_status,
            fb.start_state_source, fb.start_state_event_id, fb.start_state_tick, fb.start_state_tick_delta
        FROM captured_fallback_team_round_base AS fb
        LEFT JOIN exact_team_round_base AS etrb
            ON fb.match_id = etrb.match_id AND fb.map_partition = etrb.map_partition
            AND fb.round_num = etrb.round_num AND fb.team_id = etrb.team_id
        WHERE etrb.match_id IS NULL

        UNION ALL

        SELECT match_id, map_partition, round_num, team_id, team, clan_name,
            team_hltv_id, team_canonical_name, team_identity_status,
            start_money, start_equipment_value, event_state_capture_status,
            start_state_source, start_state_event_id, start_state_tick, start_state_tick_delta
        FROM unavailable_fallback_team_round_base
    ),
    kills_clean AS (
        SELECT * FROM _gtrs_kills_clean
    ),
    kill_counts AS (
        SELECT match_id, map_partition, round_num, killer_team_id AS team_id, CAST(COUNT(*) AS BIGINT) AS kills
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, killer_team_id
    ),
    death_counts AS (
        SELECT match_id, map_partition, round_num, victim_team_id AS team_id, CAST(COUNT(*) AS BIGINT) AS deaths
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, victim_team_id
    ),
    opening_kill AS (
        SELECT match_id, map_partition, round_num, killer_team_id AS opening_kill_team_id
        FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, round_num
                ORDER BY tick ASC, kill_event_key
            ) AS rn
            FROM kills_clean
        ) AS ranked
        WHERE rn = 1
    ),
    trade_kills AS (
        SELECT
            k2.match_id, k2.map_partition, k2.round_num,
            k2.killer_team_id AS team_id,
            CAST(COUNT(DISTINCT k2.kill_event_key) AS BIGINT) AS trade_kills
        FROM kills_clean AS k1
        INNER JOIN kills_clean AS k2
            ON k1.match_id = k2.match_id AND k1.map_partition = k2.map_partition AND k1.round_num = k2.round_num
            AND k2.killer_team = k1.victim_team
            AND k2.victim_steam_id = k1.killer_steam_id
            AND k2.tick > k1.tick
            AND k1.kill_round_time_from_freeze_end IS NOT NULL
            AND k2.kill_round_time_from_freeze_end IS NOT NULL
            AND (k2.kill_round_time_from_freeze_end - k1.kill_round_time_from_freeze_end) >= 0.0
            AND (k2.kill_round_time_from_freeze_end - k1.kill_round_time_from_freeze_end) <= 15.0
        GROUP BY k2.match_id, k2.map_partition, k2.round_num, k2.killer_team_id
    ),
    damage_by_team AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.attacker_team_id AS team_id,
            CAST(SUM(de.health_damage) AS BIGINT) AS damage_dealt,
            CAST(SUM(CASE WHEN de.is_team_damage THEN de.health_damage ELSE 0 END) AS BIGINT) AS team_damage
        FROM damage_events_scoped AS de
        GROUP BY de.match_id, de.map_partition, de.round_num, de.attacker_team_id
    ),
    plants_by_team AS (
        SELECT bp.match_id, bp.map_partition, bp.round_num, bp.actor_team AS team, CAST(COUNT(*) AS BIGINT) AS plants
        FROM bomb_plant_events_scoped AS bp
        WHERE bp.plant_event_status = 'planted'
        GROUP BY bp.match_id, bp.map_partition, bp.round_num, bp.actor_team
    ),
    defuses_by_team AS (
        SELECT
            bd.match_id, bd.map_partition, bd.round_num, bd.actor_team AS team,
            CAST(COUNT(DISTINCT CONCAT_WS('|',
                CAST(bd.match_id AS varchar), CAST(bd.map_partition AS varchar),
                CAST(bd.round_num AS varchar), CAST(bd.defuse_start_tick AS varchar),
                COALESCE(CAST(bd.actor_steam_id AS varchar), 'unknown_actor'),
                COALESCE(CAST(bd.actor_team_id AS varchar), 'unknown_team_id'),
                COALESCE(CAST(bd.actor_team AS varchar), 'unknown_team')
            )) AS BIGINT) AS defuse_attempts,
            CAST(SUM(CASE WHEN bd.defuse_status = 'defused' THEN 1 ELSE 0 END) AS BIGINT) AS successful_defuses
        FROM bomb_defuses_scoped AS bd
        GROUP BY bd.match_id, bd.map_partition, bd.round_num, bd.actor_team
    ),
    player_team_identity_counts AS (
        SELECT
            match_id, map_partition, round_num,
            player_team_id AS team_id,
            player_team_hltv_id AS team_hltv_id,
            COUNT(*) AS cnt
        FROM _gtrs_gold_player_round_stats
        WHERE player_team_hltv_id IS NOT NULL
        GROUP BY match_id, map_partition, round_num, player_team_id, player_team_hltv_id
    ),
    player_team_identity AS (
        SELECT match_id, map_partition, round_num, team_id, team_hltv_id
        FROM (
            SELECT match_id, map_partition, round_num, team_id, team_hltv_id,
                ROW_NUMBER() OVER (
                    PARTITION BY match_id, map_partition, round_num, team_id
                    ORDER BY cnt DESC, team_hltv_id
                ) AS rn
            FROM player_team_identity_counts
        ) AS ranked
        WHERE rn = 1
    ),
    dim_team_ref AS (
        SELECT hltv_team_id, canonical_team_name
        FROM _gtrs_dim_team
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        trb.team_id, trb.team AS team_side,
        trb.clan_name, trb.clan_name AS team_clan_name,
        COALESCE(trb.team_hltv_id, pti.team_hltv_id) AS team_hltv_id,
        COALESCE(
            dt.canonical_team_name,
            CASE
                WHEN COALESCE(trb.team_hltv_id, pti.team_hltv_id) = br.team1_hltv_id THEN br.team1_name
                WHEN COALESCE(trb.team_hltv_id, pti.team_hltv_id) = br.team2_hltv_id THEN br.team2_name
            END,
            trb.team_canonical_name
        ) AS team_canonical_name,
        CASE
            WHEN trb.team_hltv_id IS NOT NULL THEN trb.team_identity_status
            WHEN pti.team_hltv_id IS NOT NULL THEN 'reconstructed_from_player_rounds'
            ELSE trb.team_identity_status
        END AS team_identity_status,
        trb.event_state_capture_status,
        trb.start_state_source, trb.start_state_event_id,
        trb.start_state_tick, trb.start_state_tick_delta,
        trb.start_money, trb.start_equipment_value,
        COALESCE(kc.kills, 0) AS kills,
        COALESCE(dc.deaths, 0) AS deaths,
        COALESCE(tk.trade_kills, 0) AS trade_kills,
        COALESCE(db.damage_dealt, 0) AS damage_dealt,
        COALESCE(db.team_damage, 0) AS team_damage,
        COALESCE(pb.plants, 0) AS plants,
        COALESCE(df.defuse_attempts, 0) AS defuse_attempts,
        COALESCE(df.successful_defuses, 0) AS successful_defuses,
        br.winner_team_id,
        CASE WHEN br.winner_team_id = trb.team_id THEN 1 ELSE 0 END AS round_won,
        br.round_end_reason_name,
        br.objective,
        br.ct_score, br.t_score,
        ok.opening_kill_team_id,
        CASE WHEN ok.opening_kill_team_id = trb.team_id THEN 1 ELSE 0 END AS opening_kill_for_team,
        CASE
            WHEN trb.start_equipment_value < 10000 THEN 'eco'
            WHEN trb.start_equipment_value < 20000 THEN 'force'
            ELSE 'full'
        END AS buy_type
    FROM team_round_base AS trb
    INNER JOIN base_rounds AS br
        ON trb.match_id = br.match_id AND trb.map_partition = br.map_partition AND trb.round_num = br.round_num
    LEFT JOIN kill_counts AS kc
        ON trb.match_id = kc.match_id AND trb.map_partition = kc.map_partition
        AND trb.round_num = kc.round_num AND trb.team_id = kc.team_id
    LEFT JOIN death_counts AS dc
        ON trb.match_id = dc.match_id AND trb.map_partition = dc.map_partition
        AND trb.round_num = dc.round_num AND trb.team_id = dc.team_id
    LEFT JOIN trade_kills AS tk
        ON trb.match_id = tk.match_id AND trb.map_partition = tk.map_partition
        AND trb.round_num = tk.round_num AND trb.team_id = tk.team_id
    LEFT JOIN damage_by_team AS db
        ON trb.match_id = db.match_id AND trb.map_partition = db.map_partition
        AND trb.round_num = db.round_num AND trb.team_id = db.team_id
    LEFT JOIN plants_by_team AS pb
        ON trb.match_id = pb.match_id AND trb.map_partition = pb.map_partition
        AND trb.round_num = pb.round_num AND trb.team = pb.team
    LEFT JOIN defuses_by_team AS df
        ON trb.match_id = df.match_id AND trb.map_partition = df.map_partition
        AND trb.round_num = df.round_num AND trb.team = df.team
    LEFT JOIN opening_kill AS ok
        ON trb.match_id = ok.match_id AND trb.map_partition = ok.map_partition AND trb.round_num = ok.round_num
    LEFT JOIN player_team_identity AS pti
        ON trb.match_id = pti.match_id AND trb.map_partition = pti.map_partition
        AND trb.round_num = pti.round_num AND trb.team_id = pti.team_id
    LEFT JOIN dim_team_ref AS dt
        ON COALESCE(trb.team_hltv_id, pti.team_hltv_id) = CAST(dt.hltv_team_id AS bigint)
    """

    with registered_refs(con, "_gtrs_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_team_round_stats] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_team_round_stats",
        )

    return arrow_table
