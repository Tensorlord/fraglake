"""
gold_clutch_events - DuckDB + Delta write
=================================================================
Converted from gold_clutch_events.sql (Trino incremental) to DuckDB Python model.
SQL logic preserved exactly; Trino dialect replaced with DuckDB equivalents.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_CLUTCH_EVENTS_DELTA_PATH",
        gold_delta_path("gold_clutch_events"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_kill_events": dbt.ref("stg_silver_kill_events"),
        "base_rounds": dbt.ref("gold_clutch_events_base_rounds"),
        "roster": dbt.ref("gold_clutch_events_roster"),
        "stg_player_states": dbt.ref("stg_silver_player_states"),
        "dim_players": dbt.ref("dim_players"),
        "dim_team": dbt.ref("dim_team"),
    }
    sql = f"""
    WITH kills_clean AS (
        SELECT
            ke.match_id,
            ke.map_partition,
            ke.round_num,
            ke.tick,
            ke.game_time,
            ke.round_time_from_freeze_end AS kill_round_time_from_freeze_end,
            ke.kill_event_key,
            ke.killer_steam_id,
            ke.killer_name,
            ke.killer_team_id,
            ke.killer_team,
            ke.killer_clan_name,
            ke.victim_steam_id,
            ke.victim_name,
            ke.victim_team_id,
            ke.victim_team,
            ke.victim_clan_name
        FROM _gce_stg_kill_events AS ke
        INNER JOIN _gce_base_rounds AS br
            ON ke.match_id = br.match_id
            AND ke.map_partition = br.map_partition
            AND ke.round_num = br.round_num
        WHERE ke.tick IS NOT NULL
            AND ke.victim_steam_id IS NOT NULL
            AND ke.victim_team_id IN (2, 3)
            AND COALESCE(ke.is_suicide, false) = false
            AND COALESCE(ke.is_team_kill, false) = false
            AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
            AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')
    ),
    ordered_kills AS (
        SELECT
            kc.*,
            ROW_NUMBER() OVER (
                PARTITION BY kc.match_id, kc.map_partition, kc.round_num
                ORDER BY
                    kc.tick,
                    kc.kill_event_key,
                    COALESCE(CAST(kc.killer_steam_id AS varchar), ''),
                    COALESCE(CAST(kc.victim_steam_id AS varchar), '')
            ) AS event_idx
        FROM kills_clean AS kc
    ),
    running_deaths AS (
        SELECT
            ok.*,
            SUM(CASE WHEN ok.victim_team_id = 2 THEN 1 ELSE 0 END) OVER (
                PARTITION BY ok.match_id, ok.map_partition, ok.round_num
                ORDER BY ok.event_idx
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS t_deaths,
            SUM(CASE WHEN ok.victim_team_id = 3 THEN 1 ELSE 0 END) OVER (
                PARTITION BY ok.match_id, ok.map_partition, ok.round_num
                ORDER BY ok.event_idx
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS ct_deaths
        FROM ordered_kills AS ok
    ),
    deaths_with_prev AS (
        SELECT
            rd.*,
            LAG(rd.t_deaths, 1, 0) OVER (
                PARTITION BY rd.match_id, rd.map_partition, rd.round_num
                ORDER BY rd.event_idx
            ) AS prev_t_deaths,
            LAG(rd.ct_deaths, 1, 0) OVER (
                PARTITION BY rd.match_id, rd.map_partition, rd.round_num
                ORDER BY rd.event_idx
            ) AS prev_ct_deaths
        FROM running_deaths AS rd
    ),
    clutch_starts AS (
        SELECT
            d.match_id,
            d.map_partition,
            d.round_num,
            d.tick AS clutch_start_tick,
            d.game_time AS clutch_start_game_time,
            d.kill_round_time_from_freeze_end AS clutch_start_round_time_from_freeze_end,
            d.event_idx,
            2 AS clutch_team_id,
            'T' AS clutch_team_side,
            CAST(CASE WHEN (5 - d.ct_deaths) < 1 THEN 1 ELSE (5 - d.ct_deaths) END AS BIGINT) AS opp_alive_at_start
        FROM deaths_with_prev AS d
        WHERE d.t_deaths = 4
            AND d.prev_t_deaths < 4

        UNION ALL

        SELECT
            d.match_id,
            d.map_partition,
            d.round_num,
            d.tick AS clutch_start_tick,
            d.game_time AS clutch_start_game_time,
            d.kill_round_time_from_freeze_end AS clutch_start_round_time_from_freeze_end,
            d.event_idx,
            3 AS clutch_team_id,
            'CT' AS clutch_team_side,
            CAST(CASE WHEN (5 - d.t_deaths) < 1 THEN 1 ELSE (5 - d.t_deaths) END AS BIGINT) AS opp_alive_at_start
        FROM deaths_with_prev AS d
        WHERE d.ct_deaths = 4
            AND d.prev_ct_deaths < 4
    ),
    team_deaths_by_event AS (
        SELECT
            cs.match_id,
            cs.map_partition,
            cs.round_num,
            cs.clutch_team_id,
            cs.event_idx,
            ok.victim_steam_id AS player_steam_id
        FROM clutch_starts AS cs
        INNER JOIN ordered_kills AS ok
            ON cs.match_id = ok.match_id
            AND cs.map_partition = ok.map_partition
            AND cs.round_num = ok.round_num
            AND ok.victim_team_id = cs.clutch_team_id
            AND ok.event_idx <= cs.event_idx
        GROUP BY cs.match_id, cs.map_partition, cs.round_num, cs.clutch_team_id, cs.event_idx, ok.victim_steam_id
    ),
    alive_candidates AS (
        SELECT
            cs.match_id,
            cs.map_partition,
            cs.round_num,
            cs.clutch_team_id,
            cs.clutch_team_side,
            cs.clutch_start_tick,
            cs.clutch_start_game_time,
            cs.clutch_start_round_time_from_freeze_end,
            cs.event_idx,
            cs.opp_alive_at_start,
            rpr.player_steam_id,
            rpr.player_name,
            rpr.player_hltv_id,
            rpr.team_id AS player_team_id,
            rpr.team AS player_team,
            rpr.clan_name,
            ROW_NUMBER() OVER (
                PARTITION BY cs.match_id, cs.map_partition, cs.round_num, cs.clutch_team_id, cs.event_idx
                ORDER BY rpr.player_steam_id
            ) AS alive_candidate_rank,
            COUNT(*) OVER (
                PARTITION BY cs.match_id, cs.map_partition, cs.round_num, cs.clutch_team_id, cs.event_idx
            ) AS alive_candidate_count
        FROM clutch_starts AS cs
        INNER JOIN _gce_roster AS rpr
            ON cs.match_id = rpr.match_id
            AND cs.map_partition = rpr.map_partition
            AND cs.round_num = rpr.round_num
            AND rpr.team_id = cs.clutch_team_id
        WHERE NOT EXISTS (
            SELECT 1
            FROM team_deaths_by_event AS tde
            WHERE cs.match_id = tde.match_id
                AND cs.map_partition = tde.map_partition
                AND cs.round_num = tde.round_num
                AND cs.clutch_team_id = tde.clutch_team_id
                AND cs.event_idx = tde.event_idx
                AND rpr.player_steam_id = tde.player_steam_id
        )
    ),
    resolved_alive_candidate AS (
        SELECT
            match_id, map_partition, round_num, clutch_team_id, clutch_team_side,
            clutch_start_tick, clutch_start_game_time, clutch_start_round_time_from_freeze_end,
            event_idx, opp_alive_at_start, player_steam_id, player_name, player_hltv_id,
            player_team_id, player_team, clan_name, alive_candidate_count
        FROM alive_candidates
        WHERE alive_candidate_rank = 1
    ),
    team_default_candidates AS (
        SELECT
            rpr.match_id, rpr.map_partition, rpr.round_num, rpr.team_id, rpr.team,
            rpr.player_steam_id, rpr.player_name, rpr.player_hltv_id, rpr.clan_name,
            ROW_NUMBER() OVER (
                PARTITION BY rpr.match_id, rpr.map_partition, rpr.round_num, rpr.team_id
                ORDER BY rpr.player_steam_id
            ) AS team_default_rank
        FROM _gce_roster AS rpr
    ),
    team_defaults AS (
        SELECT match_id, map_partition, round_num, team_id, team,
               player_steam_id, player_name, player_hltv_id, clan_name
        FROM team_default_candidates
        WHERE team_default_rank = 1
    ),
    player_team_identity AS (
        -- Identity-resolved per-(round, player) team hltv id: silver
        -- player_states carries the resolved player_team_hltv_id; the event-chain
        -- roster sources (kill/economy/damage/flash) do not. Window-scoped so the
        -- view predicate pushes down to the partitioned silver source.
        SELECT
            ps.match_id,
            ps.map_partition,
            ps.round_num,
            ps.steam_id_64 AS player_steam_id,
            MAX(ps.player_team_hltv_id) AS player_team_hltv_id
        FROM _gce_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
          AND ps.player_team_hltv_id IS NOT NULL
        GROUP BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64
    ),
    player_identity AS (
        -- Identity-resolved per-(round, player) canonical name + status:
        -- silver player_states carries the resolver output; the event-chain roster
        -- sources do not. Window-scoped so the view predicate pushes down to the
        -- partitioned silver source. Keyed on steam id, mirroring the
        -- gold_player_round_stats player_identity_scoped pattern.
        SELECT
            ps.match_id,
            ps.map_partition,
            ps.round_num,
            ps.steam_id_64 AS player_steam_id,
            MAX(ps.player_canonical_name) AS player_canonical_name,
            MAX(ps.player_identity_status) AS player_identity_status
        FROM _gce_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
          AND ps.steam_id_64 IS NOT NULL
        GROUP BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _gce_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so the LEFT JOIN below cannot multiply clutch rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _gce_dim_team
    ),
    clutch_events_resolved AS (
        SELECT
            cs.match_id, cs.map_partition, cs.round_num,
            cs.clutch_start_tick, cs.clutch_start_game_time,
            cs.clutch_start_round_time_from_freeze_end,
            cs.event_idx, cs.clutch_team_id, cs.clutch_team_side, cs.opp_alive_at_start,
            COALESCE(rac.player_steam_id, td.player_steam_id) AS player_steam_id,
            COALESCE(rac.player_name, td.player_name) AS player_name,
            COALESCE(rac.player_hltv_id, td.player_hltv_id) AS player_hltv_id,
            COALESCE(rac.player_team_id, td.team_id, cs.clutch_team_id) AS player_team_id,
            COALESCE(rac.player_team, td.team, cs.clutch_team_side) AS player_team,
            COALESCE(rac.clan_name, td.clan_name) AS clan_name,
            CASE WHEN COALESCE(rac.alive_candidate_count, 0) = 1 THEN 1 ELSE 0 END AS clutcher_player_resolved
        FROM clutch_starts AS cs
        LEFT JOIN resolved_alive_candidate AS rac
            ON cs.match_id = rac.match_id AND cs.map_partition = rac.map_partition
            AND cs.round_num = rac.round_num AND cs.clutch_team_id = rac.clutch_team_id
            AND cs.event_idx = rac.event_idx
        LEFT JOIN team_defaults AS td
            ON cs.match_id = td.match_id AND cs.map_partition = td.map_partition
            AND cs.round_num = td.round_num AND cs.clutch_team_id = td.team_id
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        cer.player_steam_id, cer.player_name, cer.player_hltv_id,
        COALESCE(dpr.canonical_nickname, pi.player_canonical_name, NULL) AS player_canonical_name,
        pi.player_identity_status,
        pti.player_team_hltv_id,
        COALESCE(dt.canonical_team_name, NULL) AS team_canonical_name,
        cer.player_team_id, cer.player_team AS player_side,
        cer.clutch_team_side, cer.clan_name, cer.clan_name AS player_clan_name,
        ROW_NUMBER() OVER (
            PARTITION BY cer.match_id, cer.map_partition, cer.round_num
            ORDER BY cer.clutch_start_tick, cer.event_idx, cer.clutch_team_id
        ) AS clutch_stage_number,
        cer.clutch_start_tick, cer.clutch_start_game_time,
        cer.clutch_start_round_time_from_freeze_end,
        cer.opp_alive_at_start AS opponents_alive,
        CONCAT('1v', CAST(cer.opp_alive_at_start AS varchar)) AS clutch_state_label,
        CASE WHEN cer.clutch_team_id = 2 THEN 3 WHEN cer.clutch_team_id = 3 THEN 2 ELSE NULL END AS opponent_team_id,
        CASE WHEN cer.clutch_team_id = 2 THEN 'CT' WHEN cer.clutch_team_id = 3 THEN 'T' ELSE 'Unknown' END AS opponent_side,
        br.winner_team_id, br.round_end_reason_name,
        CASE
            WHEN br.winner_team_id = cer.clutch_team_id THEN 1
            WHEN br.winner_team_id IS NULL AND UPPER(COALESCE(br.winner_team, '')) = cer.clutch_team_side THEN 1
            ELSE 0
        END AS clutch_win,
        cer.clutcher_player_resolved
    FROM clutch_events_resolved AS cer
    INNER JOIN _gce_base_rounds AS br
        ON cer.match_id = br.match_id
        AND cer.map_partition = br.map_partition
        AND cer.round_num = br.round_num
    LEFT JOIN player_team_identity AS pti
        ON cer.match_id = pti.match_id
        AND cer.map_partition = pti.map_partition
        AND cer.round_num = pti.round_num
        AND cer.player_steam_id = pti.player_steam_id
    LEFT JOIN player_identity AS pi
        ON cer.match_id = pi.match_id
        AND cer.map_partition = pi.map_partition
        AND cer.round_num = pi.round_num
        AND cer.player_steam_id = pi.player_steam_id
    LEFT JOIN dim_players_ref AS dpr
        ON cer.player_hltv_id = dpr.hltv_player_id
    LEFT JOIN dim_team_ref AS dt
        ON pti.player_team_hltv_id = dt.hltv_team_id
    WHERE cer.player_steam_id IS NOT NULL
        AND br.match_date >= DATE '{window_start}'
        AND br.match_date <= DATE '{window_end}'
    """

    with registered_refs(con, "_gce_", _refs):
        result_rel = con.sql(sql)
        arrow_table = relation_to_arrow(result_rel)
        row_count = arrow_table.num_rows
        print(f"[gold_clutch_events] Window {window_start}..{window_end}: {row_count} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table,
            delta_path=delta_path,
            replace_predicate=replace_predicate,
            storage_options=storage_options,
            model_name="gold_clutch_events",
        )

    return arrow_table
