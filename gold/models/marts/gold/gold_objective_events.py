"""
gold_objective_events - DuckDB + Delta write
Converted from gold_objective_events.sql (Trino incremental) to DuckDB Python model.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "GOLD_OBJECTIVE_EVENTS_DELTA_PATH",
        gold_delta_path("gold_objective_events"),
    )
    storage_options = get_storage_options()

    _refs = {
        "stg_round_events": dbt.ref("stg_silver_round_events"),
        "stg_bomb_plant_events": dbt.ref("stg_silver_bomb_plant_events"),
        "stg_bomb_defuses": dbt.ref("stg_silver_bomb_defuses"),
        "rejected_maps_keys": dbt.ref("gold_rejected_maps_keys"),
        "dim_players": dbt.ref("dim_players"),
        "stg_player_states": dbt.ref("stg_silver_player_states"),
        "dim_team": dbt.ref("dim_team"),
    }
    sql = f"""
    WITH rejected_maps AS (
        SELECT match_id, map_partition FROM _goe_rejected_maps_keys
    ),
    base_rounds AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id, round_end_reason_name
        FROM _goe_stg_round_events AS r
        WHERE r.match_date >= DATE '{window_start}' AND r.match_date <= DATE '{window_end}'
          AND NOT EXISTS (
            SELECT 1 FROM rejected_maps AS rm
            WHERE r.match_id = rm.match_id AND r.map_partition = rm.map_partition
          )
    ),
    plant_events_scoped AS (
        SELECT
            bpe.match_id, bpe.map_partition, bpe.round_num, bpe.event_type,
            bpe.tick, bpe.game_time, bpe.round_time_from_freeze_end,
            bpe.actor_steam_id, bpe.actor_name, bpe.actor_clan_name, bpe.actor_team,
            bpe.actor_team_id, bpe.actor_hltv_id, bpe.plant_event_status, bpe.bomb_plant_start_tick,
            bpe.bomb_plant_end_tick, bpe.terminal_bomb_site
        FROM _goe_stg_bomb_plant_events AS bpe
        INNER JOIN base_rounds AS br
            ON bpe.match_id = br.match_id AND bpe.map_partition = br.map_partition AND bpe.round_num = br.round_num
    ),
    defuse_events_scoped AS (
        SELECT
            bd.match_id, bd.map_partition, bd.round_num, bd.event_type,
            bd.tick, bd.game_time, bd.round_time_from_freeze_end,
            bd.actor_steam_id, bd.actor_name, bd.actor_clan_name, bd.actor_team,
            bd.actor_team_id, bd.actor_hltv_id, bd.defuse_status, bd.defuse_start_tick,
            bd.defuse_end_tick, bd.terminal_bomb_site
        FROM _goe_stg_bomb_defuses AS bd
        INNER JOIN base_rounds AS br
            ON bd.match_id = br.match_id AND bd.map_partition = br.map_partition AND bd.round_num = br.round_num
    ),
    plant_attempts AS (
        SELECT
            bpe.match_id, bpe.map_partition, bpe.round_num,
            CAST(COUNT(DISTINCT CONCAT_WS(
                '|',
                CAST(bpe.match_id AS varchar), CAST(bpe.map_partition AS varchar),
                CAST(bpe.round_num AS varchar), CAST(bpe.bomb_plant_start_tick AS varchar),
                COALESCE(CAST(bpe.actor_steam_id AS varchar), 'unknown_actor'),
                COALESCE(CAST(bpe.actor_team_id AS varchar), 'unknown_team_id'),
                COALESCE(CAST(bpe.actor_team AS varchar), 'unknown_team')
            )) AS BIGINT) AS plant_attempts,
            MIN(bpe.bomb_plant_start_tick) AS plant_start_tick,
            MAX(bpe.bomb_plant_end_tick) AS plant_end_tick,
            MAX(CASE WHEN UPPER(COALESCE(bpe.actor_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN bpe.actor_clan_name END) AS planting_clan_name_from_attempt,
            MAX(CASE WHEN UPPER(COALESCE(bpe.actor_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN bpe.actor_hltv_id END) AS planting_actor_hltv_id_from_attempt,
            MAX(CASE WHEN UPPER(COALESCE(bpe.actor_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN bpe.actor_steam_id END) AS planting_actor_steam_id_from_attempt
        FROM plant_events_scoped AS bpe
        GROUP BY bpe.match_id, bpe.map_partition, bpe.round_num
    ),
    plants AS (
        SELECT
            bp.match_id, bp.map_partition, bp.round_num,
            CAST(COUNT(*) AS BIGINT) AS successful_plants,
            COALESCE(MAX(bp.terminal_bomb_site), 'UNKNOWN') AS bomb_site,
            MAX(CASE WHEN UPPER(COALESCE(bp.actor_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN bp.actor_clan_name END) AS planting_clan_name,
            MAX(CASE WHEN UPPER(COALESCE(bp.actor_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN bp.actor_hltv_id END) AS planting_actor_hltv_id,
            MAX(CASE WHEN UPPER(COALESCE(bp.actor_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN bp.actor_steam_id END) AS planting_actor_steam_id,
            MIN(bp.round_time_from_freeze_end) AS successful_plant_round_time_from_freeze_end
        FROM plant_events_scoped AS bp
        WHERE bp.event_type = 'plant'
        GROUP BY bp.match_id, bp.map_partition, bp.round_num
    ),
    defuses AS (
        SELECT
            bd.match_id, bd.map_partition, bd.round_num,
            CAST(COUNT(DISTINCT CONCAT_WS(
                '|',
                CAST(bd.match_id AS varchar), CAST(bd.map_partition AS varchar),
                CAST(bd.round_num AS varchar), CAST(bd.defuse_start_tick AS varchar),
                COALESCE(CAST(bd.actor_steam_id AS varchar), 'unknown_actor'),
                COALESCE(CAST(bd.actor_team_id AS varchar), 'unknown_team_id'),
                COALESCE(CAST(bd.actor_team AS varchar), 'unknown_team')
            )) AS BIGINT) AS defuse_attempts,
            CAST(SUM(CASE WHEN bd.event_type = 'defuse' THEN 1 ELSE 0 END) AS BIGINT) AS successful_defuses,
            MIN(bd.defuse_start_tick) AS defuse_start_tick,
            MAX(bd.defuse_end_tick) AS defuse_end_tick,
            MAX(CASE WHEN bd.event_type = 'defuse' THEN bd.actor_clan_name END) AS successful_defusing_clan_name,
            MAX(bd.actor_clan_name) AS any_defusing_clan_name,
            MAX(CASE WHEN bd.event_type = 'defuse' THEN bd.actor_hltv_id END) AS successful_defusing_actor_hltv_id,
            MAX(bd.actor_hltv_id) AS any_defusing_actor_hltv_id,
            MAX(CASE WHEN bd.event_type = 'defuse' THEN bd.actor_steam_id END) AS successful_defusing_actor_steam_id,
            MAX(bd.actor_steam_id) AS any_defusing_actor_steam_id,
            MIN(CASE WHEN bd.event_type = 'defuse' THEN bd.round_time_from_freeze_end END) AS successful_defuse_round_time_from_freeze_end,
            MAX(CASE WHEN bd.event_type = 'defuse' THEN COALESCE(bd.terminal_bomb_site, 'UNKNOWN') ELSE NULL END) AS successful_defuse_bomb_site
        FROM defuse_events_scoped AS bd
        GROUP BY bd.match_id, bd.map_partition, bd.round_num
    ),
    player_identity AS (
        -- Identity-resolved per-(round, player) canonical name + status:
        -- silver player_states carries the resolver output; the bomb staging chains
        -- do not. Window-scoped so the view predicate pushes down to the partitioned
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
        FROM _goe_stg_player_states AS ps
        WHERE ps.match_date >= DATE '{window_start}' AND ps.match_date <= DATE '{window_end}'
          AND ps.steam_id_64 IS NOT NULL
        GROUP BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _goe_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so LEFT JOINs below cannot multiply objective rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _goe_dim_team
    )

    SELECT
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        COALESCE(pa.plant_attempts, 0) AS plant_attempts,
        COALESCE(p.successful_plants, 0) AS successful_plants,
        COALESCE(p.bomb_site, d.successful_defuse_bomb_site) AS bomb_site,
        COALESCE(p.planting_clan_name, pa.planting_clan_name_from_attempt) AS planting_clan_name,
        COALESCE(p.planting_actor_hltv_id, pa.planting_actor_hltv_id_from_attempt) AS planting_actor_hltv_id,
        COALESCE(dpr_p.canonical_nickname, pi_p.player_canonical_name, NULL) AS planting_actor_canonical_name,
        pi_p.player_identity_status AS planting_actor_identity_status,
        pi_p.player_team_hltv_id AS planting_actor_team_hltv_id,
        COALESCE(dt_p.canonical_team_name, NULL) AS planting_actor_team_canonical_name,
        pa.plant_start_tick, pa.plant_end_tick,
        p.successful_plant_round_time_from_freeze_end,
        COALESCE(d.defuse_attempts, 0) AS defuse_attempts,
        COALESCE(d.successful_defuses, 0) AS successful_defuses,
        COALESCE(d.successful_defusing_clan_name, d.any_defusing_clan_name) AS defusing_clan_name,
        COALESCE(d.successful_defusing_actor_hltv_id, d.any_defusing_actor_hltv_id) AS defusing_actor_hltv_id,
        COALESCE(dpr_d.canonical_nickname, pi_d.player_canonical_name, NULL) AS defusing_actor_canonical_name,
        pi_d.player_identity_status AS defusing_actor_identity_status,
        pi_d.player_team_hltv_id AS defusing_actor_team_hltv_id,
        COALESCE(dt_d.canonical_team_name, NULL) AS defusing_actor_team_canonical_name,
        d.defuse_start_tick, d.defuse_end_tick,
        d.successful_defuse_round_time_from_freeze_end,
        CASE
            WHEN p.successful_plant_round_time_from_freeze_end IS NOT NULL
                AND d.successful_defuse_round_time_from_freeze_end IS NOT NULL
                THEN d.successful_defuse_round_time_from_freeze_end - p.successful_plant_round_time_from_freeze_end
            ELSE NULL
        END AS seconds_from_plant_to_successful_defuse,
        CASE
            WHEN COALESCE(d.successful_defuses, 0) > 0 THEN 'defused'
            WHEN COALESCE(p.successful_plants, 0) > 0 THEN 'planted_no_defuse'
            WHEN COALESCE(pa.plant_attempts, 0) > 0 THEN 'plant_attempt_only'
            ELSE 'no_objective'
        END AS objective_outcome,
        br.round_end_reason_name
    FROM base_rounds AS br
    LEFT JOIN plant_attempts AS pa ON br.match_id = pa.match_id AND br.map_partition = pa.map_partition AND br.round_num = pa.round_num
    LEFT JOIN plants AS p ON br.match_id = p.match_id AND br.map_partition = p.map_partition AND br.round_num = p.round_num
    LEFT JOIN defuses AS d ON br.match_id = d.match_id AND br.map_partition = d.map_partition AND br.round_num = d.round_num
    LEFT JOIN player_identity AS pi_p
        ON br.match_id = pi_p.match_id AND br.map_partition = pi_p.map_partition
        AND br.round_num = pi_p.round_num
        AND COALESCE(p.planting_actor_steam_id, pa.planting_actor_steam_id_from_attempt) = pi_p.player_steam_id
    LEFT JOIN player_identity AS pi_d
        ON br.match_id = pi_d.match_id AND br.map_partition = pi_d.map_partition
        AND br.round_num = pi_d.round_num
        AND COALESCE(d.successful_defusing_actor_steam_id, d.any_defusing_actor_steam_id) = pi_d.player_steam_id
    LEFT JOIN dim_players_ref AS dpr_p
        ON COALESCE(p.planting_actor_hltv_id, pa.planting_actor_hltv_id_from_attempt) = dpr_p.hltv_player_id
    LEFT JOIN dim_players_ref AS dpr_d
        ON COALESCE(d.successful_defusing_actor_hltv_id, d.any_defusing_actor_hltv_id) = dpr_d.hltv_player_id
    LEFT JOIN dim_team_ref AS dt_p
        ON pi_p.player_team_hltv_id = dt_p.hltv_team_id
    LEFT JOIN dim_team_ref AS dt_d
        ON pi_d.player_team_hltv_id = dt_d.hltv_team_id
    """

    with registered_refs(con, "_goe_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(f"[gold_objective_events] Window {window_start}..{window_end}: {arrow_table.num_rows} rows", flush=True)

        replace_predicate = f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        write_gold_delta(
            arrow_table=arrow_table, delta_path=delta_path,
            replace_predicate=replace_predicate, storage_options=storage_options,
            model_name="gold_objective_events",
        )

    return arrow_table
