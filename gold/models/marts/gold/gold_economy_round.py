"""
gold_economy_round - DuckDB + Delta write
=================================================================
Write mechanism: dbt Python model + write_deltalake() with replaceWhere predicate.
- All upstream intermediate SQL models are built first as DuckDB tables/views.
- This Python model queries those upstream tables, exports to Arrow, and writes
  to Delta Lake with mode='overwrite' + predicate (partitioned overwrite).
- Returns the DuckDB relation so dbt's materialize() creates an in-memory table
  for the test/downstream steps.

Refactor: Delta write logic delegated to gold_pipeline.delta_writer
(write_gold_delta + get_storage_options) instead of inline code.

Proven ACs:
- C5 (write mechanism): write_deltalake + predicate replaces a date partition.
- C4 (zero-row-window): empty result still calls write_deltalake (delete-by-predicate).
- File lock: portable file-based lock prevents concurrent Delta log corruption.
"""

import os

from gold_pipeline.delta_writer import write_gold_delta, get_storage_options, relation_to_arrow
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    # -------------------------------------------------------------------------
    # Config
    # -------------------------------------------------------------------------
    dbt.config(
        materialized="table",
        tags=["gold"],
    )

    # Window dates: dbt 1.11.8 prohibits Jinja in Python models, so --vars cannot be
    # read directly here.  The SINGLE SOURCE OF TRUTH is the env vars below, which the
    # run wrapper (Airflow/Makefile) MUST set to the same values passed via --vars.
    # Raised immediately on missing/empty values to prevent silent divergence (C1 fix).
    window_start, window_end = require_window_dates()

    # MinIO / Delta config
    delta_path = os.environ.get(
        "GOLD_ECONOMY_ROUND_DELTA_PATH",
        gold_delta_path("gold_economy_round"),
    )
    storage_options = get_storage_options()

    # -------------------------------------------------------------------------
    # Declare upstream deps via dbt.ref() - registers DAG edges even though
    # we query the tables by name directly in SQL below.
    # dbt.ref() returns a DuckDB PyRelation; we register each as a DuckDB view
    # so we can reference them with short names in the final SQL.
    # -------------------------------------------------------------------------
    _refs = {
        "run_scope": dbt.ref("gold_economy_round_run_scope"),
        "team_round_keys": dbt.ref("gold_economy_round_team_round_keys"),
        "team_event_states_scoped": dbt.ref("gold_economy_round_team_event_states_scoped"),
        "team_states_scoped": dbt.ref("gold_economy_round_team_states_scoped"),
        "unavailable_team_rounds": dbt.ref("gold_economy_round_unavailable_team_rounds"),
        "stg_economy_events": dbt.ref("stg_silver_economy_events"),
        "dim_team": dbt.ref("dim_team"),
    }

    # -------------------------------------------------------------------------
    # Final SELECT - same business logic as gold_economy_round.sql (Trino).
    # min_by / max_by are DuckDB-native; the window predicate on economy_events
    # is applied here using the window dates from env vars.
    # -------------------------------------------------------------------------
    sql = f"""
    WITH economy_events_scoped AS (
        SELECT ee.*
        FROM _ger_stg_economy_events AS ee
        INNER JOIN _ger_run_scope AS rs
            ON ee.match_id = rs.match_id
            AND ee.map_partition = rs.map_partition
            AND ee.round_num = rs.round_num
        WHERE ee.match_date >= DATE '{window_start}'
          AND ee.match_date <= DATE '{window_end}'
    ),
    team_round_keys AS (
        SELECT * FROM _ger_team_round_keys
    ),
    captured_start_candidates AS (
        SELECT
            trk.match_id, trk.map_partition, trk.round_num, trk.round_start_tick,
            trk.freeze_start_tick,
            tes.team_id, tes.team, tes.clan_name,
            tes.money AS freeze_start_money,
            tes.equipment_value AS freeze_start_equipment_value,
            CAST(tes.event_id AS varchar) AS start_state_event_id,
            tes.tick AS start_state_tick,
            CASE
                WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
                    OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
                THEN 0
                ELSE 1
            END AS start_boundary_priority,
            ROW_NUMBER() OVER (
                PARTITION BY trk.match_id, trk.map_partition, trk.round_num, tes.team_id
                ORDER BY
                    CASE
                        WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
                            OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
                        THEN 0
                        ELSE 1
                    END ASC,
                    tes.tick ASC, tes.event_id ASC
            ) AS rn_start
        FROM team_round_keys AS trk
        INNER JOIN _ger_team_event_states_scoped AS tes
            ON trk.match_id = tes.match_id
            AND trk.map_partition = tes.map_partition
            AND trk.round_num = tes.round_num
            AND trk.team_id = tes.team_id
        WHERE trk.has_team_event_states = true
            AND (
                LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
                OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
                OR LOWER(COALESCE(tes.event_type, '')) = 'round_start'
                OR LOWER(COALESCE(tes.event_subtype, '')) = 'round_start'
            )
    ),
    exact_start_state AS (
        SELECT
            match_id, map_partition, round_num, freeze_start_tick, team_id, team, clan_name,
            start_state_tick AS chosen_start_tick,
            freeze_start_money, freeze_start_equipment_value,
            CASE
                WHEN start_boundary_priority = 0 THEN 'team_event_states.freeze_time_start'
                ELSE 'team_event_states.round_start_fallback'
            END AS start_state_source,
            start_state_event_id, start_state_tick,
            CASE
                WHEN start_boundary_priority IN (0, 1) THEN CAST(0 AS bigint)
                ELSE CAST(NULL AS bigint)
            END AS start_state_tick_delta
        FROM captured_start_candidates
        WHERE rn_start = 1
    ),
    captured_start_state AS (
        SELECT
            trk.match_id, trk.map_partition, trk.round_num,
            trk.match_key, trk.match_date, trk.match_datetime, trk.map_name,
            trk.event_key, trk.event_name,
            trk.team1_key, trk.team2_key, trk.team1_name, trk.team2_name,
            trk.team1_hltv_id, trk.team2_hltv_id,
            trk.freeze_start_tick, trk.freeze_end_tick, trk.team_id,
            COALESCE(ess.team, trk.team) AS team,
            COALESCE(ess.clan_name, trk.clan_name) AS clan_name,
            ess.chosen_start_tick,
            ess.freeze_start_money, ess.freeze_start_equipment_value,
            trk.event_state_capture_status,
            COALESCE(ess.start_state_source, 'team_event_states.missing') AS start_state_source,
            ess.start_state_event_id, ess.start_state_tick, ess.start_state_tick_delta
        FROM team_round_keys AS trk
        LEFT JOIN exact_start_state AS ess
            ON trk.match_id = ess.match_id
            AND trk.map_partition = ess.map_partition
            AND trk.round_num = ess.round_num
            AND trk.team_id = ess.team_id
        WHERE trk.has_team_event_states = true
    ),
    unavailable_team_rounds AS (
        SELECT * FROM _ger_unavailable_team_rounds
    ),
    round_clan_lookup AS (
        SELECT
            ts.match_id, ts.map_partition, ts.round_num, ts.team_id,
            max_by(ts.clan_name, ts.tick) FILTER (
                WHERE ts.clan_name IS NOT NULL AND TRIM(ts.clan_name) <> ''
            ) AS round_clan
        FROM _ger_team_states_scoped AS ts
        GROUP BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id
    ),
    sampled_start_candidates AS (
        SELECT
            utr.match_id, utr.map_partition, utr.round_num, utr.round_start_tick,
            utr.match_key, utr.match_date, utr.match_datetime, utr.map_name,
            utr.event_key, utr.event_name,
            utr.team1_key, utr.team2_key, utr.team1_name, utr.team2_name,
            utr.team1_hltv_id, utr.team2_hltv_id,
            utr.freeze_start_tick, utr.freeze_end_tick, utr.event_state_capture_status,
            utr.team_id,
            min_by(ts.team, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_start_tick) AS next_team,
            max_by(ts.team, ts.tick) FILTER (WHERE ts.tick < utr.freeze_start_tick) AS previous_team,
            min_by(ts.clan_name, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_start_tick) AS next_clan_name,
            max_by(ts.clan_name, ts.tick) FILTER (WHERE ts.tick < utr.freeze_start_tick) AS previous_clan_name,
            min_by(ts.tick, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_start_tick) AS next_start_tick,
            max_by(ts.tick, ts.tick) FILTER (WHERE ts.tick < utr.freeze_start_tick) AS previous_start_tick,
            min_by(ts.money, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_start_tick) AS next_start_money,
            max_by(ts.money, ts.tick) FILTER (WHERE ts.tick < utr.freeze_start_tick) AS previous_start_money,
            min_by(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_start_tick) AS next_start_equipment_value,
            max_by(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick < utr.freeze_start_tick) AS previous_start_equipment_value,
            MAX(rcl.round_clan) AS round_clan
        FROM unavailable_team_rounds AS utr
        LEFT JOIN _ger_team_states_scoped AS ts
            ON utr.match_id = ts.match_id
            AND utr.map_partition = ts.map_partition
            AND utr.round_num = ts.round_num
            AND utr.team_id = ts.team_id
            AND ts.tick BETWEEN utr.freeze_start_tick - 32 AND utr.freeze_start_tick + 128
        LEFT JOIN round_clan_lookup AS rcl
            ON utr.match_id = rcl.match_id
            AND utr.map_partition = rcl.map_partition
            AND utr.round_num = rcl.round_num
            AND utr.team_id = rcl.team_id
        GROUP BY
            utr.match_id, utr.map_partition, utr.round_num, utr.round_start_tick,
            utr.match_key, utr.match_date, utr.match_datetime, utr.map_name,
            utr.event_key, utr.event_name,
            utr.team1_key, utr.team2_key, utr.team1_name, utr.team2_name,
            utr.team1_hltv_id, utr.team2_hltv_id,
            utr.freeze_start_tick, utr.freeze_end_tick, utr.event_state_capture_status,
            utr.team_id
    ),
    unavailable_start_state AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id, freeze_start_tick, freeze_end_tick, team_id,
            COALESCE(next_team, previous_team) AS team,
            COALESCE(NULLIF(TRIM(next_clan_name), ''), NULLIF(TRIM(previous_clan_name), ''), round_clan) AS clan_name,
            COALESCE(next_start_tick, previous_start_tick) AS chosen_start_tick,
            COALESCE(next_start_money, previous_start_money) AS freeze_start_money,
            COALESCE(next_start_equipment_value, previous_start_equipment_value) AS freeze_start_equipment_value,
            event_state_capture_status,
            'team_states.sampled_freeze_start' AS start_state_source,
            CAST(NULL AS varchar) AS start_state_event_id,
            COALESCE(next_start_tick, previous_start_tick) AS start_state_tick,
            CASE
                WHEN COALESCE(next_start_tick, previous_start_tick) IS NULL THEN CAST(NULL AS bigint)
                ELSE CAST(COALESCE(next_start_tick, previous_start_tick) - freeze_start_tick AS bigint)
            END AS start_state_tick_delta
        FROM sampled_start_candidates
    ),
    freeze_start_state AS (
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id, freeze_start_tick, freeze_end_tick, team_id,
            team, clan_name, chosen_start_tick, freeze_start_money, freeze_start_equipment_value,
            event_state_capture_status, start_state_source, start_state_event_id,
            start_state_tick, start_state_tick_delta
        FROM captured_start_state
        UNION ALL
        SELECT
            match_id, map_partition, round_num, match_key, match_date, match_datetime,
            map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name,
            team1_hltv_id, team2_hltv_id, freeze_start_tick, freeze_end_tick, team_id,
            team, clan_name, chosen_start_tick, freeze_start_money, freeze_start_equipment_value,
            event_state_capture_status, start_state_source, start_state_event_id,
            start_state_tick, start_state_tick_delta
        FROM unavailable_start_state
    ),
    captured_end_candidates AS (
        SELECT
            trk.match_id, trk.map_partition, trk.round_num, trk.round_start_tick,
            trk.freeze_end_tick, tes.team_id,
            tes.money AS freeze_end_money,
            tes.equipment_value AS freeze_end_equipment_value,
            CAST(tes.event_id AS varchar) AS end_state_event_id,
            tes.tick AS end_state_tick,
            CASE
                WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
                    OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
                THEN 0
                ELSE 1
            END AS end_boundary_priority,
            ROW_NUMBER() OVER (
                PARTITION BY trk.match_id, trk.map_partition, trk.round_num, tes.team_id
                ORDER BY
                    CASE
                        WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
                            OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
                        THEN 0
                        ELSE 1
                    END ASC,
                    tes.tick ASC, tes.event_id ASC
            ) AS rn_end
        FROM team_round_keys AS trk
        INNER JOIN _ger_team_event_states_scoped AS tes
            ON trk.match_id = tes.match_id
            AND trk.map_partition = tes.map_partition
            AND trk.round_num = tes.round_num
            AND trk.team_id = tes.team_id
        WHERE trk.has_team_event_states = true
            AND (
                LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
                OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
                OR LOWER(COALESCE(tes.event_type, '')) = 'round_start'
                OR LOWER(COALESCE(tes.event_subtype, '')) = 'round_start'
            )
    ),
    exact_end_state AS (
        SELECT
            match_id, map_partition, round_num, team_id,
            freeze_end_money, freeze_end_equipment_value,
            CASE
                WHEN end_boundary_priority = 0 THEN 'team_event_states.freeze_time_end'
                ELSE 'team_event_states.round_start_fallback'
            END AS end_state_source,
            end_state_event_id, end_state_tick,
            CASE
                WHEN end_boundary_priority IN (0, 1) THEN CAST(0 AS bigint)
                ELSE CAST(NULL AS bigint)
            END AS end_state_tick_delta
        FROM captured_end_candidates
        WHERE rn_end = 1
    ),
    sampled_end_candidates AS (
        SELECT
            utr.match_id, utr.map_partition, utr.round_num, utr.team_id,
            min_by(ts.tick, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_end_tick) AS next_end_tick,
            max_by(ts.tick, ts.tick) FILTER (WHERE ts.tick < utr.freeze_end_tick) AS previous_end_tick,
            min_by(ts.money, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_end_tick) AS next_end_money,
            max_by(ts.money, ts.tick) FILTER (WHERE ts.tick < utr.freeze_end_tick) AS previous_end_money,
            min_by(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick >= utr.freeze_end_tick) AS next_end_equipment_value,
            max_by(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick < utr.freeze_end_tick) AS previous_end_equipment_value,
            utr.freeze_end_tick
        FROM unavailable_team_rounds AS utr
        LEFT JOIN _ger_team_states_scoped AS ts
            ON utr.match_id = ts.match_id
            AND utr.map_partition = ts.map_partition
            AND utr.round_num = ts.round_num
            AND utr.team_id = ts.team_id
            AND ts.tick BETWEEN utr.freeze_end_tick - 32 AND utr.freeze_end_tick + 128
        GROUP BY utr.match_id, utr.map_partition, utr.round_num, utr.team_id, utr.freeze_end_tick
    ),
    unavailable_end_state AS (
        SELECT
            match_id, map_partition, round_num, team_id,
            COALESCE(next_end_money, previous_end_money) AS freeze_end_money,
            COALESCE(next_end_equipment_value, previous_end_equipment_value) AS freeze_end_equipment_value,
            'team_states.sampled_freeze_end' AS end_state_source,
            CAST(NULL AS varchar) AS end_state_event_id,
            COALESCE(next_end_tick, previous_end_tick) AS end_state_tick,
            CASE
                WHEN COALESCE(next_end_tick, previous_end_tick) IS NULL THEN CAST(NULL AS bigint)
                ELSE CAST(COALESCE(next_end_tick, previous_end_tick) - freeze_end_tick AS bigint)
            END AS end_state_tick_delta
        FROM sampled_end_candidates
    ),
    captured_end_state AS (
        SELECT
            trk.match_id, trk.map_partition, trk.round_num, trk.team_id,
            ees.freeze_end_money, ees.freeze_end_equipment_value,
            COALESCE(ees.end_state_source, 'team_event_states.missing') AS end_state_source,
            ees.end_state_event_id, ees.end_state_tick, ees.end_state_tick_delta
        FROM team_round_keys AS trk
        LEFT JOIN exact_end_state AS ees
            ON trk.match_id = ees.match_id
            AND trk.map_partition = ees.map_partition
            AND trk.round_num = ees.round_num
            AND trk.team_id = ees.team_id
        WHERE trk.has_team_event_states = true
    ),
    freeze_end_state AS (
        SELECT
            match_id, map_partition, round_num, team_id,
            freeze_end_money, freeze_end_equipment_value,
            end_state_source, end_state_event_id, end_state_tick, end_state_tick_delta
        FROM captured_end_state
        UNION ALL
        SELECT
            match_id, map_partition, round_num, team_id,
            freeze_end_money, freeze_end_equipment_value,
            end_state_source, end_state_event_id, end_state_tick, end_state_tick_delta
        FROM unavailable_end_state
    ),
    team_purchases AS (
        SELECT
            ee.match_id, ee.map_partition, ee.round_num,
            ee.player_team_id AS team_id,
            SUM(CASE WHEN ee.has_valid_item_value THEN ee.item_value ELSE 0 END) AS total_item_value,
            COUNT(*) AS purchase_events
        FROM economy_events_scoped AS ee
        WHERE LOWER(COALESCE(ee.event_type, '')) IN ('purchase', 'buy')
        GROUP BY ee.match_id, ee.map_partition, ee.round_num, ee.player_team_id
    ),
    team_hltv_identity_ticks AS (
        -- Per-(team-round, team_hltv_id) tick counts from window-scoped silver
        -- team_states. Silver sometimes carries BOTH match
        -- team ids for one (match, map, round, team_id): measured on the dev
        -- window, 170 team-rounds (170 of 3742 economy rows, 4.5%), always the
        -- match's team1/team2 id pair. The pre-review numeric MAX(team_hltv_id)
        -- pick was a silent coin-flip that disagreed with the tick majority in
        -- 85/170 (50%), i.e. 2.3% of economy rows carried the opponent's id.
        -- Policy (TICK-MODE): the id carried by the MAJORITY of team_states ticks
        -- within the group wins; if exactly tied, the id with the EARLIER first
        -- tick wins (deterministic tie-break; 0 ties in the dev window). Rows with
        -- NULL team_hltv_id are not part of the vote and yield NULL identity.
        SELECT
            ts.match_id, ts.map_partition, ts.round_num, ts.team_id,
            ts.team_hltv_id,
            COUNT(*) AS tick_count,
            MIN(ts.tick) AS first_tick,
            MAX(ts.team_canonical_name) AS team_canonical_name,
            MAX(ts.team_identity_status) AS team_identity_status
        FROM _ger_team_states_scoped AS ts
        WHERE ts.team_hltv_id IS NOT NULL
        GROUP BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id, ts.team_hltv_id
    ),
    team_hltv_identity_ranked AS (
        SELECT
            t.*,
            COUNT(*) OVER (
                PARTITION BY t.match_id, t.map_partition, t.round_num, t.team_id
            ) AS n_distinct_ids,
            ROW_NUMBER() OVER (
                PARTITION BY t.match_id, t.map_partition, t.round_num, t.team_id
                ORDER BY t.tick_count DESC, t.first_tick ASC, t.team_hltv_id ASC
            ) AS rn
        FROM team_hltv_identity_ticks AS t
    ),
    team_hltv_identity AS (
        -- Winner row per team-round (tick-majority pick, earlier-first-tick
        -- tie-break). When the group carried >1 distinct id the status is the
        -- explicit 'conflict_tick_mode' (never the silver 'auto_confident') so
        -- downstream can filter these rows; the picked id and its canonical still
        -- follow tick-majority. Non-conflict groups keep the silver status.
        SELECT
            match_id, map_partition, round_num, team_id,
            team_hltv_id, team_canonical_name,
            CASE
                WHEN n_distinct_ids > 1 THEN 'conflict_tick_mode'
                ELSE team_identity_status
            END AS team_identity_status
        FROM team_hltv_identity_ranked
        WHERE rn = 1
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id. One row per
        -- id, so the LEFT JOIN below cannot multiply economy rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _ger_dim_team
    )

    SELECT
        fs.match_id, fs.map_partition, fs.round_num, fs.match_key,
        fs.match_date, CAST(fs.match_datetime AS TIMESTAMP) AS match_datetime, fs.map_name,
        fs.event_key, fs.event_name,
        fs.team1_key, fs.team2_key, fs.team1_name, fs.team2_name,
        fs.team1_hltv_id, fs.team2_hltv_id,
        fs.team_id, fs.team, fs.clan_name,
        thi.team_hltv_id,
        COALESCE(dt.canonical_team_name, thi.team_canonical_name, NULL) AS team_canonical_name,
        thi.team_identity_status,
        fs.event_state_capture_status,
        fs.start_state_source, fs.start_state_event_id,
        fs.start_state_tick, fs.start_state_tick_delta,
        fe.end_state_source, fe.end_state_event_id,
        fe.end_state_tick, fe.end_state_tick_delta,
        fs.freeze_start_tick,
        fs.chosen_start_tick AS approximated_freeze_start_team_state_tick,
        fe.end_state_tick AS approximated_freeze_end_team_state_tick,
        fs.freeze_start_money, fs.freeze_start_equipment_value,
        fe.freeze_end_money, fe.freeze_end_equipment_value,
        CAST(COALESCE(tp.total_item_value, 0) AS BIGINT) AS total_item_value,  -- W4 fix: match Trino schema (BIGINT, not decimal(38,0))
        CAST(COALESCE(tp.purchase_events, 0) AS BIGINT) AS purchase_events,
        CASE
            WHEN fs.event_state_capture_status <> 'unavailable'
                AND (
                    fs.start_state_source = 'team_event_states.missing'
                    OR fe.end_state_source = 'team_event_states.missing'
                )
            THEN CAST(NULL AS varchar)
            WHEN COALESCE(fe.freeze_end_equipment_value, fs.freeze_start_equipment_value) IS NULL
            THEN CAST(NULL AS varchar)
            WHEN COALESCE(fe.freeze_end_equipment_value, fs.freeze_start_equipment_value) < 10000 THEN 'eco'
            WHEN COALESCE(fe.freeze_end_equipment_value, fs.freeze_start_equipment_value) < 20000 THEN 'force'
            ELSE 'full'
        END AS buy_type
    FROM freeze_start_state AS fs
    LEFT JOIN freeze_end_state AS fe
        ON fs.match_id = fe.match_id
        AND fs.map_partition = fe.map_partition
        AND fs.round_num = fe.round_num
        AND fs.team_id = fe.team_id
    LEFT JOIN team_purchases AS tp
        ON fs.match_id = tp.match_id
        AND fs.map_partition = tp.map_partition
        AND fs.round_num = tp.round_num
        AND fs.team_id = tp.team_id
    LEFT JOIN team_hltv_identity AS thi
        ON fs.match_id = thi.match_id
        AND fs.map_partition = thi.map_partition
        AND fs.round_num = thi.round_num
        AND fs.team_id = thi.team_id
    LEFT JOIN dim_team_ref AS dt
        ON thi.team_hltv_id = dt.hltv_team_id
    """

    # -------------------------------------------------------------------------
    # Execute final query -- materialize to Arrow ONCE.
    # Row count comes from arrow_table.num_rows; no second SQL round-trip.
    # -------------------------------------------------------------------------
    with registered_refs(con, "_ger_", _refs):
        result_rel = con.sql(sql)
        arrow_table = relation_to_arrow(result_rel)
        row_count = arrow_table.num_rows
        print(f"[gold_economy_round] Window {window_start}..{window_end}: {row_count} rows", flush=True)

        # ---------------------------------------------------------------------
        # RAM snapshot
        # ---------------------------------------------------------------------
        try:
            import psutil
            rss_mb = psutil.Process().memory_info().rss / 1024 / 1024
            print(f"[gold_economy_round] Peak RSS before Delta write: {rss_mb:.0f} MB", flush=True)
        except ImportError:
            pass

        # ---------------------------------------------------------------------
        # Write to Delta Lake via shared utility (AC1: generalised mechanism)
        # ---------------------------------------------------------------------
        replace_predicate = (
            f"match_date >= DATE '{window_start}' AND match_date <= DATE '{window_end}'"
        )
        write_gold_delta(
            arrow_table=arrow_table,
            delta_path=delta_path,
            replace_predicate=replace_predicate,
            storage_options=storage_options,
            model_name="gold_economy_round",
        )

    # Return the Arrow table (not the DuckDB relation).
    # The auto-generated materialize() handles pyarrow.Table directly.
    # Returning the relation would fail because materialize() would re-execute
    # the SQL (referencing the now-unregistered _ger_* views).
    return arrow_table
