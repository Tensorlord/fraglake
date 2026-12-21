"""fact_economy_round — gold_v2 team-round economy fact.

Spec card: gold/models/marts/gold_v2/specs/fact_economy_round.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_economy_round.yaml + policies.yaml.

Build recipe (proven pathfinder from fact_player_round):

    require_window_dates()
    -> dbt.ref() to v2 int intermediates / mart-local scoped ints / platform_pg dim
       mirrors ONLY (never silver directly — silver is read exclusively inside
       int_* SQL intermediates and mart-local scoped ints with
       gold_scope_predicate pushdown)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs: gold/models/marts/gold/gold_economy_round.py (532 ln) and its sibling
SQLs: freeze start/end selection w/ fallbacks moves into int_team_round_state;
exact-boundary freeze spend, tick-mode team identity voting, buy_type equipment-value
CASE, and dim_team join live here.

Physical target: warehouse/gold_v2/fact_economy_round on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.buy_type import (
    BUY_TYPE_ECO_MAX_EQUIPMENT_VALUE,
    BUY_TYPE_FORCE_MAX_EQUIPMENT_VALUE,
    opposing_side_id_sql,
)
from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.freeze_spend import start_after_purchases_sql
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.round_attributes import round_won_null_safe_sql

# C3 equipment-value CASE thresholds (policies.yaml constants
# buy_type_eco_max_equipment_value / buy_type_force_max_equipment_value) are
# shared with the own_buy_type axis (gold_pipeline/buy_type.py).
# G2.9 ratified: buy_type keys on carried equipment value, NOT money.


def model(dbt, con):
    # 'gold_v2_terminal' marks a python terminal model. Where the v2 driver builds
    # a window in two dbt processes (a Windows host, where a terminal sharing a
    # process with the int set SIGSEGVs after its write; or --phase), it selects
    # the terminals by this tag. EVERY gold_v2 python model must carry it (pinned
    # by gold/tests/test_gold_v2_build_chain.py).
    dbt.config(materialized="table", tags=["gold_v2", "gold_v2_terminal"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "FACT_ECONOMY_ROUND_DELTA_PATH",
        gold_v2_delta_path("fact_economy_round"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # Shared v2 ints.
        "round_base": dbt.ref("int_round_base"),
        "run_scope": dbt.ref("int_run_scope"),
        "team_round_state": dbt.ref("int_team_round_state"),
        # Mart-local scoped int needed for tick-mode identity voting.
        "team_states_scoped": dbt.ref("int_economy_round_team_states_scoped"),
        # Reused dim via the v2 platform_pg mirror (DD1).
        "dim_team": dbt.ref("platform_pg_dim_team"),
    }

    sql = f"""
    WITH team_round_state AS (
        SELECT * FROM _fer_team_round_state
    ),
    base_rounds AS (
        SELECT * FROM _fer_round_base
    ),
    -- Tick-mode identity vote over per-tick team_states rows.
    -- Policy from gold_economy_round.py:381-431, restricted to the live attempt of a
    -- replayed round (the rule of int_team_round_state): live
    -- ticks vote; the non-live ticks of a (round, team_id) vote only when it has no
    -- live tick. The aborted attempt would otherwise outvote the replay and stamp the
    -- opponent's id on a swap boundary.
    team_states_vote AS (
        SELECT * EXCLUDE (any_live_tick)
        FROM (
            SELECT
                ts.*,
                BOOL_OR(ts.is_live_row) OVER (
                    PARTITION BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id
                ) AS any_live_tick
            FROM _fer_team_states_scoped AS ts
        )
        WHERE is_live_row OR NOT any_live_tick
    ),
    team_hltv_identity_ticks AS (
        SELECT
            ts.match_id,
            ts.map_partition,
            ts.round_num,
            ts.team_id,
            ts.team_hltv_id,
            CAST(COUNT(*) AS BIGINT) AS tick_count,
            MIN(ts.tick) AS first_tick,
            MAX(ts.team_canonical_name) AS team_canonical_name,
            MAX(ts.team_identity_status) AS team_identity_status
        FROM team_states_vote AS ts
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
        SELECT
            match_id,
            map_partition,
            round_num,
            team_id,
            team_hltv_id,
            team_canonical_name,
            CASE
                WHEN n_distinct_ids > 1 THEN 'conflict_tick_mode'
                ELSE team_identity_status
            END AS team_identity_status
        FROM team_hltv_identity_ranked
        WHERE rn = 1
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id (join-on-id only).
        SELECT hltv_team_id, canonical_team_name
        FROM _fer_dim_team
    ),
    economy_selected AS (
        -- Apply fact_economy_round's per-mart boundary selection from
        -- int_team_round_state's labeled candidate sets (int_intermediates §4).
        -- Priority: exact event-state (incl. round_start_fallback) ->
        -- captured-no-exact ('team_event_states.missing', NULL values) ->
        -- unavailable sampled freeze ('team_states.sampled_freeze_*').
        SELECT
            trs.match_id,
            trs.map_partition,
            trs.round_num,
            trs.team_id,
            trs.match_date,
            trs.team,
            trs.clan_name AS team_clan_name,
            trs.team_hltv_id AS int_team_hltv_id,
            trs.team_canonical_name AS int_team_canonical_name,
            trs.team_identity_status AS int_team_identity_status,
            trs.event_state_capture_status,
            -- freeze_start selection
            CASE
                WHEN trs.fs_exact_source IN (
                    'team_event_states.freeze_time_start',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fs_exact_source
                WHEN trs.fs_exact_source = 'team_event_states.missing' THEN 'team_event_states.missing'
                ELSE 'team_states.sampled_freeze_start'
            END AS start_state_source,
            CASE
                WHEN trs.fs_exact_source IN (
                    'team_event_states.freeze_time_start',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fs_exact_event_id
                ELSE CAST(NULL AS varchar)
            END AS start_state_event_id,
            CASE
                WHEN trs.fs_exact_source IN (
                    'team_event_states.freeze_time_start',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fs_exact_tick
                WHEN trs.fs_exact_source = 'team_event_states.missing' THEN CAST(NULL AS bigint)
                ELSE trs.fs_sampled_freeze_tick
            END AS start_state_tick,
            CASE
                WHEN trs.fs_exact_source IN (
                    'team_event_states.freeze_time_start',
                    'team_event_states.round_start_fallback'
                ) THEN CAST(0 AS bigint)
                WHEN trs.fs_exact_source = 'team_event_states.missing' THEN CAST(NULL AS bigint)
                ELSE trs.fs_sampled_freeze_tick_delta
            END AS start_state_tick_delta,
            CASE
                WHEN trs.fs_exact_source IN (
                    'team_event_states.freeze_time_start',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fs_exact_money
                WHEN trs.fs_exact_source = 'team_event_states.missing' THEN CAST(NULL AS integer)
                ELSE trs.fs_sampled_freeze_money
            END AS freeze_start_money,
            CASE
                WHEN trs.fs_exact_source IN (
                    'team_event_states.freeze_time_start',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fs_exact_equipment_value
                WHEN trs.fs_exact_source = 'team_event_states.missing' THEN CAST(NULL AS integer)
                ELSE trs.fs_sampled_freeze_equipment_value
            END AS freeze_start_equipment_value,
            -- Alive players at the exact boundary rows (the spend only;
            -- not a mart column). NULL off the exact sets.
            CASE
                WHEN trs.fs_exact_source IN (
                    'team_event_states.freeze_time_start',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fs_exact_alive_players
                ELSE CAST(NULL AS integer)
            END AS freeze_start_alive_players,
            -- freeze_end selection
            CASE
                WHEN trs.fe_exact_source IN (
                    'team_event_states.freeze_time_end',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fe_exact_source
                WHEN trs.fe_exact_source = 'team_event_states.missing' THEN 'team_event_states.missing'
                ELSE 'team_states.sampled_freeze_end'
            END AS end_state_source,
            CASE
                WHEN trs.fe_exact_source IN (
                    'team_event_states.freeze_time_end',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fe_exact_event_id
                ELSE CAST(NULL AS varchar)
            END AS end_state_event_id,
            CASE
                WHEN trs.fe_exact_source IN (
                    'team_event_states.freeze_time_end',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fe_exact_tick
                WHEN trs.fe_exact_source = 'team_event_states.missing' THEN CAST(NULL AS bigint)
                ELSE trs.fe_sampled_freeze_tick
            END AS end_state_tick,
            CASE
                WHEN trs.fe_exact_source IN (
                    'team_event_states.freeze_time_end',
                    'team_event_states.round_start_fallback'
                ) THEN CAST(0 AS bigint)
                WHEN trs.fe_exact_source = 'team_event_states.missing' THEN CAST(NULL AS bigint)
                ELSE trs.fe_sampled_freeze_tick_delta
            END AS end_state_tick_delta,
            CASE
                WHEN trs.fe_exact_source IN (
                    'team_event_states.freeze_time_end',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fe_exact_money
                WHEN trs.fe_exact_source = 'team_event_states.missing' THEN CAST(NULL AS integer)
                ELSE trs.fe_sampled_freeze_money
            END AS freeze_end_money,
            CASE
                WHEN trs.fe_exact_source IN (
                    'team_event_states.freeze_time_end',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fe_exact_equipment_value
                WHEN trs.fe_exact_source = 'team_event_states.missing' THEN CAST(NULL AS integer)
                ELSE trs.fe_sampled_freeze_equipment_value
            END AS freeze_end_equipment_value,
            CASE
                WHEN trs.fe_exact_source IN (
                    'team_event_states.freeze_time_end',
                    'team_event_states.round_start_fallback'
                ) THEN trs.fe_exact_alive_players
                ELSE CAST(NULL AS integer)
            END AS freeze_end_alive_players,
            br.freeze_start_tick,
            br.winner_team_id
        FROM team_round_state AS trs
        INNER JOIN base_rounds AS br
            ON trs.match_id = br.match_id
            AND trs.map_partition = br.map_partition
            AND trs.round_num = br.round_num
    ),
    economy_rows AS (
    SELECT
        -- Grain keys + partition/replace key.
        es.match_id,
        es.map_partition,
        es.round_num,
        es.team_id,
        es.match_date,
        -- Shared match-context block (int_round_base; _crosscutting.md).
        br.match_key,
        br.match_datetime,
        br.map_name,
        br.event_key,
        br.event_name,
        br.team1_key,
        br.team2_key,
        br.team1_name,
        br.team2_name,
        br.team1_hltv_id,
        br.team2_hltv_id,
        -- Identity & side attributes.
        es.team,
        es.team_clan_name,
        thi.team_hltv_id,
        COALESCE(dt.canonical_team_name, thi.team_canonical_name, NULL) AS team_canonical_name,
        COALESCE(thi.team_identity_status, es.int_team_identity_status) AS team_identity_status,
        -- Boundary-state provenance (non-additive).
        es.event_state_capture_status,
        es.start_state_source,
        es.start_state_event_id,
        es.start_state_tick,
        es.start_state_tick_delta,
        es.end_state_source,
        es.end_state_event_id,
        es.end_state_tick,
        es.end_state_tick_delta,
        -- Freeze markers & sampled ticks (non-additive).
        es.freeze_start_tick,
        es.start_state_tick AS approximated_freeze_start_team_state_tick,
        es.end_state_tick AS approximated_freeze_end_team_state_tick,
        -- Boundary money/equipment snapshots (non-additive).
        es.freeze_start_money,
        es.freeze_start_equipment_value,
        es.freeze_end_money,
        es.freeze_end_equipment_value,
        -- Measures (BIGINT, additive, COALESCE 0).
        -- freeze_spend needs both exact boundaries, the same players at both
        -- (team money is the sum over the players in the row, so a
        -- player missing at one boundary moves the difference by his money),
        -- and a start money not below the end money: in the buy phase money only
        -- comes back as a refund of a purchase made after its start, so a
        -- negative difference proves the start state was recorded after
        -- purchases (round 1 of a demo whose recording begins inside the buy
        -- phase, 2397937/3 and 2394683/3). Such a round-1 start is
        -- also recognised when its money is below the start money of its alive
        -- players (nobody can buy before the freeze starts); its spend misses the
        -- earlier purchases, so it is NULL too (677 round-1 team rows).
        CASE WHEN (
                 es.start_state_source = 'team_event_states.freeze_time_start'
                 OR (es.round_num = 1 AND es.start_state_source = 'team_event_states.round_start_fallback')
             ) AND es.end_state_source = 'team_event_states.freeze_time_end'
             AND es.freeze_start_money IS NOT NULL AND es.freeze_end_money IS NOT NULL
             AND es.freeze_start_alive_players = es.freeze_end_alive_players
             AND es.freeze_start_money >= es.freeze_end_money
             AND NOT {start_after_purchases_sql("es.round_num", "es.freeze_start_money", "es.freeze_start_alive_players")}
             THEN CAST(es.freeze_start_money - es.freeze_end_money AS BIGINT)
             ELSE CAST(NULL AS BIGINT) END AS freeze_spend,
        -- Buy-type axis: equipment-value CASE, NULL-preserving (C3 / G2.9).
        CASE
            WHEN es.event_state_capture_status <> 'unavailable'
                AND (
                    es.start_state_source = 'team_event_states.missing'
                    OR es.end_state_source = 'team_event_states.missing'
                )
            THEN CAST(NULL AS varchar)
            WHEN COALESCE(es.freeze_end_equipment_value, es.freeze_start_equipment_value) IS NULL
            THEN CAST(NULL AS varchar)
            WHEN COALESCE(es.freeze_end_equipment_value, es.freeze_start_equipment_value) < {BUY_TYPE_ECO_MAX_EQUIPMENT_VALUE} THEN 'eco'
            WHEN COALESCE(es.freeze_end_equipment_value, es.freeze_start_equipment_value) < {BUY_TYPE_FORCE_MAX_EQUIPMENT_VALUE} THEN 'force'
            ELSE 'full'
        END AS buy_type,
        -- Round outcome of this team, NULL-safe (DD22: an unknown
        -- winner is NULL, never 0; same derivation as fact_player_round).
        {round_won_null_safe_sql("es.winner_team_id", "es.team_id")} AS round_won
    FROM economy_selected AS es
    LEFT JOIN team_hltv_identity AS thi
        ON es.match_id = thi.match_id
        AND es.map_partition = thi.map_partition
        AND es.round_num = thi.round_num
        AND es.team_id = thi.team_id
    LEFT JOIN dim_team_ref AS dt
        ON thi.team_hltv_id = dt.hltv_team_id
    INNER JOIN base_rounds AS br
        ON es.match_id = br.match_id
        AND es.map_partition = br.map_partition
        AND es.round_num = br.round_num
    )

    -- opponent_buy_type is the axis-A buy_type of the OTHER side's
    -- row of the same round (self-join on the side id; a round has at most two
    -- rows, so the join cannot multiply rows). NULL stays NULL: when the
    -- opponent's buy_type is NULL or the opponent row is missing (a
    -- single-team round) the value is NULL, never 'unknown' or coalesced.
    SELECT
        er.*,
        opp.buy_type AS opponent_buy_type
    FROM economy_rows AS er
    LEFT JOIN economy_rows AS opp
        ON er.match_id = opp.match_id
        AND er.map_partition = opp.map_partition
        AND er.round_num = opp.round_num
        AND opp.team_id = {opposing_side_id_sql("er.team_id")}
    """

    with registered_refs(con, "_fer_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_economy_round] Window {window_start}..{window_end}: "
            f"{arrow_table.num_rows} rows",
            flush=True,
        )

        # Idempotent window re-runs: delete-window-then-append via replaceWhere.
        replace_predicate = (
            f"match_date >= DATE '{window_start}' "
            f"AND match_date <= DATE '{window_end}'"
        )
        write_gold_delta(
            arrow_table=arrow_table,
            delta_path=delta_path,
            replace_predicate=replace_predicate,
            storage_options=storage_options,
            model_name="fact_economy_round",
        )

    return arrow_table
