"""fact_map_outcome — gold_v2 L4 fact: one row per team per map.

Spec card: gold/models/marts/gold_v2/specs/fact_map_outcome.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_map_outcome.yaml + policies.yaml.

Build recipe (plan v3 §5, the pattern proven on fact_player_round):

    require_window_dates()
    -> dbt.ref() to v2 facts + dim ONLY (never silver directly)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs (card §8): dashboards/sql/evidence_views/v_team_map_outcome.sql in
full — side-stint bridge, ROW_NUMBER dedup, flicker NULL policy, opponent
self-join — promoted from Evidence view to mart. The old view was anchored on
gold_match_team_summary for stints; v2 re-derives the stint recipe locally
because fact_match_team is not in this card's binding ref set (plan §5 L4
fan-in bound).

Definitional reconciliations (documented in the card, NOT silent):
  * opening_kills_from_events is DROPPED (its only source is fact_opening_duel,
    outside this card's binding ref set; catalog sources it from fact_match_team
    as a declared cross-mart measure per DD15).
  * rounds_for_decided / rounds_against_decided are DROPPED (conditional
    duplicates; catalog computable).
  * overtime_played derivation basis: v2 uses MAX(CASE WHEN round_num > 24 ...)
    over the map's deduped round rows; value-equivalent to the old view's
    stint-bounds basis (a map has a round > 24 iff some stint ends > 24).
  * plant/defuse atoms come from fact_team_round's per-round silver-derived
    values; with the objective-events gate removed they can exceed old-gold on
    previously-zeroed rounds — parity triage: definition change.
  * All win-rate columns are deferred to the catalog (DD2); only atoms and the
    stored difference round_diff are kept.

Physical target: warehouse/gold_v2/fact_map_outcome on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates

# Half/pistol round-number conventions (policies.yaml constants). Named and
# config-driven — never bare literals.
REGULATION_HALF_LENGTH_ROUNDS = 12
PISTOL_ROUND_NUMS = (1, 13)
OVERTIME_THRESHOLD_ROUND = 24


def model(dbt, con):
    # 'gold_v2_terminal' marks a python terminal model. Where the v2 driver builds
    # a window in two dbt processes (a Windows host, where a terminal sharing a
    # process with the int set SIGSEGVs after its write; or --phase), it selects
    # the terminals by this tag. EVERY gold_v2 python model must carry it (pinned
    # by gold/tests/test_gold_v2_build_chain.py).
    dbt.config(materialized="table", tags=["gold_v2", "gold_v2_terminal"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "FACT_MAP_OUTCOME_DELTA_PATH",
        gold_v2_delta_path("fact_map_outcome"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # L2 fact: round-grain team rows with stamped team_identity_key.
        "fact_team_round": dbt.ref("fact_team_round"),
        # L3 dim: SSOT owner of team_identity_key and identity attributes.
        "dim_team_identity": dbt.ref("dim_team_identity"),
    }
    sql = f"""
    WITH team_round AS (
        SELECT * FROM _fmo_fact_team_round
    ),
    dim_identity AS (
        SELECT * FROM _fmo_dim_team_identity
    ),
    -- ------------------------------------------------------------------
    -- Side-stint bridge (re-derived locally per card §8).
    -- A team's side can flip at half-time (and again in OT), so within one
    -- (match, map, team_identity_key) we partition by observed side sequence.
    -- ------------------------------------------------------------------
    side_ordered_rounds AS (
        SELECT
            match_id, map_partition, round_num, team_identity_key, team_side,
            LAG(team_side) OVER (
                PARTITION BY match_id, map_partition, team_identity_key
                ORDER BY round_num
            ) AS previous_team_side
        FROM team_round
    ),
    side_change_rounds AS (
        SELECT *,
            CASE
                WHEN previous_team_side IS NULL THEN 1
                WHEN team_side <> previous_team_side THEN 1
                ELSE 0
            END AS side_change_flag
        FROM side_ordered_rounds
    ),
    stinted_rounds AS (
        SELECT
            match_id, map_partition, round_num, team_identity_key, team_side,
            SUM(side_change_flag) OVER (
                PARTITION BY match_id, map_partition, team_identity_key
                ORDER BY round_num
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS side_stint_number
        FROM side_change_rounds
    ),
    stint_bounds AS (
        SELECT
            match_id, map_partition, team_identity_key, team_side, side_stint_number,
            MIN(round_num) AS start_round_num,
            MAX(round_num) AS end_round_num
        FROM stinted_rounds
        GROUP BY match_id, map_partition, team_identity_key, team_side, side_stint_number
    ),
    -- ------------------------------------------------------------------
    -- Round -> stint bridge with ROW_NUMBER dedup (card §3).
    -- In the old view this resolved team_identity_key for round-grain rows
    -- that lacked it; here fact_team_round already stamps the key, so the
    -- bridge is 1:1 in normal cases. The dedup remains as the documented
    -- internal-consistency guard against overlapping stint bounds.
    -- ------------------------------------------------------------------
    round_bridge_raw AS (
        SELECT
            tr.match_id, tr.map_partition, tr.round_num, tr.team_side, tr.round_won,
            tr.team_identity_key,
            ROW_NUMBER() OVER (
                PARTITION BY tr.match_id, tr.map_partition, tr.round_num, tr.team_side
                ORDER BY sb.side_stint_number, tr.team_identity_key
            ) AS bridge_rank
        FROM team_round AS tr
        JOIN stint_bounds AS sb
            ON tr.match_id = sb.match_id
            AND tr.map_partition = sb.map_partition
            AND tr.team_side = sb.team_side
            AND tr.team_identity_key = sb.team_identity_key
            AND tr.round_num BETWEEN sb.start_round_num AND sb.end_round_num
    ),
    round_bridge AS (
        SELECT match_id, map_partition, round_num, team_side, round_won, team_identity_key
        FROM round_bridge_raw
        WHERE bridge_rank = 1
    ),
    -- ------------------------------------------------------------------
    -- Half / pistol / OT splits by ROUND-NUM ARITHMETIC (NOT stint boundaries).
    -- ------------------------------------------------------------------
    half_pistol_volume AS (
        SELECT
            match_id, map_partition, team_identity_key,
            CAST(SUM(CASE WHEN round_num BETWEEN 1 AND {REGULATION_HALF_LENGTH_ROUNDS} THEN round_won ELSE 0 END) AS BIGINT) AS first_half_rounds_for,
            CAST(SUM(CASE WHEN round_num BETWEEN 1 AND {REGULATION_HALF_LENGTH_ROUNDS} THEN 1 ELSE 0 END) AS BIGINT) AS first_half_rounds_played,
            CAST(SUM(CASE WHEN round_num BETWEEN {REGULATION_HALF_LENGTH_ROUNDS + 1} AND {2 * REGULATION_HALF_LENGTH_ROUNDS} THEN round_won ELSE 0 END) AS BIGINT) AS second_half_rounds_for,
            CAST(SUM(CASE WHEN round_num BETWEEN {REGULATION_HALF_LENGTH_ROUNDS + 1} AND {2 * REGULATION_HALF_LENGTH_ROUNDS} THEN 1 ELSE 0 END) AS BIGINT) AS second_half_rounds_played,
            CAST(SUM(CASE WHEN round_num > {OVERTIME_THRESHOLD_ROUND} THEN round_won ELSE 0 END) AS BIGINT) AS overtime_rounds_for_raw,
            CAST(SUM(CASE WHEN round_num IN {PISTOL_ROUND_NUMS} THEN 1 ELSE 0 END) AS BIGINT) AS pistols_played,
            CAST(SUM(CASE WHEN round_num IN {PISTOL_ROUND_NUMS} THEN round_won ELSE 0 END) AS BIGINT) AS pistols_won
        FROM round_bridge
        GROUP BY match_id, map_partition, team_identity_key
    ),
    -- ------------------------------------------------------------------
    -- Map-grain volume rollup from fact_team_round (card §4).
    -- ------------------------------------------------------------------
    map_volume AS (
        SELECT
            match_id, map_partition, team_identity_key,
            MAX(match_date) AS match_date,
            MAX(match_key) AS match_key,
            MAX(match_datetime) AS match_datetime,
            MAX(map_name) AS map_name,
            MAX(event_key) AS event_key,
            MAX(event_name) AS event_name,
            MAX(team1_key) AS team1_key,
            MAX(team2_key) AS team2_key,
            MAX(team1_name) AS team1_name,
            MAX(team2_name) AS team2_name,
            MAX(team1_hltv_id) AS team1_hltv_id,
            MAX(team2_hltv_id) AS team2_hltv_id,
            MAX(team_hltv_id) AS team_hltv_id,
            MAX(team_canonical_name) AS team_canonical_name,
            MAX(team_identity_status) AS team_identity_status,
            MAX(team_clan_name) AS team_clan_name,
            MAX(team_id) AS team_id,
            CAST(COUNT(*) AS BIGINT) AS rounds_played,
            CAST(SUM(round_won) AS BIGINT) AS rounds_for,
            CAST(SUM(kills) AS BIGINT) AS kills,
            CAST(SUM(deaths) AS BIGINT) AS deaths,
            CAST(SUM(trade_kills) AS BIGINT) AS trade_kills,
            CAST(SUM(damage_dealt) AS BIGINT) AS damage_dealt,
            CAST(SUM(team_damage) AS BIGINT) AS team_damage,
            CAST(SUM(plants) AS BIGINT) AS plants,
            CAST(SUM(defuse_attempts) AS BIGINT) AS defuse_attempts,
            CAST(SUM(successful_defuses) AS BIGINT) AS successful_defuses,
            CAST(SUM(opening_kill_for_team) AS BIGINT) AS opening_kills,
            CAST(SUM(CASE WHEN opening_kill_for_team = 1 AND round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS rounds_won_after_opening_kill,
            CAST(SUM(CASE WHEN own_buy_type = 'eco' THEN 1 ELSE 0 END) AS BIGINT) AS eco_rounds,
            CAST(SUM(CASE WHEN own_buy_type = 'eco' AND round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS eco_round_wins,
            CAST(SUM(CASE WHEN own_buy_type = 'force' THEN 1 ELSE 0 END) AS BIGINT) AS force_rounds,
            CAST(SUM(CASE WHEN own_buy_type = 'force' AND round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS force_round_wins,
            CAST(SUM(CASE WHEN own_buy_type = 'full' THEN 1 ELSE 0 END) AS BIGINT) AS full_rounds,
            CAST(SUM(CASE WHEN own_buy_type = 'full' AND round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS full_round_wins,
            MAX(CASE WHEN round_num > {OVERTIME_THRESHOLD_ROUND} THEN 1 ELSE 0 END) AS overtime_played
        FROM team_round
        GROUP BY match_id, map_partition, team_identity_key
    ),
    map_team_counts AS (
        SELECT
            match_id, map_partition,
            COUNT(DISTINCT team_identity_key) AS team_counts
        FROM map_volume
        GROUP BY match_id, map_partition
    ),
    -- ------------------------------------------------------------------
    -- Map core: join dim_team_identity for canonical identity attributes and
    -- apply the flicker flag (card §4, C8 V3 keep_all).
    -- ------------------------------------------------------------------
    map_core AS (
        SELECT
            v.match_id, v.map_partition, v.match_key, v.match_date, v.match_datetime,
            v.map_name, v.event_key, v.event_name,
            v.team1_key, v.team2_key, v.team1_name, v.team2_name,
            v.team1_hltv_id, v.team2_hltv_id,
            v.team_identity_key,
            -- Identity attributes anchored on dim_team_identity (DD7). LEFT JOIN
            -- + COALESCE with fact_team_round values keeps every map row even if
            -- a dim row were ever absent, preserving C8 keep_all.
            COALESCE(dti.team_hltv_id, v.team_hltv_id) AS team_hltv_id,
            COALESCE(dti.team_canonical_name, v.team_canonical_name) AS team_canonical_name,
            COALESCE(dti.team_identity_status, v.team_identity_status) AS team_identity_status,
            COALESCE(dti.team_clan_name, v.team_clan_name) AS team_clan_name,
            -- Diagnostic team_id from fact_team_round (legacy compat, not part
            -- of the uniqueness contract).
            v.team_id,
            -- DD17 display-name fallback chain: canonical first, raw clan only
            -- as fallback diagnostic, synthetic label last.
            COALESCE(
                dti.team_canonical_name,
                dti.team_clan_name,
                v.team_canonical_name,
                v.team_clan_name,
                CONCAT('team_', CAST(v.team_id AS varchar))
            ) AS team_name,
            mtc.team_counts,
            CASE WHEN mtc.team_counts <> 2 THEN 1 ELSE 0 END AS team_flicker_flag,
            v.rounds_played, v.rounds_for, v.kills, v.deaths, v.trade_kills,
            v.damage_dealt, v.team_damage, v.plants, v.defuse_attempts, v.successful_defuses,
            v.opening_kills, v.rounds_won_after_opening_kill,
            v.eco_rounds, v.eco_round_wins, v.force_rounds, v.force_round_wins,
            v.full_rounds, v.full_round_wins, v.overtime_played,
            COALESCE(hp.first_half_rounds_for, 0) AS first_half_rounds_for,
            COALESCE(hp.first_half_rounds_played, 0) AS first_half_rounds_played,
            COALESCE(hp.second_half_rounds_for, 0) AS second_half_rounds_for,
            COALESCE(hp.second_half_rounds_played, 0) AS second_half_rounds_played,
            COALESCE(hp.overtime_rounds_for_raw, 0) AS overtime_rounds_for_raw,
            COALESCE(hp.pistols_played, 0) AS pistols_played,
            COALESCE(hp.pistols_won, 0) AS pistols_won
        FROM map_volume AS v
        JOIN map_team_counts AS mtc
            ON v.match_id = mtc.match_id AND v.map_partition = mtc.map_partition
        LEFT JOIN half_pistol_volume AS hp
            ON v.match_id = hp.match_id
            AND v.map_partition = hp.map_partition
            AND v.team_identity_key = hp.team_identity_key
        -- 1:1 join on the SSOT dim (DD7); LEFT JOIN + COALESCE keeps every map
        -- if a dim row were ever absent, preserving C8 keep_all.
        LEFT JOIN dim_identity AS dti
            ON v.match_id = dti.match_id
            AND v.map_partition = dti.map_partition
            AND v.team_identity_key = dti.team_identity_key
    ),
    -- ------------------------------------------------------------------
    -- Opponent self-join, guarded by team_counts = 2 (card §3).
    -- ------------------------------------------------------------------
    opponent AS (
        SELECT
            a.match_id, a.map_partition, a.team_identity_key,
            b.team_identity_key AS opponent_team_identity_key,
            b.team_hltv_id AS opponent_hltv_id,
            b.team_name AS opponent_name,
            b.rounds_for AS opponent_rounds_for,
            b.first_half_rounds_for AS opponent_first_half_rounds_for,
            b.second_half_rounds_for AS opponent_second_half_rounds_for
        FROM map_core AS a
        JOIN map_core AS b
            ON b.match_id = a.match_id
            AND b.map_partition = a.map_partition
            AND b.team_identity_key <> a.team_identity_key
        WHERE a.team_counts = 2
    ),
    -- ------------------------------------------------------------------
    -- Outcome columns with flicker NULL policy (card §4).
    -- ------------------------------------------------------------------
    decided AS (
        SELECT
            c.match_id, c.map_partition, c.team_identity_key,
            o.opponent_team_identity_key,
            o.opponent_hltv_id,
            o.opponent_name,
            CASE WHEN c.team_flicker_flag = 0 THEN o.opponent_rounds_for ELSE NULL END AS rounds_against,
            CASE WHEN c.team_flicker_flag = 0 THEN c.rounds_for - o.opponent_rounds_for ELSE NULL END AS round_diff,
            CASE
                WHEN c.team_flicker_flag <> 0 THEN NULL
                WHEN c.rounds_for > o.opponent_rounds_for THEN 1
                WHEN c.rounds_for < o.opponent_rounds_for THEN 0
                ELSE NULL
            END AS map_won,
            CASE
                WHEN c.team_flicker_flag <> 0 THEN NULL
                WHEN c.first_half_rounds_for > o.opponent_first_half_rounds_for THEN 1
                WHEN c.first_half_rounds_for < o.opponent_first_half_rounds_for THEN 0
                ELSE NULL
            END AS won_first_half,
            CASE
                WHEN c.team_flicker_flag <> 0 THEN NULL
                WHEN c.second_half_rounds_for > o.opponent_second_half_rounds_for THEN 1
                WHEN c.second_half_rounds_for < o.opponent_second_half_rounds_for THEN 0
                ELSE NULL
            END AS won_second_half,
            CASE WHEN c.team_flicker_flag = 0 THEN c.overtime_rounds_for_raw ELSE NULL END AS overtime_rounds_won
        FROM map_core AS c
        LEFT JOIN opponent AS o
            ON o.match_id = c.match_id
            AND o.map_partition = c.map_partition
            AND o.team_identity_key = c.team_identity_key
    )

    SELECT
        -- Grain keys + partition key.
        c.match_id, c.map_partition, c.team_identity_key, c.match_date,
        -- Shared match-context block (_crosscutting.md).
        c.match_key, c.match_datetime, c.map_name, c.event_key, c.event_name,
        c.team1_key, c.team2_key, c.team1_name, c.team2_name,
        c.team1_hltv_id, c.team2_hltv_id,
        -- Identity attributes (anchored on dim_team_identity, DD7).
        c.team_hltv_id,
        c.team_canonical_name,
        c.team_identity_status,
        c.team_clan_name,
        c.team_id,
        c.team_name,
        -- Flicker apparatus (C8 V3 keep_all).
        c.team_counts, c.team_flicker_flag,
        -- Volume atoms (populated on EVERY row regardless of flicker flag).
        c.rounds_played, c.rounds_for, c.kills, c.deaths, c.trade_kills,
        c.damage_dealt, c.team_damage, c.plants, c.defuse_attempts, c.successful_defuses,
        c.opening_kills, c.rounds_won_after_opening_kill,
        c.eco_rounds, c.eco_round_wins, c.force_rounds, c.force_round_wins,
        c.full_rounds, c.full_round_wins,
        c.overtime_played,
        c.first_half_rounds_for, c.first_half_rounds_played,
        c.second_half_rounds_for, c.second_half_rounds_played,
        c.pistols_played, c.pistols_won,
        -- Outcome attributes (NULL-gated on team_flicker_flag = 1).
        d.opponent_team_identity_key, d.opponent_hltv_id, d.opponent_name,
        d.rounds_against, d.round_diff, d.map_won, d.won_first_half,
        d.won_second_half, d.overtime_rounds_won,
        CASE WHEN d.map_won IS NOT NULL THEN 1 ELSE 0 END AS map_decided
    FROM map_core AS c
    JOIN decided AS d
        ON d.match_id = c.match_id
        AND d.map_partition = c.map_partition
        AND d.team_identity_key = c.team_identity_key
    """

    with registered_refs(con, "_fmo_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_map_outcome] Window {window_start}..{window_end}: "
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
            model_name="fact_map_outcome",
        )

    return arrow_table
