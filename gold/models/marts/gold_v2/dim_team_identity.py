"""dim_team_identity — gold_v2 team-side identity dimension.

Spec card: gold/models/marts/gold_v2/specs/dim_team_identity.md (authoritative);
shared invariants: specs/_crosscutting.md.

Build recipe (plan v3 §5, the pattern proven on fact_player_round):

    require_window_dates()
    -> dbt.ref('fact_team_round') windowed ref ONLY
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

This dim is the SSOT owner of team_identity_key (DD7); the key itself is
resolved per map in fact_team_round (gold_pipeline.team_identity_key), and
team_hltv_id here is read back from that key. It is built from the
already-stamped fact_team_round rows and re-applies the canonical-name chain
against dim_team at map grain. Every downstream L4 mart (fact_map_outcome,
fact_match_team) joins on (match_id, map_partition, team_identity_key).

Physical target: warehouse/gold_v2/dim_team_identity on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates


def model(dbt, con):
    # 'gold_v2_terminal' marks a python terminal model. Where the v2 driver builds
    # a window in two dbt processes (a Windows host, where a terminal sharing a
    # process with the int set SIGSEGVs after its write; or --phase), it selects
    # the terminals by this tag. EVERY gold_v2 python model must carry it (pinned
    # by gold/tests/test_gold_v2_build_chain.py).
    dbt.config(materialized="table", tags=["gold_v2", "gold_v2_terminal"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "DIM_TEAM_IDENTITY_DELTA_PATH",
        gold_v2_delta_path("dim_team_identity"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # L2 build source of this dim; identity columns are already stamped.
        "fact_team_round": dbt.ref("fact_team_round"),
        # Reused dim via the v2 platform_pg mirror (join-on-id only, DD17).
        "dim_team": dbt.ref("platform_pg_dim_team"),
    }
    sql = f"""
    WITH team_round AS (
        SELECT * FROM _dti_fact_team_round
    ),
    status_counts AS (
        -- Majority pick for team_identity_status (card §7): per-group counts,
        -- deterministic tie-break on the status literal.
        SELECT
            match_id, map_partition, team_identity_key, team_identity_status,
            CAST(COUNT(*) AS BIGINT) AS cnt
        FROM team_round
        WHERE team_identity_status IS NOT NULL
        GROUP BY match_id, map_partition, team_identity_key, team_identity_status
    ),
    ranked_status AS (
        SELECT
            match_id, map_partition, team_identity_key, team_identity_status,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, team_identity_key
                ORDER BY cnt DESC, team_identity_status ASC
            ) AS rn
        FROM status_counts
    ),
    majority_status AS (
        SELECT match_id, map_partition, team_identity_key, team_identity_status
        FROM ranked_status
        WHERE rn = 1
    ),
    ranked_clan AS (
        -- DD17 canonical-name dominance: raw clan name is diagnostic-only;
        -- pick deterministically by highest round_num, tie-break clan_name ASC.
        SELECT
            match_id, map_partition, team_identity_key, team_clan_name,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, team_identity_key
                ORDER BY round_num DESC NULLS LAST, team_clan_name ASC
            ) AS rn
        FROM team_round
        WHERE team_clan_name IS NOT NULL AND TRIM(team_clan_name) <> ''
    ),
    picked_clan AS (
        SELECT match_id, map_partition, team_identity_key, team_clan_name
        FROM ranked_clan
        WHERE rn = 1
    ),
    ranked_canonical AS (
        SELECT
            match_id, map_partition, team_identity_key, team_canonical_name,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, team_identity_key
                ORDER BY round_num DESC NULLS LAST, team_canonical_name ASC
            ) AS rn
        FROM team_round
        WHERE team_canonical_name IS NOT NULL AND TRIM(team_canonical_name) <> ''
    ),
    picked_canonical AS (
        SELECT match_id, map_partition, team_identity_key, team_canonical_name
        FROM ranked_canonical
        WHERE rn = 1
    ),
    grouped AS (
        -- Grain collapse to one row per (match_id, map_partition, team_identity_key).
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
            arg_min(team_id, (round_num, team_id)) AS team_id
        FROM team_round
        GROUP BY match_id, map_partition, team_identity_key
    ),
    keyed AS (
        -- team_hltv_id is read back from the map-level key, never aggregated
        -- from the round stamps (stale round-1 / swap-boundary stamps would
        -- win a MAX). Only 'hltv:<id>' keys carry an id; clan / slot keys
        -- (slot not resolved to a team) stay NULL.
        SELECT
            g.*,
            CASE
                WHEN g.team_identity_key LIKE 'hltv:%'
                    THEN TRY_CAST(substr(g.team_identity_key, 6) AS INTEGER)
            END AS team_hltv_id
        FROM grouped AS g
    ),
    dim_team_ref AS (
        SELECT hltv_team_id, canonical_team_name
        FROM _dti_dim_team
    )

    SELECT
        g.match_id, g.map_partition, g.team_identity_key,
        g.match_date,
        -- Shared match-context block (carried from fact_team_round; _crosscutting.md).
        g.match_key, g.match_datetime, g.map_name, g.event_key, g.event_name,
        g.team1_key, g.team2_key, g.team1_name, g.team2_name,
        g.team1_hltv_id, g.team2_hltv_id,
        -- Identity columns (DD7 SSOT).
        g.team_hltv_id,
        -- DD17 canonical-name chain: dim_team first, then the ref's canonical name.
        COALESCE(dt.canonical_team_name, pc.team_canonical_name) AS team_canonical_name,
        COALESCE(ms.team_identity_status, 'unresolved') AS team_identity_status,
        pcl.team_clan_name AS team_clan_name,
        g.team_id
    FROM keyed AS g
    LEFT JOIN majority_status AS ms
        ON g.match_id = ms.match_id
        AND g.map_partition = ms.map_partition
        AND g.team_identity_key = ms.team_identity_key
    LEFT JOIN picked_clan AS pcl
        ON g.match_id = pcl.match_id
        AND g.map_partition = pcl.map_partition
        AND g.team_identity_key = pcl.team_identity_key
    LEFT JOIN picked_canonical AS pc
        ON g.match_id = pc.match_id
        AND g.map_partition = pc.map_partition
        AND g.team_identity_key = pc.team_identity_key
    LEFT JOIN dim_team_ref AS dt
        ON g.team_hltv_id = dt.hltv_team_id
    """

    with registered_refs(con, "_dti_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[dim_team_identity] Window {window_start}..{window_end}: "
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
            model_name="dim_team_identity",
        )

    return arrow_table
