"""dim_player_identity — gold_v2 player-side identity dimension.

Spec card: gold/models/marts/gold_v2/specs/dim_player_identity.md (authoritative);
shared invariants: specs/_crosscutting.md; catalog: gold/catalog/dim_player_identity.yaml
+ policies.yaml.

Build recipe (plan v3 §5, symmetric with dim_team_identity):

    require_window_dates()
    -> dbt.ref('fact_player_round') windowed ref ONLY
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

This dim is the SSOT owner of player_identity_key (DD19) and the G2.1 4-class
identity_status (mapped / unmapped / ambiguous-name / needs_review). It is built
from the already-stamped fact_player_round rows and re-applies the DD17 canonical-
name chain against dim_players / dim_team at map grain.

Physical target: warehouse/gold_v2/dim_player_identity on the explicit OVH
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
        "DIM_PLAYER_IDENTITY_DELTA_PATH",
        gold_v2_delta_path("dim_player_identity"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # L2 build source of this dim; identity columns are already stamped.
        "fact_player_round": dbt.ref("fact_player_round"),
        # Reused dims via the v2 platform_pg mirrors (join-on-id only, DD17).
        "dim_players": dbt.ref("platform_pg_dim_players"),
        "dim_team": dbt.ref("platform_pg_dim_team"),
    }
    sql = f"""
    WITH fact_player_round AS (
        SELECT * FROM _dpi_fact_player_round
    ),
    name_collision AS (
        -- ambiguous-name diagnostic (card §7): per-(match_id, player_raw_name)
        -- count of distinct player_steam_id over the ref. Names NULL/blank are
        -- excluded from the count and can never collide.
        SELECT
            match_id,
            player_raw_name,
            CAST(COUNT(DISTINCT player_steam_id) AS BIGINT) AS distinct_steam_count
        FROM fact_player_round
        WHERE player_raw_name IS NOT NULL AND TRIM(player_raw_name) <> ''
        GROUP BY match_id, player_raw_name
    ),
    ranked_canonical_name AS (
        -- DD17 canonical-name dominance: dim_players canonical first, then the
        -- ref's silver-resolved player_canonical_name. Pick deterministically
        -- from the latest round where a non-blank value exists.
        SELECT
            match_id, map_partition, player_steam_id, player_canonical_name,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, player_steam_id
                ORDER BY round_num DESC NULLS LAST, player_canonical_name ASC
            ) AS rn
        FROM fact_player_round
        WHERE player_canonical_name IS NOT NULL AND TRIM(player_canonical_name) <> ''
    ),
    picked_canonical_name AS (
        SELECT match_id, map_partition, player_steam_id, player_canonical_name
        FROM ranked_canonical_name
        WHERE rn = 1
    ),
    ranked_team_canonical_name AS (
        -- DD17: dim_team canonical first, then the ref's team_canonical_name.
        SELECT
            match_id, map_partition, player_steam_id, team_canonical_name,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, player_steam_id
                ORDER BY round_num DESC NULLS LAST, team_canonical_name ASC
            ) AS rn
        FROM fact_player_round
        WHERE team_canonical_name IS NOT NULL AND TRIM(team_canonical_name) <> ''
    ),
    picked_team_canonical_name AS (
        SELECT match_id, map_partition, player_steam_id, team_canonical_name
        FROM ranked_team_canonical_name
        WHERE rn = 1
    ),
    ranked_raw_name AS (
        -- Raw per-round name is diagnostic-only (DD17). Pick the latest
        -- non-blank value deterministically.
        SELECT
            match_id, map_partition, player_steam_id, player_raw_name,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, player_steam_id
                ORDER BY round_num DESC NULLS LAST, player_raw_name ASC
            ) AS rn
        FROM fact_player_round
        WHERE player_raw_name IS NOT NULL AND TRIM(player_raw_name) <> ''
    ),
    picked_raw_name AS (
        SELECT match_id, map_partition, player_steam_id, player_raw_name
        FROM ranked_raw_name
        WHERE rn = 1
    ),
    ranked_clan_name AS (
        -- Raw clan name is diagnostic-only (DD17). Pick the latest non-blank.
        SELECT
            match_id, map_partition, player_steam_id, player_clan_name,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, player_steam_id
                ORDER BY round_num DESC NULLS LAST, player_clan_name ASC
            ) AS rn
        FROM fact_player_round
        WHERE player_clan_name IS NOT NULL AND TRIM(player_clan_name) <> ''
    ),
    picked_clan_name AS (
        SELECT match_id, map_partition, player_steam_id, player_clan_name
        FROM ranked_clan_name
        WHERE rn = 1
    ),
    grouped AS (
        -- Grain collapse to one row per (match_id, map_partition, player_steam_id).
        SELECT
            match_id,
            map_partition,
            player_steam_id,
            MAX(match_date) AS match_date,
            MAX(match_key) AS match_key,
            MAX(map_name) AS map_name,
            MAX(event_key) AS event_key,
            MAX(event_name) AS event_name,
            MAX(player_hltv_id) AS player_hltv_id,
            MAX(player_team_hltv_id) AS player_team_hltv_id,
            MAX(player_identity_status) AS player_identity_status_input
        FROM fact_player_round
        GROUP BY match_id, map_partition, player_steam_id
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname FROM _dpi_dim_players
    ),
    dim_team_ref AS (
        SELECT hltv_team_id, canonical_team_name FROM _dpi_dim_team
    )

    SELECT
        g.match_id,
        g.map_partition,
        g.player_steam_id,
        g.match_date,
        -- Shared match-context block (carried from fact_player_round).
        g.match_key,
        g.map_name,
        g.event_key,
        g.event_name,
        -- Identity columns (DD19 SSOT).
        COALESCE(
            CONCAT('hltv:', CAST(g.player_hltv_id AS varchar)),
            CONCAT('steam:', CAST(g.player_steam_id AS varchar))
        ) AS player_identity_key,
        g.player_hltv_id,
        -- DD17 canonical-name chain: dim_players first, then silver-resolved ref.
        COALESCE(dp.canonical_nickname, pcn.player_canonical_name) AS player_canonical_name,
        -- G2.1 4-class enum. needs_review is a passthrough; mapped requires the
        -- id to resolve AND to hit dim_players; unresolved ids become unmapped
        -- (or ambiguous-name when the raw name collides within the match).
        CASE
            WHEN g.player_identity_status_input = 'needs_review' THEN 'needs_review'
            WHEN g.player_hltv_id IS NOT NULL AND dp.hltv_player_id IS NOT NULL THEN 'mapped'
            WHEN g.player_hltv_id IS NULL AND nc.distinct_steam_count > 1 THEN 'ambiguous-name'
            ELSE 'unmapped'
        END AS identity_status,
        g.player_team_hltv_id,
        COALESCE(dt.canonical_team_name, ptcn.team_canonical_name) AS team_canonical_name,
        prn.player_raw_name,
        pcl.player_clan_name
    FROM grouped AS g
    LEFT JOIN picked_canonical_name AS pcn
        ON g.match_id = pcn.match_id
        AND g.map_partition = pcn.map_partition
        AND g.player_steam_id = pcn.player_steam_id
    LEFT JOIN picked_team_canonical_name AS ptcn
        ON g.match_id = ptcn.match_id
        AND g.map_partition = ptcn.map_partition
        AND g.player_steam_id = ptcn.player_steam_id
    LEFT JOIN picked_raw_name AS prn
        ON g.match_id = prn.match_id
        AND g.map_partition = prn.map_partition
        AND g.player_steam_id = prn.player_steam_id
    LEFT JOIN picked_clan_name AS pcl
        ON g.match_id = pcl.match_id
        AND g.map_partition = pcl.map_partition
        AND g.player_steam_id = pcl.player_steam_id
    LEFT JOIN dim_players_ref AS dp
        ON g.player_hltv_id = dp.hltv_player_id
    LEFT JOIN dim_team_ref AS dt
        ON g.player_team_hltv_id = dt.hltv_team_id
    LEFT JOIN name_collision AS nc
        ON g.match_id = nc.match_id
        AND prn.player_raw_name = nc.player_raw_name
    """

    with registered_refs(con, "_dpi_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[dim_player_identity] Window {window_start}..{window_end}: "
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
            model_name="dim_player_identity",
        )

    return arrow_table
