"""
dim_team - DuckDB + Delta write
Converted from dim_team.sql (Trino, platform database catalog) to DuckDB Python model.
Uses DuckDB ATTACH (postgres_scanner) to read platform_pg.hltv_metadata_bronze and
platform_pg.identity_resolution tables from the local Postgres instance.
No match_date window — this dim is static, full-refresh only.
"""

import os

from cs_platform_common.platform_pg import PlatformPgSettings, attach_platform_pg
from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    delta_path = os.environ.get(
        "GOLD_DIM_TEAM_DELTA_PATH",
        gold_delta_path("dim_team"),
    )
    storage_options = get_storage_options()

    # dim_team is a static dimension — import write_deltalake directly for
    # unpartitioned full-overwrite (write_gold_delta always uses match_date partition).
    from cs_platform_common.lake_access import writer_post_commit_properties  # noqa: E402
    from deltalake import write_deltalake  # noqa: E402

    # Platform database connection (variables PLATFORM_PG_*, all required: no defaults). Attached
    # as a read-only DuckDB catalog; a failed ATTACH raises PlatformPgConnectionError without
    # DuckDB's message, which quotes the connection string including the password. The connection
    # is dbt's, so it is not closed here. enforce_tls=False: the host is the container network's
    # Postgres, outside the sslmode rule (``cs_platform_common.platform_pg``).
    platform_pg = PlatformPgSettings.from_environment(enforce_tls=False)
    con.execute("LOAD postgres")
    attach_platform_pg(
        con, platform_pg, alias="platform_pg", read_only=True, if_not_exists=True, close_on_failure=False
    )

    sql = """
    WITH

    -- Step 1: All team-name observations from dim_matches (team1 side)
    match_team1_names AS (
        SELECT
            m.team1_hltv_id   AS hltv_team_id,
            m.team1_name      AS team_name,
            m.match_datetime
        FROM platform_pg.hltv_metadata_bronze.dim_matches AS m
        WHERE m.team1_hltv_id IS NOT NULL
          AND m.team1_name    IS NOT NULL
          AND TRIM(m.team1_name) <> ''
    ),

    -- Step 2: All team-name observations from dim_matches (team2 side)
    match_team2_names AS (
        SELECT
            m.team2_hltv_id   AS hltv_team_id,
            m.team2_name      AS team_name,
            m.match_datetime
        FROM platform_pg.hltv_metadata_bronze.dim_matches AS m
        WHERE m.team2_hltv_id IS NOT NULL
          AND m.team2_name    IS NOT NULL
          AND TRIM(m.team2_name) <> ''
    ),

    -- Step 3: Union both sides
    match_team_names AS (
        SELECT hltv_team_id, team_name, match_datetime FROM match_team1_names
        UNION ALL
        SELECT hltv_team_id, team_name, match_datetime FROM match_team2_names
    ),

    -- Step 4: Pick the most-recent name per hltv_team_id from match history
    most_recent_match_name AS (
        SELECT hltv_team_id, team_name AS most_recent_match_team_name
        FROM (
            SELECT hltv_team_id, team_name,
                ROW_NUMBER() OVER (
                    PARTITION BY hltv_team_id
                    ORDER BY match_datetime DESC NULLS LAST, team_name ASC
                ) AS rn
            FROM match_team_names
        ) AS ranked
        WHERE rn = 1
    ),

    -- Step 5: dim_teams authoritative snapshot (current name per hltv_team_id)
    dim_teams_authority AS (
        SELECT dt.hltv_team_id, dt.team_name AS authority_team_name
        FROM platform_pg.hltv_metadata_bronze.dim_teams AS dt
        WHERE dt.hltv_team_id IS NOT NULL
          AND dt.team_name    IS NOT NULL
          AND TRIM(dt.team_name) <> ''
    ),

    -- Step 6: All distinct observed names per hltv_team_id (for alias set)
    all_observed_names AS (
        SELECT DISTINCT hltv_team_id, team_name AS observed_name
        FROM match_team_names
    ),

    -- Step 7: team_aliases — normalized alias set per hltv_team_id (for P2.2)
    alias_set AS (
        SELECT ta.hltv_team_id, ta.alias_normalized
        FROM platform_pg.identity_resolution.team_aliases AS ta
        WHERE ta.hltv_team_id IS NOT NULL
          AND ta.alias_normalized IS NOT NULL
          AND TRIM(ta.alias_normalized) <> ''
    ),

    -- Step 8: All hltv_team_ids from any source
    all_team_ids AS (
        SELECT DISTINCT hltv_team_id FROM dim_teams_authority
        UNION
        SELECT DISTINCT hltv_team_id FROM most_recent_match_name
    ),

    -- Step 9: Build alias array per team (official names + normalised aliases combined)
    official_names_array AS (
        SELECT hltv_team_id,
            ARRAY_AGG(DISTINCT observed_name ORDER BY observed_name) AS official_names
        FROM all_observed_names
        GROUP BY hltv_team_id
    ),

    alias_normalized_array AS (
        SELECT hltv_team_id,
            ARRAY_AGG(DISTINCT alias_normalized ORDER BY alias_normalized) AS alias_normalized_list
        FROM alias_set
        GROUP BY hltv_team_id
    )

    -- Step 10: Final output — one row per hltv_team_id
    SELECT
        tid.hltv_team_id,
        COALESCE(dta.authority_team_name, mrmn.most_recent_match_team_name) AS canonical_team_name,
        CASE
            WHEN dta.authority_team_name IS NOT NULL THEN 'dim_teams'
            WHEN mrmn.most_recent_match_team_name IS NOT NULL THEN 'most_recent_match'
            ELSE 'unknown'
        END AS canonical_name_source,
        COALESCE(ona.official_names, ARRAY[]::varchar[]) AS official_name_aliases,
        COALESCE(ana.alias_normalized_list, ARRAY[]::varchar[]) AS alias_normalized_list
    FROM all_team_ids AS tid
    LEFT JOIN dim_teams_authority     AS dta  ON tid.hltv_team_id = dta.hltv_team_id
    LEFT JOIN most_recent_match_name  AS mrmn ON tid.hltv_team_id = mrmn.hltv_team_id
    LEFT JOIN official_names_array    AS ona  ON tid.hltv_team_id = ona.hltv_team_id
    LEFT JOIN alias_normalized_array  AS ana  ON tid.hltv_team_id = ana.hltv_team_id
    """

    arrow_table = relation_to_arrow(con.sql(sql))
    print(f"[dim_team] {arrow_table.num_rows} rows", flush=True)

    # dim_team is a static dimension — full table overwrite, no match_date partitioning.
    # Use write_deltalake directly (not write_gold_delta which enforces match_date partition).
    #
    # schema_mode="overwrite": intentional asymmetry vs gold marts (which use write_gold_delta
    # with schema_mode=None, i.e. fail-on-schema-drift). Static full-refresh dims tolerate
    # schema changes silently so column additions/renames don't block builds. The trade-off is
    # that a downstream-breaking schema change will land without a loud error — acceptable here
    # because dim schema changes are always deliberate and code-reviewed.
    write_deltalake(
        delta_path,
        arrow_table,
        mode="overwrite",
        schema_mode="overwrite",  # silent schema evolution — intentional for static dim
        storage_options=storage_options,
        post_commithook_properties=writer_post_commit_properties(),
    )
    print(f"[dim_team] Delta write complete: {arrow_table.num_rows} rows -> {delta_path}", flush=True)

    # Detach platform_pg to keep connection clean
    try:
        con.execute("DETACH platform_pg")
    except Exception:
        pass

    return arrow_table
