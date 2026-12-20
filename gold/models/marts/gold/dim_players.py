"""
dim_players - DuckDB + Delta write
Converted from dim_players.sql (Trino, platform database catalog) to DuckDB Python model.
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
        "GOLD_DIM_PLAYERS_DELTA_PATH",
        gold_delta_path("dim_players"),
    )
    storage_options = get_storage_options()

    # dim_players is a static dimension — import write_deltalake directly for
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

    -- Step 1: dim_players authoritative snapshot, ranked most-recent per id
    dim_players_authority AS (
        SELECT hltv_player_id, nickname AS authority_nickname
        FROM (
            SELECT dp.hltv_player_id, dp.nickname,
                ROW_NUMBER() OVER (
                    PARTITION BY dp.hltv_player_id
                    ORDER BY dp.updated_at DESC NULLS LAST, dp.nickname ASC
                ) AS rn
            FROM platform_pg.hltv_metadata_bronze.dim_players AS dp
            WHERE dp.hltv_player_id IS NOT NULL
              AND dp.nickname        IS NOT NULL
              AND TRIM(dp.nickname)  <> ''
        ) AS ranked
        WHERE rn = 1
    ),

    -- Step 2: All nickname observations from bridge_team_players (roster history)
    roster_nickname_obs AS (
        SELECT
            btp.hltv_player_id, btp.player_nickname AS nickname,
            btp.start_date, btp.updated_at
        FROM platform_pg.hltv_metadata_bronze.bridge_team_players AS btp
        WHERE btp.hltv_player_id   IS NOT NULL
          AND btp.player_nickname  IS NOT NULL
          AND TRIM(btp.player_nickname) <> ''
    ),

    -- Step 3: Pick the most-recent roster nickname per id (rename-safe fallback)
    most_recent_roster_nickname AS (
        SELECT hltv_player_id, nickname AS most_recent_roster_nickname
        FROM (
            SELECT hltv_player_id, nickname,
                ROW_NUMBER() OVER (
                    PARTITION BY hltv_player_id
                    ORDER BY start_date DESC NULLS LAST, updated_at DESC NULLS LAST, nickname ASC
                ) AS rn
            FROM roster_nickname_obs
        ) AS ranked
        WHERE rn = 1
    ),

    -- Step 4: Resolver-confirmed nicknames from player_steam_identities (alias source)
    steam_identity_aliases AS (
        SELECT psi.hltv_player_id, psi.canonical_nickname AS nickname
        FROM platform_pg.identity_resolution.player_steam_identities AS psi
        WHERE psi.hltv_player_id    IS NOT NULL
          AND psi.canonical_nickname IS NOT NULL
          AND TRIM(psi.canonical_nickname) <> ''
    ),

    -- Step 5: All distinct observed nicknames per id (for the alias set)
    all_observed_nicknames AS (
        SELECT hltv_player_id, authority_nickname AS observed_nickname FROM dim_players_authority
        UNION
        SELECT hltv_player_id, nickname FROM roster_nickname_obs
        UNION
        SELECT hltv_player_id, nickname FROM steam_identity_aliases
    ),

    -- Step 6: All hltv_player_ids from any source
    all_player_ids AS (
        SELECT hltv_player_id FROM dim_players_authority
        UNION
        SELECT hltv_player_id FROM most_recent_roster_nickname
    ),

    -- Step 7: Build the alias array per player
    nickname_aliases_array AS (
        SELECT hltv_player_id,
            ARRAY_AGG(DISTINCT observed_nickname ORDER BY observed_nickname) AS nickname_aliases
        FROM all_observed_nicknames
        GROUP BY hltv_player_id
    )

    -- Step 8: Final output — one row per hltv_player_id
    SELECT
        pid.hltv_player_id,
        COALESCE(dpa.authority_nickname, mrrn.most_recent_roster_nickname) AS canonical_nickname,
        CASE
            WHEN dpa.authority_nickname IS NOT NULL THEN 'dim_players'
            WHEN mrrn.most_recent_roster_nickname IS NOT NULL THEN 'most_recent_roster'
            ELSE 'unknown'
        END AS canonical_name_source,
        COALESCE(naa.nickname_aliases, ARRAY[]::varchar[]) AS nickname_aliases
    FROM all_player_ids AS pid
    LEFT JOIN dim_players_authority        AS dpa  ON pid.hltv_player_id = dpa.hltv_player_id
    LEFT JOIN most_recent_roster_nickname  AS mrrn ON pid.hltv_player_id = mrrn.hltv_player_id
    LEFT JOIN nickname_aliases_array       AS naa  ON pid.hltv_player_id = naa.hltv_player_id
    """

    arrow_table = relation_to_arrow(con.sql(sql))
    print(f"[dim_players] {arrow_table.num_rows} rows", flush=True)

    # dim_players is a static dimension — full table overwrite, no match_date partitioning.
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
    print(f"[dim_players] Delta write complete: {arrow_table.num_rows} rows -> {delta_path}", flush=True)

    # Detach platform_pg to keep connection clean
    try:
        con.execute("DETACH platform_pg")
    except Exception:
        pass

    return arrow_table
