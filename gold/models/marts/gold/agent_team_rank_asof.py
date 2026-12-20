"""
agent_team_rank_asof — HLTV world-rank as-of interval bridge.

Converts point-in-time fact_team_rankings snapshots (one row per
(snapshot_date, hltv_team_id)) into a validity-interval dimension: one row per
(hltv_team_id, valid_from) with an open [valid_from, valid_to) interval built
via LEAD(snapshot_date) over each team's snapshot history. The most recent
snapshot per team gets an open-ended interval (valid_to = 9999-12-31) so a
current/future match_date still resolves.

Consumers (agent_team_round / agent_team_map) join on:
    opponent_hltv_id = hltv_team_id
    AND valid_from <= match_date
    AND match_date < valid_to
which is equivalent to "the latest ranking snapshot with snapshot_date <=
match_date" — a same-day snapshot is considered valid (see AC). This is a
deliberate scope choice for this BI/agent-facing tier bucket (coarse
top10/top20/top30/top50/ranked_other bands), distinct from the strict `<`
same-day-exclusion policy used by leakage-sensitive ML feature joins
elsewhere (see ml/player_strength_rating/docs/hltv_metadata_trino_access.md)
-- flagged here for reviewer visibility, not silently reused.

Static full-refresh dimension: no match_date window, rebuilt from the
complete fact_team_rankings history every run. The valid_to LEAD computation
is a pure function of upstream snapshot rows, so re-running with unchanged
upstream data reproduces byte-identical valid_to values (idempotent rebuild).

Team-only (no player ranking, no prediction) -- see dim_team.py
for the identical platform_pg ATTACH pattern this model follows.
"""

import os

from cs_platform_common.platform_pg import PlatformPgSettings, attach_platform_pg
from gold_pipeline.delta_writer import get_storage_options
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold"])

    delta_path = os.environ.get(
        "GOLD_AGENT_TEAM_RANK_ASOF_DELTA_PATH",
        gold_delta_path("agent_team_rank_asof"),
    )
    storage_options = get_storage_options()

    # agent_team_rank_asof is a static as-of dimension -- import write_deltalake
    # directly for unpartitioned full-overwrite (write_gold_delta always uses a
    # match_date partition, which does not apply to this table's grain).
    from cs_platform_common.lake_access import writer_post_commit_properties  # noqa: E402
    from deltalake import write_deltalake  # noqa: E402
    import duckdb  # noqa: E402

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

    -- Step 1: Raw fact_team_rankings snapshots (hltv_world_rank is NOT NULL
    -- upstream per silver/postgres_schema.sql; valve_ranking is nullable).
    ranking_snapshots AS (
        SELECT
            r.hltv_team_id,
            r.snapshot_date  AS valid_from,
            r.hltv_world_rank AS world_rank,
            r.valve_ranking   AS valve_ranking
        FROM platform_pg.hltv_metadata_bronze.fact_team_rankings AS r
        WHERE r.hltv_team_id  IS NOT NULL
          AND r.snapshot_date IS NOT NULL
    ),

    -- Step 2: Defensive dedupe guard on (hltv_team_id, snapshot_date). The
    -- upstream uk_fact_team_rankings_snapshot UNIQUE constraint already
    -- enforces this; this QUALIFY is a no-op today and only protects against
    -- a future relaxation of that constraint. Picks ONE whole, coherent row
    -- per (hltv_team_id, valid_from) via ROW_NUMBER -- not independent
    -- MAX(world_rank) / MAX(valve_ranking) aggregates, which could pair a
    -- world_rank from one duplicate row with a valve_ranking from a
    -- different one if the constraint were ever relaxed. Deterministic
    -- tie-break: best (lowest) world_rank first, then lowest valve_ranking
    -- (NULLs last), so a re-run always keeps the same row.
    deduped_snapshots AS (
        SELECT
            hltv_team_id,
            valid_from,
            world_rank,
            valve_ranking
        FROM ranking_snapshots
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY hltv_team_id, valid_from
            ORDER BY world_rank ASC, valve_ranking ASC NULLS LAST
        ) = 1
    ),

    -- Step 3: Turn point snapshots into open [valid_from, valid_to) intervals.
    -- valid_to = the next snapshot's valid_from for this team, or a
    -- far-future sentinel for the most recent snapshot (open-ended /
    -- "current as of the last known ranking").
    intervals AS (
        SELECT
            hltv_team_id,
            valid_from,
            world_rank,
            valve_ranking,
            COALESCE(
                LEAD(valid_from) OVER (PARTITION BY hltv_team_id ORDER BY valid_from),
                DATE '9999-12-31'
            ) AS valid_to
        FROM deduped_snapshots
    )

    -- Step 4: Graduated rank_tier. 'unranked' cannot occur in-table today
    -- (world_rank is NOT NULL upstream) but is included in the CASE for
    -- symmetry with the downstream COALESCE(rank_tier, 'unranked') fallback
    -- applied when no as-of row is found at all (no snapshot <= match_date).
    SELECT
        hltv_team_id,
        valid_from,
        valid_to,
        world_rank,
        valve_ranking,
        CASE
            WHEN world_rank IS NULL     THEN 'unranked'
            WHEN world_rank <= 10       THEN 'top10'
            WHEN world_rank <= 20       THEN 'top20'
            WHEN world_rank <= 30       THEN 'top30'
            WHEN world_rank <= 50       THEN 'top50'
            ELSE                             'ranked_other'
        END AS rank_tier
    FROM intervals
    ORDER BY hltv_team_id, valid_from
    """

    arrow_table = con.sql(sql).arrow().read_all()
    print(f"[agent_team_rank_asof] {arrow_table.num_rows} rows", flush=True)

    # Static as-of dimension -- full table overwrite, no match_date partitioning.
    # schema_mode="overwrite": same intentional asymmetry as dim_team.py (static
    # full-refresh dims tolerate schema changes silently; deliberate, reviewed
    # dim schema changes should not be blocked by a schema-drift error).
    write_deltalake(
        delta_path,
        arrow_table,
        mode="overwrite",
        schema_mode="overwrite",
        storage_options=storage_options,
        post_commithook_properties=writer_post_commit_properties(),
    )
    print(
        f"[agent_team_rank_asof] Delta write complete: {arrow_table.num_rows} rows -> {delta_path}",
        flush=True,
    )

    # Detach platform_pg to keep connection clean. Narrowed to duckdb's own
    # exception type (not a bare `except Exception`) so an unrelated
    # cleanup-path bug is never silently masked -- DETACH failing with a
    # duckdb.Error here is expected/harmless (e.g. platform_pg was never
    # successfully attached, or the connection is already torn down) and
    # deliberately non-fatal, since this runs after the Delta write already
    # succeeded.
    try:
        con.execute("DETACH platform_pg")
    except duckdb.Error:
        pass

    return arrow_table
