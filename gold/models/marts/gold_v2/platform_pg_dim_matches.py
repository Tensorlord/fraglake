"""
============================================================================
platform_pg_dim_matches - gold_v2 mirror of the HLTV match table.
============================================================================
Same mirror rationale as platform_pg_dim_team: a dbt test runs in its own
connection and cannot rely on a platform_pg ATTACH, so the match-level fact it
needs (best_of, the maximum legal map partition of a match) is mirrored by a
Python model that attaches the platform database READ_ONLY through
cs_platform_common.platform_pg (no password in a hand-built DSN). Read by the singular DQ test
dq_map_partition_within_best_of. The Postgres table is
hltv_metadata_bronze.dim_matches (one row per hltv_match_id); the earlier
source name hltv_matches never existed.

Grain: one row per hltv_match_id. Static (no match_date window).
============================================================================
"""

from gold_pipeline.platform_pg_mirror import read_platform_pg

SQL = """
SELECT
    m.hltv_match_id,
    m.best_of
FROM platform_pg.hltv_metadata_bronze.dim_matches AS m
WHERE m.hltv_match_id IS NOT NULL
"""


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold_v2"])
    return read_platform_pg(con, SQL)
