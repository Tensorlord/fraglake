"""The maps of the held matches, read from silver.

A held match (one of its players has no HLTV identity) has an ``unresolved_player`` row in
``silver.dq_rejected_maps`` for every map. The list covers every date of the lake, not a run's
window, so it is read from the silver path of the run also when the run's window comes from a
local directory.
"""

from __future__ import annotations

import duckdb
import pyarrow as pa
from cs_platform_common.lake_access import sql_string_literal

from gold_pipeline.delta_writer import relation_to_arrow
from gold_pipeline.duckdb_paths import silver_delta_path


def read_held_maps(con: duckdb.DuckDBPyConnection) -> pa.Table:
    """One row (match_id, map_partition, match_date) per held map, as silver holds it now.

    ``con`` needs the lake's S3 secret for an ``s3://`` silver path.
    """
    path = sql_string_literal(silver_delta_path("dq_rejected_maps"))
    return relation_to_arrow(
        con.sql(
            "SELECT DISTINCT CAST(match_id AS BIGINT) AS match_id, "
            "CAST(map_partition AS BIGINT) AS map_partition, "
            "CAST(match_date AS DATE) AS match_date "
            f"FROM delta_scan({path}) WHERE rejection_reason = 'unresolved_player'"
        )
    )
