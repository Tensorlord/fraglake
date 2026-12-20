"""
map_radar_calibration_delta - Delta publish for the map_radar_calibration seed

dbt-duckdb only ever materializes a ``seed`` into the local ephemeral
``.duckdb`` file -- it never writes seed data to Delta/S3. This model publishes
the seed to the physical Delta location
``gold_delta_path("map_radar_calibration")`` (see below), where a consumer
reading ``main.gold.map_radar_calibration`` through DuckDB ``delta_scan`` over
the lake finds it. There is no current consumer: the only one was the Trino
Evidence radar page (removed), and no ``dashboards/`` page reads
this table. Whether this model stays is an open decision.

This model is a thin passthrough: it refs the ``map_radar_calibration`` seed
and writes its rows to that Delta location, unpartitioned full-overwrite --
mirroring dim_players.py's static-dimension pattern (small reference table,
no match_date grain, safe to fully replace every run since the seed itself
is hand-maintained and rebuilt in full each time).

NOTE (test_plan09_phase0b_path_equivalence.py): this is the one model whose
own dbt node name deliberately differs from the Delta table name it writes
to -- it cannot be named "map_radar_calibration" (that name is already taken
by the map_radar_calibration seed; dbt requires unique node names across
seeds+models in one project). See that test file's ``_TABLE_NAME_OVERRIDES``
for the corresponding path-equivalence proof entry.
"""

import os

from gold_pipeline.delta_writer import get_storage_options
from gold_pipeline.model_bootstrap import registered_refs
from gold_pipeline.duckdb_paths import gold_delta_path


def model(dbt, con):
    from cs_platform_common.lake_access import writer_post_commit_properties  # noqa: E402
    from deltalake import write_deltalake  # noqa: E402

    dbt.config(materialized="table", tags=["gold"])

    # Physical Delta path is the same "map_radar_calibration" table name Trino/
    # Evidence already expect (main.gold.map_radar_calibration) -- deliberately
    # NOT derived from this model's own file/node name, since the seed itself
    # already owns that logical name in the dbt DAG.
    delta_path = os.environ.get(
        "MAP_RADAR_CALIBRATION_DELTA_PATH",
        gold_delta_path("map_radar_calibration"),
    )
    storage_options = get_storage_options()

    _refs = {"map_radar_calibration": dbt.ref("map_radar_calibration")}

    with registered_refs(con, "_mrc_", _refs):
        arrow_table = con.sql("SELECT * FROM _mrc_map_radar_calibration").arrow().read_all()
        print(f"[map_radar_calibration_delta] {arrow_table.num_rows} rows", flush=True)

        # Static reference table -- full overwrite, no match_date partitioning
        # (mirrors dim_players.py; write_gold_delta always enforces a
        # match_date partition, which does not apply here).
        write_deltalake(
            delta_path,
            arrow_table,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=storage_options,
            post_commithook_properties=writer_post_commit_properties(),
        )
        print(
            f"[map_radar_calibration_delta] Delta write complete: "
            f"{arrow_table.num_rows} rows -> {delta_path}",
            flush=True,
        )

    return arrow_table
