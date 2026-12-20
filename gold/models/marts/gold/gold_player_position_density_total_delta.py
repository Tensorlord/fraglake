"""
gold_player_position_density_total_delta - Delta publish for the
gold_player_position_density_total lifetime rollup.

``gold_player_position_density_total`` (models/marts/gold/gold_player_position_density_total.sql)
is a plain config(materialized='table') SQL model that aggregates
``gold_player_position_density`` across ALL match_dates into a lifetime
per-(player, map, side) heatmap. dbt-duckdb only ever materializes a plain
``table`` model into the local ephemeral ``.duckdb`` file -- it never writes
that data to Delta/S3. This model publishes it to the physical Delta
location ``gold_delta_path("gold_player_position_density_total")`` (see
below), where a consumer reading ``main.gold.gold_player_position_density_total``
through DuckDB ``delta_scan`` over the lake finds it. There is no current
consumer: the only one was the Trino Evidence radar page (removed),
and no ``dashboards/`` page reads this table. Whether this model stays is
decided separately.

This model is a thin passthrough: it refs the ``gold_player_position_density_total``
SQL model and writes its rows to that Delta location, unpartitioned
full-overwrite -- mirroring map_radar_calibration_delta.py's pattern for a
non-windowed table (lifetime rollup recomputed in full every run, no
match_date grain of its own -- write_gold_delta's windowed replace-predicate
does not apply here).

NOTE (test_plan09_phase0b_path_equivalence.py): like map_radar_calibration_delta.py,
this is a NAME-OVERRIDE model -- its own dbt node name deliberately differs
from the Delta table name it writes to. It cannot be named
"gold_player_position_density_total" (that name is already taken by the
gold_player_position_density_total SQL model; dbt requires unique node names
across models in one project). See that test file's ``_TABLE_NAME_OVERRIDES``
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

    # Physical Delta path is the same "gold_player_position_density_total"
    # table name Trino/Evidence already expect
    # (main.gold.gold_player_position_density_total) -- deliberately NOT
    # derived from this model's own file/node name, since the SQL model
    # already owns that logical name in the dbt DAG.
    delta_path = os.environ.get(
        "GOLD_PLAYER_POSITION_DENSITY_TOTAL_DELTA_PATH",
        gold_delta_path("gold_player_position_density_total"),
    )
    storage_options = get_storage_options()

    _refs = {
        "gold_player_position_density_total": dbt.ref("gold_player_position_density_total"),
    }

    with registered_refs(con, "_gppdt_", _refs):
        arrow_table = con.sql(
            "SELECT * FROM _gppdt_gold_player_position_density_total"
        ).arrow().read_all()
        print(
            f"[gold_player_position_density_total_delta] {arrow_table.num_rows} rows",
            flush=True,
        )

        # Lifetime rollup -- full overwrite every run, no match_date
        # partitioning (mirrors map_radar_calibration_delta.py; write_gold_delta
        # always enforces a match_date partition, which does not apply here).
        write_deltalake(
            delta_path,
            arrow_table,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=storage_options,
            post_commithook_properties=writer_post_commit_properties(),
        )
        print(
            f"[gold_player_position_density_total_delta] Delta write complete: "
            f"{arrow_table.num_rows} rows -> {delta_path}",
            flush=True,
        )

    return arrow_table
