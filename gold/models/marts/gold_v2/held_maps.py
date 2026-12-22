"""held_maps — gold_v2: the maps of the held matches, one row per map.

A held match (one of its players has no HLTV identity) is in the gold_v2 facts and
dimensions like any other. A consumer that leaves such matches out anti-joins this
table on (match_id, map_partition).

    replace_gold_table(read_held_maps(con))

Unlike the facts, the table holds no window: every run replaces it as a whole with
every held map of the lake, so a released match leaves it. With no held map it is
written with its schema and no row.

The one python terminal without a ref(): two runs may write the same prefix at once
(windows with different dates), and a whole table is not replaced per date like the
facts. The rows are therefore read from silver at write time, and read again when the
other run committed first (gold_pipeline.delta_writer.replace_gold_table).

Physical target: <gold_v2 prefix>/held_maps (gold_v2_delta_path()).
"""

import os

from gold_pipeline.delta_writer import get_storage_options, replace_gold_table
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.held_maps import read_held_maps


def model(dbt, con):
    # 'gold_v2_terminal' marks a python terminal model. Where the v2 driver builds
    # a window in two dbt processes (a Windows host, where a terminal sharing a
    # process with the int set SIGSEGVs after its write; or --phase), it selects
    # the terminals by this tag. EVERY gold_v2 python model must carry it (pinned
    # by gold/tests/test_gold_v2_build_chain.py).
    dbt.config(materialized="table", tags=["gold_v2", "gold_v2_terminal"])

    delta_path = os.environ.get(
        "HELD_MAPS_DELTA_PATH",
        gold_v2_delta_path("held_maps"),
    )
    # OVH credentials from the shared lake contract: raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    return replace_gold_table(
        lambda: read_held_maps(con),
        delta_path,
        storage_options=storage_options,
        model_name="held_maps",
    )
