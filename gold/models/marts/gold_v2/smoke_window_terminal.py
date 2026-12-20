"""smoke_window_terminal — TEMPORARY SMOKE / SCAFFOLDING (build-chain smoke, P0.2).

==============================================================================
This is NOT a real mart. It exists ONLY to prove the gold_v2 build chain
end-to-end (tag scoping, ref-only terminal, parallel prefix write) on one
window. The M2 tasks (.6-.18/.26/.28) build the real terminal marts and this
model is retired — do NOT build on it, do NOT treat its output as a contract.

Its only job is to exercise the mandated v2 build recipe (plan v3, DD16/DD18;
specs/_crosscutting.md "Write & build mechanics"):

    require_window_dates()
    -> dbt.ref() to v2 ints ONLY (never sources, never legacy gold)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER .arrow().read_all())
    -> write_gold_delta(replace_predicate on the match_date window)

Write target: the PARALLEL prefix warehouse/gold_v2/ on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options() — never
the repo's MinIO defaults, never the frozen legacy warehouse/gold/ prefix.
==============================================================================
"""

import os

from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates


def model(dbt, con):
    # tags: dbt merges the directory-level 'gold_v2' tag (dbt_project.yml), but
    # it is repeated here explicitly for grep-ability. 'gold_v2_terminal' is the
    # Phase-split marker: the v2 driver builds int-phase with
    # --exclude tag:gold_v2_terminal and terminal-phase with
    # --select tag:gold_v2_terminal in a SEPARATE dbt process, so no python
    # terminal ever shares a process with the full int set (deterministic
    # post-write SIGSEGV on Windows otherwise). EVERY gold_v2 python model must
    # carry this tag (pinned by gold/tests/test_gold_v2_build_chain.py).
    dbt.config(materialized="table", tags=["gold_v2", "gold_v2_terminal"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "SMOKE_WINDOW_TERMINAL_DELTA_PATH",
        gold_v2_delta_path("smoke_window_terminal"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    # Terminal models are ref-only (DD16): v2 ints/dims/targets, no sources.
    _refs = {
        "int_smoke__window_check": dbt.ref("int_smoke__window_check"),
    }
    sql = "SELECT * FROM _smoke_int_smoke__window_check"

    with registered_refs(con, "_smoke_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[smoke_window_terminal] Window {window_start}..{window_end}: "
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
            model_name="smoke_window_terminal",
        )

    return arrow_table
