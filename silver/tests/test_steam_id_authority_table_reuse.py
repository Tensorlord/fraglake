"""The SteamID authority Delta table is opened once per pipeline run.

``run()`` builds the transform SQL up front (``_ensure_authoritative_player_states_view``
opens the authority table) and the day-batch loop then loads each day's authority
rows (``_load_authoritative_day``). Both reads must share one open table handle:
every ``DeltaTable(...)`` open replays the whole Delta log, which costs seconds
against the object store. Reuse changes no output, so the written rows are
compared with a run that is forced to open the table twice.
"""

from __future__ import annotations

from pathlib import Path

import deltalake
import duckdb
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import KillEventsDuckDBPipeline

from duckdb_golden_helpers import (
    build_authoritative_player_states_rows,
    build_kill_events_bronze_table,
    content_hash,
    make_local_config,
    read_back_sorted_rows,
    write_authoritative_player_states,
    write_bronze_table,
)

KILL_SORT_COLUMNS = ["tick", "killer_steam_id", "victim_steam_id"]


@pytest.fixture
def opened_paths(monkeypatch):
    """Record the path of every ``deltalake.DeltaTable(...)`` constructed by the pipeline."""
    paths = []

    class RecordingDeltaTable(DeltaTable):
        def __init__(self, table_uri, *args, **kwargs):
            paths.append(Path(str(table_uri)).name)
            super().__init__(table_uri, *args, **kwargs)

    monkeypatch.setattr(deltalake, "DeltaTable", RecordingDeltaTable)
    return paths


def _run_kill_events(tmp_path, out_name, *, reopen_authority_per_read):
    bronze_root = tmp_path / "bronze"
    if not bronze_root.exists():
        write_bronze_table(bronze_root, "kill_events", build_kill_events_bronze_table())
        write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    pipeline = KillEventsDuckDBPipeline(duckdb.connect(":memory:"), make_local_config(bronze_root))
    if reopen_authority_per_read:
        # Reproduce the previous behaviour: every read opens its own table handle.
        real_get = pipeline._get_authoritative_delta_table
        pipeline._get_authoritative_delta_table = lambda: (
            setattr(pipeline, "_authoritative_delta_table", None) or real_get()
        )
    out = tmp_path / out_name
    pipeline.run(write_output=True, output_path=str(out))
    rows = read_back_sorted_rows(out / "kill_events", KILL_SORT_COLUMNS)
    return pipeline, rows


def test_authority_table_is_opened_once_per_run(tmp_path, opened_paths):
    _run_kill_events(tmp_path, "silver_out", reopen_authority_per_read=False)

    assert opened_paths.count("player_states") == 1


def test_authority_table_reuse_does_not_change_output(tmp_path):
    shared, shared_rows = _run_kill_events(tmp_path, "out_shared", reopen_authority_per_read=False)
    reopened, reopened_rows = _run_kill_events(tmp_path, "out_reopened", reopen_authority_per_read=True)

    assert shared_rows and content_hash(shared_rows) == content_hash(reopened_rows)
    assert shared.stats["silver_record_count"] == reopened.stats["silver_record_count"]
    assert shared.stats["steam_id_repair"] == reopened.stats["steam_id_repair"]
