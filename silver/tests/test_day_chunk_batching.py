"""player_states writes the chunks of a match_date in bounded batches, one Delta commit per batch.

Why: every Delta commit loads the table snapshot first (2.5-8 s over S3); a date with 45 matches
used to cost 45 commits. Rule under test (``PlayerStatesDuckDBPipeline._WRITE_BATCH_ROWS``, the row bound of a batch):

* chunks of one match_date are buffered and written together once the row bound is
  held, at a date change, and at the end of the run;
* a batch holds at most that many rows unless one chunk alone is larger;
* the rows in the table are the same as with one commit per chunk (bound 1).

Expected commit counts below are worked out from the rule, not read from the code.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import List, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_base_pipeline import DuckDBBaseEntityPipeline
from silver.pipeline.duckdb_entity_pipelines import DayChunkBatcher, PlayerStatesDuckDBPipeline

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"


def _chunk(day: str, match_id: int, rows: int, start: int = 0) -> pa.Table:
    return pa.table(
        {
            "match_date": pa.array([date.fromisoformat(day)] * rows, pa.date32()),
            "match_id": pa.array([match_id] * rows, pa.int64()),
            "tick": pa.array(range(start, start + rows), pa.int64()),
        }
    )


def _shape(batches: List[Tuple[str, pa.Table]]) -> List[Tuple[str, List[int]]]:
    return [(day, sorted(set(t.column("match_id").to_pylist()))) for day, t in batches]


# ---------------------------------------------------------------------------
# The batching rule on its own
# ---------------------------------------------------------------------------


def test_unset_bound_releases_every_chunk_on_its_own():
    batcher = DayChunkBatcher(None)
    released = batcher.add("2026-04-11", _chunk("2026-04-11", 1, 3))
    released += batcher.add("2026-04-11", _chunk("2026-04-11", 2, 3))
    released += batcher.drain()
    assert _shape(released) == [("2026-04-11", [1]), ("2026-04-11", [2])]


def test_chunks_of_one_date_are_held_until_the_row_bound_would_be_exceeded():
    batcher = DayChunkBatcher(10)
    out = []
    out += batcher.add("2026-04-11", _chunk("2026-04-11", 1, 4))  # 4 held
    out += batcher.add("2026-04-11", _chunk("2026-04-11", 2, 4))  # 8 held
    assert out == []
    out += batcher.add("2026-04-11", _chunk("2026-04-11", 3, 4))  # 12 > 10: release 1+2, hold 3
    assert _shape(out) == [("2026-04-11", [1, 2])]
    assert out[0][1].num_rows == 8
    out += batcher.drain()
    assert _shape(out) == [("2026-04-11", [1, 2]), ("2026-04-11", [3])]


def test_a_batch_that_reaches_the_bound_exactly_is_released_at_once():
    batcher = DayChunkBatcher(8)
    out = batcher.add("2026-04-11", _chunk("2026-04-11", 1, 4))
    out += batcher.add("2026-04-11", _chunk("2026-04-11", 2, 4))
    assert _shape(out) == [("2026-04-11", [1, 2])]
    assert batcher.drain() == []


def test_a_chunk_larger_than_the_bound_is_written_alone_and_never_split():
    batcher = DayChunkBatcher(5)
    out = batcher.add("2026-04-11", _chunk("2026-04-11", 1, 2))
    out += batcher.add("2026-04-11", _chunk("2026-04-11", 2, 9))
    out += batcher.add("2026-04-11", _chunk("2026-04-11", 3, 2))
    out += batcher.drain()
    assert _shape(out) == [("2026-04-11", [1]), ("2026-04-11", [2]), ("2026-04-11", [3])]
    assert [t.num_rows for _, t in out] == [2, 9, 2]


def test_a_batch_never_mixes_dates():
    batcher = DayChunkBatcher(100)
    out = batcher.add("2026-04-11", _chunk("2026-04-11", 1, 2))
    out += batcher.add("2026-04-12", _chunk("2026-04-12", 2, 2))
    out += batcher.drain()
    assert _shape(out) == [("2026-04-11", [1]), ("2026-04-12", [2])]


def test_a_chunk_with_another_schema_is_not_concatenated_with_the_held_ones():
    batcher = DayChunkBatcher(100)
    other = _chunk("2026-04-11", 2, 2).append_column("extra", pa.array([1, 2], pa.int64()))
    out = batcher.add("2026-04-11", _chunk("2026-04-11", 1, 2))
    out += batcher.add("2026-04-11", other)
    out += batcher.drain()
    assert _shape(out) == [("2026-04-11", [1]), ("2026-04-11", [2])]


def test_rows_keep_their_arrival_order_inside_a_batch():
    batcher = DayChunkBatcher(100)
    batcher.add("2026-04-11", _chunk("2026-04-11", 1, 3, start=0))
    batcher.add("2026-04-11", _chunk("2026-04-11", 2, 3, start=100))
    (_, table), = batcher.drain()
    assert table.column("tick").to_pylist() == [0, 1, 2, 100, 101, 102]


# ---------------------------------------------------------------------------
# The player_states chunk loop on a local Delta table
# ---------------------------------------------------------------------------


class _ChunkLoopPipeline(DuckDBBaseEntityPipeline):
    """player_states' real chunk loop and day writer over canned chunk tables."""

    _run_chunked = PlayerStatesDuckDBPipeline._run_chunked
    _write_day_chunk_to_delta = PlayerStatesDuckDBPipeline._write_day_chunk_to_delta

    def __init__(self, con, config, chunks):
        super().__init__(
            con, config, "player_states", match_date_start="2026-04-11", match_date_end="2026-04-13"
        )
        self._chunks = {(day, mid): table for day, mid, table in chunks}
        self._cached_chunk_specs = [(day, mid) for day, mid, _ in chunks]

    def _load_arrow_chunk(self, match_date_value, match_id_value):
        return self._chunks[(match_date_value, match_id_value)]

    def _register_team_round_time_chunk(self, match_date_value, match_id_value):
        return False

    def _release_team_round_time_chunk(self):
        pass

    def _ensure_non_players(self, match_date_value):
        pass

    def _build_projected_source_sql(self, source_relation, with_team_round_time=False):
        return f"SELECT * FROM {source_relation}"

    def _build_transform_sql(self, source_table):
        return f"SELECT * FROM {source_table}"


CHUNKS = [
    ("2026-04-11", 1001, _chunk("2026-04-11", 1001, 4, 0)),
    ("2026-04-11", 1002, _chunk("2026-04-11", 1002, 4, 100)),
    ("2026-04-11", 1003, _chunk("2026-04-11", 1003, 4, 200)),
    ("2026-04-12", 2001, _chunk("2026-04-12", 2001, 4, 300)),
    ("2026-04-12", 2002, _chunk("2026-04-12", 2002, 4, 400)),
]


def _run(tmp_path: Path, max_rows: int, chunks=CHUNKS) -> Tuple[DeltaTable, PlayerStatesDuckDBPipeline]:
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    con = duckdb.connect(":memory:")
    con.execute("CREATE VIEW source_view AS SELECT DATE '2026-04-11' AS match_date, 1::BIGINT AS match_id, 1::BIGINT AS tick")
    pipeline = _ChunkLoopPipeline(con, config, chunks)
    pipeline._WRITE_BATCH_ROWS = max_rows
    pipeline._run_chunked("source_view", write_output=True, output_path=str(tmp_path))
    return DeltaTable(str(tmp_path / "player_states")), pipeline


def _rows(table: DeltaTable) -> List[Tuple[int, int]]:
    data = table.to_pyarrow_table()
    return sorted(zip(data.column("match_id").to_pylist(), data.column("tick").to_pylist()))


def test_bound_of_one_row_commits_once_per_chunk(tmp_path):
    table, _ = _run(tmp_path, 1)
    assert table.version() + 1 == 5  # 5 chunks, 5 commits


def test_bound_batches_the_chunks_of_each_date(tmp_path):
    # 4 rows per chunk, bound 8: date 04-11 -> [1001,1002] + [1003], date 04-12 -> [2001,2002].
    table, pipeline = _run(tmp_path, 8)
    assert table.version() + 1 == 3
    assert pipeline.stats["silver_record_count"] == 20


def test_large_bound_commits_once_per_date(tmp_path):
    table, _ = _run(tmp_path, 1_000_000)
    assert table.version() + 1 == 2


@pytest.mark.parametrize("max_rows", [1, 4, 8, 12, 1_000_000])
def test_rows_are_the_same_whatever_the_bound(tmp_path, max_rows):
    expected = sorted(
        (mid, tick)
        for _, mid, chunk in CHUNKS
        for tick in chunk.column("tick").to_pylist()
    )
    table, _ = _run(tmp_path, max_rows)
    assert _rows(table) == expected


def test_first_batch_of_a_date_replaces_the_date_and_leaves_other_dates(tmp_path):
    # An earlier build left rows under 04-11 (a map that no longer exists) and under 04-14 (outside the run).
    stale = [
        ("2026-04-11", 9001, _chunk("2026-04-11", 9001, 3, 900)),
        ("2026-04-14", 9002, _chunk("2026-04-14", 9002, 3, 950)),
    ]
    _run(tmp_path, 1, chunks=stale)
    table, _ = _run(tmp_path, 8, chunks=CHUNKS[:3])
    rows = _rows(table)
    assert (9001, 900) not in rows  # 04-11 was replaced by this run
    assert (9002, 950) in rows  # 04-14 untouched
    assert len([r for r in rows if r[0] in (1001, 1002, 1003)]) == 12


def test_a_chunk_without_rows_is_not_written(tmp_path):
    chunks = [CHUNKS[0], ("2026-04-11", 1002, _chunk("2026-04-11", 1002, 0)), CHUNKS[2]]
    table, pipeline = _run(tmp_path, 1_000_000, chunks=chunks)
    assert table.version() + 1 == 1
    assert pipeline.stats["silver_record_count"] == 8


def test_failure_in_a_chunk_names_the_chunk(tmp_path):
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    pipeline = _ChunkLoopPipeline(duckdb.connect(":memory:"), config, CHUNKS)
    pipeline._WRITE_BATCH_ROWS = 100
    pipeline._cached_chunk_specs = [("2026-04-11", 1001), ("2026-04-11", 4242)]
    with pytest.raises(RuntimeError, match="match_date=2026-04-11, match_id=4242"):
        pipeline._run_chunked("source_view", write_output=True, output_path=str(tmp_path))


def test_default_bound_is_a_positive_row_count():
    assert PlayerStatesDuckDBPipeline._WRITE_BATCH_ROWS >= 1
