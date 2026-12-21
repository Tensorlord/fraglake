"""A silver window run reads each bronze table of the window from the lake once.

The window's bronze rows are read into run-local storage at the start (``window_sources``); identity
resolution, the registries, the schema probes, the row counts and the day reads of the entity
pipelines all read that copy. These tests build small local Delta bronze tables (two matches on the window's
day, one match on the next day, outside the window) and check, through the public readers:

* every table is read from the lake once per window, however many readers ask for it, and a table that cannot
  be read is not retried;
* the copy holds exactly the rows of the window, in memory or, past the memory budget, in a parquet file of the
  run's spill directory that is removed with the run;
* the readers of the entity pipelines see the same rows as a read of the Delta table, so the silver output of a
  run with window sources equals the output of a run without them, and no query of the run scans a bronze table
  that the window sources hold.

Expected rows come from the fixtures built here, not from the code under test.
"""

from __future__ import annotations

import threading
from datetime import date
from pathlib import Path
from typing import Any, List

import deltalake
import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pytest
from deltalake import DeltaTable

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY
from silver.pipeline.duckdb_runner import _window_source_paths
from silver.pipeline.window_sources import (
    open_window_sources,
    prefetch,
    scan_delta_window,
    source_relation,
    source_table,
)
from silver.pipeline import non_player_detection

from duckdb_golden_helpers import (
    PIPELINE_DIR,
    build_authoritative_player_states_rows,
    build_kill_events_bronze_table,
    build_round_events_bronze_table,
    make_local_config,
    read_back_sorted_rows,
    write_authoritative_player_states,
    write_bronze_table,
)

IN_WINDOW_DAY = date(2026, 4, 11)
OUT_OF_WINDOW_DAY = date(2026, 4, 12)
START = END = IN_WINDOW_DAY.isoformat()
# (match_id, match_date) of the three matches of the fixture: two inside the window, one after it.
MATCHES = ((1, IN_WINDOW_DAY), (2, IN_WINDOW_DAY), (3, OUT_OF_WINDOW_DAY))
# The (match_id, tick) keys of the kill rows of the window, which the fixture builder numbers 1000 and 2000.
WINDOW_KILL_KEYS = [(1, 1000), (1, 2000), (2, 1000), (2, 2000)]


def _clone(table: pa.Table, match_id: int, day: date) -> pa.Table:
    rows = table.num_rows
    for name, array in (
        ("match_id", pa.array([match_id] * rows, pa.int64())),
        ("match_date", pa.array([day] * rows, pa.date32())),
    ):
        table = table.set_column(table.schema.get_field_index(name), name, array)
    return table


def _for_each_match(table: pa.Table) -> pa.Table:
    return pa.concat_tables([_clone(table, match_id, day) for match_id, day in MATCHES])


def table_path(bronze_root: Path, name: str) -> str:
    return f"{bronze_root.as_posix()}/{name}/"


@pytest.fixture
def bronze_root(tmp_path: Path) -> Path:
    root = tmp_path / "bronze"
    write_bronze_table(root, "kill_events", _for_each_match(build_kill_events_bronze_table()))
    write_bronze_table(root, "round_events", _for_each_match(build_round_events_bronze_table()))
    write_authoritative_player_states(
        root,
        [
            {**row, "match_id": match_id, "match_date": day}
            for match_id, day in MATCHES
            for row in build_authoritative_player_states_rows()
        ],
    )
    return root


class CountingReader:
    """The sources' read function with a count of the lake reads, per table."""

    def __init__(self) -> None:
        self.paths: List[str] = []
        self._lock = threading.Lock()

    def __call__(self, cursor: Any, path: str, predicate: str):
        with self._lock:
            self.paths.append(path)
        return scan_delta_window(cursor, path, predicate)

    def count(self, path: str) -> int:
        return self.paths.count(path)


class RecordingConnection:
    """A DuckDB connection that keeps the SQL text of every statement run on it (not on its cursors)."""

    def __init__(self, inner: duckdb.DuckDBPyConnection) -> None:
        self._inner = inner
        self.statements: List[str] = []

    def execute(self, sql: str, parameters: Any = None):
        self.statements.append(sql)
        return self._inner.execute(sql) if parameters is None else self._inner.execute(sql, parameters)

    def __getattr__(self, name: str):
        return getattr(self._inner, name)


# ---------------------------------------------------------------------------
# The sources themselves
# ---------------------------------------------------------------------------

def test_each_table_is_read_from_the_lake_once_per_window(bronze_root):
    kills, rounds = table_path(bronze_root, "kill_events"), table_path(bronze_root, "round_events")
    reader = CountingReader()
    con = duckdb.connect(":memory:")
    with open_window_sources(
        con, match_date_start=START, match_date_end=END, paths=[kills, rounds, kills], reader=reader
    ):
        for _ in range(3):
            assert source_relation(con, kills, START, END) is not None
            assert source_relation(con, rounds, START, END) is not None
            assert source_table(con, kills, START, END) is not None
        prefetch(con, [kills, rounds], START, END)

    assert reader.count(kills) == 1
    assert reader.count(rounds) == 1


def test_a_table_nobody_prefetched_is_read_once_when_first_asked_for(bronze_root):
    kills = table_path(bronze_root, "kill_events")
    reader = CountingReader()
    con = duckdb.connect(":memory:")
    with open_window_sources(con, match_date_start=START, match_date_end=END, reader=reader):
        assert reader.count(kills) == 0
        first = source_relation(con, kills, START, END)
        second = source_relation(con, kills, START, END)

    assert first is not None and first == second
    assert reader.count(kills) == 1


def test_the_copy_holds_the_rows_of_the_window_only(bronze_root):
    kills = table_path(bronze_root, "kill_events")
    con = duckdb.connect(":memory:")
    with open_window_sources(con, match_date_start=START, match_date_end=END, paths=[kills]):
        relation = source_relation(con, kills, START, END)
        keys = con.execute(f"SELECT match_id, tick FROM {relation} ORDER BY 1, 2").fetchall()
        days = {row[0] for row in con.execute(f"SELECT DISTINCT match_date FROM {relation}").fetchall()}
        columns = [row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()]

    assert keys == WINDOW_KILL_KEYS
    assert days == {IN_WINDOW_DAY}
    # every column of the table is there, partition column included
    assert columns == [field.name for field in DeltaTable(kills).schema().fields]


def test_a_window_without_rows_gives_an_empty_table_with_the_columns(bronze_root):
    kills = table_path(bronze_root, "kill_events")
    con = duckdb.connect(":memory:")
    with open_window_sources(con, match_date_start="2030-01-01", match_date_end="2030-01-02", paths=[kills]):
        relation = source_relation(con, kills, "2030-01-01", "2030-01-02")
        assert relation is not None
        assert con.execute(f"SELECT COUNT(*) FROM {relation}").fetchone() == (0,)
        columns = [row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()]

    assert "killer_steam_id" in columns


def test_tables_past_the_memory_budget_stay_in_local_parquet_until_the_run_ends(bronze_root, tmp_path):
    kills = table_path(bronze_root, "kill_events")
    spill = tmp_path / "spill"
    con = duckdb.connect(":memory:")
    with open_window_sources(
        con, match_date_start=START, match_date_end=END, paths=[kills], spill_directory=str(spill),
        memory_budget_bytes=1,
    ) as sources:
        entry = sources.entry(kills)
        assert entry is not None and entry.spilled
        assert len(list(spill.rglob("*.parquet"))) == 1
        relation = source_relation(con, kills, START, END)
        keys = con.execute(f"SELECT match_id, tick FROM {relation} ORDER BY 1, 2").fetchall()

    assert keys == WINDOW_KILL_KEYS
    assert list(spill.rglob("*.parquet")) == []


def test_tables_inside_the_memory_budget_stay_in_memory(bronze_root, tmp_path):
    kills = table_path(bronze_root, "kill_events")
    spill = tmp_path / "spill"
    con = duckdb.connect(":memory:")
    with open_window_sources(
        con, match_date_start=START, match_date_end=END, paths=[kills], spill_directory=str(spill),
        memory_budget_bytes=1 << 30,
    ) as sources:
        entry = sources.entry(kills)
        assert entry is not None and not entry.spilled
        assert entry.rows == len(WINDOW_KILL_KEYS)

    assert list(spill.rglob("*.parquet")) == []


def test_a_table_that_cannot_be_read_goes_back_to_the_lake_and_is_not_retried(bronze_root):
    absent = table_path(bronze_root, "absent_table")
    kills = table_path(bronze_root, "kill_events")
    reader = CountingReader()
    con = duckdb.connect(":memory:")
    with open_window_sources(con, match_date_start=START, match_date_end=END, paths=[absent, kills], reader=reader) as s:
        assert source_relation(con, absent, START, END) is None
        reads_after_first_ask = reader.count(absent)
        assert source_relation(con, absent, START, END) is None
        assert source_table(con, absent, START, END) is None
        assert [failure.path for failure in s.failures()] == [absent]
        # the other table is unaffected
        assert source_relation(con, kills, START, END) is not None

    assert reads_after_first_ask >= 1
    assert reader.count(absent) == reads_after_first_ask


def test_readers_outside_the_run_or_of_another_window_read_the_lake(bronze_root):
    kills = table_path(bronze_root, "kill_events")
    con = duckdb.connect(":memory:")
    assert source_relation(con, kills, START, END) is None

    with open_window_sources(con, match_date_start=START, match_date_end=END, paths=[kills]):
        assert source_relation(con, kills, START, END) is not None
        assert source_relation(con, kills, START, "2026-04-30") is None
        assert source_relation(con, kills, None, None) is None
        assert source_relation(duckdb.connect(":memory:"), kills, START, END) is None

    assert source_relation(con, kills, START, END) is None
    attached = {row[0] for row in con.execute("SELECT database_name FROM duckdb_databases()").fetchall()}
    assert not any(name.startswith("_window_sources_") for name in attached)


def test_window_sources_need_a_window():
    with pytest.raises(ValueError):
        with open_window_sources(duckdb.connect(":memory:"), match_date_start=None, match_date_end=None):
            pass


def test_the_table_adapter_answers_the_reads_of_a_delta_table(bronze_root):
    kills = table_path(bronze_root, "kill_events")
    con = duckdb.connect(":memory:")
    delta_table = DeltaTable(kills)
    one_day = [("match_date", "=", START)]
    columns = ["match_id", "tick", "killer_steam_id"]
    with open_window_sources(con, match_date_start=START, match_date_end=END, paths=[kills]):
        adapter = source_table(con, kills, START, END)

        assert adapter.column_names == [field.name for field in delta_table.schema().fields]
        assert adapter.partition_days([("match_date", ">=", START), ("match_date", "<=", END)]) == [START]
        for match_id in (None, 2):
            expected = delta_table.to_pyarrow_table(
                partitions=one_day,
                columns=columns,
                filters=None if match_id is None else ds.field("match_id") == match_id,
            )
            actual = adapter.read_arrow(partitions=one_day, columns=columns, match_id=match_id)
            assert sorted(actual.to_pylist(), key=lambda row: (row["match_id"], row["tick"])) == sorted(
                expected.to_pylist(), key=lambda row: (row["match_id"], row["tick"])
            )
        # no row has match_id -1: the empty read the chunked pipelines use for the schema
        empty = adapter.read_arrow(partitions=one_day, columns=columns, match_id=-1)
        assert empty.num_rows == 0 and empty.column_names == columns


# ---------------------------------------------------------------------------
# The pipelines that read through the sources
# ---------------------------------------------------------------------------

RUN_TIME_COLUMNS = {"transformation_timestamp"}
KILL_SORT_COLUMNS = ["match_id", "tick", "killer_steam_id", "victim_steam_id"]


def _written_rows(output_root: Path, table: str, sort_columns: List[str]) -> List[dict]:
    rows = read_back_sorted_rows(output_root / table, sort_columns)
    return [{k: v for k, v in row.items() if k not in RUN_TIME_COLUMNS} for row in rows]


def _kill_events_pipeline(bronze_root: Path, con: Any):
    return DUCKDB_PIPELINE_REGISTRY["kill_events"](
        con, make_local_config(bronze_root), match_date_start=START, match_date_end=END
    )


class CountingDeltaTable(DeltaTable):
    """``DeltaTable`` that records the URI of every open."""

    opened: List[str] = []

    def __init__(self, table_uri, *args, **kwargs):
        type(self).opened.append(str(table_uri))
        super().__init__(table_uri, *args, **kwargs)


@pytest.mark.parametrize("memory_budget_bytes", [1 << 30, 1], ids=["in_memory", "local_parquet"])
def test_a_window_run_reads_each_bronze_table_once_and_writes_the_same_rows(
    bronze_root, tmp_path, monkeypatch, memory_budget_bytes
):
    kills, rounds = table_path(bronze_root, "kill_events"), table_path(bronze_root, "round_events")
    players = table_path(bronze_root, "player_states")

    # Without window sources: every reader goes to the Delta table as before.
    baseline = _kill_events_pipeline(bronze_root, duckdb.connect(":memory:"))
    baseline.run(write_output=True, output_path=str(tmp_path / "out_without"))
    expected = _written_rows(tmp_path / "out_without", "kill_events", KILL_SORT_COLUMNS)
    assert {row["match_id"] for row in expected} == {1, 2}

    CountingDeltaTable.opened = []
    monkeypatch.setattr(deltalake, "DeltaTable", CountingDeltaTable)
    reader = CountingReader()
    con = RecordingConnection(duckdb.connect(":memory:"))
    with open_window_sources(
        con, match_date_start=START, match_date_end=END, paths=[kills, players, rounds], reader=reader,
        spill_directory=str(tmp_path / "spill"), memory_budget_bytes=memory_budget_bytes,
    ):
        pipeline = _kill_events_pipeline(bronze_root, con)
        pipeline.run(write_output=True, output_path=str(tmp_path / "out_with"))
    monkeypatch.undo()

    written = _written_rows(tmp_path / "out_with", "kill_events", KILL_SORT_COLUMNS)
    assert written == expected
    # the table keeps the column order of the current output
    assert list(written[0]) == list(expected[0])
    assert pipeline.get_statistics()["bronze_record_count"] == baseline.get_statistics()["bronze_record_count"]

    # One lake read per table and window, however many readers used it ...
    for path in (kills, players, rounds):
        assert reader.count(path) == 1, path
    # ... no DeltaTable was opened on a bronze table ...
    assert [uri for uri in CountingDeltaTable.opened if bronze_root.as_posix() in uri] == []
    # ... and no statement of the run scanned a bronze table the sources hold.
    scans = [sql for sql in con.statements if "delta_scan" in sql]
    assert [sql for sql in scans for path in (kills, players, rounds) if path in sql] == []


def test_the_chunked_readers_see_the_same_days_as_a_delta_table_read(bronze_root):
    baseline = _kill_events_pipeline(bronze_root, duckdb.connect(":memory:"))
    expected_specs = baseline._discover_chunk_specs()
    expected_day = baseline._load_day_source(START)
    expected_authority = baseline._load_authoritative_day(START)

    con = duckdb.connect(":memory:")
    kills, players = table_path(bronze_root, "kill_events"), table_path(bronze_root, "player_states")
    with open_window_sources(con, match_date_start=START, match_date_end=END, paths=[kills, players]):
        pipeline = _kill_events_pipeline(bronze_root, con)
        assert pipeline._discover_chunk_specs() == expected_specs == ([(START, "1"), (START, "2")], 4)
        day = pipeline._load_day_source(START)
        # the day queried in place, as the streamed entities do
        day_sql = pipeline._get_delta_table().rows_sql([("match_date", "=", START)])
        queried = pa.Table.from_batches(con.execute(day_sql).fetch_record_batch(1000))
        authority = pipeline._load_authoritative_day(START)

    def ordered(table: pa.Table) -> List[dict]:
        return sorted(table.to_pylist(), key=lambda row: tuple(str(value) for value in row.values()))

    assert day.column_names == expected_day.column_names
    assert ordered(day) == ordered(expected_day)
    assert ordered(queried.select(expected_day.column_names)) == ordered(expected_day)
    assert authority.column_names == expected_authority.column_names
    assert ordered(authority) == ordered(expected_authority)


def test_the_non_player_pre_pass_reads_a_day_from_the_sources(bronze_root):
    position = pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])
    boundary_type = non_player_detection.FREEZE_END_EVENT_TYPE
    rows = [
        # (match_id, day, event_type, steam_id)
        (1, IN_WINDOW_DAY, boundary_type, 111),
        (1, IN_WINDOW_DAY, "player_hurt", 222),
        (2, IN_WINDOW_DAY, boundary_type, 333),
        (3, OUT_OF_WINDOW_DAY, boundary_type, 444),
    ]
    events = pa.Table.from_pylist(
        [
            {
                "match_date": day,
                "match_id": match_id,
                "map_partition": 1,
                "round_num": 1,
                "event_type": event_type,
                "tick": 100,
                "steam_id_64": steam_id,
                "team": 2,
                "position": {"x": 1.0, "y": 2.0, "z": 3.0},
            }
            for match_id, day, event_type, steam_id in rows
        ],
        schema=pa.schema(
            [
                ("match_date", pa.date32()),
                ("match_id", pa.int64()),
                ("map_partition", pa.int64()),
                ("round_num", pa.int64()),
                ("event_type", pa.string()),
                ("tick", pa.int64()),
                ("steam_id_64", pa.int64()),
                ("team", pa.int64()),
                ("position", position),
            ]
        ),
    )
    write_bronze_table(bronze_root, "player_event_states", events)
    events_path = table_path(bronze_root, "player_event_states")
    row_filter = ds.field("event_type").isin(list(non_player_detection.BOUNDARY_EVENT_TYPES))
    columns = non_player_detection.BOUNDARY_ROW_COLUMNS

    def day_rows(pipeline) -> List[dict]:
        table, reason = pipeline._bronze_day_rows("player_event_states", START, columns, row_filter)
        assert reason == ""
        return sorted(table.to_pylist(), key=lambda row: row["steam_id_64"])

    def team_event_states(con: Any):
        return DUCKDB_PIPELINE_REGISTRY["team_event_states"](
            con, make_local_config(bronze_root), match_date_start=START, match_date_end=END
        )

    expected = day_rows(team_event_states(duckdb.connect(":memory:")))
    assert [row["steam_id_64"] for row in expected] == [111, 333]

    con = duckdb.connect(":memory:")
    with open_window_sources(con, match_date_start=START, match_date_end=END, paths=[events_path]):
        assert day_rows(team_event_states(con)) == expected


# ---------------------------------------------------------------------------
# The tables a run reads up front
# ---------------------------------------------------------------------------

def test_the_run_reads_the_tables_of_its_entities_and_the_shared_ones_up_front():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))

    def names(entity_names: List[str], source: str = "player_states", layers: tuple = ("bronze",)) -> set:
        paths = _window_source_paths(
            entity_names,
            config=config,
            steam_id_authority_source=source,
            authority_layers=layers,
        )
        assert len(paths) == len(set(paths))
        return {path.rstrip("/").rsplit("/", 1)[-1] for path in paths}

    shared = {
        "round_events", "event_index", "freeze_time_changed_events", "kill_events", "player_states",
        "player_event_states",
    }
    assert names(["weapon_fire_events"]) == shared | {"weapon_fire_events"}
    # a bronze SteamID authority is read up front; a silver one is not a bronze read
    assert "economy_events" in names(["weapon_fire_events"], source="economy_events")
    assert "economy_events" not in names(["weapon_fire_events"], source="economy_events", layers=("silver",))
    # entities on different layers in one run: the bronze authority is read when any of them reads it
    assert "economy_events" in names(
        ["weapon_fire_events"], source="economy_events", layers=("silver", "bronze")
    )
    # the entity that works on silver reads the round rows and the two state tables of bronze
    assert names(["dq_rejected_maps"]) == shared | {"team_states"}
    # player_states reads the team round clock
    assert names(["player_states"]) == shared | {"team_states"}
    # availability reads four tables, none named like itself
    availability = names(["event_state_availability"])
    assert availability == shared | {"team_event_states"}
    assert "event_state_availability" not in availability
