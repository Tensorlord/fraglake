"""A silver run commits each output table once, at its end, the tables concurrently.

Why: a run used to commit a table once per date or batch. Rules under test:

* one Delta commit per output table and run; a window run replaces the dates of its window in that commit,
  also the dates it produced no row for, and no other date;
* a table with no row is not created, unless its rows are a complete result for the dates they cover;
* a table a commit creates has the properties of ``delta_table_properties.yaml``;
* a failed commit of one table fails the run; running the window again gives the result of a clean run;
* a step of a window run can have rows left out of a table's commit, which is then still one commit;
* a step of the run that reads a table the run writes reads the rows of this run, not the lake;
* runs of other date windows write the same tables, so creating a table also replaces the window only;
* a run that keeps a copy of its window has, per table, the lake table's columns and the window's rows:
  rows left out of the commit are not in the copy, and neither are the rows of rejected maps;
* in a window run the memory of a write does not grow with the rows it writes, also for dates that arrive one
  after another, and delta-rs still has every CPU for its threads.

Local Delta tables stand in for the lake. Expected rows and versions are worked out from the fixtures and the
rules, not read from the code.
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Sequence

import deltalake
import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import yaml
from deltalake import DeltaTable
from fake_lake_settings import FAKE_LAKE_ENVIRONMENT, fake_lake_settings

from silver.pipeline import delta_snapshots
from silver.pipeline import duckdb_runner as runner
from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY
from silver.pipeline.run_outputs import Replace, open_run_outputs

from duckdb_golden_helpers import (
    build_bomb_events_bronze_table,
    build_economy_events_bronze_table,
    build_round_events_bronze_table,
    make_local_config,
    write_bronze_table,
)

D1 = date(2026, 4, 11)
D2 = date(2026, 4, 12)
OUTSIDE = date(2026, 4, 20)
WINDOW = {"match_date_start": D1.isoformat(), "match_date_end": D2.isoformat()}
RUN_TIME_COLUMNS = {"transformation_timestamp"}
PROPERTIES_MANIFEST = Path(__file__).resolve().parent.parent / "pipeline" / "delta_table_properties.yaml"


# ---------------------------------------------------------------------------
# The outputs of a run on their own
# ---------------------------------------------------------------------------


def _rows(*rows) -> pa.Table:
    """``(match_date, v)`` rows."""
    return pa.table(
        {
            "match_date": pa.array([day for day, _ in rows], pa.date32()),
            "v": pa.array([v for _, v in rows], pa.int64()),
        }
    )


def _existing(uri: str, *rows) -> str:
    deltalake.write_deltalake(uri, _rows(*rows), partition_by=["match_date"])
    return uri


def _content(uri: str) -> list:
    table = DeltaTable(uri).to_pyarrow_table()
    return sorted(zip(table.column("match_date").to_pylist(), table.column("v").to_pylist()))


def _version(uri: str) -> int:
    return DeltaTable(uri).version()


def _stage(outputs, uri: str, data: pa.Table, owner: str = "entity", **options):
    options.setdefault("partition_by", ["match_date"])
    table = outputs.table(uri, owner=owner, **options)
    table.append(data)
    return table


def test_a_window_commit_replaces_the_window_of_each_table_in_one_commit(tmp_path):
    first = _existing(str(tmp_path / "first"), (D1, 1), (D2, 2), (OUTSIDE, 3))
    second = _existing(str(tmp_path / "second"), (D1, 1), (D2, 2), (OUTSIDE, 3))

    with open_run_outputs(**WINDOW) as outputs:
        table = _stage(outputs, first, _rows((D1, 10)), owner="a")
        table.append(pa.RecordBatchReader.from_batches(table.schema(), _rows((D1, 11)).to_batches()))
        _stage(outputs, second, _rows((D2, 20)), owner="b")
        report = outputs.commit()

    assert report.failures == []
    assert _content(first) == [(D1, 10), (D1, 11), (OUTSIDE, 3)]
    assert _content(second) == [(D2, 20), (OUTSIDE, 3)]
    assert (_version(first), _version(second)) == (1, 1)
    assert report.cleared_dates == {"a": {first: [D2.isoformat()]}, "b": {second: [D1.isoformat()]}}


def test_a_window_commit_also_replaces_the_extra_dates_of_a_complete_result(tmp_path):
    # Outside the window: a date with new rows, two neighbouring dates and a lone one without any, one not named.
    rewritten, gone, gone_next, kept, lone = (date(2026, 4, day) for day in (20, 21, 22, 23, 25))
    uri = _existing(
        str(tmp_path / "signatures"),
        (D1, 1), (D2, 2), (rewritten, 3), (gone, 4), (gone_next, 5), (kept, 6), (lone, 7),
    )

    with open_run_outputs(**WINDOW) as outputs:
        _stage(
            outputs, uri, _rows((D1, 10), (rewritten, 30)),
            keep_empty=True, extra_dates=[rewritten, gone, gone_next, lone],
        )
        report = outputs.commit()

    assert report.failures == []
    assert _content(uri) == [(D1, 10), (rewritten, 30), (kept, 6)]
    assert _version(uri) == 1
    assert report.cleared_dates == {
        "entity": {uri: [day.isoformat() for day in (D2, gone, gone_next, lone)]}
    }


def test_a_table_without_a_row_only_has_its_window_dates_deleted(tmp_path):
    existing = _existing(str(tmp_path / "existing"), (D1, 1), (OUTSIDE, 3))
    absent = str(tmp_path / "absent")

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, existing, _rows())
        _stage(outputs, absent, _rows())
        outputs.commit().raise_first()

    assert _content(existing) == [(OUTSIDE, 3)]
    assert _version(existing) == 1
    assert not Path(absent).exists()


@pytest.mark.parametrize("before", [[], [(D1, 1), (OUTSIDE, 3)]], ids=["absent", "existing"])
def test_a_table_that_holds_a_complete_result_is_committed_without_a_row(tmp_path, before):
    uri = str(tmp_path / "verdicts")
    if before:
        _existing(uri, *before)

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, uri, _rows(), keep_empty=True)
        outputs.commit().raise_first()

    assert _content(uri) == [row for row in before if row[0] == OUTSIDE]
    assert DeltaTable(uri).metadata().partition_columns == ["match_date"]


def test_a_table_a_commit_creates_has_the_silver_table_properties(tmp_path):
    created = str(tmp_path / "created")
    existing = _existing(str(tmp_path / "existing"), (D1, 1))

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, created, _rows((D1, 1)))
        _stage(outputs, existing, _rows((D1, 2)))
        outputs.commit().raise_first()

    manifest = yaml.safe_load(PROPERTIES_MANIFEST.read_text(encoding="utf-8"))
    assert DeltaTable(created).metadata().configuration == manifest["properties"]
    # The properties of a table that was there are left to the maintenance scripts.
    assert DeltaTable(existing).metadata().configuration == {}


def test_a_window_run_leaves_out_rows_without_a_date(tmp_path):
    uri = str(tmp_path / "events")

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, uri, _rows((D1, 1), (None, 2)))
        outputs.commit().raise_first()

    assert _content(uri) == [(D1, 1)]


@pytest.mark.parametrize(
    "replace, expected",
    [
        (Replace.TABLE, [(D1, 10)]),
        (Replace.DATES, [(D1, 10), (D2, 2)]),
    ],
)
def test_a_run_without_a_window_replaces_what_the_table_is_declared_with(tmp_path, replace, expected):
    uri = _existing(str(tmp_path / "events"), (D1, 1), (D2, 2))

    with open_run_outputs() as outputs:
        _stage(outputs, uri, _rows((D1, 10)), replace=replace)
        outputs.commit().raise_first()

    assert _content(uri) == expected
    assert _version(uri) == 1


def test_a_run_without_a_window_merges_on_the_merge_keys(tmp_path):
    uri = _existing(str(tmp_path / "events"), (D1, 1), (D2, 2))

    with open_run_outputs() as outputs:
        # the row of D2 gets a new value, the row of OUTSIDE is new
        _stage(outputs, uri, _rows((D2, 20), (OUTSIDE, 3)), replace=Replace.MERGE, merge_keys=["match_date"])
        outputs.commit().raise_first()

    assert _content(uri) == [(D1, 1), (D2, 20), (OUTSIDE, 3)]


def test_replacing_the_schema_replaces_the_whole_table_in_a_window_run(tmp_path):
    uri = _existing(str(tmp_path / "signatures"), (OUTSIDE, 3))

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, uri, _rows((D1, 1)), keep_empty=True, replace_schema=True)
        outputs.commit().raise_first()

    assert _content(uri) == [(D1, 1)]


def test_a_table_created_by_another_run_meanwhile_keeps_that_runs_dates(tmp_path, monkeypatch):
    uri = str(tmp_path / "events")
    real_write = delta_snapshots.write_deltalake

    def another_run_creates_first(path, data, **kwargs):
        deltalake.write_deltalake(path, _rows((OUTSIDE, 9)), partition_by=["match_date"])
        return real_write(path, data, **kwargs)

    monkeypatch.setattr(delta_snapshots, "write_deltalake", another_run_creates_first)
    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, uri, _rows((D1, 1)))
        outputs.commit().raise_first()

    assert _content(uri) == [(D1, 1), (OUTSIDE, 9)]


def test_a_failed_commit_leaves_the_other_tables_committed_and_skips_the_later_steps(tmp_path, monkeypatch):
    written, failing = str(tmp_path / "written"), str(tmp_path / "failing")
    real_write = delta_snapshots.write_deltalake

    def fail_one(path, data, **kwargs):
        if str(path) == failing:
            raise ValueError("write failed")
        return real_write(path, data, **kwargs)

    monkeypatch.setattr(delta_snapshots, "write_deltalake", fail_one)
    steps: List[str] = []
    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, written, _rows((D1, 1)), owner="a")
        _stage(outputs, failing, _rows((D1, 2)), owner="b")
        outputs.after_commit("a", lambda: steps.append("ran"))
        report = outputs.commit()

    assert _content(written) == [(D1, 1)]
    assert not Path(failing).exists()
    assert steps == []
    assert sorted(failure.owner for failure in report.failures) == ["a", "b"]
    with pytest.raises(ValueError, match="write failed"):
        report.raise_first()


def test_a_transient_failure_is_retried_with_all_rows(tmp_path, monkeypatch):
    uri = str(tmp_path / "events")
    real_write = delta_snapshots.write_deltalake
    attempts: List[int] = []

    def drop_the_first_upload(path, data, **kwargs):
        if not attempts:
            attempts.append(data.read_all().num_rows)  # the stream is used up
            raise OSError("connection reset during upload")
        attempts.append(1)
        return real_write(path, data, **kwargs)

    monkeypatch.setattr(delta_snapshots, "write_deltalake", drop_the_first_upload)
    with open_run_outputs(**WINDOW) as outputs:
        table = _stage(outputs, uri, _rows((D1, 1)))
        table.append(_rows((D2, 2)))
        outputs.commit().raise_first()

    assert attempts == [2, 1]
    assert _content(uri) == [(D1, 1), (D2, 2)]


def test_a_merge_is_not_retried(tmp_path, monkeypatch):
    # A merge is not safe to repeat.
    uri = _existing(str(tmp_path / "events"), (D1, 1))
    calls: List[str] = []

    def failing_merge(*_args, **_kwargs):
        calls.append("merge")
        raise OSError("connection reset")

    monkeypatch.setattr(DeltaTable, "merge", failing_merge)
    with open_run_outputs() as outputs:
        _stage(outputs, uri, _rows((D2, 2)), replace=Replace.MERGE, merge_keys=["match_date"])
        report = outputs.commit()

    assert calls == ["merge"]
    assert [type(failure.error) for failure in report.failures] == [OSError]


def test_another_step_of_the_run_reads_the_held_rows(tmp_path):
    uri = _existing(str(tmp_path / "economy_events"), (D1, 999))
    con = duckdb.connect(":memory:")

    with open_run_outputs(**WINDOW) as outputs:
        assert outputs.relation(uri, reader="kill_events") is None
        _stage(outputs, uri, _rows((D1, 1), (D2, 2)), owner="economy_events")

        held = outputs.relation(uri + "/", reader="kill_events")
        assert con.execute(f"SELECT v FROM {held} ORDER BY v").fetchall() == [(1,), (2,)]
        source = outputs.source_table(con, uri, reader="kill_events")
        of_day = source.read_arrow(partitions=[("match_date", "=", D2.isoformat())], columns=["v"])
        assert of_day.column("v").to_pylist() == [2]
        # the entity that writes the table reads what the lake holds
        assert outputs.relation(uri, reader="economy_events") is None


def test_what_a_failed_entity_handed_over_is_not_committed(tmp_path):
    kept, dropped = str(tmp_path / "kept"), str(tmp_path / "dropped")
    steps: List[str] = []

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, kept, _rows((D1, 1)), owner="a")
        _stage(outputs, dropped, _rows((D1, 2)), owner="b")
        outputs.after_commit("b", lambda: steps.append("ran"))
        outputs.discard("b")
        outputs.commit().raise_first()

    assert _content(kept) == [(D1, 1)]
    assert not Path(dropped).exists()
    assert steps == []


def test_a_commit_uses_the_table_the_run_opened(tmp_path, monkeypatch):
    # Over the object store every load of a table snapshot costs seconds.
    uri = _existing(str(tmp_path / "events"), (D1, 1), (OUTSIDE, 3))

    with delta_snapshots.run_with_open_tables([uri], match_date_window=(D1.isoformat(), D2.isoformat())):
        monkeypatch.setattr(delta_snapshots, "open_table", lambda *a, **k: pytest.fail("opened again"))
        with open_run_outputs(**WINDOW) as outputs:
            _stage(outputs, uri, _rows())
            outputs.commit().raise_first()

    assert _content(uri) == [(OUTSIDE, 3)]


def test_the_held_rows_are_removed_with_the_run(tmp_path):
    staging = tmp_path / "staging"

    with open_run_outputs(**WINDOW, staging_directory=str(staging)) as outputs:
        _stage(outputs, str(tmp_path / "events"), _rows((D1, 1)))
        assert list(staging.rglob("*.parquet"))

    assert list(staging.iterdir()) == []


def _all_but(*values):
    """A row filter that leaves out the rows with one of ``values`` in ``v``."""
    return lambda rows: pc.invert(pc.is_in(rows.column("v"), value_set=pa.array(values, pa.int64())))


def test_filtered_rows_are_left_out_of_the_one_commit(tmp_path):
    uri = _existing(str(tmp_path / "events"), (D1, 1), (D2, 2), (OUTSIDE, 3))

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, uri, _rows((D1, 10), (D1, 11), (D2, 20)))
        held = outputs.filter_rows(uri + "/", _all_but(11, 20), owner="judge")
        report = outputs.commit()

    assert report.failures == []
    assert _content(uri) == [(D1, 10), (OUTSIDE, 3)]  # D2 had only a filtered row, so it ends empty
    assert _version(uri) == 1
    assert held.filtered_rows == 2
    assert report.cleared_dates == {}  # the run produced rows for both dates


@pytest.mark.parametrize("before", [[], [(D1, 1), (OUTSIDE, 3)]], ids=["absent", "existing"])
def test_a_table_whose_every_row_is_filtered_out_ends_without_window_rows(tmp_path, before):
    uri = str(tmp_path / "events")
    if before:
        _existing(uri, *before)

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, uri, _rows((D1, 10)))
        outputs.filter_rows(uri, _all_but(10), owner="judge")
        outputs.commit().raise_first()

    assert _content(uri) == [row for row in before if row[0] == OUTSIDE]
    assert _version(uri) == (1 if before else 0)


def test_the_filter_of_a_discarded_step_is_dropped(tmp_path):
    uri = str(tmp_path / "events")

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, uri, _rows((D1, 10)))
        outputs.filter_rows(uri, _all_but(10), owner="judge")
        outputs.discard("judge")
        outputs.commit().raise_first()

    assert _content(uri) == [(D1, 10)]


def test_rows_are_filtered_only_in_a_table_the_run_holds_for_a_window(tmp_path):
    held, other = str(tmp_path / "held"), str(tmp_path / "other")

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, held, _rows((D1, 1)))
        assert outputs.filter_rows(other, _all_but(1), owner="judge") is None
    # without a window the commit does not replace what the table already holds for a date
    with open_run_outputs() as outputs:
        _stage(outputs, held, _rows((D1, 1)))
        assert outputs.filter_rows(held, _all_but(1), owner="judge") is None


# ---------------------------------------------------------------------------
# Runs of the real entity pipelines
# ---------------------------------------------------------------------------


def _set(table: pa.Table, **columns: Sequence[Any]) -> pa.Table:
    for name, values in columns.items():
        index = table.schema.get_field_index(name)
        table = table.set_column(index, name, pa.array(list(values), type=table.schema.field(index).type))
    return table


def _economy(match_id: int, map_partition: int, day: date) -> pa.Table:
    table = build_economy_events_bronze_table()
    count = table.num_rows
    return _set(
        table,
        match_id=[match_id] * count,
        map_partition=[map_partition] * count,
        match_date=[day] * count,
    )


def _write_bronze(bronze_root: Path, economy: Sequence[pa.Table]) -> None:
    write_bronze_table(bronze_root, "round_events", build_round_events_bronze_table())
    write_bronze_table(bronze_root, "economy_events", pa.concat_tables(list(economy)))
    write_bronze_table(bronze_root, "bomb_events", build_bomb_events_bronze_table())


def _run_window(
    monkeypatch, bronze_root: Path, output: Path, entities: List[str], **options
) -> Dict[str, dict]:
    """The runner over D1..D2 with the real pipelines; match_metadata runs in every writing run."""
    # The bronze here holds only the tables of these entities, too few for the run's registries.
    monkeypatch.setattr(runner, "_require_run_registries", lambda **kwargs: None)
    monkeypatch.setattr(runner, "load_config", lambda _path: make_local_config(bronze_root))
    monkeypatch.setattr(runner, "create_duckdb_connection", lambda *a, **k: duckdb.connect(":memory:"))
    monkeypatch.setattr(runner, "initialize_duckdb_identity_resolution", lambda **kwargs: {"skipped": True})
    return runner.run_pipeline_duckdb(
        config_path="unused",
        settings=fake_lake_settings(),
        entity_names=entities,
        write_output=True,
        output_path=output.as_posix(),
        match_date_from=D1.isoformat(),
        match_date_to=D2.isoformat(),
        **options,
    )


def _silver_rows(output: Path, table: str) -> List[Dict[str, Any]]:
    rows = DeltaTable(str(output / table)).to_pyarrow_table().to_pylist()
    rows = [{k: v for k, v in row.items() if k not in RUN_TIME_COLUMNS} for row in rows]
    return sorted(rows, key=lambda row: repr(sorted(row.items())))


ENTITIES = ["economy_events", "bomb_events"]
# The bronze bomb fixture has no pickup or drop, so that table gets no row and is not created.
TABLES = ("match_metadata", "economy_events", "bomb_plant_events", "bomb_defuses")
TWO_DAYS = (_economy(1, 1, D1), _economy(2, 1, D2))


def test_a_window_run_commits_every_output_table_once(tmp_path, monkeypatch):
    _write_bronze(tmp_path / "bronze", TWO_DAYS)
    output = tmp_path / "silver"

    results = _run_window(monkeypatch, tmp_path / "bronze", output, ENTITIES)

    assert {name: result["status"] for name, result in results.items()} == {
        "match_metadata": "success",
        "economy_events": "success",
        "bomb_events": "success",
    }
    assert {table: _version(str(output / table)) for table in TABLES} == {table: 0 for table in TABLES}
    assert {(row["match_id"], row["match_date"]) for row in _silver_rows(output, "economy_events")} == {
        (1, D1),
        (2, D2),
    }
    assert not (output / "bomb_pickup_drop_events").exists()


def test_a_failed_table_write_fails_the_run_and_the_rerun_gives_the_clean_result(tmp_path, monkeypatch):
    _write_bronze(tmp_path / "bronze", TWO_DAYS)
    clean, output = tmp_path / "clean", tmp_path / "silver"
    _run_window(monkeypatch, tmp_path / "bronze", clean, ENTITIES)
    real_write = delta_snapshots.write_deltalake

    def fail_plant_events(path, data, **kwargs):
        if str(path).rstrip("/").endswith("bomb_plant_events"):
            raise ValueError("write failed")
        return real_write(path, data, **kwargs)

    monkeypatch.setattr(delta_snapshots, "write_deltalake", fail_plant_events)
    failed = _run_window(monkeypatch, tmp_path / "bronze", output, ENTITIES)

    assert {name: result["status"] for name, result in failed.items()} == {
        "match_metadata": "success",
        "economy_events": "success",
        "bomb_events": "failed",
    }
    assert "write failed" in failed["bomb_events"]["error"]
    assert not (output / "bomb_plant_events").exists()
    assert (output / "bomb_defuses").exists()  # written although another table failed

    monkeypatch.setattr(delta_snapshots, "write_deltalake", real_write)
    rerun = _run_window(monkeypatch, tmp_path / "bronze", output, ENTITIES)

    assert {result["status"] for result in rerun.values()} == {"success"}
    for table in TABLES:
        assert _silver_rows(output, table) == _silver_rows(clean, table), table


def test_rejected_maps_are_detected_from_the_rows_of_the_same_run(tmp_path, monkeypatch):
    # On an empty silver prefix the rejected-maps step can only see economy_events in the run's own rows.
    # A map number of 80 is out of range: the map is listed and its rows are left out of the committed table.
    _write_bronze(tmp_path / "bronze", (_economy(1, 1, D1), _economy(2, 80, D1)))
    output = tmp_path / "silver"

    results = _run_window(monkeypatch, tmp_path / "bronze", output, ["economy_events", "dq_rejected_maps"])

    assert {result["status"] for result in results.values()} == {"success"}
    verdicts = {
        (int(row["match_id"]), int(row["map_partition"]), row["rejection_reason"])
        for row in _silver_rows(output, "dq_rejected_maps")
    }
    assert (2, 80, "partition_out_of_range") in verdicts
    assert {row["match_id"] for row in _silver_rows(output, "economy_events")} == {1}
    assert _version(str(output / "economy_events")) == 0  # the rows were never written, so nothing is purged


def test_the_steam_id_authority_is_read_from_the_rows_of_the_same_run(tmp_path):
    def authority(steam_id: int) -> pa.Table:
        return pa.table(
            {
                "match_id": pa.array([1], pa.int64()),
                "map_partition": pa.array([1], pa.int64()),
                "match_date": pa.array([D1], pa.date32()),
                "player_name": ["killerA"],
                "player_clan_name": ["ClanA"],
                "player_steam_id": pa.array([steam_id], pa.int64()),
            }
        )

    silver = tmp_path / "silver"
    write_bronze_table(silver, "economy_events", authority(999))  # what an older run left in the lake
    config = make_local_config(tmp_path / "bronze", silver)
    con = duckdb.connect(":memory:")

    with open_run_outputs(**WINDOW) as outputs:
        _stage(outputs, config.get_silver_table_path("economy_events"), authority(111), owner="economy_events")
        pipeline = DUCKDB_PIPELINE_REGISTRY["kill_events"](
            con,
            config,
            steam_id_authority_source="economy_events",
            steam_id_authority_layer="silver",
            run_outputs=outputs,
            **WINDOW,
        )
        view = pipeline._ensure_authoritative_player_states_view()
        steam_ids = con.execute(f"SELECT DISTINCT steam_id_64 FROM {view}").fetchall()

    assert steam_ids == [(111,)]


# ---------------------------------------------------------------------------
# The local copy of the window
# ---------------------------------------------------------------------------


def _window_rows(uri: str) -> list:
    """The rows of D1..D2 of the table at ``uri``."""
    rows = DeltaTable(uri).to_pyarrow_table().to_pylist()
    return sorted((row for row in rows if D1 <= row["match_date"] <= D2), key=repr)


def _copy_rows(directory: Path, table: str) -> list:
    return sorted(DeltaTable(str(directory / table)).to_pyarrow_table().to_pylist(), key=repr)


def test_a_window_copy_holds_the_window_with_the_columns_of_the_lake_table(tmp_path):
    lake = str(tmp_path / "lake" / "events")
    # An older run wrote a column this one does not produce.
    older = _rows((D1, 1), (OUTSIDE, 3)).append_column("kept", pa.array(["a", "b"]))
    deltalake.write_deltalake(lake, older, partition_by=["match_date"])
    copies = tmp_path / "copies"

    with open_run_outputs(**WINDOW, window_copy_directory=str(copies)) as outputs:
        _stage(outputs, lake, _rows((D1, 10), (D2, 20)))
        outputs.commit().raise_first()

    copy = DeltaTable(str(copies / "events")).to_pyarrow_table()
    assert copy.schema.names == DeltaTable(lake).to_pyarrow_table().schema.names
    assert _copy_rows(copies, "events") == _window_rows(lake)
    assert sorted((row["match_date"], row["v"], row["kept"]) for row in copy.to_pylist()) == [
        (D1, 10, None),
        (D2, 20, None),
    ]


def test_a_window_copy_has_every_output_table_also_without_a_row(tmp_path):
    cleared = _existing(str(tmp_path / "lake" / "cleared"), (D1, 1), (OUTSIDE, 3))
    absent = str(tmp_path / "lake" / "absent")
    verdicts = str(tmp_path / "lake" / "verdicts")
    copies = tmp_path / "copies"

    with open_run_outputs(**WINDOW, window_copy_directory=str(copies)) as outputs:
        _stage(outputs, cleared, _rows(), owner="a")
        _stage(outputs, absent, _rows(), owner="b")
        _stage(outputs, verdicts, _rows(), owner="c", keep_empty=True)
        outputs.commit().raise_first()

    for name in ("cleared", "absent", "verdicts"):
        copy = DeltaTable(str(copies / name)).to_pyarrow_table()
        assert (copy.num_rows, sorted(copy.schema.names)) == (0, ["match_date", "v"]), name
    assert not Path(absent).exists()  # the copy creates nothing in the lake


@pytest.mark.parametrize(
    "left_out, expected",
    [((11,), [(D1, 10), (D2, 20)]), ((10, 11, 20), [])],
    ids=["some-rows", "every-row"],
)
@pytest.mark.parametrize("before", [[], [(D1, 1), (OUTSIDE, 3)]], ids=["absent", "existing"])
def test_a_window_copy_is_without_the_rows_the_commit_leaves_out(tmp_path, before, left_out, expected):
    lake = str(tmp_path / "lake" / "events")
    if before:
        _existing(lake, *before)
    copies = tmp_path / "copies"

    with open_run_outputs(**WINDOW, window_copy_directory=str(copies)) as outputs:
        _stage(outputs, lake, _rows((D1, 10), (D1, 11), (D2, 20)))
        outputs.filter_rows(lake, _all_but(*left_out), owner="judge")
        outputs.commit().raise_first()

    assert _content(str(copies / "events")) == expected
    assert [row for row in _content(lake) if row[0] != OUTSIDE] == expected


def test_a_later_attempt_replaces_the_window_copy(tmp_path):
    lake = str(tmp_path / "lake" / "events")
    copies = tmp_path / "copies"

    for value in (1, 2):
        with open_run_outputs(**WINDOW, window_copy_directory=str(copies)) as outputs:
            _stage(outputs, lake, _rows((D1, value)))
            outputs.commit().raise_first()

    assert _content(str(copies / "events")) == [(D1, 2)]


def test_a_window_copy_needs_the_dates_of_a_window(tmp_path):
    with pytest.raises(ValueError, match="window"):
        with open_run_outputs(window_copy_directory=str(tmp_path / "copies")):
            pass


def test_the_window_copy_of_a_run_is_without_rejected_maps_like_the_lake(tmp_path, monkeypatch):
    # A map number of 80 is out of range: gold must not find its rows in the copy either.
    _write_bronze(tmp_path / "bronze", (_economy(1, 1, D1), _economy(2, 80, D1)))
    output, copies = tmp_path / "silver", tmp_path / "copies"

    results = _run_window(
        monkeypatch,
        tmp_path / "bronze",
        output,
        ["economy_events", "dq_rejected_maps"],
        window_copy_directory=str(copies),
    )

    assert {result["status"] for result in results.values()} == {"success"}
    assert {row["match_id"] for row in _copy_rows(copies, "economy_events")} == {1}
    for table in ("match_metadata", "economy_events", "dq_rejected_maps"):
        assert _copy_rows(copies, table) == _window_rows(str(output / table)), table


# ---------------------------------------------------------------------------
# The memory of the writes of a window run
# ---------------------------------------------------------------------------


needs_thread_affinity = pytest.mark.skipif(
    not hasattr(os, "sched_getaffinity") or len(os.sched_getaffinity(0)) < 2,
    reason="needs a platform that sets the CPUs of a thread, and two CPUs",
)

# Run in its own process: delta-rs fixes its number of streams once per process, at its first use, and here that use
# is the one of a real run. The window run is started through its command line, which records the window's dates,
# opens the tables and commits them. The write measured afterwards is one more write of that process, made by
# delta-rs directly: 120 batches of 65,536 rows of 16 int64 columns, 990 MiB of Arrow data, two dates one after the
# other. The values repeat, so the files compress well and what can grow is what waits to be encoded, not what waits
# to be uploaded. Prints the growth of the peak memory in MiB and the number of threads left with one CPU.
_WRITE_AFTER_A_WINDOW_RUN = """
import os
from datetime import date

import deltalake
import pyarrow as pa

from silver.pipeline import duckdb_runner, local_runner

# The bronze holds only the tables of the two entities, too few for the run's registries.
duckdb_runner._require_run_registries = lambda **kwargs: None
local_runner.main()

ROWS = 65_536
SCHEMA = pa.schema([("match_date", pa.date32())] + [(f"v{i}", pa.int64()) for i in range(16)])
VALUES = [pa.array([(row * (column + 7)) % 1000 for row in range(ROWS)], pa.int64()) for column in range(16)]


def rows():
    for index in range(120):
        yield pa.record_batch([pa.array([date(2026, 4, 11 + index // 60)] * ROWS, pa.date32()), *VALUES], schema=SCHEMA)


def status_mib(field):
    with open("/proc/self/status") as status:
        return next(int(line.split()[1]) for line in status if line.startswith(field + ":")) / 1024


# The peak starts again from what the process holds now, so what the run needed does not hide the write.
with open("/proc/self/clear_refs", "w") as clear_refs:
    clear_refs.write("5")
before = status_mib("VmHWM")
deltalake.write_deltalake("later-write", pa.RecordBatchReader.from_batches(SCHEMA, rows()), partition_by=["match_date"])
pinned = sum(len(os.sched_getaffinity(int(thread))) == 1 for thread in os.listdir("/proc/self/task"))
print(status_mib("VmHWM") - before, pinned)
"""


@needs_thread_affinity
@pytest.mark.skipif(sys.platform != "linux", reason="reads the peak memory of the process from /proc")
def test_after_the_start_of_a_window_run_the_memory_of_a_write_does_not_grow_with_its_rows(tmp_path):
    _write_bronze(tmp_path / "bronze", TWO_DAYS)
    output = tmp_path / "silver"
    config = yaml.safe_load(PROPERTIES_MANIFEST.with_name("config_local.yaml").read_text(encoding="utf-8"))
    config["bronze"]["base_path"] = (tmp_path / "bronze").as_posix()
    config["delta"]["silver_base_path"] = output.as_posix()
    config["identity_resolution"].update(enabled=False, defer_unresolved_matches=False)
    config["map_name_repair"]["enabled"] = False
    (tmp_path / "config.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")
    repository = Path(__file__).resolve().parents[2]
    env = {
        **os.environ,
        **FAKE_LAKE_ENVIRONMENT,
        "PYTHONPATH": os.pathsep.join([str(repository), str(repository / "common" / "src")]),
    }
    arguments = [
        "--config", "config.yaml",
        "--entities", *ENTITIES,
        "--match-date-from", D1.isoformat(),
        "--match-date-to", D2.isoformat(),
        "--output", output.as_posix(),
        "--window-copy-directory", "window-copy",
    ]

    probe = subprocess.run(
        [sys.executable, "-c", _WRITE_AFTER_A_WINDOW_RUN, *arguments],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )

    assert probe.returncode == 0, probe.stdout[-2000:] + probe.stderr[-2000:]
    # The run committed, after it had recorded its dates.
    assert {row["match_date"] for row in _silver_rows(output, "economy_events")} == {D1, D2}
    growth, pinned = probe.stdout.split()[-2:]
    # Of 990 MiB of rows: a write that queues what it has not encoded yet keeps about all of them.
    assert float(growth) < 200
    assert int(pinned) == 0


@needs_thread_affinity
def test_the_thread_has_its_cpus_back_after_limiting_the_writes(monkeypatch):
    before = os.sched_getaffinity(0)
    during = []
    monkeypatch.setattr(deltalake, "QueryBuilder", lambda: during.append(len(os.sched_getaffinity(0))))

    delta_snapshots.limit_delta_writes_to_one_stream()

    assert during == [1]
    assert os.sched_getaffinity(0) == before
