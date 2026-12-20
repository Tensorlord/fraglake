"""Open Delta snapshots shared by a run's clearing and writes.

Over S3 each snapshot load costs seconds, so a run opens every output table once (in parallel)
and the writes and the owned-date clearing reuse the open tables. Local Delta tables stand in
for the lake: the tests check what is written and how many tables are opened.
"""

from __future__ import annotations

import datetime as dt
import os
import time
from pathlib import Path

import deltalake
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline import delta_snapshots, owned_date_clearing
from silver.pipeline.delta_snapshots import (
    open_tables,
    registered_table,
    run_with_open_tables,
    table_exists,
    table_for_read,
    write_deltalake,
)

D1 = dt.date(2026, 6, 1)
D2 = dt.date(2026, 6, 2)


def _rows(day: dt.date, values):
    return pa.table(
        {"match_date": pa.array([day] * len(values), pa.date32()), "v": pa.array(values, pa.int64())}
    )


def _make_table(path: Path) -> str:
    uri = str(path)
    deltalake.write_deltalake(uri, _rows(D1, [1, 2]), partition_by=["match_date"])
    deltalake.write_deltalake(uri, _rows(D2, [3]), mode="append", partition_by=["match_date"])
    return uri


def _values(uri: str, day: dt.date):
    table = DeltaTable(uri).to_pyarrow_table(partitions=[("match_date", "=", day.isoformat())])
    return sorted(table.column("v").to_pylist())


def test_open_tables_returns_none_for_a_missing_table(tmp_path):
    existing = _make_table(tmp_path / "a")
    opened = open_tables([existing, str(tmp_path / "missing")])
    assert opened[existing] is not None
    assert opened[str(tmp_path / "missing")] is None


def test_write_through_the_open_table_replaces_the_partition(tmp_path):
    uri = _make_table(tmp_path / "t")
    with run_with_open_tables([uri]):
        write_deltalake(
            uri + "/",  # a trailing slash names the same table
            _rows(D1, [7, 8, 9]),
            mode="overwrite",
            partition_by=["match_date"],
            predicate=f"match_date = '{D1.isoformat()}'",
        )
    assert _values(uri, D1) == [7, 8, 9]
    assert _values(uri, D2) == [3]


def test_a_registered_table_is_handed_to_delta_rs_after_moving_to_the_latest_version(tmp_path, monkeypatch):
    uri = _make_table(tmp_path / "t")
    seen = []
    real = deltalake.write_deltalake
    monkeypatch.setattr(deltalake, "write_deltalake", lambda target, data, **kw: seen.append(target) or real(target, data, **kw))
    with run_with_open_tables([uri]) as opened:
        # another writer commits after the run opened the table
        deltalake.write_deltalake(uri, _rows(D2, [4]), mode="append", partition_by=["match_date"])
        seen.clear()
        write_deltalake(uri, _rows(D1, [5]), mode="overwrite", partition_by=["match_date"],
                        predicate=f"match_date = '{D1.isoformat()}'")
        assert seen == [opened[uri]]
        assert opened[uri].version() == DeltaTable(uri).version()
    assert _values(uri, D1) == [5]
    assert _values(uri, D2) == [3, 4]


def test_a_path_the_run_did_not_open_is_written_by_path(tmp_path, monkeypatch):
    opened_uri = _make_table(tmp_path / "a")
    other_uri = _make_table(tmp_path / "b")
    seen = []
    real = deltalake.write_deltalake
    monkeypatch.setattr(deltalake, "write_deltalake", lambda target, data, **kw: seen.append(target) or real(target, data, **kw))
    with run_with_open_tables([opened_uri]):
        write_deltalake(other_uri, _rows(D1, [6]), mode="overwrite", partition_by=["match_date"],
                        predicate=f"match_date = '{D1.isoformat()}'")
    assert seen == [other_uri]
    assert _values(other_uri, D1) == [6]


def test_without_a_run_context_the_write_is_the_delta_rs_write(tmp_path, monkeypatch):
    uri = _make_table(tmp_path / "t")
    seen = []
    real = deltalake.write_deltalake
    monkeypatch.setattr(deltalake, "write_deltalake", lambda target, data, **kw: seen.append(target) or real(target, data, **kw))
    write_deltalake(uri, _rows(D1, [5]), mode="overwrite", partition_by=["match_date"],
                    predicate=f"match_date = '{D1.isoformat()}'")
    assert seen == [uri]


def test_a_table_that_does_not_exist_at_the_start_is_created_by_path(tmp_path):
    uri = str(tmp_path / "new")
    with run_with_open_tables([uri]):
        assert registered_table(uri) is None
        assert not table_exists(uri)
        write_deltalake(uri, _rows(D1, [1]), mode="overwrite", partition_by=["match_date"])
    assert _values(uri, D1) == [1]


def test_existence_of_an_open_table_needs_no_probe(tmp_path, monkeypatch):
    uri = _make_table(tmp_path / "t")
    with run_with_open_tables([uri]):
        monkeypatch.setattr(DeltaTable, "is_deltatable", staticmethod(lambda *a, **k: pytest.fail("probe")))
        assert table_exists(uri)


def test_the_run_context_is_released_and_not_reentrant(tmp_path):
    uri = _make_table(tmp_path / "t")
    with run_with_open_tables([uri]):
        assert registered_table(uri) is not None
        with pytest.raises(RuntimeError):
            with run_with_open_tables([uri]):
                pass
    assert registered_table(uri) is None


def test_clearing_reuses_the_table_the_run_opened(tmp_path, monkeypatch):
    uri = _make_table(tmp_path / "t")
    with run_with_open_tables([uri]):
        monkeypatch.setattr(
            owned_date_clearing, "open_table", lambda *a, **k: pytest.fail("the clearing opened the table again")
        )
        clearing = owned_date_clearing.OwnedDateClearing.begin([uri], D1.isoformat(), D2.isoformat())
        write_deltalake(uri, _rows(D1, [9]), mode="overwrite", partition_by=["match_date"],
                        predicate=f"match_date = '{D1.isoformat()}'")
        cleared = clearing.finish()
    # D1 was rewritten by the run, D2 was not: only D2 is stale
    assert list(cleared.values()) == [[D2]]
    assert _values(uri, D1) == [9]
    assert _values(uri, D2) == []


def test_a_table_read_by_several_entities_is_opened_once_per_run(tmp_path, monkeypatch):
    uri = _make_table(tmp_path / "t")
    opened = []
    real_init = DeltaTable.__init__
    monkeypatch.setattr(DeltaTable, "__init__", lambda self, *a, **k: opened.append(a[0]) or real_init(self, *a, **k))
    with run_with_open_tables([]):
        first = table_for_read(uri)
        second = table_for_read(uri + "/")
    assert first is second
    assert opened == [uri]


def test_a_table_read_and_written_by_the_run_is_the_open_table_at_its_latest_version(tmp_path):
    uri = _make_table(tmp_path / "t")
    with run_with_open_tables([uri]) as opened:
        deltalake.write_deltalake(uri, _rows(D2, [4]), mode="append", partition_by=["match_date"])
        table = table_for_read(uri)
        assert table is opened[uri]
        assert table.version() == DeltaTable(uri).version()


def test_without_a_run_context_every_read_opens_the_table(tmp_path):
    uri = _make_table(tmp_path / "t")
    assert table_for_read(uri) is not table_for_read(uri)
    with run_with_open_tables([]):
        pass
    assert table_for_read(uri) is not table_for_read(uri)


def test_a_silver_write_deletes_no_expired_log_file(tmp_path):
    """Versions 0..3 and a checkpoint, all an hour old with a retention of one second: delta-rs
    would delete the commits below the checkpoint inside the next commit."""
    path = tmp_path / "t"
    uri = str(path)
    deltalake.write_deltalake(
        uri, _rows(D1, [1]), partition_by=["match_date"],
        configuration={"delta.logRetentionDuration": "interval 1 second"},
    )
    for value in (2, 3, 4):
        deltalake.write_deltalake(uri, _rows(D1, [value]), mode="append", partition_by=["match_date"])
    DeltaTable(uri).create_checkpoint()
    past = time.time() - 3600
    for log_file in (path / "_delta_log").iterdir():
        os.utime(log_file, (past, past))

    write_deltalake(uri, _rows(D1, [5]), mode="overwrite", partition_by=["match_date"],
                    predicate=f"match_date = '{D1.isoformat()}'")

    commits = sorted(log.name for log in (path / "_delta_log").glob("*.json"))
    assert commits == [f"{version:020d}.json" for version in range(5)]
    assert _values(uri, D1) == [5]
