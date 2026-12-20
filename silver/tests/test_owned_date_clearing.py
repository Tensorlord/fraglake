"""Owned-date clearing: window dates an entity did not rewrite are deleted, with one snapshot load per table.

Rule (silver.md "Idempotency and ordering"): a window run owns every match_date of its window. After an
entity's run succeeds, window dates it did not rewrite are deleted from its tables; dates outside the
window and dates it rewrote stay. Loading a Delta snapshot costs 2.5-8 s over S3, so begin() opens each
table once and finish() brings that table up to date by reading only the commits made since, instead of
probing and loading the table again.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Iterable

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from silver.pipeline.owned_date_clearing import OwnedDateClearing

DAYS = [date(2026, 6, d) for d in (1, 2, 3, 4)]


def _rows(days: Iterable[date], tag: str) -> pa.Table:
    days = list(days)
    return pa.table(
        {
            "match_date": pa.array(days, pa.date32()),
            "value": [f"{tag}-{d.day}" for d in days],
        }
    )


def _write(path: Path, days: Iterable[date], tag: str, predicate=None) -> None:
    write_deltalake(
        str(path),
        _rows(days, tag),
        mode="overwrite",
        partition_by=["match_date"],
        predicate=predicate,
    )


def _values(path: Path) -> list:
    return sorted(DeltaTable(str(path)).to_pyarrow_table().column("value").to_pylist())


@pytest.fixture()
def table_path(tmp_path: Path) -> Path:
    path = tmp_path / "kill_events"
    _write(path, DAYS, "old")
    return path


def _rewrite_day(path: Path, day: date) -> None:
    _write(path, [day], "new", predicate=f"match_date = '{day.isoformat()}'")


def test_window_dates_the_run_did_not_rewrite_are_deleted(table_path):
    clearing = OwnedDateClearing.begin([str(table_path)], "2026-06-01", "2026-06-03")
    _rewrite_day(table_path, DAYS[0])  # the run rewrites 06-01 only

    cleared = clearing.finish()

    assert cleared == {str(table_path): [DAYS[1], DAYS[2]]}
    # 06-01 rewritten, 06-02 and 06-03 cleared, 06-04 is outside the window
    assert _values(table_path) == ["new-1", "old-4"]


def test_nothing_is_cleared_when_the_run_rewrote_every_window_date(table_path):
    clearing = OwnedDateClearing.begin([str(table_path)], "2026-06-01", "2026-06-02")
    _rewrite_day(table_path, DAYS[0])
    _rewrite_day(table_path, DAYS[1])
    assert clearing.finish() == {}
    assert _values(table_path) == ["new-1", "new-2", "old-3", "old-4"]


def test_a_run_that_writes_nothing_clears_the_whole_window(table_path):
    clearing = OwnedDateClearing.begin([str(table_path)], "2026-06-02", "2026-06-03")
    assert clearing.finish() == {str(table_path): [DAYS[1], DAYS[2]]}
    assert _values(table_path) == ["old-1", "old-4"]


def test_table_created_by_the_run_has_nothing_stale(tmp_path):
    path = tmp_path / "new_table"
    clearing = OwnedDateClearing.begin([str(path)], "2026-06-01", "2026-06-02")
    _write(path, DAYS[:2], "new")
    assert clearing.finish() == {}
    assert _values(path) == ["new-1", "new-2"]


def test_table_that_never_exists_is_left_alone(tmp_path):
    clearing = OwnedDateClearing.begin([str(tmp_path / "absent")], "2026-06-01", "2026-06-02")
    assert clearing.finish() == {}


def test_several_tables_are_handled_independently(tmp_path, table_path):
    other = tmp_path / "damage_events"
    _write(other, DAYS, "old")
    clearing = OwnedDateClearing.begin([str(table_path), str(other)], "2026-06-01", "2026-06-02")
    _rewrite_day(table_path, DAYS[0])
    _rewrite_day(other, DAYS[1])
    assert clearing.finish() == {str(table_path): [DAYS[1]], str(other): [DAYS[0]]}


def test_each_table_snapshot_is_loaded_once_and_never_probed(table_path, monkeypatch):
    opened, probed, updated = [], [], []
    real_init = DeltaTable.__init__
    real_update = DeltaTable.update_incremental

    def init(self, uri, *a, **k):
        opened.append(str(uri))
        return real_init(self, uri, *a, **k)

    def update(self, *a, **k):
        updated.append(1)
        return real_update(self, *a, **k)

    monkeypatch.setattr(DeltaTable, "__init__", init)
    monkeypatch.setattr(DeltaTable, "update_incremental", update)
    monkeypatch.setattr(DeltaTable, "is_deltatable", staticmethod(lambda *a, **k: probed.append(a) or True))

    clearing = OwnedDateClearing.begin([str(table_path)], "2026-06-01", "2026-06-03")
    _rewrite_day(table_path, DAYS[0])
    opened_before_finish = len(opened)
    clearing.finish()  # also deletes two stale dates

    # finish() opens nothing: it updates the table begin() opened and deletes through it
    assert len(opened) == opened_before_finish
    assert updated == [1]
    assert probed == []
