"""One-time Delta schema evolution in write_gold_delta (local Delta paths, no S3).

Expected outcomes come from the task's agreed design: write_gold_delta stays strict
unless GOLD_SCHEMA_EVOLUTION names the table; ``merge`` adds columns, ``overwrite``
replaces the schema; partitions outside the replace predicate are retained and read
NULL in columns they never had.
"""

from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable
from deltalake.exceptions import SchemaMismatchError

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gold_pipeline.delta_writer import write_gold_delta  # noqa: E402
from gold_pipeline.schema_evolution import (  # noqa: E402
    SCHEMA_EVOLUTION_ENV,
    parse_schema_evolution,
    schema_mode_for,
)

DAY1, DAY2, DAY3 = (dt.date(2026, 1, d) for d in (1, 2, 3))
OLD_COLUMNS = sorted(["match_date", "v", "player_name"])


def _table(days, *, name_col="player_name", extra=()):
    """Arrow table with one row per day: match_date, v, <name_col> plus extra cols."""
    n = len(days)
    cols = {
        "match_date": pa.array(days, pa.date32()),
        "v": pa.array(range(n), pa.int64()),
        name_col: pa.array(["x"] * n, pa.string()),
    }
    for c in extra:
        cols[c] = pa.array([1.5] * n, pa.float64())
    return pa.table(cols)


def _predicate(day):
    return f"match_date >= DATE '{day}' AND match_date <= DATE '{day}'"


def _write(path, table, day, model_name):
    write_gold_delta(
        table,
        str(path),
        _predicate(day),
        storage_options={},
        lock_dir=str(path.parent),
        model_name=model_name,
    )


def _seed(tmp_path, model_name="fact_x"):
    """Existing table on the old schema with three partitions."""
    path = tmp_path / model_name
    _write(path, _table([DAY1]), DAY1, model_name)
    _write(path, _table([DAY2]), DAY2, model_name)
    _write(path, _table([DAY3]), DAY3, model_name)
    return path


def _columns(path):
    # Sorted: Delta places the partition column in its own position.
    return sorted(f.name for f in DeltaTable(str(path)).schema().fields)


def _rows_by_day(path):
    rows = DeltaTable(str(path)).to_pyarrow_table().to_pylist()
    return {r["match_date"]: r for r in rows}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv(SCHEMA_EVOLUTION_ENV, raising=False)


def test_default_is_strict_on_added_columns(tmp_path):
    path = _seed(tmp_path)
    with pytest.raises(SchemaMismatchError):
        _write(path, _table([DAY1], extra=("a", "b")), DAY1, "fact_x")
    assert _columns(path) == OLD_COLUMNS


def test_default_is_strict_on_rename(tmp_path):
    path = _seed(tmp_path)
    with pytest.raises(SchemaMismatchError):
        _write(path, _table([DAY1], name_col="player_raw_name"), DAY1, "fact_x")


def test_merge_adds_columns_and_keeps_other_partitions_null(tmp_path, monkeypatch):
    path = _seed(tmp_path)
    monkeypatch.setenv(SCHEMA_EVOLUTION_ENV, "fact_x=merge")
    _write(path, _table([DAY1], extra=("a", "b")), DAY1, "fact_x")

    assert _columns(path) == sorted(OLD_COLUMNS + ["a", "b"])
    rows = _rows_by_day(path)
    assert rows[DAY1]["a"] == 1.5
    assert rows[DAY2]["a"] is None and rows[DAY3]["b"] is None
    assert set(rows) == {DAY1, DAY2, DAY3}


def test_later_window_is_strict_again_once_option_is_gone(tmp_path, monkeypatch):
    path = _seed(tmp_path)
    monkeypatch.setenv(SCHEMA_EVOLUTION_ENV, "fact_x=merge")
    _write(path, _table([DAY1], extra=("a",)), DAY1, "fact_x")
    monkeypatch.delenv(SCHEMA_EVOLUTION_ENV)

    # New schema now matches the table, so later windows write without the option.
    _write(path, _table([DAY2], extra=("a",)), DAY2, "fact_x")
    assert _rows_by_day(path)[DAY2]["a"] == 1.5
    # ...and any further drift is rejected again.
    with pytest.raises(SchemaMismatchError):
        _write(path, _table([DAY3], extra=("a", "z")), DAY3, "fact_x")


def test_overwrite_renames_column_without_orphan(tmp_path, monkeypatch):
    path = _seed(tmp_path)
    monkeypatch.setenv(SCHEMA_EVOLUTION_ENV, "fact_x=overwrite")
    _write(path, _table([DAY1], name_col="player_raw_name"), DAY1, "fact_x")

    assert "player_name" not in _columns(path)
    assert "player_raw_name" in _columns(path)
    rows = _rows_by_day(path)
    assert rows[DAY1]["player_raw_name"] == "x"
    assert set(rows) == {DAY1, DAY2, DAY3}
    assert rows[DAY2]["player_raw_name"] is None
    assert rows[DAY3]["player_raw_name"] is None


def test_merge_on_rename_leaves_dead_column(tmp_path, monkeypatch):
    # Documents why the rename table uses overwrite rather than merge.
    path = _seed(tmp_path)
    monkeypatch.setenv(SCHEMA_EVOLUTION_ENV, "fact_x=merge")
    _write(path, _table([DAY1], name_col="player_raw_name"), DAY1, "fact_x")
    assert "player_name" in _columns(path)
    assert "player_raw_name" in _columns(path)


def test_zero_row_first_window_still_evolves_schema(tmp_path, monkeypatch):
    path = _seed(tmp_path)
    monkeypatch.setenv(SCHEMA_EVOLUTION_ENV, "fact_x=merge")
    _write(path, _table([], extra=("a",)), DAY1, "fact_x")
    assert "a" in _columns(path)
    assert set(_rows_by_day(path)) == {DAY2, DAY3}


def test_unnamed_table_stays_strict_when_others_are_named(tmp_path, monkeypatch):
    path = _seed(tmp_path, model_name="fact_other")
    monkeypatch.setenv(SCHEMA_EVOLUTION_ENV, "fact_x=merge,fact_y=overwrite")
    with pytest.raises(SchemaMismatchError):
        _write(path, _table([DAY1], extra=("a",)), DAY1, "fact_other")
    assert _columns(path) == OLD_COLUMNS


def test_unknown_mode_is_rejected_before_any_write(tmp_path, monkeypatch):
    path = _seed(tmp_path)
    monkeypatch.setenv(SCHEMA_EVOLUTION_ENV, "fact_x=drop")
    with pytest.raises(ValueError, match="unknown schema evolution mode"):
        _write(path, _table([DAY1], extra=("a",)), DAY1, "fact_x")
    assert _columns(path) == OLD_COLUMNS
    # The lock was never taken or was released: a valid write still works.
    monkeypatch.delenv(SCHEMA_EVOLUTION_ENV)
    _write(path, _table([DAY1]), DAY1, "fact_x")


@pytest.mark.parametrize(
    "spec",
    ["", "fact_x", "fact_x=", "=merge", "fact_x=merge,", "fact_x=merge,fact_x=overwrite"],
)
def test_parse_rejects_malformed_specs(spec):
    with pytest.raises(ValueError):
        parse_schema_evolution(spec)


def test_parse_accepts_multiple_pairs_with_whitespace():
    assert parse_schema_evolution(" a = merge , b=overwrite ") == {
        "a": "merge",
        "b": "overwrite",
    }


def test_schema_mode_for_defaults_to_strict():
    assert schema_mode_for("a", {}) is None
    assert schema_mode_for("a", {SCHEMA_EVOLUTION_ENV: "  "}) is None
    assert schema_mode_for("a", {SCHEMA_EVOLUTION_ENV: "b=merge"}) is None
    assert schema_mode_for("a", {SCHEMA_EVOLUTION_ENV: "a=overwrite"}) == "overwrite"
