"""Open Delta snapshots of a silver run's output tables, shared by the reads and the commits.

Over OVH S3 every ``DeltaTable(path)`` open, and every ``write_deltalake(path, ...)``
(which opens the table first), loads the table snapshot: a LIST of the log, the last
checkpoint and the commits after it, about 0.5-1 s each, in sequence. A window run
must load each output table once, not once per use.

``run_with_open_tables`` opens all output tables of a run once, in parallel (the loads
are independent round trips), and keeps them for the run. ``write_deltalake`` and
``table_exists`` here take the place of the delta-rs calls at the silver write sites:
for a table opened by the run, a write hands the open table to delta-rs (brought to
the latest version first, so a retried write sees the commits made meanwhile) and the
existence probe needs no request. Without a run context, or for a table that did not
exist when the run started, both behave exactly like the delta-rs calls.

In a window run ``write_deltalake`` also holds every overwrite of a ``match_date`` partitioned
table to the dates of the run. Windows of other dates may run at the same time, so a table that
did not exist when a writer looked can exist when it writes: without a predicate that write would
replace the other run's dates.

A run also makes every delta-rs write of its process one stream (``limit_delta_writes_to_one_stream``), so that
the memory of a write does not grow with the rows of the window.
"""

from __future__ import annotations

import contextlib
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Any, Dict, FrozenSet, Iterator, Optional, Sequence, Tuple

import pyarrow as pa
from cs_platform_common.lake_access import writer_post_commit_properties

logger = logging.getLogger(__name__)

# Snapshot loads are latency-bound, not CPU-bound: a thread per table, bounded.
_OPEN_WORKERS = 8
_DATE_PARTITION_FIELD = "partition.match_date"

# Output-table path (no trailing slash) -> table opened by the current run.
_open_tables: Dict[str, Any] = {}
# Path -> table opened for reading by the current run (tables the run does not write).
_read_tables: Dict[str, Any] = {}
_run_active = False
# The dates of the current window run as a replaceWhere condition; None outside a window run.
_window_predicate: Optional[str] = None


def _key(path: str) -> str:
    return path.rstrip("/")


def window_predicate(match_date_start: Optional[str], match_date_end: Optional[str]) -> Optional[str]:
    """The dates of a window run (inclusive ISO bounds, None = open) as a replaceWhere condition.

    None when neither bound is given.
    """
    bounds = [f"match_date >= '{match_date_start}'"] if match_date_start else []
    bounds += [f"match_date <= '{match_date_end}'"] if match_date_end else []
    return " AND ".join(bounds) or None


def partition_files(table) -> Dict[date, FrozenSet[str]]:
    """``{match_date: data file paths}`` of the table's current snapshot.

    ``None`` (no table) or a table without a ``match_date`` partition gives ``{}``.
    """
    if table is None:
        return {}
    actions = pa.table(table.get_add_actions(flatten=True))
    if _DATE_PARTITION_FIELD not in actions.column_names:
        return {}
    files: Dict[date, set] = {}
    for path, day in zip(
        actions.column("path").to_pylist(),
        actions.column(_DATE_PARTITION_FIELD).to_pylist(),
    ):
        if day is not None:
            files.setdefault(day, set()).add(path)
    return {day: frozenset(paths) for day, paths in files.items()}


def open_table(table_path: str, storage_options: Optional[Dict[str, str]] = None):
    """Open a Delta table (one snapshot load); ``None`` when no table exists at the path."""
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    try:
        return DeltaTable(table_path, storage_options=storage_options)
    except TableNotFoundError:
        return None


def open_tables(
    table_paths: Sequence[str],
    storage_options: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """Open the tables in parallel; ``{path: table or None}`` (``None`` = no table there)."""
    paths = list(dict.fromkeys(table_paths))
    if not paths:
        return {}
    with ThreadPoolExecutor(max_workers=min(_OPEN_WORKERS, len(paths))) as pool:
        tables = list(pool.map(lambda path: open_table(path, storage_options), paths))
    return dict(zip(paths, tables))


@contextlib.contextmanager
def run_with_open_tables(
    table_paths: Sequence[str],
    storage_options: Optional[Dict[str, str]] = None,
    match_date_window: Tuple[Optional[str], Optional[str]] = (None, None),
) -> Iterator[Dict[str, Any]]:
    """Open the run's output tables once; keep them for the reads and commits of the run.

    ``match_date_window`` holds the inclusive ISO date bounds of a window run (None = open).
    """
    global _run_active, _window_predicate
    if _run_active:
        raise RuntimeError("run_with_open_tables is not re-entrant")
    _run_active = True
    try:
        opened = open_tables(table_paths, storage_options)
    except BaseException:
        _run_active = False
        raise
    _open_tables.update({_key(path): table for path, table in opened.items() if table is not None})
    _window_predicate = window_predicate(*match_date_window)
    try:
        yield opened
    finally:
        _open_tables.clear()
        _read_tables.clear()
        _window_predicate = None
        _run_active = False


def registered_table(table_path: str):
    """The table the current run opened at this path, or ``None``."""
    return _open_tables.get(_key(table_path))


def table_for_read(table_path: str, storage_options: Optional[Dict[str, str]] = None):
    """A table to read: the one the run opened, else one opened here and kept for the run.

    Entities that read the same table (the SteamID authority layer, silver ``economy_events``)
    share one snapshot load per run instead of one per read. A table the run itself writes is
    moved to its latest version. Without a run context this is a plain ``DeltaTable(path)``.
    """
    from deltalake import DeltaTable

    written = registered_table(table_path)
    if written is not None:
        written.update_incremental()
        return written
    if not _run_active:
        return DeltaTable(table_path, storage_options=storage_options)
    key = _key(table_path)
    table = _read_tables.get(key)
    if table is None:
        table = _read_tables[key] = DeltaTable(table_path, storage_options=storage_options)
    return table


def table_exists(table_path: str, storage_options: Optional[Dict[str, str]] = None) -> bool:
    """``DeltaTable.is_deltatable`` without a request for a table the run opened."""
    from deltalake import DeltaTable

    if registered_table(table_path) is not None:
        return True
    return DeltaTable.is_deltatable(table_path, storage_options=storage_options)


def limit_delta_writes_to_one_stream() -> None:
    """Have every delta-rs write of this process run as one stream. Call it before any other use of delta-rs.

    delta-rs plans a write with one stream per CPU, and for a partitioned table it then hashes the rows by partition
    value into that many writers. The queues between the two have no limit, and the producer is stopped only while
    every one of them holds rows, which dates that arrive one after another never give: rows that are read faster
    than they are encoded pile up in memory. With one stream there is no such step and the writer holds the reader
    back.

    The number of CPUs is read once per process, from the thread that creates the first query session of delta-rs (a
    write does, opening or creating a table does not), and every later plan uses it. So this creates that session
    while the calling thread is held to one CPU. Narrowing the CPUs around a later write changes nothing. No thread
    is started here: delta-rs starts its threads later, with every CPU, and the writes of different tables still run
    side by side. No effect where the CPUs of a thread cannot be set (Windows, macOS), or in a process whose delta-rs
    has created a session already.
    """
    if not hasattr(os, "sched_setaffinity"):
        return
    from deltalake import QueryBuilder

    cpus = os.sched_getaffinity(0)
    os.sched_setaffinity(0, {min(cpus)})
    try:
        QueryBuilder()
    finally:
        os.sched_setaffinity(0, cpus)


def write_deltalake(table_or_uri, data, **kwargs):
    """``deltalake.write_deltalake``; a path of a table the run opened is written through that table.

    The commit deletes no expired log files (``writer_post_commit_properties``). In a window run an
    overwrite of a ``match_date`` partitioned table without a predicate replaces the run's dates only;
    one that replaces the table's schema (``schema_mode="overwrite"``) replaces the whole table.

    The open table is moved to the latest version first (one LIST), so a write that is
    retried after a transient error, or follows another commit, sees the current state.
    """
    import deltalake

    if isinstance(table_or_uri, str):
        table = registered_table(table_or_uri)
        if table is not None:
            table.update_incremental()
            table_or_uri = table
    if (
        _window_predicate
        and kwargs.get("mode") == "overwrite"
        and not kwargs.get("predicate")
        and kwargs.get("schema_mode") != "overwrite"
        and "match_date" in (kwargs.get("partition_by") or ())
    ):
        kwargs["predicate"] = _window_predicate
    kwargs["post_commithook_properties"] = writer_post_commit_properties()
    return deltalake.write_deltalake(table_or_uri, data, **kwargs)
