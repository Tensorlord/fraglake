"""Open Delta snapshots of a silver run's output tables, shared by clearing and writes.

Over OVH S3 every ``DeltaTable(path)`` open, and every ``write_deltalake(path, ...)``
(which opens the table first), loads the table snapshot: a LIST of the log, the last
checkpoint and the commits after it, about 0.5-1 s each, in sequence. A window run
opened each output table once for the owned-date clearing and again for its write.

``run_with_open_tables`` opens all output tables of a run once, in parallel (the loads
are independent round trips), and keeps them for the run. ``write_deltalake`` and
``table_exists`` here take the place of the delta-rs calls at the silver write sites:
for a table opened by the run, a write hands the open table to delta-rs (brought to
the latest version first, so a retried write sees the commits made meanwhile) and the
existence probe needs no request. Without a run context, or for a table that did not
exist when the run started, both behave exactly like the delta-rs calls.
"""

from __future__ import annotations

import contextlib
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Iterator, Optional, Sequence

from cs_platform_common.lake_access import writer_post_commit_properties

logger = logging.getLogger(__name__)

# Snapshot loads are latency-bound, not CPU-bound: a thread per table, bounded.
_OPEN_WORKERS = 8

# Output-table path (no trailing slash) -> table opened by the current run.
_open_tables: Dict[str, Any] = {}
# Path -> table opened for reading by the current run (tables the run does not write).
_read_tables: Dict[str, Any] = {}
_run_active = False


def _key(path: str) -> str:
    return path.rstrip("/")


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
) -> Iterator[Dict[str, Any]]:
    """Open the run's output tables once; keep them for the writes and clearing of the run."""
    global _run_active
    if _run_active:
        raise RuntimeError("run_with_open_tables is not re-entrant")
    _run_active = True
    try:
        opened = open_tables(table_paths, storage_options)
    except BaseException:
        _run_active = False
        raise
    _open_tables.update({_key(path): table for path, table in opened.items() if table is not None})
    try:
        yield opened
    finally:
        _open_tables.clear()
        _read_tables.clear()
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


def write_deltalake(table_or_uri, data, **kwargs):
    """``deltalake.write_deltalake``; a path of a table the run opened is written through that table.

    The commit deletes no expired log files (``writer_post_commit_properties``).

    The open table is moved to the latest version first (one LIST), so a write that is
    retried after a transient error, or follows another commit, sees the current state.
    """
    import deltalake

    if isinstance(table_or_uri, str):
        table = registered_table(table_or_uri)
        if table is not None:
            table.update_incremental()
            table_or_uri = table
    kwargs["post_commithook_properties"] = writer_post_commit_properties()
    return deltalake.write_deltalake(table_or_uri, data, **kwargs)
