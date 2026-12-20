"""Clear match_date partitions that a window run owned but did not write.

A silver window run owns every ``match_date`` in its ``[from, to]`` window.
The entity pipelines rewrite a date only when their result holds rows for it,
so a date that now yields nothing (the demos moved to another date, or every
row is filtered out) would keep its rows from an earlier build. This module
removes exactly those partitions after a successful entity run.

Mechanism: a Delta partition that a run rewrote has a different set of data
files afterwards (an overwrite with a ``match_date`` predicate removes the
partition's old files). A window date whose file set is unchanged by the run
was not rewritten and is therefore stale. This reads Delta metadata only, so it
does not depend on how each entity writes, and it works for entities that write
several tables (bomb events).
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Dict, FrozenSet, List, Optional, Sequence

import pyarrow as pa
from cs_platform_common.lake_access import writer_post_commit_properties

from .delta_snapshots import open_table, registered_table
from .retry_utils import retry_with_backoff

logger = logging.getLogger(__name__)

PARTITION_COLUMN = "match_date"
_PARTITION_FIELD = f"partition.{PARTITION_COLUMN}"


def partition_files(table) -> Dict[date, FrozenSet[str]]:
    """Return ``{match_date: data file paths}`` of the table's current snapshot.

    ``None`` (no table) or a table without a ``match_date`` partition gives ``{}``.
    """
    if table is None:
        return {}
    actions = pa.table(table.get_add_actions(flatten=True))
    if _PARTITION_FIELD not in actions.column_names:
        return {}
    files: Dict[date, set] = {}
    for path, day in zip(
        actions.column("path").to_pylist(),
        actions.column(_PARTITION_FIELD).to_pylist(),
    ):
        if day is not None:
            files.setdefault(day, set()).add(path)
    return {day: frozenset(paths) for day, paths in files.items()}


def snapshot_partition_files(
    table_path: str,
    storage_options: Optional[Dict[str, str]] = None,
) -> Dict[date, FrozenSet[str]]:
    """Return ``{match_date: data file paths}`` for a Delta table.

    A missing table or a table without a ``match_date`` partition gives ``{}``.
    """
    return partition_files(open_table(table_path, storage_options))


def stale_dates(
    before: Dict[date, FrozenSet[str]],
    after: Dict[date, FrozenSet[str]],
    window_start: Optional[date],
    window_end: Optional[date],
) -> List[date]:
    """Window dates whose partition exists and was not rewritten by the run."""
    return sorted(
        day
        for day, files in after.items()
        if files
        and before.get(day) == files
        and (window_start is None or day >= window_start)
        and (window_end is None or day <= window_end)
    )


def clear_dates(
    table_path: str,
    days: Sequence[date],
    storage_options: Optional[Dict[str, str]] = None,
    table=None,
) -> None:
    """Delete the given ``match_date`` partitions from a Delta table.

    ``table`` is an already opened ``DeltaTable`` at the latest version; without it the
    table is opened from ``table_path``.
    """
    from deltalake import DeltaTable

    if not days:
        return
    predicate = " OR ".join(f"{PARTITION_COLUMN} = '{day.isoformat()}'" for day in days)
    if table is None:
        table = DeltaTable(table_path, storage_options=storage_options)
    retry_with_backoff()(table.delete)(predicate, post_commithook_properties=writer_post_commit_properties())


class OwnedDateClearing:
    """Snapshot an entity's output tables before a run, clear stale dates after.

    Usage (window runs that write output only)::

        clearing = OwnedDateClearing.begin(tables, start, end, storage_options)
        pipeline.run(...)
        cleared = clearing.finish()
    """

    def __init__(
        self,
        tables: Dict[str, object],
        window_start: Optional[date],
        window_end: Optional[date],
        storage_options: Optional[Dict[str, str]],
    ) -> None:
        # Open tables at the version the run started from (None = no table yet). The
        # file sets of that version are the "before" state; finish() moves each table
        # to the latest version by reading only the commits after it, instead of
        # loading the whole snapshot again.
        self._tables = tables
        self._before = {path: partition_files(table) for path, table in tables.items()}
        self._window_start = window_start
        self._window_end = window_end
        self._storage_options = storage_options

    @classmethod
    def begin(
        cls,
        table_paths: Sequence[str],
        window_start: Optional[str],
        window_end: Optional[str],
        storage_options: Optional[Dict[str, str]] = None,
    ) -> "OwnedDateClearing":
        # A table the run already opened (delta_snapshots.run_with_open_tables) is reused, brought
        # to the latest version; the others are opened here, one load each.
        tables = {}
        for path in table_paths:
            table = registered_table(path)
            if table is not None:
                table.update_incremental()
            else:
                table = open_table(path, storage_options)
            tables[path] = table
        return cls(
            tables,
            date.fromisoformat(window_start) if window_start else None,
            date.fromisoformat(window_end) if window_end else None,
            storage_options,
        )

    def _latest(self, path: str):
        table = self._tables[path]
        if table is None:
            return open_table(path, self._storage_options)  # created by the run
        table.update_incremental()
        return table

    def finish(self) -> Dict[str, List[date]]:
        """Delete stale window dates; return ``{table_path: cleared dates}``."""
        cleared: Dict[str, List[date]] = {}
        for path, before in self._before.items():
            table = self._latest(path)
            days = stale_dates(before, partition_files(table), self._window_start, self._window_end)
            if days:
                logger.info(
                    "Clearing %d match_date partition(s) not produced by this run from %s: %s",
                    len(days),
                    path,
                    ", ".join(day.isoformat() for day in days),
                )
                clear_dates(path, days, self._storage_options, table=table)
                cleared[path] = days
        self._tables = {}
        return cleared
