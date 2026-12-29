"""The record of the dates whose window run has not finished: the silver table ``unfinished_window_dates``.

A window run records its dates before it does anything that can fail or get the process killed, and removes them
only after every commit and every step after the commits succeeded. The window selection selects what is recorded
(``window_selection``). The table lies under the output root of the run, so a scratch run keeps its own record.

A row is a date and the id of the run that recorded it. A full build (every enabled entity) removes every row of its
dates; a run of fewer entities removes only its own rows, so it cannot drop what a full build left unfinished.

Windows of other dates run at the same time. The write and the removal are both limited to the run's dates by a
predicate on the partition column, so delta-rs sees no conflict between them (a plain append would conflict with
the removal of another run). Only the creation of the table can collide, and the write is then repeated.
"""

from __future__ import annotations

import uuid
from datetime import date, timedelta
from typing import Callable, Dict, Iterable, List, Optional

import pyarrow as pa
from cs_platform_common.lake_access import writer_post_commit_properties

from . import delta_snapshots
from .delta_table_properties import load_properties
from .retry_utils import retry_with_backoff

UNFINISHED_DATES_TABLE = "unfinished_window_dates"
_SCHEMA = pa.schema([("match_date", pa.date32()), ("run_id", pa.string())])


class UnfinishedWindow:
    """What one window run keeps in the record at ``table_path``.

    ``match_date_start`` and ``match_date_end`` are the inclusive ISO bounds of the window (None = open; at least
    one is given).
    """

    def __init__(
        self,
        table_path: str,
        *,
        match_date_start: Optional[str],
        match_date_end: Optional[str],
        storage_options: Optional[Dict[str, str]] = None,
    ) -> None:
        self._window = delta_snapshots.window_predicate(match_date_start, match_date_end)
        if self._window is None:
            raise ValueError("the record is of a window run: give a date of the window")
        self._start = date.fromisoformat(match_date_start) if match_date_start else None
        self._end = date.fromisoformat(match_date_end) if match_date_end else None
        self._path = table_path
        self._storage_options = storage_options
        self._run_id = uuid.uuid4().hex

    @property
    def _own_rows(self) -> str:
        return f"{self._window} AND run_id = '{self._run_id}'"

    def _dates(self, known_dates: Callable[[], Iterable[date]]) -> List[date]:
        if self._start is not None and self._end is not None:
            return [self._start + timedelta(days=offset) for offset in range((self._end - self._start).days + 1)]
        return sorted(
            day
            for day in known_dates()
            if (self._start is None or day >= self._start) and (self._end is None or day <= self._end)
        )

    def record(self, known_dates: Callable[[], Iterable[date]]) -> None:
        """Record the dates of the window: every day between its two bounds.

        A window with an open bound has no last (or first) day: its dates are those of ``known_dates`` within the
        other bound. ``known_dates`` is called for such a window only.
        """
        days = self._dates(known_dates)
        if not days:
            return
        rows = pa.table({"match_date": days, "run_id": [self._run_id] * len(days)}, schema=_SCHEMA)

        def write() -> None:
            delta_snapshots.write_deltalake(
                self._path,
                rows,
                mode="overwrite",
                partition_by=["match_date"],
                predicate=self._own_rows,
                storage_options=self._storage_options,
                # Ignored by delta-rs for a table that exists.
                configuration=load_properties(),
            )

        # The write replaces this run's own rows, so it can be repeated.
        retry_with_backoff()(write)()

    def clear(self, *, every_run: bool) -> None:
        """Remove the rows of the window's dates: those of every run, or with ``every_run`` False this run's."""
        predicate = self._window if every_run else self._own_rows

        def delete() -> None:
            table = delta_snapshots.open_table(self._path, self._storage_options)
            if table is not None:
                table.delete(predicate, post_commithook_properties=writer_post_commit_properties())

        retry_with_backoff()(delete)()
