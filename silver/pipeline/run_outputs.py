"""The silver tables one run writes: rows held on local disk during the run, one commit per table at its end.

A silver entity does not write the lake itself. It appends its result to an output table of the run
(``RunOutputs.table``), which holds the rows as parquet files in a directory of the run, so no output has to be
held whole in memory. ``commit`` writes every output table with one Delta commit, the tables concurrently. Each
writer thread streams its own parquet files with pyarrow into its own table; none of them uses the run's DuckDB
connection.

What a commit replaces:

* in a window run, the ``match_date`` partitions of the run's window, whatever the run produced for them: a date
  of the window that now yields no row is cleared by the same commit. A table with no row at all only has those
  dates deleted, and is not created (unless it is declared ``keep_empty``, or the run produced rows for it that
  were all filtered out). A ``keep_empty`` table can name dates outside the window (``extra_dates``) that the
  same commit replaces in the same way;
* without a date window, what the output table is declared with (``Replace``).

A later step of the same run that reads a table the run writes reads the held rows (``relation``), not the lake,
which keeps the previous content until the commit. In a window run a later step can also have the commit of a held
table leave rows out (``filter_rows``: the maps the run rejects are never written). A step that acts on the committed
tables is registered with ``after_commit`` and runs only when every commit succeeded.

The commits are independent: when one fails the other tables are still committed and the run fails, leaving the
window partly written. Running the window again replaces it.

A window run given a ``window_copy_directory`` also keeps the window it wrote on local disk, for a later step on
the same machine that reads it (gold): after the commit of a table, ``<directory>/<table name>`` is a Delta table
with the columns of the committed table and the rows the commit writes (without those ``filter_rows`` leaves out),
so reading the window there gives what reading it from the lake gives. A table the lake does not have (no row
ever) is there with the run's columns and no row. A step that changes the committed tables has to change the
copies too (``window_copy_paths``).

Every overwrite goes through ``delta_snapshots.write_deltalake`` with the window as its predicate, also for a
table that does not exist yet: runs of other windows write the same tables and may create one in between. A commit
that creates a table gives it the properties of ``delta_table_properties.yaml``.

The rows of a commit, and of its local copy, are streamed from the held files. A run writes them as one stream
(``delta_snapshots.limit_delta_writes_to_one_stream``): the memory of the commits does not grow with the rows of the
window.
"""

from __future__ import annotations

import contextlib
import enum
import logging
import shutil
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Collection, Dict, Iterator, List, Mapping, Optional, Sequence, Set, Tuple, Union

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from cs_platform_common.lake_access import writer_post_commit_properties

from . import delta_snapshots
from .delta_table_properties import load_properties
from .retry_utils import retry_with_backoff
from .window_sources import WindowSourceTable

logger = logging.getLogger(__name__)

# For a batch of held rows, the mask that is true for the rows the commit writes (false or null: left out).
RowFilter = Callable[[pa.RecordBatch], pa.Array]

# A commit is a chain of requests to the object store, so the commits of different tables overlap.
_COMMIT_WORKERS = 8
# Rows per batch streamed from the held files into a commit, and batches read ahead of the writer: together with
# the number of concurrent commits they bound what the readers of the commit phase hold. What is read and not yet
# written is bounded by ``delta_snapshots.limit_delta_writes_to_one_stream``.
_COMMIT_BATCH_ROWS = 65_536
_COMMIT_BATCH_READAHEAD = 2

_DATE_COLUMN = "match_date"


class Replace(enum.Enum):
    """What the commit of an output table replaces in a run without a date window."""

    DATES = "dates"  # the match_date partitions the rows hold
    TABLE = "table"  # the whole table
    MERGE = "merge"  # nothing: the rows are merged into the table on its merge keys


def _key(path: str) -> str:
    return path.replace("s3a://", "s3://").rstrip("/")


def _table_name(path: str) -> str:
    return _key(path).rsplit("/", 1)[-1]


def _date_text(value: Any) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)[:10]


def _dates_condition(days: Collection[date]) -> str:
    """replaceWhere condition of exactly ``days``: one part per run of calendar-consecutive days.

    ``=``, ``>=`` and ``<=`` only: delta-rs does not compare a date partition with the strings of a longer
    ``IN`` list.
    """
    spans: List[List[date]] = []
    for day in sorted(days):
        if spans and (day - spans[-1][1]).days == 1:
            spans[-1][1] = day
        else:
            spans.append([day, day])
    return " OR ".join(
        f"{_DATE_COLUMN} = '{first}'"
        if first == last
        else f"({_DATE_COLUMN} >= '{first}' AND {_DATE_COLUMN} <= '{last}')"
        for first, last in spans
    )


def without_file_statistics() -> Any:
    """Writer properties of a commit whose files carry no column statistics (``RunOutputs.table``)."""
    from deltalake import ColumnProperties, WriterProperties

    return WriterProperties(default_column_properties=ColumnProperties(statistics_enabled="NONE"))


class OutputTable:
    """The rows one run writes to one Delta table, held as parquet files until the commit."""

    def __init__(
        self,
        path: str,
        directory: Path,
        *,
        owner: str,
        partition_by: Sequence[str],
        replace: Replace,
        merge_keys: Sequence[str],
        keep_empty: bool,
        replace_schema: bool,
        drop_undated: bool,
        file_statistics: bool,
        extra_dates: Collection[date] = (),
    ) -> None:
        self.path = path
        self.owner = owner
        self.partition_by = list(partition_by)
        self.replace = replace
        self.merge_keys = list(merge_keys)
        # True: the table holds a complete result for its dates, so it is committed (and created) with no row too.
        self.keep_empty = keep_empty
        # True: the commit replaces the whole table and its schema, whatever the run's window.
        self.replace_schema = replace_schema
        # Dates outside the window of a window run that its commit replaces too.
        self.extra_dates = frozenset(extra_dates)
        # None: delta-rs writes its default statistics (see ``RunOutputs.table``).
        self.writer_properties = None if file_statistics else without_file_statistics()
        self.rows = 0
        # The dates the run produced rows for, whether or not a filter leaves those rows out of the commit.
        self.dates: Set[str] = set()
        self.files: List[str] = []
        # Rows the filters left out; filled by the commit.
        self.filtered_rows = 0
        # (step that asked for it, filter)
        self.filters: List[Tuple[str, RowFilter]] = []
        self._directory = directory
        self._drop_undated = drop_undated

    def append(self, data: Union[pa.Table, pa.RecordBatchReader]) -> int:
        """Hold the rows of ``data`` (a reader is streamed); returns how many rows were added.

        ``data`` without rows still records the columns of the table. In a window run a row without a
        ``match_date`` belongs to no date of the window and is left out.
        """
        schema = data.schema
        batches = data.to_batches() if isinstance(data, pa.Table) else data
        dated = _DATE_COLUMN in schema.names
        self._directory.mkdir(parents=True, exist_ok=True)
        file = self._directory / f"{len(self.files):05d}.parquet"
        written = 0
        with pq.ParquetWriter(str(file), schema) as writer:
            for batch in batches:
                if dated and self._drop_undated:
                    batch = batch.filter(pc.is_valid(batch.column(_DATE_COLUMN)))
                if batch.num_rows == 0:
                    continue
                writer.write_batch(batch)
                written += batch.num_rows
                if dated:
                    self.dates.update(
                        _date_text(value)
                        for value in pc.unique(batch.column(_DATE_COLUMN)).to_pylist()
                        if value is not None
                    )
        self.files.append(file.as_posix())
        self.rows += written
        return written

    def apply_filters(self) -> None:
        """Remove from the held files the rows that a filter does not keep.

        Runs as part of the commit: until then the rows of the run are complete for the steps that read them.
        """
        if not self.filters:
            return
        for index, file in enumerate(self.files):
            with pq.ParquetFile(file) as source:
                if source.metadata.num_rows == 0:
                    continue
                filtered_file = file[: -len(".parquet")] + "-filtered.parquet"
                removed = 0
                with pq.ParquetWriter(filtered_file, source.schema_arrow) as writer:
                    for batch in source.iter_batches(batch_size=_COMMIT_BATCH_ROWS):
                        read = batch.num_rows
                        for _, keep in self.filters:
                            batch = batch.filter(keep(batch))
                        removed += read - batch.num_rows
                        if batch.num_rows:
                            writer.write_batch(batch)
            if removed:
                self.files[index] = filtered_file
                self.rows -= removed
                self.filtered_rows += removed
        self.filters = []

    def schema(self) -> pa.Schema:
        return pa.unify_schemas([pq.read_schema(file) for file in self.files], promote_options="permissive")

    def reader(self) -> pa.RecordBatchReader:
        """A new stream over all held rows (a stream can be read once: every write attempt takes its own)."""
        dataset = ds.dataset(self.files, format="parquet", schema=self.schema())
        return dataset.scanner(
            batch_size=_COMMIT_BATCH_ROWS,
            batch_readahead=_COMMIT_BATCH_READAHEAD,
            fragment_readahead=1,
            # Pre-buffering holds the compressed columns of a whole held file, which can be a whole day of a table.
            fragment_scan_options=ds.ParquetFragmentScanOptions(pre_buffer=False),
        ).to_reader()

    def relation_sql(self) -> str:
        """FROM-clause expression over the held rows, usable from any cursor of the run."""
        files = ", ".join("'" + file.replace("'", "''") + "'" for file in self.files)
        return f"read_parquet([{files}], union_by_name=true)"


@dataclass(frozen=True)
class CommitFailure:
    """A table that was not committed, or a step after the commits that did not finish."""

    owner: str
    path: str
    error: Exception


@dataclass
class CommitReport:
    """What ``RunOutputs.commit`` did."""

    failures: List[CommitFailure] = field(default_factory=list)
    # owner -> table path -> window dates the table held and the run produced no row for
    cleared_dates: Dict[str, Dict[str, List[str]]] = field(default_factory=dict)

    def raise_first(self) -> None:
        if self.failures:
            raise self.failures[0].error


class RunOutputs:
    """The output tables of one silver run (see the module docstring)."""

    def __init__(
        self,
        *,
        match_date_start: Optional[str] = None,
        match_date_end: Optional[str] = None,
        storage_options: Optional[Dict[str, str]] = None,
        staging_directory: Optional[str] = None,
        window_copy_directory: Optional[str] = None,
        workers: int = _COMMIT_WORKERS,
    ) -> None:
        self._predicate = delta_snapshots.window_predicate(match_date_start, match_date_end)
        if window_copy_directory and self._predicate is None:
            raise ValueError("a window copy is kept by a window run: give the dates of the window")
        self._copy_directory = Path(window_copy_directory) if window_copy_directory else None
        self._start = date.fromisoformat(match_date_start) if match_date_start else None
        self._end = date.fromisoformat(match_date_end) if match_date_end else None
        self._storage_options = storage_options
        self._staging_parent = staging_directory
        self._staging_root: Optional[Path] = None
        self._workers = workers
        self._tables: Dict[str, OutputTable] = {}
        self._actions: List[Tuple[str, Callable[[], None]]] = []
        self._count = 0

    # ------------------------------------------------------------------
    # Collecting
    # ------------------------------------------------------------------

    def table(
        self,
        path: str,
        *,
        owner: str,
        partition_by: Sequence[str] = (),
        replace: Replace = Replace.TABLE,
        merge_keys: Sequence[str] = (),
        keep_empty: bool = False,
        replace_schema: bool = False,
        file_statistics: bool = True,
        extra_dates: Collection[date] = (),
    ) -> OutputTable:
        """The output table at ``path``, created on first use. ``owner`` is the entity that writes it.

        ``file_statistics=False`` commits files without column statistics, for a table whose list columns can be
        empty in every row of a file: delta-rs counts an empty list as a null there, and its reader then returns
        NULL for the whole column.

        ``extra_dates`` (``keep_empty`` tables only) are dates outside the window of a window run that the commit
        replaces with the rows held for them, or clears when the run holds none.
        """
        if extra_dates and not keep_empty:
            raise ValueError(f"{path}: extra_dates need keep_empty")
        key = _key(path)
        table = self._tables.get(key)
        if table is not None:
            if table.owner != owner:
                raise RuntimeError(f"{path} is written by {table.owner} and by {owner} in one run")
            return table
        if self._staging_root is None:
            if self._staging_parent is not None:
                Path(self._staging_parent).mkdir(parents=True, exist_ok=True)
            self._staging_root = Path(tempfile.mkdtemp(prefix="run-outputs-", dir=self._staging_parent))
        self._count += 1
        table = self._tables[key] = OutputTable(
            path,
            self._staging_root / f"{self._count:03d}",
            owner=owner,
            partition_by=partition_by,
            replace=replace,
            merge_keys=merge_keys,
            keep_empty=keep_empty,
            replace_schema=replace_schema,
            drop_undated=self._predicate is not None and not keep_empty,
            file_statistics=file_statistics,
            extra_dates=extra_dates,
        )
        return table

    def discard(self, owner: str) -> None:
        """Drop what ``owner`` handed over: nothing of an entity that failed is committed or filtered."""
        self._tables = {key: table for key, table in self._tables.items() if table.owner != owner}
        for table in self._tables.values():
            table.filters = [(name, keep) for name, keep in table.filters if name != owner]
        self._actions = [(name, action) for name, action in self._actions if name != owner]

    def filter_rows(self, path: str, keep: RowFilter, *, owner: str) -> Optional[OutputTable]:
        """Have the commit of the table at ``path`` write only the rows of the mask ``keep`` gives.

        Returns the held table, whose ``filtered_rows`` the commit fills. None, with nothing registered, when the
        run holds no rows for the path or has no date window: only a window commit replaces what the lake already
        holds for the run's dates, so otherwise the committed table has to be changed after the commit.
        """
        table = self._tables.get(_key(path))
        if table is None or self._predicate is None:
            return None
        table.filters.append((owner, keep))
        return table

    def after_commit(self, owner: str, action: Callable[[], None]) -> None:
        """Run ``action`` after the commits, in the order registered, when all of them succeeded."""
        self._actions.append((owner, action))

    # ------------------------------------------------------------------
    # Reading the rows of the run
    # ------------------------------------------------------------------

    def _readable(self, path: str, reader: str) -> Optional[OutputTable]:
        table = self._tables.get(_key(path))
        if table is None or table.owner == reader or not table.files:
            return None
        return table

    def relation(self, path: str, *, reader: str) -> Optional[str]:
        """SQL over the rows the run holds for the table at ``path``, or None to read the lake.

        The entity that writes a table reads the lake for it: its own rows are not complete yet.
        """
        table = self._readable(path, reader)
        return table.relation_sql() if table is not None else None

    def source_table(self, connection: Any, path: str, *, reader: str) -> Optional[WindowSourceTable]:
        """The held rows of the table at ``path`` as a table adapter for ``connection``, or None."""
        table = self._readable(path, reader)
        if table is None:
            return None
        return WindowSourceTable(connection, table.relation_sql(), table.schema().names)

    # ------------------------------------------------------------------
    # Committing
    # ------------------------------------------------------------------

    def commit(self) -> CommitReport:
        """Commit every output table once, concurrently, then run the ``after_commit`` actions."""
        tables = list(self._tables.values())
        actions = self._actions
        self._tables, self._actions = {}, []
        report = CommitReport()
        if tables:
            started = time.perf_counter()
            with ThreadPoolExecutor(max_workers=min(self._workers, len(tables))) as pool:
                futures = [pool.submit(self._commit_table, table) for table in tables]
            for table, future in zip(tables, futures):
                error = future.exception()
                if error is not None:
                    logger.error("Commit of %s failed: %s", table.path, error, exc_info=error)
                    report.failures.append(CommitFailure(table.owner, table.path, error))
                elif future.result():
                    days = [day.isoformat() for day in future.result()]
                    report.cleared_dates.setdefault(table.owner, {})[table.path] = days
            logger.info(
                "Committed %d of %d output table(s) in %.1fs",
                len(tables) - len(report.failures),
                len(tables),
                time.perf_counter() - started,
            )
        for owner, action in actions:
            if report.failures:
                error = RuntimeError(f"{owner} was not finished: a commit or an earlier step of the run failed")
                logger.error("%s", error)
                report.failures.append(CommitFailure(owner, "", error))
                continue
            try:
                action()
            except Exception as exc:  # noqa: BLE001 - reported to the caller
                logger.error("%s failed after the commits: %s", owner, exc, exc_info=exc)
                report.failures.append(CommitFailure(owner, "", exc))
        return report

    # ------------------------------------------------------------------
    # The local copy of the window
    # ------------------------------------------------------------------

    def window_copy_paths(self, table_paths: Mapping[str, str]) -> Dict[str, str]:
        """``{name: local copy}`` of the tables of ``table_paths`` ({name: lake path}); ``{}`` without copies."""
        if self._copy_directory is None:
            return {}
        return {name: (self._copy_directory / _table_name(path)).as_posix() for name, path in table_paths.items()}

    def _keep_window_copy(self, output: OutputTable, table: Any) -> None:
        """Replace the local copy of ``output``'s table; ``table`` is its lake table as opened before the commit."""
        from deltalake import DeltaTable, write_deltalake

        # The columns of the committed table: the commit may have created it or added columns.
        if table is None:
            table = retry_with_backoff()(delta_snapshots.open_table)(output.path, self._storage_options)
        else:
            retry_with_backoff()(table.update_incremental)()

        target = self._copy_directory / _table_name(output.path)
        shutil.rmtree(target, ignore_errors=True)
        if table is None:
            if output.files:
                write_deltalake(
                    target.as_posix(), output.reader(), mode="overwrite", partition_by=output.partition_by or None
                )
            return
        partition_by = table.metadata().partition_columns or None
        DeltaTable.create(target.as_posix(), table.schema(), partition_by=partition_by)
        if output.rows:
            # The held rows are cast to the columns of the table as the commit cast them.
            write_deltalake(
                target.as_posix(),
                output.reader(),
                mode="append",
                schema_mode="merge",
                partition_by=partition_by,
                writer_properties=output.writer_properties,
            )

    def _in_window(self, day: date) -> bool:
        return (self._start is None or day >= self._start) and (self._end is None or day <= self._end)

    def _commit_table(self, output: OutputTable) -> List[date]:
        """One commit of one table (none when there is nothing to change); returns the dates it clears."""
        started = time.perf_counter()
        windowed = self._predicate is not None and not output.replace_schema
        output.apply_filters()
        if output.filtered_rows:
            logger.info("Leaving %d row(s) out of the commit of %s", output.filtered_rows, output.path)
        # The table as the run opened it; one that was not there then (or a pipeline used on its own) is opened now.
        table = delta_snapshots.registered_table(output.path)
        if table is None:
            table = retry_with_backoff()(delta_snapshots.open_table)(output.path, self._storage_options)

        held_dates: List[date] = []
        if windowed:
            held_dates = sorted(
                day
                for day in delta_snapshots.partition_files(table)
                if self._in_window(day) or day in output.extra_dates
            )
        cleared = [day for day in held_dates if day.isoformat() not in output.dates]
        if cleared:
            logger.info(
                "Clearing %d match_date partition(s) not produced by this run from %s: %s",
                len(cleared),
                output.path,
                ", ".join(day.isoformat() for day in cleared),
            )

        # A table whose every row was filtered out is still created, as the run produced rows for it.
        create_emptied = table is None and output.filtered_rows > 0
        if output.rows == 0 and not output.keep_empty and not create_emptied:
            if held_dates:
                self._delete_dates(table, held_dates)
        else:
            if output.replace is Replace.MERGE and not windowed and table is not None and output.merge_keys:
                self._merge(table, output)
            else:
                self._overwrite(table, output, windowed)
            logger.info(
                "Committed %s: %d row(s) in %.1fs", output.path, output.rows, time.perf_counter() - started
            )
        if self._copy_directory is not None:
            self._keep_window_copy(output, table)
        return cleared

    @staticmethod
    def _delete_dates(table: Any, days: Sequence[date]) -> None:
        predicate = " OR ".join(f"{_DATE_COLUMN} = '{day.isoformat()}'" for day in days)

        def delete() -> None:
            table.update_incremental()
            table.delete(predicate, post_commithook_properties=writer_post_commit_properties())

        retry_with_backoff()(delete)()

    @staticmethod
    def _merge(table: Any, output: OutputTable) -> None:
        predicate = " AND ".join(f"target.{key} = source.{key}" for key in output.merge_keys)
        table.update_incremental()
        (
            table.merge(
                output.reader(),
                predicate=predicate,
                source_alias="source",
                target_alias="target",
                post_commithook_properties=writer_post_commit_properties(),
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )

    def _overwrite(self, table: Any, output: OutputTable, windowed: bool) -> None:
        options: Dict[str, Any] = {
            "mode": "overwrite",
            "partition_by": output.partition_by or None,
            "storage_options": self._storage_options,
            "schema_mode": "overwrite" if output.replace_schema else "merge",
            "writer_properties": output.writer_properties,
        }
        if windowed:
            options["predicate"] = (
                f"({self._predicate}) OR {_dates_condition(output.extra_dates)}"
                if output.extra_dates
                else self._predicate
            )
        elif not output.replace_schema and output.replace is Replace.DATES and table is not None and output.dates:
            options["predicate"] = " OR ".join(f"{_DATE_COLUMN} = '{day}'" for day in sorted(output.dates))
        if table is None:
            # Ignored by delta-rs when another run has created the table meanwhile.
            options["configuration"] = load_properties()

        def write() -> None:
            delta_snapshots.write_deltalake(output.path, output.reader(), **options)

        # An overwrite can be repeated: it gives the same table.
        retry_with_backoff()(write)()

    def close(self) -> None:
        """Drop what was not committed and remove the held files."""
        self._tables, self._actions = {}, []
        if self._staging_root is not None:
            shutil.rmtree(self._staging_root, ignore_errors=True)
            self._staging_root = None


@contextlib.contextmanager
def open_run_outputs(
    *,
    match_date_start: Optional[str] = None,
    match_date_end: Optional[str] = None,
    storage_options: Optional[Dict[str, str]] = None,
    staging_directory: Optional[str] = None,
    window_copy_directory: Optional[str] = None,
    workers: int = _COMMIT_WORKERS,
) -> Iterator[RunOutputs]:
    """The outputs of one run; the caller commits them. The held files are removed on exit."""
    outputs = RunOutputs(
        match_date_start=match_date_start,
        match_date_end=match_date_end,
        storage_options=storage_options,
        staging_directory=staging_directory,
        window_copy_directory=window_copy_directory,
        workers=workers,
    )
    try:
        yield outputs
    finally:
        outputs.close()
