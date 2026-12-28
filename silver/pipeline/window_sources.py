"""Bronze tables of one silver window run, read from the lake once.

Over object storage a Delta snapshot load or a ``delta_scan`` bind costs seconds whatever the amount of data it
returns, and a silver window run used to repeat it for every query that touched a bronze table (views, row counts,
schema probes, identity evidence, registries, the entities' day reads). A window run needs a few hundred megabytes of
bronze at most, so this module reads each bronze table of the window once, concurrently, restricted to the window's
dates, into storage that belongs to the run, and every later reader of that table reads from there:

* a DuckDB table in an in-memory database attached to the run's connection, while the tables held in memory stay
  inside a byte budget;
* otherwise a parquet file in the run's spill directory with a view of the same name over it, so a window that does
  not fit in memory (a month) is read from local disk instead of holding every table.

Nothing is kept between runs: closing the context detaches the database and removes the spill directory.

A reader that records which data files its result came from names the table in ``snapshot_paths``: it is opened with
delta-rs before its rows are read, so the files that snapshot (``source_snapshot``) lists are never newer than the
copy.

Readers do not know which of the two holds a table. They ask for a relation name (``source_relation``), a table
adapter with the few reads the chunked entity pipelines make (``source_table``), or prefetch a group of tables
(``prefetch``). Each answers ``None`` when the run has no window sources, when the window differs from the one the
sources were read for, or when the table could not be read; the reader then reads the lake itself, as it did before,
and meets the same error as before for a table that is absent.

A step of the run may serve a table as a view over its rows (``WindowSources.overlay``), as ``demo_team_names`` does
to fill blank team names. Readers then get the view; a reader that needs the rows as bronze holds them asks for
``raw`` ones.
"""

from __future__ import annotations

import contextlib
import itertools
import logging
import re
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from . import delta_snapshots

logger = logging.getLogger(__name__)

# Tables are read in parallel: each read is a chain of sequential requests to the object store, so the reads of
# different tables overlap instead of queueing.
_READ_WORKERS = 8
# Rows per Arrow batch while a table streams from the lake.
_BATCH_ROWS = 131_072
# Bytes of Arrow data the run holds in memory across all its tables. A table that would take the run past the
# budget stays on local disk as parquet instead.
_MEMORY_BUDGET_BYTES = 1 << 30

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_COMPARISON_OPERATORS = frozenset({"=", ">=", "<=", ">", "<"})

_DATABASE_COUNTER = itertools.count(1)

# connection id -> the window sources of the run that owns the connection
_ACTIVE: Dict[int, "WindowSources"] = {}
_ACTIVE_LOCK = threading.Lock()

Window = Tuple[Optional[str], Optional[str]]


def _quote(value: str) -> str:
    return value.replace("'", "''")


def _window_predicate(date_expression: str, match_date_start: Optional[str], match_date_end: Optional[str]) -> str:
    clauses: List[str] = []
    if match_date_start is not None:
        clauses.append(f"{date_expression} >= '{_quote(match_date_start)}'")
    if match_date_end is not None:
        clauses.append(f"{date_expression} <= '{_quote(match_date_end)}'")
    return " AND ".join(clauses)


def scan_delta_window(cursor: Any, path: str, predicate: str) -> pa.RecordBatchReader:
    """Stream the rows of the Delta table at ``path`` that satisfy ``predicate`` (one ``delta_scan`` bind).

    The predicate compares the bare ``match_date`` column so that the scan prunes to the window's partitions.
    """
    sql = f"SELECT * FROM delta_scan('{_quote(path)}') WHERE {predicate}"
    return cursor.execute(sql).fetch_record_batch(_BATCH_ROWS)


Reader = Callable[[Any, str, str], pa.RecordBatchReader]
# The SELECT a table is served as, from the relation that holds its rows and its columns; None serves the rows.
Overlay = Callable[[str, Sequence[str]], Optional[str]]


class _MemoryBudget:
    """Bytes of Arrow data the run may hold in memory, shared by the reads that run concurrently."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._used = 0
        self._lock = threading.Lock()

    def try_take(self, size: int) -> bool:
        with self._lock:
            if self._used + size > self._limit:
                return False
            self._used += size
            return True

    def give_back(self, size: int) -> None:
        with self._lock:
            self._used -= size


@dataclass(frozen=True)
class SourceEntry:
    """One bronze table of the window, read."""

    path: str
    relation: str
    columns: Tuple[str, ...]
    rows: int
    memory_bytes: int
    spilled: bool
    seconds: float
    # The Delta table as opened before the rows were read, for a table of ``snapshot_paths``; else None.
    snapshot: Any = None


@dataclass(frozen=True)
class SourceFailure:
    """One bronze table of the window that could not be read."""

    path: str
    error: Exception


class WindowSourceTable:
    """The reads that chunked entity pipelines make of a bronze table, answered from the window sources.

    ``rows_sql`` gives the rows as SQL for a query on the run's connection; ``read_arrow`` mirrors ``DeltaTable.to_pyarrow_table(partitions=..., columns=...)`` with the one row filter
    those pipelines use (``match_id`` equal to a value). ``partition_days`` lists the ``match_date`` values that
    hold rows, where a Delta table lists its partition directories.
    """

    def __init__(self, connection: Any, relation: str, columns: Sequence[str]) -> None:
        self._connection = connection
        self._relation = relation
        self.column_names: List[str] = list(columns)

    @staticmethod
    def _identifier(name: str) -> str:
        if not _IDENTIFIER.match(name):
            raise ValueError(f"unsupported column name {name!r}")
        return f'"{name}"'

    def _where(
        self, partitions: Optional[Sequence[Tuple[str, str, str]]], match_id: Any
    ) -> Tuple[str, List[Any]]:
        clauses: List[str] = []
        parameters: List[Any] = []
        for column, operator, value in partitions or ():
            if operator not in _COMPARISON_OPERATORS:
                raise ValueError(f"unsupported partition operator {operator!r}")
            clauses.append(f"{self._identifier(column)} {operator} '{_quote(str(value))}'")
        if match_id is not None:
            clauses.append('"match_id" = ?')
            parameters.append(match_id)
        return (f"WHERE {' AND '.join(clauses)}" if clauses else ""), parameters

    @staticmethod
    def _as_table(result: Any) -> pa.Table:
        if isinstance(result, pa.Table):
            return result
        if isinstance(result, pa.RecordBatchReader):
            return result.read_all()
        return pa.Table.from_batches(list(result))

    def rows_sql(self, partitions: Optional[Sequence[Tuple[str, str, str]]] = None) -> str:
        """SELECT of the rows of ``partitions``, for a query on the run's connection: no copy is made."""
        where, _ = self._where(partitions, None)
        return f"SELECT * FROM {self._relation} {where}"

    def read_arrow(
        self,
        partitions: Optional[Sequence[Tuple[str, str, str]]] = None,
        columns: Optional[Sequence[str]] = None,
        match_id: Any = None,
    ) -> pa.Table:
        select_list = ", ".join(self._identifier(name) for name in columns) if columns else "*"
        where, parameters = self._where(partitions, match_id)
        sql = f"SELECT {select_list} FROM {self._relation} {where}"
        return self._as_table(self._connection.execute(sql, parameters or None).arrow())

    def partition_days(self, partitions: Optional[Sequence[Tuple[str, str, str]]] = None) -> List[str]:
        if "match_date" not in self.column_names:
            return []
        where, parameters = self._where(partitions, None)
        sql = (
            f'SELECT DISTINCT CAST("match_date" AS VARCHAR) FROM {self._relation} {where} '
            'ORDER BY 1'
        )
        return [row[0] for row in self._connection.execute(sql, parameters or None).fetchall() if row[0] is not None]


def table_column_names(table: Any) -> List[str]:
    """Column names of a window source table or of a ``DeltaTable``."""
    if isinstance(table, WindowSourceTable):
        return list(table.column_names)
    return [field.name for field in table.schema().fields]


class WindowSources:
    """The bronze tables of one window run, each read from the lake once (see the module docstring)."""

    def __init__(
        self,
        connection: Any,
        *,
        match_date_start: Optional[str],
        match_date_end: Optional[str],
        spill_directory: Optional[str] = None,
        memory_budget_bytes: int = _MEMORY_BUDGET_BYTES,
        reader: Reader = scan_delta_window,
        workers: int = _READ_WORKERS,
        snapshot_paths: Iterable[str] = (),
        storage_options: Optional[Dict[str, str]] = None,
    ) -> None:
        if match_date_start is None and match_date_end is None:
            raise ValueError("window sources need a date window: set match_date_start or match_date_end")
        self._connection = connection
        self.window: Window = (match_date_start, match_date_end)
        self._spill_parent = spill_directory
        self._spill_root: Optional[Path] = None
        self._spill_lock = threading.Lock()
        self._budget = _MemoryBudget(memory_budget_bytes)
        self._reader = reader
        self._workers = workers
        self._snapshot_paths = frozenset(snapshot_paths)
        self._storage_options = storage_options
        self._database = f"_window_sources_{next(_DATABASE_COUNTER)}"
        self._results: Dict[str, Any] = {}
        self._overlays: Dict[str, Overlay] = {}
        # path -> the relation an overlaid table is served as, built when first asked for
        self._served: Dict[str, str] = {}
        self._names = itertools.count(1)
        self._closed = False
        connection.execute(f"ATTACH ':memory:' AS {self._database}")

    # ------------------------------------------------------------------
    # Reading
    # ------------------------------------------------------------------

    def prefetch(self, paths: Iterable[str]) -> None:
        """Read the tables at ``paths`` that no earlier call read, concurrently, once each."""
        pending = [path for path in dict.fromkeys(paths) if path not in self._results]
        if not pending:
            return
        jobs = [(path, f"source_{next(self._names)}_{self._table_label(path)}") for path in pending]
        started = time.perf_counter()
        if len(jobs) == 1:
            outcomes = [self._load(*jobs[0])]
        else:
            with ThreadPoolExecutor(max_workers=min(self._workers, len(jobs))) as pool:
                outcomes = list(pool.map(lambda job: self._load(*job), jobs))
        for outcome in outcomes:
            self._results[outcome.path] = outcome
            if isinstance(outcome, SourceFailure):
                logger.warning(
                    "Window source %s could not be read (%s); readers of that table go to the lake",
                    outcome.path,
                    outcome.error,
                )
            else:
                logger.info(
                    "Window source %s: %d rows, %.1f MiB, %s, %.1fs",
                    outcome.path,
                    outcome.rows,
                    outcome.memory_bytes / (1 << 20),
                    "local parquet" if outcome.spilled else "memory",
                    outcome.seconds,
                )
        logger.info(
            "Read %d bronze table(s) for the window %s -> %s in %.1fs",
            len(jobs),
            self.window[0] or "earliest",
            self.window[1] or "latest",
            time.perf_counter() - started,
        )

    @staticmethod
    def _table_label(path: str) -> str:
        label = re.sub(r"[^A-Za-z0-9_]", "_", path.rstrip("/").rsplit("/", 1)[-1])
        return label or "table"

    def _open_reader(self, cursor: Any, path: str) -> pa.RecordBatchReader:
        start, end = self.window
        try:
            return self._reader(cursor, path, _window_predicate("match_date", start, end))
        except duckdb.BinderException:
            # A table without a match_date column carries match_datetime; the readers derive the date from it.
            return self._reader(cursor, path, _window_predicate("CAST(match_datetime AS DATE)", start, end))

    def _spill_file(self, name: str) -> Path:
        with self._spill_lock:
            if self._spill_root is None:
                if self._spill_parent is not None:
                    Path(self._spill_parent).mkdir(parents=True, exist_ok=True)
                self._spill_root = Path(tempfile.mkdtemp(prefix="window-sources-", dir=self._spill_parent))
            return self._spill_root / f"{name}.parquet"

    def _open_snapshot(self, path: str) -> Any:
        """The table of ``snapshot_paths`` as it is now; None for another table or when it cannot be opened."""
        if path not in self._snapshot_paths:
            return None
        try:
            return delta_snapshots.open_table(path, self._storage_options)
        except Exception as exc:  # noqa: BLE001 - the reader of the snapshot opens the table itself
            logger.warning("Window source %s: no snapshot before the read (%s)", path, exc)
            return None

    def _load(self, path: str, name: str) -> Any:
        """Stream one table into memory or, past the budget, into a parquet file; ``SourceEntry`` or failure."""
        started = time.perf_counter()
        relation = f"{self._database}.{name}"
        batches: List[pa.RecordBatch] = []
        held = 0
        rows = 0
        writer: Optional[pq.ParquetWriter] = None
        spill_file: Optional[Path] = None
        cursor = self._connection.cursor()
        try:
            # Before the read: the files the snapshot lists must not be newer than the rows.
            snapshot = self._open_snapshot(path)
            reader = self._open_reader(cursor, path)
            schema = reader.schema
            for batch in reader:
                rows += batch.num_rows
                if writer is None:
                    size = batch.nbytes
                    if self._budget.try_take(size):
                        held += size
                        batches.append(batch)
                        continue
                    spill_file = self._spill_file(name)
                    writer = pq.ParquetWriter(str(spill_file), schema)
                    for kept in batches:
                        writer.write_batch(kept)
                    self._budget.give_back(held)
                    held = 0
                    batches = []
                writer.write_batch(batch)
            if writer is not None:
                writer.close()
                writer = None
                cursor.execute(
                    f"CREATE VIEW {relation} AS SELECT * FROM read_parquet('{_quote(str(spill_file))}')"
                )
            else:
                holder = f"_window_source_rows_{name}"
                cursor.register(holder, pa.Table.from_batches(batches, schema=schema))
                try:
                    cursor.execute(f"CREATE TABLE {relation} AS SELECT * FROM {holder}")
                finally:
                    cursor.unregister(holder)
                batches = []
            return SourceEntry(
                path=path,
                relation=relation,
                columns=tuple(schema.names),
                rows=rows,
                memory_bytes=held,
                spilled=spill_file is not None,
                seconds=time.perf_counter() - started,
                snapshot=snapshot,
            )
        except Exception as exc:  # noqa: BLE001 - reported per table; readers fall back to the lake
            self._budget.give_back(held)
            if writer is not None:
                with contextlib.suppress(Exception):
                    writer.close()
            if spill_file is not None:
                with contextlib.suppress(OSError):
                    spill_file.unlink()
            return SourceFailure(path=path, error=exc)
        finally:
            with contextlib.suppress(Exception):
                cursor.close()

    # ------------------------------------------------------------------
    # Lookups
    # ------------------------------------------------------------------

    def entry(self, path: str) -> Optional[SourceEntry]:
        """The read table at ``path`` (read now if no one asked for it yet), or None when it cannot be read."""
        if path not in self._results:
            self.prefetch([path])
        result = self._results.get(path)
        return result if isinstance(result, SourceEntry) else None

    def relation(self, path: str, *, raw: bool = False) -> Optional[str]:
        """SQL name the table at ``path`` is read as, or None when it cannot be read.

        ``raw`` gives the rows as they were read, without the table's overlay.
        """
        entry = self.entry(path)
        if entry is None:
            return None
        if raw or path not in self._overlays:
            return entry.relation
        if path not in self._served:
            select = self._overlays[path](entry.relation, entry.columns)
            served = entry.relation
            if select is not None:
                served = f"{entry.relation}_served"
                # On a cursor: the connection may be streaming the result of another read.
                with contextlib.closing(self._connection.cursor()) as cursor:
                    cursor.execute(f"CREATE VIEW {served} AS {select}")
            self._served[path] = served
        return self._served[path]

    def overlay(self, path: str, build: Overlay) -> None:
        """Serve the table at ``path`` as ``build`` selects it; set before the table's first reader."""
        self._overlays[path] = build

    def create_table(self, name: str, rows: pa.Table) -> str:
        """A run-local table of ``rows`` for an overlay to read, dropped with the sources; returns its SQL name."""
        relation = f"{self._database}.{name}"
        holder = f"_window_source_rows_{name}"
        with contextlib.closing(self._connection.cursor()) as cursor:
            cursor.register(holder, rows)
            try:
                cursor.execute(f"CREATE TABLE {relation} AS SELECT * FROM {holder}")
            finally:
                cursor.unregister(holder)
        return relation

    def entries(self) -> List[SourceEntry]:
        return [result for result in self._results.values() if isinstance(result, SourceEntry)]

    def failures(self) -> List[SourceFailure]:
        return [result for result in self._results.values() if isinstance(result, SourceFailure)]

    def close(self) -> None:
        """Drop the run-local tables and remove the spill directory."""
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(Exception):
            self._connection.execute(f"DETACH DATABASE {self._database}")
        if self._spill_root is not None:
            shutil.rmtree(self._spill_root, ignore_errors=True)


@contextlib.contextmanager
def open_window_sources(
    connection: Any,
    *,
    match_date_start: Optional[str],
    match_date_end: Optional[str],
    paths: Iterable[str] = (),
    spill_directory: Optional[str] = None,
    memory_budget_bytes: int = _MEMORY_BUDGET_BYTES,
    reader: Reader = scan_delta_window,
    workers: int = _READ_WORKERS,
    snapshot_paths: Iterable[str] = (),
    storage_options: Optional[Dict[str, str]] = None,
) -> Iterator[WindowSources]:
    """Window sources for the run that owns ``connection``; ``paths`` are read up front, concurrently.

    Every reader of the run that is given the same window finds the sources through the connection. The
    context removes them, and the spill files, on exit.
    """
    sources = WindowSources(
        connection,
        match_date_start=match_date_start,
        match_date_end=match_date_end,
        spill_directory=spill_directory,
        memory_budget_bytes=memory_budget_bytes,
        reader=reader,
        workers=workers,
        snapshot_paths=snapshot_paths,
        storage_options=storage_options,
    )
    with _ACTIVE_LOCK:
        if id(connection) in _ACTIVE:
            sources.close()
            raise RuntimeError("this connection already has window sources")
        _ACTIVE[id(connection)] = sources
    try:
        sources.prefetch(paths)
        yield sources
    finally:
        with _ACTIVE_LOCK:
            _ACTIVE.pop(id(connection), None)
        sources.close()


def is_bronze_path(bronze_base_path: str, path: str) -> bool:
    """True when ``path`` is a table under the bronze base path.

    Window sources are a copy of bronze taken at the start of the run. A silver table is written during the run and
    is always read from the lake, so readers that serve both layers ask this before they ask for a source.
    """
    base = bronze_base_path.replace("s3a://", "s3://").rstrip("/")
    return path.replace("s3a://", "s3://").startswith(base + "/")


def active_sources(
    connection: Any, match_date_start: Optional[str], match_date_end: Optional[str]
) -> Optional[WindowSources]:
    """The window sources of the run that owns ``connection``, when they are of this window."""
    sources = _ACTIVE.get(id(connection))
    if sources is None or sources.window != (match_date_start, match_date_end):
        return None
    return sources


def is_active(connection: Any, match_date_start: Optional[str], match_date_end: Optional[str]) -> bool:
    """True when the run that owns ``connection`` has window sources for this window."""
    return active_sources(connection, match_date_start, match_date_end) is not None


def prefetch(
    connection: Any, paths: Iterable[str], match_date_start: Optional[str], match_date_end: Optional[str]
) -> None:
    """Read the listed tables now, concurrently, when the run has window sources for this window."""
    sources = active_sources(connection, match_date_start, match_date_end)
    if sources is not None:
        sources.prefetch(paths)


def source_relation(
    connection: Any,
    path: str,
    match_date_start: Optional[str],
    match_date_end: Optional[str],
    *,
    raw: bool = False,
) -> Optional[str]:
    """SQL name of the window's rows of the bronze table at ``path``, or None to read the lake.

    ``raw`` asks for the rows as bronze holds them (``WindowSources.relation``).
    """
    sources = active_sources(connection, match_date_start, match_date_end)
    return sources.relation(path, raw=raw) if sources is not None else None


def source_snapshot(
    connection: Any, path: str, match_date_start: Optional[str], match_date_end: Optional[str]
) -> Any:
    """The Delta table at ``path`` as opened before its window rows were read, or None.

    Only a table of the sources' ``snapshot_paths`` has one.
    """
    sources = active_sources(connection, match_date_start, match_date_end)
    entry = sources.entry(path) if sources is not None else None
    return entry.snapshot if entry is not None else None


def source_table(
    connection: Any,
    path: str,
    match_date_start: Optional[str],
    match_date_end: Optional[str],
    *,
    raw: bool = False,
) -> Optional[WindowSourceTable]:
    """The window's rows of the bronze table at ``path`` as a table adapter, or None to read the lake.

    ``raw`` asks for the rows as bronze holds them (``WindowSources.relation``).
    """
    sources = active_sources(connection, match_date_start, match_date_end)
    entry = sources.entry(path) if sources is not None else None
    if entry is None:
        return None
    return WindowSourceTable(connection, sources.relation(path, raw=raw), entry.columns)
