"""Shared DuckDB -> Delta Lake write utility for dbt Python models.

Usage in a dbt Python model:
    import sys, pathlib
    _p = pathlib.Path(__file__).resolve()
    _REPO = next(
        (q for q in _p.parents if (q / "gold_pipeline" / "__init__.py").exists()),
        None,
    )
    if _REPO is None:
        raise RuntimeError(
            f"gold_pipeline package not found from {_p}. "
            "Ensure the model is run from a worktree containing gold_pipeline/."
        )
    if str(_REPO) not in sys.path:
        sys.path.insert(0, str(_REPO))
    from gold_pipeline.delta_writer import write_gold_delta, get_storage_options

Design:
- get_storage_options() returns validated OVH credentials from the shared lake contract.
- replace_gold_table() replaces a whole table with rows it reads itself, safe against other
  writers of that table on any host (optimistic: a lost commit reads and writes again).
- write_gold_delta() wraps write_deltalake() with the standard gold mart conventions:
    * mode="overwrite" + predicate (replaceWhere partitioned overwrite)
    * partition_by=["match_date"] (all gold marts share this partition key)
    * a table this call creates gets delta.checkpointInterval=10 (gold_pipeline.table_properties);
      an existing table keeps the properties it has
    * schema_mode=None (strict: raises loudly on schema drift, never silently merges),
      except for tables the operator named in GOLD_SCHEMA_EVOLUTION for this run
      (see gold_pipeline.schema_evolution)
- acquire/release_write_lock() provide a portable file-based lock to prevent concurrent
  Delta log corruption when multiple dbt Python models write to the same partition.
"""

import os
import random
import re
import tempfile
import time
from collections.abc import Callable, Mapping

import duckdb
import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, write_deltalake
from deltalake.exceptions import CommitFailedError, DeltaError
from cs_platform_common.lake_access import (
    LakeSettings,
    storage_options,
    writer_post_commit_properties,
)

from gold_pipeline.schema_evolution import schema_mode_for
from gold_pipeline.table_properties import configuration_for_new_table


def _cast_ntz_timestamps_to_utc(table: pa.Table) -> pa.Table:
    """Cast all NTZ (no-timezone) timestamp columns to UTC.

    DuckDB emits TIMESTAMP as pa.timestamp('us') (NTZ). Delta Lake's TimestampNtzType
    requires explicit table protocol support (reader v3 / writer v7). Existing Trino-written
    tables use TimestampType (UTC-stored), so casting NTZ→UTC is both schema-compatible
    and avoids the TimestampWithoutTimezone feature requirement in delta-rs 1.x.
    """
    new_fields = []
    new_cols = []
    for i in range(table.num_columns):
        field = table.schema.field(i)
        col = table.column(i)
        if pa.types.is_timestamp(field.type) and field.type.tz is None:
            utc_type = pa.timestamp(field.type.unit, tz="UTC")
            new_fields.append(field.with_type(utc_type))
            new_cols.append(col.cast(utc_type))
        else:
            new_fields.append(field)
            new_cols.append(col)
    return pa.table(
        {f.name: c for f, c in zip(new_fields, new_cols)},
        schema=pa.schema(new_fields),
    )


def get_storage_options(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return validated OVH delta-rs options for this single-table writer."""
    settings = LakeSettings.from_environment(environ)
    return storage_options(settings, allow_unsafe_rename=True)


# ---------------------------------------------------------------------------
# Deadlock-safe Arrow conversion
# ---------------------------------------------------------------------------

_DUCKDB_TO_PA: dict[str, "pa.DataType"] = {
    "BOOLEAN": pa.bool_(),
    "TINYINT": pa.int8(),
    "SMALLINT": pa.int16(),
    "INTEGER": pa.int32(),
    "BIGINT": pa.int64(),
    "UTINYINT": pa.uint8(),
    "USMALLINT": pa.uint16(),
    "UINTEGER": pa.uint32(),
    "UBIGINT": pa.uint64(),
    "FLOAT": pa.float32(),
    "DOUBLE": pa.float64(),
    "VARCHAR": pa.string(),
    "DATE": pa.date32(),
    "TIMESTAMP": pa.timestamp("us"),
    "TIMESTAMP_S": pa.timestamp("s"),
    "TIMESTAMP_MS": pa.timestamp("ms"),
    "TIMESTAMP_NS": pa.timestamp("ns"),
    "TIMESTAMP WITH TIME ZONE": pa.timestamp("us", tz="UTC"),
    "TIME": pa.time64("us"),
}

_DECIMAL_RE = re.compile(r"DECIMAL\((\d+),\s*(\d+)\)")


def _pa_type_from_duckdb(duckdb_type: str) -> "pa.DataType":
    """Map a DuckDB type string (from ``relation.description``) to a PyArrow type.

    Handles scalars from _DUCKDB_TO_PA, DECIMAL(p,s), HUGEINT, and one-dimensional
    arrays (``<T>[]`` -> ``pa.list_(<T>)``, recursive). Raises RuntimeError on
    unmapped types — loud failure beats silent schema drift.
    """
    t = duckdb_type.upper()
    if t.endswith("[]"):
        return pa.list_(_pa_type_from_duckdb(t[:-2]))
    if t in _DUCKDB_TO_PA:
        return _DUCKDB_TO_PA[t]
    m = _DECIMAL_RE.fullmatch(t)
    if m:
        return pa.decimal128(int(m.group(1)), int(m.group(2)))
    if t == "HUGEINT":
        # NOTE: values >= 10^38 (possible in DuckDB's 128-bit HUGEINT domain)
        # raise ArrowInvalid here because decimal128(38,0) enforces precision,
        # while .arrow() tolerates the overflow. Unreachable for the gold marts
        # and loud by design — no silent truncation.
        return pa.decimal128(38, 0)
    raise RuntimeError(
        f"relation_to_arrow: unmapped DuckDB type {duckdb_type!r}; "
        "extend _DUCKDB_TO_PA for this model's output type"
    )


def relation_to_arrow(rel: duckdb.DuckDBPyRelation) -> pa.Table:
    """Deadlock-safe replacement for ``rel.arrow().read_all()``.

    DuckDB 1.5.5 intermittently deadlocks (all worker threads parked in futex,
    zero open sockets, ~0% CPU) when a query result is delivered via the Arrow
    output path (``.arrow().read_all()`` and ``con.execute`` +
    ``fetch_arrow_table`` both hit it; reproduced 7/7 on the gold build window
    2026-03-13..20 in gold_team_round_stats). ``rel.fetchall()`` does not
    trigger the deadlock (7/7 passes), so this helper fetches tuples and
    rebuilds the Arrow table with an explicit schema derived from the
    relation's DuckDB column types. The result is schema-identical to what
    ``.arrow().read_all()`` produces — verified byte-identical delta
    schemaString (46 fields) against the prod gold_team_round_stats table.
    (One intentional exception: TIMESTAMP WITH TIME ZONE is pinned to
    tz=UTC, whereas ``.arrow()`` uses the machine-local tz; no mart model
    emits TIMESTAMPTZ — all timestamps are NTZ casts.)
    """
    rows = rel.fetchall()
    fields = [
        pa.field(col[0], _pa_type_from_duckdb(str(col[1])))
        for col in rel.description
    ]
    schema = pa.schema(fields)
    columns = list(zip(*rows)) if rows else [[] for _ in fields]
    arrays = [pa.array(col, type=f.type) for col, f in zip(columns, fields)]
    return pa.Table.from_arrays(arrays, schema=schema)


def acquire_write_lock(lock_path: str, timeout_s: int = 60):
    """Acquire an exclusive file-based lock.

    Returns the open file handle; caller must pass it to release_write_lock().
    Uses msvcrt.locking on Windows, fcntl.flock on POSIX.
    Raises TimeoutError if the lock cannot be acquired within timeout_s seconds.
    """
    import sys

    os.makedirs(os.path.dirname(lock_path), exist_ok=True)
    lock_fh = open(lock_path, "w")
    start = time.monotonic()

    if sys.platform == "win32":
        import msvcrt

        while True:
            try:
                msvcrt.locking(lock_fh.fileno(), msvcrt.LK_NBLCK, 1)
                return lock_fh
            except OSError:
                if time.monotonic() - start > timeout_s:
                    lock_fh.close()
                    raise TimeoutError(
                        f"Could not acquire Delta write lock at {lock_path} after {timeout_s}s"
                    )
                time.sleep(0.5)
    else:
        import fcntl

        while True:
            try:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                return lock_fh
            except BlockingIOError:
                if time.monotonic() - start > timeout_s:
                    lock_fh.close()
                    raise TimeoutError(
                        f"Could not acquire Delta write lock at {lock_path} after {timeout_s}s"
                    )
                time.sleep(0.5)


def release_write_lock(lock_fh) -> None:
    """Release the file lock acquired by acquire_write_lock()."""
    import sys

    try:
        if sys.platform == "win32":
            import msvcrt

            msvcrt.locking(lock_fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
    finally:
        lock_fh.close()


# Attempts of one whole-table replacement. A lost commit means another writer finished, so only as
# many losses in a row as there are writers can happen by chance.
REPLACE_ATTEMPTS = 10
# Longest pause before the next attempt, per attempt already lost.
REPLACE_BACKOFF_S = 1.0


def replace_gold_table(
    read_rows: Callable[[], pa.Table],
    delta_path: str,
    storage_options: dict | None = None,
    model_name: str = "gold_model",
) -> pa.Table:
    """Replace the whole table at ``delta_path`` with what ``read_rows`` returns.

    For a table that every run rewrites as a whole, so several writers may replace it at once.
    Each attempt takes the table's version, then calls ``read_rows``, then commits against that
    version only: a commit by another writer in between makes this one fail, and the next attempt
    reads again. The table left behind therefore holds what its last writer read, and that read
    started after every earlier commit.

    delta-rs's own commit retries are off: it would put a stale write on top of the other
    writer's, and keep both writers' rows when the table it started from was empty.

    The refusal comes from the log entry being written with ``If-None-Match: *``, which delta-rs
    does on S3 also with ``AWS_S3_ALLOW_UNSAFE_RENAME``; the object store has to honour it.

    Args:
        read_rows: returns the complete content, with a ``match_date`` column; called once per
            attempt. With no row the table stays (or is created) with its schema.
        delta_path: Full s3:// path to the Delta table.
        storage_options: OVH/S3 storage options dict. Defaults to get_storage_options().
        model_name: Used in the log and for GOLD_SCHEMA_EVOLUTION.

    Returns:
        The rows that were written.

    Raises:
        CommitFailedError: every attempt lost its commit to another writer.
    """
    if storage_options is None:
        storage_options = get_storage_options()
    schema_mode = schema_mode_for(model_name, os.environ)

    for attempt in range(1, REPLACE_ATTEMPTS + 1):
        # The version first, the source after it: the order is what makes the result current.
        table = (
            DeltaTable(delta_path, storage_options=storage_options)
            if DeltaTable.is_deltatable(delta_path, storage_options=storage_options)
            else None
        )
        rows = _cast_ntz_timestamps_to_utc(read_rows())
        try:
            write_deltalake(
                delta_path if table is None else table,
                rows,
                # "error": a table another writer created since the check is not overwritten.
                mode="error" if table is None else "overwrite",
                partition_by=["match_date"],
                storage_options=storage_options,
                schema_mode=schema_mode,
                configuration=configuration_for_new_table() if table is None else None,
                commit_properties=CommitProperties(max_commit_retries=0),
                post_commithook_properties=writer_post_commit_properties(),
            )
        except DeltaError as error:
            lost = isinstance(error, CommitFailedError) or (
                table is None
                and DeltaTable.is_deltatable(delta_path, storage_options=storage_options)
            )
            if not lost or attempt == REPLACE_ATTEMPTS:
                raise
            print(
                f"[{model_name}] another writer committed first (attempt {attempt} of "
                f"{REPLACE_ATTEMPTS}), reading again",
                flush=True,
            )
            time.sleep(random.uniform(0, REPLACE_BACKOFF_S * attempt))
            continue
        print(
            f"[{model_name}] replaced the whole table: {rows.num_rows} rows -> {delta_path}",
            flush=True,
        )
        return rows
    raise AssertionError("unreachable: the last attempt returns or raises")


def write_gold_delta(
    arrow_table: pa.Table,
    delta_path: str,
    replace_predicate: str,
    storage_options: dict | None = None,
    lock_dir: str | None = None,
    model_name: str = "gold_model",
) -> int:
    """Write arrow_table to delta_path via replaceWhere overwrite.

    Args:
        arrow_table: PyArrow Table produced by the dbt Python model.
        delta_path: Full s3:// path to the Delta table.
        replace_predicate: SQL predicate string for replaceWhere
            (e.g. "match_date >= DATE '2026-06-29' AND match_date <= DATE '2026-06-29'").
        storage_options: OVH/S3 storage options dict. Defaults to get_storage_options().
        lock_dir: Directory for the lock file. Defaults to DUCKDB_TEMP_DIR env var or
            tempfile.gettempdir(). All concurrent writers must agree on this path.
        model_name: Used to name the lock file (e.g. "gold_economy_round").

    Returns:
        Number of rows written (arrow_table.num_rows).

    Notes:
        - Uses partition_by=["match_date"] (standard for all gold marts).
        - Uses schema_mode=None: raises loudly on schema drift, never silently merges.
          Exception: when the GOLD_SCHEMA_EVOLUTION env var names ``model_name``
          (one-time operator request, see gold_pipeline.schema_evolution), that
          table's mode ("merge" or "overwrite") is passed as schema_mode.
        - A table that does not exist yet is created with ``delta.checkpointInterval=10``
          (``gold_pipeline.table_properties``). An existing table's properties are left alone;
          ``python -m gold_pipeline.table_properties`` sets the property on tables created earlier.
        - Acquires a per-model file lock to prevent concurrent Delta log corruption.
        - For zero-row windows, write_deltalake still executes a delete-by-predicate,
          clearing the partition (correct behaviour).
    """
    if storage_options is None:
        storage_options = get_storage_options()

    # Resolved before taking the lock: an invalid GOLD_SCHEMA_EVOLUTION spec raises
    # here and never leaves a lock held.
    schema_mode = schema_mode_for(model_name, os.environ)

    if lock_dir is None:
        lock_dir = os.environ.get("DUCKDB_TEMP_DIR", tempfile.gettempdir())

    lock_path = os.path.join(lock_dir, f"{model_name}.delta.lock")
    lock_fh = acquire_write_lock(lock_path)

    arrow_table = _cast_ntz_timestamps_to_utc(arrow_table)
    row_count = arrow_table.num_rows
    try:
        # Decided under the lock, so two writers cannot both see "no table".
        configuration = (
            None
            if DeltaTable.is_deltatable(delta_path, storage_options=storage_options)
            else configuration_for_new_table()
        )
        if schema_mode is not None:
            print(
                f"[{model_name}] schema evolution requested: schema_mode={schema_mode}",
                flush=True,
            )
        write_deltalake(
            delta_path,
            arrow_table,
            mode="overwrite",
            predicate=replace_predicate,
            partition_by=["match_date"],
            storage_options=storage_options,
            schema_mode=schema_mode,
            configuration=configuration,
            post_commithook_properties=writer_post_commit_properties(),
        )
        print(
            f"[{model_name}] Delta write complete: {row_count} rows -> {delta_path}",
            flush=True,
        )
        print(
            f"[{model_name}] replaceWhere predicate: {replace_predicate}",
            flush=True,
        )
    finally:
        release_write_lock(lock_fh)

    return row_count
