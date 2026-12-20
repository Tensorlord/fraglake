"""Before/after files-scanned benchmark for Z-order data-skipping.

Measures how many Delta data files a representative query would need to read,
before vs. after :func:`gold_pipeline.delta_maintenance.z_order` has clustered
the table on its tuned columns (``PER_TABLE_ZORDER_COLUMNS``).

Two measurement modes are provided:

1. ``--mode stats`` (default, CHEAP): reads only the Delta transaction log's
   per-file min/max column statistics via ``DeltaTable.get_add_actions()``
   (one metadata read, no data files touched) and simulates file-skipping
   the same way a real query engine's pruning step would -- a file can be
   skipped iff the query predicate's value falls outside that file's
   [min, max] range for the filtered column. This is what DuckDB/Trino/Spark
   actually do before opening any Parquet footers, so it reproduces the
   real files-scanned count without the I/O cost of a live scan.

2. ``--mode duckdb`` (LIVE, heavier): runs
   ``EXPLAIN ANALYZE SELECT ... FROM delta_scan(path) WHERE <predicate>``
   via DuckDB's delta extension and parses "Total Files Read: N/M" out of
   the physical plan. This confirms the stats-based estimate against a real
   query engine end-to-end, at the cost of actually opening files over the
   network (S3 GET per file). Use ``--mode duckdb`` sparingly, scoped to a
   single representative predicate -- do NOT loop it over many columns/
   tables on a RAM/network-constrained shared node.

The lake connection comes from ``cs_platform_common.lake_access`` (the OVH object-storage
contract in docs/development.md#configuration-and-secrets): all five ``OVH_S3_*`` variables
are required, there is no default for any of them, and the environment is read once, in
``main()``, through ``LakeSettings.from_environment``. The measuring functions take their
connection input as arguments and never read the environment. Delta access is read-only
(``allow_unsafe_rename=False``).

Usage (from the gold directory, with the shared package installed:
``python -m pip install -e common``; ``<bucket>`` is the value of ``OVH_S3_BUCKET``):
    python benchmark_delta_data_skipping.py --path s3://<bucket>/warehouse/gold/gold_player_round_stats --column player_hltv_id --value 12345
    python benchmark_delta_data_skipping.py --path s3://<bucket>/warehouse/gold/gold_player_round_stats --column match_id --value 2389037 --column round_num --value 5
    python benchmark_delta_data_skipping.py --path s3://<bucket>/warehouse/gold/gold_player_round_stats --column player_hltv_id --value 12345 --mode duckdb

Safety / RAM rule:
    This module ONLY READS Delta table state -- it never writes to or
    rewrites any table, live or POC. Every CLI invocation is metadata-only
    by default (``--mode stats``, one ``get_add_actions()`` log read; no
    Parquet data files are opened). ``--mode duckdb`` performs a live read
    (real S3 GETs) but still never mutates the table.

    To measure a genuine before/after improvement, run this script once
    against a table BEFORE calling
    :func:`gold_pipeline.delta_maintenance.z_order` on it, then again
    AFTER. Do this against a small POC copy of a representative table/
    partition (e.g. built with ``DeltaTable.to_pyarrow_dataset().to_table
    (filter=...)`` + ``write_deltalake`` for a bounded ``match_date``
    slice), never by z-ordering the live production table directly on a
    RAM-constrained shared node without orchestrator approval. See
    ``test_delta_maintenance.py`` H7-4 (a FAIR compact-vs-z_order comparison
    at the same target_size, on bytes-scanned) and H7-5 (the representative
    date-scoped query) for self-contained before/after examples.

AC2 honesty / how to read these numbers (representative queries)
----------------------------------------------------------------
The repo's real representative queries
(pipeline/sql/powerbi_representative_queries.sql,
gold_powerbi_views.sql) filter ``match_date BETWEEN ...`` and use
``match_id`` / ``map_partition`` only as JOIN-ON keys *within* an
already-date-scoped set -- they never issue a bare
``WHERE match_id = <literal>`` full-table scan. Because ``match_date`` is
the Delta partition key, **partition pruning already skips most files for
those queries before z-order does anything** (test H7-5 demonstrates this:
a date filter alone pruned 6 -> 2 files; z-ordering the scoped date
partition then cut the date-scoped read a further ~43% in bytes).

Two consequences to keep the claims honest:
1. A comparison must hold ``target_size`` constant across before/after --
   otherwise the "files pruned" ratio inflates purely because z_order also
   splits into more/smaller files. Prefer **bytes-scanned** over the
   file-count ratio (this module reports both; ``bytes_skip_ratio`` is the
   fair one). H7-4 does exactly this: at a fixed target_size, plain compact
   pruned ~0% of bytes while z_order pruned ~77%, isolating the clustering
   effect.
2. At today's data volume every gold ``match_date`` partition already
   compacts to a single file, so the practical z-order win for these
   date-scoped queries is **future-facing**: it materialises once a
   partition legitimately holds multiple files (a busy multi-match day
   before its periodic compaction pass, or once daily volume exceeds the
   ~100MB default target file size). The single-partition synthetic figures
   here (and in H7-4) illustrate the mechanism's *ceiling*, not a gain the
   current single-file-per-day production layout realises today.
"""
from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
from deltalake import DeltaTable

from cs_platform_common.lake_access import (
    LakeConnectionError,
    LakeSettings,
    LakeSettingsError,
    connect,
    sql_string_literal,
)
from cs_platform_common.lake_access import storage_options as lake_storage_options

# The delta extension ignores the httpfs timeouts (about 180 s on a dead endpoint), so the
# connection builder checks reachability first.
PREFLIGHT_TIMEOUT_SECONDS = 10.0


@dataclass
class FileSkipResult:
    """Result of a stats-based file-skipping simulation for one predicate.

    Reports BOTH files-scanned and bytes-scanned. Bytes-scanned is the
    fairer apples-to-apples metric when comparing two layouts with different
    file granularity (e.g. compact vs z_order at the same target_size, or
    two different target_sizes): file-count ratios can be inflated purely by
    splitting into more, smaller files, whereas bytes-scanned reflects the
    actual I/O a query engine would perform to read the surviving files.
    """

    table_name: str
    column: str
    predicate: str
    total_files: int
    files_that_could_match: int
    files_skipped: int
    total_bytes: int = 0
    bytes_that_could_match: int = 0

    @property
    def skip_ratio(self) -> float:
        if self.total_files == 0:
            return 0.0
        return self.files_skipped / self.total_files

    @property
    def bytes_skipped(self) -> int:
        return self.total_bytes - self.bytes_that_could_match

    @property
    def bytes_skip_ratio(self) -> float:
        if self.total_bytes == 0:
            return 0.0
        return self.bytes_skipped / self.total_bytes

    def __str__(self) -> str:
        return (
            f"{self.table_name} WHERE {self.predicate}: "
            f"scanned {self.files_that_could_match}/{self.total_files} files, "
            f"{self.bytes_that_could_match}/{self.total_bytes} bytes "
            f"({self.skip_ratio:.1%} files / {self.bytes_skip_ratio:.1%} bytes pruned)"
        )


def _table_name(delta_path: str) -> str:
    return delta_path.rstrip("/").rsplit("/", 1)[-1]


def _size_bytes(adds: "pa.Table") -> list[int]:
    """Per-file on-disk size in bytes from a flattened get_add_actions() table.

    ``size_bytes`` is the standard column name in delta-rs' add-action stats;
    fall back to all-zeros if a future version renames it (bytes-scanned
    then degrades to 0, but files-scanned still works).
    """
    if "size_bytes" in adds.column_names:
        return [int(s) if s is not None else 0 for s in adds.column("size_bytes").to_pylist()]
    return [0] * adds.num_rows


def measure_equality_file_skip(
    delta_path: str,
    column: str,
    value: Any,
    storage_options: Mapping[str, str],
) -> FileSkipResult:
    """Simulate file-skipping for ``WHERE column = value`` using Delta log stats only.

    Cheap: performs exactly one metadata read (``get_add_actions``) against
    the table's current transaction log snapshot -- no Parquet data files
    are opened, no S3 GET beyond the log/checkpoint itself. Mirrors the
    min/max-range pruning every query engine applies before touching data.

    Args:
        delta_path: s3:// or local path to the Delta table root.
        column: column the query filters on (must have numeric/comparable
            min/max stats collected -- true for all non-string columns in
            these gold marts; delta-rs collects stats for the first N
            columns by default).
        value: the equality predicate's right-hand-side value.
        storage_options: delta-rs options from ``lake_access.storage_options`` (required;
            this function never reads the environment).

    Returns:
        A :class:`FileSkipResult` with total/scanned/skipped file counts.

    Raises:
        KeyError: if *column* has no collected min/max stats in this table
            (e.g. it's past delta-rs' stats column limit, or a type that
            isn't stat-eligible).
    """
    dt = DeltaTable(delta_path, storage_options=dict(storage_options))
    adds = pa.table(dt.get_add_actions(flatten=True))
    min_col, max_col = f"min.{column}", f"max.{column}"
    if min_col not in adds.column_names or max_col not in adds.column_names:
        raise KeyError(
            f"Column {column!r} has no min/max stats recorded in {delta_path!r} "
            f"(available: {sorted(c[4:] for c in adds.column_names if c.startswith('min.'))})"
        )
    mins = adds.column(min_col).to_pylist()
    maxs = adds.column(max_col).to_pylist()
    sizes = _size_bytes(adds)
    total_files = len(mins)
    files_that_could_match = 0
    bytes_that_could_match = 0
    for lo, hi, sz in zip(mins, maxs, sizes):
        # A file with no stats for this column (all-null) cannot be pruned by
        # equality -- conservatively assume it must be scanned, matching how
        # real query engines treat missing stats.
        if lo is None or hi is None or (lo <= value <= hi):
            files_that_could_match += 1
            bytes_that_could_match += sz
    return FileSkipResult(
        table_name=_table_name(delta_path),
        column=column,
        predicate=f"{column} = {value!r}",
        total_files=total_files,
        files_that_could_match=files_that_could_match,
        files_skipped=total_files - files_that_could_match,
        total_bytes=sum(sizes),
        bytes_that_could_match=bytes_that_could_match,
    )


def measure_compound_file_skip(
    delta_path: str,
    predicates: list[tuple[str, Any]],
    storage_options: Mapping[str, str],
) -> FileSkipResult:
    """Simulate file-skipping for an AND of equality predicates, e.g. the
    dominant ``(match_id, map_partition, round_num)`` read pattern.

    A file is skipped as soon as ANY one of the predicates' ranges excludes
    it -- matching how query engines combine per-column min/max pruning
    across a compound filter.

    Args:
        delta_path: s3:// or local path to the Delta table root.
        predicates: list of ``(column, value)`` pairs, ANDed together.
        storage_options: delta-rs options from ``lake_access.storage_options`` (required;
            this function never reads the environment).
    """
    if not predicates:
        raise ValueError("predicates must be non-empty")
    dt = DeltaTable(delta_path, storage_options=dict(storage_options))
    adds = pa.table(dt.get_add_actions(flatten=True))
    total_files = adds.num_rows
    sizes = _size_bytes(adds)

    per_column_stats = []
    for column, value in predicates:
        min_col, max_col = f"min.{column}", f"max.{column}"
        if min_col not in adds.column_names or max_col not in adds.column_names:
            raise KeyError(f"Column {column!r} has no min/max stats recorded in {delta_path!r}")
        per_column_stats.append(
            (column, value, adds.column(min_col).to_pylist(), adds.column(max_col).to_pylist())
        )

    files_that_could_match = 0
    bytes_that_could_match = 0
    for i in range(total_files):
        could_match = True
        for _column, value, mins, maxs in per_column_stats:
            lo, hi = mins[i], maxs[i]
            if lo is not None and hi is not None and not (lo <= value <= hi):
                could_match = False
                break
        if could_match:
            files_that_could_match += 1
            bytes_that_could_match += sizes[i]

    predicate_str = " AND ".join(f"{c} = {v!r}" for c, v in predicates)
    return FileSkipResult(
        table_name=_table_name(delta_path),
        column="+".join(c for c, _ in predicates),
        predicate=predicate_str,
        total_files=total_files,
        files_that_could_match=files_that_could_match,
        files_skipped=total_files - files_that_could_match,
        total_bytes=sum(sizes),
        bytes_that_could_match=bytes_that_could_match,
    )


# ---------------------------------------------------------------------------
# Live DuckDB delta_scan confirmation (heavier -- opt-in via --mode duckdb)
# ---------------------------------------------------------------------------

_TOTAL_FILES_RE = re.compile(r"Total Files Read:\s*(\d+)")
_SCANNING_FILES_RE = re.compile(r"Scanning Files:\s*(\d+)\s*/\s*(\d+)")


def measure_duckdb_files_scanned(
    delta_path: str,
    where_clause: str,
    settings: LakeSettings,
    duckdb_module: Any | None = None,
) -> tuple[int, int]:
    """Run a live ``EXPLAIN ANALYZE ... delta_scan(...) WHERE <where_clause>``
    via DuckDB and parse the physical plan's files-scanned counters.

    LIVE / heavier than :func:`measure_equality_file_skip`: this opens a real
    DuckDB connection, loads the ``delta`` extension, and executes the query
    against the OVH lake -- meaning it performs real S3 GETs for every file DuckDB
    decides it must scan. Use for a single confirming run per benchmark
    session, not as the default path for iterating over many predicates.

    Returns:
        ``(files_scanned, files_total)`` parsed out of the "Scanning Files:
        N/M" (or "Total Files Read: N") line in DuckDB's ``EXPLAIN ANALYZE``
        output. Raises ``RuntimeError`` if neither pattern is found (e.g.
        DuckDB changed its plan-printing format).
    """
    con = connect(
        settings,
        extensions=("delta",),
        preflight_timeout_seconds=PREFLIGHT_TIMEOUT_SECONDS,
        duckdb_module=duckdb_module,
    )
    try:
        query = (
            f"EXPLAIN ANALYZE SELECT COUNT(*) FROM delta_scan({sql_string_literal(delta_path)}) "
            f"WHERE {where_clause}"
        )
        rows = con.execute(query).fetchall()
    finally:
        con.close()
    plan_text = "\n".join(str(cell) for row in rows for cell in row)

    m = _SCANNING_FILES_RE.search(plan_text)
    if m:
        return int(m.group(1)), int(m.group(2))
    m = _TOTAL_FILES_RE.search(plan_text)
    if m:
        n = int(m.group(1))
        return n, n
    raise RuntimeError(
        "Could not find 'Scanning Files: N/M' or 'Total Files Read: N' in "
        f"DuckDB EXPLAIN ANALYZE output for {delta_path!r}. Plan:\n{plan_text}"
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python benchmark_delta_data_skipping.py",
        description=(
            "Measure Delta table files-scanned for a predicate, before/after "
            "Z-order tuning. Default --mode stats is metadata-only (cheap); "
            "--mode duckdb runs a real EXPLAIN ANALYZE (heavier, opt-in)."
        ),
    )
    parser.add_argument("--path", required=True, help="Delta table path (s3:// or local).")
    parser.add_argument(
        "--column",
        action="append",
        dest="columns",
        default=[],
        help="Column to filter on (repeatable for a compound AND predicate).",
    )
    parser.add_argument(
        "--value",
        action="append",
        dest="values",
        default=[],
        help="Value for the corresponding --column (repeatable, same order/count as --column).",
    )
    parser.add_argument(
        "--mode",
        choices=["stats", "duckdb"],
        default="stats",
        help="stats (default, cheap, metadata-only) or duckdb (live EXPLAIN ANALYZE, heavier).",
    )
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    duckdb_module: Any | None = None,
) -> int:
    """Run the benchmark. ``environ`` and ``duckdb_module`` are injection points for tests."""
    parser = _build_parser()
    args = parser.parse_args(argv)

    if not args.columns or len(args.columns) != len(args.values):
        parser.error("Provide the same number of --column and --value arguments (>=1 each).")

    # Best-effort int coercion so numeric id/round columns compare correctly
    # against the int64 min/max stats delta-rs records.
    def _coerce(v: str) -> Any:
        try:
            return int(v)
        except ValueError:
            return v

    typed_values = [_coerce(v) for v in args.values]

    try:
        # The one place the environment is read.
        settings = LakeSettings.from_environment(environ)
        if args.mode == "stats":
            options = lake_storage_options(settings, allow_unsafe_rename=False)
            if len(args.columns) == 1:
                result = measure_equality_file_skip(
                    args.path, args.columns[0], typed_values[0], options
                )
            else:
                result = measure_compound_file_skip(
                    args.path, list(zip(args.columns, typed_values)), options
                )
            print(result)
        else:
            where_clause = " AND ".join(
                f"{c} = {sql_string_literal(v)}" if isinstance(v, str) else f"{c} = {v}"
                for c, v in zip(args.columns, typed_values)
            )
            scanned, total = measure_duckdb_files_scanned(
                args.path, where_clause, settings, duckdb_module
            )
            print(
                f"{_table_name(args.path)} WHERE {where_clause}: "
                f"DuckDB scanned {scanned}/{total} files "
                f"({total - scanned} skipped, {(total - scanned) / total:.1%} pruned)"
                if total
                else "no files in table"
            )
    except (LakeSettingsError, LakeConnectionError) as exc:
        # Both messages name variables and exception types, never values.
        print(f"benchmark_delta_data_skipping FAILED: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
