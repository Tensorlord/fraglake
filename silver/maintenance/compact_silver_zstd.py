"""Compact every silver Delta table into large row groups re-encoded
to zstd, then vacuum the tombstoned pre-compaction files.

Usage (run each stage in order, from the repo root, with PYTHONPATH pointed at
the repo root):

    python -m silver.maintenance.compact_silver_zstd baseline
    python -m silver.maintenance.compact_silver_zstd rwtest    # replaceWhere safety gate
    python -m silver.maintenance.compact_silver_zstd compact
    python -m silver.maintenance.compact_silver_zstd vacuum
    python -m silver.maintenance.compact_silver_zstd verify

Rewrite path: a Delta write_deltalake(..., mode="overwrite") fed by a streaming
DuckDB delta_scan record-batch reader, using WriterProperties(compression="ZSTD",
max_row_group_size=ROW_GROUP_SIZE) and target_file_size read from the
properties manifest (the single source of truth).

MEMORY-BOUNDED WINDOWING (the point of this task): the deltalake Rust writer,
fed an unsorted stream partitioned by match_date, keeps ONE row-group buffer
open per distinct partition value seen in the stream. A whole-table overwrite of
a 154-partition table therefore holds up to 154 partition buffers resident at
once. team_states (2.58 GiB / 154 partitions) survived that; player_states is
~10x the volume across the same 154 partitions and would OOM. So for tables in
WINDOW_TABLES we do NOT overwrite the whole table at once -- we sort the distinct
match_date values, chunk them into WINDOW_CHUNK_DAYS consecutive dates, and issue
one replaceWhere (predicate=) overwrite per chunk. Because a chunk is N
CONSECUTIVE distinct dates, the [first,last] range contains exactly those dates'
data and nothing else, so <= WINDOW_CHUNK_DAYS partition writers are ever
resident per commit. Every other (smaller) table keeps the proven whole-table
overwrite path. Already-ZSTD tables (team_states, once compacted) are skipped.

replaceWhere is load-bearing and dangerous: if the predicate were ignored,
mode="overwrite" would wipe the WHOLE table and leave only the last chunk. The
rwtest stage proves, on a throwaway scratch table, that a chunked replaceWhere
rewrites only its range and leaves every other partition byte-for-byte intact.
Within the real player_states run, a nuke-guard re-checks the total row count
after every chunk and aborts if it ever drops below the baseline.

Every stage writes a JSON manifest under manifests/ so the next stage and a
reviewer can inspect what happened without re-running the expensive parts. The
baseline manifest remains the row-count parity oracle. The follow-up
vacuum stage physically removes the tombstoned pre-compaction files (otherwise
physical size goes UP).
"""
from __future__ import annotations

import argparse
import io
import json
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from cs_platform_common.lake_access import writer_post_commit_properties
from deltalake import DeltaTable, WriterProperties, write_deltalake
from deltalake.exceptions import DeltaError

try:
    import psutil
except ImportError:  # pragma: no cover - psutil is expected in this environment
    psutil = None

from silver.maintenance.delta_backend import resolve_delta_config
from silver.maintenance.delta_ops import (
    DeltaStorageConfig,
    build_duckdb_connection,
    build_s3_client,
    capture_inventory,
    list_silver_tables,
    open_delta_table,
    run_vacuum,
    table_prefix,
    table_uri,
)
from silver.maintenance.set_silver_table_properties import load_properties

RETENTION_HOURS = 168
ROW_GROUP_SIZE = 1_000_000
READ_BATCH_ROWS = 200_000
WRITE_MAX_ATTEMPTS = 4
WRITE_BACKOFF_SECONDS = 5
MANIFEST_DIR = Path(__file__).parent / "manifests"
VACUUM_ORPHANS_BASELINE = MANIFEST_DIR / "vacuum_orphans_baseline.json"

# Tables large enough that a whole-table (154-partition) overwrite blows RAM;
# compact these one consecutive-date window at a time. Per-day (chunk=1) is a
# one-line change to WINDOW_CHUNK_DAYS if 7 still shows memory pressure.
WINDOW_TABLES = {"player_states", "player_event_states"}
WINDOW_CHUNK_DAYS = 7

# Throwaway location for the replaceWhere negative-control -- deliberately OUTSIDE
# the silver/ prefix so a bug here can never touch a production table.
RWTEST_PREFIX = "_scratch_compaction/rwtest/"
RWTEST_URI = "s3://{bucket}/" + RWTEST_PREFIX.rstrip("/")

AC5_TABLE = "player_states"
AC5_PARTITION = "2026-01-24"
CHECKSUM_MOD = 1_000_000_007


class CompactionAbort(Exception):
    """Raised when a compaction safety guard trips (row-parity drift or a
    replaceWhere nuke-guard). Caught at the cmd_compact boundary, which records
    the partial manifest and exits non-zero -- a clean stop with a diagnosis."""

    def __init__(self, table: str, detail: str) -> None:
        super().__init__(f"{table}: {detail}")
        self.table = table
        self.detail = detail


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _iso(value: object) -> str:
    """ISO date string for a partition value that may be a date or already str."""
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _write_json(name: str, payload: dict) -> Path:
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    out = MANIFEST_DIR / name
    out.write_text(json.dumps(payload, indent=2, sort_keys=False), encoding="utf-8")
    return out


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _gib(n: int | float | None) -> str:
    return "n/a" if n is None else format(n / 1024**3, ".2f")


def target_file_size() -> int:
    """Compaction target in bytes, read from the properties manifest."""
    return int(load_properties()["delta.targetFileSize"])


def row_count_via_add_actions(dt: DeltaTable) -> int:
    """Cheap row count: sum of num_records over the Delta add-actions -- reads
    Delta-log metadata only, never COUNT(*) over tens of GiB of parquet."""
    adds = pa.table(dt.get_add_actions(flatten=True))
    return int(sum(v for v in adds.column("num_records").to_pylist() if v is not None))


def _partition_dates(dt: DeltaTable) -> list[str]:
    """Sorted distinct match_date partition values (ISO strings) from Delta
    add-action metadata -- no data scan."""
    adds = pa.table(dt.get_add_actions(flatten=True))
    values = {_iso(v) for v in adds.column("partition.match_date").to_pylist() if v is not None}
    return sorted(values)


def _consecutive_chunks(items: list[str], size: int) -> Iterator[list[str]]:
    """Yield consecutive slices of size from an already-sorted list."""
    for start in range(0, len(items), size):
        yield items[start:start + size]


def _system_available_bytes() -> int | None:
    """System-available physical memory. psutil when present, else a Windows
    wmic FreePhysicalMemory fallback (KiB -> bytes)."""
    if psutil is not None:
        return int(psutil.virtual_memory().available)
    try:
        out = subprocess.run(
            ["wmic", "OS", "get", "FreePhysicalMemory"],
            capture_output=True, text=True, check=True,
        ).stdout
        nums = [int(tok) for tok in out.split() if tok.isdigit()]
        return nums[0] * 1024 if nums else None
    except (subprocess.SubprocessError, OSError, ValueError):
        return None


class MemorySampler:
    """Background thread sampling this process's RSS and system-available memory,
    so the peak transient footprint of a compaction is actually observed -- the
    Rust Delta writer's per-partition buffers live in THIS process, so RSS is the
    metric that reveals whether windowing bounded the writer. Tracks both a global
    peak and a resettable per-table/per-chunk window."""

    def __init__(self, interval_seconds: float = 0.5) -> None:
        self._interval = interval_seconds
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._proc = psutil.Process() if psutil is not None else None
        avail = _system_available_bytes()
        self.peak_rss_bytes: int = 0
        self.min_available_bytes: int | None = avail
        self._window_peak_rss: int = 0
        self._window_min_available: int | None = avail

    def _rss(self) -> int:
        return int(self._proc.memory_info().rss) if self._proc is not None else 0

    def _sample(self) -> None:
        rss = self._rss()
        avail = _system_available_bytes()
        self.peak_rss_bytes = max(self.peak_rss_bytes, rss)
        self._window_peak_rss = max(self._window_peak_rss, rss)
        if avail is not None:
            self.min_available_bytes = (
                avail if self.min_available_bytes is None
                else min(self.min_available_bytes, avail)
            )
            self._window_min_available = (
                avail if self._window_min_available is None
                else min(self._window_min_available, avail)
            )

    def reset_window(self) -> None:
        self._sample()
        self._window_peak_rss = self._rss()
        self._window_min_available = _system_available_bytes()

    @property
    def window_peak_rss_bytes(self) -> int:
        return self._window_peak_rss

    @property
    def window_min_available_bytes(self) -> int | None:
        return self._window_min_available

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            self._sample()

    def __enter__(self) -> "MemorySampler":
        self._sample()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        self._sample()


def ac5_probe(con, cfg: DeltaStorageConfig) -> tuple[dict, float]:
    """Run the fixed-partition value probe once, timed. Returns (values, seconds)."""
    uri = table_uri(cfg, AC5_TABLE)
    sql = (
        "SELECT COUNT(*) AS n_rows, COUNT(DISTINCT steam_id_64) AS distinct_steam, "
        "AVG(health) AS avg_health FROM delta_scan(" + repr(uri) + ") "
        "WHERE match_date = DATE " + repr(AC5_PARTITION)
    )
    t0 = time.perf_counter()
    row = con.execute(sql).fetchone()
    secs = time.perf_counter() - t0
    return ({"n_rows": row[0], "distinct_steam": row[1], "avg_health": row[2]}, secs)


def ac5_multiset_checksum(con, cfg: DeltaStorageConfig) -> int:
    """Order-independent multiset checksum of the AC5 partition over ALL columns:
    SUM(hash(all cols) % prime). Invariant to row reordering, so it proves the
    rewrite preserved row content, not merely counts."""
    dt = open_delta_table(cfg, AC5_TABLE)
    cols = [f.name for f in dt.schema().fields]
    col_list = ", ".join('"' + c + '"' for c in cols)
    uri = table_uri(cfg, AC5_TABLE)
    sql = (
        "SELECT SUM((hash(" + col_list + ") % " + str(CHECKSUM_MOD) + ")::HUGEINT) AS chk "
        "FROM delta_scan(" + repr(uri) + ") WHERE match_date = DATE " + repr(AC5_PARTITION)
    )
    (chk,) = con.execute(sql).fetchone()
    return int(chk)


def sample_parquet_metadata(s3, cfg: DeltaStorageConfig, table: str, path: str) -> dict:
    """Read one active parquet file footer: codec set + max row-group rows."""
    key = table_prefix(table) + path
    body = s3.get_object(Bucket=cfg.bucket, Key=key)["Body"].read()
    md = pq.ParquetFile(io.BytesIO(body)).metadata
    codecs = set()
    for rg in range(md.num_row_groups):
        for c in range(md.num_columns):
            codecs.add(md.row_group(rg).column(c).compression)
    rg_rows = [md.row_group(rg).num_rows for rg in range(md.num_row_groups)]
    return {
        "path": path, "num_rows": md.num_rows,
        "num_row_groups": md.num_row_groups,
        "max_row_group_rows": max(rg_rows) if rg_rows else 0,
        "codecs": sorted(codecs),
    }


def _largest_active_file(dt: DeltaTable) -> str | None:
    """Path of the largest active file (None for a table without files)."""
    adds = pa.table(dt.get_add_actions(flatten=True))
    paths = adds.column("path").to_pylist()
    sizes = adds.column("size_bytes").to_pylist()
    if not paths:
        return None
    return max(zip(paths, sizes), key=lambda ps: ps[1] or 0)[0]


def _compact_order(cfg: DeltaStorageConfig, tables: list[str]) -> list[str]:
    """Ascending active_bytes, player_states forced last (largest blast radius)."""
    sizes: dict[str, int] = {}
    for t in tables:
        adds = pa.table(open_delta_table(cfg, t).get_add_actions(flatten=True))
        sizes[t] = int(sum(v for v in adds.column("size_bytes").to_pylist() if v))
    return sorted(tables, key=lambda t: (t == "player_states", sizes[t]))


def cmd_baseline(cfg: DeltaStorageConfig, tables: list[str]) -> None:
    s3 = build_s3_client(cfg)
    con = build_duckdb_connection(cfg)
    inventories: dict[str, dict] = {}
    for table in sorted(tables):
        inv = capture_inventory(s3, con, cfg, table)
        inventories[table] = inv.to_dict()
        print(table.ljust(26), "phys_n=" + str(inv.physical_file_count),
              "phys_GiB=" + format(inv.physical_bytes / 1024**3, ".3f"),
              "rows=" + format(inv.row_count, ","))
    probe, secs = ac5_probe(con, cfg)
    _, secs2 = ac5_probe(con, cfg)
    checksum = ac5_multiset_checksum(con, cfg)
    tot_phys = sum(v["physical_bytes"] for v in inventories.values())
    payload = {
        "captured_at": _now_iso(),
        "target_file_size": target_file_size(),
        "row_group_size": ROW_GROUP_SIZE,
        "tables": inventories,
        "totals": {"physical_bytes": tot_phys},
        "ac5_probe": probe,
        "ac5_wallclock_seconds": [secs, secs2],
        "ac5_multiset_checksum": checksum,
    }
    path = _write_json("zstd_compaction_baseline.json", payload)
    print("AC5 probe", probe, "wall", round(secs, 3), round(secs2, 3), "checksum", checksum)
    print("TOTAL physical GiB", format(tot_phys / 1024**3, ".3f"))
    print("baseline written to", path)


def _delete_prefix(s3, cfg: DeltaStorageConfig, prefix: str) -> int:
    """Delete every object under a bucket prefix (batched). Returns count."""
    paginator = s3.get_paginator("list_objects_v2")
    keys: list[dict] = []
    for page in paginator.paginate(Bucket=cfg.bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append({"Key": obj["Key"]})
    for start in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=cfg.bucket, Delete={"Objects": keys[start:start + 1000]})
    return len(keys)


def _rwtest_counts(con, uri: str) -> dict[str, dict]:
    """Per-partition row count and distinct marker set for the scratch table."""
    rows = con.execute(
        "SELECT match_date, COUNT(*), list(DISTINCT marker) "
        "FROM delta_scan(" + repr(uri) + ") GROUP BY match_date ORDER BY match_date"
    ).fetchall()
    return {_iso(r[0]): {"count": int(r[1]), "markers": sorted(r[2])} for r in rows}


def _rwtest_paths_by_partition(dt: DeltaTable) -> dict[str, set[str]]:
    """Active file paths grouped by partition -- an untouched partition keeps the
    identical file set across a replaceWhere (proves byte-for-byte survival)."""
    adds = pa.table(dt.get_add_actions(flatten=True))
    pcol = adds.column("partition.match_date").to_pylist()
    fcol = adds.column("path").to_pylist()
    out: dict[str, set[str]] = {}
    for p, f in zip(pcol, fcol):
        out.setdefault(_iso(p), set()).add(f)
    return out


def cmd_rwtest(cfg: DeltaStorageConfig, tables: list[str]) -> None:
    """MANDATORY safety gate: prove a chunked replaceWhere overwrite rewrites ONLY
    its date range and leaves every other partition byte-for-byte intact, on a
    throwaway scratch table -- BEFORE any production table is touched."""
    uri = RWTEST_URI.format(bucket=cfg.bucket)
    so = cfg.storage_options()
    s3 = build_s3_client(cfg)
    wp = WriterProperties(compression="ZSTD", max_row_group_size=ROW_GROUP_SIZE)

    _delete_prefix(s3, cfg, RWTEST_PREFIX)  # clean any stale scratch

    # 5 partitions x 10 rows, all marked 'orig'.
    dates = [date(2020, 1, d) for d in range(1, 6)]
    seed = pa.table({
        "match_date": pa.array([d for d in dates for _ in range(10)], pa.date32()),
        "id": pa.array(list(range(50)), pa.int64()),
        "marker": pa.array(["orig"] * 50),
    })
    write_deltalake(uri, seed, partition_by=["match_date"], mode="overwrite",
                    writer_properties=wp, storage_options=so,
                    post_commithook_properties=writer_post_commit_properties())

    con = build_duckdb_connection(cfg)
    counts_before = _rwtest_counts(con, uri)
    paths_before = _rwtest_paths_by_partition(DeltaTable(uri, storage_options=so))

    # replaceWhere the middle chunk (2020-01-02..03) with NEW rows: 3 + 4 marked 'new'.
    first, last = dates[1].isoformat(), dates[2].isoformat()
    replacement = pa.table({
        "match_date": pa.array([dates[1]] * 3 + [dates[2]] * 4, pa.date32()),
        "id": pa.array([100, 101, 102, 103, 104, 105, 106], pa.int64()),
        "marker": pa.array(["new"] * 7),
    })
    write_deltalake(
        uri, replacement, partition_by=["match_date"], mode="overwrite",
        predicate="match_date >= '" + first + "' AND match_date <= '" + last + "'",
        writer_properties=wp, storage_options=so,
    )

    counts_after = _rwtest_counts(con, uri)
    paths_after = _rwtest_paths_by_partition(DeltaTable(uri, storage_options=so))

    untouched = {"2020-01-01", "2020-01-04", "2020-01-05"}
    touched = {"2020-01-02": 3, "2020-01-03": 4}
    problems: list[str] = []

    for d in sorted(untouched):
        if counts_after.get(d) != counts_before.get(d):
            problems.append(d + " count/markers changed: " + str(counts_before.get(d)) + " -> " + str(counts_after.get(d)))
        if paths_after.get(d) != paths_before.get(d):
            problems.append(d + " files were rewritten (not byte-for-byte)")
    for d, expected in touched.items():
        after = counts_after.get(d, {})
        if after.get("count") != expected:
            problems.append(d + " expected " + str(expected) + " new rows, got " + str(after.get("count")))
        if after.get("markers") != ["new"]:
            problems.append(d + " expected marker=['new'], got " + str(after.get("markers")))

    total_after = sum(v["count"] for v in counts_after.values())
    expected_total = 10 + 3 + 4 + 10 + 10
    if total_after != expected_total:
        problems.append("total rows " + str(total_after) + " != expected " + str(expected_total))

    passed = not problems
    payload = {
        "executed_at": _now_iso(), "uri": uri, "passed": passed,
        "counts_before": counts_before, "counts_after": counts_after,
        "expected_total": expected_total, "total_after": total_after,
        "problems": problems,
    }
    _write_json("zstd_compaction_rwtest.json", payload)
    removed = _delete_prefix(s3, cfg, RWTEST_PREFIX)  # tidy up scratch

    print("rwtest counts_before", counts_before)
    print("rwtest counts_after ", counts_after)
    print("rwtest scratch objects removed:", removed)
    if passed:
        print("RWTEST PASS: replaceWhere isolated its range; untouched partitions byte-for-byte intact.")
    else:
        print("RWTEST FAIL:", problems, file=sys.stderr)
        sys.exit(1)


def _overwrite_with_retry(con, uri: str, query: str, write_kwargs: dict) -> None:
    """Stream a DuckDB query into a Delta overwrite, retrying transient
    object-store errors. The DuckDB record-batch reader is a ONE-SHOT stream, so
    it is REBUILT from `query` on every attempt -- retrying with an
    already-consumed reader would silently write an empty overwrite and wipe the
    table. Overwrite / replaceWhere is idempotent and a failed attempt commits
    nothing, so re-issuing after a transient S3 failure is safe."""
    for attempt in range(1, WRITE_MAX_ATTEMPTS + 1):
        try:
            reader = con.execute(query).fetch_record_batch(READ_BATCH_ROWS)
            write_deltalake(uri, reader, post_commithook_properties=writer_post_commit_properties(),
                            **write_kwargs)
            return
        except DeltaError as exc:
            if attempt == WRITE_MAX_ATTEMPTS:
                raise
            print("  write attempt", attempt, "of", WRITE_MAX_ATTEMPTS,
                  "hit a transient error; rebuilding reader and retrying:",
                  str(exc)[:140], file=sys.stderr)
            time.sleep(WRITE_BACKOFF_SECONDS * attempt)


def _compact_whole(con, cfg: DeltaStorageConfig, table: str, wp: WriterProperties,
                   tfs: int, baseline_rows: int, sampler: MemorySampler) -> dict:
    """Whole-table overwrite (proven on team_states; used for the smaller tables
    whose partition count keeps the writer's resident buffers bounded)."""
    uri = table_uri(cfg, table)
    dt = open_delta_table(cfg, table)
    rows_before = row_count_via_add_actions(dt)
    adds_before = pa.table(dt.get_add_actions(flatten=True)).num_rows
    ver_before = dt.version()
    sampler.reset_window()
    t0 = time.perf_counter()
    query = "SELECT * FROM delta_scan(" + repr(uri) + ")"
    write_kwargs = {
        "partition_by": ["match_date"], "mode": "overwrite",
        "writer_properties": wp, "target_file_size": tfs,
        "storage_options": cfg.storage_options(),
    }
    _overwrite_with_retry(con, uri, query, write_kwargs)
    secs = time.perf_counter() - t0
    dt2 = open_delta_table(cfg, table)
    rows_after = row_count_via_add_actions(dt2)
    adds_after = pa.table(dt2.get_add_actions(flatten=True)).num_rows
    if rows_after != rows_before or rows_after != baseline_rows:
        raise CompactionAbort(table, "whole-table parity " + format(rows_before, ",")
                              + " -> " + format(rows_after, ",")
                              + " (baseline " + format(baseline_rows, ",") + ")")
    return {
        "mode": "whole", "version_before": ver_before, "version_after": dt2.version(),
        "rows_before": rows_before, "rows_after": rows_after,
        "active_files_before": adds_before, "active_files_after": adds_after,
        "seconds": round(secs, 2), "row_parity": "OK",
        "peak_rss_bytes": sampler.window_peak_rss_bytes,
        "min_available_bytes": sampler.window_min_available_bytes,
    }


def _compact_windowed(con, cfg: DeltaStorageConfig, table: str, wp: WriterProperties,
                      tfs: int, baseline_rows: int, sampler: MemorySampler) -> dict:
    """Per-window replaceWhere overwrite: chunk the sorted distinct match_date
    values into WINDOW_CHUNK_DAYS consecutive dates and overwrite exactly that
    range each commit, so <= WINDOW_CHUNK_DAYS partition writers are resident.
    A nuke-guard aborts immediately if any chunk drops the total below baseline."""
    uri = table_uri(cfg, table)
    dt = open_delta_table(cfg, table)
    dates = _partition_dates(dt)
    rows_before = row_count_via_add_actions(dt)
    adds_before = pa.table(dt.get_add_actions(flatten=True)).num_rows
    ver_before = dt.version()
    chunks = list(_consecutive_chunks(dates, WINDOW_CHUNK_DAYS))
    chunk_log: list[dict] = []
    peak_rss = 0
    min_avail = sampler.window_min_available_bytes
    print("  windowed:", len(dates), "dates ->", len(chunks),
          "chunks of", WINDOW_CHUNK_DAYS)
    t0 = time.perf_counter()
    for i, chunk in enumerate(chunks):
        first, last = chunk[0], chunk[-1]
        sampler.reset_window()
        c0 = time.perf_counter()
        query = ("SELECT * FROM delta_scan(" + repr(uri) + ") WHERE match_date >= DATE "
                 + repr(first) + " AND match_date <= DATE " + repr(last))
        write_kwargs = {
            "partition_by": ["match_date"], "mode": "overwrite",
            "predicate": "match_date >= '" + first + "' AND match_date <= '" + last + "'",
            "writer_properties": wp, "target_file_size": tfs,
            "storage_options": cfg.storage_options(),
        }
        _overwrite_with_retry(con, uri, query, write_kwargs)
        csecs = time.perf_counter() - c0
        total_now = row_count_via_add_actions(open_delta_table(cfg, table))
        # Nuke-guard: a replaceWhere that ignored its predicate would wipe every
        # OTHER partition, dropping the total far below the preserved baseline.
        if total_now < baseline_rows:
            raise CompactionAbort(
                table, "chunk " + str(i) + " [" + first + ".." + last
                + "] nuke-guard: total " + format(total_now, ",")
                + " < baseline " + format(baseline_rows, ","))
        win_rss = sampler.window_peak_rss_bytes
        win_avail = sampler.window_min_available_bytes
        peak_rss = max(peak_rss, win_rss)
        if win_avail is not None:
            min_avail = win_avail if min_avail is None else min(min_avail, win_avail)
        chunk_log.append({
            "chunk": i, "first": first, "last": last, "n_dates": len(chunk),
            "total_rows_after": total_now, "seconds": round(csecs, 2),
            "peak_rss_bytes": win_rss, "min_available_bytes": win_avail,
        })
        print("  chunk", str(i).rjust(2), first, "..", last, "n=" + str(len(chunk)),
              "total", format(total_now, ","), round(csecs, 1), "s",
              "rss_GiB", _gib(win_rss), "avail_GiB", _gib(win_avail))
    secs = time.perf_counter() - t0
    dt2 = open_delta_table(cfg, table)
    rows_after = row_count_via_add_actions(dt2)
    adds_after = pa.table(dt2.get_add_actions(flatten=True)).num_rows
    if rows_after != baseline_rows:
        raise CompactionAbort(table, "final parity " + format(rows_after, ",")
                              + " != baseline " + format(baseline_rows, ","))
    return {
        "mode": "windowed", "chunk_days": WINDOW_CHUNK_DAYS, "n_chunks": len(chunks),
        "version_before": ver_before, "version_after": dt2.version(),
        "rows_before": rows_before, "rows_after": rows_after,
        "active_files_before": adds_before, "active_files_after": adds_after,
        "seconds": round(secs, 2), "row_parity": "OK",
        "peak_rss_bytes": peak_rss, "min_available_bytes": min_avail,
        "chunks": chunk_log,
    }


def cmd_compact(cfg: DeltaStorageConfig, tables: list[str]) -> None:
    tfs = target_file_size()
    wp = WriterProperties(compression="ZSTD", max_row_group_size=ROW_GROUP_SIZE)
    con = build_duckdb_connection(cfg)
    con.execute("SET memory_limit='6GB'")
    con.execute("SET threads=4")
    spill = (Path(tempfile.gettempdir()) / "duckdb_tmp_compact").as_posix().replace("'", "''")
    con.execute(f"SET temp_directory='{spill}'")
    s3 = build_s3_client(cfg)
    oracle = _read_json(VACUUM_ORPHANS_BASELINE)["tables"]

    ordered = _compact_order(cfg, tables)
    print("compact order:", ordered)
    results: dict[str, dict] = {}
    skipped: list[str] = []

    with MemorySampler() as sampler:
        for table in ordered:
            dt = open_delta_table(cfg, table)
            largest = _largest_active_file(dt)
            if largest is None:
                skipped.append(table)
                results[table] = {"skipped": True, "reason": "no files", "version": dt.version()}
                print(table.ljust(26), "SKIP no files")
                continue
            sample = sample_parquet_metadata(s3, cfg, table, largest)
            if sample["codecs"] == ["ZSTD"]:
                skipped.append(table)
                results[table] = {"skipped": True, "reason": "already ZSTD",
                                  "codecs": sample["codecs"], "version": dt.version()}
                print(table.ljust(26), "SKIP already ZSTD")
                continue
            baseline_rows = oracle[table]["row_count"]
            try:
                if table in WINDOW_TABLES:
                    res = _compact_windowed(con, cfg, table, wp, tfs, baseline_rows, sampler)
                else:
                    res = _compact_whole(con, cfg, table, wp, tfs, baseline_rows, sampler)
            except (CompactionAbort, DeltaError) as exc:
                detail = (exc.detail if isinstance(exc, CompactionAbort)
                          else "persistent write failure: " + str(exc)[:200])
                results[table] = {"aborted": True, "detail": detail}
                _write_json("zstd_compaction_result.json",
                            {"executed_at": _now_iso(), "ABORTED_AT": table,
                             "order": ordered, "skipped": skipped, "tables": results})
                print("COMPACTION ABORT on", table, "-", detail, file=sys.stderr)
                sys.exit(1)
            results[table] = res
            print(table.ljust(26), res["mode"], "files", res["active_files_before"],
                  "->", res["active_files_after"], "rows", format(res["rows_after"], ","),
                  res["row_parity"], round(res["seconds"], 1), "s",
                  "peak_rss_GiB", _gib(res["peak_rss_bytes"]),
                  "min_avail_GiB", _gib(res["min_available_bytes"]))

    payload = {
        "executed_at": _now_iso(), "order": ordered, "skipped": skipped,
        "window_tables": sorted(WINDOW_TABLES), "window_chunk_days": WINDOW_CHUNK_DAYS,
        "target_file_size": tfs, "row_group_size": ROW_GROUP_SIZE,
        "process_peak_rss_bytes": sampler.peak_rss_bytes,
        "process_min_available_bytes": sampler.min_available_bytes,
        "tables": results,
    }
    path = _write_json("zstd_compaction_result.json", payload)
    print("process peak RSS GiB", _gib(sampler.peak_rss_bytes),
          "min system-available GiB", _gib(sampler.min_available_bytes))
    print("compact result written to", path)


def cmd_vacuum(cfg: DeltaStorageConfig, tables: list[str]) -> None:
    ordered = sorted(tables, key=lambda n: (n == "player_states", n))
    results: dict[str, dict] = {}
    for table in ordered:
        dt = open_delta_table(cfg, table)
        removed = run_vacuum(dt, RETENTION_HOURS, full=True)
        results[table] = {"removed_count": len(removed)}
        print(table.ljust(26), "removed", format(len(removed), ","), "files")
    payload = {
        "executed_at": _now_iso(), "retention_hours": RETENTION_HOURS,
        "full": True, "tables": results,
    }
    path = _write_json("zstd_compaction_vacuum_result.json", payload)
    print("vacuum result written to", path)


def cmd_verify(cfg: DeltaStorageConfig, tables: list[str]) -> None:
    if not VACUUM_ORPHANS_BASELINE.exists():
        print("ERROR: no baseline at", VACUUM_ORPHANS_BASELINE, file=sys.stderr)
        sys.exit(2)
    baseline = _read_json(VACUUM_ORPHANS_BASELINE)
    pre_path = MANIFEST_DIR / "zstd_compaction_baseline.json"
    pre = _read_json(pre_path) if pre_path.exists() else {}

    s3 = build_s3_client(cfg)
    con = build_duckdb_connection(cfg)
    post: dict[str, dict] = {}
    row_mismatches: list[str] = []
    non_zstd: list[str] = []
    for table in sorted(tables):
        inv = capture_inventory(s3, con, cfg, table)
        post[table] = inv.to_dict()
        base_rows = baseline["tables"][table]["row_count"]
        if inv.row_count != base_rows:
            row_mismatches.append(table)
        dt = open_delta_table(cfg, table)
        largest = _largest_active_file(dt)
        # A table without files has no file whose codec could be sampled.
        sample = None if largest is None else sample_parquet_metadata(s3, cfg, table, largest)
        post[table]["sample_file"] = sample
        if sample is not None and sample["codecs"] != ["ZSTD"]:
            non_zstd.append(table)
        status = "OK" if inv.row_count == base_rows else "MISMATCH"
        print(table.ljust(26), "rows", format(inv.row_count, ","), status,
              "phys_n=" + str(inv.physical_file_count),
              "phys_GiB=" + format(inv.physical_bytes / 1024**3, ".3f"),
              "codec=" + ("n/a" if sample is None else str(sample["codecs"])),
              "max_rg=" + ("n/a" if sample is None else format(sample["max_row_group_rows"], ",")))

    probe, secs = ac5_probe(con, cfg)
    _, secs2 = ac5_probe(con, cfg)
    checksum = ac5_multiset_checksum(con, cfg)

    tot_phys = sum(v["physical_bytes"] for v in post.values())
    ps_files = post["player_states"]["physical_file_count"]
    ps_sample = post["player_states"]["sample_file"]

    checks = {
        "row_parity_all_ok": row_mismatches == [],
        "row_count_mismatches": row_mismatches,
        "all_sampled_files_zstd": non_zstd == [],
        "non_zstd_tables": non_zstd,
        "player_states_max_row_group_rows": ps_sample["max_row_group_rows"],
        "player_states_file_count": ps_files,
        "player_states_files_below_1000": ps_files < 1000,
        "physical_gib": tot_phys / 1024**3,
        "physical_le_26gib": tot_phys <= 26 * 1024**3,
        "ac5_values_match_baseline": (
            probe["n_rows"] == 4673119 and probe["distinct_steam"] == 267
            and abs(probe["avg_health"] - 76.915) < 0.001
        ),
        "ac5_checksum_matches_pre": (
            checksum == pre.get("ac5_multiset_checksum") if pre else None
        ),
    }
    payload = {
        "verified_at": _now_iso(),
        "vacuum_orphans_baseline": str(VACUUM_ORPHANS_BASELINE),
        "tables": post,
        "ac5_probe": probe,
        "ac5_wallclock_seconds": [secs, secs2],
        "ac5_pre_wallclock_seconds": pre.get("ac5_wallclock_seconds"),
        "ac5_multiset_checksum": checksum,
        "totals": {"physical_bytes": tot_phys, "physical_gib": tot_phys / 1024**3},
        "checks": checks,
    }
    path = _write_json("zstd_compaction_verify.json", payload)
    print()
    print("AC5 probe", probe, "wall", round(secs, 3), round(secs2, 3),
          "pre", pre.get("ac5_wallclock_seconds"))
    print("player_states files", ps_files, "below_1000", ps_files < 1000,
          "max_rg", ps_sample["max_row_group_rows"], "codec", ps_sample["codecs"])
    print("TOTAL physical GiB", format(tot_phys / 1024**3, ".3f"),
          "le_26", tot_phys <= 26 * 1024**3)
    print("checksum match pre-compaction:", checks["ac5_checksum_matches_pre"])
    print("verify manifest written to", path)
    if row_mismatches:
        print("ROW COUNT MISMATCHES:", row_mismatches, file=sys.stderr)
    if non_zstd:
        print("NON-ZSTD SAMPLED FILES:", non_zstd, file=sys.stderr)
    if row_mismatches or non_zstd or tot_phys > 26 * 1024**3 or ps_files >= 1000:
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["baseline", "rwtest", "compact", "vacuum", "verify"])
    parser.add_argument("--tables", nargs="*", default=None)
    args = parser.parse_args()

    cfg = resolve_delta_config()
    if args.tables:
        tables = args.tables
    else:
        tables = list_silver_tables(build_s3_client(cfg), cfg)

    {"baseline": cmd_baseline, "rwtest": cmd_rwtest, "compact": cmd_compact,
     "vacuum": cmd_vacuum, "verify": cmd_verify}[args.stage](cfg, tables)


if __name__ == "__main__":
    main()
