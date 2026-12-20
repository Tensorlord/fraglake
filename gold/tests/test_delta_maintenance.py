"""Regression tests for ``gold_pipeline.delta_maintenance`` on local filesystem Delta tables.

Covers:
- AC3: file count bounded over >=3 windows after compaction
- T1a: maintain_after_write over an overwrite+predicate write (fresh partition)
- T1b: compact with a filter for a non-existent date -> 0 files, no error
- maintain_after_write dry-run skips compact+checkpoint writes
- H7-1: recommended_zorder_columns / recommended_identity_zorder_columns lookup
- H7-2: z_order() with no columns and no tuned default raises ValueError
- H7-3: z_order() tightens per-file min/max stats vs. plain compact (data-skipping)
- H7-4: FAIR compact-vs-z_order comparison at the same target_size (bytes scanned)
- H7-5: representative date-scoped query (partition pruning + z-order)
- H7-7: the zorder CLI refuses a whole-table rewrite unless scoped by --partition

The tables live under pytest's ``tmp_path``: delta-rs compact, z-order, checkpoint and vacuum behave
the same on a local path as on the OVH lake, so no object store, credential or network is needed
(this suite used to run by hand against a local MinIO). The old H7-6 check (DuckDB
``delta_scan`` files-read equals the stats-mode estimate) needs a DuckDB connection to the OVH lake
and is not reproducible without one; it is not part of this suite.
"""

from __future__ import annotations

import importlib.util
import os
import random
import sys
import time
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

GOLD_DIR = Path(__file__).resolve().parent.parent
if str(GOLD_DIR) not in sys.path:
    sys.path.insert(0, str(GOLD_DIR))

from gold_pipeline.delta_maintenance import (  # noqa: E402
    checkpoint,
    cleanup_logs,
    compact,
    maintain_after_write,
    recommended_identity_zorder_columns,
    recommended_zorder_columns,
    vacuum,
    z_order,
)
from gold_pipeline.delta_writer import write_gold_delta  # noqa: E402

# Local paths need no connection options; an empty mapping also keeps delta_maintenance from
# asking the environment for lake settings.
LOCAL_OPTIONS: dict[str, str] = {}

DATES = ["2026-06-27", "2026-06-28", "2026-06-29"]


def _load_benchmark():
    spec = importlib.util.spec_from_file_location(
        "benchmark_delta_data_skipping_under_test", GOLD_DIR / "benchmark_delta_data_skipping.py"
    )
    module = importlib.util.module_from_spec(spec)
    assert spec is not None and spec.loader is not None
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _make_table(date: str, start: int = 0, count: int = 10) -> pa.Table:
    return pa.table(
        {
            "match_date": pa.array([date] * count, type=pa.string()),
            "match_id": pa.array(list(range(start, start + count)), type=pa.int64()),
            "val": pa.array(list(range(start, start + count)), type=pa.int64()),
        }
    )


def _write_fragmented_windows(path: str) -> None:
    """3 windows; each date gets 3 small writes (the first date's first write initialises the table)."""
    for i, date in enumerate(DATES):
        write_deltalake(
            path,
            _make_table(date, 0, 10),
            mode="overwrite" if i == 0 else "append",
            partition_by=["match_date"],
            storage_options=LOCAL_OPTIONS,
            schema_mode="overwrite" if i == 0 else None,
        )
        write_deltalake(path, _make_table(date, 10, 5), mode="append", partition_by=["match_date"])
        write_deltalake(path, _make_table(date, 15, 3), mode="append", partition_by=["match_date"])


@pytest.fixture
def fragmented_table(tmp_path) -> str:
    path = str(tmp_path / "gold_delta_maintenance_test")
    _write_fragmented_windows(path)
    return path


# ---------------------------------------------------------------------------
# AC3, T1a, T1b, dry-run
# ---------------------------------------------------------------------------


def test_ac3_file_count_bounded(fragmented_table):
    files_before = DeltaTable(fragmented_table).file_uris()
    assert len(files_before) == 9  # 3 dates x 3 small writes

    for date in DATES:
        compact(fragmented_table, partition_filters=[("match_date", "=", date)], storage_options=LOCAL_OPTIONS)
    checkpoint(fragmented_table, storage_options=LOCAL_OPTIONS)
    # enforce_retention_duration=False only in tests (production keeps the default True)
    vacuum(
        fragmented_table,
        retention_hours=0,
        dry_run=True,
        enforce_retention_duration=False,
        storage_options=LOCAL_OPTIONS,
    )

    files_after = DeltaTable(fragmented_table).file_uris()
    assert len(files_after) <= len(files_before)
    assert len(files_after) == len(DATES)  # one file per window after compaction


def test_t1a_maintain_after_overwrite_predicate(tmp_path):
    path = str(tmp_path / "t1a")
    date = "2026-06-29"
    # Single overwrite with predicate (replaces a partition): the gold model materialisation path.
    write_deltalake(
        path,
        _make_table(date, 100, 5),
        mode="overwrite",
        predicate=f"match_date = '{date}'",
        partition_by=["match_date"],
        storage_options=LOCAL_OPTIONS,
        schema_mode="overwrite",
    )

    result = maintain_after_write(path, window_date=date, storage_options=LOCAL_OPTIONS)

    # A fresh single-file partition returns 0 compaction work: that is correct.
    assert "error" not in result
    assert result["checkpoint"] == "ok"
    assert result["compact"] is not None


def test_t1b_compact_empty_partition(fragmented_table):
    metrics = compact(
        fragmented_table,
        partition_filters=[("match_date", "=", "2020-01-01")],
        storage_options=LOCAL_OPTIONS,
    )

    assert metrics.get("numFilesRemoved", 0) == 0
    assert metrics.get("numFilesAdded", 0) == 0


def test_maintain_dry_run_skips_compact_and_checkpoint(fragmented_table):
    result = maintain_after_write(
        fragmented_table, window_date="2026-06-27", storage_options=LOCAL_OPTIONS, dry_run=True
    )

    assert result["compact"] is None
    assert result["checkpoint"] == "skipped"
    assert "error" not in result
    assert len(DeltaTable(fragmented_table).file_uris()) == 9  # nothing was rewritten


# ---------------------------------------------------------------------------
# H7-1 / H7-2: tuned z-order column lookup
# ---------------------------------------------------------------------------

GOLD_PREFIX = "s3://lake-bucket/warehouse/gold"


@pytest.mark.parametrize(
    "table, match_columns, identity_columns",
    [
        ("gold_player_round_stats", ["match_id", "map_partition"], ["player_hltv_id"]),
        ("gold_team_round_stats", ["match_id", "map_partition"], ["team_hltv_id"]),
        ("gold_economy_round", ["match_id", "map_partition"], ["team_id"]),
        ("gold_unknown_table", None, None),
    ],
)
def test_h7_1_recommended_zorder_columns_lookup(table, match_columns, identity_columns):
    path = f"{GOLD_PREFIX}/{table}"

    assert recommended_zorder_columns(path) == match_columns
    # The identity-scoped lookup is a separate map: it must not be combined with the match/map default.
    assert recommended_identity_zorder_columns(path) == identity_columns


def test_h7_1_trailing_slash_resolves_the_same_table():
    path = f"{GOLD_PREFIX}/gold_economy_round"

    assert recommended_zorder_columns(path + "/") == recommended_zorder_columns(path)


def test_h7_2_zorder_requires_columns_or_known_table(tmp_path):
    with pytest.raises(ValueError):
        z_order(str(tmp_path / "gold_delta_maintenance_test_unmapped"), storage_options=LOCAL_OPTIONS)


# ---------------------------------------------------------------------------
# H7-3: z_order() tightens per-file min/max stats (data skipping)
# ---------------------------------------------------------------------------


def _avg_range_width(dt: DeltaTable) -> tuple[float, int]:
    adds = pa.table(dt.get_add_actions(flatten=True))
    mins = adds.column("min.id_col").to_pylist()
    maxs = adds.column("max.id_col").to_pylist()
    widths = [(b - a) for a, b in zip(mins, maxs) if a is not None and b is not None]
    return (sum(widths) / len(widths) if widths else 0.0), len(widths)


def test_h7_3_zorder_improves_file_pruning_stats(tmp_path):
    # One match_date partition written across several batches of *shuffled* id_col values, so no
    # single file's range is naturally narrow (mirrors production gold_player_round_stats). z_order
    # must emit several files for the clustering effect to be observable. delta-rs starts a new file
    # only at a batch boundary (8192 rows or more on 1.7), however small target_size is, so the data
    # must span many such batches.
    path = str(tmp_path / "gold_delta_zorder_test")
    date = "2026-06-30"
    n_rows, n_batches = 100_000, 4
    rng = random.Random(20260630)  # fixed seed: deterministic
    shuffled_ids = list(range(n_rows))
    rng.shuffle(shuffled_ids)
    batch_size = n_rows // n_batches
    for i in range(n_batches):
        chunk = shuffled_ids[i * batch_size : (i + 1) * batch_size]
        write_deltalake(
            path,
            pa.table(
                {
                    "match_date": pa.array([date] * len(chunk), type=pa.string()),
                    "match_id": pa.array([1] * len(chunk), type=pa.int64()),
                    "id_col": pa.array(chunk, type=pa.int64()),
                }
            ),
            mode="overwrite" if i == 0 else "append",
            partition_by=["match_date"],
            storage_options=LOCAL_OPTIONS,
            schema_mode="overwrite" if i == 0 else None,
        )
    width_before, _ = _avg_range_width(DeltaTable(path))

    z_order(
        path,
        columns=["id_col"],
        partition_filters=[("match_date", "=", date)],
        storage_options=LOCAL_OPTIONS,
        target_size=64 * 1024,
    )

    width_after, files_after = _avg_range_width(DeltaTable(path))
    assert files_after >= 2, "test setup: need several output files to observe clustering"
    assert width_after < width_before
    # Non-flaky regression floor: at least a 2x tighter average id_col range.
    assert width_before / width_after >= 2.0


# ---------------------------------------------------------------------------
# H7-4: FAIR compact-vs-z_order comparison at the SAME target_size
#
# Both arms use the same target_size, so the only difference is whether rows are physically
# clustered; the assertion is on BYTES scanned (not fooled by a different file granularity).
# The data is a synthetic single busy match_date partition shaped like the busiest real
# gold_player_round_stats day; it is not a representative query result (see H7-5).
# ---------------------------------------------------------------------------

# Small, but it alone does not set the file count: delta-rs starts a new file only at a batch
# boundary (8192 rows or more on 1.7), so the partition must span many such batches.
_COMPOUND_TARGET_SIZE = 3 * 1024


def _build_busy_partition(path: str) -> tuple[str, int, int, int]:
    """Write a shuffled synthetic busy match_date partition to *path*.

    110 matches packed into a ~946-wide match_id range, 2 maps/match, 24 rounds/map, replicated for
    enough rows that z_order splits the partition into many files. match_id density matters
    for delta-rs' Hilbert z_order (sparse/cyclic synthetic ids do not cluster like real dense
    sequential ids). Rows are shuffled so no file is naturally sorted.

    Returns (date, n_rows, target_match_id, target_round_num).
    """
    date = "2026-06-30"
    n_matches = 110
    rounds_per_match = 24
    n_replicas = 50
    rng = random.Random(20260630)

    match_ids: list[int] = []
    map_partitions: list[int] = []
    round_nums: list[int] = []
    for m in range(n_matches):
        base_match_id = 2390060 + int(m * 946 / n_matches)
        for mp in (1, 2):
            for r in range(1, rounds_per_match + 1):
                for _ in range(n_replicas):
                    match_ids.append(base_match_id)
                    map_partitions.append(mp)
                    round_nums.append(r)

    n_rows = len(match_ids)
    idx = list(range(n_rows))
    rng.shuffle(idx)
    match_ids = [match_ids[i] for i in idx]
    map_partitions = [map_partitions[i] for i in idx]
    round_nums = [round_nums[i] for i in idx]

    n_batches = 6
    batch_size = n_rows // n_batches
    for i in range(n_batches):
        start = i * batch_size
        end = n_rows if i == n_batches - 1 else (i + 1) * batch_size
        table = pa.table(
            {
                "match_date": pa.array([date] * (end - start), type=pa.string()),
                "match_id": pa.array(match_ids[start:end], type=pa.int64()),
                "map_partition": pa.array(map_partitions[start:end], type=pa.int64()),
                "round_num": pa.array(round_nums[start:end], type=pa.int64()),
            }
        )
        write_deltalake(
            path,
            table,
            mode="overwrite" if i == 0 else "append",
            partition_by=["match_date"],
            storage_options=LOCAL_OPTIONS,
            schema_mode="overwrite" if i == 0 else None,
        )
    return date, n_rows, match_ids[0], round_nums[0]


def _num_records(path: str) -> int:
    """Total row count across all data files via cheap Delta log stats."""
    adds = pa.table(DeltaTable(path).get_add_actions(flatten=True))
    if "num_records" in adds.column_names:
        return int(sum(x or 0 for x in adds.column("num_records").to_pylist()))
    return DeltaTable(path).to_pyarrow_dataset().count_rows()


def test_h7_4_zorder_vs_compact_fair_bytes_scanned(tmp_path):
    benchmark = _load_benchmark()
    compact_path = str(tmp_path / "compound_compact")
    zorder_path = str(tmp_path / "compound_zorder")

    # compact arm: bin-pack to target T, no clustering (baseline)
    date, n_rows, tmid, trnum = _build_busy_partition(compact_path)
    rows_before_compact = _num_records(compact_path)
    DeltaTable(compact_path).optimize.compact(
        partition_filters=[("match_date", "=", date)], target_size=_COMPOUND_TARGET_SIZE
    )
    rows_after_compact = _num_records(compact_path)
    compact_res = benchmark.measure_compound_file_skip(
        compact_path, [("match_id", tmid), ("round_num", trnum)], storage_options=LOCAL_OPTIONS
    )

    # z_order arm: cluster + pack to the SAME target T
    date, n_rows, tmid, trnum = _build_busy_partition(zorder_path)
    rows_before_zorder = _num_records(zorder_path)
    z_order(
        zorder_path,
        columns=["match_id", "map_partition"],
        partition_filters=[("match_date", "=", date)],
        storage_options=LOCAL_OPTIONS,
        target_size=_COMPOUND_TARGET_SIZE,
    )
    rows_after_zorder = _num_records(zorder_path)
    zorder_res = benchmark.measure_compound_file_skip(
        zorder_path, [("match_id", tmid), ("round_num", trnum)], storage_options=LOCAL_OPTIONS
    )

    # Neither maintenance op may drop or duplicate rows.
    assert rows_after_compact == rows_before_compact == n_rows
    assert rows_after_zorder == rows_before_zorder == n_rows

    assert compact_res.total_files >= 2 and zorder_res.total_files >= 2
    # compact (no clustering) reads nearly the whole partition; z_order reads materially fewer bytes
    assert compact_res.bytes_skip_ratio < 0.10
    assert zorder_res.bytes_skip_ratio >= 0.5
    assert zorder_res.bytes_skip_ratio > compact_res.bytes_skip_ratio


# ---------------------------------------------------------------------------
# H7-5: representative date-scoped query. Partition pruning already dominates; z_order adds an
# incremental within-date bytes-scanned reduction.
# ---------------------------------------------------------------------------


def _partition_scoped_bytes(path: str, date: str, match_id: int | None = None) -> tuple[int, int, int, int]:
    """Emulate WHERE match_date=<date> [AND match_id=<match_id>].

    Applies partition pruning on match_date first, then min/max pruning on match_id within the
    surviving files. Returns (scanned_files, total_files, scanned_bytes, total_bytes).
    """
    adds = pa.table(DeltaTable(path).get_add_actions(flatten=True))
    part = adds.column("partition.match_date").to_pylist()
    sizes = [int(s) if s is not None else 0 for s in adds.column("size_bytes").to_pylist()]
    mmin = adds.column("min.match_id").to_pylist()
    mmax = adds.column("max.match_id").to_pylist()
    total_files = len(part)
    total_bytes = sum(sizes)
    scanned_files = 0
    scanned_bytes = 0
    for i in range(total_files):
        if part[i] != date:  # partition prune
            continue
        if match_id is not None and not (mmin[i] is None or mmin[i] <= match_id <= mmax[i]):
            continue
        scanned_files += 1
        scanned_bytes += sizes[i]
    return scanned_files, total_files, scanned_bytes, total_bytes


def test_h7_5_representative_date_scoped_query(tmp_path):
    path = str(tmp_path / "repr_query")

    # 3 busy match_date partitions, each with its own match_id band, each written as 2 shuffled files
    # (multiple ingest batches / a busy day before compaction).
    rng = random.Random(7)
    dates = ["2026-06-28", "2026-06-29", "2026-06-30"]
    for di, date in enumerate(dates):
        mi, mp, rn = [], [], []
        for m in range(40):
            base = 2390000 + di * 1000 + int(m * 400 / 40)
            for p in (1, 2):
                for r in range(1, 25):
                    for _ in range(10):
                        mi.append(base)
                        mp.append(p)
                        rn.append(r)
        n = len(mi)
        idx = list(range(n))
        rng.shuffle(idx)
        mi = [mi[i] for i in idx]
        mp = [mp[i] for i in idx]
        rn = [rn[i] for i in idx]
        nb = 2
        bs = n // nb
        for i in range(nb):
            s = i * bs
            e = n if i == nb - 1 else (i + 1) * bs
            t = pa.table(
                {
                    "match_date": pa.array([date] * (e - s)),
                    "match_id": pa.array(mi[s:e], type=pa.int64()),
                    "map_partition": pa.array(mp[s:e], type=pa.int64()),
                    "round_num": pa.array(rn[s:e], type=pa.int64()),
                }
            )
            first = di == 0 and i == 0
            write_deltalake(
                path,
                t,
                mode="overwrite" if first else "append",
                partition_by=["match_date"],
                storage_options=LOCAL_OPTIONS,
                schema_mode="overwrite" if first else None,
            )

    tgt_date = "2026-06-30"
    tgt_mid = 2390000 + 2 * 1000 + int(20 * 400 / 40)

    date_only_before = _partition_scoped_bytes(path, tgt_date)
    date_match_before = _partition_scoped_bytes(path, tgt_date, tgt_mid)

    # A date filter alone already prunes the other dates' files (partition pruning), before any z-order.
    assert date_only_before[0] < date_only_before[1]
    # Before z-order, adding match_id prunes nothing more (each shuffled file spans the date's whole band).
    assert date_match_before[2] == date_only_before[2]

    z_order(
        path,
        columns=["match_id", "map_partition"],
        partition_filters=[("match_date", "=", tgt_date)],
        storage_options=LOCAL_OPTIONS,
        target_size=3 * 1024,
    )

    date_match_after = _partition_scoped_bytes(path, tgt_date, tgt_mid)
    # z-order's benefit is incremental, on top of partition pruning.
    assert date_match_after[2] < date_match_before[2]


# ---------------------------------------------------------------------------
# H7-7: the zorder CLI refuses a whole-table rewrite unless scoped by --partition or forced
# ---------------------------------------------------------------------------


def test_h7_7_zorder_cli_requires_partition_scope(tmp_path):
    from gold_pipeline.delta_maintenance import main as maintenance_main

    # argparse rejects the call (exit code 2) before any DeltaTable is opened, so the path is never touched.
    with pytest.raises(SystemExit) as excinfo:
        maintenance_main(["zorder", "--path", str(tmp_path / "never_opened"), "--column", "match_id"])

    assert excinfo.value.code == 2


# ---------------------------------------------------------------------------
# Expired log files: a gold write keeps them, cleanup_logs deletes them
# ---------------------------------------------------------------------------


def test_a_gold_write_keeps_expired_log_files_and_cleanup_logs_deletes_them(tmp_path):
    """Versions 0..3 and a checkpoint at 3, all an hour old with a retention of one second."""
    path = tmp_path / "gold_log_retention_test"
    uri = str(path)
    date = DATES[0]
    write_deltalake(
        uri,
        _make_table(date),
        partition_by=["match_date"],
        configuration={"delta.logRetentionDuration": "interval 1 second"},
    )
    for start in (10, 20, 30):
        write_deltalake(uri, _make_table(date, start), mode="append", partition_by=["match_date"])
    checkpoint(uri, storage_options=LOCAL_OPTIONS)
    past = time.time() - 3600
    for log_file in (path / "_delta_log").iterdir():
        os.utime(log_file, (past, past))

    def commits() -> list[str]:
        return sorted(log.name for log in (path / "_delta_log").glob("*.json"))

    write_gold_delta(
        _make_table(date, 40),
        uri,
        f"match_date = '{date}'",
        storage_options=LOCAL_OPTIONS,
        lock_dir=str(tmp_path),
    )
    assert commits() == [f"{version:020d}.json" for version in range(5)]

    result = cleanup_logs(uri, storage_options=LOCAL_OPTIONS)

    assert result == {"status": "cleaned", "attempts": 1, "error": None}
    assert commits() == [f"{version:020d}.json" for version in (3, 4)]
