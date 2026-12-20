"""delta-rs-native maintenance: compact + z-order + checkpoint + vacuum.

Replaces tools/delta_optimize.py (Spark-based, decommissioned with the migration).

Integration note
----------------
``maintain_after_write`` is the inline post-write helper: it does compact +
checkpoint only.  **Vacuum must NOT run inline on every model write** — it
deletes superseded files immediately (killing time-travel), can race concurrent
readers, and adds S3 LIST/DELETE latency to model materialisation.  Schedule
vacuum as a separate periodic job using the CLI ``vacuum`` subcommand or by
calling :func:`vacuum` directly from a maintenance DAG.

Data-skipping / Z-order tuning
--------------------------------------------------
``compact()`` bounds small-file count to ~1 file per
match_date partition per table, but a plain compaction does **not** sort or
cluster rows within the merged file — rows land in arbitrary (join/scan)
order.  Measurement against the live gold tables (153 single-file
match_date partitions, MinIO, 2026-07-02) showed e.g.
``gold_player_round_stats.player_hltv_id`` has a global range of ~26,000
IDs and an *average per-file min/max range width of ~25,000* — i.e. almost
every file's stats overlap the entire ID space (``player_team_hltv_id``
measured ~9,175 avg width, same problem).

Honesty caveat on that overlap number: a full-table ``WHERE
player_hltv_id = X`` with **no date bound** reads all 153 files (measured
via DuckDB ``delta_scan``: "Total Files Read: 153/153"). But the *real*
representative queries never issue such a scan — see the AC2 discussion in
``benchmark_delta_data_skipping.py`` and below: they filter
``match_date BETWEEN ...`` (partition pruning already skips most files)
and use ``match_id``/``map_partition`` as JOIN-ON keys within that
date-scoped set. So the 153/153 figure is a worst-case illustration of the
raw stat overlap, not a real query the dashboards run.

Downstream read patterns against these three round-grain marts
(gold_powerbi_views.sql, pipeline/sql/powerbi_representative_queries.sql,
the gold mart MERGE keys) join on the compound key
``(match_id, map_partition, round_num)`` plus the *raw* per-map identity
column (``player_steam_id`` / ``team_id``). In **these three marts** the
``*_hltv_id`` columns are select/display-only projections, not join/filter
predicates, and are a best-effort identity resolution that can be NULL for
some rows. (NOTE: this is scoped to the round-grain marts z-ordered here —
``*_hltv_id`` IS a genuine join key elsewhere, e.g. the position/dim marts
gold_player_position_coverage.sql / gold_player_position_density_total.sql
and postgres_team_map_veto_priority_view.sql — so do not generalise the
"display-only" statement beyond these three tables.)

Empirical column tuning (measured, not assumed) -- see
``benchmark_delta_data_skipping.py`` and its POC-table methodology:

- ``match_id`` alone z-orders very cleanly (per-file range collapsed from
  the full ~946-wide span to ~10-300 on a 110-match/day POC partition),
  because ``match_id`` values are dense/sequential and carry real
  information. Adding ``round_num`` as a co-equal leading dimension
  *hurts* this: round_num's low cardinality (1-60) dilutes the Hilbert
  interleaving and measurably widened match_id's average per-file range
  back up (avg width ~78 -> ~937 in testing) -- i.e. round_num should NOT
  be a leading/co-equal z-order dimension. ``map_partition`` is cheap to
  add (usually 1-3 maps per match) and only mildly dilutes match_id
  clustering (measured 92.9% -> 73.3% pruned on the same test predicate),
  so it stays.
- The trailing identity column (``player_hltv_id`` / ``team_hltv_id`` /
  ``team_id``) and the leading ``(match_id, map_partition)`` key are
  genuinely orthogonal access patterns -- co-mixing them in one z_order
  call measurably dilutes BOTH (match/map pruning dropped from 73.3% to
  0% when player_hltv_id was added as a third dimension, while the
  player-lookup benefit was only ~17%). A single sort order cannot serve
  both patterns well. ``PER_TABLE_ZORDER_COLUMNS`` therefore leads with
  ``(match_id, map_partition)`` for the dominant match/map/round access
  pattern (round_num filtering is then cheap within the handful of
  surviving files via row-group stats, without needing to be a z-order
  dimension itself); identity-scoped z-ordering is a separate, explicitly
  scoped call (pass ``columns=`` directly to :func:`z_order` or use the
  CLI ``--column``) run only when a partition has accumulated multiple
  files and player/team lookups dominate that maintenance window.
- At current data volume every gold table partition already compacts to
  a single small file per match_date (~40KB-1.1MB), so a default-target-size
  z_order of a single-file partition is a no-op -- there's nothing to
  cluster within one file, and z_order (like compact) operates strictly
  *within* a partition (delta-rs never merges/clusters rows across
  partition boundaries: measured ``partitionsOptimized`` stays scoped per
  partition_filters). The within-partition clustering benefit becomes
  observable once a partition has multiple files -- e.g. a busy multi-match
  day before its periodic compaction/z-order pass catches up, or once
  daily volume grows past the ~100MB default target file size. This is why
  :func:`z_order` exposes ``target_size`` -- production callers should
  leave it unset, but a smaller value is what makes the clustering effect
  measurable at today's per-file data volumes (mirrors the technique in
  ``test_delta_maintenance.py`` H7-3/H7-4 and the benchmark script). The
  practical benefit for the real date-scoped dashboard queries is therefore
  FUTURE-FACING (test H7-5 shows partition pruning already does most of the
  work today); z-order pays off once partitions hold multiple files.

:func:`z_order` wraps delta-rs' ``optimize.z_order(columns, ...)``, which
rewrites files with data physically clustered on the given columns so their
per-file min/max stats stop overlapping — restoring file-skipping for those
read patterns. ``PER_TABLE_ZORDER_COLUMNS`` documents the tuned column sets
per representative table; see :func:`recommended_zorder_columns`. See
``benchmark_delta_data_skipping.py`` for the before/after files-scanned
measurement methodology and evidence.

CLI usage:
    python -m gold_pipeline.delta_maintenance compact --path s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round --partition match_date=2026-06-29
    python -m gold_pipeline.delta_maintenance zorder --path s3://example-legacy-lake-bucket/warehouse/gold/gold_player_round_stats --column match_id --column map_partition --partition match_date=2026-06-29
    python -m gold_pipeline.delta_maintenance zorder --path s3://example-legacy-lake-bucket/warehouse/gold/gold_player_round_stats --column player_hltv_id --partition match_date=2026-06-29
    python -m gold_pipeline.delta_maintenance vacuum --path s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round --retention-hours 168
    python -m gold_pipeline.delta_maintenance vacuum --path s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round --dry-run
    python -m gold_pipeline.delta_maintenance checkpoint --path s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round
    python -m gold_pipeline.delta_maintenance cleanup-logs --path s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round
    python -m gold_pipeline.delta_maintenance maintain --path s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round --window-date 2026-06-29
    python -m gold_pipeline.delta_maintenance maintain --path s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round --window-date 2026-06-29 --dry-run
"""
from __future__ import annotations

import argparse
import logging
from typing import Any

from cs_platform_common.lake_access import (
    LogCleanupResult,
    cleanup_expired_logs,
    maintenance_storage_options,
    writer_post_commit_properties,
)
from deltalake import DeltaTable

# Shared storage options from delta_writer (single source of truth for MinIO credentials).
from gold_pipeline.delta_writer import get_storage_options as _get_storage_options

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Per-table Z-order tuning
# ---------------------------------------------------------------------------
#
# PER_TABLE_ZORDER_COLUMNS is the DEFAULT z-order for the dominant access
# pattern -- "give me this match/map" -- confirmed against the actual
# downstream SQL (gold_powerbi_views.sql,
# pipeline/sql/powerbi_representative_queries.sql, the gold mart MERGE
# keys): every join/filter against THESE THREE round-grain marts uses
# (match_id, map_partition[, round_num]), never the *_hltv_id columns as a
# predicate here (in these marts they are select/display-only, and a
# best-effort identity resolution that can be NULL for some rows). NB:
# *_hltv_id is a real join key in OTHER marts (position/dim); this
# statement is scoped to the three round-grain tables tuned below.
#
# Column choice was benchmark-validated, not assumed (see
# benchmark_delta_data_skipping.py + module docstring above for the
# measurements):
#   - match_id leads: it is dense/high-information and z-orders cleanly on
#     its own.
#   - map_partition follows: cheap to add (1-3 distinct maps per match), and
#     only mildly dilutes match_id's clustering.
#   - round_num is DELIBERATELY EXCLUDED from this default list: measured to
#     dilute match_id clustering when co-mixed (its low 1-60 cardinality
#     confuses the Hilbert interleaving), for no measured pruning benefit of
#     its own -- once (match_id, map_partition) has narrowed a query to a
#     handful of files, round_num filtering is cheap within those files via
#     ordinary row-group statistics. This *contradicts* an earlier
#     (untested) assumption that low-cardinality columns should lead the
#     z-order list -- benchmarking disproved that for this data shape.
#   - The player/team identity column (player_hltv_id / team_hltv_id /
#     team_id) is intentionally NOT part of this default list: measured to
#     be a genuinely orthogonal access pattern from (match_id,
#     map_partition) -- co-mixing both in one z_order call measurably
#     diluted BOTH (match/map pruning dropped from ~73% to 0% when a third,
#     identity dimension was added in testing). Run identity-scoped
#     z-ordering as a separate, explicit call when a maintenance window
#     specifically targets player/team lookups on a multi-file partition
#     (pass columns=["player_hltv_id"] etc. directly to z_order(), or via
#     the CLI --column flag) rather than always combining it with the
#     match/map key.
#
# gold_economy_round has no per-row team_hltv_id in its final SELECT (only
# match-level team1_hltv_id/team2_hltv_id, which describe the match, not
# "this row's team"); its recommended identity-scoped column is team_id,
# the actual per-row join key used everywhere downstream.
PER_TABLE_ZORDER_COLUMNS: dict[str, list[str]] = {
    "gold_player_round_stats": ["match_id", "map_partition"],
    "gold_team_round_stats": ["match_id", "map_partition"],
    "gold_economy_round": ["match_id", "map_partition"],
}

# Identity-scoped z-order columns, for an explicit separate maintenance pass
# (NOT combined with PER_TABLE_ZORDER_COLUMNS -- see rationale above). Use
# via z_order(path, columns=PER_TABLE_IDENTITY_ZORDER_COLUMNS[table]) when a
# maintenance window specifically targets player/team lookup performance on
# a partition that has accumulated multiple files.
PER_TABLE_IDENTITY_ZORDER_COLUMNS: dict[str, list[str]] = {
    "gold_player_round_stats": ["player_hltv_id"],
    "gold_team_round_stats": ["team_hltv_id"],
    "gold_economy_round": ["team_id"],
}


def recommended_zorder_columns(delta_path: str) -> list[str] | None:
    """Look up the tuned DEFAULT Z-order columns for a gold table path.

    This is the ``(match_id, map_partition)`` match/map access pattern
    (``PER_TABLE_ZORDER_COLUMNS``) -- the dominant read pattern confirmed
    against downstream SQL. For identity-scoped (player/team lookup)
    z-ordering as a separate maintenance pass, see
    :func:`recommended_identity_zorder_columns` instead; do not combine the
    two in one z_order call (see module docstring / PER_TABLE_ZORDER_COLUMNS
    comment for why co-mixing measurably dilutes both patterns).

    Matches on the final path segment (table name) so both s3:// and local
    paths work, e.g. ``s3://example-legacy-lake-bucket/warehouse/gold/gold_economy_round``
    and ``.../gold_economy_round`` both resolve to ``gold_economy_round``.

    Returns ``None`` when the table has no tuned recommendation -- callers
    should fall back to an explicit ``columns`` argument or skip z-ordering.
    """
    table_name = delta_path.rstrip("/").rsplit("/", 1)[-1]
    return PER_TABLE_ZORDER_COLUMNS.get(table_name)


def recommended_identity_zorder_columns(delta_path: str) -> list[str] | None:
    """Look up the tuned identity-scoped Z-order columns (player/team lookup).

    Intended for an explicit, separate maintenance pass targeting
    cross-date player/team lookup performance on a partition that has
    accumulated multiple files -- NOT for combining with
    :func:`recommended_zorder_columns` in the same z_order call (measured
    to dilute both patterns; see PER_TABLE_ZORDER_COLUMNS comment).

    Returns ``None`` when the table has no tuned recommendation.
    """
    table_name = delta_path.rstrip("/").rsplit("/", 1)[-1]
    return PER_TABLE_IDENTITY_ZORDER_COLUMNS.get(table_name)


def compact(
    delta_path: str,
    partition_filters: list[tuple[str, str, str]] | None = None,
    storage_options: dict[str, str] | None = None,
    max_concurrent_tasks: int = 1,
) -> dict[str, Any]:
    """Compact small files in a Delta table partition.

    Args:
        delta_path: s3:// or local path to the Delta table root.
        partition_filters: e.g. [("match_date", "=", "2026-06-29")]
        storage_options: override S3/MinIO connection options.
        max_concurrent_tasks: degree of parallelism for the compaction writer.

    Returns:
        Metrics dict from delta-rs with keys ``numFilesRemoved``,
        ``numFilesAdded``, ``partitionsOptimized``, etc.
    """
    if storage_options is None:
        storage_options = _get_storage_options()
    dt = DeltaTable(delta_path, storage_options=maintenance_storage_options(storage_options))
    metrics: dict[str, Any] = dt.optimize.compact(
        partition_filters=partition_filters,
        max_concurrent_tasks=max_concurrent_tasks,
        post_commithook_properties=writer_post_commit_properties(),
    )
    log.debug(
        "compact %s partition_filters=%r => removed=%s added=%s",
        delta_path,
        partition_filters,
        metrics.get("numFilesRemoved", "?"),
        metrics.get("numFilesAdded", "?"),
    )
    return metrics


def z_order(
    delta_path: str,
    columns: list[str] | None = None,
    partition_filters: list[tuple[str, str, str]] | None = None,
    storage_options: dict[str, str] | None = None,
    max_concurrent_tasks: int = 1,
    target_size: int | None = None,
) -> dict[str, Any]:
    """Cluster a Delta table's rows on *columns* for data-skipping (Z-order).

    Unlike :func:`compact`, which only bounds file count, ``z_order`` rewrites
    files so rows with similar values in *columns* land in the same file(s),
    tightening each file's min/max statistics for those columns. This restores
    file-skipping for queries that filter on columns whose natural write
    order doesn't correlate with physical layout -- e.g. ``(match_id,
    map_partition)`` point lookups within a partition holding many matches,
    or ``player_hltv_id``/``team_hltv_id`` lookups.

    IMPORTANT scope note (delta-rs / Delta protocol behaviour, not a
    limitation of this wrapper): z-ordering, like ``compact``, operates
    strictly *within* each partition matched by ``partition_filters`` -- it
    never clusters or merges rows *across* different ``match_date``
    partition values. So it cannot improve cross-date pruning for a query
    that only filters on a non-partition column (e.g. ``WHERE
    player_hltv_id = X`` with no date bound still has to open that file in
    every match_date partition); its benefit is confined to reducing how
    many of a *single partition's* files must be opened, which only matters
    once a partition holds more than one file.

    Args:
        delta_path: s3:// or local path to the Delta table root.
        columns: columns to cluster on, most-selective/most-queried first.
            If ``None``, looked up via :func:`recommended_zorder_columns`;
            raises ``ValueError`` if the table has no tuned recommendation
            and no explicit columns were supplied.
        partition_filters: e.g. [("match_date", "=", "2026-06-29")]. Scope
            to specific partitions to bound cost on a RAM-constrained node --
            omit to z-order the whole table (expensive; avoid on large tables).
        storage_options: override S3/MinIO connection options.
        max_concurrent_tasks: degree of parallelism for the rewrite.
        target_size: approximate target output file size in bytes. Defaults
            to delta-rs' own default (``delta.targetFileSize`` or 100MB) when
            omitted. Production callers should normally leave this unset --
            it exists mainly so tests can force multiple small output files
            to make the clustering effect observable at test data volumes.

    Returns:
        Metrics dict from delta-rs with keys ``numFilesRemoved``,
        ``numFilesAdded``, ``partitionsOptimized``, etc.

    Raises:
        ValueError: if *columns* is omitted and the table has no entry in
            ``PER_TABLE_ZORDER_COLUMNS``.
    """
    if columns is None:
        columns = recommended_zorder_columns(delta_path)
        if not columns:
            raise ValueError(
                f"No tuned Z-order columns known for {delta_path!r}; "
                "pass columns= explicitly or add an entry to "
                "PER_TABLE_ZORDER_COLUMNS."
            )
    if storage_options is None:
        storage_options = _get_storage_options()
    dt = DeltaTable(delta_path, storage_options=maintenance_storage_options(storage_options))
    metrics: dict[str, Any] = dt.optimize.z_order(
        columns,
        partition_filters=partition_filters,
        max_concurrent_tasks=max_concurrent_tasks,
        target_size=target_size,
        post_commithook_properties=writer_post_commit_properties(),
    )
    log.info(
        "z_order %s columns=%r partition_filters=%r => removed=%s added=%s",
        delta_path,
        columns,
        partition_filters,
        metrics.get("numFilesRemoved", "?"),
        metrics.get("numFilesAdded", "?"),
    )
    return metrics


def checkpoint(
    delta_path: str,
    storage_options: dict[str, str] | None = None,
) -> None:
    """Write a new checkpoint for the Delta table.

    Checkpoints speed up future reads by bounding the number of log files
    that must be replayed to reconstruct the table state.

    Args:
        delta_path: s3:// or local path to the Delta table root.
        storage_options: override S3/MinIO connection options.
    """
    if storage_options is None:
        storage_options = _get_storage_options()
    dt = DeltaTable(delta_path, storage_options=storage_options)
    dt.create_checkpoint()
    log.info("checkpoint written for %s", delta_path)


def vacuum(
    delta_path: str,
    retention_hours: int = 168,
    dry_run: bool = False,
    enforce_retention_duration: bool = True,
    storage_options: dict[str, str] | None = None,
) -> list[str]:
    """Vacuum a Delta table, removing files older than *retention_hours* (default 7 days).

    Schedule this as a **separate periodic job**, not inline on every model
    write.  Running vacuum inline kills time-travel, can race readers, and
    adds S3 LIST/DELETE latency to model materialisation.

    Args:
        delta_path: s3:// or local path to the Delta table root.
        retention_hours: minimum age (in hours) of files that may be deleted.
            Production default is 168 (7 days).
        dry_run: when True, list files that *would* be removed without deleting them.
        enforce_retention_duration: set to False only in tests to allow
            retention_hours < 168.  Production callers should leave this True.
        storage_options: override S3/MinIO connection options.

    Returns:
        List of file paths removed (or that would be removed in dry-run mode).
    """
    if storage_options is None:
        storage_options = _get_storage_options()
    dt = DeltaTable(delta_path, storage_options=maintenance_storage_options(storage_options))
    removed: list[str] = dt.vacuum(
        retention_hours=retention_hours,
        dry_run=dry_run,
        enforce_retention_duration=enforce_retention_duration,
        post_commithook_properties=writer_post_commit_properties(),
    )
    label = "would remove" if dry_run else "removed"
    log.info("vacuum %s %s %d file(s)", delta_path, label, len(removed))
    return removed


def cleanup_logs(
    delta_path: str,
    storage_options: dict[str, str] | None = None,
) -> LogCleanupResult:
    """Delete the table's log files that are past its log retention.

    The writers' commits delete none, so run this as a scheduled job beside vacuum.

    Args:
        delta_path: s3:// or local path to the Delta table root.
        storage_options: override S3/MinIO connection options.
    """
    if storage_options is None:
        storage_options = _get_storage_options()
    result = cleanup_expired_logs(delta_path, storage_options)
    log.info("log cleanup %s status=%s attempts=%s", delta_path, result["status"], result["attempts"])
    return result


def maintain_after_write(
    delta_path: str,
    window_date: str,
    storage_options: dict[str, str] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Inline post-write maintenance: compact window partition + checkpoint.

    Call this after each ``write_deltalake()`` call in a gold Python model.
    The data write has already been committed by the time this runs, so
    maintenance failures are caught, logged as warnings, and returned in the
    result dict rather than raised — the committed write must not be aborted
    by a maintenance error.

    **Vacuum is intentionally excluded** from this function.  Vacuum deletes
    superseded files immediately, which kills time-travel, can race concurrent
    readers, and adds S3 LIST/DELETE latency to model materialisation.  Run
    vacuum as a separate scheduled maintenance job using the CLI ``vacuum``
    subcommand or :func:`vacuum` directly from a maintenance DAG.

    Args:
        delta_path: s3:// or local path to the Delta table root.
        window_date: the ``match_date`` value just written (e.g. ``"2026-06-29"``).
        storage_options: override S3/MinIO connection options.
        dry_run: when True, log what would happen but skip compact and checkpoint
            writes (useful for pre-flight validation).

    Returns:
        Dict with keys:
        - ``compact``: raw optimize metrics from delta-rs (or None on dry-run)
        - ``checkpoint``: ``"ok"``, ``"skipped"`` (dry-run), or ``"error"``
        - ``error``: present only when a maintenance step failed; contains the
          exception message
    """
    if storage_options is None:
        storage_options = _get_storage_options()
    partition_filters: list[tuple[str, str, str]] = [("match_date", "=", window_date)]
    result: dict[str, Any] = {}

    if dry_run:
        log.info(
            "maintain_after_write dry-run: would compact %s partition match_date=%s + checkpoint",
            delta_path,
            window_date,
        )
        result["compact"] = None
        result["checkpoint"] = "skipped"
        return result

    try:
        compact_metrics = compact(
            delta_path,
            partition_filters=partition_filters,
            storage_options=storage_options,
        )
        result["compact"] = compact_metrics
        log.info(
            "maintain_after_write compact done: %s match_date=%s removed=%s added=%s",
            delta_path,
            window_date,
            compact_metrics.get("numFilesRemoved", "?"),
            compact_metrics.get("numFilesAdded", "?"),
        )
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "maintain_after_write compact failed for %s match_date=%s: %s",
            delta_path,
            window_date,
            exc,
        )
        result["compact"] = None
        result["checkpoint"] = "error"
        result["error"] = str(exc)
        return result

    try:
        checkpoint(delta_path, storage_options=storage_options)
        result["checkpoint"] = "ok"
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "maintain_after_write checkpoint failed for %s: %s",
            delta_path,
            exc,
        )
        result["checkpoint"] = "error"
        result["error"] = str(exc)

    return result


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _parse_partition_filter(s: str) -> tuple[str, str, str]:
    """Parse ``key=value`` into ``(key, "=", value)``."""
    if "=" not in s:
        raise argparse.ArgumentTypeError(
            f"Partition filter must be in the form key=value, got: {s!r}"
        )
    key, _, value = s.partition("=")
    return (key.strip(), "=", value.strip())


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m gold_pipeline.delta_maintenance",
        description="delta-rs-native Delta table maintenance (compact / zorder / checkpoint / vacuum / cleanup-logs).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # -- compact ---------------------------------------------------------------
    p_compact = sub.add_parser("compact", help="Compact small files within a partition.")
    p_compact.add_argument("--path", required=True, help="Delta table path (s3:// or local).")
    p_compact.add_argument(
        "--partition",
        dest="partitions",
        metavar="KEY=VALUE",
        action="append",
        default=[],
        type=_parse_partition_filter,
        help="Partition filter (repeatable). E.g. --partition match_date=2026-06-29",
    )
    p_compact.add_argument(
        "--max-concurrent-tasks",
        type=int,
        default=1,
        help="Writer parallelism (default: 1).",
    )

    # -- zorder ------------------------------------------------------------
    p_zorder = sub.add_parser(
        "zorder",
        help=(
            "Cluster rows on --column(s) for data-skipping (Z-order). "
            "Heavier than compact -- run as a scheduled job scoped to a "
            "bounded set of partitions, not inline on every write."
        ),
    )
    p_zorder.add_argument("--path", required=True, help="Delta table path (s3:// or local).")
    p_zorder.add_argument(
        "--column",
        dest="columns",
        metavar="COLUMN",
        action="append",
        default=[],
        help=(
            "Column to cluster on (repeatable, order matters -- most-queried "
            "first). Omit entirely to use the tuned match/map default for "
            "known gold tables (see PER_TABLE_ZORDER_COLUMNS). For an "
            "identity-scoped (player/team lookup) pass, pass the identity "
            "column explicitly (see PER_TABLE_IDENTITY_ZORDER_COLUMNS) --"
            "do not combine it with the match/map default in one run."
        ),
    )
    p_zorder.add_argument(
        "--partition",
        dest="partitions",
        metavar="KEY=VALUE",
        action="append",
        default=[],
        type=_parse_partition_filter,
        help=(
            "Partition filter (repeatable). E.g. --partition match_date=2026-06-29. "
            "REQUIRED unless --force-whole-table is given -- z-ordering the whole "
            "table (all match_date partitions) in one call rewrites every file and "
            "can exhaust RAM on this single node."
        ),
    )
    p_zorder.add_argument(
        "--force-whole-table",
        action="store_true",
        default=False,
        help=(
            "Explicitly allow z-ordering the ENTIRE table (no --partition scope). "
            "Rewrites every partition's files -- RAM-heavy; only use off-peak on a "
            "table small enough to fit, or from a job that has reserved the node."
        ),
    )
    p_zorder.add_argument(
        "--max-concurrent-tasks",
        type=int,
        default=1,
        help="Writer parallelism (default: 1).",
    )

    # -- checkpoint ------------------------------------------------------------
    p_ckpt = sub.add_parser("checkpoint", help="Write a new Delta log checkpoint.")
    p_ckpt.add_argument("--path", required=True, help="Delta table path (s3:// or local).")

    # -- vacuum ----------------------------------------------------------------
    p_vacuum = sub.add_parser(
        "vacuum",
        help=(
            "Vacuum orphaned / superseded data files. "
            "Run as a scheduled job, NOT inline on every model write."
        ),
    )
    p_vacuum.add_argument("--path", required=True, help="Delta table path (s3:// or local).")
    p_vacuum.add_argument(
        "--retention-hours",
        type=int,
        default=168,
        help="Minimum file age in hours before deletion (default: 168 = 7 days).",
    )
    p_vacuum.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="List files that would be removed without actually deleting them.",
    )

    # -- cleanup-logs ------------------------------------------------------
    p_logs = sub.add_parser("cleanup-logs", help="Delete expired Delta log files.")
    p_logs.add_argument("--path", required=True, help="Delta table path (s3:// or local).")

    # -- maintain --------------------------------------------------------------
    p_maintain = sub.add_parser(
        "maintain",
        help=(
            "Inline post-write maintenance: compact + checkpoint for one match_date window. "
            "Does NOT vacuum — run vacuum separately as a scheduled job."
        ),
    )
    p_maintain.add_argument("--path", required=True, help="Delta table path (s3:// or local).")
    p_maintain.add_argument(
        "--window-date",
        required=True,
        help="match_date value of the window just written (e.g. 2026-06-29).",
    )
    p_maintain.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Log what would happen without writing compact or checkpoint.",
    )

    return parser


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    parser = _build_parser()
    args = parser.parse_args(argv)

    # Keep-decision (audit finding #7, re-confirmed later):
    # this stays an if/elif chain rather than a dict-dispatch table. `zorder`
    # is not a plain call-through — it guards an argument combination
    # (requires at least one of --partitions / --force-whole-table, ~line 662)
    # via `parser.error(...)` and then runs a compound follow-up action
    # (`checkpoint()` at ~line 679) that the other branches don't need.
    # `args.command` is already bounded to a fixed set of names by
    # `add_subparsers(dest="command", required=True)` above, so a dispatch
    # dict would gain no extra safety here -- only indirection. No
    # dispatch-behavior change, comment only.
    if args.command == "compact":
        metrics = compact(
            args.path,
            partition_filters=args.partitions or None,
            max_concurrent_tasks=args.max_concurrent_tasks,
        )
        print(f"compact metrics: {metrics}")

    elif args.command == "zorder":
        if not args.partitions and not args.force_whole_table:
            parser.error(
                "zorder requires --partition to scope the rewrite (e.g. "
                "--partition match_date=2026-06-29). Z-ordering the whole table "
                "in one call rewrites every partition's files and can exhaust RAM "
                "on this single node. Pass --force-whole-table to override "
                "deliberately."
            )
        metrics = z_order(
            args.path,
            columns=args.columns or None,
            partition_filters=args.partitions or None,
            max_concurrent_tasks=args.max_concurrent_tasks,
        )
        print(f"z_order metrics: {metrics}")
        # Consistency with `maintain` (compact + checkpoint): a rewrite bloats the
        # _delta_log with add/remove actions, so checkpoint to bound log replay.
        checkpoint(args.path)
        print("checkpoint written")

    elif args.command == "checkpoint":
        checkpoint(args.path)
        print("checkpoint written")

    elif args.command == "vacuum":
        removed = vacuum(
            args.path,
            retention_hours=args.retention_hours,
            dry_run=args.dry_run,
        )
        label = "would remove" if args.dry_run else "removed"
        print(f"vacuum {label} {len(removed)} file(s)")
        for f in removed:
            print(f"  {f}")

    elif args.command == "cleanup-logs":
        result = cleanup_logs(args.path)
        print(f"log cleanup result: {result}")
        if result["status"] != "cleaned":
            raise SystemExit(1)

    elif args.command == "maintain":
        result = maintain_after_write(
            args.path,
            window_date=args.window_date,
            dry_run=args.dry_run,
        )
        print(f"maintain result: {result}")


if __name__ == "__main__":
    main()
