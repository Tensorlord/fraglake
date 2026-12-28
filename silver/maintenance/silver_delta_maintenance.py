"""Recurring silver Delta maintenance -- generalises the proven
bronze job (cs2_bronze_v2_delta_maintenance: compaction + vacuum + retention
guards) to every silver table, on a schedule, with a config-driven storage
backend (silver.maintenance.delta_backend).

Usage (run each stage from the repo root, with PYTHONPATH pointed at the
repo root -- same convention as the sibling scripts):

    python -m silver.maintenance.silver_delta_maintenance guard-check --target ovh
    python -m silver.maintenance.silver_delta_maintenance run          --target ovh
    python -m silver.maintenance.silver_delta_maintenance verify       --target ovh

CS2_DELTA_TARGET (or --target) selects the backend; see delta_backend.py
(the only target is `ovh`; the lake settings are the OVH_S3_* contract).
There is no default -- an unset/unrecognised target fails closed (AC7).

Per-run stages:
  guard-check -- resolve the backend, discover tables, run every guard
                 (in-flight-rebuild, retention floor, full=True) and the
                 AC9 endpoint-match assertion, but perform NO writes. Used
                 both as a pre-flight dry run and to demonstrate the guards
                 refusing to run (negative control).
  run         -- guard-check, then the expired Delta log cleanup of every
                 table (the writers' commits delete none; a failed cleanup is
                 reported per table and fails nothing), then per table:
                 optimize.compact() (the
                 delta-rs built-in small-file compaction, atomic per commit -- NOT
                 the one-shot windowed rewrite, which is a
                 non-recurring tool by design; see module Non-Goals) with
                 an automatic post-commit row-count verify + restore-on-
                 mismatch, then vacuum(retention_hours=168, full=True) with
                 a pre-commit dry-run/active-file disjointness check and a
                 post-commit row-count verify. Also asserts the LIVE
                 table configuration still matches
                 silver/pipeline/delta_table_properties.yaml
                 (MINOR carry-forward: a standing regression check, not just
                 a static test).
  verify      -- re-reads every table and confirms row counts still match
                 the baseline oracle; writes a manifest.

AC2/AC4: retention_hours is read from the SAME checked-in property manifest the
table-properties and compaction scripts use (silver/pipeline/delta_table_properties.yaml's
delta.deletedFileRetentionDuration), not a fourth hardcoded "168" literal.
RETENTION_FLOOR_HOURS below is a hard code-level guard, independent of that
manifest value: no caller of run_vacuum_stage can pass a retention_hours
below the floor, and full=True is asserted, never left to a default that
could silently flip to Lite mode.

AC3 (schedule/cadence): see silver/maintenance/SILVER_MAINTENANCE_RUNBOOK.md
for the written-down schedule justification. Summary: the recurring DAG
(pipeline/dags/cs2_silver_delta_maintenance.py) is scheduled to run AFTER
the 168h retention window has re-accumulated orphans from the daily silver
rebuild, so each cycle reclaims the prior week's worth of orphaned files
rather than reclaiming ~nothing.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol

import pyarrow as pa
from cs_platform_common.lake_access import (
    LogCleanupResult,
    cleanup_expired_logs,
    writer_post_commit_properties,
)
from deltalake import DeltaTable
from deltalake.exceptions import DeltaError

from silver.maintenance.compact_silver_zstd import row_count_via_add_actions
from silver.maintenance.delta_backend import (
    DeltaLakeConfig,
    DeltaTargetError,
    assert_endpoint_matches_target,
    resolve_delta_config,
    resolve_requested_target_label,
)
from silver.maintenance.delta_ops import (
    build_duckdb_connection,
    build_s3_client,
    list_silver_tables,
    open_delta_table,
    row_count_via_duckdb,
    table_prefix,
    table_uri,
)
from silver.maintenance.set_silver_table_properties import PROPERTIES_MANIFEST, load_properties

logger = logging.getLogger(__name__)

MANIFEST_DIR = Path(__file__).parent / "manifests"
VACUUM_ORPHANS_BASELINE = MANIFEST_DIR / "vacuum_orphans_baseline.json"

# Hard floor -- independent of whatever silver/pipeline/delta_table_properties.yaml
# says. No caller of run_vacuum_stage can push retention below this, and it is
# never 0. This is the code-level form of "never fall back to retention_hours=0"
# (AC4) -- not a comment, an exception.
RETENTION_FLOOR_HOURS = 168

# How recent a table's last _delta_log commit must be for this job to treat a
# silver rebuild as "in flight" and refuse to run (AC4). The signal is
# committed writes only: a silver window build commits its output tables at its
# end, so no value here makes the guard see a build that has not committed yet.
# 30 minutes is short enough that this job is never blocked by yesterday's
# rebuild.
WRITER_QUIET_PERIOD_MINUTES = 30

# m5 fix: `--quiet-minutes 0` (or any small value) must not be able to fully
# disable AC4's in-flight guard. This is an independent, unclamped hard
# floor -- not a suggestion in a docstring -- so the "documented operational
# knob" the runbook describes for a controlled same-session demo can never
# be pushed to 0 and silently vacuum against a genuinely-in-flight writer.
MIN_QUIET_MINUTES = 5

_INTERVAL_HOURS_RE = re.compile(r"^interval (\d+) hours$")


class S3Client(Protocol):
    """n10: the `s3_client` parameters in this module used to be unannotated,
    which read as "untyped by oversight" rather than "deliberately
    structural". boto3 clients are generated at runtime and have no importable
    static type, so this names the ONE method this module actually calls --
    nothing more. That is also exactly the surface the unit tests' fakes
    implement (`silver/tests/test_silver_delta_maintenance_guards.py::_FakeS3`),
    so the annotation documents the real contract instead of over-promising a
    full boto3 client.

    `get_paginator`'s return is deliberately `Any`: botocore's paginator is
    likewise runtime-generated, and pinning a shape for it here would be
    invention, not documentation.
    """

    def get_paginator(self, operation_name: str) -> Any: ...


def list_physical_parquet_paths(
    s3_client: "S3Client", config: DeltaLakeConfig, table: str, root: str = "silver"
) -> set[str]:
    """Every `.parquet` object key CURRENTLY present under the table's
    prefix, relative to the table root (i.e. the same path format Delta's
    own add/remove actions and `DeltaTable.vacuum(dry_run=True)` use --
    NOT `_delta_log/` entries). One `list_objects_v2` pagination, not a
    per-file HEAD -- cheap enough to run before every vacuum.

    M2 (removed_count honesty): used to tell a vacuum candidate that
    genuinely still exists in S3 (a real reclaim) apart from a candidate
    that is already physically gone (a phantom re-delete -- delta-rs's
    full-mode vacuum re-issues a DELETE for every expired tombstone AND
    every untracked-but-listed path, and S3 DELETE on an already-missing
    key returns 204, so delta-rs counts it as "removed" regardless of
    whether anything was actually deleted).

    Lives HERE, in this task's own module, rather than in the shared
    silver/maintenance/delta_ops.py: delta_ops.py is pre-existing code
    shared with vacuum_silver_orphans.py,
    compact_silver_zstd.py and set_silver_table_properties.py. This helper
    exists only to make THIS job's vacuum telemetry honest, so it does not
    justify editing a module three sibling scripts depend on. Promote it to
    delta_ops.py if a second caller ever appears.
    """
    prefix = table_prefix(table, root)
    paginator = s3_client.get_paginator("list_objects_v2")
    paths: set[str] = set()
    for page in paginator.paginate(Bucket=config.bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if "/_delta_log/" in key or not key.endswith(".parquet"):
                continue
            paths.add(key.removeprefix(prefix))
    return paths


class RebuildInFlightError(RuntimeError):
    """Raised when a silver table's Delta log was written to inside the
    writer-quiet-period window -- treated as "a rebuild is in flight",
    per AC4. Never bypassed by a flag; the only way past this is for the
    writer to actually go quiet."""


class RetentionGuardError(RuntimeError):
    """Raised when a caller requests retention_hours below
    RETENTION_FLOOR_HOURS, or full=False for the vacuum stage. AC4: this
    job must never fall back to retention_hours=0 or Lite-mode vacuum."""


class QuietPeriodGuardError(RuntimeError):
    """Raised when a caller requests a writer-quiet-period window that is
    too short to be a genuine safety margin, or attempts to override it at
    all on the OVH backend (m5): AC11 makes assert_no_rebuild_in_flight
    correctness-critical there (AWS_S3_ALLOW_UNSAFE_RENAME removes delta-rs's
    own last-resort rejection of a concurrent second writer), so the knob
    that was a documented convenience on the removed MinIO target must not
    be reachable. Note the guard it protects is a start-of-run check, not a lease --
    see assert_no_rebuild_in_flight's SCOPE paragraph.
    """


class PreCommitGuardError(RuntimeError):
    """Raised when a pre-commit safety check fails: a vacuum's dry-run file
    list overlaps the table's currently-active files (would delete a live
    file), or a compaction leaves the row count changed and even the
    automatic restore-on-mismatch could not recover it."""


class ConfigurationDriftError(RuntimeError):
    """Raised by assert_live_configuration_matches_manifest() when a
    table's live Delta configuration has drifted from
    silver/pipeline/delta_table_properties.yaml (n3: a dedicated subclass,
    not a bare RuntimeError -- every other guard exception in this module
    also subclasses RuntimeError, so a bare `except RuntimeError` would
    unintentionally swallow those too)."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_json(name: str, payload: dict) -> Path:
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    out = MANIFEST_DIR / name
    out.write_text(json.dumps(payload, indent=2, sort_keys=False), encoding="utf-8")
    return out


def retention_hours_from_manifest() -> int:
    """AC1/AC2: read the vacuum retention horizon from the SAME checked-in
    property manifest the table-properties and compaction scripts use, instead of a fourth hardcoded "168"
    literal duplicated in this file."""
    properties = load_properties()
    match = _INTERVAL_HOURS_RE.match(properties["delta.deletedFileRetentionDuration"])
    if not match:
        raise RetentionGuardError(
            "silver/pipeline/delta_table_properties.yaml's "
            "delta.deletedFileRetentionDuration is not in the expected "
            "'interval N hours' form -- refusing to guess a retention value."
        )
    return int(match.group(1))


def assert_retention_guard(retention_hours: int, full: bool) -> None:
    """AC4, code-level (not a comment): retention_hours must be >= the hard
    floor, and full must be True. Called immediately before every vacuum."""
    if retention_hours < RETENTION_FLOOR_HOURS:
        raise RetentionGuardError(
            f"retention_hours={retention_hours} is below the hard floor "
            f"RETENTION_FLOOR_HOURS={RETENTION_FLOOR_HOURS}. This job never "
            "runs vacuum below the floor -- there is no override flag."
        )
    if not full:
        raise RetentionGuardError(
            "full=False (Lite-mode vacuum) requested. AC2: full=True is "
            "load-bearing -- in Lite mode player_states reclaims 37 files "
            "instead of 6,368 because its remove tombstones have aged out "
            "of an 11,611+ version log. This job never runs Lite-mode "
            "vacuum."
        )


def latest_delta_log_commit_time(
    s3_client: S3Client, config: DeltaLakeConfig, table: str
) -> datetime | None:
    """Most recent LastModified across a table's `_delta_log/` objects, or
    None if the table has no log objects (shouldn't happen for a real
    table, but handled rather than assumed away)."""
    prefix = table_prefix(table) + "_delta_log/"
    paginator = s3_client.get_paginator("list_objects_v2")
    latest: datetime | None = None
    for page in paginator.paginate(Bucket=config.bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            modified = obj["LastModified"]
            if latest is None or modified > latest:
                latest = modified
    return latest


def assert_no_rebuild_in_flight(
    s3_client: S3Client,
    config: DeltaLakeConfig,
    tables: list[str],
    quiet_minutes: int = WRITER_QUIET_PERIOD_MINUTES,
) -> dict[str, str | None]:
    """AC4: refuse to run after a recent silver commit. Primary,
    self-contained signal: if ANY table's Delta log was committed to within
    the last `quiet_minutes` minutes, treat that as an active writer and
    raise RebuildInFlightError. This has no external dependency (works
    identically from the host or inside an Airflow task) and is the same
    detection principle bronze's maintenance job already uses
    (_was_recent_write in pipeline/dags/tasks/bronze_v2_maintenance_tasks.py)
    -- generalised here to silver's table set.

    The signal is committed writes only. A silver window build commits its
    output tables when its last entity has finished, so this function does
    not detect a build that is still running and has not committed yet.

    SCOPE, stated precisely because AC11 leans on this guard (m6, round 4):
    this function itself is a START-OF-RUN check, NOT a lease. Callers
    invoke it once, before the per-table loop; the loop then commits for
    ~55s across 19 tables (measured: the green scheduled run, 12:34:56Z ->
    12:35:51Z) with no re-check and no lock held. A cs2_silver_duckdb run
    that STARTS inside that window is therefore NOT detected BY THIS
    FUNCTION. It refuses when a commit landed within the quiet period -- a
    rebuild that just finished, or one that is committing -- and it does so
    before a single destructive call. By itself, it does not make the two
    jobs mutually exclusive.

    The DAG-scheduled instance of that gap is closed OUTSIDE this
    function, at the Airflow scheduling layer: the Airflow task that calls
    this (`run_silver_maintenance`, `pipeline/dags/tasks/silver_delta_maintenance_tasks.py`)
    now also takes every slot of the pool `lake_runs` -- the pool of every lake
    run task, `cs2_silver_duckdb`'s `build_window` among them
    (`pipeline/dags/tasks/lake_run_tasks.py`; formerly `silver_pool`).
    Airflow enforces pool slots globally, so the two DAGs'
    writer tasks serialise: a rebuild that starts after this guard has
    passed still cannot run its lake run concurrently with the maintenance
    task, because the maintenance task holds all the slots. AC11's AWS_S3_ALLOW_UNSAFE_RENAME
    removes delta-rs's own last-resort refusal of a concurrent second writer
    on OVH, which is exactly why the pool join matters.

    Residual, stated so it is not overclaimed: the pool only
    binds tasks that declare it. A lake run started by hand
    (`python3 -m lake_runs ... start silver`) and an ad-hoc CLI invocation
    (`python -m silver.maintenance.silver_delta_maintenance run`) never go
    through Airflow's scheduler at all, so they bypass the pool entirely and
    still rely solely on THIS function, which does not see a running build
    before its commits. Nor does the pool cover a run still going on the host
    after its Airflow task gave up waiting for it.
    A per-destructive-stage re-check inside this function was considered and
    rejected: it self-trips on this job's OWN commits -- observed live at
    2026-07-25T12:37:45Z, where a plain `run` refused because of the green
    scheduled run's own player_states OPTIMIZE two minutes earlier -- and it
    would narrow the TOCTOU window rather than close it, while adding a
    mid-run abort mode. See SILVER_MAINTENANCE_RUNBOOK.md's AC11 section for
    the full record and the pool-vs-lease trade-off.

    Returns {table: iso_timestamp_or_None} for the manifest, on success.
    """
    if quiet_minutes < MIN_QUIET_MINUTES:
        raise QuietPeriodGuardError(
            f"quiet_minutes={quiet_minutes} is below MIN_QUIET_MINUTES="
            f"{MIN_QUIET_MINUTES}. This guard can be narrowed for a "
            "controlled demo but never disabled outright -- there is no "
            "code path that can push it to 0."
        )
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(minutes=quiet_minutes)
    last_commits: dict[str, str | None] = {}
    offenders: list[str] = []
    for table in tables:
        latest = latest_delta_log_commit_time(s3_client, config, table)
        last_commits[table] = latest.isoformat() if latest else None
        if latest is not None and latest >= cutoff:
            offenders.append(f"{table} (last commit {latest.isoformat()})")
    if offenders:
        raise RebuildInFlightError(
            f"Refusing to run: {len(offenders)} table(s) committed within "
            f"the last {quiet_minutes} minutes -- treated as an in-flight "
            f"silver rebuild: {'; '.join(offenders)}"
        )
    return last_commits


def assert_live_configuration_matches_manifest(dt: DeltaTable, table: str) -> None:
    """Carry-forward: a STANDING regression check that the
    LIVE table configuration matches silver/pipeline/delta_table_properties.yaml,
    run every time this recurring job executes -- not just a one-time static
    test. Raises if any expected property is missing or has drifted."""
    expected = load_properties()
    live = dict(dt.metadata().configuration)
    mismatches = {k: (live.get(k), v) for k, v in expected.items() if live.get(k) != v}
    if mismatches:
        raise ConfigurationDriftError(
            f"{table}: live Delta configuration has drifted from "
            f"{PROPERTIES_MANIFEST} -- mismatches (live, expected): {mismatches}"
        )


def run_log_cleanup_stage(
    config: DeltaLakeConfig, tables: list[str], expected_target: str
) -> dict[str, LogCleanupResult]:
    """Delete the expired Delta log files of each table; no commit, and a failure is only reported.

    It runs before the commits of the run: ``optimize.compact()`` and the first commit of a vacuum
    delete expired log files themselves, which should then find next to nothing.
    """
    assert_endpoint_matches_target(config, expected_target)
    results: dict[str, LogCleanupResult] = {}
    for table in sorted(tables):
        result = cleanup_expired_logs(table_uri(config, table), config.storage_options())
        results[table] = result
        logger.info(
            "%-26s log cleanup status=%s attempts=%s", table, result["status"], result["attempts"]
        )
    return results


# Peak memory of a compaction grows with the number of concurrent tasks, each of which holds the
# output file it is writing. delta-rs runs one task per CPU by default.
COMPACTION_MAX_CONCURRENT_TASKS = 2
# 0 commits each finished bin of files, so an interrupted run keeps the bins it committed.
COMPACTION_MIN_COMMIT_INTERVAL_SECONDS = 0


def run_compaction_stage(config: DeltaLakeConfig, table: str, expected_target: str) -> dict:
    """Delta-rs's own optimize.compact() -- generalising bronze's
    exact `_run_compaction` pattern (pipeline/dags/tasks/bronze_v2_maintenance_tasks.py
    ::_run_compaction), not the one-shot windowed rewrite (that
    machinery stays a one-shot tool; see module docstring Non-Goals). Each
    commit is atomic and replaces whole files -- unlike a hand-rolled
    reader+writer overwrite, there is no partially-written intermediate
    state for a retry bug to land in (the exact defect class that emptied
    player_event_states, recovered via DeltaTable.restore). The call as a
    whole is not atomic: it commits bin by bin, and the bins committed before
    a failure stay committed.

    A row-count guard runs immediately after compact() returns (prevention,
    not just later detection): if the commits somehow changed the row
    count, this function immediately restores the pre-compaction version
    rather than leaving a silently corrupted steady state for a later
    `verify` stage to discover. Reopens the table via open_delta_table()
    (the same public helper every sibling script uses) rather than a
    private DeltaTable attribute, to reflect the post-commit version.

    m3: re-runs assert_endpoint_matches_target() immediately before its own
    destructive call (AC9 says "before ANY destructive stage", and
    compaction IS a write/commit -- see AC11's own listing of compaction as
    an OVH write) rather than relying on the one call made earlier in
    run_maintenance()'s per-table loop.
    """
    assert_endpoint_matches_target(config, expected_target)
    dt = open_delta_table(config, table)
    version_before = dt.version()
    rows_before = row_count_via_add_actions(dt)
    result = dt.optimize.compact(
        max_concurrent_tasks=COMPACTION_MAX_CONCURRENT_TASKS,
        min_commit_interval=COMPACTION_MIN_COMMIT_INTERVAL_SECONDS,
        post_commithook_properties=writer_post_commit_properties(),
    )
    dt2 = open_delta_table(config, table)
    rows_after = row_count_via_add_actions(dt2)
    if rows_after != rows_before:
        dt2.restore(version_before, post_commithook_properties=writer_post_commit_properties())
        raise PreCommitGuardError(
            f"{table}: optimize.compact() changed row count "
            f"{rows_before:,} -> {rows_after:,}; restored version "
            f"{version_before}. This should never happen for a compaction "
            "-- treat as a hard failure, not a warning."
        )
    return {
        "status": "compacted",
        "version_before": version_before,
        "version_after": dt2.version(),
        "rows_before": rows_before,
        "rows_after": rows_after,
        "details": str(result),
    }


def run_vacuum_stage(
    config: DeltaLakeConfig,
    table: str,
    retention_hours: int,
    full: bool,
    expected_target: str,
    s3_client: S3Client | None = None,
) -> dict:
    """vacuum(retention_hours=168, full=True) with a genuine pre-commit
    guard: the dry-run file list is checked for overlap with the table's
    CURRENTLY ACTIVE files before the real delete runs. A vacuum that would
    delete a live file is a data-loss bug, and this check catches it before
    a single object is removed -- not after, in a later `verify` pass.

    m3: re-runs assert_endpoint_matches_target() immediately before the
    real (non-dry-run) vacuum call -- the destructive stage AC9 names
    explicitly ("before ANY destructive stage (vacuum in particular)") --
    rather than relying on the one call made earlier in run_maintenance()'s
    per-table loop.

    M2 (removed_count honesty): delta-rs's full-mode vacuum re-issues a
    DELETE for every expired tombstone AND every untracked-but-listed path
    -- and S3 DELETE on an already-missing key returns 204, so delta-rs
    counts a re-delete of a file some EARLIER maintenance run (or a prior
    compaction) already physically removed as "removed" too. That is not a
    lie about what delta-rs did, but it IS a lie about what this run
    reclaimed if the raw count is read as "orphan bytes freed this run" --
    exactly how the manifest presented it. This function now snapshots
    which candidate paths PHYSICALLY EXIST in S3 immediately before the
    real vacuum call (one list_objects_v2 pagination, not a per-file HEAD)
    so the report can separate genuine reclaim from phantom re-deletes.

    `s3_client` is an OPTIONAL injected collaborator. n10 flags that
    constructing one's own collaborator on `None` is normally a smell; it is
    kept deliberately, and the trade-off is stated rather than hidden.
    run_maintenance() ALWAYS threads its single client through (one client
    for all 19 tables, not 19 clients), which is the production path. The
    `None` branch exists for the two direct-call cases -- the CLI/ad-hoc
    single-table invocation, and the M3 pre-commit-guard unit tests, which
    pass a dummy `object()` precisely to assert the guard aborts BEFORE the
    client is ever used. Making the parameter required would force every
    such caller to build a real boto3 client just to reach a code path that
    must not touch S3. The cost of the default is that this function has two
    shapes; the benefit is that the guard tests can stay infra-free.
    """
    assert_endpoint_matches_target(config, expected_target)
    assert_retention_guard(retention_hours, full)
    if s3_client is None:
        s3_client = build_s3_client(config)

    dt = open_delta_table(config, table)
    active_paths = set(pa.table(dt.get_add_actions(flatten=True)).column("path").to_pylist())
    dry_run_files = dt.vacuum(retention_hours=retention_hours, dry_run=True, full=full)
    overlap = active_paths.intersection(dry_run_files)
    if overlap:
        raise PreCommitGuardError(
            f"{table}: vacuum dry-run would remove {len(overlap)} file(s) "
            "that are still ACTIVE in the current Delta snapshot -- "
            f"refusing to run the real vacuum. Sample: {sorted(overlap)[:5]}"
        )

    # M2: snapshot physical existence of every candidate BEFORE the real
    # delete runs, so "removed" can be split into genuine reclaim vs
    # phantom re-delete. Taken right before the real call (not earlier) to
    # minimise the window in which delta-rs's own dry-run listing could go
    # stale relative to this snapshot.
    physical_paths_before = list_physical_parquet_paths(s3_client, config, table)
    candidates = set(dry_run_files)
    genuinely_present_before = candidates & physical_paths_before
    phantom_candidates = candidates - physical_paths_before

    rows_before = row_count_via_add_actions(dt)
    removed = dt.vacuum(
        retention_hours=retention_hours,
        dry_run=False,
        full=full,
        post_commithook_properties=writer_post_commit_properties(),
    )
    dt2 = open_delta_table(config, table)
    rows_after = row_count_via_add_actions(dt2)
    if rows_after != rows_before:
        raise PreCommitGuardError(
            f"{table}: row count changed across vacuum "
            f"{rows_before:,} -> {rows_after:,} even though the pre-commit "
            "disjointness check passed -- vacuum should never change row "
            "count. Investigate immediately; no automatic recovery "
            "attempted (vacuum deletes are not restorable via time travel "
            "once the physical files are gone)."
        )
    removed_set = set(removed)
    physically_removed_count = len(removed_set & genuinely_present_before)
    phantom_redelete_count = len(removed_set & phantom_candidates)
    return {
        "status": "vacuumed",
        "retention_hours": retention_hours,
        "full": full,
        # Raw delta-rs count, kept for backward compatibility -- this is
        # candidates re-DELETEd, NOT files physically reclaimed. Read
        # physically_removed_count for actual orphan-bytes-freed telemetry.
        "removed_count": len(removed),
        "physically_removed_count": physically_removed_count,
        "phantom_redelete_count": phantom_redelete_count,
        "rows_before": rows_before,
        "rows_after": rows_after,
        "dry_run_precommit_overlap": len(overlap),
    }


def _assert_quiet_minutes_allowed_for_target(target: str, quiet_minutes: int) -> None:
    """m5: `--quiet-minutes` was a documented convenience only on the removed
    MinIO target (a controlled, single-operator local demo); no other label
    is a real target now, so any override is refused on OVH. On OVH,
    AC11 makes assert_no_rebuild_in_flight correctness-critical
    (AWS_S3_ALLOW_UNSAFE_RENAME is set and no DynamoDB LockClient is
    configured), so no override away from WRITER_QUIET_PERIOD_MINUTES is
    permitted there at all -- not narrowed, not widened.

    m6 (round 4), so this docstring does not overstate what it protects: that
    guard is a start-of-run check of committed writes, not a lease, so keeping
    the window at its full 30 minutes on OVH does not make it see a build that
    has not committed yet, or a writer that starts after the check. The DAG
    runs are kept apart separately, at the Airflow layer (the maintenance task
    and the silver window tasks share the pool `lake_runs`, see
    assert_no_rebuild_in_flight's SCOPE paragraph above) -- a lake run started
    by hand and an ad-hoc CLI invocation bypass that, and only this guard is
    left for them."""
    if target == "ovh" and quiet_minutes != WRITER_QUIET_PERIOD_MINUTES:
        raise QuietPeriodGuardError(
            f"quiet_minutes override ({quiet_minutes}) is not permitted for "
            "target=ovh -- assert_no_rebuild_in_flight is correctness-"
            "critical there (AC11: AWS_S3_ALLOW_UNSAFE_RENAME removes "
            "delta-rs's own rejection of a concurrent writer). Only the "
            f"default ({WRITER_QUIET_PERIOD_MINUTES} min) is allowed."
        )


def cmd_guard_check(
    config: DeltaLakeConfig,
    target: str,
    tables: list[str],
    quiet_minutes: int = WRITER_QUIET_PERIOD_MINUTES,
) -> dict:
    """Resolve + guard only, no writes. Used as a pre-flight check and to
    demonstrate the guards refusing to run (negative control).

    `quiet_minutes` is an operational knob (like bronze's own
    writer_quiet_period_minutes param) -- NOT a way to weaken the guard.
    The production DAG schedule (see SILVER_MAINTENANCE_RUNBOOK.md, AC3)
    already runs comfortably clear of the default 30-minute window; a
    shorter value is only used for a controlled same-session demonstration
    where the exact rebuild-completion time is already known. m5: on the
    OVH backend this guard is correctness-critical (AC11), so no override
    is permitted at all there -- see _assert_quiet_minutes_allowed_for_target.
    """
    _assert_quiet_minutes_allowed_for_target(target, quiet_minutes)
    s3 = build_s3_client(config)
    last_commits = assert_no_rebuild_in_flight(s3, config, tables, quiet_minutes=quiet_minutes)
    retention_hours = retention_hours_from_manifest()
    assert_retention_guard(retention_hours, full=True)
    assert_endpoint_matches_target(config, target)
    logger.info(
        "GUARD CHECK PASSED: target=%s tables=%s retention_hours=%s (floor=%s)",
        target, len(tables), retention_hours, RETENTION_FLOOR_HOURS,
    )
    return {
        "target": target,
        "tables": tables,
        "retention_hours": retention_hours,
        # See run_maintenance()'s note: report the EFFECTIVE window, not the
        # module default, so a report can never claim a guard margin the run
        # did not actually apply.
        "writer_quiet_period_minutes": quiet_minutes,
        "writer_quiet_period_default_minutes": WRITER_QUIET_PERIOD_MINUTES,
        "last_delta_log_commits": last_commits,
    }


class MaintenanceFailedError(RuntimeError):
    """Raised by run_maintenance()/verify_maintenance() (library entry
    points) when one or more tables failed or a mismatch was found. Carries
    the full report dict so a caller (Airflow task or CLI) can inspect it
    without re-deriving anything. Deliberately a normal exception, not
    sys.exit -- library code must not call sys.exit (an Airflow task
    catching SystemExit is unreliable; see pipeline/dags/tasks
    ::silver_delta_maintenance_tasks.py, which relies on this)."""

    def __init__(self, message: str, report: dict) -> None:
        super().__init__(message)
        self.report = report


def run_maintenance(
    config: DeltaLakeConfig,
    target: str,
    tables: list[str],
    quiet_minutes: int = WRITER_QUIET_PERIOD_MINUTES,
) -> dict:
    """Library entry point (no sys.exit): guard-check, then compact+vacuum
    every table. Returns the full report dict on success; raises
    MaintenanceFailedError (report attached) if any table failed. See
    cmd_guard_check's docstring for what `quiet_minutes` is (and is not)
    for."""
    _assert_quiet_minutes_allowed_for_target(target, quiet_minutes)
    s3 = build_s3_client(config)
    last_commits = assert_no_rebuild_in_flight(s3, config, tables, quiet_minutes=quiet_minutes)
    retention_hours = retention_hours_from_manifest()
    assert_retention_guard(retention_hours, full=True)
    assert_endpoint_matches_target(config, target)
    log_cleanup = run_log_cleanup_stage(config, tables, expected_target=target)

    results: dict[str, dict] = {}
    for table in sorted(tables, key=lambda t: (t == "player_states", t)):
        # m9: open_delta_table + the config-drift check used to run OUTSIDE
        # this try block, so drift on any ONE table raised uncaught and
        # aborted the entire run -- including every table sorted after it.
        # player_states is deliberately sorted LAST (see the key= above), so
        # this previously meant one drifted table anywhere in the other 18
        # meant the 18.8 GiB player_states table was never maintained that
        # cycle. Now a per-table failure (drift or guard) is isolated to
        # that table's own result, and the loop continues.
        try:
            dt = open_delta_table(config, table)
            assert_live_configuration_matches_manifest(dt, table)
            compact_result = run_compaction_stage(config, table, expected_target=target)
            vacuum_result = run_vacuum_stage(
                config, table, retention_hours, full=True, expected_target=target, s3_client=s3
            )
            results[table] = {
                "status": "ok",
                "compaction": compact_result,
                "vacuum": vacuum_result,
            }
            # M2: report the HONEST reclaim number (physically_removed_count)
            # as the headline, with the raw delta-rs candidate count alongside
            # it -- not removed_count alone, which includes phantom re-deletes
            # of files already gone from a prior run. n5: library code (this
            # loop is shared by the CLI `run` stage and the Airflow task) uses
            # logging, matching pipeline/dags/tasks/silver_delta_maintenance_tasks.py.
            logger.info(
                "%-26s compact rows=%s vacuum reclaimed=%s files "
                "(candidates=%s phantom=%s)",
                table, f"{compact_result['rows_after']:,}",
                f"{vacuum_result['physically_removed_count']:,}",
                f"{vacuum_result['removed_count']:,}",
                f"{vacuum_result['phantom_redelete_count']:,}",
            )
        # n9, the residual this narrow tuple deliberately leaves: it isolates
        # the three failure classes this loop can meaningfully continue past.
        # An error from a LOWER layer -- botocore (S3 5xx/throttling) or
        # pyarrow inside row_count_via_add_actions -- still propagates and
        # aborts the whole run, so a transient S3 fault on an early table can
        # still cost that cycle's player_states maintenance (sorted last).
        # Recorded, not "fixed", on purpose: broadening this to `except
        # Exception` would swallow genuinely unknown faults into a per-table
        # "failed" string and let the loop keep issuing destructive calls in a
        # state nobody has reasoned about -- for a job that VACUUMS that is
        # the worse failure mode. Airflow's retry budget (retries: 6) is the
        # intended recovery for the transient case, and a whole-run abort is
        # visible as a task failure rather than hidden in a report field.
        except (PreCommitGuardError, DeltaError, ConfigurationDriftError) as exc:
            results[table] = {"status": "failed", "error": str(exc)}
            logger.error("%-26s FAILED: %s", table, exc)

    failed = [t for t, r in results.items() if r["status"] == "failed"]
    report = {
        "executed_at": _now_iso(),
        "target": target,
        "retention_hours": retention_hours,
        "retention_floor_hours": RETENTION_FLOOR_HOURS,
        # Round-3 honesty fix. This field used to be hardcoded to the module
        # constant WRITER_QUIET_PERIOD_MINUTES, so a run invoked with
        # `--quiet-minutes 5` still WROTE "writer_quiet_period_minutes": 30
        # into its own manifest -- a report that overstated the safety margin
        # actually applied. Caught by arithmetic on a real artifact: the
        # 2026-07-25T11:39:41Z manifest recorded 30 while its own
        # last_delta_log_commits_at_start showed a commit at 11:34:12, which a
        # 30-minute window could not have admitted. Report the EFFECTIVE
        # window, and the default alongside it so a narrowed run is visible as
        # a narrowed run.
        "writer_quiet_period_minutes": quiet_minutes,
        "writer_quiet_period_default_minutes": WRITER_QUIET_PERIOD_MINUTES,
        "writer_quiet_period_min_minutes": MIN_QUIET_MINUTES,
        "last_delta_log_commits_at_start": last_commits,
        "log_cleanup": log_cleanup,
        "tables": results,
        "failed_tables": failed,
    }
    if failed:
        raise MaintenanceFailedError(f"maintenance failed for: {failed}", report)
    return report


def verify_maintenance(config: DeltaLakeConfig, target: str, tables: list[str]) -> dict:
    """Library entry point (no sys.exit): row-count + config parity vs the
    baseline oracle. Returns the report dict on success; raises
    MaintenanceFailedError (report attached) on any mismatch."""
    if not VACUUM_ORPHANS_BASELINE.exists():
        raise MaintenanceFailedError(
            f"no baseline at {VACUUM_ORPHANS_BASELINE}", report={}
        )
    baseline = json.loads(VACUUM_ORPHANS_BASELINE.read_text(encoding="utf-8"))

    con = build_duckdb_connection(config)
    row_mismatches: list[str] = []
    config_mismatches: list[str] = []
    results: dict[str, dict] = {}
    for table in sorted(tables):
        dt = open_delta_table(config, table)
        row_count = row_count_via_duckdb(con, config, table)
        base_rows = baseline["tables"][table]["row_count"]
        rows_ok = row_count == base_rows
        if not rows_ok:
            row_mismatches.append(table)
        try:
            assert_live_configuration_matches_manifest(dt, table)
            config_ok = True
        except ConfigurationDriftError:
            config_ok = False
            config_mismatches.append(table)
        results[table] = {
            "row_count": row_count,
            "baseline_row_count": base_rows,
            "row_count_matches_baseline": rows_ok,
            "configuration_matches_manifest": config_ok,
        }
        logger.info(
            "%-26s rows=%s baseline=%s rows_ok=%s config_ok=%s",
            table, f"{row_count:,}", f"{base_rows:,}", rows_ok, config_ok,
        )

    report = {
        "verified_at": _now_iso(),
        "target": target,
        "baseline_manifest": str(VACUUM_ORPHANS_BASELINE),
        "tables": results,
        "row_count_mismatches": row_mismatches,
        "configuration_mismatches": config_mismatches,
    }
    if row_mismatches or config_mismatches:
        raise MaintenanceFailedError(
            f"mismatches rows={row_mismatches} config={config_mismatches}", report
        )
    return report


def cmd_run(
    config: DeltaLakeConfig,
    target: str,
    tables: list[str],
    quiet_minutes: int = WRITER_QUIET_PERIOD_MINUTES,
) -> None:
    """CLI stage wrapper: calls the library entry point and translates a
    MaintenanceFailedError into a written manifest + sys.exit(1)."""
    try:
        report = run_maintenance(config, target, tables, quiet_minutes=quiet_minutes)
    except MaintenanceFailedError as exc:
        path = _write_json("maintenance_run_result.json", exc.report)
        print(f"run result written to {path}")
        print(f"MAINTENANCE FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
    path = _write_json("maintenance_run_result.json", report)
    print(f"run result written to {path}")


def cmd_verify(config: DeltaLakeConfig, target: str, tables: list[str]) -> None:
    """CLI stage wrapper: calls the library entry point and translates a
    MaintenanceFailedError into a written manifest + sys.exit."""
    try:
        report = verify_maintenance(config, target, tables)
    except MaintenanceFailedError as exc:
        if exc.report:
            path = _write_json("maintenance_verify_result.json", exc.report)
            print(f"verify result written to {path}")
        print(f"VERIFY FAILED: {exc}", file=sys.stderr)
        sys.exit(1 if exc.report else 2)
        return
    path = _write_json("maintenance_verify_result.json", report)
    print(f"verify result written to {path}")


def main() -> None:
    # Without this, every logger call on the bare CLI path (incl. AC9's
    # target/bucket/endpoint confirmation) was silently dropped by Python's
    # logging.lastResort handler. See SILVER_MAINTENANCE_RUNBOOK.md, "The
    # bare CLI silently dropped its own logging".
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s", stream=sys.stderr)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["guard-check", "run", "verify"])
    parser.add_argument(
        "--target",
        choices=["ovh"],
        default=None,
        help="Storage backend. Falls back to CS2_DELTA_TARGET if omitted "
        "(AC7: no other default -- both fail closed if neither is set).",
    )
    parser.add_argument("--tables", nargs="*", default=None)
    parser.add_argument(
        "--quiet-minutes",
        type=int,
        default=WRITER_QUIET_PERIOD_MINUTES,
        help="Writer-quiet-period window for the in-flight-rebuild guard "
        "(AC4). Operational knob, mirroring bronze's own "
        "writer_quiet_period_minutes param -- NOT a way to weaken the "
        "guard; the production DAG schedule already runs clear of the "
        f"default ({WRITER_QUIET_PERIOD_MINUTES} min). Ignored by `verify`.",
    )
    args = parser.parse_args()

    # Derived independently of resolve_delta_config()'s own internals (not
    # read back off the returned config object) so assert_endpoint_matches_target
    # below is a genuine cross-check of "what the operator asked for" against
    # "what actually got resolved", not a tautology against itself. Shared
    # with the Airflow task path (m4) via resolve_requested_target_label().
    requested_target = resolve_requested_target_label(args.target)

    try:
        config = resolve_delta_config(args.target)
    except DeltaTargetError as exc:
        print(f"REFUSING TO START: {exc}", file=sys.stderr)
        sys.exit(2)

    target = requested_target
    if args.tables:
        tables = args.tables
    else:
        s3 = build_s3_client(config)
        tables = list_silver_tables(s3, config)

    if args.stage == "guard-check":
        cmd_guard_check(config, target, tables, quiet_minutes=args.quiet_minutes)
    elif args.stage == "run":
        cmd_run(config, target, tables, quiet_minutes=args.quiet_minutes)
    else:
        cmd_verify(config, target, tables)


if __name__ == "__main__":
    main()
