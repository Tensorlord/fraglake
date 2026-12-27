"""
CS2 silver Delta maintenance DAG.

Generalises the proven bronze maintenance job
(cs2_bronze_v2_delta_maintenance.py: compaction + vacuum + retention guards)
to every silver table. All guard/compact/vacuum logic lives in
silver.maintenance.silver_delta_maintenance -- see
silver/maintenance/SILVER_MAINTENANCE_RUNBOOK.md for the full design
writeup (AC3 schedule justification, AC4 guards, AC7-AC11 backend
selection).

AC1, stated precisely (n5 -- an earlier version of this docstring and of the
`description=` below said the job runs "off the checked-in property manifest
... instead of a hardcoded table list", which conflated two different
sources): there are TWO inputs and neither is a hardcoded table list.
  * The TABLE SET is discovered at run time from S3 by
    silver.maintenance.delta_ops.list_silver_tables (every prefix under
    s3://<bucket>/silver/ that is a Delta table). The manifest contains no
    table list, so it could not supply this.
  * The PROPERTIES (delta.targetFileSize, delta.deletedFileRetentionDuration
    -> the 168h retention horizon) come from the checked-in manifest
    silver/pipeline/delta_table_properties.yaml, the same one the table-properties
    and compaction scripts use, rather than from a fourth hardcoded "168" literal.
AC1's intent ("not a hardcoded table list") is met by the discovery half.

Schedule: the Asset lake://gold_v2/windows, emitted after live gold_v2 windows
were built: by cs2_silver_duckdb (at 03:00 UTC, silver incremental and gold_v2
of the same windows) or by a gold-only run of cs2_gold_v2_pipeline. Daily cadence
(accepting partial reclaim each cycle, with a bounded steady-state orphan
level -- NOT literal zero orphan-byte flatness, which the 168h retention floor
makes structurally unreachable on any same-session cadence) is justified in
the runbook. The writer task takes every slot of the pool `lake_runs`, the pool of
every lake run task, so it never runs beside a silver window task (the pool
does not cover a lake run started by hand, or one that outlives its task). The
number of slots is the host configuration's `max_concurrent_runs`, read when
this file is parsed; without a readable host configuration the DAG does not
import. Slack alerts on task and DAG run failure.

Every table in scope first gets its expired Delta log files deleted (the writers' commits
delete none); a failure is reported per table and does not fail the run.

Guards (AC4): silver.maintenance.silver_delta_maintenance::run_maintenance
refuses to run after a silver commit within the quiet period
(assert_no_rebuild_in_flight), never runs vacuum below
RETENTION_FLOOR_HOURS=168 or with full=False (assert_retention_guard), and
asserts the resolved endpoint matches the configured backend target before
any destructive stage (assert_endpoint_matches_target, AC9).

Backend (AC7-AC9): CS2_DELTA_TARGET (env, set by the Airflow deployment)
selects the target (`ovh` is the only one; the MinIO target was removed with
the shared lake-access primitives); a `target` DAG param/conf can
override it per run. There is no default inside the job itself -- an
unset/unrecognised value fails the run closed.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag

try:
    from airflow.models.param import Param
except Exception:  # pragma: no cover - compatibility fallback
    Param = None  # type: ignore

from tasks.lake_run_tasks import GOLD_V2_WINDOWS, host_max_concurrent_runs
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure
from tasks.silver_delta_maintenance_tasks import (
    build_silver_maintenance_plan,
    publish_silver_maintenance_report,
    run_silver_maintenance,
)

# m6 fix: retries*retry_delay must comfortably outlast WRITER_QUIET_PERIOD_MINUTES
# (30 min, silver_delta_maintenance.py) -- a RebuildInFlightError caused by a
# late/slow silver write must not exhaust the retry budget before the
# writer goes quiet. Observed live: scheduled cs2_silver_duckdb runs have
# started well after their nominal slot (e.g. logical_date 22:00 UTC actually
# starting >05:00 UTC on a backlogged scheduler) -- a same-day collision is not
# hypothetical. 6 retries * 10 min = 60 min of retry budget, 2x the guard
# window, so a collision is retried through rather than losing that day's
# maintenance entirely.
#
# n8, the accepted cost of putting `retries` on DEFAULT_ARGS rather than
# scoping it to the failed table: retries are per TASK INSTANCE, and
# run_silver_maintenance is ONE task covering all 19 tables. So a
# MaintenanceFailedError for a single table re-runs guard-check + compaction
# + vacuum for ALL 19, up to 7 attempts. That is safe (every stage is
# idempotent: optimize.compact() no-ops when there is nothing to bin-pack,
# and vacuum re-lists rather than re-deleting state it depends on) but it
# costs up to 7x the S3 listing / dry-run traffic of one cycle. Accepted
# here because the failure this budget exists for -- RebuildInFlightError --
# is inherently whole-run, not per-table: the guard runs once at the top of
# run_maintenance() and aborts before any table is touched, so there is no
# per-table subset to retry. Per-table retry would need the loop fanned out
# into 19 mapped task instances, which changes the DAG's shape and its XCom
# volume; out of scope for this task. On OVH the listing cost is billable
# API calls rather than local I/O, so revisit it there (see the runbook's
# AC11 note).
DEFAULT_ARGS = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 6,
    "retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": notify_task_failure,
}


@dag(
    dag_id="cs2_silver_delta_maintenance",
    description=(
        "Recurring silver Delta maintenance (compaction + vacuum with "
        "in-flight-rebuild + retention-floor + backend-endpoint guards) "
        "-- generalises cs2_bronze_v2_delta_maintenance to every silver "
        "table. Tables are discovered from S3 at run time (never a "
        "hardcoded list); retention/file-size properties come from the "
        "checked-in delta_table_properties.yaml manifest."
    ),
    schedule=[GOLD_V2_WINDOWS],
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["cs2", "silver", "delta", "maintenance", "compaction", "vacuum"],
    default_args=DEFAULT_ARGS,
    on_failure_callback=notify_dag_failure,
    params=(
        {
            "target": Param(
                "",
                type="string",
                description=(
                    "ovh. Blank defers to the CS2_DELTA_TARGET "
                    "environment variable -- both fail the run closed if "
                    "neither is a recognised value (AC7)."
                ),
            )
            if Param
            else "",
            "tables": Param(
                [],
                type="array",
                description=(
                    "Table scope override. Empty (default) discovers "
                    "every silver table dynamically -- never a hardcoded "
                    "list (AC1)."
                ),
            )
            if Param
            else [],
            "dry_run": Param(
                False,
                type="boolean",
                description="guard-check only -- resolve + guard, no writes",
            )
            if Param
            else False,
        }
    ),
)
def cs2_silver_delta_maintenance_pipeline():
    plan = build_silver_maintenance_plan()
    # All slots of the pool lake_runs: no silver window task runs beside the maintenance.
    report = run_silver_maintenance.override(pool_slots=host_max_concurrent_runs())(plan)
    publish_silver_maintenance_report(report)


cs2_silver_delta_maintenance_pipeline()
