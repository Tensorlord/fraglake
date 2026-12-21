"""
Airflow DAG: cs2_silver_duckdb

Builds CS2 silver from bronze, and gold_v2 of the same windows from it, through
``lake_runs`` on the batch host
(runbook silver/RUNBOOK_windowed_silver_gold_rebuild.md). The DAG starts no
container itself: every run is a ``lake_runs`` run of the delivered release,
with its lock, commit-pinned image, memory cap and secret files
(tasks/lake_run_tasks.py).

Schedule: daily at 03:00 UTC, one DAG run at a time.

1. ``select_windows``: without dates, a select run (``lake_runs start select
   --mode incremental --silver live``) chooses the dates with new bronze data;
   with ``backfill`` the selection also takes every bronze date silver lacks,
   limited by ``start_date`` and ``end_date`` when both are set. Both dates
   without ``backfill``: exactly that range, no select run. The chosen ranges
   are cut into windows of ``window_days`` days.
2. ``build_window`` (one mapped task per window, up to the host configuration's
   ``max_concurrent_runs`` at once; a finished window frees its place for the
   next): ``lake_runs start silver-gold --write-live silver --write-live-gold
   warehouse/gold_v2 --window FROM:TO``, or ``--scratch NAME`` instead of the
   live targets when the ``scratch`` Param is set; the task polls its run until
   it ends. One run builds silver and then gold_v2 of its window, gold reading
   the silver the run kept on local disk; a failed gold fails the task, and
   running the window again rebuilds both.
3. ``publish_lake_windows``: emits the Assets ``lake://silver/windows`` and
   ``lake://gold_v2/windows`` with the built windows in their extra; the latter
   schedules the silver and bronze Delta maintenance DAGs. No event for a
   scratch run or when the selection found nothing (the task is skipped; the
   DAG run succeeds).

A start refused because of an active lake run is retried after
``retry_delay`` until the retries end; a run that ends failed fails its task
without retry, naming the run id and log directory. The pool ``lake_runs`` has
``max_concurrent_runs`` slots: a window task takes one, ``select_windows`` takes
all of them. That number is read from the host configuration when this file is
parsed; without a readable one the DAG does not import. Image, memory and
network come from the host configuration (the file CS_PLATFORM_HOST_CONFIG
names), not from Params.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

from tasks.lake_run_tasks import (
    GOLD_V2_WINDOWS,
    LAKE_RUNS_POOL,
    SILVER_WINDOWS,
    LakeRuns,
    host_max_concurrent_runs,
    poll_budget,
    publish_windows,
    resolve_silver_windows,
    silver_gold_window_args,
)
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure

# A refused start waits for the run that holds the host: 8 retries x 15 min = 2 h.
REFUSED_RETRIES = 8
REFUSED_RETRY_DELAY = timedelta(minutes=15)
SELECT_TIMEOUT = timedelta(hours=1)
# Silver and gold of one window; silver of the largest measured month window alone takes about 2 h.
WINDOW_TIMEOUT = timedelta(hours=8)
# Slots of the pool lake_runs: window tasks that run at once, and all slots for a task that runs alone.
LAKE_RUNS_SLOTS = host_max_concurrent_runs()

DEFAULT_ARGS = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": REFUSED_RETRIES,
    "retry_delay": REFUSED_RETRY_DELAY,
    "on_failure_callback": notify_task_failure,
}


@dag(
    dag_id="cs2_silver_duckdb",
    description=(
        "Silver from bronze and gold_v2 from it through lake_runs: select the "
        "dates, build the windows, emit lake://silver/windows and "
        "lake://gold_v2/windows."
    ),
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["cs2", "silver", "duckdb", "lake_runs"],
    default_args=DEFAULT_ARGS,
    on_failure_callback=notify_dag_failure,
    params={
        "start_date": Param(
            "",
            type="string",
            description=(
                "YYYY-MM-DD. With end_date and without backfill: build exactly "
                "that range. With backfill: lower limit of the selection."
            ),
        ),
        "end_date": Param(
            "",
            type="string",
            description=(
                "YYYY-MM-DD. With start_date and without backfill: build exactly "
                "that range. With backfill: upper limit of the selection."
            ),
        ),
        "backfill": Param(
            False,
            type="boolean",
            description=(
                "Select every bronze date silver is missing or has out of date, "
                "limited by start_date and end_date when both are set."
            ),
        ),
        "window_days": Param(7, type="integer", minimum=1, description="Days per silver window."),
        "scratch": Param(
            "",
            type="string",
            description=(
                "Scratch name: write scratch/lake-runs/NAME/silver and .../gold_v2 "
                "instead of live silver and gold_v2. A scratch run emits no asset event."
            ),
        ),
    },
)
def cs2_silver_duckdb():
    @task(pool=LAKE_RUNS_POOL, pool_slots=LAKE_RUNS_SLOTS, execution_timeout=SELECT_TIMEOUT)
    def select_windows() -> list[list[str]]:
        context = get_current_context()
        return resolve_silver_windows(
            LakeRuns.from_release(),
            context["params"],
            timeout=poll_budget(context["task"].execution_timeout),
        )

    @task(pool=LAKE_RUNS_POOL, execution_timeout=WINDOW_TIMEOUT, max_active_tis_per_dagrun=LAKE_RUNS_SLOTS)
    def build_window(window: list[str]) -> None:
        context = get_current_context()
        LakeRuns.from_release().run(
            silver_gold_window_args(window, context["params"]["scratch"]),
            timeout=poll_budget(context["task"].execution_timeout),
        )

    @task(outlets=[SILVER_WINDOWS, GOLD_V2_WINDOWS], retries=0)
    def publish_lake_windows(windows: list[list[str]]) -> list[list[str]]:
        context = get_current_context()
        for asset in (SILVER_WINDOWS, GOLD_V2_WINDOWS):
            publish_windows(asset, windows, context["params"]["scratch"], context["outlet_events"])
        return windows

    windows = select_windows()
    built = build_window.expand(window=windows)
    built >> publish_lake_windows(windows)


cs2_silver_duckdb()
