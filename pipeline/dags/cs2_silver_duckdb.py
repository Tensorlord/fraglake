"""
Airflow DAG: cs2_silver_duckdb

Builds CS2 silver from bronze through ``lake_runs`` on the batch host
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
2. ``build_window`` (one mapped task per window, in order, one at a time):
   ``lake_runs start silver --write-live silver --window FROM:TO``, or
   ``--scratch NAME`` instead of the live target when the ``scratch`` Param is
   set; polls the run until it ends.
3. ``publish_silver_windows``: emits the Asset ``lake://silver/windows`` with
   the built windows in its extra, which schedules ``cs2_gold_v2_pipeline``.
   No event for a scratch run or when the selection found nothing (the task
   is skipped; the DAG run succeeds).

A start refused because another lake run is active is retried after
``retry_delay`` until the retries end; a run that ends failed fails its task
without retry, naming the run id and log directory. Every lake run task
takes the 1-slot pool ``lake_runs``. Image, memory and network come from the
host configuration (the file CS_PLATFORM_HOST_CONFIG names), not from Params.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

from tasks.lake_run_tasks import (
    LAKE_RUNS_POOL,
    SILVER_WINDOWS,
    LakeRuns,
    poll_budget,
    publish_windows,
    resolve_silver_windows,
    silver_window_args,
)
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure

# A refused start waits for the run that holds the host: 8 retries x 15 min = 2 h.
REFUSED_RETRIES = 8
REFUSED_RETRY_DELAY = timedelta(minutes=15)
SELECT_TIMEOUT = timedelta(hours=1)
# One silver window; the largest measured month window takes about 2 h.
WINDOW_TIMEOUT = timedelta(hours=3)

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
        "Silver from bronze through lake_runs: select the dates, build one "
        "window at a time, emit lake://silver/windows for gold_v2."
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
                "Scratch name: write scratch/lake-runs/NAME/silver instead of live "
                "silver. A scratch run emits no lake://silver/windows event."
            ),
        ),
    },
)
def cs2_silver_duckdb():
    @task(pool=LAKE_RUNS_POOL, execution_timeout=SELECT_TIMEOUT)
    def select_windows() -> list[list[str]]:
        context = get_current_context()
        return resolve_silver_windows(
            LakeRuns.from_release(),
            context["params"],
            timeout=poll_budget(context["task"].execution_timeout),
        )

    @task(pool=LAKE_RUNS_POOL, execution_timeout=WINDOW_TIMEOUT, max_active_tis_per_dagrun=1)
    def build_window(window: list[str]) -> list[str]:
        context = get_current_context()
        args = silver_window_args(window, context["params"]["scratch"])
        LakeRuns.from_release().run(args, timeout=poll_budget(context["task"].execution_timeout))
        return window

    @task(outlets=[SILVER_WINDOWS], retries=0)
    def publish_silver_windows(windows: list[list[str]]) -> list[list[str]]:
        context = get_current_context()
        return publish_windows(
            SILVER_WINDOWS, windows, context["params"]["scratch"], context["outlet_events"]
        )

    windows = select_windows()
    built = build_window.expand(window=windows)
    built >> publish_silver_windows(windows)


cs2_silver_duckdb()
