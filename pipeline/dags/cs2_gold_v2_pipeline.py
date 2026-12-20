"""
CS2 gold_v2 pipeline DAG: gold_v2 from silver through ``lake_runs``.

Runbook:
silver/RUNBOOK_windowed_silver_gold_rebuild.md. The DAG starts no
container itself: ``build_gold`` runs ``lake_runs start gold`` of the
delivered release (tasks/lake_run_tasks.py), which runs the v2 driver
(``gold/scripts/rebuild_gold_v2_dbt_weekly.py``, selector ``+tag:gold_v2``,
one dbt thread) per window in the commit-pinned gold image. Legacy gold is
frozen: ``lake_runs`` keeps its prefix under scratch.

Schedule: the Asset ``lake://silver/windows``, emitted by
``cs2_silver_duckdb`` after live silver windows were built. Such a run builds
the windows of every triggering event in one lake run:
``lake_runs start gold --write-live warehouse/gold_v2 --silver live --window
FROM:TO ...``. A manual run builds its window Params (``start_date`` to
``end_date``; yesterday UTC when blank).

Targets: live gold_v2 only without the ``scratch`` Param and only from live
silver. With ``scratch`` set the run writes scratch/lake-runs/NAME/gold_v2
from the silver named by ``silver`` (``live`` or ``scratch:NAME``).

On success ``publish_gold_v2_windows`` emits ``lake://gold_v2/windows``, which
schedules the silver and bronze Delta maintenance DAGs; a scratch run emits
nothing. A start refused because another lake run is active (a manual run,
for example) is retried after ``retry_delay``; a run that ends failed fails
the task without retry, naming the run id and log directory.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.exceptions import AirflowSkipException
from airflow.sdk import Param, dag, get_current_context, task

from tasks.lake_run_tasks import (
    GOLD_V2_WINDOWS,
    LAKE_RUNS_POOL,
    SILVER_WINDOWS,
    LakeRuns,
    gold_args,
    poll_budget,
    publish_windows,
    resolve_gold_windows,
)
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure

# A refused start waits for the run that holds the host: 8 retries x 15 min = 2 h.
REFUSED_RETRIES = 8
REFUSED_RETRY_DELAY = timedelta(minutes=15)
# All windows of the triggering events in one run.
GOLD_TIMEOUT = timedelta(hours=8)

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
    dag_id="cs2_gold_v2_pipeline",
    description=(
        "gold_v2 from silver through lake_runs, for the windows of "
        "lake://silver/windows (or the window Params of a manual run); "
        "emits lake://gold_v2/windows."
    ),
    schedule=[SILVER_WINDOWS],
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["cs2", "gold_v2", "dbt", "lake_runs"],
    default_args=DEFAULT_ARGS,
    on_failure_callback=notify_dag_failure,
    params={
        "start_date": Param(
            "",
            type="string",
            description="Manual runs: window start YYYY-MM-DD (blank: yesterday UTC).",
        ),
        "end_date": Param(
            "",
            type="string",
            description="Manual runs: window end YYYY-MM-DD (blank: yesterday UTC).",
        ),
        "scratch": Param(
            "",
            type="string",
            description=(
                "Scratch name: write scratch/lake-runs/NAME/gold_v2 instead of "
                "live gold_v2. A scratch run emits no lake://gold_v2/windows event."
            ),
        ),
        "silver": Param(
            "live",
            type="string",
            description=(
                "Silver to read: live, or scratch:NAME (only with scratch set)."
            ),
        ),
        "test_each_window": Param(
            False,
            type="boolean",
            description="Run the dbt tests of each window (lake_runs --test).",
        ),
    },
)
def cs2_gold_v2_pipeline():
    @task(retries=0)
    def resolve_windows() -> list[list[str]]:
        context = get_current_context()
        return resolve_gold_windows(
            context["params"],
            context["triggering_asset_events"],
            today=pendulum.now("UTC").date(),
        )

    @task(pool=LAKE_RUNS_POOL, execution_timeout=GOLD_TIMEOUT)
    def build_gold(windows: list[list[str]]) -> list[list[str]]:
        if not windows:
            raise AirflowSkipException("the triggering events carry no window")
        context = get_current_context()
        args = gold_args(windows, context["params"])
        LakeRuns.from_release().run(args, timeout=poll_budget(context["task"].execution_timeout))
        return windows

    @task(outlets=[GOLD_V2_WINDOWS], retries=0)
    def publish_gold_v2_windows(windows: list[list[str]]) -> list[list[str]]:
        context = get_current_context()
        return publish_windows(
            GOLD_V2_WINDOWS, windows, context["params"]["scratch"], context["outlet_events"]
        )

    publish_gold_v2_windows(build_gold(resolve_windows()))


cs2_gold_v2_pipeline()
