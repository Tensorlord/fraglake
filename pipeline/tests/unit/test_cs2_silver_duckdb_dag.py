"""The cs2_silver_duckdb DAG as Airflow loads it: schedule, Params, pool, retries, Asset outlet.

Expected: daily at 03:00 UTC, one run at a
time, pool ``lake_runs``; Params ``start_date``, ``end_date``, ``backfill``, ``window_days``
(default 7) and ``scratch``, no image, memory or network Param; a refused start is retried with a
delay; on success the Asset ``lake://silver/windows`` is emitted. What the tasks do with a run of
``lake_runs`` is tested in test_lake_run_tasks.py.

Loads the DAG file with an in-process DagBag: needs a real Airflow (TESTING.md job 9, its own
pytest run); without ``airflow.sdk`` the module is skipped.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

PIPELINE_DIR = Path(__file__).resolve().parents[2]
DAGS_DIR = PIPELINE_DIR / "dags"
DAG_PATH = DAGS_DIR / "cs2_silver_duckdb.py"


@pytest.fixture(scope="module")
def dag():
    from airflow.models import DagBag

    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(DAGS_DIR))
        bag = DagBag(dag_folder=str(DAG_PATH), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["cs2_silver_duckdb"]


def _callbacks(value) -> list:
    return value if isinstance(value, list) else [value]


def test_runs_daily_at_three_utc_one_run_at_a_time(dag):
    assert type(dag.timetable).__name__ == "CronTriggerTimetable"
    assert dag.timetable.summary == "0 3 * * *"
    assert str(dag.timezone) == "UTC"
    assert dag.max_active_runs == 1
    assert dag.catchup is False


def test_params_are_the_dates_backfill_window_days_and_scratch(dag):
    assert dict(dag.params) == {
        "start_date": "",
        "end_date": "",
        "backfill": False,
        "window_days": 7,
        "scratch": "",
    }


def test_select_then_one_window_at_a_time_then_publish(dag):
    select, build, publish = (dag.get_task(t) for t in ("select_windows", "build_window", "publish_silver_windows"))

    assert build.upstream_task_ids == {"select_windows"}
    assert publish.upstream_task_ids == {"select_windows", "build_window"}
    assert type(build).__name__ == "DecoratedMappedOperator"
    assert build.max_active_tis_per_dagrun == 1
    assert select.downstream_task_ids == {"build_window", "publish_silver_windows"}


def test_every_lake_run_task_takes_the_lake_runs_pool_with_a_bounded_poll_and_retries(dag):
    for task_id in ("select_windows", "build_window"):
        task = dag.get_task(task_id)
        assert task.pool == "lake_runs", task_id
        assert task.execution_timeout is not None and task.execution_timeout > timedelta(minutes=5), task_id
        # A refused start (another lake run active) is retried after a delay.
        assert task.retries >= 1, task_id
        assert task.retry_delay >= timedelta(minutes=5), task_id


def test_only_the_publish_task_emits_the_silver_windows_asset(dag):
    outlets = {task.task_id: [asset.uri for asset in task.outlets] for task in dag.tasks}

    assert outlets == {
        "select_windows": [],
        "build_window": [],
        "publish_silver_windows": ["lake://silver/windows"],
    }


def test_task_and_run_failures_alert_slack(dag):
    from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure

    assert notify_dag_failure in _callbacks(dag.on_failure_callback)
    for task in dag.tasks:
        assert notify_task_failure in _callbacks(task.on_failure_callback), task.task_id
