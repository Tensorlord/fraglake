"""The cs2_gold_v2_pipeline DAG as Airflow loads it: Asset schedule, Params, pool, Asset outlet.

Expected: scheduled on the Asset
``lake://silver/windows``; ``lake_runs start gold --write-live warehouse/gold_v2 --silver live``
for the same windows; manual runs keep a window Param; emits ``lake://gold_v2/windows``. What the
tasks do with a run of ``lake_runs`` (targets, windows of the triggering events) is tested in
test_lake_run_tasks.py.

Loads the DAG file with an in-process DagBag: needs a real Airflow (TESTING.md job 9, its own
pytest run); without ``airflow.sdk`` the module is skipped (TESTING.md job 3).
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

PIPELINE_DIR = Path(__file__).resolve().parents[2]
DAGS_DIR = PIPELINE_DIR / "dags"
DAG_PATH = DAGS_DIR / "cs2_gold_v2_pipeline.py"


@pytest.fixture(scope="module")
def dag():
    from airflow.models import DagBag

    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(DAGS_DIR))
        bag = DagBag(dag_folder=str(DAG_PATH), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["cs2_gold_v2_pipeline"]


def _callbacks(value) -> list:
    return value if isinstance(value, list) else [value]


def test_scheduled_on_the_silver_windows_asset_one_run_at_a_time(dag):
    assert type(dag.timetable).__name__ == "AssetTriggeredTimetable"
    assert [asset.uri for _, asset in dag.timetable.asset_condition.iter_assets()] == ["lake://silver/windows"]
    assert dag.max_active_runs == 1


def test_params_are_the_manual_window_and_the_scratch_target(dag):
    assert dict(dag.params) == {
        "start_date": "",
        "end_date": "",
        "scratch": "",
        "silver": "live",
        "test_each_window": False,
    }


def test_one_gold_lake_run_in_the_lake_runs_pool_with_a_bounded_poll_and_retries(dag):
    build = dag.get_task("build_gold")

    assert build.upstream_task_ids == {"resolve_windows"}
    assert build.pool == "lake_runs"
    assert build.execution_timeout is not None and build.execution_timeout > timedelta(minutes=5)
    # A gold Asset event while a manual lake run is active: the start is refused and retried.
    assert build.retries >= 1
    assert build.retry_delay >= timedelta(minutes=5)


def test_only_the_publish_task_emits_the_gold_v2_windows_asset(dag):
    outlets = {task.task_id: [asset.uri for asset in task.outlets] for task in dag.tasks}

    assert outlets == {
        "resolve_windows": [],
        "build_gold": [],
        "publish_gold_v2_windows": ["lake://gold_v2/windows"],
    }
    assert dag.get_task("publish_gold_v2_windows").upstream_task_ids == {"build_gold"}


def test_task_and_run_failures_alert_slack(dag):
    from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure

    assert notify_dag_failure in _callbacks(dag.on_failure_callback)
    for task in dag.tasks:
        assert notify_task_failure in _callbacks(task.on_failure_callback), task.task_id
