"""The cs2_gold_v2_pipeline DAG as Airflow loads it: no schedule, Params, pool, Asset outlet.

Expected: a gold-only DAG with no schedule; ``lake_runs start gold --write-live warehouse/gold_v2
--silver live`` for the window Params, taking every slot of the pool ``lake_runs`` (the host's
``max_concurrent_runs``); emits ``lake://gold_v2/windows``. What the tasks do with a
run of ``lake_runs`` (targets, the window of the Params) is tested in test_lake_run_tasks.py.

Loads the DAG file with an in-process DagBag: needs a real Airflow (TESTING.md job 9, its own
pytest run); without ``airflow.sdk`` the module is skipped (TESTING.md job 3).
"""

from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

PIPELINE_DIR = Path(__file__).resolve().parents[2]
REPO_ROOT = PIPELINE_DIR.parent
DAGS_DIR = PIPELINE_DIR / "dags"
DAG_PATH = DAGS_DIR / "cs2_gold_v2_pipeline.py"


@pytest.fixture(scope="module")
def dag(tmp_path_factory):
    from airflow.models import DagBag

    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(REPO_ROOT))
        patch.syspath_prepend(str(DAGS_DIR))
        from platform_release.tests.host_configs import valid_config

        config = tmp_path_factory.mktemp("host") / "host.json"
        document = {**valid_config("/srv/cs-platform"), "max_concurrent_runs": 2}
        config.write_text(json.dumps(document), encoding="utf-8")
        patch.setenv("CS_PLATFORM_HOST_CONFIG", str(config))
        bag = DagBag(dag_folder=str(DAG_PATH), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["cs2_gold_v2_pipeline"]


def _callbacks(value) -> list:
    return value if isinstance(value, list) else [value]


def test_it_has_no_schedule_and_runs_one_at_a_time(dag):
    assert type(dag.timetable).__name__ == "NullTimetable"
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
    # Both slots of a host that allows two runs: no window task runs beside it.
    assert build.pool_slots == 2
    assert build.execution_timeout is not None and build.execution_timeout > timedelta(minutes=5)
    # A run started while another lake run is active: the start is refused and retried.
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
