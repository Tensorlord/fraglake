"""The cs2_silver_duckdb DAG as Airflow loads it: schedule, Params, pool, retries, Asset outlet.

Expected: daily at 03:00 UTC, one run at a
time, pool ``lake_runs``; Params ``start_date``, ``end_date``, ``backfill``, ``window_days``
(default 7) and ``scratch``, no image, memory or network Param; a refused start is retried with a
delay; one task per window, up to the host's ``max_concurrent_runs`` at once, a window taking one
slot of the pool and the selection all of them; each window is one run that builds silver and then
gold_v2; on success the Assets
``lake://silver/windows`` and ``lake://gold_v2/windows`` are emitted. What the tasks do with a run of
``lake_runs`` is tested in test_lake_run_tasks.py.

Loads the DAG file with an in-process DagBag: needs a real Airflow (TESTING.md job 9, its own
pytest run); without ``airflow.sdk`` the module is skipped.
"""

from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow.sdk")

PIPELINE_DIR = Path(__file__).resolve().parents[2]
REPO_ROOT = PIPELINE_DIR.parent
DAGS_DIR = PIPELINE_DIR / "dags"
DAG_PATH = DAGS_DIR / "cs2_silver_duckdb.py"


def load_dag(directory: Path, max_concurrent_runs: int):
    """The DAG as parsed on a host whose configuration allows that many lake runs at once."""
    from airflow.models import DagBag

    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(REPO_ROOT))
        patch.syspath_prepend(str(DAGS_DIR))
        from platform_release.tests.host_configs import valid_config

        config = directory / "host.json"
        document = {**valid_config("/srv/cs-platform"), "max_concurrent_runs": max_concurrent_runs}
        config.write_text(json.dumps(document), encoding="utf-8")
        patch.setenv("CS_PLATFORM_HOST_CONFIG", str(config))
        bag = DagBag(dag_folder=str(DAG_PATH), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["cs2_silver_duckdb"]


@pytest.fixture(scope="module")
def dag(tmp_path_factory):
    return load_dag(tmp_path_factory.mktemp("host"), max_concurrent_runs=2)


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


def test_select_then_one_task_per_window_then_publish(dag):
    select, build, publish = (dag.get_task(t) for t in ("select_windows", "build_window", "publish_lake_windows"))

    assert build.upstream_task_ids == {"select_windows"}
    assert publish.upstream_task_ids == {"select_windows", "build_window"}
    assert type(build).__name__ == "DecoratedMappedOperator"
    assert select.downstream_task_ids == {"build_window", "publish_lake_windows"}


@pytest.mark.parametrize("limit", [1, 2, 3])
def test_a_window_takes_one_slot_and_up_to_the_hosts_number_of_windows_run_at_once(tmp_path, limit):
    dag = load_dag(tmp_path, max_concurrent_runs=limit)
    select, build = dag.get_task("select_windows"), dag.get_task("build_window")

    assert build.pool_slots == 1
    assert build.max_active_tis_per_dagrun == limit
    # The selection runs alone: it takes every slot of the pool.
    assert select.pool_slots == limit


def test_each_selected_window_is_one_mapped_value(dag, monkeypatch):
    select = dag.get_task("select_windows")
    module = select.python_callable.__globals__
    params = {"start_date": "2026-04-01", "end_date": "2026-04-15", "backfill": False, "window_days": 7}
    monkeypatch.setitem(module, "get_current_context", lambda: {"params": params, "task": select})
    # An explicit range needs no select run.
    monkeypatch.setitem(module, "LakeRuns", SimpleNamespace(from_release=lambda: None))

    assert select.python_callable() == [
        ["2026-04-01", "2026-04-07"],
        ["2026-04-08", "2026-04-14"],
        ["2026-04-15", "2026-04-15"],
    ]


def test_every_lake_run_task_takes_the_lake_runs_pool_with_a_bounded_poll_and_retries(dag):
    for task_id in ("select_windows", "build_window"):
        task = dag.get_task(task_id)
        assert task.pool == "lake_runs", task_id
        assert task.execution_timeout is not None and task.execution_timeout > timedelta(minutes=5), task_id
        # A refused start (another lake run active) is retried after a delay.
        assert task.retries >= 1, task_id
        assert task.retry_delay >= timedelta(minutes=5), task_id


def test_only_the_publish_task_emits_the_silver_and_gold_v2_windows_assets(dag):
    outlets = {task.task_id: [asset.uri for asset in task.outlets] for task in dag.tasks}

    assert outlets == {
        "select_windows": [],
        "build_window": [],
        "publish_lake_windows": ["lake://silver/windows", "lake://gold_v2/windows"],
    }


def test_task_and_run_failures_alert_slack(dag):
    from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure

    assert notify_dag_failure in _callbacks(dag.on_failure_callback)
    for task in dag.tasks:
        assert notify_task_failure in _callbacks(task.on_failure_callback), task.task_id


def test_a_window_task_builds_silver_and_gold_of_its_window_in_one_run(dag, monkeypatch):
    build = dag.get_task("build_window")
    module = build.python_callable.__globals__
    requests = []
    client = SimpleNamespace(run=lambda args, timeout: requests.append(args))
    monkeypatch.setitem(module, "get_current_context", lambda: {"params": {"scratch": ""}, "task": build})
    monkeypatch.setitem(module, "LakeRuns", SimpleNamespace(from_release=lambda: client))

    build.python_callable(["2026-04-01", "2026-04-07"])

    assert requests == [
        [
            "start", "silver-gold", "--write-live", "silver", "--write-live-gold", "warehouse/gold_v2",
            "--window", "2026-04-01:2026-04-07",
        ]
    ]  # fmt: skip


@pytest.mark.parametrize("scratch", ["", "smoke"], ids=["live", "scratch"])
def test_a_live_run_publishes_the_built_windows_on_both_assets(dag, monkeypatch, scratch):
    from airflow.exceptions import AirflowSkipException
    from airflow.sdk.execution_time.context import OutletEventAccessors

    publish = dag.get_task("publish_lake_windows")
    module = publish.python_callable.__globals__
    events = OutletEventAccessors()
    context = {"params": {"scratch": scratch}, "outlet_events": events}
    monkeypatch.setitem(module, "get_current_context", lambda: context)
    built = [["2026-04-01", "2026-04-07"], ["2026-04-08", "2026-04-10"]]

    if scratch:
        with pytest.raises(AirflowSkipException):
            publish.python_callable(built)
        assert list(events) == []
        return
    publish.python_callable(built)

    windows = {"windows": [["2026-04-01", "2026-04-07"], ["2026-04-08", "2026-04-10"]]}
    assert events[module["SILVER_WINDOWS"]].extra == windows
    assert events[module["GOLD_V2_WINDOWS"]].extra == windows
