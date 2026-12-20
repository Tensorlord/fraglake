"""The match winner DAGs import under real Airflow with the deployment's variables set, run the CLI with the config of
``CS_PLATFORM_CONFIG_DIR``, and the daily DAG waits for the named feed DAG's run of the same day through the feed's
retries, failing once that run has failed.

The feed is a stand-in with sample values: the daily DAG knows the feed only by the id and run time it is given.
Needs real Airflow (the pipeline unit-test image `apache/airflow:3.0.2`); skips without it.
"""

from __future__ import annotations

import shlex
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

PIPELINE_DIR = Path(__file__).resolve().parents[2]
DAGS_DIR = PIPELINE_DIR / "dags"
DAG_FILES = ["match_winner_daily.py", "match_winner_fit_monthly.py"]

FEED_DAG_ID = "sample_upcoming_feed"
SETTINGS = {
    "CS_PLATFORM_CONFIG_DIR": "/srv/sample/config",
    "CS_PLATFORM_UPCOMING_FEED_DAG_ID": FEED_DAG_ID,
    "CS_PLATFORM_UPCOMING_FEED_RUN_TIME": "04:30",
}
VARIABLES = {"match_winner_python": "/srv/match-winner/venv/bin/python", "match_winner_ml_dir": "/srv/cs-platform/ml"}
CONFIG_ARGUMENT = "/srv/sample/config/match_winner.yaml"


@pytest.fixture(scope="module")
def dags():
    pytest.importorskip("airflow")
    try:
        from airflow.models import DagBag
    except ImportError:
        pytest.skip("stub 'airflow' module present without airflow.models.DagBag")
    if str(DAGS_DIR) not in sys.path:
        sys.path.insert(0, str(DAGS_DIR))
    loaded = {}
    with pytest.MonkeyPatch.context() as environment:
        for name, value in SETTINGS.items():
            environment.setenv(name, value)
        for name in DAG_FILES:
            dagbag = DagBag(dag_folder=str(DAGS_DIR / name), include_examples=False)
            assert not dagbag.import_errors, dagbag.import_errors
            loaded.update(dagbag.dags)
    return loaded


def _warsaw(year, month, day, hour, minute=0):
    import pendulum

    return pendulum.datetime(year, month, day, hour, minute, tz="Europe/Warsaw")


def _rendered(dag, template: str, dag_run) -> str:
    return dag.get_template_env().from_string(template).render(var={"value": VARIABLES}, dag_run=dag_run)


def _scheduled_run(dag, day_start):
    """Logical date of the DAG's scheduled run on the day starting at ``day_start``."""
    from airflow.timetables.base import TimeRestriction

    info = dag.timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=day_start, latest=None, catchup=True),
    )
    return info.logical_date


def test_both_dags_import_with_their_tasks(dags):
    assert [task.task_id for task in dags["match_winner_daily"].topological_sort()] == [
        "wait_for_upcoming_matches",
        "run_daily",
    ]
    assert [task.task_id for task in dags["match_winner_fit_monthly"].tasks] == ["run_fit_monthly"]
    for dag_id, schedule in (("match_winner_daily", "0 6 * * *"), ("match_winner_fit_monthly", "0 7 1 * *")):
        dag = dags[dag_id]
        assert dag.timetable.summary == schedule
        assert dag.catchup is False
        assert dag.max_active_runs == 1


@pytest.mark.parametrize(
    ("dag_id", "task_id", "command"),
    [("match_winner_daily", "run_daily", "daily"), ("match_winner_fit_monthly", "run_fit_monthly", "fit-monthly")],
)
def test_task_runs_the_cli_with_the_config_of_the_directory_as_of_the_run_day(dags, dag_id, task_id, command):
    dag = dags[dag_id]
    task = dag.get_task(task_id)
    run = SimpleNamespace(logical_date=_warsaw(2026, 12, 1, 6), run_after=_warsaw(2026, 12, 1, 6))

    argv = shlex.split(_rendered(dag, task.bash_command, run))

    assert argv == [
        VARIABLES["match_winner_python"],
        "-m",
        "match_winner_model",
        command,
        "--config",
        CONFIG_ARGUMENT,
        "--as-of",
        "2026-12-01",
    ]
    assert _rendered(dag, task.cwd, run) == VARIABLES["match_winner_ml_dir"]


def test_run_day_is_the_warsaw_day_and_falls_back_to_run_after(dags):
    dag = dags["match_winner_daily"]
    task = dag.get_task("run_daily")
    # 23:30 UTC on 12-10 is 00:30 on 12-11 in Warsaw.
    late = datetime(2026, 12, 10, 23, 30, tzinfo=timezone.utc)
    manual = SimpleNamespace(logical_date=None, run_after=late)

    assert shlex.split(_rendered(dag, task.bash_command, manual))[-1] == "2026-12-11"


def test_daily_waits_for_the_successful_run_of_the_named_feed_dag(dags):
    sensor = dags["match_winner_daily"].get_task("wait_for_upcoming_matches")

    assert sensor.external_dag_id == FEED_DAG_ID
    assert sensor.external_task_ids is None and sensor.external_task_group_id is None
    assert sensor.allowed_states == ["success"]
    assert sensor.failed_states == ["failed"]
    assert sensor.mode == "reschedule"


@pytest.mark.parametrize(
    "day",
    [(2026, 12, 11), (2027, 3, 28), (2027, 3, 29), (2027, 7, 1), (2027, 10, 31)],
    ids=["winter", "dst-start-day", "after-dst-start", "summer", "dst-end-day"],
)
def test_sensor_targets_the_feed_run_of_the_same_day(dags, day):
    from airflow import DAG

    daily = dags["match_winner_daily"]
    feed = DAG(dag_id=FEED_DAG_ID, schedule="30 4 * * *", start_date=_warsaw(2026, 12, 10, 0), catchup=False)
    sensor = daily.get_task("wait_for_upcoming_matches")
    day_start = _warsaw(*day, 0)
    daily_run = _scheduled_run(daily, day_start)
    feed_run = _scheduled_run(feed, day_start)
    assert daily_run.date() == feed_run.date() == day_start.date()

    assert sensor.execution_date_fn(daily_run, dag_run=None) == feed_run
    manual = SimpleNamespace(logical_date=None, run_after=_warsaw(*day, 14, 20))
    assert sensor.execution_date_fn(None, dag_run=manual) == feed_run


class _FeedRuns:
    """The task-instance API the sensor reads in Airflow 3: counts of the feed DAG's runs in the given states."""

    def __init__(self, feed_logical_date):
        self.feed_logical_date = feed_logical_date
        self.state = None  # no feed run yet

    def get_dr_count(self, dag_id, logical_dates, states):
        if dag_id != FEED_DAG_ID or self.state is None:
            return 0
        return sum(1 for moment in logical_dates if moment == self.feed_logical_date and self.state in states)


def test_daily_waits_long_enough_for_every_feed_attempt(dags):
    """A start allowance of 1 h, three feed attempts of 1 h each and two retry delays of 10 minutes."""
    sensor = dags["match_winner_daily"].get_task("wait_for_upcoming_matches")

    assert timedelta(seconds=sensor.timeout) == timedelta(hours=4, minutes=20)
    assert sensor.soft_fail is False


@pytest.mark.parametrize("final_state", ["success", "failed"])
def test_sensor_keeps_waiting_while_the_feed_retries_and_fails_on_a_failed_feed_run(dags, final_state):
    from airflow.exceptions import AirflowException

    sensor = dags["match_winner_daily"].get_task("wait_for_upcoming_matches")
    daily_run = _warsaw(2026, 12, 11, 6)
    feed_runs = _FeedRuns(_warsaw(2026, 12, 11, 4, 30))
    context = {"logical_date": daily_run, "dag_run": SimpleNamespace(logical_date=daily_run, run_after=daily_run)}
    context["ti"] = feed_runs

    assert sensor.poke(context) is False  # the feed has not started
    # First attempt, the wait for each retry (the task is up_for_retry, its DAG run stays running) and the retries.
    for _ in range(5):
        feed_runs.state = "running"
        assert sensor.poke(context) is False

    feed_runs.state = final_state
    if final_state == "success":
        assert sensor.poke(context) is True
    else:
        with pytest.raises(AirflowException, match=f"{FEED_DAG_ID} failed"):
            sensor.poke(context)
