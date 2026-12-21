"""Lake runs from Airflow (pipeline/dags/tasks/lake_run_tasks.py) against a fake ``lake_runs``.

The fake is a small script that answers each ``lake_runs`` command with a scripted exit code and
JSON document, the contract of ``lake_runs/cli.py``: ``start`` 0 started, 1 the container could not
start, 2 refused; ``status <run>`` 0 succeeded, 1 failed, 3 still running, 2 unknown run; ``status``
lists every run; ``prune`` 0 done. It records every call, so the tests see what the tasks asked for.
Expected outcomes come from the lake DAG contract: the DAG file docstrings and the ``lake_runs`` CLI contract.

Needs a real Airflow (TESTING.md job 9 image): without ``airflow.sdk`` the module is skipped.
"""

from __future__ import annotations

import json
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException  # noqa: E402
from airflow.sdk.execution_time.context import OutletEventAccessors  # noqa: E402

PIPELINE_DIR = Path(__file__).resolve().parents[2]
REPO_ROOT = PIPELINE_DIR.parent
sys.path.insert(0, str(PIPELINE_DIR / "dags"))

from tasks import lake_run_tasks as lrt  # noqa: E402

FAKE_LAKE_RUNS = r'''
import json, sys
from pathlib import Path

scenario_path = Path(sys.argv[1])
args = sys.argv[2:]
scenario = json.loads(scenario_path.read_text())
with open(scenario["calls"], "a") as calls:
    calls.write(json.dumps(args) + "\n")
key = " ".join(args[:2]) if args[0] == "status" and len(args) > 1 else args[0]
answers = scenario["answers"][key]
answer = answers.pop(0) if len(answers) > 1 else answers[0]
scenario_path.write_text(json.dumps(scenario))
if answer.get("stdout") is not None:
    print(json.dumps(answer["stdout"]))
if answer.get("stderr"):
    print(answer["stderr"], file=sys.stderr)
sys.exit(answer["exit"])
'''

RUN_ID = "20261211t030000z-silver-live"
RUN_DIR = f"/srv/cs-platform/lake-runs/runs/{RUN_ID}"


def started(run_id: str = RUN_ID) -> dict:
    return {
        "exit": 0,
        "stdout": {
            "run_id": run_id,
            "write_prefix": "silver",
            "status": f"{RUN_DIR}/status.json",
            "logs": f"{RUN_DIR}/logs",
            "query": f"python3 -m lake_runs --config /srv/cs-platform/config/home_server.json status {run_id}",
        },
    }


def run_state(state: str, *, exit_code: int, error: str | None = None, **extra) -> dict:
    return {
        "exit": exit_code,
        "stdout": {"run_id": RUN_ID, "state": state, "error": error, "steps": [], **extra},
    }


RUNNING = run_state("running", exit_code=3)
SUCCEEDED = run_state("succeeded", exit_code=0)
PRUNED = {"exit": 0, "stdout": {"removed": [], "kept": [RUN_ID]}}


class FakeClock:
    """Monotonic time that advances only when the poll loop sleeps."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    def __call__(self) -> float:
        return self.now


class FakeLakeRuns:
    def __init__(self, tmp_path: Path, answers: dict[str, list[dict]]) -> None:
        script = tmp_path / "fake_lake_runs.py"
        script.write_text(FAKE_LAKE_RUNS, encoding="utf-8")
        self.calls_path = tmp_path / "calls.jsonl"
        self.calls_path.touch()
        scenario = tmp_path / "scenario.json"
        scenario.write_text(json.dumps({"calls": str(self.calls_path), "answers": answers}))
        self.clock = FakeClock()
        self.client = lrt.LakeRuns(
            command=(sys.executable, str(script), str(scenario)),
            sleep=self.clock.sleep,
            clock=self.clock,
        )

    @property
    def calls(self) -> list[list[str]]:
        return [json.loads(line) for line in self.calls_path.read_text().splitlines()]


# ---------------------------------------------------------------------------
# the release's lake_runs and the host configuration
# ---------------------------------------------------------------------------
# A release whose ``lake_runs`` records its arguments and answers ``status`` with no run.
FAKE_RELEASE_MAIN = r'''
import json, sys
from pathlib import Path

Path(__file__).with_name("argv.json").write_text(json.dumps(sys.argv[1:]))
print(json.dumps({"runs": []}))
'''


@pytest.fixture
def release(tmp_path, monkeypatch):
    """The release on PYTHONPATH: a recording ``lake_runs`` beside the real ``platform_release``."""
    package = tmp_path / "release" / "lake_runs"
    package.mkdir(parents=True)
    (package / "__init__.py").touch()
    (package / "__main__.py").write_text(FAKE_RELEASE_MAIN, encoding="utf-8")
    monkeypatch.delitem(sys.modules, "lake_runs", raising=False)
    monkeypatch.syspath_prepend(str(REPO_ROOT))
    monkeypatch.syspath_prepend(str(package.parent))
    return package


def test_lake_runs_of_the_release_is_given_the_host_configuration_the_variable_names(
    release, tmp_path, monkeypatch, caplog
):
    from platform_release.tests.host_configs import valid_config

    config = tmp_path / "host.json"
    config.write_text(json.dumps(valid_config("/srv/cs-platform")), encoding="utf-8")
    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", str(config))

    with caplog.at_level("INFO"):
        assert lrt.LakeRuns.from_release().active_runs() == []

    assert json.loads((release / "argv.json").read_text()) == ["--config", str(config), "status"]
    assert str(config) in caplog.text


@pytest.mark.parametrize("value", [None, "absent.json"])
def test_an_unset_or_unreadable_variable_fails_the_task_naming_it_before_lake_runs_is_called(
    release, tmp_path, monkeypatch, value
):
    if value is None:
        monkeypatch.delenv("CS_PLATFORM_HOST_CONFIG", raising=False)
    else:
        monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", str(tmp_path / value))

    with pytest.raises(AirflowFailException, match="CS_PLATFORM_HOST_CONFIG"):
        lrt.LakeRuns.from_release()

    assert not (release / "argv.json").exists()


def test_the_number_of_concurrent_runs_is_the_one_the_host_configuration_names(release, tmp_path, monkeypatch):
    from platform_release.tests.host_configs import valid_config

    config = tmp_path / "host.json"
    config.write_text(
        json.dumps({**valid_config("/srv/cs-platform"), "max_concurrent_runs": 2}), encoding="utf-8"
    )
    monkeypatch.setenv("CS_PLATFORM_HOST_CONFIG", str(config))

    assert lrt.host_max_concurrent_runs() == 2


# ---------------------------------------------------------------------------
# start -> poll -> end
# ---------------------------------------------------------------------------
def test_a_started_run_is_polled_until_it_succeeds_then_old_containers_are_pruned(tmp_path):
    fake = FakeLakeRuns(
        tmp_path,
        {"start": [started()], f"status {RUN_ID}": [RUNNING, RUNNING, SUCCEEDED], "prune": [PRUNED]},
    )

    document = fake.client.run(["start", "silver", "--write-live", "silver"], timeout=timedelta(hours=1))

    assert document["state"] == "succeeded"
    assert fake.calls == [
        ["start", "silver", "--write-live", "silver"],
        ["status", RUN_ID],
        ["status", RUN_ID],
        ["status", RUN_ID],
        ["prune", "--keep", "20"],
    ]
    assert fake.clock.sleeps == [lrt.POLL_INTERVAL.total_seconds()] * 2


def test_a_refused_start_is_retried_and_names_the_run_holding_the_lock(tmp_path):
    blocking = "20261211t010000z-gold-live"
    fake = FakeLakeRuns(
        tmp_path,
        {
            "start": [{"exit": 2, "stderr": "lake_runs: another lake run is running on this host"}],
            "status": [
                {
                    "exit": 0,
                    "stdout": {
                        "runs": [
                            {"run_id": "20261210t030000z-silver-live", "kind": "silver",
                             "state": "succeeded", "write_prefix": "silver"},
                            {"run_id": blocking, "kind": "gold", "state": "running",
                             "write_prefix": "warehouse/gold_v2"},
                        ]
                    },
                }
            ],
        },
    )

    with pytest.raises(AirflowException) as raised:
        fake.client.run(["start", "silver", "--write-live", "silver"], timeout=timedelta(hours=1))

    # Retried: an AirflowException that is not AirflowFailException goes to up_for_retry.
    assert not isinstance(raised.value, AirflowFailException)
    assert blocking in str(raised.value)
    assert "20261210t030000z-silver-live" not in str(raised.value)
    assert ["prune", "--keep", "20"] not in fake.calls


def test_a_refusal_with_no_active_run_is_a_bad_request_and_fails_without_retry(tmp_path):
    fake = FakeLakeRuns(
        tmp_path,
        {
            "start": [{"exit": 2, "stderr": "lake_runs: a scratch name is 1-41 characters"}],
            "status": [{"exit": 0, "stdout": {"runs": []}}],
        },
    )

    with pytest.raises(AirflowFailException, match="a scratch name is 1-41 characters"):
        fake.client.run(["start", "silver", "--scratch", "Bad Name"], timeout=timedelta(hours=1))


def test_a_container_that_cannot_start_fails_the_task(tmp_path):
    fake = FakeLakeRuns(
        tmp_path, {"start": [{"exit": 1, "stderr": "lake_runs: docker run failed (exit 125)"}]}
    )

    with pytest.raises(AirflowFailException, match="docker run failed"):
        fake.client.run(["start", "gold", "--write-live", "warehouse/gold_v2"], timeout=timedelta(hours=1))


def test_a_failed_run_fails_the_task_naming_run_id_and_log_path_after_pruning(tmp_path):
    failed = run_state("failed", exit_code=1, error="step 2026-04-01_2026-04-07 exited 1")
    fake = FakeLakeRuns(
        tmp_path,
        {"start": [started()], f"status {RUN_ID}": [RUNNING, failed], "prune": [PRUNED]},
    )

    with pytest.raises(AirflowFailException) as raised:
        fake.client.run(["start", "silver", "--write-live", "silver"], timeout=timedelta(hours=1))

    message = str(raised.value)
    assert RUN_ID in message
    assert f"{RUN_DIR}/logs" in message
    assert "step 2026-04-01_2026-04-07 exited 1" in message
    assert fake.calls[-1] == ["prune", "--keep", "20"]


def test_a_failed_prune_does_not_fail_a_succeeded_run(tmp_path):
    fake = FakeLakeRuns(
        tmp_path,
        {
            "start": [started()],
            f"status {RUN_ID}": [SUCCEEDED],
            "prune": [{"exit": 2, "stderr": "lake_runs: docker rm failed"}],
        },
    )

    document = fake.client.run(["start", "silver", "--write-live", "silver"], timeout=timedelta(hours=1))

    assert document["state"] == "succeeded"


# The end of a run must be seen within 5 seconds (an Airflow task is not to wait up to a minute).
MAX_SECONDS_TO_SEE_END = 5.0


def test_the_poll_interval_is_short_enough_to_see_a_run_end_within_five_seconds():
    assert 0 < lrt.POLL_INTERVAL.total_seconds() < MAX_SECONDS_TO_SEE_END
    assert lrt.LakeRuns(command=("lake_runs",)).poll_interval == lrt.POLL_INTERVAL.total_seconds()


def test_a_run_that_ends_after_a_poll_is_reported_by_the_next_poll_within_five_seconds(tmp_path):
    fake = FakeLakeRuns(
        tmp_path,
        {"start": [started()], f"status {RUN_ID}": [RUNNING, SUCCEEDED], "prune": [PRUNED]},
    )

    document = fake.client.run(["start", "silver", "--write-live", "silver"], timeout=timedelta(hours=1))

    # The run still ran at the first poll and had ended at the second: one wait lies between them.
    assert document["state"] == "succeeded"
    assert len(fake.clock.sleeps) == 1
    assert fake.clock.now <= MAX_SECONDS_TO_SEE_END


def test_the_poll_loop_sleeps_between_every_two_status_calls(tmp_path):
    fake = FakeLakeRuns(
        tmp_path,
        {"start": [started()], f"status {RUN_ID}": [RUNNING] * 4 + [SUCCEEDED], "prune": [PRUNED]},
    )

    fake.client.run(["start", "silver", "--write-live", "silver"], timeout=timedelta(hours=1))

    status_calls = [call for call in fake.calls if call[0] == "status"]
    assert len(status_calls) == 5
    assert fake.clock.sleeps == [lrt.POLL_INTERVAL.total_seconds()] * 4


def test_the_poll_loop_ends_at_its_time_budget_naming_the_run(tmp_path):
    fake = FakeLakeRuns(tmp_path, {"start": [started()], f"status {RUN_ID}": [RUNNING]})
    budget = timedelta(seconds=30)

    with pytest.raises(AirflowException) as raised:
        fake.client.run(["start", "silver", "--write-live", "silver"], timeout=budget)

    assert RUN_ID in str(raised.value)
    interval = lrt.POLL_INTERVAL.total_seconds()
    assert budget.total_seconds() - interval <= fake.clock.now <= budget.total_seconds()
    status_calls = [call for call in fake.calls if call[0] == "status"]
    assert len(status_calls) == len(fake.clock.sleeps) + 1
    assert ["prune", "--keep", "20"] not in fake.calls


def test_the_poll_budget_is_the_execution_timeout_less_two_polls():
    timeout = timedelta(hours=3)
    assert lrt.poll_budget(timeout) == timeout - 2 * lrt.POLL_INTERVAL
    with pytest.raises(AirflowFailException):
        lrt.poll_budget(None)


def test_a_run_that_never_ends_stops_the_loop_before_the_task_execution_timeout(tmp_path):
    fake = FakeLakeRuns(tmp_path, {"start": [started()], f"status {RUN_ID}": [RUNNING]})
    execution_timeout = timedelta(seconds=40)

    with pytest.raises(AirflowException):
        fake.client.run(
            ["start", "silver", "--write-live", "silver"], timeout=lrt.poll_budget(execution_timeout)
        )

    # The loop gave up at least one poll interval before the task would have been killed.
    assert fake.clock.now <= execution_timeout.total_seconds() - lrt.POLL_INTERVAL.total_seconds()


# ---------------------------------------------------------------------------
# Silver: selection and windows
# ---------------------------------------------------------------------------
def silver_params(**overrides) -> dict:
    params = {"start_date": "", "end_date": "", "backfill": False, "window_days": 7, "scratch": ""}
    params.update(overrides)
    return params


def selected(ranges: list[dict] | None) -> dict:
    return run_state("succeeded", exit_code=0, selection=ranges)


def test_default_run_selects_incrementally_against_live_silver_and_splits_by_window_days(tmp_path):
    fake = FakeLakeRuns(
        tmp_path,
        {
            "start": [started()],
            f"status {RUN_ID}": [
                selected([{"from": "2026-04-01", "to": "2026-04-17"}, {"from": "2026-05-03", "to": "2026-05-03"}])
            ],
            "prune": [PRUNED],
        },
    )

    windows = lrt.resolve_silver_windows(fake.client, silver_params(), timeout=timedelta(hours=1))

    assert fake.calls[0] == ["start", "select", "--mode", "incremental", "--silver", "live"]
    assert windows == [
        ["2026-04-01", "2026-04-07"],
        ["2026-04-08", "2026-04-14"],
        ["2026-04-15", "2026-04-17"],
        ["2026-05-03", "2026-05-03"],
    ]


def test_an_empty_selection_gives_no_windows(tmp_path):
    fake = FakeLakeRuns(
        tmp_path, {"start": [started()], f"status {RUN_ID}": [selected([])], "prune": [PRUNED]}
    )

    assert lrt.resolve_silver_windows(fake.client, silver_params(), timeout=timedelta(hours=1)) == []


def test_backfill_with_both_dates_limits_the_selection(tmp_path):
    fake = FakeLakeRuns(
        tmp_path, {"start": [started()], f"status {RUN_ID}": [selected([])], "prune": [PRUNED]}
    )

    lrt.resolve_silver_windows(
        fake.client,
        silver_params(backfill=True, start_date="2026-01-01", end_date="2026-03-31"),
        timeout=timedelta(hours=1),
    )

    assert fake.calls[0] == [
        "start", "select", "--mode", "backfill", "--silver", "live", "--window", "2026-01-01:2026-03-31",
    ]


def test_an_explicit_range_is_built_as_given_without_a_selection_run(tmp_path):
    fake = FakeLakeRuns(tmp_path, {})

    windows = lrt.resolve_silver_windows(
        fake.client,
        silver_params(start_date="2026-04-11", end_date="2026-04-20", window_days=5),
        timeout=timedelta(hours=1),
    )

    assert windows == [["2026-04-11", "2026-04-15"], ["2026-04-16", "2026-04-20"]]
    assert fake.calls == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"start_date": "2026-04-20", "end_date": "2026-04-11"},
        {"start_date": "2026-04-11"},
        {"end_date": "2026-04-11", "backfill": True},
        {"start_date": "11.04.2026", "end_date": "2026-04-20"},
        {"window_days": 0},
    ],
)
def test_invalid_silver_params_fail_without_retry_and_start_nothing(tmp_path, overrides):
    fake = FakeLakeRuns(tmp_path, {})

    with pytest.raises(AirflowFailException):
        lrt.resolve_silver_windows(fake.client, silver_params(**overrides), timeout=timedelta(hours=1))
    assert fake.calls == []


def test_split_windows_chunks_each_inclusive_range():
    ranges = [(date(2026, 2, 27), date(2026, 3, 2)), (date(2026, 3, 10), date(2026, 3, 10))]

    assert lrt.split_windows(ranges, 2) == [
        ["2026-02-27", "2026-02-28"],
        ["2026-03-01", "2026-03-02"],
        ["2026-03-10", "2026-03-10"],
    ]


def test_a_live_window_builds_silver_and_gold_with_both_live_prefixes_typed_out():
    assert lrt.silver_gold_window_args(["2026-04-01", "2026-04-07"], scratch="") == [
        "start", "silver-gold", "--write-live", "silver", "--write-live-gold", "warehouse/gold_v2",
        "--window", "2026-04-01:2026-04-07",
    ]


def test_a_scratch_param_replaces_both_live_targets():
    args = lrt.silver_gold_window_args(["2026-04-11", "2026-04-11"], scratch="a12-smoke")

    assert args == ["start", "silver-gold", "--scratch", "a12-smoke", "--window", "2026-04-11:2026-04-11"]


# ---------------------------------------------------------------------------
# Asset events
# ---------------------------------------------------------------------------
def test_the_asset_event_carries_the_built_windows():
    events = OutletEventAccessors()
    windows = [["2026-04-01", "2026-04-07"], ["2026-04-08", "2026-04-10"]]

    lrt.publish_windows(lrt.SILVER_WINDOWS, windows, scratch="", outlet_events=events)

    assert events[lrt.SILVER_WINDOWS].extra == {"windows": windows}


def test_no_windows_emit_no_asset_event():
    events = OutletEventAccessors()

    with pytest.raises(AirflowSkipException):
        lrt.publish_windows(lrt.SILVER_WINDOWS, [], scratch="", outlet_events=events)
    assert list(events) == []


def test_a_scratch_run_emits_no_asset_event():
    events = OutletEventAccessors()

    with pytest.raises(AirflowSkipException):
        lrt.publish_windows(
            lrt.GOLD_V2_WINDOWS, [["2026-04-11", "2026-04-11"]], scratch="a12-smoke", outlet_events=events
        )
    assert list(events) == []


# ---------------------------------------------------------------------------
# Gold: windows and targets
# ---------------------------------------------------------------------------
def gold_params(**overrides) -> dict:
    params = {"start_date": "", "end_date": "", "scratch": "", "silver": "live", "test_each_window": False}
    params.update(overrides)
    return params


def test_a_gold_run_builds_its_window_params():
    windows = lrt.resolve_gold_windows(
        gold_params(start_date="2026-04-01", end_date="2026-04-30"), today=date(2026, 12, 11)
    )

    assert windows == [["2026-04-01", "2026-04-30"]]


def test_a_gold_run_without_dates_builds_yesterday():
    assert lrt.resolve_gold_windows(gold_params(), today=date(2026, 12, 11)) == [["2026-12-10", "2026-12-10"]]


def test_live_gold_reads_live_silver_and_writes_the_live_prefix():
    args = lrt.gold_args([["2026-04-01", "2026-04-07"], ["2026-04-08", "2026-04-10"]], gold_params())

    assert args == [
        "start", "gold", "--write-live", "warehouse/gold_v2", "--silver", "live",
        "--window", "2026-04-01:2026-04-07", "--window", "2026-04-08:2026-04-10",
    ]


def test_scratch_gold_writes_scratch_from_the_named_silver():
    args = lrt.gold_args(
        [["2026-04-11", "2026-04-11"]],
        gold_params(scratch="a12-smoke", silver="scratch:a12-smoke", test_each_window=True),
    )

    assert args == [
        "start", "gold", "--scratch", "a12-smoke", "--silver", "scratch:a12-smoke",
        "--window", "2026-04-11:2026-04-11", "--test",
    ]
    assert "--write-live" not in args


def test_gold_without_scratch_refuses_a_scratch_silver_source():
    with pytest.raises(AirflowFailException):
        lrt.gold_args([["2026-04-11", "2026-04-11"]], gold_params(silver="scratch:a12-smoke"))

