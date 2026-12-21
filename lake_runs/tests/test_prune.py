"""Removing finished run containers: running ones and the newest finished ones stay."""

from __future__ import annotations

import json

import pytest

from lake_runs import launch
from lake_runs.launch import RunContainer


def _container(run_id: str, state: str) -> RunContainer:
    return RunContainer(container_id=f"id-{run_id}", run_id=run_id, state=state)


def _removed(containers: list[RunContainer], keep: int) -> list[str]:
    return [c.run_id for c in launch.containers_to_prune(containers, keep)]


def test_finished_containers_older_than_the_newest_n_finished_are_removed():
    containers = [
        _container("20261201t030000z-silver-live", "exited"),
        _container("20261203t030000z-silver-live", "exited"),
        _container("20261202t030000z-select-live", "exited"),
        _container("20261204t030000z-gold-live", "dead"),
    ]

    assert _removed(containers, 2) == [
        "20261202t030000z-select-live",
        "20261201t030000z-silver-live",
    ]


def test_a_running_container_is_kept_however_old_and_does_not_count_towards_n():
    containers = [
        _container("20261101t030000z-silver-live", "running"),
        _container("20261201t030000z-silver-live", "exited"),
        _container("20261202t030000z-silver-live", "exited"),
    ]

    assert _removed(containers, 1) == ["20261201t030000z-silver-live"]


@pytest.mark.parametrize("state", ["running", "created", "restarting", "paused", "removing"])
def test_containers_that_are_not_finished_are_never_removed(state):
    assert _removed([_container("20261101t030000z-silver-live", state)], 0) == []


def test_keep_zero_removes_every_finished_container():
    containers = [_container("a", "exited"), _container("b", "dead"), _container("c", "running")]

    assert sorted(_removed(containers, 0)) == ["a", "b"]


def test_fewer_finished_containers_than_n_removes_nothing():
    assert _removed([_container("a", "exited"), _container("b", "exited")], 20) == []


def _start(host, capsys) -> str:
    assert host.cli("start", "silver", "--scratch", "a", "--window", "2026-04-11") == 0
    capsys.readouterr()
    return host.runs()[-1].name


def test_prune_removes_the_old_finished_containers_and_reports_them(host, capsys):
    host.docker.containers = {
        "20261201t030000z-silver-live": {"Running": False, "ExitCode": 0, "OOMKilled": False},
        "20261202t030000z-silver-live": {"Running": False, "ExitCode": 0, "OOMKilled": False},
        "20261203t030000z-silver-live": {"Running": True, "ExitCode": 0, "OOMKilled": False},
    }

    code = host.cli("prune", "--keep", "1")

    assert code == 0
    assert host.docker.removed == ["20261201t030000z-silver-live"]
    assert json.loads(capsys.readouterr().out) == {
        "removed": ["20261201t030000z-silver-live"],
        "kept": ["20261203t030000z-silver-live", "20261202t030000z-silver-live"],
    }


def test_an_unfinished_status_is_recorded_before_its_container_is_removed(host, capsys):
    run_id = _start(host, capsys)
    status_path = host.runs()[-1] / "status.json"
    document = json.loads(status_path.read_text(encoding="utf-8"))
    document["state"] = "running"
    status_path.write_text(json.dumps(document), encoding="utf-8")
    host.docker.containers[run_id] = {"Running": False, "ExitCode": 137, "OOMKilled": True}

    assert host.cli("prune", "--keep", "0") == 0
    capsys.readouterr()

    assert host.docker.removed == [run_id]
    recorded = json.loads(status_path.read_text(encoding="utf-8"))
    assert recorded["state"] == "failed"
    assert "137" in recorded["error"] and "out of memory" in recorded["error"]
    assert host.cli("status", run_id) == 1


def test_prunes_of_tasks_that_end_at_once_follow_each_other(host, capsys):
    """Every docker command of a prune runs under the start lock, so a second prune waits for the first."""
    import fcntl

    lock = host.base_dir / "lake-runs" / ".start.lock"
    docker = host.docker
    docker.containers = {
        "20261201t030000z-silver-live": {"Running": False, "ExitCode": 0, "OOMKilled": False},
    }
    locked = []

    def docker_probing_the_lock(argv):
        with lock.open("a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                locked.append(argv[1])
        return docker(argv)

    host.docker = docker_probing_the_lock

    assert host.cli("prune", "--keep", "0") == 0

    assert docker.removed == ["20261201t030000z-silver-live"]
    assert locked == [call[1] for call in docker.calls]


def test_a_run_whose_container_another_task_pruned_still_reports_its_end(host, capsys):
    run_id = _start(host, capsys)
    status_path = host.runs()[-1] / "status.json"
    document = json.loads(status_path.read_text(encoding="utf-8"))
    document["state"] = "succeeded"
    status_path.write_text(json.dumps(document), encoding="utf-8")
    host.docker.containers[run_id] = {"Running": False, "ExitCode": 0, "OOMKilled": False}

    assert host.cli("prune", "--keep", "0") == 0
    capsys.readouterr()

    assert host.docker.removed == [run_id]
    assert host.cli("status", run_id) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "succeeded"


def test_prune_with_no_run_containers_removes_nothing(host, capsys):
    assert host.cli("prune", "--keep", "20") == 0
    assert json.loads(capsys.readouterr().out) == {"removed": [], "kept": []}


@pytest.mark.parametrize("argv", [["prune"], ["prune", "--keep", "-1"], ["prune", "--keep", "x"]])
def test_prune_needs_a_non_negative_keep(host, argv):
    assert host.cli(*argv) == 2
    assert host.docker.calls == []
