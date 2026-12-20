"""Querying a detached run: the status file, corrected by what docker says about its container."""

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest


def _start(host, capsys) -> tuple[str, Path]:
    assert host.cli("start", "silver", "--scratch", "a", "--window", "2026-04-11") == 0
    capsys.readouterr()
    run = host.only_run()
    return run.name, run / "status.json"


def _set_state(status_path: Path, state: str) -> None:
    document = json.loads(status_path.read_text(encoding="utf-8"))
    document["state"] = state
    status_path.write_text(json.dumps(document), encoding="utf-8")


def _query(host, capsys, *argv) -> tuple[int, dict]:
    code = host.cli("status", *argv)
    return code, json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("state, code", [("succeeded", 0), ("failed", 1)])
def test_a_finished_run_reports_its_recorded_state(host, capsys, state, code):
    run_id, status_path = _start(host, capsys)
    _set_state(status_path, state)

    assert _query(host, capsys, run_id) == (
        code,
        json.loads(status_path.read_text(encoding="utf-8")),
    )


@pytest.mark.parametrize("state", ["starting", "running"])
def test_a_run_whose_container_runs_is_reported_as_in_progress(host, capsys, state):
    run_id, status_path = _start(host, capsys)
    _set_state(status_path, state)
    host.docker.containers[run_id] = {"Running": True, "ExitCode": 0, "OOMKilled": False}

    code, document = _query(host, capsys, run_id)

    assert (code, document["state"]) == (3, state)


def test_a_container_killed_for_memory_makes_an_unfinished_run_failed(host, capsys):
    run_id, status_path = _start(host, capsys)
    _set_state(status_path, "running")
    host.docker.containers[run_id] = {"Running": False, "ExitCode": 137, "OOMKilled": True}

    code, document = _query(host, capsys, run_id)

    assert (code, document["state"]) == (1, "failed")
    assert "137" in document["error"] and "out of memory" in document["error"]


def test_a_query_during_a_start_waits_for_the_container_instead_of_reporting_failure(host):
    answer = host.docker.__call__
    containers = host.docker.containers
    codes: list[int] = []
    queries: list[threading.Thread] = []

    def query_while_docker_run_is_in_progress(argv):
        if argv[1] == "run":
            run_id = host.only_run().name
            queries.append(
                threading.Thread(target=lambda: codes.append(host.cli("status", run_id)))
            )
            queries[0].start()
            queries[0].join(timeout=0.5)
            assert queries[0].is_alive(), f"answered before the container existed: {codes}"
            containers[run_id] = {"Running": True, "ExitCode": 0, "OOMKilled": False}
        return answer(argv)

    host.docker = query_while_docker_run_is_in_progress

    assert host.cli("start", "silver", "--scratch", "a", "--window", "2026-04-11") == 0
    queries[0].join(timeout=10)

    assert codes == [3]


def test_the_windows_of_a_killed_run_are_not_reported_as_still_running(host, capsys):
    run_id, status_path = _start(host, capsys)
    document = json.loads(status_path.read_text(encoding="utf-8"))
    document["state"] = "running"
    document["steps"] = [
        {"name": name, "state": state}
        for name, state in (("one", "succeeded"), ("two", "running"), ("three", "pending"))
    ]
    status_path.write_text(json.dumps(document), encoding="utf-8")
    host.docker.containers[run_id] = {"Running": False, "ExitCode": 137, "OOMKilled": False}

    _, reported = _query(host, capsys, run_id)

    assert [step["state"] for step in reported["steps"]] == ["succeeded", "failed", "not_run"]


def test_a_vanished_container_makes_an_unfinished_run_failed(host, capsys):
    run_id, status_path = _start(host, capsys)
    _set_state(status_path, "running")

    code, document = _query(host, capsys, run_id)

    assert (code, document["state"]) == (1, "failed")
    assert "no longer exists" in document["error"]


def test_a_run_that_finishes_while_it_is_queried_reports_the_finished_state(host, capsys):
    run_id, status_path = _start(host, capsys)
    _set_state(status_path, "running")
    answer = host.docker.__call__

    def finishes_before_the_container_query(argv):
        if argv[1] == "ps":
            _set_state(status_path, "succeeded")
        return answer(argv)

    host.docker = finishes_before_the_container_query

    code, document = _query(host, capsys, run_id)

    assert (code, document["state"]) == (0, "succeeded")


def test_status_without_a_run_id_lists_every_run(host, capsys):
    run_id, status_path = _start(host, capsys)
    _set_state(status_path, "succeeded")

    code, listing = _query(host, capsys)

    assert code == 0
    assert [(row["run_id"], row["state"]) for row in listing["runs"]] == [(run_id, "succeeded")]


@pytest.mark.parametrize("run_id", ["nope", "../secrets"])
def test_an_unknown_run_id_is_an_error(host, capsys, run_id):
    assert host.cli("status", run_id) == 2
    assert "unknown run" in capsys.readouterr().err
