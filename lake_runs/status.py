"""The status file of a run: written by the launcher and the supervisor, queried afterwards."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path

from lake_runs.spec import RunSpec

STATUS_VERSION = 1

STARTING = "starting"
PENDING = "pending"
RUNNING = "running"
SUCCEEDED = "succeeded"
FAILED = "failed"
NOT_RUN = "not_run"
FINISHED = (SUCCEEDED, FAILED)


def now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def initial(spec: RunSpec) -> dict:
    document = {
        "version": STATUS_VERSION,
        "run_id": spec.run_id,
        "kind": spec.kind,
        "release": spec.release,
        "state": STARTING,
        "write_prefix": spec.write_prefix,
        "silver_source": spec.silver_source,
        "windows": [list(window) for window in spec.windows],
        "created_at": now(),
        "started_at": None,
        "finished_at": None,
        "error": None,
        "steps": [],
    }
    if spec.gold_write_prefix is not None:
        document["gold_write_prefix"] = spec.gold_write_prefix
    if spec.kind == "select":
        # The selected ranges, set when the run succeeds (``lake_runs.selection``).
        document["selection"] = None
    return document


def write(path: Path, document: dict) -> None:
    """Replace the file in one step, so a query never reads half a document."""
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def read(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def close_steps(steps: list[dict], finished_at: str | None = None) -> list[dict]:
    """The steps of an ended run: an interrupted one failed, one never started was not run."""
    closed = []
    for step in steps:
        if step["state"] == RUNNING:
            step = {**step, "state": FAILED, "finished_at": finished_at}
        elif step["state"] == PENDING:
            step = {**step, "state": NOT_RUN}
        closed.append(step)
    return closed


def reconcile(document: dict, container: dict | None) -> dict:
    """Correct an unfinished status by what docker reports about the run's container.

    A run whose container was killed (memory cap, reboot, ``docker kill``) cannot record its own
    end. ``container`` is the ``State`` object of ``docker inspect``, ``None`` when it is gone.
    """
    if document["state"] in FINISHED or (container is not None and container.get("Running")):
        return document
    if container is None:
        reason = "the run did not finish and its container no longer exists"
    else:
        reason = f"the container stopped before the run finished (exit {container.get('ExitCode')}"
        reason += ", out of memory killed)" if container.get("OOMKilled") else ")"
    steps = close_steps(document["steps"])
    return {**document, "state": FAILED, "error": reason, "steps": steps}
