"""Entry point of a run container: execute the steps, one log per step, and record the outcome.

Started by the launcher after the secret files are sourced. The first failed step ends the run;
later windows are recorded as not run. Command output reaches the host only through the redactor,
and the container's own console shows only step names and states. A select run also records the
selected date ranges, read from its redacted log (``lake_runs.selection``).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Mapping
from pathlib import Path

from lake_runs import selection, status, steps
from lake_runs.layout import ContainerLayout
from lake_runs.redaction import Redactor
from lake_runs.spec import RunSpec


def _run_step(step: steps.Step, log_path: Path, redact: Redactor, argv: list[str]) -> int:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            argv,
            cwd=step.cwd,
            env=step.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        for line in process.stdout:
            log.write(redact(line))
            log.flush()
        return process.wait()


def _empty(directory: Path) -> None:
    for entry in directory.iterdir() if directory.is_dir() else []:
        if entry.is_dir() and not entry.is_symlink():
            shutil.rmtree(entry, ignore_errors=True)
        else:
            entry.unlink(missing_ok=True)


def _record_selection(document: dict, layout: ContainerLayout) -> None:
    """Read the selection from the (redacted) log of the select step; without one the run failed."""
    (row,) = document["steps"]
    try:
        log_text = (layout.run_dir / row["log"]).read_text(encoding="utf-8")
        document["selection"] = selection.parse(log_text)
    except selection.SelectionError as exc:
        document["error"] = f"step {row['name']}: {exc}"


def supervise(
    layout: ContainerLayout,
    environ: Mapping[str, str],
    *,
    command: Callable[[list[str]], list[str]] = lambda argv: argv,
) -> int:
    """Run the spec in the run directory. ``command`` maps each planned argv to the one run."""
    status_path = layout.run_dir / "status.json"
    redact = Redactor(environ)
    document = status.read(status_path)

    def record() -> None:
        status.write(status_path, document)

    try:
        spec = RunSpec.read(layout.run_dir / "spec.json")
        planned = steps.plan(spec, layout, environ)
        document.update(
            state=status.RUNNING,
            started_at=status.now(),
            steps=[
                {
                    "name": step.name,
                    "state": status.PENDING,
                    "exit_code": None,
                    "log": f"logs/{number:02d}_{step.name}.log",
                    "started_at": None,
                    "finished_at": None,
                }
                for number, step in enumerate(planned, start=1)
            ],
        )
        record()
        steps.prepare(spec, layout, environ)
        for step, row in zip(planned, document["steps"], strict=True):
            row.update(state=status.RUNNING, started_at=status.now())
            record()
            print(f"step {step.name} started, log {row['log']}", flush=True)
            code = _run_step(step, layout.run_dir / row["log"], redact, command(step.argv))
            for directory in step.discards:
                shutil.rmtree(directory, ignore_errors=True)
            row.update(
                state=status.SUCCEEDED if code == 0 else status.FAILED,
                exit_code=code,
                finished_at=status.now(),
            )
            print(f"step {step.name} {row['state']} (exit {code})", flush=True)
            if code != 0:
                meaning = step.exit_meanings.get(code)
                document["error"] = f"step {step.name} failed with exit {code}" + (
                    f": {meaning}" if meaning else ""
                )
                break
            record()
        if spec.kind == "select" and not document["error"]:
            _record_selection(document, layout)
    except Exception as exc:  # recorded in the status: nobody is attached to see a traceback
        document["error"] = redact(f"{type(exc).__name__}: {exc}")
    finally:
        _empty(layout.work_dir)

    document["steps"] = status.close_steps(document["steps"], status.now())
    document["state"] = status.FAILED if document["error"] else status.SUCCEEDED
    document["finished_at"] = status.now()
    record()
    print(
        f"run {document['state']}" + (f": {document['error']}" if document["error"] else ""),
        flush=True,
    )
    return 0 if document["state"] == status.SUCCEEDED else 1


if __name__ == "__main__":
    sys.exit(supervise(ContainerLayout(), os.environ))
