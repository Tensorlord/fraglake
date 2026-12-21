"""Lake runs from Airflow: start a ``lake_runs`` run, wait for its end, prune old run containers.

The lake DAGs (``cs2_silver_duckdb``, ``cs2_gold_v2_pipeline``) never start a container themselves.
They call ``python -m lake_runs`` of the delivered release (``<base_dir>/current``, on the task
process's ``PYTHONPATH``), the same one path, lock and commit-pinned images as a run started by hand.

The host configuration is the file ``CS_PLATFORM_HOST_CONFIG`` names in the task process: a task takes
no ``--config`` argument. Unset or unreadable, the task fails naming the variable.

Several runs: the pool ``lake_runs`` has as many slots as the host configuration's
``max_concurrent_runs`` (``AIRFLOW_LAKE_RUNS_POOL_SLOTS`` of ``airflow-host.env``). A silver window
task takes one slot and watches one run, so that many windows are built at once and a finished window
frees its slot for the next. Every other task of the pool takes all of them, so it never runs beside a
window task or beside each other. The DAG files read the number when they are parsed
(:func:`host_max_concurrent_runs`).

Outcomes of one run, by the exit codes of ``lake_runs/cli.py``:

- ``start`` exit 2 while another lake run is active: :class:`LakeRunRefused`, an ordinary
  ``AirflowException``, so the task is retried after its ``retry_delay`` until the retry budget ends.
  The message names the active runs. Exit 2 with no active run is a bad request (scratch name,
  window, config): it fails without retry, with ``lake_runs``' own reason.
- ``start`` exit 1 (the container could not start) or a run that ends ``failed``: the task fails
  without retry (``AirflowFailException``) naming the run id and its log directory.
- After a run ends, ``prune --keep 20`` removes older finished run containers; a failed prune is
  logged and does not change the task's outcome. Tasks that end at once may prune at once: ``prune``
  holds the start lock of ``lake_runs``, so one follows the other, and it records the end of a run in
  its status file before it removes the container.
- The poll loop stops at its time budget, the task's ``execution_timeout`` less two poll intervals,
  naming the run, which keeps running on the host; a retry's start is refused until it ends.

Write targets: a DAG writes a live prefix only through :func:`silver_gold_window_args` and
:func:`gold_args`, and only when the run's ``scratch`` Param is empty; a set ``scratch`` always
becomes ``--scratch NAME``. Asset events (:func:`publish_windows`) are emitted for live runs only,
so a scratch run never triggers live maintenance.
"""

from __future__ import annotations

import importlib.util
import json
import logging
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException
from airflow.sdk import Asset

log = logging.getLogger(__name__)

# The Airflow pool of every task that runs a lake run or writes the lake, with max_concurrent_runs
# slots (airflow-init).
LAKE_RUNS_POOL = "lake_runs"

# Emitted by cs2_silver_duckdb after live silver windows were built.
SILVER_WINDOWS = Asset("lake://silver/windows")
# Emitted by cs2_silver_duckdb and cs2_gold_v2_pipeline after live gold_v2 windows were built;
# schedules maintenance.
GOLD_V2_WINDOWS = Asset("lake://gold_v2/windows")
# Key of the event extra: the built windows as [[from, to], ...], inclusive ISO dates.
WINDOWS_EXTRA_KEY = "windows"

# Finished run containers kept by the prune after each run (spec: the newest 20).
PRUNE_KEEP = 20
# A run's end is seen at most one status call plus this interval after it happens (the end must show
# within 5 s). Each poll is one short ``lake_runs status`` call that reads the run's status file and asks
# docker, so a short fixed interval costs little; the budget in :func:`poll_budget` follows from it.
POLL_INTERVAL = timedelta(seconds=2)
# One lake_runs call (start, status, prune) takes seconds: it holds the start lock and asks docker.
COMMAND_TIMEOUT = timedelta(minutes=10)

# lake_runs/cli.py exit codes.
EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2
EXIT_RUNNING = 3
SUCCEEDED = "succeeded"
FAILED = "failed"
FINISHED = (SUCCEEDED, FAILED)

# lake_runs/targets.py: the live prefixes typed out and the live silver source.
LIVE_SILVER_PREFIX = "silver"
LIVE_GOLD_V2_PREFIX = "warehouse/gold_v2"
LIVE_SOURCE = "live"

Window = list[str]


class LakeRunRefused(AirflowException):
    """The host takes no further lake run now; the task is retried after its retry delay."""


class LakeRunFailed(AirflowFailException):
    """The run could not start or ended failed; retrying the same request would not help."""


def release_root() -> Path:
    """The release whose ``lake_runs`` is importable: ``<base_dir>/current`` in the stack."""
    spec = importlib.util.find_spec("lake_runs")
    if spec is None or spec.origin is None:
        raise AirflowFailException(
            "lake_runs is not importable: the release root must be on PYTHONPATH "
            "(set by the compose file of the stack)"
        )
    return Path(spec.origin).resolve().parent.parent


def _host_config():
    """``(path, configuration)`` of the file ``CS_PLATFORM_HOST_CONFIG`` names, read by the release's loader."""
    # Imported here: a DAG file that imports this module only for its assets needs no release on PYTHONPATH.
    from platform_release.host_config import ConfigError, load_host_config

    try:
        return load_host_config(None)
    except ConfigError as exc:
        raise AirflowFailException(str(exc)) from exc


def host_max_concurrent_runs() -> int:
    """How many lake runs of one kind the host runs at once (``max_concurrent_runs``).

    Also the number of slots of the pool ``lake_runs``: a DAG file that takes the pool calls this when
    it is parsed, so without a readable host configuration it does not import, and the import error
    names ``CS_PLATFORM_HOST_CONFIG``.
    """
    return _host_config()[1].max_concurrent_runs


def host_config_path() -> str:
    """The host configuration ``CS_PLATFORM_HOST_CONFIG`` names, checked by the release's loader."""
    path, _ = _host_config()
    # Absolute: lake_runs runs with the release root as its working directory.
    path = str(Path(path).absolute())
    log.info("host configuration %s", path)
    return path


def poll_budget(execution_timeout: timedelta | None) -> timedelta:
    """How long a task waits for its run: its execution timeout less two poll intervals."""
    if execution_timeout is None:
        raise AirflowFailException("a lake run task needs an execution_timeout to bound its poll loop")
    return execution_timeout - 2 * POLL_INTERVAL


@dataclass(frozen=True)
class StartedRun:
    run_id: str
    status_path: str
    logs_path: str


@dataclass(frozen=True)
class LakeRuns:
    """``lake_runs`` as a command: ``command`` is everything before the subcommand."""

    command: Sequence[str]
    cwd: Path | None = None
    poll_interval: float = POLL_INTERVAL.total_seconds()
    sleep: Callable[[float], None] = field(default=time.sleep, repr=False)
    clock: Callable[[], float] = field(default=time.monotonic, repr=False)

    @classmethod
    def from_release(cls) -> LakeRuns:
        root = release_root()
        config = host_config_path()
        return cls(command=(sys.executable, "-m", "lake_runs", "--config", config), cwd=root)

    def _call(self, args: Sequence[str]) -> subprocess.CompletedProcess:
        argv = [*self.command, *args]
        try:
            return subprocess.run(
                argv,
                cwd=self.cwd,
                capture_output=True,
                text=True,
                timeout=COMMAND_TIMEOUT.total_seconds(),
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise AirflowException(f"lake_runs {' '.join(args[:2])} did not answer: {exc}") from exc

    @staticmethod
    def _document(result: subprocess.CompletedProcess, what: str) -> dict:
        try:
            return json.loads(result.stdout)
        except ValueError as exc:
            raise AirflowException(
                f"lake_runs {what} printed no JSON document (exit {result.returncode}): "
                f"{result.stderr.strip()}"
            ) from exc

    def active_runs(self) -> list[str]:
        """Run ids of every run that has not ended, as ``lake_runs status`` reports them."""
        result = self._call(["status"])
        if result.returncode != EXIT_OK:
            return []
        runs = self._document(result, "status").get("runs", [])
        return [run["run_id"] for run in runs if run.get("state") not in FINISHED]

    def start(self, args: Sequence[str]) -> StartedRun:
        result = self._call(args)
        reason = result.stderr.strip()
        if result.returncode == EXIT_REFUSED:
            active = self.active_runs()
            if active:
                raise LakeRunRefused(
                    f"lake_runs refused the start while lake run {', '.join(active)} is active; "
                    f"retrying later ({reason})"
                )
            raise LakeRunFailed(f"lake_runs refused the request: {reason}")
        if result.returncode != EXIT_OK:
            raise LakeRunFailed(f"lake_runs could not start the run (exit {result.returncode}): {reason}")
        document = self._document(result, "start")
        run = StartedRun(document["run_id"], document["status"], document["logs"])
        log.info("lake run %s started; status %s, logs %s", run.run_id, run.status_path, run.logs_path)
        return run

    def status(self, run_id: str) -> dict:
        result = self._call(["status", run_id])
        if result.returncode not in (EXIT_OK, EXIT_FAILED, EXIT_RUNNING):
            raise AirflowException(
                f"lake_runs status {run_id} failed (exit {result.returncode}): {result.stderr.strip()}"
            )
        return self._document(result, f"status {run_id}")

    def wait(self, run: StartedRun, timeout: timedelta) -> dict:
        """Poll until the run has ended or ``timeout`` has passed; its status document."""
        deadline = self.clock() + timeout.total_seconds()
        while True:
            document = self.status(run.run_id)
            if document.get("state") in FINISHED:
                return document
            if self.clock() + self.poll_interval > deadline:
                raise AirflowException(
                    f"lake run {run.run_id} is still {document.get('state')} after {timeout}; it keeps "
                    f"running on the host (status {run.status_path}, logs {run.logs_path})"
                )
            self.sleep(self.poll_interval)

    def prune(self) -> None:
        result = self._call(["prune", "--keep", str(PRUNE_KEEP)])
        if result.returncode != EXIT_OK:
            log.warning("lake_runs prune failed (exit %s): %s", result.returncode, result.stderr.strip())
        else:
            log.info("lake_runs prune: %s", result.stdout.strip())

    def run(self, args: Sequence[str], timeout: timedelta) -> dict:
        """Start a run, wait for its end, prune; the status document of a succeeded run."""
        run = self.start(args)
        document = self.wait(run, timeout)
        self.prune()
        if document["state"] != SUCCEEDED:
            raise LakeRunFailed(
                f"lake run {run.run_id} failed: {document.get('error')} "
                f"(status {run.status_path}, logs {run.logs_path})"
            )
        log.info("lake run %s succeeded", run.run_id)
        return document


# ---------------------------------------------------------------------------
# Windows
# ---------------------------------------------------------------------------
def _date_param(params: Mapping, name: str) -> date | None:
    value = str(params.get(name) or "").strip()
    if not value:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise AirflowFailException(f"{name} {value!r} is not a date (YYYY-MM-DD)") from exc


def _date_range(params: Mapping) -> tuple[date | None, date | None]:
    start, end = _date_param(params, "start_date"), _date_param(params, "end_date")
    if start is not None and end is not None and start > end:
        raise AirflowFailException(f"start_date {start} is after end_date {end}")
    return start, end


def _window_text(window: Sequence[str]) -> str:
    return f"{window[0]}:{window[1]}"


def split_windows(ranges: Iterable[tuple[date, date]], window_days: int) -> list[Window]:
    """Each inclusive range cut into windows of at most ``window_days`` days, in order."""
    windows = []
    for first, last in ranges:
        start = first
        while start <= last:
            end = min(start + timedelta(days=window_days - 1), last)
            windows.append([start.isoformat(), end.isoformat()])
            start = end + timedelta(days=1)
    return windows


def selection_ranges(document: Mapping) -> list[tuple[date, date]]:
    """The ``selection`` of a succeeded select run's status (``lake_runs/selection.py``)."""
    selection = document.get("selection")
    if not isinstance(selection, list):
        raise LakeRunFailed(f"select run {document.get('run_id')} has no selection in its status")
    return [(date.fromisoformat(item["from"]), date.fromisoformat(item["to"])) for item in selection]


def select_args(mode: str, limits: tuple[date, date] | None) -> list[str]:
    args = ["start", "select", "--mode", mode, "--silver", LIVE_SOURCE]
    if limits is not None:
        args += ["--window", f"{limits[0].isoformat()}:{limits[1].isoformat()}"]
    return args


def resolve_silver_windows(lake_runs: LakeRuns, params: Mapping, timeout: timedelta) -> list[Window]:
    """The silver windows of a run: an explicit range, or the dates a select run chose.

    Both ``start_date`` and ``end_date`` without ``backfill``: exactly that range. Otherwise a
    select run against live silver (``incremental``, or ``backfill`` with the two dates as limits)
    chooses the dates. Every range is cut into ``window_days`` windows.
    """
    start, end = _date_range(params)
    backfill = bool(params.get("backfill"))
    window_days = int(params.get("window_days") or 0)
    if window_days < 1:
        raise AirflowFailException(f"window_days must be 1 or more, got {window_days}")
    if (start is None) != (end is None):
        raise AirflowFailException(
            "set both start_date and end_date (a range, or with backfill the selection limits) or neither"
        )
    if start is not None and end is not None and not backfill:
        return split_windows([(start, end)], window_days)
    limits = (start, end) if start is not None and end is not None else None
    mode = "backfill" if backfill else "incremental"
    document = lake_runs.run(select_args(mode, limits), timeout)
    ranges = selection_ranges(document)
    windows = split_windows(ranges, window_days)
    log.info("selection: %d range(s), %d window(s): %s", len(ranges), len(windows), windows)
    return windows


def _write_target(scratch: str, live_prefix: str) -> list[str]:
    """``--scratch NAME`` whenever a scratch name is set; the live prefix only without one."""
    return ["--scratch", scratch] if scratch else ["--write-live", live_prefix]


def silver_gold_window_args(window: Sequence[str], scratch: str) -> list[str]:
    """One run that builds silver and then gold_v2 of the window: both live prefixes or one scratch."""
    scratch = (scratch or "").strip()
    target = _write_target(scratch, LIVE_SILVER_PREFIX)
    if not scratch:
        target += ["--write-live-gold", LIVE_GOLD_V2_PREFIX]
    return ["start", "silver-gold", *target, "--window", _window_text(window)]


def resolve_gold_windows(params: Mapping, today: date) -> list[Window]:
    """The window of the run's Params.

    A run without dates builds yesterday (UTC); a missing start or end is yesterday.
    """
    yesterday = today - timedelta(days=1)
    start, end = _date_range(params)
    start, end = start or yesterday, end or yesterday
    if start > end:
        raise AirflowFailException(f"start_date {start} is after end_date {end}")
    return [[start.isoformat(), end.isoformat()]]


def gold_args(windows: Sequence[Sequence[str]], params: Mapping) -> list[str]:
    """One gold run over all windows; live gold only from live silver and without scratch."""
    scratch = str(params.get("scratch") or "").strip()
    silver = str(params.get("silver") or LIVE_SOURCE).strip()
    if not scratch and silver != LIVE_SOURCE:
        raise AirflowFailException(
            f"silver {silver!r} needs a scratch target: live gold_v2 is built from live silver only"
        )
    args = ["start", "gold", *_write_target(scratch, LIVE_GOLD_V2_PREFIX), "--silver", silver]
    for window in windows:
        args += ["--window", _window_text(window)]
    if params.get("test_each_window"):
        args.append("--test")
    return args


def publish_windows(asset: Asset, windows: Sequence[Sequence[str]], scratch: str, outlet_events) -> list:
    """Attach the built windows to the asset event; skip (no event) for scratch or no windows."""
    if (scratch or "").strip():
        raise AirflowSkipException(f"scratch run {scratch!r}: no {asset.uri} event")
    if not windows:
        raise AirflowSkipException(f"no window was built: no {asset.uri} event")
    built = [list(window) for window in windows]
    outlet_events[asset].extra = {WINDOWS_EXTRA_KEY: built}
    log.info("%s event with %d window(s): %s", asset.uri, len(built), built)
    return built
