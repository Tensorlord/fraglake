#!/usr/bin/env python3
"""Idempotent weekly-windowed full rebuild driver for the dbt-native gold layer.

This is a *standalone host-side* driver. It does NOT modify any dbt project file
and it is NOT part of any dbt selection. It walks the gold history in small
weekly windows and invokes ``dbt`` directly on the host (via subprocess **argument
lists** against the host Python venv dbt), so a full rebuild — or a re-run /
subset after a failure — is safe and reproducible.

Why this is idempotent by construction
---------------------------------------
Every gold mart (``models/marts/gold/gold_*.sql``) is
``materialized='incremental'`` with ``incremental_strategy='append'`` and an
``is_incremental()``-guarded ``pre_hook`` that DELETEs the ``match_date`` window
``[window_start_date, window_end_date]`` before the windowed SELECT re-appends.
So re-running a window clears that window's partitions then re-appends them:
no duplicates, no drift. Every window build is therefore individually idempotent.

The 24 table-intermediates (``gold_*_*``, also ``tag:gold``) are
``materialized='table'`` and are rebuilt for the current window each run.

Why the selector is ``+tag:gold`` (full lineage), NOT bare ``tag:gold``
-----------------------------------------------------------------------
``tag:gold`` covers only the 14 marts + 24 table-intermediates (everything under
``models/marts/``). It does NOT cover the upstream ``gold_stage`` staging the
marts read, and most of that staging is WINDOWED:

* **20 windowed staging TABLES** (``stg_silver_round_events``,
  ``stg_silver_kill_events``, ``stg_silver_damage_events``,
  ``stg_silver_economy_events``, ``stg_silver_event_index``, ``int_clutch_*``,
  …) each apply ``{{ gold_scope_predicate(...) }}`` and materialize as *tables*,
  so they only hold whatever single window they were last built over. They are
  NOT auto-current and MUST be rebuilt per window.
* **4 staging VIEWS** (``team_states`` / ``player_states`` /
  ``player_event_states`` / ``team_event_states``) auto-prune to the requested
  window on read, so they are always current.

Therefore every window selects ``+tag:gold`` (leading ``+``): the ``+`` pulls the
FULL upstream lineage as ancestors, so each window rebuilds its windowed staging
TABLES (and refreshes the views) FIRST, then the intermediates + marts read
correct per-window data, all in DAG order. (dbt never rebuilds ``source()``s, so
silver/bronze are untouched.) Using bare ``tag:gold`` would skip the windowed
staging tables and make the marts read STALE staging -> wrong/empty per-window
data — that is the bug this selector avoids.

Run shape
---------
The intended per-window run shape is::

    dbt build --target duckdb --select +tag:gold --threads 1 \\
        (environment: DBT_WINDOW_START_DATE=<d> DBT_WINDOW_END_DATE=<d>)

(or ``dbt run`` per window + one final ``dbt test`` — see ``--test-each-window``).

Seed materialization
--------------------------------------------
The default verb is ``dbt run``, which never loads dbt **seeds** on its own.
One gold mart (``gold_player_position_density``) reads the
``map_radar_calibration`` seed via ``dbt.ref(...)``, so a raw default-mode run
against a fresh/ephemeral DuckDB file would exit non-zero (seed table missing)
even though every other model/test passes. This driver closes that gap itself:
before the first window, it runs ``dbt seed --target <target>`` ONCE (see
``build_dbt_seed_argv`` / the "Seed materialization" step in :func:`run`), so
every subsequent window's ``dbt run``/``dbt build`` resolves the seed ref
against the SAME DuckDB session -- no separate manual ``dbt seed`` invocation
or container-session choreography is required by the caller.

``--test-each-window`` skips the explicit seed step (redundant, not needed):
``dbt build`` already loads every seed itself, as an ancestor of the
``+tag:gold`` selector, every window.

The seed's *data* is also published to Delta by a
dedicated dbt Python model (``models/marts/gold/map_radar_calibration_delta.py``)
-- dbt-duckdb only ever materializes a seed into the local ``.duckdb`` file,
never to Delta, so without this publish step the seed would never reach the
lake location ``main.gold.map_radar_calibration`` resolves to. There is no
current consumer of that table (it was the Trino Evidence radar page, since
removed; whether the model stays is decided separately).

CRITICAL operational notes (baked into this driver)
---------------------------------------------------
* ``--threads 1`` is **mandatory** (local DuckDB/Delta concurrency constraint).
  The run is serial; ~18 weekly windows x 38 models is a multi-hour run.
* **Only window 1 of an explicit ``--reset`` run uses ``--full-refresh``.** A
  ``--full-refresh`` on any *later* window would re-create every ``tag:gold``
  table from only that window's data, WIPING all previously accumulated
  history. This driver makes that structurally impossible: ``--full-refresh``
  is attached *only* to window 1 of an explicit ``--reset`` run; any run
  WITHOUT ``--reset`` (the default — including ``--start/--end``
  subset/backfill runs) never passes it, so accumulated history cannot be
  wiped accidentally. Re-running ``--reset`` over the full range reproduces
  identical history.
* Always select ``+tag:gold`` (the FULL lineage incl. the windowed staging
  tables) every window — never bare ``tag:gold`` and never just the marts — so
  the windowed staging TABLES rebuild for the current window FIRST, then the
  table-intermediates + marts read correct per-window data (and the
  ``gold_objective_events`` tests do not stale-fail).
* **Pre-Mar-17 windows are expected to carry**
  ``event_state_capture_status = 'unavailable'`` for the 3 event-state marts
  (``gold_player_round_stats``, ``gold_team_round_stats``,
  ``gold_economy_round``): there are no ``player_event_states`` /
  ``team_event_states`` before 2026-03-17. Rows ARE produced via fallback — this
  is not an empty window. Mar-17+ windows resolve to ``exact`` / ``sampled``.

Failure handling
-----------------
On any non-zero dbt exit the driver prints the failure and the EXACT
``--start <window_start>`` command to continue, then STOPS. It never
proceeds to later windows after a failed one (which would leave a silent gap in
the accumulated history).

Offline ``--dry-run``
---------------------
``--dry-run`` is fully offline: it touches no dbt and no storage.
It prints the resolved window list and the exact per-window dbt command (window 1
with ``--full-refresh``, windows 2+ without) so the plan can be reviewed without
the stack running. The ``--start`` / ``--end`` defaults are literal dates
(2026-01-24 / 2026-05-27) precisely so ``--dry-run`` works with nothing running.

``--full-refresh`` is OPT-IN: it is attached *only* to window 1 of an explicit
``--reset`` run. Without ``--reset`` (the default) every run is pure incremental,
so a subset/backfill run can never wipe accumulated history.

Examples
--------
Full rebuild (explicit --reset; window 1 full-refresh, rest incremental)::

    python scripts/rebuild_gold_dbt_weekly.py --reset

Preview the plan offline (no dbt needed)::

    python scripts/rebuild_gold_dbt_weekly.py --dry-run

Backfill / re-run a sub-range (incremental, idempotent partition replacement;
no --reset, so no window full-refreshes — existing history is preserved)::

    python scripts/rebuild_gold_dbt_weekly.py --start 2026-03-17 --end 2026-03-31

Stricter per-window validation (``dbt build`` incl. tests every window)::

    python scripts/rebuild_gold_dbt_weekly.py --test-each-window
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import shutil
import subprocess
import sys
import sysconfig
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Sequence

from cs_platform_common.lake_access import LakeSettings, apply_httpfs_settings, build_secret_ddl

_log = logging.getLogger(__name__)

# Guarded best-effort import: observability (row-count deltas +
# freshness + anomaly signal) is optional. If gold_pipeline.gold_metrics is
# unimportable for any reason (e.g. running from a stripped-down checkout),
# the driver must still build gold — this mirrors delta_scan_count_summary's
# own never-abort contract below.
_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if _PROJECT_ROOT not in sys.path:
    # Running this file as a script puts scripts/ (not the project root) on
    # sys.path, so gold_pipeline would not resolve for the imports below.
    sys.path.insert(0, _PROJECT_ROOT)
try:
    from gold_pipeline.gold_metrics import gold_observability_report
except Exception:  # noqa: BLE001 - best-effort; observability must never block a build
    gold_observability_report = None  # type: ignore[assignment]

# --------------------------------------------------------------------------- #
# Defaults
# --------------------------------------------------------------------------- #
# Literal defaults so --dry-run is fully offline (no storage lookup of min/max
# match_date). Override with --start / --end for a different range.
DEFAULT_START = "2026-01-24"
DEFAULT_END = "2026-05-27"
DEFAULT_WINDOW_DAYS = 7
DEFAULT_THREADS = 1

# Host candidate for the dbt executable: the per-user scripts directory of the
# running interpreter (where `pip install --user dbt-duckdb` puts it). It is
# one of several candidates consulted by resolve_default_dbt_exe below, not
# the sole source of truth. Override via the DBT_EXE env var, rely on PATH
# resolution (shutil.which), or pass --dbt-exe explicitly.
_HOST_DBT_EXE = Path(sysconfig.get_path("scripts", f"{os.name}_user")) / (
    "dbt.exe" if os.name == "nt" else "dbt"
)


def resolve_default_dbt_exe(env, path_exists, which) -> str:  # noqa: ANN001 - deps injected for testability
    """Resolve the default ``dbt`` executable path (pure, dependency-injected).

    Resolution priority (first match wins):

      1. ``env.get("DBT_EXE")`` -- explicit env-var override, if set and
         non-empty.
      2. ``str(_HOST_DBT_EXE)`` -- the per-user scripts-dir candidate,
         if it exists on disk (``path_exists()``).
      3. ``which("dbt")`` -- PATH lookup via ``shutil.which``, if it returns
         a truthy path.
      4. The bare literal ``"dbt"`` as a last resort (relies on PATH at
         invocation time).

    ``path_exists`` plays the role of ``_HOST_DBT_EXE.exists`` and ``which``
    plays the role of ``shutil.which`` so this function can be unit-tested
    without touching the filesystem or PATH. Note the ``--dbt-exe`` CLI flag
    (see argument parser below) always has final say regardless of this
    resolution -- it is applied after this default is computed.
    """
    env_override = env.get("DBT_EXE")
    if env_override:
        return env_override
    if path_exists():
        return str(_HOST_DBT_EXE)
    which_result = which("dbt")
    if which_result:
        return which_result
    return "dbt"


DEFAULT_DBT_EXE = resolve_default_dbt_exe(os.environ, _HOST_DBT_EXE.exists, shutil.which)

# dbt project root — the directory containing dbt_project.yml.
# This script lives at <repo_root>/scripts/rebuild_gold_dbt_weekly.py.
REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PROJECT_DIR = str(REPO_ROOT)

# dbt target (profile output) for gold builds.
DEFAULT_DBT_TARGET = "duckdb"

# The base gold tag (marts + 24 table-intermediates, all under models/marts/).
GOLD_TAG = "tag:gold"
# Mandatory build/test selector. The leading '+' pulls the FULL upstream lineage
# as ancestors: the 20 WINDOWED gold_stage staging TABLES (which hold only their
# last-built window and so MUST be rebuilt per window) + the 4 staging VIEWS
# (auto-current) + the 24 table-intermediates + the 14 marts. Bare ``tag:gold``
# would skip the windowed staging tables, making the marts read stale staging.
# Single source of truth for every per-window build and the final test.
# This driver creates no ``silver_window`` relation and the final test sets no
# window, so no gold_v2 test carries the ``gold`` tag: one would pull the gold_v2
# lineage into this selection.
BUILD_SELECTOR = f"+{GOLD_TAG}"

# The table used for post-window count telemetry (always-present, not event-state-dependent).
# Its path is gold_pipeline.duckdb_paths.gold_delta_path (the shared GOLD_PREFIX rule,
# same as the dbt macro and the python models); the bucket comes from the OVH_S3_BUCKET
# contract variable.
_TELEMETRY_TABLE = "gold_opening_duels"

DATE_FMT = "%Y-%m-%d"

# The environment variables that carry a window to dbt, its models and macros.
WINDOW_START_ENV = "DBT_WINDOW_START_DATE"
WINDOW_END_ENV = "DBT_WINDOW_END_DATE"
WINDOW_ENV_NAMES = (WINDOW_START_ENV, WINDOW_END_ENV)

# Per-window logs live here (next to this script). Created on import-free demand.
LOG_DIR = Path(__file__).resolve().parent / "logs"


# --------------------------------------------------------------------------- #
# Pure window generation (importable + unit-tested; no dbt/DuckDB/storage)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Window:
    """A single inclusive ``[start, end]`` match_date window.

    ``index`` is the 0-based position in the generated sequence. Only index 0 of
    a full / ``--reset`` rebuild is ever eligible for ``--full-refresh``.
    """

    index: int
    start: dt.date
    end: dt.date

    @property
    def start_str(self) -> str:
        return self.start.strftime(DATE_FMT)

    @property
    def end_str(self) -> str:
        return self.end.strftime(DATE_FMT)


def windows(start: dt.date, end: dt.date, window_days: int) -> list[Window]:
    """Generate contiguous, non-overlapping, inclusive ``[ws, we]`` windows.

    Rules
    -----
    * ``we = min(ws + window_days days, end)``  (final window clamps to ``end``).
    * ``next ws = we + 1 day``  (contiguous, no gaps, no overlaps).
    * With the defaults (``window_days=7``) this reproduces the user's example:
      ``2026-01-24..2026-01-31, 2026-02-01..2026-02-08, ...`` — i.e. 8-day
      inclusive weeks (start + 7 days), with the last window clamped to ``end``.

    Edge cases
    ----------
    * ``start == end`` -> a single one-day window ``[start, start]``.
    * ``end < start``  -> an empty list (nothing to do; handled gracefully).
    * ``window_days < 1`` raises ``ValueError`` (would not advance / would loop).

    Parameters
    ----------
    start, end:
        Inclusive overall range bounds.
    window_days:
        Days added to each window start to get its (pre-clamp) end. Must be >= 1.

    Returns
    -------
    list[Window]
        Ordered windows whose union is exactly ``[start, end]`` with no gaps or
        overlaps when ``end >= start``.
    """
    if window_days < 1:
        raise ValueError(f"--window-days must be >= 1 (got {window_days})")
    if end < start:
        return []

    span = dt.timedelta(days=window_days)
    one_day = dt.timedelta(days=1)

    result: list[Window] = []
    ws = start
    index = 0
    while ws <= end:
        we = ws + span
        if we > end:
            we = end
        result.append(Window(index=index, start=ws, end=we))
        ws = we + one_day
        index += 1
    return result


def parse_date(value: str) -> dt.date:
    """Parse a ``YYYY-MM-DD`` string into a ``date`` (argparse type/helper)."""
    try:
        return dt.datetime.strptime(value.strip(), DATE_FMT).date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"invalid date {value!r}; expected YYYY-MM-DD"
        ) from exc


# --------------------------------------------------------------------------- #
# dbt command construction (pure; unit-testable without dbt)
# --------------------------------------------------------------------------- #
def build_dbt_argv(
    window: Window,
    *,
    full_refresh: bool,
    test_each_window: bool,
    threads: int,
    dbt_exe: str,
    target: str,
    selector: str = BUILD_SELECTOR,
) -> list[str]:
    """Build the host-venv dbt subprocess argv for one window (see the window
    note below: the window itself travels in the environment).

    This is the single source of truth for the dbt verb/flags per window:

    * ``--test-each-window`` ON  -> ``dbt build`` (models + tests) every window.
    * ``--test-each-window`` OFF -> ``dbt run`` per window (a single ``dbt test``
      runs once at the end over the full accumulated history).
    * ``--full-refresh`` is included ONLY when ``full_refresh=True`` (window 0 of
      a full / ``--reset`` rebuild). It must never appear on a later window.
    * The window is NOT on the command line: it reaches dbt (and so every model
      and macro) through ``DBT_WINDOW_START_DATE`` / ``DBT_WINDOW_END_DATE`` in
      the subprocess environment (:func:`build_window_env`). ``--vars`` would make
      dbt re-parse the whole project for every window and every phase; an
      environment variable only reparses the files that use it.
    * ``selector`` is the ``--select`` argument. It defaults to
      ``BUILD_SELECTOR`` (``+tag:gold`` — the full gold layer), so every
      whole-layer caller is unchanged. The per-mart reprocess wrappers pass
      their own narrower selector constant to restrict the build to one mart
      family while sharing this single argv builder.

    The returned list is passed directly to ``subprocess`` — no shell involved,
    no path mangling.
    """
    verb = "build" if test_each_window else "run"
    argv = [dbt_exe, verb]
    if full_refresh:
        argv.append("--full-refresh")
    argv.extend(["--target", target])
    argv.extend(["--threads", str(threads)])
    argv.extend(["--select", selector])
    return argv


def build_dbt_test_argv(*, threads: int, dbt_exe: str, target: str) -> list[str]:
    """Build the single final ``dbt test`` argv (default mode only).

    Runs once after all windows over the full accumulated tables (uniqueness,
    not-null, accepted-values, composite keys — all scan full history).
    """
    return [dbt_exe, "test", "--target", target, "--threads", str(threads), "--select", BUILD_SELECTOR]


def build_dbt_parse_argv(*, dbt_exe: str, target: str) -> list[str]:
    """Build the pre-flight ``dbt parse`` argv."""
    return [dbt_exe, "parse", "--target", target]


def build_dbt_seed_argv(*, threads: int, dbt_exe: str, target: str) -> list[str]:
    """Build the one-time ``dbt seed`` argv.

    Materializes every dbt seed (``map_radar_calibration``) into the CURRENT
    DuckDB session/file before any window's ``dbt run``/``dbt build`` executes.
    Run exactly once per driver invocation (not per window): seeds are static
    reference data, not windowed by ``match_date``, so re-loading them per
    window would be wasted work, not a correctness requirement. The ephemeral
    ``cs-gold-dbt`` container's DuckDB file persists for the container's whole
    lifetime (one driver invocation = one container = one ``.duckdb`` file),
    so a single seed load up front is visible to every subsequent window's
    ``dbt.ref("map_radar_calibration")``.
    """
    return [dbt_exe, "seed", "--target", target, "--threads", str(threads)]


def build_window_env(
    base_env: dict[str, str],
    window_start: str,
    window_end: str,
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build the subprocess environment for one window's ``dbt run``/``build``.

    Single choke point for every env var the ``dbt`` python-model subprocess
    needs beyond what it inherits from ``base_env`` (normally ``os.environ``):

    * ``DBT_WINDOW_START_DATE`` / ``DBT_WINDOW_END_DATE`` -- the one place the
      window is handed to dbt. Python models read them through
      ``gold_pipeline.model_bootstrap.require_window_dates()``, SQL models and
      macros through the ``gold_window_*`` macros (``macros/gold_window.sql``).
      Both are always set to this window's values, so a value left in the
      caller's environment never carries over.
    * ``DBT_PARTIAL_PARSE`` -- forced on: every dbt invocation of a run (the
      phases of a window, and later windows) reuses the project parse the first
      one saved in the target directory instead of parsing again; dbt reparses
      only files whose env_var values changed.
    * ``PYTHONPATH`` -- makes ``import gold_pipeline`` resolve inside every
      dbt-python model with ZERO per-model ``sys.path`` mutation.
      dbt is a console-script entry point, so a python model exec'd by
      dbt-duckdb's ``run_python_job`` (loaded via
      ``importlib.util.spec_from_file_location`` on a ``/tmp`` temp file)
      never sees the project root on ``sys.path`` by default. REPO_ROOT (this
      script's own grandparent directory, i.e. the dbt project root
      containing ``gold_pipeline/``) is prepended so it works identically on
      the host venv (``run_gold.sh``) and inside the gold run container
      (where ``lake_runs`` additionally sets the same var). Any existing
      ``PYTHONPATH`` in ``base_env`` is preserved, appended after REPO_ROOT.
    * ``extra_env`` -- optional per-call additions (the v2 driver hands the
      one-time schema evolution request to the first window's terminal phase this
      way). Applied last; ``None`` (every legacy caller) changes nothing.
    """
    existing_pythonpath = base_env.get("PYTHONPATH", "")
    pythonpath = os.pathsep.join(
        p for p in (str(REPO_ROOT), existing_pythonpath) if p
    )
    return {
        **base_env,
        WINDOW_START_ENV: window_start,
        WINDOW_END_ENV: window_end,
        "DBT_PARTIAL_PARSE": "true",
        "PYTHONPATH": pythonpath,
        **(extra_env or {}),
    }


def build_unwindowed_env(base_env: Mapping[str, str]) -> dict[str, str]:
    """Environment for a dbt invocation that must see no window (the final
    full-history ``dbt test``): ``base_env`` without ``DBT_WINDOW_*``, so a window
    exported in the operator's shell cannot narrow it."""
    return {k: v for k, v in base_env.items() if k not in WINDOW_ENV_NAMES}

def resume_command_hint(
    window: Window,
    argv: Sequence[str],
    script: str = "scripts/rebuild_gold_dbt_weekly.py",
) -> str:
    """Build the exact ``--start <ws>`` command to continue after a failure.

    Reuses the invoking ``argv`` (minus any prior ``--reset``)
    and sets ``--start <window.start>`` so the operator can copy-paste.

    Parameters
    ----------
    window:
        The failed window; its ``start_str`` becomes the new ``--start`` value.
    argv:
        The original ``sys.argv`` of the calling script.
    script:
        Relative path to the script to put in the hint.  Defaults to the full
        rebuild driver; reprocess scripts should pass their own ``__file__``
        (or a relative path) so the hint points at the correct entrypoint.
    """
    # Drop the interpreter + script path and any stale reset / prior --start flags.
    passthrough: list[str] = []
    skip_next = False
    for tok in argv[1:]:
        if skip_next:
            skip_next = False
            continue
        if tok == "--start":
            skip_next = True
            continue
        if tok.startswith("--start="):
            continue
        if tok == "--reset":
            # A resume is always all-incremental; never re-trigger full-refresh.
            continue
        passthrough.append(tok)
    rebuilt = " ".join(["python", script, *passthrough, "--start", window.start_str])
    return rebuilt.strip()


# --------------------------------------------------------------------------- #
# Window selection (subset)
# --------------------------------------------------------------------------- #
def select_windows(
    all_windows: Sequence[Window],
    resume_from: dt.date | None,
) -> list[Window]:
    """Filter the full window list down to those that should run.

    ``resume_from`` keeps windows whose ``end >= resume_from`` (i.e. drops
    fully-past windows) so an interrupted run can continue from the window
    covering that date.
    """
    if resume_from is None:
        return list(all_windows)
    return [w for w in all_windows if w.end >= resume_from]


def is_full_refresh_window(
    window: Window,
    *,
    reset: bool,
    resume_from: dt.date | None,
    selected: Sequence[Window],
) -> bool:
    """Decide whether this window gets ``--full-refresh``.

    ``--full-refresh`` is granted ONLY to the very first window of a full
    ``--reset`` rebuild — i.e. ``reset`` is on, there is no ``--resume-from``,
    and this window is index 0 of the selected sequence. This makes a
    history-wiping full-refresh on a later window structurally impossible.
    """
    if not reset:
        return False
    if resume_from is not None:
        return False
    if not selected:
        return False
    return window.index == selected[0].index and window.index == 0


# --------------------------------------------------------------------------- #
# Optional post-window count telemetry via DuckDB delta_scan (best-effort;
# never aborts the run; never called in --dry-run).
# Credentials come from the OVH_S3_* contract used by dbt's profiles.yml.
# --------------------------------------------------------------------------- #
def telemetry_table_path(bucket: str) -> str:
    """``s3://`` path of the telemetry table, honouring ``GOLD_PREFIX``."""
    from gold_pipeline.duckdb_paths import gold_delta_path

    return gold_delta_path(_TELEMETRY_TABLE, bucket=bucket)


def delta_scan_count_summary(window: Window) -> str | None:
    """Return a one-line per-window count summary, or ``None`` on any problem.

    Counts ``gold_opening_duels`` (always-present, not event-state-dependent)
    for the window using a transient DuckDB connection + delta_scan against
    the OVH lake. Best-effort: any failure — missing duckdb package, missing
    env vars, unreachable endpoint, query error — returns ``None`` and never raises.
    Never called in ``--dry-run``.
    """
    try:
        import duckdb  # local import; optional dependency

        settings = LakeSettings.from_environment()
        bucket = settings.bucket

        conn = duckdb.connect()
        conn.execute(build_secret_ddl(settings, secret_name="_gold_telemetry").reveal())
        apply_httpfs_settings(conn)
        count = conn.execute(
            f"SELECT COUNT(*) FROM delta_scan('{telemetry_table_path(bucket)}') "
            f"WHERE match_date BETWEEN DATE '{window.start_str}' "
            f"AND DATE '{window.end_str}'"
        ).fetchone()[0]
        conn.close()
        return f"gold_opening_duels rows in window: {count}"
    except Exception as exc:
        _log.debug(
            "delta_scan telemetry failed for window %s..%s: %s",
            window.start_str,
            window.end_str,
            exc,
        )
        return None


# --------------------------------------------------------------------------- #
# Subprocess helpers
# --------------------------------------------------------------------------- #
def run_streamed(
    argv: Sequence[str],
    log_path: Path,
    cwd: str | None = None,
    env: dict | None = None,
) -> int:
    """Run ``argv``, streaming combined stdout/stderr to console AND a log file.

    Returns the process exit code. The log file is opened in write mode (one log
    per window). Output is line-buffered so the console and log stay in lockstep.

    ``env`` is passed directly to ``Popen``; pass ``{**os.environ, ...extra}`` to
    inject per-window variables (e.g. ``DBT_WINDOW_START_DATE``) while preserving
    the full host environment.
    """
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as log_file:
        proc = subprocess.Popen(
            list(argv),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            cwd=cwd,
            env=env,
        )
        assert proc.stdout is not None
        for line in proc.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            log_file.write(line)
        proc.stdout.close()
        return proc.wait()


def run_quiet(
    argv: Sequence[str],
    cwd: str | None = None,
    env: dict | None = None,
) -> tuple[int, str]:
    """Run ``argv`` capturing combined output; return ``(exit_code, output)``."""
    proc = subprocess.run(
        list(argv),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        cwd=cwd,
        env=env,
    )
    return proc.returncode, proc.stdout


# --------------------------------------------------------------------------- #
# Pre-flight (skipped entirely in --dry-run)
# --------------------------------------------------------------------------- #
def preflight(dbt_exe: str, project_dir: str, target: str) -> bool:
    """Run pre-flight checks. Return True if safe to proceed, else print + False.

    Checks (in order):
      1. dbt executable is reachable (``dbt --version``).
      2. ``dbt parse`` is clean.
    """
    print(f"[preflight] checking dbt executable '{dbt_exe}' ...")
    code, out = run_quiet([dbt_exe, "--version"], cwd=project_dir)
    if code != 0:
        print(
            f"[preflight] FAILED: '{dbt_exe} --version' returned non-zero.\n"
            f"            Ensure the host venv dbt is installed:\n"
            f"              pip install dbt-duckdb\n"
            f"            or set --dbt-exe to the correct path.",
            file=sys.stderr,
        )
        return False
    version_line = out.strip().splitlines()[0] if out.strip() else "(unknown)"
    print(f"[preflight] dbt OK ({version_line})")

    print("[preflight] running 'dbt parse' ...")
    parse_argv = build_dbt_parse_argv(dbt_exe=dbt_exe, target=target)
    code, out = run_quiet(parse_argv, cwd=project_dir)
    if code != 0:
        print(out)
        print(
            "[preflight] FAILED: 'dbt parse' returned a non-zero exit. "
            "Fix the project before rebuilding.",
            file=sys.stderr,
        )
        return False
    print("[preflight] dbt parse OK")
    return True


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
def print_plan(
    selected: Sequence[Window],
    *,
    reset: bool,
    resume_from: dt.date | None,
    test_each_window: bool,
    threads: int,
    dbt_exe: str,
    target: str,
) -> None:
    """Echo the resolved window list + exact per-window dbt argv."""
    mode = "full rebuild (--reset)" if reset and resume_from is None else "incremental"
    if resume_from is not None:
        mode = f"resume from {resume_from.strftime(DATE_FMT)} (all-incremental)"
    verb = "build" if test_each_window else "run"
    print("=" * 78)
    print("Gold weekly rebuild plan")
    print(f"  mode            : {mode}")
    if not test_each_window:
        print(f"  pre-step        : one 'dbt seed --target {target}' (materializes map_radar_calibration)")
    print(f"  per-window verb : dbt {verb}  (select {BUILD_SELECTOR}, --threads {threads})")
    if not test_each_window:
        print(f"  final step      : one 'dbt test --select {BUILD_SELECTOR}' over full history")
    print(f"  windows         : {len(selected)}")
    print(f"  dbt exe         : {dbt_exe}")
    print(f"  target          : {target}")
    print("=" * 78)
    for n, w in enumerate(selected, start=1):
        full_refresh = is_full_refresh_window(
            w, reset=reset, resume_from=resume_from, selected=selected
        )
        argv = build_dbt_argv(
            w,
            full_refresh=full_refresh,
            test_each_window=test_each_window,
            threads=threads,
            dbt_exe=dbt_exe,
            target=target,
        )
        fr_tag = "  [--full-refresh]" if full_refresh else ""
        print(f"\n[window {n}/{len(selected)}] {w.start_str} .. {w.end_str}{fr_tag}")
        print("  argv: " + repr(argv))
    print("\n" + "=" * 78)


def run(args: argparse.Namespace, argv: Sequence[str]) -> int:
    """Main orchestration. Returns a process exit code."""
    all_windows = windows(args.start, args.end, args.window_days)
    if not all_windows:
        print(
            f"No windows to run: end ({args.end}) is before start ({args.start}).",
            file=sys.stderr,
        )
        return 1

    selected = select_windows(all_windows, args.resume_from)
    if not selected:
        print(
            f"No windows to run: --resume-from {args.resume_from} is past the end "
            f"of the range ({args.end}).",
            file=sys.stderr,
        )
        return 1

    print_plan(
        selected,
        reset=args.reset,
        resume_from=args.resume_from,
        test_each_window=args.test_each_window,
        threads=args.threads,
        dbt_exe=args.dbt_exe,
        target=args.target,
    )

    if args.dry_run:
        print("\n--dry-run: no dbt or storage was contacted. Nothing executed.")
        return 0

    # ---- Pre-flight ----
    if not preflight(args.dbt_exe, args.project_dir, args.target):
        return 1

    # ---- Seed materialization ----
    # A default ``dbt run`` per window (test_each_window=False) never loads dbt
    # seeds, so gold_player_position_density's dbt.ref("map_radar_calibration")
    # would fail to resolve on a fresh/ephemeral DuckDB file. Run 'dbt seed' ONCE
    # here, before any window, so the seed is in the SAME DuckDB session every
    # subsequent window's run/build reads from. Skipped when --test-each-window
    # is set: 'dbt build' already loads seeds itself (as an ancestor of the
    # +tag:gold selector) every window, so a separate seed pass would be
    # redundant.
    if not args.test_each_window:
        seed_argv = build_dbt_seed_argv(
            threads=args.threads, dbt_exe=args.dbt_exe, target=args.target
        )
        seed_log_path = LOG_DIR / "rebuild_seed.log"
        print(f"\n{'=' * 78}")
        print("[seed] dbt seed (materializes map_radar_calibration once for this run)")
        print(f"  log: {seed_log_path}")
        print(f"  argv: {seed_argv!r}")
        print("=" * 78)
        seed_code = run_streamed(seed_argv, seed_log_path, cwd=args.project_dir)
        if seed_code != 0:
            print(
                f"\n[seed] dbt seed FAILED (exit {seed_code}). Gold marts that ref a "
                f"seed (e.g. gold_player_position_density -> map_radar_calibration) "
                f"would fail every window. Log: {seed_log_path}",
                file=sys.stderr,
            )
            return seed_code

    # ---- Per-window execution ----
    total = len(selected)
    for n, w in enumerate(selected, start=1):
        full_refresh = is_full_refresh_window(
            w, reset=args.reset, resume_from=args.resume_from, selected=selected
        )
        dbt_argv = build_dbt_argv(
            w,
            full_refresh=full_refresh,
            test_each_window=args.test_each_window,
            threads=args.threads,
            dbt_exe=args.dbt_exe,
            target=args.target,
        )
        log_path = LOG_DIR / f"rebuild_{w.start_str}_{w.end_str}.log"

        fr_tag = "  [--full-refresh]" if full_refresh else ""
        print(f"\n{'=' * 78}")
        print(f"[window {n}/{total}] {w.start_str} .. {w.end_str}{fr_tag}")
        print(f"  log: {log_path}")
        print(f"  argv: {dbt_argv!r}")
        print("=" * 78)

        window_env = build_window_env(os.environ, w.start_str, w.end_str)
        code = run_streamed(dbt_argv, log_path, cwd=args.project_dir, env=window_env)
        if code != 0:
            print(
                f"\n[window {n}/{total}] FAILED (exit {code}). "
                f"Stopping — later windows NOT run (avoids a silent history gap).\n"
                f"  Log: {log_path}\n"
                f"  Fix the cause, then resume from this window with:\n"
                f"    {resume_command_hint(w, argv=sys.argv)}",
                file=sys.stderr,
            )
            return code

        # Best-effort telemetry via delta_scan; never aborts the run.
        summary = delta_scan_count_summary(w)
        if summary:
            print(f"[window {n}/{total}] {summary}")

        # Best-effort observability: per-window row deltas + freshness
        # + anomaly signal per gold table. Guarded at import time above AND
        # here, so any failure (missing dep, unreachable MinIO, bad table)
        # never aborts the run — identical contract to delta_scan_count_summary.
        if gold_observability_report is not None:
            try:
                report = gold_observability_report(w.start_str, w.end_str)
                if report:
                    print(f"[window {n}/{total}] gold observability report:\n{report}")
            except Exception as exc:  # noqa: BLE001 - best-effort; never abort the build
                _log.debug(
                    "gold_observability_report failed for window %s..%s: %s",
                    w.start_str,
                    w.end_str,
                    exc,
                )

    # ---- Final single test pass (default mode only) ----
    if not args.test_each_window:
        print(f"\n{'=' * 78}")
        print(f"[final] dbt test --select {BUILD_SELECTOR} over full accumulated history")
        print("=" * 78)
        test_dbt_argv = build_dbt_test_argv(
            threads=args.threads, dbt_exe=args.dbt_exe, target=args.target
        )
        log_path = LOG_DIR / "rebuild_final_test.log"
        print(f"  log: {log_path}")
        print(f"  argv: {test_dbt_argv!r}")
        code = run_streamed(
            test_dbt_argv,
            log_path,
            cwd=args.project_dir,
            env=build_unwindowed_env(os.environ),
        )
        if code != 0:
            print(
                f"\n[final] dbt test FAILED (exit {code}). The history was built but "
                f"validation did not pass. Log: {log_path}",
                file=sys.stderr,
            )
            return code

    print("\nAll windows complete. Gold history rebuilt successfully.")
    return 0


def run_selector_reprocess(
    selector: str,
    label: str,
    log_prefix: str,
    args: argparse.Namespace,
    *,
    preflighted: bool = False,
) -> int:
    """Per-window REPROCESS loop primitive shared by the single-selector wrappers.

    This is a deliberately NARROWER sibling of :func:`run`: it drives the same
    per-window ``build_dbt_argv`` + ``run_streamed`` loop that the per-mart
    reprocess wrappers (``reprocess_combat_weekly`` / ``reprocess_economy_weekly``
    / ``reprocess_match_summary_weekly``) each used to inline, restricted to a
    single mart-family ``selector``. Unlike :func:`run` it is a pure REPROCESS
    loop: there is **NO final ``dbt test``** and **no ``--full-refresh`` on any
    later window** — ``build_dbt_argv`` still receives ``full_refresh`` from
    :func:`is_full_refresh_window`, which returns ``False`` for every window of a
    non-``--reset`` reprocess run.

    Sequence (mirrors the wrappers' previous inline loop byte-for-byte):
    ``windows()`` -> ``select_windows()`` -> per-window
    ``build_dbt_argv(selector=selector)`` + ``run_streamed`` (log file
    ``reprocess_<log_prefix>_<ws>_<we>.log``) with a
    ``resume_command_hint(script='scripts/reprocess_<log_prefix>_weekly.py')``
    failure hint -> best-effort ``delta_scan_count_summary`` -> best-effort
    ``gold_observability_report``.

    Parameters
    ----------
    selector:
        The dbt ``--select`` selector for this mart family.
    label:
        Human label for the final ``"<label> reprocess complete."`` line
        (e.g. ``"Combat"``, ``"Economy"``, ``"Match-summary"``).
    log_prefix:
        Slug used both for the per-window log file name
        (``reprocess_<log_prefix>_<ws>_<we>.log``) and to reconstruct the
        resume-hint script path (``scripts/reprocess_<log_prefix>_weekly.py``).
    args:
        Parsed CLI namespace (same shape :func:`run` consumes).
    preflighted:
        When ``True`` the caller has already run :func:`preflight`; the primitive
        skips it so it does not double-preflight. When ``False`` the primitive
        runs preflight itself (returning 1 on failure).

    NEW BEHAVIOR — the ONE deliberate delta: this primitive emits the
    best-effort ``gold_observability_report`` per window that the reprocess
    wrappers previously LACKED. It is guarded at import time (module top) AND
    wrapped in try/except here, so any failure (missing dep, unreachable MinIO,
    bad table) prints nothing and NEVER changes the return code — identical
    never-abort contract to ``delta_scan_count_summary`` and to :func:`run`'s own
    observability block. It is never reached on the ``--dry-run`` path because the
    wrappers return before calling this primitive.
    """
    all_windows = windows(args.start, args.end, args.window_days)
    if not all_windows:
        print(
            f"No windows to run: end ({args.end}) is before start ({args.start}).",
            file=sys.stderr,
        )
        return 1

    selected = select_windows(all_windows, args.resume_from)
    if not selected:
        print(
            f"No windows to run: --resume-from {args.resume_from} is past end ({args.end}).",
            file=sys.stderr,
        )
        return 1

    if not preflighted:
        if not preflight(args.dbt_exe, args.project_dir, args.target):
            return 1

    script = f"scripts/reprocess_{log_prefix}_weekly.py"
    total = len(selected)
    for n, w in enumerate(selected, start=1):
        fr = is_full_refresh_window(
            w, reset=args.reset, resume_from=args.resume_from, selected=selected
        )
        dbt_argv = build_dbt_argv(
            w, selector=selector, full_refresh=fr,
            test_each_window=args.test_each_window,
            threads=args.threads, dbt_exe=args.dbt_exe, target=args.target,
        )
        log_path = LOG_DIR / f"reprocess_{log_prefix}_{w.start_str}_{w.end_str}.log"
        fr_tag = "  [--full-refresh]" if fr else ""
        print(f"\n[window {n}/{total}] {w.start_str} .. {w.end_str}{fr_tag}")
        print(f"  log : {log_path}")
        print(f"  argv: {dbt_argv!r}")
        window_env = build_window_env(os.environ, w.start_str, w.end_str)
        code = run_streamed(dbt_argv, log_path, cwd=args.project_dir, env=window_env)
        if code != 0:
            print(
                f"\n[window {n}/{total}] FAILED (exit {code}).\n"
                f"  Log: {log_path}\n"
                f"  Resume with: {resume_command_hint(w, sys.argv, script=script)}",
                file=sys.stderr,
            )
            return code
        summary = delta_scan_count_summary(w)
        if summary:
            print(f"[window {n}/{total}] {summary}")

        # Best-effort observability — the ONE deliberate behavior
        # delta of this task: per-window row deltas + freshness + anomaly signal
        # per gold table. The reprocess wrappers previously did NOT emit this.
        # Guarded at import time (module top) AND here, so any failure (missing
        # dep, unreachable MinIO, bad table) never aborts the reprocess —
        # identical contract to delta_scan_count_summary and run()'s own block.
        if gold_observability_report is not None:
            try:
                report = gold_observability_report(w.start_str, w.end_str)
                if report:
                    print(f"[window {n}/{total}] gold observability report:\n{report}")
            except Exception as exc:  # noqa: BLE001 - best-effort; never abort the build
                _log.debug(
                    "gold_observability_report failed for window %s..%s: %s",
                    w.start_str,
                    w.end_str,
                    exc,
                )

    print(f"\n{label} reprocess complete.")
    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rebuild_gold_dbt_weekly.py",
        description=(
            "Idempotent weekly-windowed full rebuild of the dbt gold layer "
            "(tag:gold). Drives 'dbt build/run' on the host venv, "
            "one weekly match_date window at a time."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Notes:\n"
            "  * --threads is forced to 1 (local DuckDB/Delta concurrency constraint).\n"
            "  * Only window 1 of a full/--reset run uses --full-refresh; a later\n"
            "    --full-refresh would WIPE accumulated history, so it is impossible.\n"
            "  * Always selects +tag:gold (FULL lineage incl. windowed staging\n"
            "    tables) so staging+intermediates rebuild per window before marts.\n"
            "  * --dry-run is fully offline (no dbt/storage).\n"
            "  * The default --start/--end are literal dates so --dry-run works\n"
            "    with nothing running; override them for a different range.\n"
            "  * A one-time 'dbt seed' runs automatically before window 1 (unless\n"
            "    --test-each-window, where 'dbt build' loads seeds itself) so\n"
            "    gold_player_position_density's map_radar_calibration ref resolves\n"
            "    on a fresh/ephemeral DuckDB file."
        ),
    )
    parser.add_argument(
        "--start",
        type=parse_date,
        default=parse_date(DEFAULT_START),
        help=f"Overall range start, YYYY-MM-DD (default: {DEFAULT_START}).",
    )
    parser.add_argument(
        "--end",
        type=parse_date,
        default=parse_date(DEFAULT_END),
        help=f"Overall range end, YYYY-MM-DD (default: {DEFAULT_END}).",
    )
    parser.add_argument(
        "--window-days",
        type=int,
        default=DEFAULT_WINDOW_DAYS,
        help=(
            "Days added to each window start to get its end; next start = end + 1 "
            f"(default: {DEFAULT_WINDOW_DAYS} -> 8-day inclusive weeks)."
        ),
    )
    parser.add_argument(
        "--resume-from",
        type=parse_date,
        default=None,
        metavar="YYYY-MM-DD",
        help=(
            "Skip earlier windows and run all-incremental from the window covering "
            "this date. Never uses --full-refresh (tables already exist)."
        ),
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        default=False,
        help=(
            "Cutover/full rebuild: window 1 uses --full-refresh (DESTRUCTIVE — "
            "recreates all tag:gold tables from window 1, wiping any existing "
            "history). Required for the initial full rebuild; OMIT for safe "
            "incremental subset/backfill/resume runs."
        ),
    )
    parser.add_argument(
        "--no-reset",
        dest="reset",
        action="store_false",
        help=(
            "Explicitly disable --reset (redundant with the default): no window "
            "uses --full-refresh (incremental only)."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the window list + exact dbt commands and exit. Fully offline.",
    )
    parser.add_argument(
        "--test-each-window",
        action="store_true",
        help=(
            "Run 'dbt build' (models + tests) every window. Default: 'dbt run' per "
            "window + a single 'dbt test' over the full history at the end."
        ),
    )
    parser.add_argument(
        "--dbt-exe",
        default=DEFAULT_DBT_EXE,
        help=(
            "Path to the dbt executable on the host venv "
            f"(default: {DEFAULT_DBT_EXE!r})."
        ),
    )
    parser.add_argument(
        "--project-dir",
        default=DEFAULT_PROJECT_DIR,
        help=(
            "dbt project root on the host (directory containing dbt_project.yml) "
            f"(default: repo root, currently {DEFAULT_PROJECT_DIR!r})."
        ),
    )
    parser.add_argument(
        "--target",
        default=DEFAULT_DBT_TARGET,
        help=f"dbt profile target (default: {DEFAULT_DBT_TARGET!r}).",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=DEFAULT_THREADS,
        help=f"dbt threads — MUST be 1 locally (default: {DEFAULT_THREADS}).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.threads != 1:
        print(
            f"[warn] --threads {args.threads} requested but the local DuckDB/Delta "
            "stack requires serial builds; forcing --threads 1.",
            file=sys.stderr,
        )
        args.threads = 1

    return run(args, argv=sys.argv)


if __name__ == "__main__":
    raise SystemExit(main())
