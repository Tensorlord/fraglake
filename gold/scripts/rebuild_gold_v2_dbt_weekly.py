#!/usr/bin/env python3
"""Windowed rebuild driver for the gold_v2 build chain.

This is the gold_v2 sibling of ``rebuild_gold_dbt_weekly.py``. It walks the
silver history in small match_date windows and invokes ``dbt`` on the host,
selecting **ONLY** ``+tag:gold_v2`` — the legacy ``tag:gold`` layer is FROZEN
(ML reads its 7 tables directly) and is never selected, built, or written by
this driver.

Differences vs the legacy driver (deliberate, documented):

* **Selector is hardcoded** to ``+tag:gold_v2`` (``BUILD_SELECTOR``). There is
  no flag to widen it; the leading ``+`` pulls the v2 int intermediates as
  ancestors, and dbt never rebuilds ``source()``s, so silver is read-only.
* **No ``--reset`` / ``--full-refresh`` and no ``dbt seed`` step.** v2 terminal
  python models write Delta via ``write_gold_delta`` with a
  ``replace_predicate`` on the match_date window (predicate overwrite =
  delete-window-then-append), so every window run is idempotent by
  construction and there is no accumulated-history wipe to guard against.
  dbt-side the models are ``materialized='table'`` in the local DuckDB file
  and rebuilt per window. v2 has no seeds.
* **No final full-history ``dbt test`` pass.** v2 DQ tests are window-scoped
  (specs/_crosscutting.md — the v2 DQ suite runs separately from the frozen
  legacy baseline); unwindowed full-history source tests are rejected by
  convention, so the legacy driver's final unwindowed ``dbt test`` has no v2
  equivalent here. Use ``--test-each-window`` for per-window ``dbt build``.
* **One dbt process per window, two on a Windows host.** A window is built by
  one dbt invocation of ``+tag:gold_v2``: the int models and the terminal
  python models together. On Windows it is built by TWO invocations (two OS
  processes): phase ``int`` (``+tag:gold_v2 --exclude tag:gold_v2_terminal``),
  then phase ``terminal`` (``tag:gold_v2_terminal`` only) in a fresh process
  against the SAME DuckDB file, because a python terminal sharing a process
  with the full int set deterministically SIGSEGVs after its write there
  (native interop: cumulative DuckDB delta_scan S3 read state + delta-rs OVH
  write; not seen on Linux). ``--phase int|terminal`` runs one half on either
  host, to redo part of a window.
* **Concurrency is dbt's.** ``--threads`` (default: ``DBT_THREADS``, else 1)
  lets models that do not depend on each other run at the same time, the
  terminal writes included. Each dbt thread has its own DuckDB cursor, and each
  terminal writes its own table under its own lock file, so a failed write
  fails its model and the run. A lake run sets ``DBT_THREADS`` from the host
  configuration (``gold_dbt_threads``).
* **One parse per run, no preflight.** The driver runs no ``dbt --version`` or
  ``dbt parse`` of its own. The window reaches dbt through ``DBT_WINDOW_START_DATE`` /
  ``DBT_WINDOW_END_DATE`` in the environment (``legacy.build_window_env``), not
  ``--vars``: a changed ``--vars`` value makes dbt re-parse the whole project,
  a changed environment variable reparses only the files that read it. The
  first dbt process parses and saves the parse in the target directory; a
  second phase and every later window reuse it (partial parse is forced on).
  dbt records the env values each file rendered and compile and run render with the
  current environment, so a window never carries over from an earlier run's saved parse.
  A missing dbt executable is reported when the first process is launched; a
  project error surfaces in that first dbt process and fails the window as any
  other failure does.
* **Silver window prefetch before the int models.** Each silver table the int models
  read is read once, limited to the window's dates and to the columns the models use,
  all tables at the same time, into the run's DuckDB file
  (``gold_pipeline.silver_window_prefetch``; ``DBT_DUCKDB_PATH`` names the file). The int
  models read those local tables through the dbt source ``silver_window``. The source of
  the silver tables is the lake, or the local directory of ``--silver-source-dir``.
* **``held_maps`` is rewritten as a whole by every window.** It lists every held map of the
  lake: the model reads ``silver.dq_rejected_maps`` when it writes, from the lake also when
  ``--silver-source-dir`` holds the window, and reads again when another run committed first.
* **No legacy telemetry/observability reads.** The legacy driver's
  ``delta_scan_count_summary`` reads ``warehouse/gold/...`` — a frozen legacy
  path this driver must never touch — so it is not reused.
* **Contract bucket, no literal default (DD18).** v2 terminal writes resolve via
  ``gold_pipeline.duckdb_paths.gold_v2_delta_path`` (bucket: GOLD_V2_BUCKET ->
  OVH_S3_BUCKET, required) and ``gold_pipeline.delta_writer.get_storage_options``
  (the shared ``cs_platform_common.lake_access`` contract). On the VPS,
  ``scripts/with_lake_secrets.sh`` loads the OVH_S3_* vars; the DuckDB S3 secret
  and the silver source reads use the same variables.

A run that builds the int models (not ``--dry-run``, not ``--phase terminal``) needs ``DBT_DUCKDB_PATH``, the
DuckDB file of the run: without it the window's silver prefetch fails and the driver stops.

Run shape (one window)::

    python scripts/rebuild_gold_v2_dbt_weekly.py --start 2026-08-12 --end 2026-08-12

Full-history walk (160 silver partitions, 2026-01-24 .. last ingested date)::

    python scripts/rebuild_gold_v2_dbt_weekly.py

Failure handling mirrors the legacy driver: on any non-zero dbt exit the
driver prints the exact ``--start <window_start>`` resume command and STOPS —
it never proceeds to later windows after a failed one (no silent gaps).

``--dry-run`` is fully offline: it prints the resolved window list and the
exact per-window dbt command without touching dbt or storage.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Callable, Mapping, Sequence

# Sibling-driver import: scripts/ is not a package, so ensure this script's own
# directory is importable before importing the legacy driver module. Idempotent
# and harmless when the dir is already sys.path[0] (normal `python scripts/...`
# invocation); required when a test imports this module by file path.
sys.path.insert(0, str(Path(__file__).resolve().parent))

import rebuild_gold_dbt_weekly as legacy  # noqa: E402

# gold_pipeline.schema_evolution has no third-party imports; REPO_ROOT is the dbt
# project root that contains gold_pipeline/.
sys.path.insert(0, str(legacy.REPO_ROOT))

from gold_pipeline.schema_evolution import (  # noqa: E402
    SCHEMA_EVOLUTION_ENV,
    SCHEMA_EVOLUTION_MODES,
    parse_schema_evolution,
)
from gold_pipeline.silver_window_prefetch import (  # noqa: E402
    SilverWindowSource,
    database_path_from_environment,
    prefetch_into_database,
)

# --------------------------------------------------------------------------- #
# v2 constants
# --------------------------------------------------------------------------- #
# Silver coverage starts 2026-01-24; the default end pins the last partition
# verified present by the silver integrity check (kept literal so
# --dry-run is fully offline/deterministic). Override with --start/--end.
DEFAULT_START = "2026-01-24"
DEFAULT_END = "2026-08-14"
DEFAULT_WINDOW_DAYS = legacy.DEFAULT_WINDOW_DAYS
# The environment variable that gives the dbt thread count when --threads does not (the dbt
# profile reads the same one). Without either, a run is serial.
THREADS_VARIABLE = "DBT_THREADS"
SERIAL_THREADS = "1"

# The ONLY base selector this driver ever uses (AC: driver scoping, NEVER legacy).
GOLD_V2_TAG = "tag:gold_v2"
BUILD_SELECTOR = f"+{GOLD_V2_TAG}"

# SIGSEGV mitigation on Windows: a terminal python model sharing one dbt-duckdb
# process with the full int_* set deterministically SIGSEGVs AFTER its OVH Delta
# write lands (native interop: cumulative DuckDB delta_scan S3 read state +
# delta-rs OVH write; reproduced 4/4 in a repro matrix, root cause not
# required). A Windows host therefore builds every window in TWO processes:
# phase "int" selects BUILD_SELECTOR and EXCLUDES every terminal; phase
# "terminal" selects ONLY GOLD_V2_TERMINAL_TAG (no leading '+': the ints are
# already materialized by phase 1 into the SAME DuckDB file, and pulling
# ancestors here would rebuild the int set inside the terminal process —
# re-creating the exact shared-process condition this split removes). Every
# gold_v2 python model must carry this tag (pinned by
# gold/tests/test_gold_v2_build_chain.py). Linux runs do not crash that way and
# use one process.
GOLD_V2_TERMINAL_TAG = "tag:gold_v2_terminal"
SPLIT_PHASE_PROCESSES = sys.platform == "win32"

# How a ``dbt build`` picks tests. dbt's default (``eager``) selects a
# test when ANY parent is selected, so a legacy-mart test that also reads a
# shared gold_v2 ancestor (a silver source, stg_silver_round_events,
# gold_rejected_maps_keys) runs against a legacy table this driver never builds
# and fails with "Table ... does not exist". ``buildable`` keeps a test only
# when every parent is selected or is an ancestor of a selected node: the
# terminal DQ tests that read int models stay (the int phase built those
# ancestors in the same window), the legacy-mart tests drop. ``cautious`` would
# drop those terminal DQ tests (dq_team_id_in_match_teams among them).
INDIRECT_SELECTION_FLAG = "--indirect-selection"
INDIRECT_SELECTION_MODE = "buildable"

PHASE_INT = "int"
PHASE_TERMINAL = "terminal"
PHASE_BOTH = "both"
PHASE_CHOICES = (PHASE_BOTH, PHASE_INT, PHASE_TERMINAL)


def phases_for(phase: str) -> tuple[str, ...]:
    """The dbt processes of one window for a ``--phase`` value, in order.

    ``both`` (the default) is one process that builds everything; where the
    processes are split (SPLIT_PHASE_PROCESSES) it is int THEN terminal — the
    terminal phase reads the int tables phase 1 just materialized into the
    shared DuckDB file, so the order is load-bearing.
    """
    if phase == PHASE_BOTH:
        return (PHASE_INT, PHASE_TERMINAL) if SPLIT_PHASE_PROCESSES else (PHASE_BOTH,)
    if phase in (PHASE_INT, PHASE_TERMINAL):
        return (phase,)
    raise ValueError(f"unknown phase {phase!r}; expected one of {PHASE_CHOICES}")

LOG_DIR = Path(__file__).resolve().parent / "logs"

SCHEMA_EVOLUTION_FLAG = "--schema-evolution"


def schema_evolution_arg(value: str) -> str:
    """argparse ``type`` for ``--schema-evolution``: validate ``table=mode[,...]``
    and return it in canonical form (the value handed to the dbt subprocess)."""
    try:
        parsed = parse_schema_evolution(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return ",".join(f"{table}={mode}" for table, mode in parsed.items())


def window_extra_env(
    schema_evolution: str | None, *, window_number: int, phase: str
) -> dict[str, str]:
    """Extra env for one dbt invocation: the one-time schema evolution request
    goes to the process of the FIRST selected window that builds the terminals.
    The int models write no Delta, and every later window stays strict."""
    if schema_evolution and window_number == 1 and phase != PHASE_INT:
        return {SCHEMA_EVOLUTION_ENV: schema_evolution}
    return {}


def strip_schema_evolution(argv: Sequence[str]) -> list[str]:
    """Drop ``--schema-evolution`` (both spellings) from an argv, for resume
    hints that point past the first window: those must stay strict unless the
    operator passes the option again."""
    out: list[str] = []
    skip_next = False
    for tok in argv:
        if skip_next:
            skip_next = False
            continue
        if tok == SCHEMA_EVOLUTION_FLAG:
            skip_next = True
            continue
        if tok.startswith(SCHEMA_EVOLUTION_FLAG + "="):
            continue
        out.append(tok)
    return out


def build_dbt_v2_argv(
    window: legacy.Window,
    *,
    phase: str,
    test_each_window: bool,
    threads: int,
    dbt_exe: str,
    target: str,
) -> list[str]:
    """Per-window, per-phase dbt argv for the v2 chain: the legacy builder with
    the v2 selector pinned and ``full_refresh`` structurally disabled (predicate
    overwrite on the Delta side makes window runs idempotent; there is no
    dbt-managed accumulated history to full-refresh).

    ``phase`` is what one dbt process builds (see GOLD_V2_TERMINAL_TAG):

    * ``both``     — ``+tag:gold_v2``: the int and terminal models together.
    * ``int``      — ``+tag:gold_v2 --exclude tag:gold_v2_terminal``: the full
      SQL/int lineage, terminals structurally excluded.
    * ``terminal`` — ``tag:gold_v2_terminal`` (bare, no ``+``): only the python
      terminal models, in a process that never builds the int set.

    With ``test_each_window`` (verb ``build``) every process selects tests with
    ``--indirect-selection buildable`` (see INDIRECT_SELECTION_MODE), so none
    runs a test of a model the chain does not build.
    """
    if phase in (PHASE_BOTH, PHASE_INT):
        selector = BUILD_SELECTOR
    elif phase == PHASE_TERMINAL:
        selector = GOLD_V2_TERMINAL_TAG
    else:
        raise ValueError(
            f"unknown phase {phase!r}; expected one of {PHASE_CHOICES}"
        )
    argv = legacy.build_dbt_argv(
        window,
        full_refresh=False,
        test_each_window=test_each_window,
        threads=threads,
        dbt_exe=dbt_exe,
        target=target,
        selector=selector,
    )
    if phase == PHASE_INT:
        argv.extend(["--exclude", GOLD_V2_TERMINAL_TAG])
    if test_each_window:
        argv.extend([INDIRECT_SELECTION_FLAG, INDIRECT_SELECTION_MODE])
    return argv


def thread_count_arg(value: str) -> int:
    """argparse ``type`` for ``--threads`` and the ``DBT_THREADS`` it defaults to."""
    try:
        threads = int(value)
    except ValueError:
        threads = 0
    if threads < 1:
        raise argparse.ArgumentTypeError(
            f"invalid dbt thread count {value!r} (--threads or {THREADS_VARIABLE}); "
            "expected a whole number of 1 or more"
        )
    return threads


def silver_window_source(args: argparse.Namespace) -> SilverWindowSource:
    """Where the prefetch reads silver: ``--silver-source-dir`` when given, else the lake."""
    if args.silver_source_dir:
        return SilverWindowSource.directory(args.silver_source_dir)
    return SilverWindowSource.lake()


def make_silver_prefetch(
    args: argparse.Namespace,
) -> Callable[[legacy.Window, Mapping[str, str]], None]:
    """The prefetch step of a real run: one call per window, before its int models.

    It gets the environment of the window's dbt process (``legacy.build_window_env``): the same
    ``DBT_WINDOW_*`` dates, ``DBT_DUCKDB_PATH`` and lake settings dbt sees, so the prefetch and
    the int models that read its tables always work on the same window and the same file.
    """
    source = silver_window_source(args)

    def prefetch(window: legacy.Window, environ: Mapping[str, str]) -> None:
        tables = prefetch_into_database(
            database_path_from_environment(environ),
            source,
            window.start_str,
            window.end_str,
            environ=environ,
        )
        print(f"  silver window prefetch: {len(tables)} tables from {source.describe()}")
        for item in sorted(tables, key=lambda table: -table.seconds):
            print(f"    {item.table:<26} {item.rows:>10} rows {item.seconds:7.1f} s")

    return prefetch


def run(
    args: argparse.Namespace,
    argv: Sequence[str],
    *,
    prefetch: Callable[[legacy.Window, Mapping[str, str]], None] | None = None,
) -> int:
    """Main orchestration. Returns a process exit code.

    ``prefetch`` reads the window's silver into the run's DuckDB file; it runs before the
    process of every window that builds the int models, with the environment of that process
    (``DBT_WINDOW_*`` included); ``main`` passes ``make_silver_prefetch``, the int models need
    its tables. A failure of it stops the run like a failed dbt process.
    """
    all_windows = legacy.windows(args.start, args.end, args.window_days)
    if not all_windows:
        print(
            f"No windows to run: end ({args.end}) is before start ({args.start}).",
            file=sys.stderr,
        )
        return 1

    selected = legacy.select_windows(all_windows, args.resume_from)
    if not selected:
        print(
            f"No windows to run: --resume-from {args.resume_from} is past the end "
            f"of the range ({args.end}).",
            file=sys.stderr,
        )
        return 1

    # ---- Plan echo ----
    verb = "build" if args.test_each_window else "run"
    phases = phases_for(args.phase)
    print("=" * 78)
    print("gold_v2 windowed build plan (parallel prefix warehouse/gold_v2/, DD18)")
    print("  selector        : +tag:gold_v2 ONLY — legacy tag:gold is frozen, never selected")
    if len(phases) > 1:
        print("  process split   : two-phase per window — int phase excludes "
              "tag:gold_v2_terminal, terminal phase selects ONLY tag:gold_v2_terminal "
              "(separate dbt process, same DuckDB file)")
    else:
        print("  process split   : none — one dbt process per window")
    print(f"  phases          : {', '.join(phases)}")
    print("  window          : DBT_WINDOW_START_DATE / DBT_WINDOW_END_DATE in the environment "
          "(no --vars); one project parse, reused by every later dbt process")
    print(f"  silver source   : {silver_window_source(args).describe()} (prefetched before the int models)")
    print(f"  per-window verb : dbt {verb}  (--threads {args.threads})")
    print("  reset/full-refresh : N/A (predicate overwrite per window is idempotent)")
    print(f"  windows         : {len(selected)}")
    schema_evolution = args.schema_evolution
    if schema_evolution:
        print(
            f"  schema evolution: {schema_evolution} (one-time; terminal models of "
            f"the first selected window only, {SCHEMA_EVOLUTION_ENV})"
        )
        if phases == (PHASE_INT,):
            print(
                "  [warn] --schema-evolution has no effect: no terminal phase selected",
                file=sys.stderr,
            )
    print(f"  dbt exe         : {args.dbt_exe}")
    print(f"  target          : {args.target}")
    print("=" * 78)
    for n, w in enumerate(selected, start=1):
        print(f"\n[window {n}/{len(selected)}] {w.start_str} .. {w.end_str}")
        for phase in phases:
            dbt_argv = build_dbt_v2_argv(
                w,
                phase=phase,
                test_each_window=args.test_each_window,
                threads=args.threads,
                dbt_exe=args.dbt_exe,
                target=args.target,
            )
            print(f"  [{phase} phase] argv: " + repr(dbt_argv))
            for key, value in window_extra_env(
                schema_evolution, window_number=n, phase=phase
            ).items():
                print(f"  [{phase} phase] env : {key}={value}")
    print("\n" + "=" * 78)

    if args.dry_run:
        print("\n--dry-run: no dbt or storage was contacted. Nothing executed.")
        return 0

    # ---- Per-window execution: the window's dbt processes, in order ----
    total = len(selected)
    for n, w in enumerate(selected, start=1):
        for phase in phases:
            dbt_argv = build_dbt_v2_argv(
                w,
                phase=phase,
                test_each_window=args.test_each_window,
                threads=args.threads,
                dbt_exe=args.dbt_exe,
                target=args.target,
            )
            log_path = LOG_DIR / f"rebuild_gold_v2_{phase}_{w.start_str}_{w.end_str}.log"

            print(f"\n{'=' * 78}")
            print(f"[window {n}/{total}] {w.start_str} .. {w.end_str} [{phase} phase]")
            print(f"  log: {log_path}")
            print(f"  argv: {dbt_argv!r}")
            print("=" * 78)

            # Only the CLI option may set the request: a value already present in
            # the operator's shell must not leak into windows that should be strict.
            inherited_env = {
                k: v for k, v in os.environ.items() if k != SCHEMA_EVOLUTION_ENV
            }
            window_env = legacy.build_window_env(
                inherited_env,
                w.start_str,
                w.end_str,
                extra_env=window_extra_env(
                    schema_evolution, window_number=n, phase=phase
                ),
            )
            code = 0
            if phase != PHASE_TERMINAL and prefetch is not None:
                try:
                    prefetch(w, window_env)
                except Exception as exc:  # any failure stops the run: the int models need the tables
                    print(
                        f"  silver window prefetch FAILED: {type(exc).__name__}: {exc}",
                        file=sys.stderr,
                    )
                    code = 1
            if code == 0:
                try:
                    code = legacy.run_streamed(
                        dbt_argv, log_path, cwd=args.project_dir, env=window_env
                    )
                except FileNotFoundError:
                    # No preflight ``dbt --version``: the first window's launch finds out.
                    print(
                        f"cannot start {args.dbt_exe!r} in {args.project_dir!r}: the dbt "
                        "executable or the project directory does not exist. Install "
                        "dbt-duckdb in the active environment or pass --dbt-exe / --project-dir.",
                        file=sys.stderr,
                    )
                    return 1
            if code != 0:
                # Only a retry of the first window may repeat the one-time request.
                resume_argv = (
                    list(argv) if n == 1 else strip_schema_evolution(argv)
                )
                print(
                    f"\n[window {n}/{total}] {phase} phase FAILED (exit {code}). "
                    f"Stopping — later windows NOT run (avoids a silent history gap).\n"
                    f"  Log: {log_path}\n"
                    f"  Fix the cause, then resume from this window with:\n"
                    f"    {legacy.resume_command_hint(w, argv=resume_argv, script='scripts/rebuild_gold_v2_dbt_weekly.py')}",
                    file=sys.stderr,
                )
                return code

    print("\nAll windows complete. gold_v2 build finished successfully.")
    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rebuild_gold_v2_dbt_weekly.py",
        description=(
            "Windowed rebuild driver for the gold_v2 chain (+tag:gold_v2 ONLY; "
            "legacy tag:gold is frozen). Writes the parallel "
            "warehouse/gold_v2/ prefix with explicit OVH bucket defaults."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Notes:\n"
            "  * --threads: models that do not depend on each other build and\n"
            "    write at the same time (default: DBT_THREADS, else 1).\n"
            "  * One dbt process per window; on Windows the int models and\n"
            "    the terminal (python) models run in SEPARATE processes.\n"
            "    --phase int|terminal runs only one half (composable).\n"
            "  * No --reset/--full-refresh: write_gold_delta predicate overwrite\n"
            "    makes every window run idempotent.\n"
            "  * No final full-history 'dbt test': v2 DQ tests are window-scoped\n"
            "    and run separately; use --test-each-window for per-window build.\n"
            "  * --dry-run is fully offline (no dbt/storage).\n"
        ),
    )
    parser.add_argument(
        "--start",
        type=legacy.parse_date,
        default=legacy.parse_date(DEFAULT_START),
        help=f"Overall range start, YYYY-MM-DD (default: {DEFAULT_START}, first silver partition).",
    )
    parser.add_argument(
        "--end",
        type=legacy.parse_date,
        default=legacy.parse_date(DEFAULT_END),
        help=f"Overall range end, YYYY-MM-DD (default: {DEFAULT_END}, last verified silver partition).",
    )
    parser.add_argument(
        "--window-days",
        type=int,
        default=DEFAULT_WINDOW_DAYS,
        help=(
            "Days added to each window start to get its end; next start = end + 1 "
            f"(default: {DEFAULT_WINDOW_DAYS} -> 8-day inclusive weeks, sized to fit "
            "the DuckDB envelope against player_states)."
        ),
    )
    parser.add_argument(
        "--resume-from",
        type=legacy.parse_date,
        default=None,
        metavar="YYYY-MM-DD",
        help=(
            "Skip earlier windows and continue from the window covering this date."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the window list + exact dbt commands and exit. Fully offline.",
    )
    parser.add_argument(
        "--phase",
        choices=PHASE_CHOICES,
        default=PHASE_BOTH,
        help=(
            "What to build per window: 'both' (default) builds the int subset "
            "and the terminal (python) models, in one dbt process (on Windows: "
            "two separate processes); 'int' / 'terminal' run only that half "
            "(composable, e.g. to re-run just the terminal write after fixing "
            "a model)."
        ),
    )
    parser.add_argument(
        SCHEMA_EVOLUTION_FLAG,
        type=schema_evolution_arg,
        default=None,
        metavar="TABLE=MODE[,TABLE=MODE...]",
        help=(
            "One-time Delta schema evolution for the named tables "
            f"(modes: {', '.join(SCHEMA_EVOLUTION_MODES)}). Applies to the terminal "
            "models of the FIRST selected window only; every later window stays "
            "strict, and a --resume-from run is strict unless this is passed "
            "again. 'merge' adds columns (a renamed column leaves the old one "
            "behind); 'overwrite' replaces the table schema. Other partitions "
            "read NULL in new columns until rewritten. Without this option every "
            "write is strict."
        ),
    )
    parser.add_argument(
        "--silver-source-dir",
        default=None,
        metavar="DIR",
        help=(
            "Read the silver window from the Delta tables in this local directory "
            "(DIR/<table>) instead of the lake; for a run that has just written the window "
            "itself. Default: the lake silver path."
        ),
    )
    parser.add_argument(
        "--test-each-window",
        action="store_true",
        help="Run 'dbt build' (models + tests) every window instead of 'dbt run'.",
    )
    parser.add_argument(
        "--dbt-exe",
        default=legacy.DEFAULT_DBT_EXE,
        help=f"Path to the dbt executable (default: {legacy.DEFAULT_DBT_EXE!r}).",
    )
    parser.add_argument(
        "--project-dir",
        default=legacy.DEFAULT_PROJECT_DIR,
        help="dbt project root (directory containing dbt_project.yml).",
    )
    parser.add_argument(
        "--target",
        default=legacy.DEFAULT_DBT_TARGET,
        help=f"dbt profile target (default: {legacy.DEFAULT_DBT_TARGET!r}).",
    )
    parser.add_argument(
        "--threads",
        type=thread_count_arg,
        # A string default goes through ``type``, so a bad DBT_THREADS is refused too.
        default=os.environ.get(THREADS_VARIABLE, SERIAL_THREADS),
        help=f"dbt threads (default: {THREADS_VARIABLE}, else {SERIAL_THREADS}).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    return run(args, argv=sys.argv, prefetch=make_silver_prefetch(args))


if __name__ == "__main__":
    raise SystemExit(main())
