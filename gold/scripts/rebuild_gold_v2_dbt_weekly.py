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
* **Two-phase process split per window.** Every window is
  built by TWO separate dbt invocations (two OS processes): phase ``int``
  builds the full SQL/int subset (``+tag:gold_v2 --exclude
  tag:gold_v2_terminal``), then phase ``terminal`` builds ONLY the terminal
  python models (``tag:gold_v2_terminal``) in a fresh process against the SAME
  DuckDB file phase 1 just materialized into. A python terminal sharing a
  process with the full int set deterministically SIGSEGVs post-write on
  Windows (repro matrix, 4/4; native interop: cumulative DuckDB
  delta_scan S3 read state + delta-rs OVH write) — the split makes that
  sharing structurally impossible. ``--phase int|terminal`` keeps each half
  independently composable.
* **No legacy telemetry/observability reads.** The legacy driver's
  ``delta_scan_count_summary`` reads ``warehouse/gold/...`` — a frozen legacy
  path this driver must never touch — so it is not reused.
* **Contract bucket, no literal default (DD18).** v2 terminal writes resolve via
  ``gold_pipeline.duckdb_paths.gold_v2_delta_path`` (bucket: GOLD_V2_BUCKET ->
  OVH_S3_BUCKET, required) and ``gold_pipeline.delta_writer.get_storage_options``
  (the shared ``cs_platform_common.lake_access`` contract). On the VPS,
  ``scripts/with_lake_secrets.sh`` loads the OVH_S3_* vars; the DuckDB S3 secret
  and the silver source reads use the same variables.

Run shape (one window, threads forced to 1 — single-writer Delta constraint)::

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
from typing import Sequence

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

# --------------------------------------------------------------------------- #
# v2 constants
# --------------------------------------------------------------------------- #
# Silver coverage starts 2026-01-24; the default end pins the last partition
# verified present by the silver integrity check (kept literal so
# --dry-run is fully offline/deterministic). Override with --start/--end.
DEFAULT_START = "2026-01-24"
DEFAULT_END = "2026-08-14"
DEFAULT_WINDOW_DAYS = legacy.DEFAULT_WINDOW_DAYS
DEFAULT_THREADS = 1  # DBT_THREADS=1, single-writer Delta constraint. Forced below.

# The ONLY base selector this driver ever uses (AC: driver scoping, NEVER legacy).
GOLD_V2_TAG = "tag:gold_v2"
BUILD_SELECTOR = f"+{GOLD_V2_TAG}"

# SIGSEGV mitigation (was the F7 known issue, now structurally closed in the
# driver): a terminal python model sharing one dbt-duckdb process with the full
# int_* set deterministically SIGSEGVs AFTER its OVH Delta write lands (Windows
# native interop: cumulative DuckDB delta_scan S3 read state + delta-rs OVH
# write; reproduced 4/4 in a repro matrix, root cause not required). The driver
# therefore runs every window in TWO processes: phase "int" selects
# BUILD_SELECTOR and EXCLUDES every terminal; phase "terminal" selects ONLY
# GOLD_V2_TERMINAL_TAG (no leading '+': the ints are already materialized by
# phase 1 into the SAME DuckDB file, and pulling ancestors here would rebuild
# the int set inside the terminal process — re-creating the exact
# shared-process condition this split removes). Every gold_v2 python model must
# carry this tag (pinned by gold/tests/test_gold_v2_build_chain.py).
GOLD_V2_TERMINAL_TAG = "tag:gold_v2_terminal"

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
    """Expand the ``--phase`` CLI value into the ordered phase list per window.

    ``both`` (the default) runs int THEN terminal — the terminal phase reads the
    int tables phase 1 just materialized into the shared DuckDB file, so the
    order is load-bearing.
    """
    if phase == PHASE_BOTH:
        return (PHASE_INT, PHASE_TERMINAL)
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
    goes to the terminal phase of the FIRST selected window only. The int phase
    writes no Delta, and every later window stays strict."""
    if schema_evolution and window_number == 1 and phase == PHASE_TERMINAL:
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

    ``phase`` is the process split (see GOLD_V2_TERMINAL_TAG):

    * ``int``      — ``+tag:gold_v2 --exclude tag:gold_v2_terminal``: the full
      SQL/int lineage, terminals structurally excluded.
    * ``terminal`` — ``tag:gold_v2_terminal`` (bare, no ``+``): only the python
      terminal models, in a process that never builds the int set.

    With ``test_each_window`` (verb ``build``) both phases select tests with
    ``--indirect-selection buildable`` (see INDIRECT_SELECTION_MODE), so no
    phase runs a test of a model the chain does not build.
    """
    if phase == PHASE_INT:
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


def run(args: argparse.Namespace, argv: Sequence[str]) -> int:
    """Main orchestration. Returns a process exit code."""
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
    print("  process split   : two-phase per window — int phase excludes "
          "tag:gold_v2_terminal, terminal phase selects ONLY tag:gold_v2_terminal "
          "(separate dbt process, same DuckDB file)")
    print(f"  phases          : {', '.join(phases)}")
    print(f"  per-window verb : dbt {verb}  (--threads {args.threads})")
    print("  reset/full-refresh : N/A (predicate overwrite per window is idempotent)")
    print(f"  windows         : {len(selected)}")
    schema_evolution = args.schema_evolution
    if schema_evolution:
        print(
            f"  schema evolution: {schema_evolution} (one-time; terminal phase of "
            f"the first selected window only, {SCHEMA_EVOLUTION_ENV})"
        )
        if PHASE_TERMINAL not in phases:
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

    # ---- Pre-flight ----
    if not legacy.preflight(args.dbt_exe, args.project_dir, args.target):
        return 1

    # ---- Per-window execution (two-phase: int process, then a
    # separate terminal process, per window) ----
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
            code = legacy.run_streamed(
                dbt_argv, log_path, cwd=args.project_dir, env=window_env
            )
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
            "  * --threads is forced to 1 (single-writer Delta constraint).\n"
            "  * Two-phase split: each window runs the int subset and\n"
            "    the terminal (python) models in SEPARATE dbt processes.\n"
            "    --phase int|terminal runs only one half (composable); the\n"
            "    default 'both' runs int then terminal per window.\n"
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
            "Process split: 'both' (default) runs the int subset and "
            "then the terminal (python) models as SEPARATE dbt processes per "
            "window; 'int' / 'terminal' run only that half (composable, e.g. "
            "to re-run just the terminal write after fixing a model)."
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
            "phase of the FIRST selected window only; every later window stays "
            "strict, and a --resume-from run is strict unless this is passed "
            "again. 'merge' adds columns (a renamed column leaves the old one "
            "behind); 'overwrite' replaces the table schema. Other partitions "
            "read NULL in new columns until rewritten. Without this option every "
            "write is strict."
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
        type=int,
        default=DEFAULT_THREADS,
        help=f"dbt threads — MUST be 1 (default: {DEFAULT_THREADS}; forced).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.threads != 1:
        print(
            f"[warn] --threads {args.threads} requested but the single-writer "
            "Delta constraint requires serial builds; forcing --threads 1.",
            file=sys.stderr,
        )
        args.threads = 1

    return run(args, argv=sys.argv)


if __name__ == "__main__":
    raise SystemExit(main())
