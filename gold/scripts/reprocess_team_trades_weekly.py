#!/usr/bin/env python3
"""Weekly-windowed reprocess of ``gold_team_round_stats`` + ``gold_match_team_summary``
on the host-venv/DuckDB dbt path, in TWO ordered phases.

Why this script exists
----------------------
An earlier change tightened the trade window 15s -> 5s for the *player* side
(``gold_trades`` / ``gold_player_round_stats`` / ``gold_match_player_summary``)
but **missed the team side**: ``gold_team_round_stats`` computed ``trade_kills``
with a hard-coded 15s window. That was corrected to 5s (consistent with
``gold_trades``), so the deployed team tables are now stale and must be rebuilt
over full history for trade consistency:

  * ``gold_team_round_stats``  — the model that carries ``trade_kills`` (5s now).
  * ``gold_match_team_summary`` — aggregates ``trade_kills`` (SUM) and derives
    ``trade_efficiency = trade_kills / deaths`` from it.

This is the team-side analog of ``reprocess_trades_weekly.py`` +
``reprocess_match_summary_weekly.py``, combined into ONE two-phase driver. Like
its sibling per-mart reprocess wrappers (``reprocess_combat_weekly.py`` /
``reprocess_economy_weekly.py`` / ``reprocess_match_summary_weekly.py`` /
``reprocess_trades_weekly.py``) it reuses the proven, unit-tested helpers from
``rebuild_gold_dbt_weekly.py`` (window generation, host-venv ``build_dbt_argv``,
the shared per-window ``run_selector_reprocess`` loop primitive, streamed
logging, resume/dry-run, pre-flight). It runs ``dbt`` directly on the host venv
against DuckDB — there is **no external-engine restart/health-gate** subsystem
(it was retired in the host-venv/DuckDB migration; the previous cross-import of
those helpers from ``reprocess_trades_weekly`` is gone). It does NOT modify those
files or any dbt model.

Two phases (order matters)
--------------------------
PHASE 1 ``round``  ``--select +gold_team_round_stats``  (FULL lineage, leading ``+``)
  Rebuilds the WINDOWED ``stg_silver_*`` staging + shared intermediates
  (``..._kills_clean``) per window BEFORE the round mart, so each window reads
  fresh staging.

PHASE 2 ``summary``  ``--select gold_match_team_summary``  (NO ``+``)
  Re-aggregates the match-grain summary from the now-fully-rebuilt
  ``gold_team_round_stats`` (+ the other, unchanged round marts it reads). Runs
  ONLY after Phase 1 has finished every window, so it never reads half-rebuilt
  data. No ``+`` so it does not rebuild upstream.

Both phases drive the SAME selected windows via ``run_selector_reprocess`` (one
per phase). Pre-flight runs ONCE up front and is shared by both phases.

Idempotency
-----------
Both marts are ``materialized='incremental'`` with
``incremental_strategy='append'`` and an ``is_incremental()``-guarded
``pre_hook`` that DELETEs the ``match_date`` window ``[ws, we]`` before
re-appending. Each window REPLACES its own partitions; running all contiguous
weekly windows over the full range swaps every partition to 5s data.

SAFETY INVARIANT — no history wipe
----------------------------------
**No ``--full-refresh`` is ever used** (the tables already hold full history), so
there is NO history-wipe path at all — for EITHER phase, UNCONDITIONALLY. This is
enforced structurally: ``run()`` hard-neutralizes ``reset`` at its very top
(self-protecting regardless of how it was reached), so the per-window
``full_refresh`` flag that ``run_selector_reprocess`` derives from
``is_full_refresh_window`` resolves to ``False`` for every window of every phase.
``main()`` additionally warns once if a CLI ``--reset`` was passed. Team trade /
summary history cannot be wiped by this driver.

Resume / single-phase
---------------------
``--phase {both,round,summary}`` (default ``both``). ``--resume-from`` resumes
within a SINGLE phase, so it requires ``--phase round`` or ``--phase summary``
(it is rejected with ``--phase both`` to keep the resume point unambiguous).
After Phase 1 has fully completed once, you can re-run just the summary with
``--phase summary``.

Examples
--------
Preview the whole plan offline (no dbt/storage/engine contacted)::

    python scripts/reprocess_team_trades_weekly.py --dry-run

Full two-phase reprocess::

    python scripts/reprocess_team_trades_weekly.py --start 2026-03-01 --end 2026-03-15

Resume Phase 1 after an interruption::

    python scripts/reprocess_team_trades_weekly.py --phase round --resume-from 2026-03-01

Re-aggregate only the summary (Phase 1 already done)::

    python scripts/reprocess_team_trades_weekly.py --phase summary

All ``rebuild_gold_dbt_weekly.py`` flags are accepted and forwarded unchanged
(except ``--reset``, which is ignored to preserve the no-history-wipe invariant).
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Sequence

_log = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Import the proven helpers from the base weekly rebuild driver (same scripts/
# dir). ``base`` is kept as a module alias so the best-effort observability hook
# (``base.gold_observability_report``, ``None`` in a stripped checkout) is looked
# up dynamically and stays patchable in tests, exactly like the base driver's own
# per-window observability block.
# --------------------------------------------------------------------------- #
_SCRIPTS_DIR = Path(__file__).resolve().parent
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

import rebuild_gold_dbt_weekly as base  # noqa: E402  (path tweak must precede import)

from rebuild_gold_dbt_weekly import (  # noqa: E402
    LOG_DIR,
    build_arg_parser,
    build_dbt_argv,
    build_dbt_test_argv,
    preflight,
    run_selector_reprocess,
    run_streamed,
    select_windows,
    windows,
)

# --------------------------------------------------------------------------- #
# This driver's specifics
# --------------------------------------------------------------------------- #
# Phase 1: changed round mart + FULL lineage (leading '+') so the WINDOWED
# staging + intermediates rebuild per window before the round mart reads them.
PHASE1_SELECTOR = "+gold_team_round_stats"
# Phase 2: match-grain summary only (NO '+'): reads the already-built round marts.
PHASE2_SELECTOR = "gold_match_team_summary"

# phase_key -> (selector, run_selector_reprocess label/log_prefix, human plan blurb).
# The label doubles as the primitive's log_prefix (reprocess_<label>_<ws>_<we>.log)
# and its resume-hint script slug (scripts/reprocess_<label>_weekly.py).
_PHASES = {
    "round": (
        PHASE1_SELECTOR,
        "team_round",
        "gold_team_round_stats — round mart, FULL lineage (leading '+')",
    ),
    "summary": (
        PHASE2_SELECTOR,
        "team_summary",
        "gold_match_team_summary — match-grain summary, reads rebuilt round marts (no '+')",
    ),
}


def run(args: argparse.Namespace, argv: Sequence[str]) -> int:
    """Bespoke two-phase orchestration. Returns a process exit code.

    Drives ``run_selector_reprocess`` ONCE per phase over the SAME selected
    windows (phase 1 = ``+gold_team_round_stats``, phase 2 =
    ``gold_match_team_summary``), sharing a single up-front pre-flight, then a
    single final ``dbt test`` (default mode, when the summary phase ran) + one
    closing best-effort observability call. Returns non-zero if any phase or the
    final test fails.
    """
    # SAFETY INVARIANT (no history wipe) — enforced HERE, unconditionally, at the
    # very TOP so it holds no matter how run() was reached. Each phase delegates
    # its per-window loop to run_selector_reprocess, which RE-DERIVES full_refresh
    # from args.reset via is_full_refresh_window; a caller that invoked run()
    # directly (bypassing main()'s reset handling) with reset=True would otherwise
    # get --full-refresh on window 0 of a phase and WIPE team history. run()
    # therefore does not trust the caller: it hard-clears reset itself
    # (belt-and-suspenders with main()). The user-facing "--reset is IGNORED"
    # warning stays in main() so a CLI --reset warns exactly once; this
    # enforcement is silent and covers BOTH phases.
    args.reset = False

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

    phases = ["round", "summary"] if args.phase == "both" else [args.phase]
    run_final_test = "summary" in phases and not args.test_each_window
    verb = "build" if args.test_each_window else "run"

    # ---- Two-phase plan header (printed on both dry-run and real paths) ----
    print("=" * 78)
    print("gold_team_round_stats + gold_match_team_summary — weekly two-phase reprocess plan")
    print("  reason          : team-side 5s trade-kill consistency")
    print("  mode            : incremental (per-window pre_hook DELETE+append; no --full-refresh)")
    print(f"  phases          : {', '.join(phases)}")
    print(f"  per-window verb : dbt {verb}  (--threads {args.threads})")
    if run_final_test:
        print(f"  final step      : one 'dbt test --select {base.BUILD_SELECTOR}' over full history")
    print(f"  windows/phase   : {len(selected)}")
    print(f"  dbt exe         : {args.dbt_exe}")
    print(f"  target          : {args.target}")
    print("=" * 78)

    if args.dry_run:
        # Render the exact per-window host-venv argv for each phase, in order.
        # full_refresh is HARD-FALSE (see the no-history-wipe invariant above) —
        # this mirrors the flag run_selector_reprocess derives on the real path
        # once reset is neutralized, for both phases.
        for phase_key in phases:
            selector, _label, blurb = _PHASES[phase_key]
            print(f"\n--- PHASE '{phase_key}': {selector}  ({blurb}) ---")
            for n, w in enumerate(selected, start=1):
                a = build_dbt_argv(
                    w, selector=selector, full_refresh=False,
                    test_each_window=args.test_each_window,
                    threads=args.threads, dbt_exe=args.dbt_exe, target=args.target,
                )
                print(f"[{phase_key} window {n}] {w.start_str}..{w.end_str}  argv: {a!r}")
        print("\n--dry-run: nothing executed.")
        return 0

    # ---- Pre-flight ONCE (shared by every phase) ----
    if not preflight(args.dbt_exe, args.project_dir, args.target):
        return 1

    # ---- Phase execution: run_selector_reprocess once per phase, in order,
    # over the SAME selected windows (each phase re-selects the identical windows
    # from the shared args). preflighted=True so neither phase re-runs pre-flight.
    for phase_key in phases:
        selector, label, _blurb = _PHASES[phase_key]
        code = run_selector_reprocess(selector, label, label, args, preflighted=True)
        if code != 0:
            return code

    # ---- Final single test pass (default mode only; only when the summary phase
    # ran). Mirrors the base full run()'s final-test tail: aborts (returns the
    # non-zero code) if validation fails. ----
    if run_final_test:
        print(f"\n{'=' * 78}")
        print(f"[final] dbt test --select {base.BUILD_SELECTOR} over full accumulated history")
        print("=" * 78)
        test_argv = build_dbt_test_argv(
            threads=args.threads, dbt_exe=args.dbt_exe, target=args.target
        )
        log_path = LOG_DIR / "reprocess_team_trades_final_test.log"
        print(f"  log : {log_path}")
        print(f"  argv: {test_argv!r}")
        code = run_streamed(test_argv, log_path, cwd=args.project_dir)
        if code != 0:
            print(
                f"\n[final] dbt test FAILED (exit {code}). History built; validation did "
                f"not fully pass (see log). Log: {log_path}",
                file=sys.stderr,
            )
            return code

    # ---- One closing best-effort observability call over the reprocessed range.
    # Guarded (never-abort) with the SAME contract as the base driver's per-window
    # observability block: looked up dynamically off `base` (None in a stripped
    # checkout), wrapped in try/except so any failure (missing dep, unreachable
    # MinIO, bad table) prints nothing and NEVER changes the return code. ----
    obs = getattr(base, "gold_observability_report", None)
    if obs is not None:
        try:
            report = obs(selected[0].start_str, selected[-1].end_str)
            if report:
                print(f"[final] gold observability report:\n{report}")
        except Exception as exc:  # noqa: BLE001 - best-effort; never abort the reprocess
            _log.debug(
                "gold_observability_report failed for range %s..%s: %s",
                selected[0].start_str,
                selected[-1].end_str,
                exc,
            )

    print(
        "\nTeam-trades reprocess complete. gold_team_round_stats + "
        "gold_match_team_summary rebuilt with the 5s team trade window.\n"
        "Next: regenerate the Evidence dashboard sources (npm run sources) so team "
        "dashboards pick up the 5s trade_kills / trade_efficiency."
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    parser.prog = "reprocess_team_trades_weekly.py"
    parser.description = (
        "Weekly-windowed two-phase reprocess of gold_team_round_stats + "
        "gold_match_team_summary on the host-venv/DuckDB dbt path (team-side 5s "
        "trade-kill consistency). Incremental per-window DELETE+append only — never "
        "a full refresh, so team history cannot be wiped."
    )
    # --phase gates the two-phase run; the base parser has no --phase.
    parser.add_argument(
        "--phase",
        choices=["both", "round", "summary"],
        default="both",
        help="Which phase(s) to run (default: both).",
    )
    args = parser.parse_args(argv)

    if args.threads != 1:
        args.threads = 1

    # --resume-from resumes within a SINGLE phase, so a concrete --phase is
    # required to keep the resume point unambiguous (reject the default 'both').
    if args.resume_from is not None and args.phase == "both":
        print(
            "[error] --resume-from needs a single --phase (round|summary), not 'both', "
            "so the resume point is unambiguous.\n"
            "  e.g. --phase round --resume-from 2026-03-01",
            file=sys.stderr,
        )
        return 2

    # SAFETY INVARIANT (no history wipe): the team-trades reprocess must NEVER run
    # a --full-refresh. `reset` is inherited from the shared base parser but is
    # hard-neutralized (also unconditionally in run()); a --reset on the CLI is
    # ignored, with a one-time warning.
    if args.reset:
        print(
            "[warn] --reset is IGNORED by reprocess_team_trades_weekly.py: this "
            "driver never uses --full-refresh, so team history cannot be wiped.",
            file=sys.stderr,
        )
    args.reset = False

    return run(args, argv=sys.argv)


if __name__ == "__main__":
    raise SystemExit(main())
