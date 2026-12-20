#!/usr/bin/env python3
"""Reprocess match-summary gold models for a date range using host-venv dbt.

Thin wrapper around the weekly rebuild driver restricted to match/team summary
gold marts: match_player_summary, match_team_summary, dim_players, dim_team
and their upstream staging.

Usage
-----
Reprocess a specific range::

    python scripts/reprocess_match_summary_weekly.py --start 2026-05-20 --end 2026-05-27

Dry-run (no dbt/storage)::

    python scripts/reprocess_match_summary_weekly.py --start 2026-05-20 --end 2026-05-27 --dry-run

All ``rebuild_gold_dbt_weekly.py`` flags are accepted and forwarded unchanged.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parent
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

from rebuild_gold_dbt_weekly import (
    build_arg_parser,
    build_dbt_argv,
    is_full_refresh_window,
    preflight,
    run_selector_reprocess,
    select_windows,
    windows,
)
import argparse
from typing import Sequence

# Match-summary selector — bare model names (fqn-style) so dbt matches the
# .py Python mart files correctly. Path selectors do NOT match .py models.
# 4 marts from schema_match_summary.yml: match_player_summary,
# match_team_summary, dim_players, dim_team.
# Verified: `dbt ls --select "+gold_match_player_summary +gold_match_team_summary
#            +dim_players +dim_team"` resolves.
MATCH_SUMMARY_SELECTOR = (
    "+gold_match_player_summary "
    "+gold_match_team_summary "
    "+dim_players "
    "+dim_team"
)


def run(args: argparse.Namespace, argv: Sequence[str]) -> int:
    # SAFETY INVARIANT (no history wipe) — enforced HERE, unconditionally, so it
    # holds no matter how run() was reached. run() delegates the real per-window
    # loop to run_selector_reprocess, which RE-DERIVES full_refresh from
    # args.reset via is_full_refresh_window; a caller that invoked run() directly
    # (bypassing main()'s neutralization) with reset=True would otherwise get
    # --full-refresh on window 0 and WIPE history. run() therefore does not
    # trust the caller: it hard-clears reset itself (belt-and-suspenders with
    # main()). The user-facing "--reset is IGNORED" warning stays in main() so a
    # CLI --reset still warns exactly once; this enforcement is silent.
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

    print("=" * 78)
    print("Gold match-summary reprocess plan")
    print(f"  selector: {MATCH_SUMMARY_SELECTOR}")
    print(f"  windows : {len(selected)}")
    print(f"  dbt exe : {args.dbt_exe}")
    print(f"  target  : {args.target}")
    print("=" * 78)

    if args.dry_run:
        for n, w in enumerate(selected, start=1):
            fr = is_full_refresh_window(
                w, reset=args.reset, resume_from=args.resume_from, selected=selected
            )
            a = build_dbt_argv(
                w, selector=MATCH_SUMMARY_SELECTOR, full_refresh=fr,
                test_each_window=args.test_each_window,
                threads=args.threads, dbt_exe=args.dbt_exe, target=args.target,
            )
            print(f"[window {n}] {w.start_str}..{w.end_str}  argv: {a!r}")
        print("\n--dry-run: nothing executed.")
        return 0

    if not preflight(args.dbt_exe, args.project_dir, args.target):
        return 1

    return run_selector_reprocess(
        MATCH_SUMMARY_SELECTOR, "Match-summary", "match_summary", args, preflighted=True
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    parser.prog = "reprocess_match_summary_weekly.py"
    parser.description = (
        "Reprocess match-summary gold models for a date range using host-venv dbt "
        "(match_player_summary, match_team_summary, dim_players, dim_team)."
    )
    args = parser.parse_args(argv)
    if args.threads != 1:
        args.threads = 1

    # SAFETY INVARIANT (no history wipe): this reprocess wrapper must NEVER run
    # a --full-refresh. `reset` is inherited from the shared base parser but is
    # hard-neutralized here (also unconditionally in run()), so
    # is_full_refresh_window() resolves to False for every window — a history
    # wipe is structurally impossible. A --reset on the CLI is ignored, with a
    # one-time warning.
    if args.reset:
        print(
            "[warn] --reset is IGNORED by reprocess_match_summary_weekly.py: this "
            "driver never uses --full-refresh, so history cannot be wiped.",
            file=sys.stderr,
        )
    args.reset = False

    return run(args, argv=sys.argv)


if __name__ == "__main__":
    raise SystemExit(main())
