#!/usr/bin/env python3
"""Reprocess ``gold_trades`` + ``gold_player_round_stats`` for a date range using
host-venv dbt (DuckDB).

Thin wrapper around the weekly rebuild driver (``rebuild_gold_dbt_weekly.py``)
restricted to the two trade-grain marts changed by the trade-window change
(``fix/trade-window-5s-and-bridge``): the trade window was tightened 15s -> 5s
and ``gold_trades`` became a full death<->trade-kill bridge. The model code is on
that branch, but the *materialized* tables only take on the new definition after
these TWO marts are re-run over full history — which this driver does, one weekly
``match_date`` window at a time, on the active host-venv/DuckDB path (identical to
the sibling per-mart reprocess wrappers ``reprocess_combat_weekly.py`` /
``reprocess_economy_weekly.py`` / ``reprocess_match_summary_weekly.py``).

Idempotency
-----------
Both marts are ``materialized='incremental'`` with
``incremental_strategy='append'`` and an ``is_incremental()``-guarded
``pre_hook`` that DELETEs the ``match_date`` window ``[ws, we]`` before
re-appending. So each window REPLACES its own partitions; running all contiguous
weekly windows over the full range swaps every partition to 5s/bridge data.

SAFETY INVARIANT — no history wipe
----------------------------------
**No ``--full-refresh`` is ever used** (the tables already hold full history), so
there is NO history-wipe path at all. This is enforced structurally: ``main()``
hard-neutralizes ``reset`` before the run, so the per-window ``full_refresh`` flag
that ``run_selector_reprocess`` derives from ``is_full_refresh_window`` resolves
to ``False`` for every window. A ``--reset`` on the command line is ignored (with
a warning). Trade history cannot be wiped by this driver.

Selector
--------
``+gold_trades +gold_player_round_stats`` — the leading ``+`` on each pulls the
FULL upstream lineage (the WINDOWED ``stg_silver_*`` staging tables, which hold
only their last-built window and so MUST rebuild per window, + shared
intermediates like ``gold_player_round_stats_kills_clean``) so staging rebuilds
for the current window BEFORE the two marts read it. Bare names would read stale
windowed staging.

Usage
-----
Reprocess a range::

    python scripts/reprocess_trades_weekly.py --start 2026-03-01 --end 2026-03-15

Dry-run (fully offline — no dbt/storage/engine contacted)::

    python scripts/reprocess_trades_weekly.py --start 2026-03-01 --end 2026-03-15 --dry-run

Resume after an interruption::

    python scripts/reprocess_trades_weekly.py --resume-from 2026-03-01

All ``rebuild_gold_dbt_weekly.py`` flags are accepted and forwarded unchanged
(except ``--reset``, which is ignored to preserve the no-history-wipe invariant).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Sequence

# Ensure the scripts package is importable when called directly.
_SCRIPTS_DIR = Path(__file__).resolve().parent
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

from rebuild_gold_dbt_weekly import (
    build_arg_parser,
    build_dbt_argv,
    preflight,
    run_selector_reprocess,
    select_windows,
    windows,
)

# Two changed marts + FULL lineage (leading '+' on each). Space-separated
# selectors after --select are unioned by dbt. Matches the base driver's
# host-venv `build_dbt_argv(..., selector=TRADES_SELECTOR)` contract.
TRADES_SELECTOR = "+gold_trades +gold_player_round_stats"


def run(args: argparse.Namespace, argv: Sequence[str]) -> int:
    # SAFETY INVARIANT (no history wipe) — enforced HERE, unconditionally, so it
    # holds no matter how run() was reached. run() delegates the real per-window
    # loop to run_selector_reprocess, which RE-DERIVES full_refresh from
    # args.reset via is_full_refresh_window; a caller that invoked run() directly
    # (bypassing main()'s neutralization) with reset=True would otherwise get
    # --full-refresh on window 0 and WIPE trade history. run() therefore does not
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
    print("Gold trades reprocess plan")
    print(f"  selector: {TRADES_SELECTOR}")
    print(f"  windows : {len(selected)}")
    print(f"  dbt exe : {args.dbt_exe}")
    print(f"  target  : {args.target}")
    print("=" * 78)

    if args.dry_run:
        for n, w in enumerate(selected, start=1):
            # full_refresh is HARD-FALSE for the trades reprocess: this driver has
            # no full-refresh path (see the no-history-wipe invariant in the module
            # docstring), so history can never be wiped. This mirrors the flag that
            # run_selector_reprocess derives on the real path with reset neutralized.
            a = build_dbt_argv(
                w, selector=TRADES_SELECTOR, full_refresh=False,
                test_each_window=args.test_each_window,
                threads=args.threads, dbt_exe=args.dbt_exe, target=args.target,
            )
            print(f"[window {n}] {w.start_str}..{w.end_str}  argv: {a!r}")
        print("\n--dry-run: nothing executed.")
        return 0

    if not preflight(args.dbt_exe, args.project_dir, args.target):
        return 1

    return run_selector_reprocess(
        TRADES_SELECTOR, "Trades", "trades", args, preflighted=True
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    parser.prog = "reprocess_trades_weekly.py"
    parser.description = (
        "Reprocess gold_trades + gold_player_round_stats for a date range using "
        "host-venv dbt (5s trade window + death<->trade-kill bridge). Incremental "
        "per-window DELETE+append only — never a full refresh, so trade history "
        "cannot be wiped."
    )
    args = parser.parse_args(argv)

    if args.threads != 1:
        args.threads = 1

    # SAFETY INVARIANT (no history wipe): the trades reprocess must NEVER run a
    # --full-refresh. `reset` is inherited from the shared base parser but is
    # hard-neutralized here, so is_full_refresh_window() (called inside
    # run_selector_reprocess) resolves to False for every window — a history wipe
    # is structurally impossible. A --reset on the CLI is ignored, with a warning.
    if args.reset:
        print(
            "[warn] --reset is IGNORED by reprocess_trades_weekly.py: this driver "
            "never uses --full-refresh, so trade history cannot be wiped.",
            file=sys.stderr,
        )
    args.reset = False

    return run(args, argv=sys.argv)


if __name__ == "__main__":
    raise SystemExit(main())
