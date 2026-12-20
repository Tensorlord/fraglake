"""Command line of the match winner model (from the ``ml`` directory):

    python -m match_winner_model daily       --config PATH [--as-of YYYY-MM-DD]
    python -m match_winner_model backfill    --config PATH --from YYYY-MM-DD --to YYYY-MM-DD
    python -m match_winner_model fit-monthly --config PATH [--as-of YYYY-MM-DD]
    python -m match_winner_model promote     MODEL_ID --release X.Y.Z --config PATH
    python -m match_winner_model parity      --config PATH
    python -m match_winner_model gc          --config PATH [--apply]

Without ``--as-of`` the day is today (UTC). The configuration is validated before any credential is read (invalid:
exit 2); a missing credential or any failure to run: exit 1; a failed gate: exit 3 (nothing published, the gate
report stored and printed). See ``jobs`` for what each command does.
"""
from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Sequence
from datetime import date
from pathlib import Path

from cs_platform_common.artifact_store import ArtifactStoreError

from .config import ConfigurationError, MatchWinnerConfig, load_config
from .jobs import (GateFailure, JobContext, JobError, run_backfill, run_daily, run_fit_monthly, run_gc,
                   run_parity, run_promote)

EXIT_OK = 0
EXIT_RUN_FAILED = 1
EXIT_INVALID_CONFIGURATION = 2
EXIT_GATE_FAILED = 3

ContextFactory = Callable[[MatchWinnerConfig, str], JobContext]


def _day(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a date (YYYY-MM-DD)") from None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="match_winner_model", description="Pre-match winner predictions.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("daily", "fit-monthly", "backfill", "promote", "parity", "gc"):
        command = commands.add_parser(name)
        command.add_argument("--config", type=Path, required=True, help="configuration YAML")
        if name in ("daily", "fit-monthly"):
            command.add_argument("--as-of", type=_day)
        if name == "backfill":
            command.add_argument("--from", dest="first", type=_day, required=True)
            command.add_argument("--to", dest="last", type=_day, required=True)
        if name == "promote":
            command.add_argument("model_id")
            command.add_argument("--release", required=True)
        if name == "gc":
            command.add_argument("--apply", action="store_true")
    return parser


def _production(config: MatchWinnerConfig, command: str) -> JobContext:
    from .runtime import production_context

    return production_context(config, command)


def main(argv: Sequence[str] | None = None, context_factory: ContextFactory = _production) -> int:
    arguments = _parser().parse_args(argv)
    try:
        config = load_config(arguments.config)
    except ConfigurationError as exc:
        print(f"Invalid configuration: {exc}", file=sys.stderr)
        return EXIT_INVALID_CONFIGURATION
    try:
        ctx = context_factory(config, arguments.command)
        today = ctx.now().date()
        if arguments.command == "daily":
            run_daily(ctx, arguments.as_of or today)
        elif arguments.command == "backfill":
            run_backfill(ctx, arguments.first, arguments.last)
        elif arguments.command == "fit-monthly":
            run_fit_monthly(ctx, arguments.as_of or today)
        elif arguments.command == "promote":
            run_promote(ctx, arguments.model_id, arguments.release)
        elif arguments.command == "parity":
            run_parity(ctx)
        else:
            run_gc(ctx, arguments.apply)
    except GateFailure as exc:
        print(f"Gate failed ({', '.join(exc.report.failed())}); nothing published. gate_report={exc.gate_report_id}",
              file=sys.stderr)
        print(json.dumps(exc.report.to_document(), indent=1, sort_keys=True, default=str))
        return EXIT_GATE_FAILED
    except (JobError, ArtifactStoreError, RuntimeError, ValueError, OSError) as exc:
        print(f"{arguments.command} failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_RUN_FAILED
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
