#!/usr/bin/env python3
"""Load the player_second_half_kills_v1 training dataset from the OVH lake with DuckDB."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from player_second_half_kills_duckdb_loader import (  # noqa: E402
    TARGET_NAME,
    DuckDBTrainingDataLoaderError,
    PlayerSecondHalfKillsDuckDBConfig,
    load_player_second_half_kills_training_frame_duckdb,
    resolve_player_second_half_kills_duckdb_config,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Load and validate the player_second_half_kills_v1 training dataset from the "
            "OVH lake (OVH_S3_* contract) with DuckDB."
        ),
    )
    parser.add_argument("--gold-prefix", default=None, help="Bucket-relative gold table prefix.")
    parser.add_argument("--silver-prefix", default=None, help="Bucket-relative silver table prefix.")
    parser.add_argument("--cache-path", default=None, help="Optional .parquet, .csv, .pkl, or .pickle output cache.")
    parser.add_argument("--min-row-count", type=int, default=None, help="Minimum usable rows required.")
    parser.add_argument("--limit", type=int, default=None, help="Optional LIMIT for smoke probes.")
    parser.add_argument("--threads", type=int, default=None, help="DuckDB thread count.")
    parser.add_argument("--memory-limit", default=None, help="DuckDB memory limit, for example 6GB.")
    parser.add_argument(
        "--order-by",
        choices=("stable", "none"),
        default=None,
        help=(
            "'stable' orders the query by the stable sort key; 'none' omits it and relies on "
            "the deterministic local pandas sort after load."
        ),
    )
    return parser


def summarize_training_frame(df: Any, config: PlayerSecondHalfKillsDuckDBConfig) -> dict[str, Any]:
    """Small CLI-friendly summary that avoids printing row data or credentials."""

    return {
        "target_name": TARGET_NAME,
        "gold_prefix": config.gold_prefix,
        "silver_prefix": config.silver_prefix,
        "rows": int(len(df)),
        "columns": int(len(df.columns)),
        "cache_path": config.cache_path,
        "order_by": config.order_by,
    }


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)

    overrides = {
        "gold_prefix": args.gold_prefix,
        "silver_prefix": args.silver_prefix,
        "cache_path": args.cache_path,
        "min_row_count": args.min_row_count,
        "limit": args.limit,
        "threads": args.threads,
        "memory_limit": args.memory_limit,
        "order_by": args.order_by,
    }

    try:
        config = resolve_player_second_half_kills_duckdb_config(overrides=overrides)
        df = load_player_second_half_kills_training_frame_duckdb(config)
        summary = summarize_training_frame(df, config)
    except (DuckDBTrainingDataLoaderError, ValueError, RuntimeError) as exc:
        code = getattr(exc, "code", "invalid_config")
        print(f"ERROR [{code}]: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
