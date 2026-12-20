"""CLI entrypoint for end-to-end CS2 tactics backfills, validation, and parity checks."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .extraction import PartitionFilter
from .pipeline import TacticsPipelineRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the full CS2 tactics pipeline with validation evidence and incremental parity checks."
    )
    parser.add_argument("--source-dir", required=True, help="Directory containing source CSV tables named <table>.csv.")
    parser.add_argument("--output-root", required=True, help="Directory where pipeline assets and evidence will be materialized.")
    parser.add_argument("--mode", choices=("full", "incremental"), default="full")
    parser.add_argument("--match-date", action="append", default=[], dest="match_dates")
    parser.add_argument("--match-id", action="append", default=[], dest="match_ids")
    parser.add_argument("--map-partition", action="append", default=[], dest="map_partitions")
    parser.add_argument(
        "--skip-parity-check",
        action="store_true",
        help="Disable incremental parity checking against a full rebuild reference.",
    )
    parser.add_argument(
        "--parity-reference-root",
        help="Optional existing output root to use as the full-reference parity baseline.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    partition_filter = PartitionFilter.from_values(
        match_dates=args.match_dates,
        match_ids=args.match_ids,
        map_partitions=args.map_partitions,
    )
    runner = TacticsPipelineRunner(
        source_dir=Path(args.source_dir),
        output_root=Path(args.output_root),
    )
    result = runner.run(
        mode=args.mode,
        partition_filter=partition_filter,
        check_parity=not args.skip_parity_check,
        parity_reference_root=None if not args.parity_reference_root else Path(args.parity_reference_root),
    )
    print(json.dumps(result.to_dict(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
