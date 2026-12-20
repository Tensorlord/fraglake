"""CLI entrypoint for the CS2 tactics base extraction scaffolding."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .extraction import CsvAssetWriter, CsvDirectorySource, PartitionFilter, TacticsExtractionRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Materialize CS2 tactics round_index and lineup_index assets.")
    parser.add_argument("--source-dir", required=True, help="Directory containing source CSV tables named <table>.csv.")
    parser.add_argument("--output-dir", required=True, help="Directory where extracted asset CSV files will be written.")
    parser.add_argument("--mode", choices=("full", "incremental"), default="full")
    parser.add_argument("--match-date", action="append", default=[], dest="match_dates")
    parser.add_argument("--match-id", action="append", default=[], dest="match_ids")
    parser.add_argument("--map-partition", action="append", default=[], dest="map_partitions")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    partition_filter = PartitionFilter.from_values(
        match_dates=args.match_dates,
        match_ids=args.match_ids,
        map_partitions=args.map_partitions,
    )
    runner = TacticsExtractionRunner(
        source=CsvDirectorySource(Path(args.source_dir)),
        writer=CsvAssetWriter(Path(args.output_dir)),
    )
    result = runner.run(mode=args.mode, partition_filter=partition_filter)
    print(json.dumps(result.to_dict(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
