"""CLI entrypoint for CS2 tactics state-window aggregation assets."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .extraction import PartitionFilter
from .state_windows import CsvAssetWriter, CsvDirectorySource, StateWindowExtractionRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Materialize reusable CS2 tactics team_state_windows and player_state_windows assets."
    )
    parser.add_argument(
        "--base-asset-dir",
        required=True,
        help="Directory containing cached base assets such as round_index.csv and lineup_index.csv.",
    )
    parser.add_argument(
        "--state-source-dir",
        required=True,
        help="Directory containing raw team_states.csv and player_states.csv tables.",
    )
    parser.add_argument("--output-dir", required=True, help="Directory where aggregated state-window CSV files will be written.")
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
    runner = StateWindowExtractionRunner(
        base_asset_source=CsvDirectorySource(Path(args.base_asset_dir)),
        raw_state_source=CsvDirectorySource(Path(args.state_source_dir)),
        writer=CsvAssetWriter(Path(args.output_dir)),
    )
    result = runner.run(mode=args.mode, partition_filter=partition_filter)
    print(json.dumps(result.to_dict(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
