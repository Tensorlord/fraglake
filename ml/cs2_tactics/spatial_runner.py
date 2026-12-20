"""CLI entrypoint for CS2 tactics spatial occupancy and mart materialization."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .extraction import PartitionFilter
from .spatial import CsvAssetWriter, CsvDirectorySource, SpatialExtractionRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Materialize CS2 tactics spatial_occupancy_grid and spatial_mart assets."
    )
    parser.add_argument(
        "--base-asset-dir",
        required=True,
        help="Directory containing cached base assets such as round_index.csv and lineup_index.csv.",
    )
    parser.add_argument(
        "--window-asset-dir",
        required=True,
        help="Directory containing cached team_state_windows.csv and player_state_windows.csv assets.",
    )
    parser.add_argument("--output-dir", required=True, help="Directory where spatial asset CSV files will be written.")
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
    runner = SpatialExtractionRunner(
        base_asset_source=CsvDirectorySource(Path(args.base_asset_dir)),
        window_asset_source=CsvDirectorySource(Path(args.window_asset_dir)),
        writer=CsvAssetWriter(Path(args.output_dir)),
    )
    result = runner.run(mode=args.mode, partition_filter=partition_filter)
    print(json.dumps(result.to_dict(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
