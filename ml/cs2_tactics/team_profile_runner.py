"""CLI entrypoint for lineup-aware team profile aggregation and similarity outputs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .extraction import PartitionFilter
from .team_profiles import CsvAssetWriter, CsvDirectorySource, TeamProfileRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Aggregate lineup-aware team profiles, similarity results, and prototype retrieval payloads."
    )
    parser.add_argument(
        "--feature-asset-dir",
        required=True,
        help="Directory containing cached feature assets such as team_map_profile_features.csv and prototype_round_index.csv.",
    )
    parser.add_argument(
        "--scenario-asset-dir",
        required=True,
        help="Directory containing scenario-model outputs such as round_scenario_embedding.csv.",
    )
    parser.add_argument("--output-dir", required=True, help="Directory where team profile outputs will be written.")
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
    runner = TeamProfileRunner(
        feature_asset_source=CsvDirectorySource(Path(args.feature_asset_dir)),
        scenario_asset_source=CsvDirectorySource(Path(args.scenario_asset_dir)),
        writer=CsvAssetWriter(Path(args.output_dir)),
    )
    result = runner.run(mode=args.mode, partition_filter=partition_filter)
    print(json.dumps(result.to_dict(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
