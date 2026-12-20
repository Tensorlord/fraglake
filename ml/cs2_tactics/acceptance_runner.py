"""CLI entrypoint for CS2 tactics acceptance artifacts."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .acceptance import AcceptanceRunner, CsvAssetWriter, CsvDirectorySource
from .extraction import PartitionFilter


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Materialize acceptance-layer evaluation, tactic cards, and demo workflow artifacts."
    )
    parser.add_argument(
        "--feature-asset-dir",
        required=True,
        help="Directory containing feature assets such as round_scenario_features.csv and player_role_features.csv.",
    )
    parser.add_argument(
        "--scenario-asset-dir",
        required=True,
        help="Directory containing scenario-model assets such as round_scenario_embedding.csv.",
    )
    parser.add_argument(
        "--profile-asset-dir",
        required=True,
        help="Directory containing profile assets such as team_map_profile.csv and team_similarity.csv.",
    )
    parser.add_argument("--output-dir", required=True, help="Directory where acceptance artifacts will be written.")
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
    runner = AcceptanceRunner(
        feature_asset_source=CsvDirectorySource(Path(args.feature_asset_dir)),
        scenario_asset_source=CsvDirectorySource(Path(args.scenario_asset_dir)),
        profile_asset_source=CsvDirectorySource(Path(args.profile_asset_dir)),
        writer=CsvAssetWriter(Path(args.output_dir)),
    )
    result = runner.run(mode=args.mode, partition_filter=partition_filter)
    print(json.dumps(result.to_dict(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
