"""CLI entrypoint for non-spatial CS2 tactics scenario models."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .extraction import PartitionFilter
from .scenario_models import CsvAssetWriter, CsvDirectorySource, ScenarioModelRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Train and persist economy, tempo, utility, and postplant scenario model artifacts."
    )
    parser.add_argument(
        "--feature-asset-dir",
        required=True,
        help="Directory containing cached feature assets such as round_scenario_features.csv.",
    )
    parser.add_argument("--output-dir", required=True, help="Directory where scenario model outputs will be written.")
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
    output_dir = Path(args.output_dir)
    runner = ScenarioModelRunner(
        feature_asset_source=CsvDirectorySource(Path(args.feature_asset_dir)),
        writer=CsvAssetWriter(output_dir),
        artifact_dir=output_dir / "scenario_models",
    )
    result = runner.run(mode=args.mode, partition_filter=partition_filter)
    print(json.dumps(result.to_dict(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
