"""Command line (from the ``ml`` directory), each command with a required ``--config PATH`` (see
``config/map_round_projection.example.yaml``):

* ``python -m map_round_projection build-dataset``: reads Gold V2 and writes the halftime dataset under
  ``output.experiment_location`` (see ``halftime_dataset``), then prints the exclusion counts and the Gold snapshot id.
* ``python -m map_round_projection evaluate``: builds the dataset, fits and scores the round model and baselines B0 and
  B1 and writes ``evaluations/<config_hash>/`` (see ``evaluation``).  Refuses a configuration already evaluated.
* ``python -m map_round_projection compare --baseline <hash> --candidate <hash>``: paired comparison of two
  evaluations of the same split and maps (see ``comparison``); reads no lake.

The configuration is validated before credentials are read or any data is touched; an invalid one exits with
status 2.  The lake (endpoint, bucket, region, keys) comes from the ``OVH_S3_*`` environment contract; a missing or
malformed variable exits with status 1 before any read.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Callable, Mapping, Sequence

import duckdb
from cs_platform_common.lake_access import LakeConnectionError

from player_duel_rating.strength_history import StrengthHistory, StrengthHistoryError

from .comparison import ComparisonRefused, compare
from .config import ConfigurationError, ProjectionConfig, load_config
from .evaluation import EvaluationError, evaluate
from .halftime_dataset import (EXCLUSION_RULES, DatasetError, GoldSources, build_halftime_dataset,
                               sources_from_environment, write_dataset)

EXIT_OK = 0
EXIT_RUN_FAILED = 1
EXIT_INVALID_CONFIGURATION = 2


def process_environment() -> Mapping[str, str]:
    """The process environment: the one place in this package that names it (tests pass a mapping instead)."""
    return os.environ


def production_sources(config: ProjectionConfig) -> GoldSources:
    return sources_from_environment(config, process_environment())


# The duel-rating pipeline writes a run to <experiment_location>/runs/<config hash>.
DUEL_RATING_RUNS_DIRECTORY = "runs"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="map_round_projection", description="Second-half round projection.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, text in (("build-dataset", "build the halftime dataset from Gold V2"),
                       ("evaluate", "evaluate the round model and baselines B0 and B1 on the test window"),
                       ("compare", "paired comparison of two evaluations")):
        command = commands.add_parser(name, help=text)
        command.add_argument("--config", type=Path, required=True, help="configuration YAML")
        if name == "compare":
            command.add_argument("--baseline", required=True, help="configuration hash of the baseline evaluation")
            command.add_argument("--candidate", required=True, help="configuration hash of the candidate evaluation")
    return parser


def _evaluate(config: ProjectionConfig, sources_factory: Callable[[ProjectionConfig], GoldSources]) -> int:
    try:
        sources = sources_factory(config)
        strengths = None
        if config.strength is not None:  # a local read, so a wrong run fails before any lake read
            run = Path(config.strength.experiment_location) / DUEL_RATING_RUNS_DIRECTORY / config.strength.config_hash
            strengths = StrengthHistory.open(run, config.strength.config_hash)
        directory = evaluate(config, sources, strengths)
    except (DatasetError, LakeConnectionError, duckdb.Error, EvaluationError, StrengthHistoryError) as exc:
        print(f"Evaluation failed: {exc}", file=sys.stderr)
        return EXIT_RUN_FAILED
    print(f"config_hash={config.config_hash}\ndirectory={directory}")
    return EXIT_OK


def _compare(config: ProjectionConfig, baseline: str, candidate: str) -> int:
    try:
        directory = compare(config, baseline, candidate)
    except ComparisonRefused as exc:
        print(f"Comparison refused: {exc}", file=sys.stderr)
        return EXIT_RUN_FAILED
    print(f"directory={directory}")
    return EXIT_OK


def main(argv: Sequence[str] | None = None,
         sources_factory: Callable[[ProjectionConfig], GoldSources] = production_sources) -> int:
    arguments = _parser().parse_args(argv)
    try:
        config = load_config(arguments.config)
    except ConfigurationError as exc:
        print(f"Invalid configuration: {exc}", file=sys.stderr)
        return EXIT_INVALID_CONFIGURATION
    if arguments.command == "evaluate":
        return _evaluate(config, sources_factory)
    if arguments.command == "compare":
        return _compare(config, arguments.baseline, arguments.candidate)
    try:
        sources = sources_factory(config)
        dataset = build_halftime_dataset(config, sources)
        directory = write_dataset(config, dataset)
    except (DatasetError, LakeConnectionError, duckdb.Error) as exc:
        print(f"Dataset build failed: {exc}", file=sys.stderr)
        return EXIT_RUN_FAILED
    print(f"config_hash={dataset.config_hash}\ndata_snapshot={dataset.snapshot_id}\n"
          f"maps_read={dataset.maps_read}\nmaps_kept={dataset.maps.num_rows}")
    for rule in EXCLUSION_RULES:
        print(f"excluded_{rule}={dataset.exclusions[rule]}")
    print(f"directory={directory}")
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
