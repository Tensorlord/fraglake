"""Command line: ``python -m player_duel_rating run|grid|evaluate|publish --config PATH`` (from the ``ml`` directory).

``--config`` is required and names the YAML for the environment (team rankings host and port, output location; see
``config/duel_rating.example.yaml``).  The configuration, and for ``grid`` the grid file, are validated before
credentials are read or any data is touched; an invalid one exits with status 2.  The lake (endpoint,
bucket, region, keys) comes from the ``OVH_S3_*`` environment contract and the rankings credentials from
``PLATFORM_PG_USER`` and ``PLATFORM_PG_PASSWORD``; a missing or malformed one exits with status 1 before any read.

``evaluate`` scores the walk-forward dates, compares with the external baselines (``player_strength_v1``
and HLTV Rating 3.0 are read from the database of ``data.team_rankings``, same credentials) and writes the report; the lockbox period is scored only
with ``--lockbox`` and the report then says so.  Failing acceptance thresholds are a result, not an
error: they are printed and recorded and the exit status stays 0.

``publish --config-hash H`` writes the finished run ``H`` (found under ``output.experiment_location`` of
``--config``) to the rating store described by ``--target`` (required; see ``config/publication.example.yaml``),
into ``--schema`` when given.  The database user and password come from ``PLATFORM_PG_USER`` and ``PLATFORM_PG_PASSWORD``; a
missing one exits with status 1 before any connection.

``evaluate --grid GRID`` evaluates every variant of the grid on the walk-forward dates (never the lockbox; combining
it with ``--lockbox`` exits 2), one duel extraction per distinct extraction setting, and writes the selection table and
the chosen variant (``grid_evaluations/<grid id>/selection.*``).  An evaluation grid may vary ``model.*`` and
``optimizer.*`` fields only.

The grid file is a YAML mapping from dotted configuration fields to lists of values, for example
``model.half_life_days: [60, 120]``; each combination is one variant.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Callable, Mapping, Sequence

from cs_platform_common.lake_access import LakeSettings, LakeSettingsError

from .comparison_baselines import ComparisonError, ComparisonSources, database_comparison_sources
from .config import (ConfigurationError, DuelRatingConfig, check_evaluation_grid, expand_grid, load_config,
                     load_grid)
from .duel_extraction import (DatabaseCredentials, DuelSources, ExtractionError, database_credentials_from_environment,
                              lake_sources)
from .evaluation import EvaluationError, evaluate
from .grid_evaluation import GridEvaluationError, evaluate_grid
from .pipeline import PipelineError, run, run_grid
from .publication import (PublicationError, PublicationResult, PublicationTarget, check_config_hash, load_target,
                          publish, with_schema)

EXIT_OK = 0
EXIT_RUN_FAILED = 1
EXIT_INVALID_CONFIGURATION = 2


def process_environment() -> Mapping[str, str]:
    """The process environment: the one place in this package that names it (tests pass a mapping instead)."""
    return os.environ


def production_sources(config: DuelRatingConfig, environ: Mapping[str, str] | None = None) -> DuelSources:
    """Lake and rankings sources; the lake from the OVH_S3_* contract, the rankings credentials from the environment."""
    environment = process_environment() if environ is None else environ
    try:
        lake = LakeSettings.from_environment(environment)
    except LakeSettingsError as exc:
        raise ExtractionError(str(exc)) from exc
    return lake_sources(config, lake, database_credentials_from_environment(environment))


def production_comparison_sources(config: DuelRatingConfig, environ: Mapping[str, str] | None = None) -> ComparisonSources:
    """Comparison inputs (legacy ratings, HLTV Rating 3.0 maps) with credentials taken from the environment."""
    environment = process_environment() if environ is None else environ
    return database_comparison_sources(config, database_credentials_from_environment(environment))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="player_duel_rating", description="Player duel rating experiments.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (("run", "rank players at the configured as-of dates"),
                            ("grid", "run every variant of a grid and compare them"),
                            ("evaluate", "walk-forward evaluation and report")):
        command = commands.add_parser(name, help=help_text)
        command.add_argument("--config", type=Path, required=True, help="configuration YAML")
        if name == "evaluate":
            command.add_argument("--lockbox", action="store_true",
                                 help="also score the lockbox period (record it in the report)")
            command.add_argument("--grid", type=Path,
                                 help="evaluate every variant of this grid on the walk-forward dates and choose one "
                                      "by the selection rule (never scores the lockbox)")
        if name == "grid":
            command.add_argument("--grid", type=Path, required=True,
                                 help="YAML mapping of dotted configuration fields to lists of values")
    command = commands.add_parser("publish", help="write a finished run to the rating store")
    command.add_argument("--config", type=Path, required=True,
                         help="configuration YAML that locates the run outputs")
    command.add_argument("--config-hash", required=True, help="configuration hash of the run to publish")
    command.add_argument("--target", type=Path, required=True,
                         help="publication target YAML: host, port, database, schema")
    command.add_argument("--schema", help="publish into this schema instead of the target's")
    return parser


Publisher = Callable[[str, str, PublicationTarget, DatabaseCredentials], PublicationResult]


def _publish_command(arguments: argparse.Namespace, publisher: Publisher) -> int:
    try:
        config = load_config(arguments.config)
        target = load_target(arguments.target)
        if arguments.schema is not None:
            target = with_schema(target, arguments.schema)
        config_hash = check_config_hash(arguments.config_hash)
    except ConfigurationError as exc:
        print(f"Invalid configuration: {exc}", file=sys.stderr)
        return EXIT_INVALID_CONFIGURATION
    try:
        result = publisher(config.output.experiment_location, config_hash, target,
                           database_credentials_from_environment(process_environment()))
    except (ExtractionError, PublicationError) as exc:
        print(f"Publication failed: {exc}", file=sys.stderr)
        return EXIT_RUN_FAILED
    print(f"config_hash={result.config_hash}\nschema={result.schema}\nrows={result.row_count}\n"
          f"as_of_dates={result.as_of_dates}\ntable={result.history_table}\nviews={','.join(result.views)}")
    return EXIT_OK


def main(argv: Sequence[str] | None = None,
         sources_factory: Callable[[DuelRatingConfig], DuelSources] = production_sources,
         comparison_factory: Callable[[DuelRatingConfig], ComparisonSources] = production_comparison_sources,
         publisher: Publisher = publish) -> int:
    arguments = _parser().parse_args(argv)
    if arguments.command == "publish":
        return _publish_command(arguments, publisher)
    try:
        config = load_config(arguments.config)
        grid = None
        if arguments.command == "evaluate" and arguments.grid is not None:
            if arguments.lockbox:
                raise ConfigurationError("--grid never scores the lockbox: choose the variant first, then run "
                                         "evaluate --lockbox once for the chosen configuration.")
            grid = load_grid(arguments.grid)
            check_evaluation_grid(grid)
        elif arguments.command == "grid":
            grid = load_grid(arguments.grid)
        if grid is not None:
            expand_grid(config, grid)
    except ConfigurationError as exc:
        print(f"Invalid configuration: {exc}", file=sys.stderr)
        return EXIT_INVALID_CONFIGURATION
    try:
        sources = sources_factory(config)
        if arguments.command == "evaluate" and grid is not None:
            selection = evaluate_grid(config, grid, sources, comparison_factory(config))
            print(f"grid={selection.grid_id}")
            print(f"chosen_config_hash={selection.chosen_config_hash or 'none'}")
            for row in selection.document["variants"]:
                verdict = "chosen" if row["chosen"] else "dropped" if row["dropped"] else "ranked"
                print(f"variant={row['config_hash']} rank={row['rank'] or '-'} {verdict}")
            print(f"selection={selection.json_path}")
            print(f"selection_markdown={selection.markdown_path}")
        elif arguments.command == "evaluate":
            report = evaluate(config, sources, comparison_factory(config), lockbox=arguments.lockbox)
            print(f"config_hash={report.config_hash}\nlockbox_scored={str(report.lockbox_scored).lower()}")
            for check in report.document["acceptance"]["checks"]:
                print(f"{check['section']}.{check['threshold']}={'pass' if check['passed'] else 'fail'}")
            print(f"report={report.json_path}\nreport_markdown={report.markdown_path}")
        elif grid is None:
            single = run(config, sources)
            print(f"config_hash={single.config_hash}\noutput={single.output_directory}")
        else:
            result = run_grid(config, grid, sources)
            for variant in result.variants:
                print(f"config_hash={variant.config_hash}\noutput={variant.output_directory}")
            print(f"comparison={result.comparison_directory / 'comparison.parquet'}")
    except (ExtractionError, PipelineError, EvaluationError, GridEvaluationError, ConfigurationError,
           ComparisonError) as exc:
        print(f"Run failed: {exc}", file=sys.stderr)
        return EXIT_RUN_FAILED
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
