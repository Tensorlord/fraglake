"""Command line: build the map kill signature table from all of bronze ``kill_events``.

The window runs keep the table (``map_kill_signatures``) up to date, also when bronze kill rows of past dates change.
Run this command to create the table before several windows run in parallel on a silver root that has none (otherwise
each of them builds it), or when the stored table itself is suspect. It reads every bronze kill row once and replaces
the stored table. The lake connection comes from ``cs_platform_common.lake_access`` (the ``OVH_S3_*``
environment contract). Without ``--config`` bronze is read from the bucket ``OVH_S3_BUCKET`` under the prefix of the
checked-in config, which names a placeholder bucket; a config given with ``--config`` is used as it is.

    python -m silver.pipeline.rebuild_map_kill_signatures [--config PATH] [--output SILVER_ROOT]
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import replace
from pathlib import Path
from typing import List, Optional
from urllib.parse import urlsplit

from cs_platform_common.lake_access import LakeSettings, LakeSettingsError, scan_path

from .config_loader import PipelineConfig, load_config
from .duckdb_entity_pipelines import DuckDBRejectedMapsPipeline
from .duckdb_runner import SILVER_PREFIX, create_duckdb_connection

MISSING_SETTINGS_EXIT_CODE = 2
DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "config_local.yaml"


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build the map kill signature table from all of bronze kill_events, replacing the stored one."
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to the silver pipeline config that locates bronze "
        "(default: config_local.yaml with the bucket OVH_S3_BUCKET).",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Silver root that holds the table (default: s3://$OVH_S3_BUCKET/silver).",
    )
    parser.add_argument("--duckdb-threads", type=int, default=4, help="DuckDB thread count.")
    parser.add_argument("--duckdb-memory-limit", default=None, help="Optional DuckDB memory limit, e.g. '4GB'.")
    parser.add_argument("--duckdb-temp-directory", default=None, help="Optional DuckDB temp spill directory.")
    return parser


def load_rebuild_config(config_path: Optional[str], settings: LakeSettings) -> PipelineConfig:
    """The config of ``config_path``; without one the checked-in config with bronze in the bucket of ``settings``."""
    if config_path is not None:
        return load_config(config_path)
    config = load_config(str(DEFAULT_CONFIG_PATH))
    bronze_prefix = urlsplit(config.bronze.base_path).path.strip("/")
    return replace(config, bronze=replace(config.bronze, base_path=scan_path(settings, bronze_prefix)))


def main(argv: Optional[List[str]] = None) -> int:
    args = build_argument_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, stream=sys.stdout, format="%(asctime)s %(levelname)s %(name)s - %(message)s"
    )
    try:
        settings = LakeSettings.from_environment()
    except LakeSettingsError as exc:
        # The message names the variable, never a value.
        print(f"ERROR: lake settings are not configured: {exc}", file=sys.stderr)
        return MISSING_SETTINGS_EXIT_CODE

    con = create_duckdb_connection(
        settings,
        threads=args.duckdb_threads,
        memory_limit=args.duckdb_memory_limit,
        temp_directory=args.duckdb_temp_directory,
    )
    pipeline = DuckDBRejectedMapsPipeline(con, load_rebuild_config(args.config, settings), lake_settings=settings)
    maps = pipeline.rebuild_map_signatures(args.output or scan_path(settings, SILVER_PREFIX))
    print(f"map signatures: {maps} maps stored")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
