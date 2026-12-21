"""
Silver pipeline CLI (DuckDB engine).

Runs the bronze-to-silver transformations against the OVH lake. The lake connection comes from
``cs_platform_common.lake_access`` (the ``OVH_S3_*`` environment contract); nothing here carries
a credential, an endpoint or a bucket name. Without ``--output`` the silver root is
``s3://<OVH_S3_BUCKET>/silver``, chosen by ``duckdb_runner.run_pipeline_duckdb`` from the lake
settings.

The Spark engine (and the MinIO + Hive metastore tooling it needed) was removed; its
transformation modules were archived to ``silver/archive/pipeline/``.
"""

import argparse
import importlib
import logging
import sys
from pathlib import Path

from cs_platform_common.lake_access import LakeSettings, LakeSettingsError

logger = logging.getLogger(__name__)

# Add parent directories to path for imports
# Get the silver_transformations directory (parent of pipeline)
silver_transformations_dir = Path(__file__).parent.parent
sys.path.insert(0, str(silver_transformations_dir))
sys.path.insert(0, str(silver_transformations_dir.parent))


def _import_duckdb_runner():
    """Import the DuckDB runner for script-style or package-style execution."""
    package_candidates = [
        silver_transformations_dir.name,
        "silver_transformations",
    ]
    attempted = []

    for package_name in package_candidates:
        try:
            return importlib.import_module(f"{package_name}.pipeline.duckdb_runner")
        except ModuleNotFoundError as exc:
            attempted.append(f"{package_name}: {exc}")

    raise ModuleNotFoundError(
        "Unable to import DuckDB runner. Attempted package names: "
        + " | ".join(attempted)
    )


DUCKDB_ENGINE = "duckdb"
AUTHORITY_LAYERS = ("bronze", "silver")


def _entity_authority_layer(value: str):
    """Parse ``ENTITY=LAYER`` of ``--steam-id-authority-layer-for``."""
    entity, separator, layer = value.partition("=")
    if not separator or not entity or layer not in AUTHORITY_LAYERS:
        raise argparse.ArgumentTypeError(
            f"expected ENTITY=LAYER with LAYER one of {', '.join(AUTHORITY_LAYERS)}, got '{value}'"
        )
    return entity, layer


def build_argument_parser():
    """Build the CLI parser for local pipeline execution."""
    default_config_path = str(Path(__file__).resolve().parent / "config_local.yaml")
    parser = argparse.ArgumentParser(description="Run the CS2 silver pipeline (DuckDB engine)")
    parser.add_argument("--config", type=str, default=default_config_path, help="Path to config.yaml")
    parser.add_argument(
        "--engine",
        type=str,
        default=DUCKDB_ENGINE,
        choices=[DUCKDB_ENGINE],
        help="Transformation engine. DuckDB is the only engine; the flag is kept for existing callers.",
    )
    parser.add_argument(
        "--entities",
        type=str,
        nargs="+",
        default=None,
        help="Entities to process (default: all enabled)",
    )
    parser.add_argument(
        "--duckdb-memory-limit",
        type=str,
        default=None,
        help="Optional DuckDB memory limit, e.g. '4GB' or '12000MB'.",
    )
    parser.add_argument(
        "--duckdb-temp-directory",
        type=str,
        default=None,
        help="Optional DuckDB temp spill directory.",
    )
    parser.add_argument(
        "--duckdb-threads",
        type=int,
        default=4,
        help="DuckDB thread count.",
    )
    parser.add_argument(
        "--steam-id-authority-source",
        type=str,
        default="player_states",
        choices=["player_states", "economy_events"],
        help="Authoritative SteamID repair source.",
    )
    parser.add_argument(
        "--steam-id-authority-layer",
        type=str,
        default="bronze",
        choices=list(AUTHORITY_LAYERS),
        help="Authoritative SteamID repair table layer.",
    )
    parser.add_argument(
        "--steam-id-authority-layer-for",
        type=_entity_authority_layer,
        action="append",
        default=[],
        metavar="ENTITY=LAYER",
        help=(
            "Authority layer of one entity, overriding --steam-id-authority-layer for it; repeatable. "
            "One run can build the authority source entity from bronze and read its silver table "
            "for every other entity: the source entity is then built first."
        ),
    )
    parser.add_argument(
        "--window-copy-directory",
        type=str,
        default=None,
        help="Local directory that gets the written window too, one Delta table per output (window runs only).",
    )
    parser.add_argument("--no-write", action="store_true", help="Skip writing output files")
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Output root for silver files (default: s3://$OVH_S3_BUCKET/silver)",
    )
    parser.add_argument("--match-date", type=str, default=None, help="Process a single match_date (YYYY-MM-DD)")
    parser.add_argument(
        "--match-date-from",
        type=str,
        default=None,
        help="Inclusive lower bound for match_date window (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--match-date-to",
        type=str,
        default=None,
        help="Inclusive upper bound for match_date window (YYYY-MM-DD)",
    )
    return parser


def _configure_logging() -> None:
    """Configure root logging for the CLI entry path.

    The DuckDB runner emits operator-facing status via module loggers at INFO level. On the
    documented CLI path (``python -m pipeline.local_runner ...``) nothing configures logging, so
    the root logger defaults to WARNING with no stdout handler and those INFO lines would be
    silently dropped. This installs an INFO stdout handler so that output is restored.

    ``basicConfig`` is a no-op when the root logger already has handlers, so a host that
    pre-configures logging keeps its own config. This helper is only invoked from ``main()`` (the
    CLI entrypoint); Airflow calls the runner functions directly and never routes through here,
    so its logging config is unaffected.
    """
    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(
            level=logging.INFO,
            stream=sys.stdout,
            format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        )
    else:
        root.setLevel(logging.INFO)


def main():
    """CLI entry point."""
    _configure_logging()
    parser = build_argument_parser()
    args = parser.parse_args()

    duckdb_runner_module = _import_duckdb_runner()
    run_pipeline_duckdb = duckdb_runner_module.run_pipeline_duckdb
    try:
        settings = LakeSettings.from_environment()
    except LakeSettingsError as exc:
        # The message names the variable, never a value.
        print(f"ERROR: lake settings are not configured: {exc}", file=sys.stderr)
        sys.exit(2)
    results = run_pipeline_duckdb(
        config_path=args.config,
        settings=settings,
        entity_names=args.entities,
        write_output=not args.no_write,
        output_path=args.output,
        threads=args.duckdb_threads,
        memory_limit=args.duckdb_memory_limit,
        temp_directory=args.duckdb_temp_directory,
        match_date=args.match_date,
        match_date_from=args.match_date_from,
        match_date_to=args.match_date_to,
        steam_id_authority_source=args.steam_id_authority_source,
        steam_id_authority_layer=args.steam_id_authority_layer,
        steam_id_authority_layer_by_entity=dict(args.steam_id_authority_layer_for),
        window_copy_directory=args.window_copy_directory,
    )
    if any(r.get("status") == "failed" for r in results.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
