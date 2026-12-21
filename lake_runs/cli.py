"""``python3 -m lake_runs``: start runs, query them and prune their finished containers.

Exit codes. ``start``: 0 started, 1 the container could not start, 2 refused. ``status <run>``:
0 succeeded, 1 failed, 3 still running, 2 unknown run or docker unavailable. ``prune``: 0 done,
2 docker unavailable or a removal failed.

Host configuration: ``--config``, else the file ``CS_PLATFORM_HOST_CONFIG`` names; neither is refused (2).
A run container receives that file and ``CS_PLATFORM_CONFIG_DIR`` (``lake_runs.launch``).
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

from lake_runs import launch, status
from lake_runs.spec import (
    GOLD_KINDS,
    SELECT_MODES,
    WINDOW_KINDS,
    RunSpec,
    SpecError,
    parse_window,
)
from lake_runs.targets import TargetError
from platform_release.host_config import ConfigError, HostConfig, load_host_config

# The tree this code runs from: a delivered release on a host.
SOURCE_ROOT = Path(__file__).resolve().parent.parent

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2
EXIT_RUNNING = 3
_STATE_EXITS = {status.SUCCEEDED: EXIT_OK, status.FAILED: EXIT_FAILED}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m lake_runs", description=__doc__.splitlines()[0]
    )
    parser.add_argument(
        "--config", help="host configuration file; without it the one CS_PLATFORM_HOST_CONFIG names"
    )
    commands = parser.add_subparsers(dest="command", required=True)

    start = commands.add_parser("start", help="start a detached run")
    kinds = start.add_subparsers(dest="kind", required=True)
    parsers = {
        "silver": kinds.add_parser("silver", help="silver windows from bronze"),
        "select": kinds.add_parser("select", help="read-only: which dates silver has to build"),
        "gold": kinds.add_parser("gold", help="gold_v2 windows from silver"),
        "silver-gold": kinds.add_parser(
            "silver-gold", help="silver windows from bronze, then gold_v2 of each from them"
        ),
        "replay": kinds.add_parser("replay", help="read-only ground-truth replay of silver"),
    }
    for sub in parsers.values():
        sub.add_argument("--dry-run", action="store_true", help="print the container command only")
    for kind in WINDOW_KINDS:
        parsers[kind].add_argument("--scratch", help="write under scratch/lake-runs/<NAME>/")
        parsers[kind].add_argument(
            "--write-live", metavar="PREFIX", help="write the live prefix, typed out"
        )
    parsers["silver-gold"].add_argument(
        "--write-live-gold", metavar="PREFIX", help="write the live gold_v2 prefix, typed out"
    )
    for kind in (*WINDOW_KINDS, "select"):
        parsers[kind].add_argument(
            "--window",
            action="append",
            default=[],
            metavar="DATE|FROM:TO",
            help="inclusive; repeatable",
        )
    for kind in ("gold", "select", "replay"):
        parsers[kind].add_argument(
            "--silver", dest="silver_source", help="read 'live' or 'scratch:NAME'"
        )
    for kind in GOLD_KINDS:
        parsers[kind].add_argument(
            "--test", action="store_true", help="run the dbt tests of each window"
        )
    parsers["select"].add_argument("--mode", choices=SELECT_MODES)

    query = commands.add_parser("status", help="state of one run, or of every run")
    query.add_argument("run_id", nargs="?")

    prune = commands.add_parser(
        "prune", help="remove finished run containers older than the newest N finished ones"
    )
    prune.add_argument("--keep", required=True, type=_count, metavar="N")
    return parser


def _count(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        value = -1
    if value < 0:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number of 0 or more")
    return value


def _spec(args: argparse.Namespace, config: HostConfig, release_dir: Path) -> RunSpec:
    scratch = getattr(args, "scratch", None)
    write_live = getattr(args, "write_live", None)
    silver_source = getattr(args, "silver_source", None)
    resources, *later = [config.resources[name] for name in launch.RESOURCE_SECTIONS[args.kind]]
    gold_resources = later[0] if later else None
    spec = RunSpec(
        run_id="",
        kind=args.kind,
        release=launch.read_release(release_dir),
        windows=[parse_window(text) for text in getattr(args, "window", [])],
        scratch=scratch,
        write_live=write_live,
        silver_source=silver_source,
        select_mode=getattr(args, "mode", None),
        gold_tests=getattr(args, "test", False),
        dbt_threads=config.gold_dbt_threads if args.kind in GOLD_KINDS else None,
        duckdb_threads=resources.duckdb_threads,
        duckdb_memory_limit=resources.duckdb_memory_limit,
        write_live_gold=getattr(args, "write_live_gold", None),
        gold_duckdb_threads=gold_resources.duckdb_threads if gold_resources else None,
        gold_duckdb_memory_limit=gold_resources.duckdb_memory_limit if gold_resources else None,
    )
    spec.validate()
    label = scratch or ("live" if write_live else silver_source.replace(":", "-"))
    timestamp = datetime.now(UTC).strftime("%Y%m%dt%H%M%Sz")
    run_id = f"{timestamp}-{args.kind}-{label}"
    # Runs that may run beside each other write different dates: the first one keeps two runs
    # started within the same second apart.
    if spec.windows:
        run_id += f"-{spec.windows[0][0]}"
    return dataclasses.replace(spec, run_id=run_id)


def _print(document: dict) -> None:
    print(json.dumps(document, indent=2))


def _start(args, config: HostConfig, release_dir: Path, docker: launch.Docker) -> int:
    spec = _spec(args, config, release_dir)
    locations = launch.ConfigurationLocations(
        host_config=Path(args.config).absolute(),
        config_dir=os.environ.get(launch.CONFIG_DIR_VARIABLE),
        release_dir=release_dir,
    )
    if args.dry_run:
        user = "<uid>:<gid>"
        _print(
            {
                "spec": spec.to_document(),
                "docker": launch.docker_argv(config, spec, user, locations),
            }
        )
        return EXIT_OK
    started, document = launch.start(config, spec, docker, locations)
    if not started:
        print(f"lake_runs: {document['error']}", file=sys.stderr)
        return EXIT_FAILED
    run_dir = launch.run_dir(config, spec.run_id)
    written = {"write_prefix": spec.write_prefix}
    if spec.gold_write_prefix is not None:
        written["gold_write_prefix"] = spec.gold_write_prefix
    _print(
        {
            "run_id": spec.run_id,
            **written,
            "status": str(run_dir / "status.json"),
            "logs": str(run_dir / "logs"),
            "query": f"python3 -m lake_runs --config {args.config} status {spec.run_id}",
        }
    )
    return EXIT_OK


def _status(args, config: HostConfig, docker: launch.Docker) -> int:
    if args.run_id is None:
        _print({"runs": launch.query_all(config, docker)})
        return EXIT_OK
    document = launch.query(config, args.run_id, docker)
    _print(document)
    return _STATE_EXITS.get(document["state"], EXIT_RUNNING)


def main(
    argv: list[str] | None = None,
    *,
    docker: launch.Docker = launch.run_docker,
    release_dir: Path = SOURCE_ROOT,
) -> int:
    try:
        args = build_parser().parse_args(argv)
    except SystemExit as exc:
        return int(exc.code or 0)
    try:
        args.config, config = load_host_config(args.config)
        if args.command == "start":
            return _start(args, config, release_dir, docker)
        if args.command == "prune":
            _print(launch.prune(config, args.keep, docker))
            return EXIT_OK
        return _status(args, config, docker)
    except (ConfigError, SpecError, TargetError, launch.LaunchError) as error:
        print(f"lake_runs: {error}", file=sys.stderr)
        return EXIT_REFUSED
