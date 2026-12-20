"""``python -m delivery_sandbox``: start and remove a disposable local delivery host.

Exit codes: 0 done, 1 a Docker or SSH step failed (``down`` removes what was created), 2 refused
(too little free space, a sandbox already there, an invalid host configuration or argument).
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

from delivery_sandbox import lifecycle
from platform_release.host_config import ConfigError

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m delivery_sandbox", description=__doc__.splitlines()[0]
    )
    commands = parser.add_subparsers(dest="command", required=True)
    up = commands.add_parser("up", help="start a sandbox host and write its SSH profile")
    down = commands.add_parser("down", help="remove the sandbox's container, volume and image")
    for command in (up, down):
        command.add_argument(
            "--directory",
            required=True,
            type=Path,
            help="directory of this sandbox's state, key, SSH profile and host configuration",
        )
    up.add_argument(
        "--host-config",
        required=True,
        type=Path,
        help="host configuration to start from; base directory, address and ids become the sandbox's",
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    runner: lifecycle.Runner = lifecycle.run_command,
    disk_usage=shutil.disk_usage,
) -> int:
    try:
        args = build_parser().parse_args(argv)
    except SystemExit as exc:
        return int(exc.code or 0)
    sandbox = lifecycle.Sandbox(args.directory, runner, disk_usage)
    try:
        if args.command == "up":
            sandbox.up(args.host_config)
            _print_next_step(sandbox.directory)
        else:
            sandbox.down()
            print(f"the sandbox of {sandbox.directory} is removed")
    except (lifecycle.RefusedError, ConfigError) as error:
        print(f"delivery_sandbox: {error}", file=sys.stderr)
        return EXIT_REFUSED
    except lifecycle.SandboxError as error:
        print(f"delivery_sandbox: {error}", file=sys.stderr)
        return EXIT_FAILED
    return EXIT_OK


def _print_next_step(directory: Path) -> None:
    config = (directory / lifecycle.CONFIG_FILE).as_posix()
    profile = (directory / lifecycle.PROFILE_FILE).as_posix()
    print(
        "the sandbox host is up. Deliver to it with:\n"
        f'  python -m platform_release --config "{config}" deliver --ssh-profile "{profile}" '
        "--commit HEAD"
    )
