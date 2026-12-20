"""``python -m platform_release``: deliver a release to a host, or activate one it has.

Run on the workstation. Exit codes: 0 done; 1 a git or remote step failed; 2 refused (active work
on the host, host facts that disagree, an unknown release, an invalid configuration or argument);
a failed prepare script is a failed remote step.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from platform_release import release
from platform_release.host_config import ConfigError, HostConfig, load_host_config
from platform_release.host_facts import HostFactsError
from platform_release.release_layers import LayerError, load_layers
from platform_release.release_manifest import ManifestError
from platform_release.release_steps import PrepareError, load_prepare_scripts
from platform_release.stack_definition import COMPOSE_FILE, StackDefinition, StackError

# The checkout this code runs from: the repository whose commits are delivered.
SOURCE_ROOT = Path(__file__).resolve().parent.parent

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2
_REFUSALS = (
    ConfigError,
    HostFactsError,
    LayerError,
    ManifestError,
    PrepareError,
    StackError,
    release.RefusedError,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m platform_release", description=__doc__.splitlines()[0]
    )
    parser.add_argument(
        "--config", help="host configuration file; without it the one CS_PLATFORM_HOST_CONFIG names"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    deliver = commands.add_parser(
        "deliver", help="send a commit, build its images, switch current, recreate the stack"
    )
    deliver.add_argument(
        "--ssh-profile", required=True, help="JSON file with an 'ssh_arguments' list"
    )
    deliver.add_argument(
        "--commit", required=True, help="commit or ref to deliver, for example origin/main"
    )
    deliver.add_argument(
        "--force",
        action="store_true",
        help="switch even while Airflow tasks or lake runs are active",
    )
    deliver.add_argument(
        "--dry-run", action="store_true", help="print the remote commands only; nothing is sent"
    )
    deliver.add_argument(
        "--layer",
        action="append",
        default=[],
        metavar="NAME=ARCHIVE",
        help="'git archive' tar unpacked to <release>/NAME/ (repeatable)",
    )
    deliver.add_argument(
        "--stack-file",
        metavar="PATH",
        help=f"compose file inside the release that replaces {COMPOSE_FILE} and builds its image",
    )
    deliver.add_argument(
        "--stack-env",
        metavar="PATH",
        help="env file inside the release, read by compose before airflow-host.env",
    )
    deliver.add_argument(
        "--prepare",
        action="append",
        default=[],
        metavar="NAME=PATH",
        help="'sh' script inside the release, run on the host after the image builds and before "
        "the switch (repeatable, in the order given)",
    )
    activate = commands.add_parser(
        "activate",
        help="switch current to a release on the host and recreate its stack without a build",
    )
    activate.add_argument("release_id", help="name of a directory under <base_dir>/releases")
    activate.add_argument(
        "--ssh-profile", required=True, help="JSON file with an 'ssh_arguments' list"
    )
    activate.add_argument(
        "--dry-run",
        action="store_true",
        help="print the remote commands; the host is only read (facts and release.json)",
    )
    return parser


def _ssh_arguments(profile: str) -> list[str]:
    try:
        arguments = json.loads(Path(profile).read_text(encoding="utf-8"))["ssh_arguments"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ConfigError(f"{profile} is not a JSON file with 'ssh_arguments'") from exc
    if not isinstance(arguments, list) or not all(isinstance(a, str) for a in arguments):
        raise ConfigError(f"'ssh_arguments' of {profile} must be a list of strings")
    return arguments


def _print_plan(description: dict, commands: list[release.RemoteCommand]) -> None:
    listing = [{"phase": c.phase, "command": c.command, "stdin": c.stdin} for c in commands]
    print(json.dumps({**description, "commands": listing}, indent=2))


def _activate(config: HostConfig, args: argparse.Namespace, runner: release.Runner) -> int:
    remote = release.Remote(_ssh_arguments(args.ssh_profile), runner)
    if args.dry_run:
        manifest = release.read_release(remote, config, args.release_id)
        _print_plan(
            {"release_id": manifest.release_id, "commit": manifest.commit},
            release.activation_commands(config, manifest),
        )
        return EXIT_OK
    manifest = release.activate(remote, config, args.release_id)
    print(
        f"activated {manifest.release_id} (commit {manifest.commit}) on {config.base_dir}; "
        "Airflow stack recreated"
    )
    return EXIT_OK


def _deliver(
    config: HostConfig,
    args: argparse.Namespace,
    runner: release.Runner,
    repository: Path,
    steps,
) -> int:
    layers = load_layers(args.layer, reserved=release.RELEASE_PATHS)
    compose_file = COMPOSE_FILE if args.stack_file is None else args.stack_file
    stack = StackDefinition(compose_file, args.stack_env)
    prepare = load_prepare_scripts(args.prepare, reserved=[step.name for step in steps])
    if args.dry_run:
        plan = release.plan_release(
            repository, args.commit, layers=layers, stack=stack, prepare=prepare
        )
        manifest = plan.manifest
        _print_plan(
            {
                "release_id": manifest.release_id,
                "commit": manifest.commit,
                "layers": manifest.layers,
            },
            release.planned_commands(config, plan, steps),
        )
        return EXIT_OK
    remote = release.Remote(_ssh_arguments(args.ssh_profile), runner)
    delivery = release.deliver(
        remote,
        config,
        args.commit,
        repository=repository,
        force=args.force,
        steps=steps,
        layers=layers,
        stack=stack,
        prepare=prepare,
    )
    if delivery.guard_error:
        print(
            f"platform_release: warning: {delivery.guard_error}; switched because of --force",
            file=sys.stderr,
        )
    for active in delivery.forced_over:
        print(f"platform_release: warning: switched over active work: {active}", file=sys.stderr)
    for image in delivery.kept_images:
        print(
            f"platform_release: warning: image {image} kept: a container still uses it",
            file=sys.stderr,
        )
    print(
        f"delivered {delivery.release_id} (commit {delivery.commit}) to {config.base_dir}; "
        "Airflow stack recreated"
    )
    if delivery.pruned:
        print(f"pruned releases: {', '.join(delivery.pruned)}")
    return EXIT_OK


def main(
    argv: list[str] | None = None,
    *,
    runner: release.Runner = release.run_command,
    repository: Path = SOURCE_ROOT,
    steps=release.RELEASE_STEPS,
) -> int:
    try:
        args = build_parser().parse_args(argv)
    except SystemExit as exc:
        return int(exc.code or 0)
    try:
        _, config = load_host_config(args.config)
        if args.command == "activate":
            return _activate(config, args, runner)
        return _deliver(config, args, runner, repository, steps)
    except _REFUSALS as error:
        print(f"platform_release: {error}", file=sys.stderr)
        return EXIT_REFUSED
    except release.ReleaseError as error:
        print(f"platform_release: {error}", file=sys.stderr)
        return EXIT_FAILED
