"""Deliver a release to a host, or activate one the host already has (run on the workstation).

The server has no GitHub credentials, so the workstation streams ``git archive`` of the commit over
ssh into ``<base_dir>/releases/<release_id>``, and each layer archive of the caller into
``<release>/<layer>``; ``release.json`` records what the release is made of. A delivery runs these,
each only after the previous one succeeded: the host preflight, the extraction, the image builds,
the registered release steps and the caller's prepare scripts, the active-work guard (Airflow and
lake runs), the switch of ``current`` with ``airflow-host.env``, ``docker compose up`` of the stack,
and pruning. A failure before the switch leaves ``current`` and the stack on the old release. An
activation switches to a release still on the host and recreates its stack without a build or a
step, behind the same preflight and guard.

Every path and value placed in a remote command is quoted with ``shlex.quote``.
"""

from __future__ import annotations

import io
import json
import shlex
import subprocess
import tarfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath

from lake_runs.launch import RUN_LABEL
from platform_release import airflow_host_env, host_facts
from platform_release.host_config import RELEASES_DIR, HostConfig
from platform_release.images import AIRFLOW, IMAGE_BUILDS, ImageBuild, image_name, image_tag
from platform_release.release_layers import Layer
from platform_release.release_manifest import (
    MANIFEST_FILE,
    ReleaseManifest,
    is_release_id,
    new_release_id,
    parse,
)
from platform_release.release_steps import (
    RELEASE_STEPS,
    PrepareError,
    PrepareScript,
    ReleaseContext,
    ReleaseStep,
)
from platform_release.stack_definition import (
    COMPOSE_FILE,
    PROJECT,
    SCHEDULER_SERVICE,
    StackDefinition,
    StackError,
)

RELEASE_PATHS = (
    "silver",
    "pipeline",
    "common",
    "gold",
    "lake_runs",
    "platform_release",
    "deploy",
    "ml",
)
# Task instance states that mean work is running or about to run (spec "Release").
ACTIVE_TASK_STATES = ("running", "queued", "scheduled", "deferred", "up_for_retry", "restarting")

# Line markers of the guard, prune and image queries; the program writes these lines itself.
_ACTIVE_TASK = "ACTIVE_TASK"
_TASKS_CHECKED = "TASKS_CHECKED"
_NO_SCHEDULER = "AIRFLOW_SCHEDULER_NOT_RUNNING"
_LAKE_RUN = "LAKE_RUN"
_RELEASE = "RELEASE"
_IMAGE = "IMAGE"
_KEPT_IMAGE = "KEPT_IMAGE"
_MISSING_IMAGE = "MISSING_IMAGE"
# What an operator can do when the guard stops a delivery, and when it stops an activation.
_DELIVER_OVERRIDE = "--force overrides"
_ACTIVATE_OVERRIDE = "activate has no --force: let the work finish or stop it"

# Run inside the scheduler container: Airflow's own session reads the metadata database.
_TASK_QUERY = f"""\
import json
from airflow.models.taskinstance import TaskInstance
from airflow.utils.session import create_session
states = {list(ACTIVE_TASK_STATES)!r}
with create_session() as session:
    rows = (
        session.query(
            TaskInstance.dag_id,
            TaskInstance.run_id,
            TaskInstance.task_id,
            TaskInstance.map_index,
            TaskInstance.state,
        )
        .filter(TaskInstance.state.in_(states))
        .all()
    )
keys = ("dag_id", "run_id", "task_id", "map_index", "state")
for row in rows:
    print("{_ACTIVE_TASK} " + json.dumps({{k: str(v) for k, v in zip(keys, row)}}))
print("{_TASKS_CHECKED} %d" % len(rows))
"""

Runner = Callable[..., subprocess.CompletedProcess]


class ReleaseError(RuntimeError):
    """The commit could not be delivered, built or started."""


class RefusedError(ReleaseError):
    """The host or the request does not allow it; nothing was switched."""


class ActiveWorkError(RefusedError):
    """Work is running on the host; nothing was switched."""

    def __init__(self, active: list[str], override: str = _DELIVER_OVERRIDE) -> None:
        super().__init__(
            f"active work on the host, nothing switched ({override}): " + "; ".join(active)
        )
        self.active = active


def run_command(
    argv: list[str], *, input: bytes | None = None, capture: bool = False
) -> subprocess.CompletedProcess:
    return subprocess.run(argv, input=input, capture_output=capture)


class Remote:
    """Shell commands on the host over ssh."""

    def __init__(self, ssh_arguments: Sequence[str], runner: Runner = run_command) -> None:
        self._ssh_arguments = list(ssh_arguments)
        self._runner = runner

    def run(self, command: str, input: bytes | None = None) -> None:
        """Run with output on this terminal; raise when it fails."""
        result = self._runner(["ssh", *self._ssh_arguments, command], input=input)
        if result.returncode != 0:
            raise ReleaseError(f"remote command failed (exit {result.returncode}): {command}")

    def query(self, command: str, input: bytes | None = None) -> str:
        """Run and return standard output; raise when it fails."""
        result = self._runner(["ssh", *self._ssh_arguments, command], input=input, capture=True)
        if result.returncode != 0:
            error = (result.stderr or b"").decode("utf-8", errors="replace").strip()
            raise ReleaseError(f"remote query failed (exit {result.returncode}): {error}")
        return (result.stdout or b"").decode("utf-8", errors="replace")


@dataclass(frozen=True)
class HostPaths:
    base_dir: PurePosixPath
    release_id: str

    @property
    def releases(self) -> PurePosixPath:
        return self.base_dir / RELEASES_DIR

    @property
    def release(self) -> PurePosixPath:
        return self.releases / self.release_id

    @property
    def current(self) -> PurePosixPath:
        return self.base_dir / "current"

    @property
    def host_env(self) -> PurePosixPath:
        return self.base_dir / airflow_host_env.FILE_NAME


@dataclass(frozen=True)
class RemoteCommand:
    phase: str
    command: str
    # What the command reads on standard input, for the dry-run listing.
    stdin: str | None = None
    # The bytes streamed to it.
    input: bytes | None = field(default=None, repr=False)


@dataclass(frozen=True)
class ReleasePlan:
    """What a delivery sends (the public tree and the caller's layers), makes and prepares."""

    manifest: ReleaseManifest
    archive: bytes = field(repr=False)
    layers: tuple[Layer, ...] = ()
    prepare: tuple[PrepareScript, ...] = ()


@dataclass
class Delivery:
    commit: str
    release_id: str
    # Active work found by the guard and overridden with --force.
    forced_over: list[str] = field(default_factory=list)
    guard_error: str | None = None
    pruned: list[str] = field(default_factory=list)
    kept_images: list[str] = field(default_factory=list)


def _q(value: PurePosixPath | str) -> str:
    return shlex.quote(str(value))


def _publish(paths: HostPaths, manifest: ReleaseManifest) -> str:
    """Write ``release.json`` and give the complete release its name."""
    final, partial = _q(paths.release), _q(f"{paths.release}.partial")
    return (
        f"; printf '%s' {_q(manifest.render())} > {partial}/{MANIFEST_FILE}; mv {partial} {final}"
    )


def extract_command(paths: HostPaths, manifest: ReleaseManifest, *, complete: bool) -> str:
    """Unpack the public archive on standard input; ``complete`` when no layer follows.

    A delivered release only reads it and is touched: pruning keeps the most recently delivered.
    """
    final, partial = _q(paths.release), _q(f"{paths.release}.partial")
    publish = _publish(paths, manifest) if complete else ""
    return (
        f"set -eu; if [ -e {final}/{MANIFEST_FILE} ]; then cat > /dev/null; "
        f"touch {final}/{MANIFEST_FILE}; else "
        f"rm -rf {partial}; mkdir -p {partial}; tar -xf - -C {partial}{publish}; fi"
    )


def layer_command(
    paths: HostPaths, name: str, manifest: ReleaseManifest, *, complete: bool
) -> str:
    """Unpack the layer archive on standard input; ``complete`` for the last layer."""
    final, target = _q(paths.release), _q(f"{paths.release}.partial/{name}")
    publish = _publish(paths, manifest) if complete else ""
    # mkdir without -p: a layer never unpacks into a directory the release already has.
    return (
        f"set -eu; if [ -e {final}/{MANIFEST_FILE} ]; then cat > /dev/null; else "
        f"mkdir {target}; tar -xf - -C {target}{publish}; fi"
    )


def _build_command(paths: HostPaths, build: ImageBuild) -> str:
    arguments = "".join(
        f"--build-arg {_q(f'{name}={image_name(base.repository, paths.release_id)}')} "
        for name, base in build.image_arguments
    )
    return (
        f"docker build -t {_q(image_name(build.repository, paths.release_id))} "
        f"-f {_q(paths.release / build.dockerfile)} {arguments}{_q(paths.release / build.context)}"
    )


def build_commands(paths: HostPaths, stack: StackDefinition = StackDefinition()) -> list[str]:
    return [
        _build_command(paths, build)
        for build in IMAGE_BUILDS
        if not (build == AIRFLOW and stack.builds_its_image)
    ]


def stack_build_command(paths: HostPaths, stack: StackDefinition) -> str:
    """Build the image of a caller's stack, with ``airflow-host.env`` from standard input.

    Fails before the switch when the stack has no scheduler service, which the active-work guard
    asks, or does not build the image the release is pruned by.
    """
    env = paths.release / airflow_host_env.FILE_NAME
    compose = shlex.join(stack.compose_argv(paths.release, env))
    return (
        f"set -eu; umask 022; cat > {_q(env)}; "
        f"{compose} config --services | grep -qxF {_q(SCHEDULER_SERVICE)}; "
        f"{compose} build; "
        f"docker image inspect {_q(image_name(AIRFLOW.repository, paths.release_id))} > /dev/null"
    )


def guard_command() -> str:
    """Active task instances (through the running scheduler) and running lake run containers."""
    project = _q(f"label=com.docker.compose.project={PROJECT}")
    service = _q(f"label=com.docker.compose.service={SCHEDULER_SERVICE}")
    # Several scheduler ids make 'docker exec' fail: the guard then fails, it never passes.
    return (
        f"set -eu; scheduler=$(docker ps --quiet --filter {project} --filter {service}); "
        f'if [ -z "$scheduler" ]; then echo {_NO_SCHEDULER}; '
        f'else docker exec "$scheduler" python -c {_q(_TASK_QUERY)}; fi; '
        f"docker ps --filter {_q(f'label={RUN_LABEL}')} "
        f"--format {_q(_LAKE_RUN + ' {{.Names}}')}"
    )


def switch_command(paths: HostPaths) -> str:
    """Write ``airflow-host.env`` from standard input and point ``current`` at the release."""
    env, env_partial = _q(paths.host_env), _q(f"{paths.host_env}.partial")
    current, link_partial = _q(paths.current), _q(f"{paths.current}.partial")
    return (
        f"set -eu; umask 022; cat > {env_partial}; "
        f"ln -sfn {_q(paths.release)} {link_partial}; mv -T {link_partial} {current}; "
        f"mv {env_partial} {env}"
    )


def compose_up_command(
    paths: HostPaths, stack: StackDefinition = StackDefinition(), *, no_build: bool = False
) -> str:
    compose = stack.compose_argv(paths.current, paths.host_env)
    argv = [*compose, "up", "--detach", "--remove-orphans"]
    # An image of a compose file with a build section was built before the switch.
    if no_build or stack.builds_its_image:
        argv.append("--no-build")
    return shlex.join(argv)


def prune_query_command(paths: HostPaths) -> str:
    """Delivered releases with their delivery time, and the images of running containers."""
    return (
        f"set -eu; find {_q(paths.releases)} -mindepth 2 -maxdepth 2 -name release.json "
        f"-printf {_q(_RELEASE + ' %T@ %h' + chr(92) + 'n')}; "
        f"docker ps --format {_q(_IMAGE + ' {{.Image}}')}"
    )


def remove_releases_command(paths: HostPaths, release_ids: Sequence[str]) -> str:
    """Remove release directories and their images; print the images docker refused to remove."""
    directories = " ".join(_q(paths.releases / release_id) for release_id in release_ids)
    images = " ".join(
        _q(image_name(build.repository, release_id))
        for release_id in release_ids
        for build in IMAGE_BUILDS
    )
    # A finished container still using an image makes 'docker image rm' fail: it is reported.
    return (
        f"set -eu; rm -rf -- {directories}; for image in {images}; do "
        f'if docker image inspect "$image" > /dev/null 2>&1 && '
        f'! docker image rm "$image" > /dev/null 2>&1; then echo "{_KEPT_IMAGE} $image"; fi; done'
    )


def release_query_command(paths: HostPaths) -> str:
    """Print the release's ``release.json``; nothing when the host does not have the release."""
    manifest = _q(paths.release / MANIFEST_FILE)
    return f"if [ -f {manifest} ]; then cat {manifest}; fi"


def images_check_command(paths: HostPaths) -> str:
    """Print each image of the release that the host no longer has."""
    images = " ".join(
        _q(image_name(build.repository, paths.release_id)) for build in IMAGE_BUILDS
    )
    return (
        f'for image in {images}; do docker image inspect "$image" > /dev/null 2>&1 || '
        f'echo "{_MISSING_IMAGE} $image"; done'
    )


def step_commands(
    paths: HostPaths, commit: str, steps: Sequence[ReleaseStep]
) -> list[RemoteCommand]:
    context = ReleaseContext(
        paths.base_dir, paths.release, commit, image_name(AIRFLOW.repository, paths.release_id)
    )
    return [RemoteCommand(f"step:{step.name}", step.command(context)) for step in steps]


def preflight_command(config: HostConfig) -> RemoteCommand:
    return RemoteCommand("preflight", host_facts.facts_command(config.base_dir))


def preparation_commands(
    config: HostConfig, plan: ReleasePlan, steps: Sequence[ReleaseStep]
) -> list[RemoteCommand]:
    """Everything a delivery runs between the preflight and the guard."""
    manifest = plan.manifest
    paths = HostPaths(config.base_dir, manifest.release_id)
    commands = [
        RemoteCommand(
            "extract",
            extract_command(paths, manifest, complete=not plan.layers),
            f"git archive of {manifest.commit}",
            plan.archive,
        )
    ]
    for number, layer in enumerate(plan.layers, 1):
        command = layer_command(paths, layer.name, manifest, complete=number == len(plan.layers))
        commands.append(
            RemoteCommand(
                f"layer:{layer.name}",
                command,
                f"{layer.name} layer at {layer.commit}",
                layer.archive,
            )
        )
    commands += [RemoteCommand("build", c) for c in build_commands(paths, manifest.stack)]
    if manifest.stack.builds_its_image:
        env = airflow_host_env.render(config, manifest.commit, manifest.release_id)
        command = stack_build_command(paths, manifest.stack)
        commands.append(RemoteCommand("stack-build", command, env, env.encode("utf-8")))
    steps = [*steps, *(script.step() for script in plan.prepare)]
    return commands + step_commands(paths, manifest.commit, steps)


def switch_commands(
    config: HostConfig, manifest: ReleaseManifest, *, no_build: bool = False
) -> list[RemoteCommand]:
    """Make the release current and recreate its stack."""
    paths = HostPaths(config.base_dir, manifest.release_id)
    env = airflow_host_env.render(config, manifest.commit, manifest.release_id)
    return [
        RemoteCommand("switch", switch_command(paths), env, env.encode("utf-8")),
        RemoteCommand("compose", compose_up_command(paths, manifest.stack, no_build=no_build)),
    ]


def planned_commands(
    config: HostConfig, plan: ReleasePlan, steps: Sequence[ReleaseStep] = RELEASE_STEPS
) -> list[RemoteCommand]:
    """Every remote command of a delivery, in order. Removal follows from the prune query."""
    paths = HostPaths(config.base_dir, plan.manifest.release_id)
    return [
        preflight_command(config),
        *preparation_commands(config, plan, steps),
        RemoteCommand("guard", guard_command()),
        *switch_commands(config, plan.manifest),
        RemoteCommand("prune", prune_query_command(paths)),
    ]


def activation_commands(config: HostConfig, manifest: ReleaseManifest) -> list[RemoteCommand]:
    """Every remote command of an activation, in order."""
    paths = HostPaths(config.base_dir, manifest.release_id)
    return [
        preflight_command(config),
        RemoteCommand("release", release_query_command(paths)),
        RemoteCommand("images", images_check_command(paths)),
        RemoteCommand("guard", guard_command()),
        *switch_commands(config, manifest, no_build=True),
    ]


def active_work(output: str) -> list[str]:
    """Describe each active task and lake run in the guard's output; refuse an incomplete answer."""
    lines = output.splitlines()
    checked = [line for line in lines if line.startswith(f"{_TASKS_CHECKED} ")]
    if len(checked) + lines.count(_NO_SCHEDULER) != 1:
        raise ReleaseError("the active-work check did not report on Airflow's task instances")
    found = []
    for line in lines:
        marker, _, rest = line.partition(" ")
        if marker == _ACTIVE_TASK:
            task = json.loads(rest)
            found.append(
                f"Airflow task {task['dag_id']}.{task['task_id']} "
                f"(run {task['run_id']}, map index {task['map_index']}) is {task['state']}"
            )
        elif marker == _LAKE_RUN:
            found.append(f"lake run container {rest} is running")
    return found


def prunable(
    releases: Sequence[tuple[float, str]], current: str, in_use: set[str], retention: int
) -> list[str]:
    """Release ids to remove: all but the newest ``retention``, ``current`` and those in use.

    ``releases`` holds ``(delivery time, release id)``; ``in_use`` holds the image tags of running
    containers.
    """
    newest_first = sorted(releases, key=lambda release: release[0], reverse=True)
    return sorted(
        release_id
        for _, release_id in newest_first[retention:]
        if release_id != current and image_tag(release_id) not in in_use
    )


def _parse_prune_query(output: str, paths: HostPaths) -> tuple[list[tuple[float, str]], set[str]]:
    releases, in_use = [], set()
    repositories = {build.repository for build in IMAGE_BUILDS}
    for line in output.splitlines():
        marker, _, rest = line.partition(" ")
        if marker == _RELEASE:
            mtime, _, directory = rest.partition(" ")
            path = PurePosixPath(directory)
            if path.parent == paths.releases and is_release_id(path.name):
                releases.append((float(mtime), path.name))
        elif marker == _IMAGE:
            repository, _, tag = rest.strip().partition(":")
            if repository in repositories:
                in_use.add(tag)
    return releases, in_use


def _prune(remote: Remote, paths: HostPaths, retention: int, delivery: Delivery) -> None:
    releases, in_use = _parse_prune_query(remote.query(prune_query_command(paths)), paths)
    release_ids = prunable(releases, paths.release_id, in_use, retention)
    if not release_ids:
        return
    output = remote.query(remove_releases_command(paths, release_ids))
    delivery.pruned = release_ids
    delivery.kept_images = [
        line.partition(" ")[2] for line in output.splitlines() if line.startswith(_KEPT_IMAGE)
    ]


def _git(repository: Path, *argv: str) -> bytes:
    # No line-ending conversion: the files run on Linux, whatever the workstation checks out.
    command = [
        "git",
        "-c",
        "core.autocrlf=false",
        "-c",
        "core.eol=lf",
        "-C",
        str(repository),
        *argv,
    ]
    result = subprocess.run(command, capture_output=True)
    if result.returncode != 0:
        raise ReleaseError(
            result.stderr.decode("utf-8", errors="replace").strip() or f"git {argv[0]} failed"
        )
    return result.stdout


def resolve_commit(repository: Path, ref: str) -> str:
    try:
        commit = _git(repository, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}")
    except ReleaseError as exc:
        raise ReleaseError(f"{ref!r} is not a commit of this repository: {exc}") from exc
    return commit.decode("ascii").strip()


def commit_time(repository: Path, commit: str) -> int:
    return int(_git(repository, "show", "--no-patch", "--format=%ct", commit))


def _release_files(archive: bytes, layers: Sequence[Layer]) -> set[str]:
    """Paths of the files the release will hold, relative to its directory."""
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as public:
        files = {member.name for member in public.getmembers() if member.isfile()}
    files.update(f"{layer.name}/{name}" for layer in layers for name in layer.files)
    return files


def _check_stack_files(stack: StackDefinition, files: set[str]) -> None:
    """Refuse a stack file that the release will not have: found only after the switch else."""
    for name in stack.files:
        if name not in files:
            # The default compose file is the deployer's own: the public tree does not hold one.
            advice = "; commit it or pass --stack-file" if name == COMPOSE_FILE else ""
            raise StackError(
                f"stack file {name} is in neither the public tree nor a layer{advice}"
            )


def _check_prepare_scripts(scripts: Sequence[PrepareScript], files: set[str]) -> None:
    """Refuse a prepare script that the release will not have: found only after the builds else."""
    for script in scripts:
        if script.path not in files:
            raise PrepareError(
                f"prepare script {script.path} is in neither the public tree nor a layer"
            )


def plan_release(
    repository: Path,
    ref: str,
    *,
    layers: Sequence[Layer] = (),
    stack: StackDefinition = StackDefinition(),
    prepare: Sequence[PrepareScript] = (),
) -> ReleasePlan:
    commit = resolve_commit(repository, ref)
    archive = _git(repository, "archive", "--format=tar", commit, "--", *RELEASE_PATHS)
    files = _release_files(archive, layers)
    _check_stack_files(stack, files)
    _check_prepare_scripts(prepare, files)
    release_id = new_release_id(
        commit,
        max([commit_time(repository, commit), *(layer.commit_time for layer in layers)]),
        {layer.name: (layer.commit, layer.digest) for layer in layers},
        stack,
    )
    manifest = ReleaseManifest(
        release_id, commit, {layer.name: layer.commit for layer in layers}, stack
    )
    return ReleasePlan(manifest, archive, tuple(layers), tuple(prepare))


def check_host(remote: Remote, config: HostConfig) -> None:
    """Refuse a host whose facts disagree with the configuration."""
    host_facts.check(remote.query(preflight_command(config).command), config)


def deliver(
    remote: Remote,
    config: HostConfig,
    ref: str,
    *,
    repository: Path,
    force: bool = False,
    steps: Sequence[ReleaseStep] = RELEASE_STEPS,
    layers: Sequence[Layer] = (),
    stack: StackDefinition = StackDefinition(),
    prepare: Sequence[PrepareScript] = (),
) -> Delivery:
    """Deliver ``ref`` with the caller's layers, make it current and recreate the stack."""
    plan = plan_release(repository, ref, layers=layers, stack=stack, prepare=prepare)
    manifest = plan.manifest
    paths = HostPaths(config.base_dir, manifest.release_id)
    # Both render airflow-host.env: a value it cannot hold is refused before anything is sent.
    preparation = preparation_commands(config, plan, steps)
    switching = switch_commands(config, manifest)
    delivery = Delivery(manifest.commit, manifest.release_id)

    check_host(remote, config)
    for command in preparation:
        remote.run(command.command, input=command.input)
    try:
        active = active_work(remote.query(guard_command()))
    except ReleaseError as exc:
        if not force:
            raise ReleaseError(f"{exc}; nothing switched ({_DELIVER_OVERRIDE})") from exc
        delivery.guard_error = str(exc)
    else:
        if active and not force:
            raise ActiveWorkError(active)
        delivery.forced_over = active
    for command in switching:
        remote.run(command.command, input=command.input)
    _prune(remote, paths, config.release_retention, delivery)
    return delivery


def read_release(remote: Remote, config: HostConfig, release_id: str) -> ReleaseManifest:
    """The manifest of a release on a host that agrees with the configuration; reads only."""
    if not is_release_id(release_id):
        raise RefusedError(f"{release_id!r} is not a release id")
    check_host(remote, config)
    text = remote.query(release_query_command(HostPaths(config.base_dir, release_id)))
    if not text.strip():
        raise RefusedError(
            f"release {release_id} is not on the host (no releases/{release_id}/{MANIFEST_FILE})"
        )
    return parse(text, release_id)


def activate(remote: Remote, config: HostConfig, release_id: str) -> ReleaseManifest:
    """Make a release still on the host current and recreate its stack, without a build.

    The active-work guard has no override here.
    """
    manifest = read_release(remote, config, release_id)
    switching = switch_commands(config, manifest, no_build=True)
    paths = HostPaths(config.base_dir, release_id)
    missing = [
        line.partition(" ")[2]
        for line in remote.query(images_check_command(paths)).splitlines()
        if line.startswith(f"{_MISSING_IMAGE} ")
    ]
    if missing:
        raise RefusedError(
            f"release {release_id} lacks the image(s) {', '.join(missing)}: nothing switched; "
            "deliver it again to build them"
        )
    try:
        active = active_work(remote.query(guard_command()))
    except ReleaseError as exc:
        raise ReleaseError(f"{exc}; nothing switched ({_ACTIVATE_OVERRIDE})") from exc
    if active:
        raise ActiveWorkError(active, _ACTIVATE_OVERRIDE)
    for command in switching:
        remote.run(command.command, input=command.input)
    return manifest
