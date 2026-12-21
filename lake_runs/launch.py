"""Start a run as one detached, memory-capped container, answer status queries, prune containers.

The Docker daemon owns the container, so a run survives the SSH session that started it. Under
``<base_dir>/lake-runs/`` the run directory ``runs/<run_id>`` holds its spec, status and logs,
``work/<run_id>`` its DuckDB spill, and ``.start.lock`` serialises starts. How many runs may run at
once is the host configuration's ``max_concurrent_runs``, under the rules of
``lake_runs.concurrency``; each run takes its own memory cap. Finished containers stay until ``prune``.

The container receives the launcher's configuration locations: ``CS_PLATFORM_HOST_CONFIG`` (the host
configuration the launcher read) and, when the launcher has it, ``CS_PLATFORM_CONFIG_DIR``, each with
its file or directory mounted read-only at the same path.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import stat
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from lake_runs import concurrency, status
from lake_runs.layout import HOME_DIR, RUNNER_DIR, SECRETS_DIR, ContainerLayout
from lake_runs.spec import GOLD_KINDS, RunSpec
from platform_release import images, release_manifest
from platform_release.host_config import (
    HOST_CONFIG_VARIABLE,
    RELEASES_DIR,
    HostConfig,
    container_memory_bytes,
)

RUN_LABEL = "cs.lake-run"
# Names the directory of the real ML configuration.
CONFIG_DIR_VARIABLE = "CS_PLATFORM_CONFIG_DIR"
# Under <base_dir>: run directories, work directories and the start lock.
LAKE_RUNS_DIR = "lake-runs"
# ``.State.Status`` values of a container that ended; any other one may still be doing work.
FINISHED_CONTAINER_STATES = ("exited", "dead")
IMAGE_REPOSITORIES = {"silver": images.SILVER.repository, "gold": images.GOLD.repository}
# Secret files under <base_dir>/secrets, written by the host provisioning (not part of the public repository).
LAKE_FILE = "ovh-s3.env"
IDENTITY_FILE = "identity-resolution.env"
GOLD_PLATFORM_PG_FILE = "gold-platform-pg.env"
# The image of each run kind: a silver-gold run runs in the gold image, which carries the silver
# libraries too.
KIND_GROUPS = {
    "silver": "silver",
    "select": "silver",
    "gold": "gold",
    "silver-gold": "gold",
    "replay": "silver",
}
# The resource sections of each run kind, in the order of its steps.
RESOURCE_SECTIONS = {
    "silver": ("silver",),
    "select": ("silver",),
    "gold": ("gold",),
    "silver-gold": ("silver", "gold"),
    "replay": ("replay",),
}
SECRET_FILES = {
    "silver": (LAKE_FILE, IDENTITY_FILE),
    # The selector judges deferred matches against the identity database.
    "select": (LAKE_FILE, IDENTITY_FILE),
    "gold": (LAKE_FILE, GOLD_PLATFORM_PG_FILE),
    "silver-gold": (LAKE_FILE, IDENTITY_FILE, GOLD_PLATFORM_PG_FILE),
    "replay": (LAKE_FILE, IDENTITY_FILE),
}
TMPFS = "/tmp:rw,exec,size=1g,mode=1777"
_SOURCE_SECRETS_AND_SUPERVISE = (
    f'set -a; for f in {SECRETS_DIR}/*.env; do . "$f"; done; set +a; '
    "exec python3 -m lake_runs.supervise"
)
_RUN_ID = re.compile(r"[a-z0-9][a-z0-9_-]*")

Docker = Callable[[list[str]], subprocess.CompletedProcess]


class LaunchError(RuntimeError):
    """A precondition of a run is not met, or docker cannot be queried."""


@dataclass(frozen=True)
class ConfigurationLocations:
    """Where the launcher finds configuration; its run container is told the same."""

    # The host configuration file the launcher read (--config or CS_PLATFORM_HOST_CONFIG).
    host_config: Path
    # CS_PLATFORM_CONFIG_DIR of the launcher; None when it has none.
    config_dir: str | None
    # The release the launcher runs from, as the launcher sees it.
    release_dir: Path


@dataclass(frozen=True)
class RunContainer:
    container_id: str
    run_id: str
    state: str


def lake_runs_dir(config: HostConfig) -> Path:
    return Path(config.base_dir) / LAKE_RUNS_DIR


def run_dir(config: HostConfig, run_id: str) -> Path:
    return lake_runs_dir(config) / "runs" / run_id


def run_docker(argv: list[str]) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(argv, capture_output=True, text=True)
    except FileNotFoundError as exc:
        raise LaunchError("the docker command is not available") from exc


def read_release(release_dir: Path) -> str:
    """The id of the delivered release this code runs from."""
    try:
        text = (release_dir / release_manifest.MANIFEST_FILE).read_text(encoding="utf-8")
        return release_manifest.own_release_id(text)
    except (OSError, ValueError) as exc:
        raise LaunchError(
            f"{release_dir} has no readable release.json: run this from a delivered release "
            f"(python -m platform_release deliver): {exc}"
        ) from exc


def image_name(group: str, release_id: str) -> str:
    return images.image_name(IMAGE_REPOSITORIES[group], release_id)


def _configuration_options(
    config: HostConfig, release: str, locations: ConfigurationLocations
) -> list[str]:
    """``--env`` and read-only ``--volume`` options of the configuration locations.

    A path through ``current`` is mounted from the run's own release, like the source. A directory
    that does not exist (a release without a private layer) is named but not mounted: docker would
    create it.
    """
    base = Path(config.base_dir)
    current = base / "current"
    values = [(HOST_CONFIG_VARIABLE, str(locations.host_config))]
    if locations.config_dir:
        values.append((CONFIG_DIR_VARIABLE, locations.config_dir))
    options = []
    for variable, value in values:
        path = Path(value)
        # docker reads a relative source as a volume name and ':' as the end of a path.
        if not path.is_absolute() or ":" in value:
            raise LaunchError(f"{variable} must be an absolute path without ':', not {value!r}")
        seen = source = path
        if path.is_relative_to(current):
            inside = path.relative_to(current)
            seen = locations.release_dir / inside
            source = base / RELEASES_DIR / release / inside
        options += ["--env", f"{variable}={value}"]
        if seen.exists():
            options += ["--volume", f"{source}:{value}:ro"]
    return options


def docker_argv(
    config: HostConfig, spec: RunSpec, user: str, locations: ConfigurationLocations
) -> list[str]:
    base = Path(config.base_dir)
    # The source of the image's release, never the path this code was imported from: that one can
    # run through ``current``, which the daemon resolves only when the container starts.
    release = base / RELEASES_DIR / spec.release
    lake_runs = lake_runs_dir(config)
    # The steps of a run follow each other: the container gets the largest cap among them.
    memory = max(
        (config.resources[name].container_memory for name in RESOURCE_SECTIONS[spec.kind]),
        key=container_memory_bytes,
    )
    layout = ContainerLayout()
    sources = [("common/src", layout.common_dir), ("lake_runs", Path(RUNNER_DIR) / "lake_runs")]
    if spec.kind != "gold":
        sources += [("silver", layout.silver_dir), ("pipeline", layout.pipeline_dir)]
    if spec.kind in GOLD_KINDS:
        sources.append(("gold", layout.gold_dir))
    argv = [
        "docker", "run", "--detach", "--init", "--pull", "never",
        "--name", f"cs-lake-run-{spec.run_id}",
        "--label", f"{RUN_LABEL}={spec.run_id}",
        "--user", user,
        "--network", config.docker_network,
        # Swap capped at the memory cap: crossing it kills the run, not the other containers.
        "--memory", memory, "--memory-swap", memory,
        "--ulimit", "nofile=65536:65536",
        "--tmpfs", TMPFS,
        "--env", f"HOME={HOME_DIR}",
        "--env", "USER=lake",
        "--env", f"PYTHONPATH={RUNNER_DIR}",
        "--env", "PYTHONDONTWRITEBYTECODE=1",
        "--env", "PYTHONUNBUFFERED=1",
    ]  # fmt: skip
    argv += _configuration_options(config, spec.release, locations)
    for source, target in sources:
        argv += ["--volume", f"{release / source}:{target.as_posix()}:ro"]
    for name in SECRET_FILES[spec.kind]:
        argv += ["--volume", f"{base / 'secrets' / name}:{SECRETS_DIR}/{name}:ro"]
    argv += ["--volume", f"{run_dir(config, spec.run_id)}:{layout.run_dir.as_posix()}"]
    argv += ["--volume", f"{lake_runs / 'work' / spec.run_id}:{layout.work_dir.as_posix()}"]
    argv += ["--workdir", "/tmp"]
    image = image_name(KIND_GROUPS[spec.kind], spec.release)
    if spec.kind == "gold":
        shim = f"{layout.gold_dir.as_posix()}/scripts/with_lake_secrets.sh"
        argv += ["--env", f"GOLD_SECRETS_DIR={SECRETS_DIR}", "--entrypoint", "sh", image]
        return [*argv, shim, "python3", "-m", "lake_runs.supervise"]
    return [*argv, "--entrypoint", "sh", image, "-c", _SOURCE_SECRETS_AND_SUPERVISE]


def _check_secret_files(config: HostConfig, kind: str) -> None:
    for name in SECRET_FILES[kind]:
        path = Path(config.base_dir) / "secrets" / name
        if not path.is_file():
            raise LaunchError(
                f"secret file {path} is missing (silver/RUNBOOK_windowed_silver_gold_rebuild.md)"
            )
        if stat.S_IMODE(path.stat().st_mode) & 0o077:
            raise LaunchError(f"secret file {path} is readable by others: chmod 600 it")


@contextlib.contextmanager
def _start_lock(base: Path):
    """Hold the host-wide lock of starting a run: one start at a time, no query in between."""
    import fcntl

    base.mkdir(parents=True, exist_ok=True)
    with (base / ".start.lock").open("w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def _query(docker: Docker, argv: list[str]) -> str:
    result = docker(argv)
    if result.returncode != 0:
        raise LaunchError(f"{' '.join(argv[:2])} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def _active_runs(config: HostConfig, docker: Docker) -> dict[str, dict]:
    """``{run_id: status document}`` of every run whose container is running."""
    listing = _query(
        docker,
        [
            "docker", "ps", "--filter", f"label={RUN_LABEL}",
            "--format", f'{{{{.Label "{RUN_LABEL}"}}}}',
        ],
    )  # fmt: skip
    active = {}
    for run_id in listing.split():
        try:
            active[run_id] = status.read(run_dir(config, run_id) / "status.json")
        except (OSError, ValueError) as exc:
            raise LaunchError(
                f"lake run {run_id} is running and its status cannot be read: {exc}"
            ) from exc
    return active


def start(
    config: HostConfig, spec: RunSpec, docker: Docker, locations: ConfigurationLocations
) -> tuple[bool, dict]:
    """Start the run. Returns ``(started, status document)``; raises before anything is created."""
    base = lake_runs_dir(config)
    argv = docker_argv(config, spec, f"{os.getuid()}:{os.getgid()}", locations)
    _check_secret_files(config, spec.kind)
    image = image_name(KIND_GROUPS[spec.kind], spec.release)
    if docker(["docker", "image", "inspect", image]).returncode != 0:
        raise LaunchError(
            f"image {image} is not built on this host (python -m platform_release deliver)"
        )
    with _start_lock(base):
        active = _active_runs(config, docker)
        reason = concurrency.refusal(spec, active, config.max_concurrent_runs)
        if reason:
            raise LaunchError(f"{reason}; query with 'status'")
        # Spill and database files a killed run could not remove; a running run keeps its own.
        if (base / "work").is_dir():
            for leftover in (base / "work").iterdir():
                if leftover.name not in active:
                    shutil.rmtree(leftover)
        directory = run_dir(config, spec.run_id)
        try:
            directory.mkdir(parents=True)
        except FileExistsError as exc:
            raise LaunchError(f"run directory {directory} already exists; start again") from exc
        (directory / "logs").mkdir()
        (base / "work" / spec.run_id).mkdir(parents=True)
        spec.write(directory / "spec.json")
        document = status.initial(spec)
        status.write(directory / "status.json", document)
        result = docker(argv)
        if result.returncode != 0:
            document.update(
                state=status.FAILED,
                finished_at=status.now(),
                error=f"docker run failed (exit {result.returncode}): {result.stderr.strip()}",
            )
            status.write(directory / "status.json", document)
        return result.returncode == 0, document


def _container_state(docker: Docker, run_id: str) -> dict | None:
    found = _query(
        docker, ["docker", "ps", "--all", "--quiet", "--filter", f"label={RUN_LABEL}={run_id}"]
    )
    if not found:
        return None
    return json.loads(_query(docker, ["docker", "inspect", "--format", "{{json .State}}", found]))


def query(config: HostConfig, run_id: str, docker: Docker) -> dict:
    """The status of one run, corrected by the state of its container."""
    path = run_dir(config, run_id) / "status.json"
    if not _RUN_ID.fullmatch(run_id) or not path.is_file():
        raise LaunchError(f"unknown run {run_id!r}")
    document = status.read(path)
    if document["state"] in status.FINISHED:
        return document
    # A start holds the lock until its container exists, so that gap is not read as a lost one.
    with _start_lock(lake_runs_dir(config)):
        container = _container_state(docker, run_id)
    # Read again: the run may have recorded its end while docker was asked.
    return status.reconcile(status.read(path), container)


def query_all(config: HostConfig, docker: Docker) -> list[dict]:
    runs = lake_runs_dir(config) / "runs"
    found = (
        sorted(p.name for p in runs.iterdir() if (p / "status.json").is_file())
        if runs.is_dir()
        else []
    )
    documents = [query(config, run_id, docker) for run_id in found]
    return [{key: d[key] for key in ("run_id", "kind", "state", "write_prefix")} for d in documents]


def containers_to_prune(containers: list[RunContainer], keep: int) -> list[RunContainer]:
    """Finished containers older than the newest ``keep`` finished ones, newest first.

    A container that has not ended is never chosen. Run ids start with their UTC start time, so
    their order is the order of the runs.
    """
    finished = [c for c in containers if c.state in FINISHED_CONTAINER_STATES]
    return sorted(finished, key=lambda c: c.run_id, reverse=True)[keep:]


def _run_containers(docker: Docker) -> list[RunContainer]:
    listing = _query(
        docker,
        [
            "docker", "ps", "--all", "--filter", f"label={RUN_LABEL}",
            "--format", f'{{{{.ID}}}}\t{{{{.Label "{RUN_LABEL}"}}}}\t{{{{.State}}}}',
        ],
    )  # fmt: skip
    return [RunContainer(*line.split("\t")) for line in listing.splitlines() if line.strip()]


def _record_end(config: HostConfig, run_id: str, docker: Docker) -> None:
    """Write what docker knows about an unfinished run before its container is gone."""
    path = run_dir(config, run_id) / "status.json"
    if not _RUN_ID.fullmatch(run_id) or not path.is_file():
        return
    document = status.read(path)
    if document["state"] not in status.FINISHED:
        status.write(path, status.reconcile(document, _container_state(docker, run_id)))


def prune(config: HostConfig, keep: int, docker: Docker) -> dict:
    """Remove finished run containers older than the newest ``keep``; run directories stay."""
    with _start_lock(lake_runs_dir(config)):
        containers = _run_containers(docker)
        removed = containers_to_prune(containers, keep)
        for container in removed:
            _record_end(config, container.run_id, docker)
            _query(docker, ["docker", "rm", container.container_id])
    kept = [c.run_id for c in containers if c not in removed]
    return {"removed": [c.run_id for c in removed], "kept": sorted(kept, reverse=True)}
