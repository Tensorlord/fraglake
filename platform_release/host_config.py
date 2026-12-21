"""Host configuration: the values that differ per host, each required and checked.

One JSON file per host, read by ``platform_release`` and ``lake_runs``; its keys are those of
``deploy/hosts/home_server.example.json``. No value has a default in code, an unknown key is refused,
and no secret belongs in the file.

Which file: the ``--config`` argument, else the file ``CS_PLATFORM_HOST_CONFIG`` names (a process
that takes no argument, such as an Airflow task). No path is assumed (:func:`load_host_config`).
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

CONFIG_VERSION = 3
# Names the host configuration file when no --config argument is given.
HOST_CONFIG_VARIABLE = "CS_PLATFORM_HOST_CONFIG"
# Under base_dir: one source tree per delivered release.
RELEASES_DIR = "releases"
RESOURCE_SECTIONS = ("silver", "gold", "replay")
# The services of the Airflow stack; each has a memory limit.
AIRFLOW_SERVICES = ("init", "apiserver", "scheduler", "dag_processor", "triggerer")
_AIRFLOW_KEYS = (
    "bind_address",
    "port",
    "uid",
    "gid",
    "docker_gid",
    "memory",
    "parallelism",
    "max_active_tasks_per_dag",
)
_TOP_KEYS = (
    "version",
    "base_dir",
    "docker_network",
    "release_retention",
    "max_concurrent_runs",
    "resources",
    "gold_dbt_threads",
    "airflow",
)
_ID_MAX = 65534
# Concurrent commits to one Delta table were measured with up to this many writers; from three on,
# a commit now and then runs out of delta-rs' own retries.
_MAX_CONCURRENT_RUNS = 8

_NETWORK = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
_DUCKDB_SIZE = re.compile(r"([1-9][0-9]*)(MB|GB|MiB|GiB)")
_CONTAINER_SIZE = re.compile(r"([1-9][0-9]*)([mg])")
_UNIT_BYTES = {"MB": 10**6, "GB": 10**9, "MiB": 2**20, "GiB": 2**30, "m": 2**20, "g": 2**30}


class ConfigError(ValueError):
    """The host configuration is missing a value or holds an invalid one."""


@dataclass(frozen=True)
class Resources:
    duckdb_threads: int
    duckdb_memory_limit: str
    container_memory: str


@dataclass(frozen=True)
class AirflowSettings:
    """Non-secret values of the Airflow stack, rendered into ``airflow-host.env``."""

    bind_address: str
    port: int
    uid: int
    gid: int
    docker_gid: int
    # Container memory limit per service of ``AIRFLOW_SERVICES``, docker syntax (``3g``).
    memory: dict[str, str]
    parallelism: int
    max_active_tasks_per_dag: int


@dataclass(frozen=True)
class HostConfig:
    base_dir: PurePosixPath
    docker_network: str
    release_retention: int
    # Lake runs of one kind that may run at once; each takes its own memory cap.
    max_concurrent_runs: int
    resources: dict[str, Resources]
    # dbt threads of a gold run: models built and written at the same time.
    gold_dbt_threads: int
    airflow: AirflowSettings


def _object(value: Any, name: str, keys: tuple[str, ...]) -> dict:
    if not isinstance(value, dict):
        raise ConfigError(f"{name} must be an object")
    missing = [key for key in keys if key not in value]
    if missing:
        raise ConfigError(f"{name} lacks {', '.join(missing)}")
    unknown = sorted(set(value) - set(keys))
    if unknown:
        raise ConfigError(f"{name} has unknown key(s) {', '.join(unknown)}")
    return value


def _text(value: Any, name: str, grammar: re.Pattern[str]) -> str:
    if not isinstance(value, str) or not grammar.fullmatch(value):
        raise ConfigError(f"{name} is missing or malformed")
    return value


def _integer(value: Any, name: str, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ConfigError(f"{name} must be an integer in {low}-{high}")
    return value


def _path(value: Any, name: str) -> PurePosixPath:
    # ':' would split a docker --volume option.
    if not isinstance(value, str) or ":" in value or not PurePosixPath(value).is_absolute():
        raise ConfigError(f"{name} must be an absolute POSIX path without ':'")
    return PurePosixPath(value)


def _bytes(value: Any, name: str, grammar: re.Pattern[str]) -> int:
    match = grammar.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise ConfigError(
            f"{name} is not a memory size such as {'6GB' if 'B' in grammar.pattern else '9g'}"
        )
    return int(match.group(1)) * _UNIT_BYTES[match.group(2)]


def container_memory_bytes(size: str) -> int:
    """A container memory size of the host configuration (``9g``) in bytes."""
    return _bytes(size, "container_memory", _CONTAINER_SIZE)


def _address(value: Any, name: str) -> str:
    try:
        address = ipaddress.IPv4Address(value) if isinstance(value, str) else None
    except ipaddress.AddressValueError:
        address = None
    # The UI is published on one address of the host, never on every interface.
    if address is None or address.is_unspecified:
        raise ConfigError(f"{name} must be one IPv4 address of the host, not 0.0.0.0")
    return str(address)


def _resources(value: Any, name: str) -> Resources:
    section = _object(value, name, ("duckdb_threads", "duckdb_memory_limit", "container_memory"))
    threads = _integer(section["duckdb_threads"], f"{name}.duckdb_threads", 1, 1024)
    duckdb = _bytes(section["duckdb_memory_limit"], f"{name}.duckdb_memory_limit", _DUCKDB_SIZE)
    container = _bytes(section["container_memory"], f"{name}.container_memory", _CONTAINER_SIZE)
    if duckdb >= container:
        raise ConfigError(
            f"{name}.duckdb_memory_limit must be below {name}.container_memory: the rest of the "
            "process needs memory beside DuckDB"
        )
    return Resources(threads, section["duckdb_memory_limit"], section["container_memory"])


def _airflow(value: Any) -> AirflowSettings:
    section = _object(value, "airflow", _AIRFLOW_KEYS)
    memory = _object(section["memory"], "airflow.memory", AIRFLOW_SERVICES)
    for service in AIRFLOW_SERVICES:
        _bytes(memory[service], f"airflow.memory.{service}", _CONTAINER_SIZE)
    return AirflowSettings(
        bind_address=_address(section["bind_address"], "airflow.bind_address"),
        port=_integer(section["port"], "airflow.port", 1, 65535),
        # Never root: the stack runs as the host user that owns the lake run directories.
        uid=_integer(section["uid"], "airflow.uid", 1, _ID_MAX),
        gid=_integer(section["gid"], "airflow.gid", 0, _ID_MAX),
        docker_gid=_integer(section["docker_gid"], "airflow.docker_gid", 1, _ID_MAX),
        memory={service: memory[service] for service in AIRFLOW_SERVICES},
        parallelism=_integer(section["parallelism"], "airflow.parallelism", 1, 1024),
        max_active_tasks_per_dag=_integer(
            section["max_active_tasks_per_dag"], "airflow.max_active_tasks_per_dag", 1, 1024
        ),
    )


def load_config(path: Path | str) -> HostConfig:
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigError(f"cannot read the configuration {path}: {exc.strerror}") from exc
    except json.JSONDecodeError as exc:
        raise ConfigError(f"the configuration {path} is not JSON: line {exc.lineno}") from exc
    document = _object(raw, "configuration", _TOP_KEYS)
    if document["version"] != CONFIG_VERSION:
        raise ConfigError(f"version must be {CONFIG_VERSION}")
    sections = _object(document["resources"], "resources", RESOURCE_SECTIONS)
    return HostConfig(
        base_dir=_path(document["base_dir"], "base_dir"),
        docker_network=_text(document["docker_network"], "docker_network", _NETWORK),
        release_retention=_integer(document["release_retention"], "release_retention", 1, 100),
        max_concurrent_runs=_integer(
            document["max_concurrent_runs"], "max_concurrent_runs", 1, _MAX_CONCURRENT_RUNS
        ),
        resources={
            name: _resources(sections[name], f"resources.{name}") for name in RESOURCE_SECTIONS
        },
        gold_dbt_threads=_integer(document["gold_dbt_threads"], "gold_dbt_threads", 1, 1024),
        airflow=_airflow(document["airflow"]),
    )


def load_host_config(
    argument: str | None, environ: Mapping[str, str] = os.environ
) -> tuple[str, HostConfig]:
    """The path and content of the host configuration: ``argument`` wins over the variable."""
    if argument is not None:
        return argument, load_config(argument)
    path = environ.get(HOST_CONFIG_VARIABLE)
    if not path:
        raise ConfigError(f"no host configuration: pass --config or set {HOST_CONFIG_VARIABLE}")
    try:
        return path, load_config(path)
    except ConfigError as exc:
        raise ConfigError(f"{HOST_CONFIG_VARIABLE}={path}: {exc}") from exc
