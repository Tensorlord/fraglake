"""``airflow-host.env``: the non-secret values of the Airflow stack, for compose interpolation.

The release's compose file (``stack_definition``) reads each variable as ``${NAME:?}``; the file
lives at ``<base_dir>/airflow-host.env``, written by every delivery and activation.
"""

from __future__ import annotations

import re

from platform_release.host_config import AIRFLOW_SERVICES, ConfigError, HostConfig
from platform_release.images import AIRFLOW, image_name

FILE_NAME = "airflow-host.env"
# Compose would split, unquote or interpolate anything else in an env file value.
_PLAIN_VALUE = re.compile(r"[A-Za-z0-9_./:-]+")


def memory_variable(service: str) -> str:
    return f"AIRFLOW_MEMORY_{service.upper()}"


def variables(config: HostConfig, commit: str, release_id: str) -> dict[str, str]:
    airflow = config.airflow
    values = {
        "CS_PLATFORM_BASE_DIR": config.base_dir.as_posix(),
        "CS_PLATFORM_COMMIT": commit,
        "AIRFLOW_IMAGE": image_name(AIRFLOW.repository, release_id),
        "AIRFLOW_BIND_ADDRESS": airflow.bind_address,
        "AIRFLOW_PORT": str(airflow.port),
        "AIRFLOW_UID": str(airflow.uid),
        "AIRFLOW_GID": str(airflow.gid),
        "DOCKER_GID": str(airflow.docker_gid),
        "AIRFLOW_PARALLELISM": str(airflow.parallelism),
        "AIRFLOW_MAX_ACTIVE_TASKS_PER_DAG": str(airflow.max_active_tasks_per_dag),
        # The slots of the pool lake_runs; the DAG files read the same value when they are parsed.
        "AIRFLOW_LAKE_RUNS_POOL_SLOTS": str(config.max_concurrent_runs),
    }
    values.update({memory_variable(s): airflow.memory[s] for s in AIRFLOW_SERVICES})
    return values


def render(config: HostConfig, commit: str, release_id: str) -> str:
    values = variables(config, commit, release_id)
    unsafe = [name for name, value in values.items() if not _PLAIN_VALUE.fullmatch(value)]
    if unsafe:
        raise ConfigError(
            f"{', '.join(unsafe)} would hold a character other than letters, digits and _./:- "
            f"in {FILE_NAME}"
        )
    return "".join(f"{name}={value}\n" for name, value in values.items())
