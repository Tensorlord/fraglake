"""The compose stack a release runs: a compose file and optionally an env file inside the release.

The default is the Airflow stack of the delivered tree, at ``pipeline/docker-compose.airflow.yaml``:
the public tree holds no such file, so a deployer commits their own there or supplies another one.
A delivery refuses a release without the files of its stack. A supplied compose file
must keep the service ``airflow-scheduler`` (the active-work guard asks that container) and
build the image ``${AIRFLOW_IMAGE}`` from a ``build`` section, which a delivery runs before the
switch.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import PurePosixPath

PROJECT = "cs-platform-airflow"
SCHEDULER_SERVICE = "airflow-scheduler"
COMPOSE_FILE = "pipeline/docker-compose.airflow.yaml"
# A segment starts with a letter or digit, so it is never '.' or '..' and the path never absolute.
_SEGMENT = r"[A-Za-z0-9][A-Za-z0-9_.-]*"
_PATH = re.compile(rf"{_SEGMENT}(/{_SEGMENT})*")


class StackError(ValueError):
    """The stack definition does not name files inside a release."""


def is_release_path(path: object) -> bool:
    """Whether ``path`` is a relative path that cannot lead out of a release directory."""
    return isinstance(path, str) and _PATH.fullmatch(path) is not None


@dataclass(frozen=True)
class StackDefinition:
    # Both relative to the release directory.
    compose_file: str = COMPOSE_FILE
    env_file: str | None = None

    def __post_init__(self) -> None:
        for path in self.files:
            if not is_release_path(path):
                raise StackError(
                    f"stack file {path!r} must be a relative path inside the release, of names "
                    "made of letters, digits and _.-"
                )

    @property
    def files(self) -> tuple[str, ...]:
        return (self.compose_file,) if self.env_file is None else (self.compose_file, self.env_file)

    @property
    def builds_its_image(self) -> bool:
        """Whether the compose file builds the Airflow image itself."""
        return self.compose_file != COMPOSE_FILE

    def compose_argv(self, root: PurePosixPath, host_env: PurePosixPath) -> list[str]:
        """``docker compose`` up to the subcommand, for the release tree at ``root``."""
        argv = ["docker", "compose", "--project-name", PROJECT]
        if self.env_file is not None:
            argv += ["--env-file", str(root / self.env_file)]
        # A later env file wins: the host's and the release's values override the caller's.
        argv += ["--env-file", str(host_env), "--file", str(root / self.compose_file)]
        return argv
