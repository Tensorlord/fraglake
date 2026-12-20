"""Release steps: remote commands a delivery runs after the image builds, before the switch.

A step prepares something the new release needs on the host (a virtual environment, a binary).
Every delivery runs the steps registered in ``RELEASE_STEPS``, in that order, and then its own
prepare scripts (``--prepare NAME=PATH``), in the order given. The first failure ends the delivery
with ``current`` unchanged. A step's command is shell text run over ssh: quote every path and value
with ``shlex.quote``.

A prepare script is a shell script inside the release, run by ``sh`` (its executable bit and ``#!``
line are not used) without standard input. It gets ``RELEASE_DIR`` (the new release), ``BASE_DIR``
(the base directory of the host) and ``AIRFLOW_IMAGE`` (the Airflow image built for the release).
"""

from __future__ import annotations

import re
import shlex
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath

from platform_release.stack_definition import is_release_path

_SCRIPT_NAME = re.compile(r"[a-z][a-z0-9_-]*")


class PrepareError(ValueError):
    """A prepare script argument that cannot be a step of the delivery."""


@dataclass(frozen=True)
class ReleaseContext:
    """Host paths and the Airflow image of the release being delivered."""

    base_dir: PurePosixPath
    release_dir: PurePosixPath
    commit: str
    airflow_image: str


@dataclass(frozen=True)
class ReleaseStep:
    name: str
    command: Callable[[ReleaseContext], str]


@dataclass(frozen=True)
class PrepareScript:
    """A script of the release that one delivery runs as a step."""

    name: str
    # Relative to the release directory.
    path: str

    def __post_init__(self) -> None:
        if not _SCRIPT_NAME.fullmatch(self.name):
            raise PrepareError(
                f"prepare script name {self.name!r} must be lower-case letters, digits, '_' and "
                "'-', starting with a letter"
            )
        if not is_release_path(self.path):
            raise PrepareError(
                f"prepare script {self.path!r} must be a relative path inside the release, of "
                "names made of letters, digits and _.-"
            )

    def step(self) -> ReleaseStep:
        return ReleaseStep(self.name, self._command)

    def _command(self, context: ReleaseContext) -> str:
        environment = {
            "RELEASE_DIR": context.release_dir,
            "BASE_DIR": context.base_dir,
            "AIRFLOW_IMAGE": context.airflow_image,
        }
        assignments = " ".join(
            f"{name}={shlex.quote(str(value))}" for name, value in environment.items()
        )
        script = shlex.quote(str(context.release_dir / self.path))
        # Without the redirection ssh hands the script the operator's terminal to read from.
        return f"{assignments} sh {script} < /dev/null"


def load_prepare_scripts(
    arguments: Sequence[str], *, reserved: Sequence[str]
) -> tuple[PrepareScript, ...]:
    """Prepare scripts from ``NAME=PATH`` arguments; ``reserved`` names are registered steps."""
    scripts = []
    taken = set(reserved)
    for argument in arguments:
        name, separator, path = argument.partition("=")
        if not separator:
            raise PrepareError(f"prepare script {argument!r} must be NAME=PATH")
        script = PrepareScript(name, path)
        if name in taken:
            raise PrepareError(f"prepare script name {name!r} is already a step of this delivery")
        taken.add(name)
        scripts.append(script)
    return tuple(scripts)


RELEASE_STEPS: tuple[ReleaseStep, ...] = ()
