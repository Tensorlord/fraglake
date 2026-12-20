"""Delivery preflight: the host's facts must agree with the host configuration.

The host provisioning installs ``<base_dir>/config/host-facts.json``: what
the host is. The host configuration says what a release expects of it. Its ``docker_network`` is
the network of lake run containers, not the host's ``shared_pg_network``, so those two are not
compared.
"""

from __future__ import annotations

import json
import shlex
from pathlib import PurePosixPath

from platform_release.host_config import HostConfig

HOST_FACTS_PATH = "config/host-facts.json"
FACTS_VERSION = 1
_KEYS = ("version", "base_dir", "docker_data_root", "shared_pg_network", "lan_bind_address")


class HostFactsError(ValueError):
    """The host states no facts, or facts that disagree with the host configuration."""


def facts_command(base_dir: PurePosixPath) -> str:
    """Print the facts; nothing when the host has none."""
    path = shlex.quote(str(base_dir / HOST_FACTS_PATH))
    return f"if [ -f {path} ]; then cat {path}; fi"


def check(text: str, config: HostConfig) -> None:
    where = f"{config.base_dir / HOST_FACTS_PATH} on the host"
    if not text.strip():
        raise HostFactsError(f"{where} is missing: run the host provisioning")
    try:
        facts = json.loads(text)
    except ValueError as exc:
        raise HostFactsError(f"{where} is not JSON") from exc
    if not isinstance(facts, dict) or set(facts) != set(_KEYS):
        found = sorted(facts) if isinstance(facts, dict) else type(facts).__name__
        raise HostFactsError(f"{where} must hold exactly {', '.join(_KEYS)}; it holds {found}")
    if facts["version"] != FACTS_VERSION:
        raise HostFactsError(f"{where}: version must be {FACTS_VERSION}")
    agreements = (
        ("base_dir", "base_dir", config.base_dir.as_posix()),
        ("lan_bind_address", "airflow.bind_address", config.airflow.bind_address),
    )
    disagreements = [
        f"{fact} is {facts[fact]!r} on the host but {key} is {expected!r} in the configuration"
        for fact, key, expected in agreements
        if facts[fact] != expected
    ]
    if disagreements:
        raise HostFactsError(f"{where} disagrees: {'; '.join(disagreements)}")
