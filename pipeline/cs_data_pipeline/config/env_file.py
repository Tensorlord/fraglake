"""Fail-loud loading of an explicitly-provided ``--config`` env file.

Host-side scripts (for example ``scripts/demo_run_health_report.py``) accept
an optional ``--config``/``-c`` path to a ``.env`` file. When the flag is omitted, environment variables and
built-in defaults apply unchanged -- that behavior is untouched by this
module. But when a path *is* given, plain ``python-dotenv`` ``load_dotenv()``
silently no-ops on a missing file: the process then boots on defaults
(``localhost``, etc.) and only fails later at the Postgres connect, far from
the real cause. ``load_required_env_file`` raises immediately instead,
naming the missing absolute path and how to fix it, so a wrong or typo'd
``--config`` path is caught at the point the caller specified it.

Every such entrypoint imports this one helper so the fail-loud check is
implemented once, not duplicated.

Forbidden keys (defense in depth for the flag-hazard fix)
-----------------------------------------------------------------------
``CS_BRONZE_WRITER_HOST_ROLE`` (see
``cs_data_pipeline.config.local_bronze_writer_gate``) must never be settable
from a ``.env`` file: that module already stopped reading it from the
process environment at all, but this loader additionally REFUSES to load a
``.env`` file whose contents would set it -- mechanically, not just by a
"never add this" comment in a template file -- regardless of ``override``.
A ``.env`` staged/copied identically onto two hosts can therefore neither grant write
authority to a host that isn't the bronze writer, nor clobber a value a genuinely
per-host channel had set. The host-role marker file is the only
such channel.

Two changes closing the class this defends against.
1. The denylist now also covers the ``AIRFLOW_VAR_``-prefixed form of the
   key (``AIRFLOW_VAR_CS_BRONZE_WRITER_HOST_ROLE``) -- the exact channel a
   round-2 review proved could grant/clobber write authority even though the
   bare key was already blocked (MAJOR-A). The gate itself no longer reads
   either form from the environment at all (see
   ``local_bronze_writer_gate.py``'s module docstring), so this is
   belt-and-braces, not the primary control -- but it must still be true.
2. Finding a forbidden key in a ``.env`` file now RAISES
   (:class:`EnvFileForbiddenKeyError`) instead of logging a
   ``logger.warning`` and silently continuing (MINOR-D) -- a warning in a
   cron/systemd log nobody tails is not a control for a file whose entire
   premise is "this key must never be set this way"; an operator who put it
   there by mistake needs to see that immediately, not discover it later as
   an inexplicable write refusal.
3. Every ``.env``/``load_dotenv`` call site in this package should route
   through :func:`load_required_env_file` (an explicitly-required
   ``--config`` path) or :func:`load_dotenv_denylisted` (an optional,
   best-effort load) -- never call ``python-dotenv``'s ``load_dotenv``
   directly. A direct call bypasses this denylist entirely (MINOR-C).
   **Exception:** ``cs_data_pipeline/utils/clickhouse_client.py:13`` calls
   bare module-level ``load_dotenv()``; this is acceptable since the gate
   reads no environment variables and ``clickhouse_client`` is not in the
   path of any gated `.env` load.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Mapping, Optional

from dotenv import dotenv_values

from cs_data_pipeline.config.local_bronze_writer_gate import BRONZE_WRITER_HOST_ROLE_VAR

logger = logging.getLogger(__name__)

# Keys a .env file is never allowed to set into the process environment, no
# matter what `override` is passed. Both the bare key and the AIRFLOW_VAR_
# prefixed form Airflow's EnvironmentVariablesBackend reads (round
# 3 MAJOR-A) are covered -- kept as a set so a future host-identity signal
# can join it without changing the call sites that enforce it.
ENV_FILE_FORBIDDEN_KEYS = frozenset(
    {
        BRONZE_WRITER_HOST_ROLE_VAR,
        f"AIRFLOW_VAR_{BRONZE_WRITER_HOST_ROLE_VAR.upper()}",
    }
)


class MissingEnvFileError(FileNotFoundError):
    """Raised when an explicitly-provided ``--config`` path does not exist."""


class EnvFileForbiddenKeyError(ValueError):
    """Raised when a ``.env`` file sets a key in :data:`ENV_FILE_FORBIDDEN_KEYS`.

    This used to be a ``logger.warning`` that
    silently dropped the key and kept loading. A warning in a log nobody
    tails is not a real control for "this key must never be set this way" --
    fail loud instead, at the exact point the mistake was made.
    """


def _apply_env_file(resolved: Path, *, override: bool) -> None:
    """Parse ``resolved`` and apply it to ``os.environ``, raising if it sets
    a forbidden key. Shared by every ``.env``-loading entrypoint in this
    package so the denylist can't be bypassed by
    calling ``load_dotenv`` directly from a new call site."""
    parsed: Mapping[str, Optional[str]] = dotenv_values(str(resolved))
    forbidden_present = ENV_FILE_FORBIDDEN_KEYS & parsed.keys()
    if forbidden_present:
        raise EnvFileForbiddenKeyError(
            f"{resolved} sets {sorted(forbidden_present)}, which a .env file "
            "is never allowed to control -- remove the line(s) "
            "from this file. The host role is provisioned via the host-role "
            "marker file only; see "
            "cs_data_pipeline.config.local_bronze_writer_gate's module "
            "docstring."
        )

    for key, value in parsed.items():
        if value is None:
            continue
        if override or key not in os.environ:
            os.environ[key] = value


def load_required_env_file(env_file: str, *, override: bool = False) -> Path:
    """Load ``env_file`` into the process environment or raise if it's missing.

    Only call this when the caller explicitly passed a ``--config`` path --
    absence of ``--config`` should leave environment-variable/default
    behavior untouched and must never route through here.

    Raises :class:`EnvFileForbiddenKeyError` if ``env_file`` sets any key in
    :data:`ENV_FILE_FORBIDDEN_KEYS` -- see the module docstring for why.

    Returns the resolved absolute path on success.
    """
    resolved = Path(env_file).resolve()
    if not resolved.is_file():
        raise MissingEnvFileError(
            f"--config path does not exist: {resolved}\n"
            "Remediation: create the file (for example "
            f"`cp .env.example {resolved}`) or pass an existing "
            "--config path. This entrypoint does not silently fall back to "
            "environment-variable defaults when --config is explicitly "
            "provided."
        )

    _apply_env_file(resolved, override=override)
    return resolved


def load_dotenv_denylisted(env_file: "str | Path", *, override: bool = False) -> bool:
    """Best-effort ``.env`` load enforcing :data:`ENV_FILE_FORBIDDEN_KEYS`.

    Drop-in replacement for calling ``python-dotenv``'s ``load_dotenv``
    directly: a missing file is a silent no-op
    (returns ``False``), exactly like plain ``load_dotenv`` -- this is for
    call sites that treat ``--config``/an env-file path as optional, not the
    fail-loud ``--config`` contract :func:`load_required_env_file` enforces.
    A forbidden key in an existing file still raises
    :class:`EnvFileForbiddenKeyError`; that half of the contract is never
    optional.
    """
    resolved = Path(env_file).resolve()
    if not resolved.is_file():
        return False

    _apply_env_file(resolved, override=override)
    return True
