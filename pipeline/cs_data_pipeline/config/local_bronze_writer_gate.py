"""Local-writer kill switch for the governed demo bronze tables.

One host, the bronze writer, is the sole writer of the governed
``cs_platform.hltv_metadata_bronze`` tables (:data:`GOVERNED_BRONZE_TABLES`):
the external demo-acquisition step (not part of the
public repository) and the DAGs that run there. Every other copy of this
code (a workstation, a checkout on another machine) must not write them once
the kill switch is off.

This module is the single choke point every writer calls immediately before it
mutates one of those tables. It reads one runtime flag,
``DEMO_BRONZE_LOCAL_WRITES_ENABLED``, via
:func:`cs_data_pipeline.config.runtime.get_runtime_bool` (Airflow Variable
first, environment second). Default ``True``: writes proceed everywhere until a
human sets the flag to false.

With the flag false, a write proceeds only on the host whose role is
:data:`BRONZE_WRITER_HOST_ROLE` (``bronze-writer``). The role has one source:
the marker file at :data:`HOST_ROLE_FILE_PATH` (``/etc/cs-platform/host-role``),
outside this repository, provisioned once per host by the host's configuration
(for example its configuration management writes ``bronze-writer``). Nothing in
this repository's deploy path writes it.

Neither a ``.env`` file, a shell ``export``, systemd's ``Environment=`` nor an
Airflow Variable can grant or revoke the role: an env-reachable signal let a
``.env`` copied between hosts change write authority, and the Airflow
Variable channel that replaced it never resolved, because Airflow 3.0.2 blocks
the metadata database inside a task. ``env_file.py`` additionally
refuses a ``.env`` file that sets ``CS_BRONZE_WRITER_HOST_ROLE`` (bare or
``AIRFLOW_VAR_``-prefixed).

Resolution once the flag is false:

* the file holds ``bronze-writer`` -> the write proceeds (this IS the
  sole-writer host).
* anything else (no file, an unreadable one, another value) ->
  :class:`LocalBronzeWriteDisabledError` naming the missing signal and how to
  provide it, never a silent no-op.
"""

from __future__ import annotations

from pathlib import Path

from cs_data_pipeline.config.runtime import get_runtime_bool

LOCAL_BRONZE_WRITES_ENABLED_VAR = "DEMO_BRONZE_LOCAL_WRITES_ENABLED"

# Not a setting anything reads: the name an operator might try to set the host
# role with. env_file.py refuses it (bare or AIRFLOW_VAR_-prefixed) in a .env
# file, so that the attempt fails loud instead of being silently ignored.
BRONZE_WRITER_HOST_ROLE_VAR = "CS_BRONZE_WRITER_HOST_ROLE"

# The one source of the host role: a per-host marker file provisioned OUTSIDE
# this git repository by the host's own configuration. Read-only from this
# module's perspective. Tests monkeypatch this module attribute directly
# rather than pointing it at a real /etc path.
HOST_ROLE_FILE_PATH = Path("/etc/cs-platform/host-role")

# The one value that identifies "this process runs on the bronze-writer host,
# the sole writer of the governed tables". Anything else (unset, "local", a
# typo) is treated as "not verified to be the bronze writer" and falls through
# to the fail-loud kill-switch behavior -- see the module docstring.
BRONZE_WRITER_HOST_ROLE = "bronze-writer"

# The governed tables. Kept as a named tuple of strings (not scattered
# literals) so every call site passes a name this module already knows about.
#
# "demo_parse_backfill_control" and "demo_delta_output_backfill_control" were
# added because those two control tables were writable locally with no
# kill-switch guard, so after the flag flip they kept writing while
# the three fact_demo_* tables above stopped -- a silent divergence between writers.
GOVERNED_BRONZE_TABLES = (
    "fact_demo_availability",
    "fact_demo_download_status",
    "fact_demo_processing_ops",
    "demo_parse_backfill_control",
    "demo_delta_output_backfill_control",
)


class LocalBronzeWriteDisabledError(RuntimeError):
    """Raised when a process outside the bronze-writer host attempts to write
    a governed bronze table after the kill-switch flag has been switched off."""


def _resolve_host_role() -> str:
    """Return the normalized content of :data:`HOST_ROLE_FILE_PATH`, or ``""``
    when the file is missing or unreadable."""
    try:
        return HOST_ROLE_FILE_PATH.read_text(encoding="utf-8").strip().lower()
    except OSError:
        return ""


def assert_local_bronze_writes_enabled(table_name: str) -> None:
    """Raise if this host may not write ``table_name``.

    Validates ``table_name`` is one of :data:`GOVERNED_BRONZE_TABLES` first
    (a caller-contract check, independent of the flag -- it catches a typo'd
    table name at the call site) and raises ``ValueError`` if not.

    Then: no-op (write proceeds) while ``DEMO_BRONZE_LOCAL_WRITES_ENABLED``
    is unset or true. Once it is false, every governed writer raises
    immediately instead of silently dropping the write -- UNLESS this process
    runs on the host whose role file (:data:`HOST_ROLE_FILE_PATH`) holds
    :data:`BRONZE_WRITER_HOST_ROLE`, the sole writer, in which case the write
    proceeds.

    The flag itself stays global (one switch for every governed table, not one
    per table) -- ``table_name`` here only selects which known name to
    validate against and to name in the error, it does not select a
    per-table flag.
    """
    if table_name not in GOVERNED_BRONZE_TABLES:
        raise ValueError(
            f"{table_name!r} is not a governed bronze table; "
            f"expected one of {GOVERNED_BRONZE_TABLES}. This is almost "
            "certainly a typo at the call site, not a real new table to "
            "govern -- fix the caller."
        )

    if get_runtime_bool(LOCAL_BRONZE_WRITES_ENABLED_VAR, default=True):
        return

    host_role = _resolve_host_role()
    if host_role == BRONZE_WRITER_HOST_ROLE:
        return

    raise LocalBronzeWriteDisabledError(
        f"Local write to {table_name} refused: "
        f"{LOCAL_BRONZE_WRITES_ENABLED_VAR} is false and the host role did not "
        f"resolve to {BRONZE_WRITER_HOST_ROLE!r} "
        f"(resolved: {host_role or '<unset>'!r}). The bronze-writer host is the "
        f"sole writer of {', '.join(GOVERNED_BRONZE_TABLES)}. "
        f"If this process IS running on the bronze-writer host, provision "
        f"{HOST_ROLE_FILE_PATH} with content {BRONZE_WRITER_HOST_ROLE!r} (the "
        "host's configuration does this). The role is read from that file only."
    )
