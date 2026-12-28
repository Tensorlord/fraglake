"""DuckDB connection builder for the OVH lake.

``connect(settings, ...)`` returns an in-memory DuckDB connection that can read
``s3://<bucket>/...`` with the settings' endpoint, region and credentials:

1. optional bounded reachability preflight (before DuckDB is touched),
2. ``INSTALL x; LOAD x`` for ``httpfs`` and every extra extension asked for,
3. ``CREATE OR REPLACE SECRET`` (``TYPE s3``, TLS on, path-style, region from the settings),
4. the httpfs settings (``apply_httpfs_settings``: retries, back-off, keep-alive, the request
   timeout and connection reuse),
5. ``SET memory_limit`` / ``SET threads`` / ``SET temp_directory`` when given.

The statements and their escaping follow the analytics agent's bootstrap (the reference); only
the secret's name and the TLS flag differ: OVH is HTTPS-only, so ``USE_SSL`` is always ``true``.

Escaping: every interpolated value goes through ``sql_string_literal`` (a single quote is doubled;
DuckDB strings have no backslash escapes). Identifiers (secret name, extension names) are checked
against a strict pattern instead of being quoted. ``scan_path`` only accepts a conservative
character set, so a path it returns cannot break out of a literal either.

No secret in logs: the secret DDL is a ``Secret`` (redacted in every text form). If DuckDB rejects
it, the raised ``LakeConnectionError`` names only the exception type, because DuckDB error
messages can quote the statement. Nothing in this module logs a statement.

The DuckDB module is injectable (``duckdb_module``) so tests need neither DuckDB nor a network.
DuckDB is imported lazily; the package stays importable without the ``duckdb`` extra.
"""

from __future__ import annotations

import importlib
import logging
import os
import re
import socket
import threading
import time
from collections.abc import Sequence
from typing import Any

from cs_platform_common.lake_access.settings import LakeSettings
from cs_platform_common.redaction import Secret

__all__ = [
    "LAKE_SECRET_NAME",
    "LakeConnectionError",
    "LakeEndpointUnreachableError",
    "apply_httpfs_settings",
    "build_secret_ddl",
    "check_endpoint_reachable",
    "connect",
    "scan_path",
    "sql_string_literal",
]

LOGGER = logging.getLogger(__name__)

LAKE_SECRET_NAME = "cs_lake_s3_secret"

# httpfs is always loaded: it is what makes ``s3://`` readable.
_BASE_EXTENSION = "httpfs"

# The longest one httpfs request may hang before it fails and is retried. DuckDB reads
# ``http_timeout`` in seconds. Delta log requests of the delta extension do not follow it.
_HTTP_TIMEOUT_SECONDS = 30

_HTTPFS_SETTINGS: tuple[tuple[str, str], ...] = (
    # A dropped or reset connection is retried with exponential back-off instead of failing the
    # whole read. The waits double, so the count decides how long a request that always hangs
    # takes to fail: with 8 retries about 5.5 minutes.
    ("http_retries", "8"),
    ("http_retry_wait_ms", "500"),
    ("http_retry_backoff", "2"),
    ("http_keep_alive", "true"),
    ("http_timeout", str(_HTTP_TIMEOUT_SECONDS)),
    # Without it a scan opens new connections for every data file, and a new connection to the
    # object store can stall. Not every supported DuckDB version has the setting.
    ("httpfs_connection_caching", "true"),
)

_HTTPS_DEFAULT_PORT = 443
_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_EXTENSION_RE = re.compile(r"[a-z][a-z0-9_]*")
# Conservative: what an object key prefix, a Hive partition (``match_date=...``) and a glob use.
_PREFIX_RE = re.compile(r"[A-Za-z0-9._=*-]+(?:/[A-Za-z0-9._=*-]+)*/?")


class LakeConnectionError(RuntimeError):
    """The DuckDB connection could not be built. The message never contains a credential."""


class LakeEndpointUnreachableError(LakeConnectionError):
    """The preflight could not open a TCP connection to the endpoint within the bound."""


def sql_string_literal(value: str) -> str:
    """Return ``value`` as a single-quoted DuckDB string literal (``'`` doubled)."""
    return "'" + str(value).replace("'", "''") + "'"


def build_secret_ddl(settings: LakeSettings, *, secret_name: str = LAKE_SECRET_NAME) -> Secret:
    """Render the ``CREATE OR REPLACE SECRET`` statement for ``settings``.

    Returned as a ``Secret`` because the text contains the credentials; call ``reveal()`` only to
    hand it to DuckDB. The layout is the analytics agent's (``_build_s3_secret_ddl``).
    """
    if not _IDENTIFIER_RE.fullmatch(secret_name):
        raise ValueError("secret_name must be a plain SQL identifier ([A-Za-z_][A-Za-z0-9_]*)")
    return Secret(
        f"CREATE OR REPLACE SECRET {secret_name} (\n"
        "    TYPE s3,\n"
        f"    KEY_ID {sql_string_literal(settings.access_key_id.reveal())},\n"
        f"    SECRET {sql_string_literal(settings.secret_access_key.reveal())},\n"
        f"    ENDPOINT {sql_string_literal(settings.endpoint_host)},\n"
        "    USE_SSL true,\n"
        "    URL_STYLE 'path',\n"
        f"    REGION {sql_string_literal(settings.region)}\n"
        ")"
    )


def scan_path(settings: LakeSettings, prefix: str) -> str:
    """Return ``s3://<bucket>/<prefix>`` for a table directory, partition or glob.

    ``prefix`` is relative to the bucket: no leading slash, no ``..`` segment, no empty segment,
    and only ``A-Z a-z 0-9 . _ = * -`` between the slashes. A trailing slash is kept.
    """
    if not isinstance(prefix, str) or not _PREFIX_RE.fullmatch(prefix):
        raise ValueError(
            "prefix must be a non-empty bucket-relative path of [A-Za-z0-9._=*-] segments "
            "separated by single slashes (no leading slash)"
        )
    if any(segment == ".." for segment in prefix.split("/")):
        raise ValueError("prefix must not contain a '..' segment")
    return f"s3://{settings.bucket}/{prefix}"


def check_endpoint_reachable(settings: LakeSettings, *, timeout_seconds: float) -> None:
    """Fail fast if no TCP connection to the endpoint opens within ``timeout_seconds``.

    The delta extension retries an unreachable endpoint with its own policy (about 180 s) that
    the httpfs settings do not bound, so this check runs before any ``delta_scan``. The bound
    covers name resolution and the connection attempts together. It proves the port accepts a
    connection; it does not check TLS or the credentials.

    Raises:
        LakeEndpointUnreachableError: naming ``host:port`` and the failure type only.
        ValueError: ``timeout_seconds`` is not a positive number.
    """
    if isinstance(timeout_seconds, bool) or not timeout_seconds > 0:
        raise ValueError("timeout_seconds must be a positive number")
    host, _, port_text = settings.endpoint_host.partition(":")
    port = int(port_text) if port_text else _HTTPS_DEFAULT_PORT
    deadline = time.monotonic() + timeout_seconds
    failure = _try_connect(host, port, deadline)
    if failure is not None:
        raise LakeEndpointUnreachableError(
            f"S3 endpoint {host}:{port} was not reachable within the {timeout_seconds}s "
            f"preflight bound ({failure})"
        )


def _try_connect(host: str, port: int, deadline: float) -> str | None:
    """Return ``None`` on success, else the failure type name."""
    resolved: list[Any] = []

    def resolve() -> None:
        try:
            resolved.append(socket.getaddrinfo(host, port, type=socket.SOCK_STREAM))
        except OSError as exc:
            resolved.append(exc)

    # getaddrinfo cannot be given a timeout, so it runs in a daemon thread that is abandoned
    # when the bound is hit.
    resolver = threading.Thread(target=resolve, daemon=True)
    resolver.start()
    resolver.join(max(deadline - time.monotonic(), 0.0))
    if not resolved:
        return "name resolution timed out"
    answer = resolved[0]
    if isinstance(answer, OSError):
        return type(answer).__name__

    last = "TimeoutError"
    for family, socktype, proto, _canon, address in answer:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return "TimeoutError"
        try:
            with socket.socket(family, socktype, proto) as sock:
                sock.settimeout(remaining)
                sock.connect(address)
            return None
        except OSError as exc:
            last = type(exc).__name__
    return last


def apply_httpfs_settings(connection: Any) -> None:
    """Set the lake's HTTP behaviour on the DuckDB database behind ``connection``.

    ``connect`` calls this; call it for a connection built another way that reads the lake. The
    settings are ``SET GLOBAL``, so every cursor of the database has them (a plain ``SET``
    stays with the one connection). A setting the DuckDB version lacks is skipped with a warning.
    """
    for key, value in _HTTPFS_SETTINGS:
        try:
            connection.execute(f"SET GLOBAL {key} = {value}")
        except Exception as exc:
            # The statement holds no secret.
            LOGGER.warning("DuckDB setting %s was not applied (%s)", key, type(exc).__name__)


def connect(
    settings: LakeSettings,
    *,
    extensions: Sequence[str] = (),
    threads: int | None = None,
    memory_limit: str | None = None,
    temp_directory: str | os.PathLike[str] | None = None,
    preflight_timeout_seconds: float | None = None,
    duckdb_module: Any | None = None,
) -> Any:
    """Return an in-memory DuckDB connection configured for ``settings``.

    Args:
        settings: the validated lake settings.
        extensions: extensions to load besides ``httpfs`` (for example ``("delta",)``); lower-case
            names, loaded in the order given.
        threads: ``SET threads`` when given (a positive int).
        memory_limit: ``SET memory_limit`` when given, for example ``"6GB"``.
        temp_directory: ``SET temp_directory`` when given; created if missing.
        preflight_timeout_seconds: when given, run ``check_endpoint_reachable`` with that bound
            before anything else. ``None`` skips the preflight.
        duckdb_module: the module providing ``connect``; defaults to ``import duckdb``.

    Raises:
        LakeEndpointUnreachableError: the preflight failed.
        LakeConnectionError: DuckDB is not installed, or it rejected the secret (type name only).
        ValueError: an argument is malformed (checked before any connection is opened).
    """
    extension_names = _validated_extensions(extensions)
    if threads is not None and (isinstance(threads, bool) or not isinstance(threads, int)):
        raise ValueError("threads must be an int")
    if threads is not None and threads < 1:
        raise ValueError("threads must be at least 1")

    if preflight_timeout_seconds is not None:
        check_endpoint_reachable(settings, timeout_seconds=preflight_timeout_seconds)

    module = duckdb_module if duckdb_module is not None else _import_duckdb()
    connection = module.connect(":memory:")
    try:
        for name in extension_names:
            connection.execute(f"INSTALL {name}; LOAD {name}")
        secret_failure = _create_secret(connection, settings)
        if secret_failure is None:
            apply_httpfs_settings(connection)
            if memory_limit is not None:
                connection.execute(f"SET memory_limit = {sql_string_literal(memory_limit)}")
            if threads is not None:
                connection.execute(f"SET threads = {threads}")
            if temp_directory is not None:
                directory = os.fspath(temp_directory)
                os.makedirs(directory, exist_ok=True)
                posix = directory.replace("\\", "/")
                connection.execute(f"SET temp_directory = {sql_string_literal(posix)}")
    except BaseException:
        _close_quietly(connection)
        raise
    if secret_failure is not None:
        _close_quietly(connection)
        raise LakeConnectionError(
            f"DuckDB rejected the S3 secret statement ({secret_failure}); the statement and "
            "DuckDB's message are withheld because they can contain the credentials"
        )
    return connection


def _validated_extensions(extensions: Sequence[str]) -> list[str]:
    if isinstance(extensions, str):
        raise ValueError("extensions must be a sequence of names, not a single string")
    names = [_BASE_EXTENSION]
    for name in extensions:
        if not isinstance(name, str) or not _EXTENSION_RE.fullmatch(name):
            raise ValueError("an extension name must match [a-z][a-z0-9_]*")
        if name not in names:
            names.append(name)
    return names


def _import_duckdb() -> Any:
    try:
        return importlib.import_module("duckdb")
    except ImportError as exc:
        raise LakeConnectionError(
            "duckdb is not installed; install cs-platform-common[duckdb] or the consumer's own "
            "duckdb pin"
        ) from exc


def _create_secret(connection: Any, settings: LakeSettings) -> str | None:
    """Run the secret DDL; return ``None`` on success, else only the exception type name."""
    try:
        connection.execute(build_secret_ddl(settings).reveal())
    except Exception as exc:
        return type(exc).__name__
    return None


def _close_quietly(connection: Any) -> None:
    close = getattr(connection, "close", None)
    if callable(close):
        try:
            close()
        except Exception:
            # Nothing useful to do while another error is in flight.
            LOGGER.debug("closing the DuckDB connection failed")
