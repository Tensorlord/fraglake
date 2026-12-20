"""Platform database (PostgreSQL ``cs_platform``) settings and a leak-free DuckDB ``ATTACH``.

Two things every component that reads the platform database needs, in one place:

1. ``PlatformPgSettings.from_environment`` reads the five ``PLATFORM_PG_*`` connection variables
   with **no default for any of them**; a missing or blank one fails closed naming the variable,
   never a value. The password is a ``Secret``.
2. ``attach_platform_pg`` attaches the database to a DuckDB connection. The DuckDB postgres
   extension quotes the whole connection string, password included, in the exception it raises for
   a failed ``ATTACH``, so the message and the traceback would expose the password.
   ``attach_platform_pg`` catches that exception, closes the connection and raises
   ``PlatformPgConnectionError`` (outside the ``except`` block, so the original is neither chained
   nor in ``__context__``) naming only the exception type and the non-secret host, port and
   database.

TLS rule (``enforce_tls=True``, the default): a loopback host (``127.0.0.1``, ``localhost``,
``::1``; the SSH-forward case, whose listener has no TLS) connects with ``sslmode=disable``; any
other host connects with ``sslmode=require``. A component whose database sits on a private container
network and is not covered by that decision passes ``enforce_tls=False``; no ``sslmode`` is then
sent and libpq's own default applies.

Not covered: a caller's frame that holds the raw environment mapping or a raw password string (see
``cs_platform_common.redaction``). Pass ``None`` (the process environment) or an
``EnvironmentView`` instead of binding ``os.environ`` to a local.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from cs_platform_common.redaction import EnvironmentView, RedactedOptions, Secret

__all__ = [
    "LOOPBACK_HOSTS",
    "PLATFORM_PG_VARIABLES",
    "PlatformPgConnectionError",
    "PlatformPgSettings",
    "PlatformPgSettingsError",
    "PlatformPgVariables",
    "attach_platform_pg",
]

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_MAX_PORT = 65535
_SSLMODE_LOOPBACK = "disable"
_SSLMODE_REMOTE = "require"
_QUOTE = "'"
_BACKSLASH = chr(92)


class PlatformPgSettingsError(RuntimeError):
    """A ``PLATFORM_PG_*`` variable is missing or malformed; the message names it, never a value."""


class PlatformPgConnectionError(RuntimeError):
    """The platform database ``ATTACH`` failed; the message names the target and exception type."""


@dataclass(frozen=True)
class PlatformPgVariables:
    """The names of the five environment variables of the platform database."""

    host: str
    port: str
    database: str
    user: str
    password: str

    @property
    def required(self) -> tuple[str, ...]:
        return (self.host, self.port, self.database, self.user, self.password)


PLATFORM_PG_VARIABLES = PlatformPgVariables(
    host="PLATFORM_PG_HOST",
    port="PLATFORM_PG_PORT",
    database="PLATFORM_PG_DB",
    user="PLATFORM_PG_USER",
    password="PLATFORM_PG_PASSWORD",
)


@dataclass(frozen=True)
class PlatformPgSettings:
    """Connection settings of the platform database; no default for any field."""

    host: str
    port: int
    database: str
    user: str
    password: Secret
    sslmode: str | None

    @classmethod
    def from_environment(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        enforce_tls: bool = True,
    ) -> PlatformPgSettings:
        """Build settings from the five ``PLATFORM_PG_*`` variables.

        ``environ`` defaults to ``os.environ``; tests pass an explicit mapping.

        Raises:
            PlatformPgSettingsError: naming every missing (or blank) variable, or a malformed port.
        """
        environ = EnvironmentView(os.environ if environ is None else environ)
        variables = PLATFORM_PG_VARIABLES
        missing = [name for name in variables.required if not environ.get(name, "").strip()]
        if missing:
            raise PlatformPgSettingsError(
                "Missing required platform database environment variable(s): " + ", ".join(missing)
            )
        port_text = environ[variables.port].strip()
        if not port_text.isdecimal() or not 1 <= int(port_text) <= _MAX_PORT:
            raise PlatformPgSettingsError(f"{variables.port} must be an integer in 1-{_MAX_PORT}")
        host = environ[variables.host].strip()
        sslmode: str | None = None
        if enforce_tls:
            sslmode = _SSLMODE_LOOPBACK if host.lower() in LOOPBACK_HOSTS else _SSLMODE_REMOTE
        return cls(
            host=host,
            port=int(port_text),
            database=environ[variables.database].strip(),
            user=environ[variables.user].strip(),
            password=Secret(environ[variables.password]),
            sslmode=sslmode,
        )

    def libpq_options(self) -> RedactedOptions:
        """Return ``psycopg2.connect`` keyword arguments; ``repr`` masks the password."""
        options: dict[str, Any] = {
            "host": self.host,
            "port": self.port,
            "dbname": self.database,
            "user": self.user,
            "password": self.password.reveal(),
        }
        if self.sslmode is not None:
            options["sslmode"] = self.sslmode
        return RedactedOptions(options, secret_keys=("password",))

    def attach_statement(
        self, *, alias: str, read_only: bool = False, if_not_exists: bool = False
    ) -> Secret:
        """Return the DuckDB ``ATTACH`` statement; it contains the password."""
        existence = "IF NOT EXISTS " if if_not_exists else ""
        options = "TYPE postgres, READ_ONLY" if read_only else "TYPE postgres"
        return Secret(f"ATTACH {existence}'{self._dsn()}' AS {alias} ({options})")

    def _dsn(self) -> str:
        """Return the libpq key/value string inside a SQL literal (contains the password).

        Each value is libpq-quoted first (a value with whitespace or a backslash would otherwise
        end early or lose characters), then the whole string is SQL-quoted.
        """
        parts = [
            f"host={_libpq_quote(self.host)}",
            f"port={self.port}",
            f"dbname={_libpq_quote(self.database)}",
            f"user={_libpq_quote(self.user)}",
            f"password={_libpq_quote(self.password.reveal())}",
        ]
        if self.sslmode is not None:
            parts.append(f"sslmode={self.sslmode}")
        return _sql_quote(" ".join(parts))


def attach_platform_pg(
    con: Any,
    settings: PlatformPgSettings,
    *,
    alias: str,
    read_only: bool = False,
    if_not_exists: bool = False,
    close_on_failure: bool = True,
) -> None:
    """Attach the platform database to a DuckDB connection under ``alias``.

    On failure ``PlatformPgConnectionError`` is raised without the DuckDB message (it quotes the
    connection string including the password) and without a cause. The connection is closed first
    unless ``close_on_failure`` is false (a connection the caller does not own, such as a dbt
    model's).
    """
    statement = settings.attach_statement(
        alias=alias, read_only=read_only, if_not_exists=if_not_exists
    )
    failure = _attach(con, statement)
    if failure is not None:
        if close_on_failure:
            with contextlib.suppress(Exception):
                con.close()
        # Raised outside the ``except`` block of _attach: DuckDB's message must not be chained.
        raise PlatformPgConnectionError(
            f"ATTACH of the platform database {settings.database!r} at "
            f"{settings.host}:{settings.port} failed ({failure}); DuckDB's message is withheld "
            "because it contains the password"
        )


def _attach(con: Any, statement: Secret) -> str | None:
    """Run the statement; return ``None`` on success, else only the exception type name."""
    try:
        con.execute(statement.reveal())
    except Exception as exc:
        return type(exc).__name__
    return None


def _libpq_quote(value: str) -> str:
    """Quote a libpq key/value connection-string value where libpq's grammar needs it.

    A value that is empty, contains whitespace or a backslash, or starts with a single quote is
    wrapped in single quotes, with each backslash and single quote inside escaped by a backslash.
    Any other value is returned unchanged.
    """
    text = str(value)
    plain = bool(text) and not text.startswith(_QUOTE)
    if plain and not any(ch.isspace() or ch == _BACKSLASH for ch in text):
        return text
    escaped = text.replace(_BACKSLASH, _BACKSLASH * 2).replace(_QUOTE, _BACKSLASH + _QUOTE)
    return _QUOTE + escaped + _QUOTE


def _sql_quote(value: str) -> str:
    """Escape a value for a single-quoted SQL string literal (``'`` doubled)."""
    return str(value).replace("'", "''")
