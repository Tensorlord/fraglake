"""Regression tests for the PLATFORM_PG_* env override in the publisher backend.

Confirms that ``DuckDBPostgresPublisherBackend`` resolves its connection
credentials with the precedence: explicit ctor arg > PLATFORM_PG_* env var > local
default.  Prior to the fix the ctor had hard-coded default parameters that
SILENTLY IGNORED PLATFORM_PG_* env / .env, so an operator who set PLATFORM_PG_USER /
PLATFORM_PG_PASSWORD still got the "airflow" defaults.

These are construction tests: they assert against the libpq keyword options produced
by ``_pg_options``. Only the whitespace-password test opens a connection, to a refused
local port (``127.0.0.1:1``), to read the driver's error message.
"""

from __future__ import annotations

from pathlib import Path
import sys

import pytest
from cs_platform_common.platform_pg import PlatformPgSettingsError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating.publish import (  # noqa: E402
    DuckDBPostgresPublisherBackend,
)


def _set_complete_environment(monkeypatch) -> None:
    for var, value in zip(
        ("PLATFORM_PG_HOST", "PLATFORM_PG_PORT", "PLATFORM_PG_DB", "PLATFORM_PG_USER", "PLATFORM_PG_PASSWORD"),
        ("127.0.0.1", "5433", "cs_platform", "u", "p"),
        strict=True,
    ):
        monkeypatch.setenv(var, value)


def test_no_env_fails_closed_naming_every_variable_and_has_no_default(monkeypatch) -> None:
    """With NO PLATFORM_PG_* set there is no airflow/airflow fallback: use fails closed."""
    for var in ("PLATFORM_PG_HOST", "PLATFORM_PG_PORT", "PLATFORM_PG_DB", "PLATFORM_PG_USER", "PLATFORM_PG_PASSWORD"):
        monkeypatch.delenv(var, raising=False)

    backend = DuckDBPostgresPublisherBackend()  # construction reads no environment

    with pytest.raises(PlatformPgSettingsError) as excinfo:
        backend._pg_options()
    for var in ("PLATFORM_PG_HOST", "PLATFORM_PG_PORT", "PLATFORM_PG_DB", "PLATFORM_PG_USER", "PLATFORM_PG_PASSWORD"):
        assert var in str(excinfo.value)


def test_tls_is_required_unless_the_host_is_loopback(monkeypatch) -> None:
    monkeypatch.setenv("PLATFORM_PG_USER", "u")
    monkeypatch.setenv("PLATFORM_PG_PASSWORD", "p")
    monkeypatch.setenv("PLATFORM_PG_PORT", "5433")
    monkeypatch.setenv("PLATFORM_PG_DB", "cs_platform")

    monkeypatch.setenv("PLATFORM_PG_HOST", "127.0.0.1")
    assert DuckDBPostgresPublisherBackend()._pg_options()["sslmode"] == "disable"

    monkeypatch.setenv("PLATFORM_PG_HOST", "db.example.com")
    backend = DuckDBPostgresPublisherBackend()
    assert backend._pg_options()["sslmode"] == "require"
    assert backend._sqlalchemy_url().query["sslmode"] == "require"


def test_env_override_reflected_in_options(monkeypatch) -> None:
    """Setting PLATFORM_PG_* env vars must flow through into the connection options."""
    monkeypatch.setenv("PLATFORM_PG_USER", "opsuser")
    monkeypatch.setenv("PLATFORM_PG_PASSWORD", "s3cret")
    monkeypatch.setenv("PLATFORM_PG_HOST", "192.0.2.9")
    monkeypatch.setenv("PLATFORM_PG_PORT", "6544")
    monkeypatch.setenv("PLATFORM_PG_DB", "prod_platform")

    options = DuckDBPostgresPublisherBackend()._pg_options()

    assert options["user"] == "opsuser"
    assert options["password"] == "s3cret"
    assert options["host"] == "192.0.2.9"
    assert options["port"] == 6544
    assert options["dbname"] == "prod_platform"


def test_explicit_ctor_arg_overrides_env(monkeypatch) -> None:
    """An explicit ctor argument must win over a PLATFORM_PG_* env var."""
    _set_complete_environment(monkeypatch)
    monkeypatch.setenv("PLATFORM_PG_USER", "envuser")
    monkeypatch.setenv("PLATFORM_PG_PASSWORD", "envpass")

    backend = DuckDBPostgresPublisherBackend(
        platform_pg_user="explicit_user",
        platform_pg_password="explicit_pass",
    )
    options = backend._pg_options()

    assert options["user"] == "explicit_user"
    assert options["password"] == "explicit_pass"


def test_env_read_per_instantiation(monkeypatch) -> None:
    """Env is read per-instantiation, not frozen at import time.

    Guards against a regression where os.getenv is moved into a default-arg
    expression (evaluated once at function definition / import).
    """
    _set_complete_environment(monkeypatch)
    monkeypatch.setenv("PLATFORM_PG_USER", "first")
    first = DuckDBPostgresPublisherBackend()._pg_options()
    assert first["user"] == "first"

    monkeypatch.setenv("PLATFORM_PG_USER", "second")
    second = DuckDBPostgresPublisherBackend()._pg_options()
    assert second["user"] == "second"


def test_password_with_whitespace_is_passed_whole_and_never_split_into_an_error(monkeypatch) -> None:
    """A hand-built ``key=value`` DSN split such a password and psycopg2's ``invalid dsn`` error
    quoted the rest of it; keyword arguments are quoted by psycopg2 itself."""
    psycopg2 = pytest.importorskip("psycopg2")
    _set_complete_environment(monkeypatch)
    monkeypatch.setenv("PLATFORM_PG_HOST", "127.0.0.1")
    monkeypatch.setenv("PLATFORM_PG_PORT", "1")  # nothing listens: the connect itself is refused
    password = "pa ss'wor" + chr(92) + "d tail-secret"  # whitespace, quote and backslash
    monkeypatch.setenv("PLATFORM_PG_PASSWORD", password)
    backend = DuckDBPostgresPublisherBackend()

    assert backend._pg_options()["password"] == password
    with pytest.raises(psycopg2.OperationalError) as excinfo:
        backend._pg_connect()
    assert "tail-secret" not in str(excinfo.value)
    assert "pa ss" not in str(excinfo.value)


def test_pg_connect_passes_the_options_as_keyword_arguments(monkeypatch) -> None:
    psycopg2 = pytest.importorskip("psycopg2")
    _set_complete_environment(monkeypatch)
    captured: dict = {}
    monkeypatch.setattr(psycopg2, "connect", lambda *args, **kwargs: captured.update(args=args, **kwargs))

    DuckDBPostgresPublisherBackend()._pg_connect()

    assert captured["args"] == ()
    assert (captured["host"], captured["port"], captured["dbname"]) == ("127.0.0.1", 5433, "cs_platform")
    assert (captured["user"], captured["password"], captured["sslmode"]) == ("u", "p", "disable")
