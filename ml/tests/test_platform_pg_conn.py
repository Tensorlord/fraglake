"""
Live contract tests for experiments/eval/_db.platform_pg_conn() (task 2.1 complete).

`platform_pg_conn()` reads the five PLATFORM_PG_* variables (all required, no defaults) and
maps PLATFORM_PG_DB to the psycopg2 kwarg "dbname". `sslmode` follows the shared rule:
"disable" for a loopback PLATFORM_PG_HOST, "require" for any other host.

All tests below now call the live `platform_pg_conn()` in experiments/eval/_db.py
and pass (the xfail markers from the scaffolding have been removed as
part of task 2.1's acceptance criteria).

`psycopg2.connect` is monkeypatched to capture kwargs only; no live DB connection.
"""

from __future__ import annotations

from pathlib import Path
import sys

import psycopg2
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

_ENV_VARS = ("PLATFORM_PG_HOST", "PLATFORM_PG_PORT", "PLATFORM_PG_DB", "PLATFORM_PG_USER", "PLATFORM_PG_PASSWORD")

def _fake_connect_factory(captured: dict):
    def _fake_connect(*args, **kwargs):
        captured.update(kwargs)
        return object()

    return _fake_connect


def test_platform_pg_conn_fails_closed_naming_variables_when_env_unset(monkeypatch):
    """No PLATFORM_PG_* env: no airflow/airflow fallback, and nothing is connected."""
    for var in _ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    captured: dict = {}
    monkeypatch.setattr(psycopg2, "connect", _fake_connect_factory(captured))

    from cs_platform_common.platform_pg import PlatformPgSettingsError
    from experiments.eval._db import platform_pg_conn  # noqa: E402

    with pytest.raises(PlatformPgSettingsError) as excinfo:
        platform_pg_conn()

    assert all(var in str(excinfo.value) for var in _ENV_VARS)
    assert captured == {}


def test_platform_pg_conn_env_overrides_flow_through(monkeypatch):
    """PLATFORM_PG_* env overrides must flow through into psycopg2.connect kwargs.

    NOTE: env var is PLATFORM_PG_DB but the psycopg2 kwarg name is dbname (not db) --
    this is the exact mapping platform_pg_conn() must implement.
    """
    monkeypatch.setenv("PLATFORM_PG_HOST", "192.0.2.9")
    monkeypatch.setenv("PLATFORM_PG_PORT", "6544")
    monkeypatch.setenv("PLATFORM_PG_DB", "prod_platform")
    monkeypatch.setenv("PLATFORM_PG_USER", "opsuser")
    monkeypatch.setenv("PLATFORM_PG_PASSWORD", "s3cret")

    captured: dict = {}
    monkeypatch.setattr(psycopg2, "connect", _fake_connect_factory(captured))

    from experiments.eval._db import platform_pg_conn  # noqa: E402

    platform_pg_conn()

    assert captured["host"] == "192.0.2.9"
    assert captured["port"] == 6544
    assert captured["dbname"] == "prod_platform"  # mapped from PLATFORM_PG_DB
    assert captured["user"] == "opsuser"
    assert captured["password"] == "s3cret"
    assert captured["sslmode"] == "require"  # non-loopback host


def test_platform_pg_conn_disables_tls_for_a_loopback_host(monkeypatch):
    for var, value in zip(_ENV_VARS, ("127.0.0.1", "5433", "cs_platform", "u", "p"), strict=True):
        monkeypatch.setenv(var, value)
    captured: dict = {}
    monkeypatch.setattr(psycopg2, "connect", _fake_connect_factory(captured))

    from experiments.eval._db import platform_pg_conn  # noqa: E402

    platform_pg_conn()
    assert captured["sslmode"] == "disable"



@pytest.mark.parametrize(
    ("override", "value"), [("sslmode", "disable"), ("host", "other.example.com")]
)
def test_platform_pg_conn_rejects_an_override_of_the_tls_rule_input(monkeypatch, override, value):
    for var, val in zip(_ENV_VARS, ("db.example.com", "5433", "cs_platform", "u", "p"), strict=True):
        monkeypatch.setenv(var, val)
    captured: dict = {}
    monkeypatch.setattr(psycopg2, "connect", _fake_connect_factory(captured))

    from experiments.eval._db import platform_pg_conn  # noqa: E402

    with pytest.raises(TypeError, match=override):
        platform_pg_conn(**{override: value})
    assert captured == {}  # no connection was attempted with the weakened rule


def test_platform_pg_conn_port_is_int_not_str(monkeypatch):
    """PLATFORM_PG_PORT env var (a string) must be coerced to int before being passed
    to psycopg2.connect -- guards against a str/int kwarg regression."""
    for var, value in zip(_ENV_VARS, ("127.0.0.1", "5433", "cs_platform", "u", "p"), strict=True):
        monkeypatch.setenv(var, value)
    monkeypatch.setenv("PLATFORM_PG_PORT", "7777")

    captured: dict = {}
    monkeypatch.setattr(psycopg2, "connect", _fake_connect_factory(captured))

    from experiments.eval._db import platform_pg_conn  # noqa: E402

    platform_pg_conn()

    assert captured["port"] == 7777
    assert isinstance(captured["port"], int)


def test_db_module_landed():
    """Task 2.1 has landed: experiments/eval/_db.py now exists.

    This replaces the scaffolding guard (test_db_module_does_not_exist_yet),
    whose purpose ended the moment task 2.1 created the module.  The xfail markers
    on the platform_pg_conn contract tests above have been removed by task 2.1's own
    acceptance criteria, and those tests now PASS (XPASS -> PASS).
    """
    db_path = ROOT / "experiments" / "eval" / "_db.py"
    assert db_path.exists(), (
        f"{db_path} must exist -- task 2.1 created the centralized "
        "platform_pg_conn() factory."
    )
