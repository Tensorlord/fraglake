"""DuckDB connection builder: statements, escaping, preflight, redaction.

The statement layout is pinned against the analytics agent's bootstrap
(agent/tests/test_query_engine.py: ``_build_s3_secret_ddl`` tests and ``FakeDuckDbConnection``),
with the two intended differences: the secret's name and ``USE_SSL`` always true (OVH is
HTTPS-only). Every credential below is a fake.
"""

from __future__ import annotations

import logging
import os
import socket
import time
import traceback
import types
from pathlib import Path
from typing import Any

import pytest

from cs_platform_common.lake_access import LakeSettings
from cs_platform_common.lake_access.duckdb_connection import (
    LAKE_SECRET_NAME,
    LakeConnectionError,
    LakeEndpointUnreachableError,
    apply_httpfs_settings,
    build_secret_ddl,
    check_endpoint_reachable,
    connect,
    scan_path,
    sql_string_literal,
)

ACCESS_KEY = "FAKE-ACCESS-KEY-FOR-TEST-ONLY"
SECRET_KEY = "FAKE-SECRET-KEY-FOR-TEST-ONLY"


def make_settings(**overrides: str) -> LakeSettings:
    """A valid OVH settings object; each negative case overrides one field."""
    values = {
        "endpoint_url": "https://s3.waw.io.cloud.ovh.net",
        "access_key_id": ACCESS_KEY,
        "secret_access_key": SECRET_KEY,
        "bucket": "example-lake-bucket",
        "region": "waw",
    }
    values.update(overrides)
    return LakeSettings(**values)


class FakeDuckDbConnection:
    """Records every statement (the agent's FakeDuckDbConnection pattern)."""

    def __init__(self, fail_when: Any = None, error: Exception | None = None) -> None:
        self.executed: list[str] = []
        self.closed = False
        self._fail_when = fail_when
        self._error = error

    def execute(self, sql: str, parameters: object = None) -> FakeDuckDbConnection:
        self.executed.append(sql)
        if self._fail_when is not None and self._fail_when(sql):
            raise self._error or RuntimeError("boom")
        return self

    def close(self) -> None:
        self.closed = True


def fake_module(connection: FakeDuckDbConnection) -> Any:
    module = types.ModuleType("duckdb")
    module.connect = lambda database: connection  # type: ignore[attr-defined]
    return module


def free_local_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


# --- secret DDL ---------------------------------------------------------------------------


def test_secret_ddl_matches_the_agent_layout_for_ovh_settings():
    # Expected text: the agent's OVH test (test_duckdb_secret_ddl_renders_ovh_config) with the
    # agent's secret name kept via the secret_name argument.
    ddl = build_secret_ddl(make_settings(), secret_name="cs2_agent_minio_secret")

    assert ddl.reveal() == (
        "CREATE OR REPLACE SECRET cs2_agent_minio_secret (\n"
        "    TYPE s3,\n"
        f"    KEY_ID '{ACCESS_KEY}',\n"
        f"    SECRET '{SECRET_KEY}',\n"
        "    ENDPOINT 's3.waw.io.cloud.ovh.net',\n"
        "    USE_SSL true,\n"
        "    URL_STYLE 'path',\n"
        "    REGION 'waw'\n"
        ")"
    )


def test_secret_ddl_uses_the_capability_secret_name_by_default():
    assert (
        build_secret_ddl(make_settings())
        .reveal()
        .startswith(f"CREATE OR REPLACE SECRET {LAKE_SECRET_NAME} (\n")
    )


def test_secret_ddl_endpoint_keeps_the_port_and_drops_the_scheme():
    ddl = build_secret_ddl(make_settings(endpoint_url="s3.example.test:8443")).reveal()

    assert "    ENDPOINT 's3.example.test:8443',\n" in ddl
    assert "https://" not in ddl


def test_secret_ddl_is_redacted_in_every_text_form():
    ddl = build_secret_ddl(make_settings())

    for text in (repr(ddl), str(ddl), f"{ddl}", "%s" % ddl):  # noqa: UP031
        assert ACCESS_KEY not in text
        assert SECRET_KEY not in text


@pytest.mark.parametrize(
    ("field", "expected_fragment"),
    [
        ("access_key_id", "KEY_ID 'mi''nio',"),
        ("secret_access_key", "SECRET 'sec''ret',"),
    ],
)
def test_secret_ddl_doubles_a_quote_in_a_credential(field, expected_fragment):
    value = "mi'nio" if field == "access_key_id" else "sec'ret"

    ddl = build_secret_ddl(make_settings(**{field: value})).reveal()

    assert expected_fragment in ddl


def test_secret_ddl_injection_attempt_in_a_secret_stays_inside_the_literal():
    attack = "x');DROP-TABLE-t;--"

    ddl = build_secret_ddl(make_settings(secret_access_key=attack)).reveal()

    assert "SECRET 'x'');DROP-TABLE-t;--'," in ddl
    # With every doubled quote removed, no quote is left that could close the literal early.
    inner = ddl.split("SECRET '", 1)[1].split("',\n", 1)[0]
    assert inner.replace("''", "") == "x);DROP-TABLE-t;--"


@pytest.mark.parametrize("bad_name", ["", "a b", "a;b", "1abc", "a'b", "a-b", "a(b)"])
def test_secret_name_must_be_a_plain_identifier(bad_name):
    with pytest.raises(ValueError, match="secret_name"):
        build_secret_ddl(make_settings(), secret_name=bad_name)


@pytest.mark.parametrize(
    ("value", "literal"),
    [
        ("plain", "'plain'"),
        ("mi'nio", "'mi''nio'"),
        ("ep'\\; DROP TABLE x;--", "'ep''\\; DROP TABLE x;--'"),  # agent: backslash is not special
        ("", "''"),
        ("''", "''''''"),
    ],
)
def test_sql_string_literal(value, literal):
    assert sql_string_literal(value) == literal


# --- connect: statements and order ---------------------------------------------------------


def test_connect_runs_extensions_secret_httpfs_settings_then_limits_in_order(tmp_path: Path):
    connection = FakeDuckDbConnection()
    spill = tmp_path / "spill"

    result = connect(
        make_settings(),
        extensions=("delta",),
        threads=3,
        memory_limit="777MB",
        temp_directory=spill,
        duckdb_module=fake_module(connection),
    )

    assert result is connection
    executed = connection.executed
    secret = build_secret_ddl(make_settings()).reveal()
    assert executed == [
        "INSTALL httpfs; LOAD httpfs",
        "INSTALL delta; LOAD delta",
        secret,
        "SET GLOBAL http_retries = 8",
        "SET GLOBAL http_retry_wait_ms = 500",
        "SET GLOBAL http_retry_backoff = 2",
        "SET GLOBAL http_keep_alive = true",
        "SET GLOBAL http_timeout = 30",
        "SET GLOBAL httpfs_connection_caching = true",
        "SET memory_limit = '777MB'",
        "SET threads = 3",
        f"SET temp_directory = '{spill.as_posix()}'",
    ]
    assert spill.is_dir()


def test_connect_without_options_loads_httpfs_only_and_sets_no_limits():
    connection = FakeDuckDbConnection()

    connect(make_settings(), duckdb_module=fake_module(connection))

    assert connection.executed[0] == "INSTALL httpfs; LOAD httpfs"
    assert not any("delta" in s for s in connection.executed)
    assert not any(
        s.startswith(("SET memory_limit", "SET threads", "SET temp_directory"))
        for s in connection.executed
    )


def test_connect_loads_httpfs_once_and_skips_duplicates():
    connection = FakeDuckDbConnection()

    connect(
        make_settings(),
        extensions=("httpfs", "delta", "delta"),
        duckdb_module=fake_module(connection),
    )

    loads = [s for s in connection.executed if s.startswith("INSTALL")]
    assert loads == ["INSTALL httpfs; LOAD httpfs", "INSTALL delta; LOAD delta"]


def test_connect_escapes_memory_limit_and_temp_directory(tmp_path: Path):
    connection = FakeDuckDbConnection()
    directory = tmp_path / "it's"

    connect(
        make_settings(),
        memory_limit="1GB'; DROP TABLE x;--",
        temp_directory=directory,
        duckdb_module=fake_module(connection),
    )

    assert "SET memory_limit = '1GB''; DROP TABLE x;--'" in connection.executed
    assert f"SET temp_directory = '{directory.as_posix().replace(chr(39), chr(39) * 2)}'" in (
        connection.executed
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"extensions": ("del ta",)},
        {"extensions": ("delta; DROP",)},
        {"extensions": ("Delta",)},
        {"extensions": "delta"},
        {"threads": 0},
        {"threads": True},
        {"threads": "4"},
    ],
)
def test_connect_rejects_malformed_arguments_before_opening_a_connection(kwargs):
    opened: list[object] = []
    module = types.ModuleType("duckdb")
    module.connect = lambda database: opened.append(database)  # type: ignore[attr-defined]

    with pytest.raises(ValueError):
        connect(make_settings(), duckdb_module=module, **kwargs)

    assert opened == []


def test_connect_closes_the_connection_when_a_step_fails():
    connection = FakeDuckDbConnection(fail_when=lambda s: s.startswith("INSTALL delta"))

    with pytest.raises(RuntimeError, match="boom"):
        connect(make_settings(), extensions=("delta",), duckdb_module=fake_module(connection))

    assert connection.closed


@pytest.mark.parametrize("missing", ["http_retry_backoff", "httpfs_connection_caching"])
def test_connect_tolerates_an_httpfs_setting_the_duckdb_version_lacks(caplog, missing):
    connection = FakeDuckDbConnection(
        fail_when=lambda s: s.startswith(f"SET GLOBAL {missing} "),
        error=RuntimeError("unknown setting"),
    )

    with caplog.at_level(logging.DEBUG):
        connect(make_settings(), threads=2, duckdb_module=fake_module(connection))

    assert "SET GLOBAL http_timeout = 30" in connection.executed
    assert "SET threads = 2" in connection.executed
    assert any(missing in r.getMessage() for r in caplog.records)


def test_connect_without_duckdb_installed_reports_the_extra(monkeypatch):
    import importlib

    def refuse(name: str) -> Any:
        raise ImportError(name)

    monkeypatch.setattr(importlib, "import_module", refuse)

    with pytest.raises(LakeConnectionError, match=r"cs-platform-common\[duckdb\]"):
        connect(make_settings())


# --- no secret in errors or logs --------------------------------------------------------------


def test_a_rejected_secret_statement_raises_without_the_statement_or_the_driver_message(caplog):
    # DuckDB parser errors quote the statement; model that with an error carrying the secrets.
    connection = FakeDuckDbConnection(
        fail_when=lambda s: "SECRET" in s,
        error=RuntimeError(f"Parser Error near KEY_ID '{ACCESS_KEY}' SECRET '{SECRET_KEY}'"),
    )

    with caplog.at_level(logging.DEBUG), pytest.raises(LakeConnectionError) as info:
        connect(make_settings(), duckdb_module=fake_module(connection))

    error = info.value
    rendered = "".join(
        traceback.TracebackException.from_exception(error, capture_locals=True).format()
    )
    for text in (str(error), repr(error), rendered, caplog.text):
        assert ACCESS_KEY not in text
        assert SECRET_KEY not in text
    assert "RuntimeError" in str(error)
    assert error.__cause__ is None
    assert error.__context__ is None
    assert connection.closed
    # No later setting is attempted on a connection without a secret.
    assert not any(s.startswith("SET GLOBAL http") for s in connection.executed)


def test_a_successful_connect_logs_nothing_with_a_credential(caplog, tmp_path: Path):
    connection = FakeDuckDbConnection()

    with caplog.at_level(logging.DEBUG):
        connect(make_settings(), threads=2, duckdb_module=fake_module(connection))

    assert ACCESS_KEY not in caplog.text
    assert SECRET_KEY not in caplog.text


# --- scan_path --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("prefix", "expected"),
    [
        ("silver/dim_players", "s3://example-lake-bucket/silver/dim_players"),
        ("warehouse/gold/gold_trades/", "s3://example-lake-bucket/warehouse/gold/gold_trades/"),
        (
            "silver/t/match_date=2026-01-02/*.parquet",
            "s3://example-lake-bucket/silver/t/match_date=2026-01-02/*.parquet",
        ),
        ("silver", "s3://example-lake-bucket/silver"),
    ],
)
def test_scan_path_joins_bucket_and_prefix(prefix, expected):
    assert scan_path(make_settings(), prefix) == expected


@pytest.mark.parametrize(
    "prefix",
    [
        "",
        "/",
        "/silver/t",
        "silver//t",
        "silver/../gold",
        "..",
        "s3://other/x",
        "a b",
        "t'); DROP TABLE x;--",
        "a\\b",
        "a\nb",
        "silver/t;x",
        "a%20b",
    ],
)
def test_scan_path_rejects_unsafe_or_ambiguous_prefixes(prefix):
    with pytest.raises(ValueError):
        scan_path(make_settings(), prefix)


# --- preflight --------------------------------------------------------------------------------


def settings_for_local_port(port: int) -> LakeSettings:
    return make_settings(endpoint_url=f"https://127.0.0.1:{port}")


def test_preflight_on_a_closed_local_port_fails_within_the_bound():
    settings = settings_for_local_port(free_local_port())
    bound = 2.0

    started = time.monotonic()
    with pytest.raises(LakeEndpointUnreachableError) as info:
        check_endpoint_reachable(settings, timeout_seconds=bound)
    elapsed = time.monotonic() - started

    assert elapsed < bound + 1.0
    assert f"127.0.0.1:{settings.endpoint_host.split(':')[1]}" in str(info.value)
    assert ACCESS_KEY not in str(info.value)
    assert SECRET_KEY not in str(info.value)


def test_preflight_passes_when_the_port_accepts_connections():
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        settings = settings_for_local_port(server.getsockname()[1])

        check_endpoint_reachable(settings, timeout_seconds=2.0)


def test_preflight_bounds_a_hung_name_resolution(monkeypatch):
    def hang(*args: object, **kwargs: object) -> list[object]:
        time.sleep(5)
        return []

    monkeypatch.setattr(socket, "getaddrinfo", hang)
    bound = 0.3

    started = time.monotonic()
    with pytest.raises(LakeEndpointUnreachableError, match="name resolution timed out"):
        check_endpoint_reachable(make_settings(), timeout_seconds=bound)

    assert time.monotonic() - started < bound + 1.0


def test_preflight_reports_a_resolution_failure_by_type(monkeypatch):
    def fail(*args: object, **kwargs: object) -> list[object]:
        raise socket.gaierror("secret-looking text must not be echoed")

    monkeypatch.setattr(socket, "getaddrinfo", fail)

    with pytest.raises(LakeEndpointUnreachableError, match="gaierror") as info:
        check_endpoint_reachable(make_settings(), timeout_seconds=1.0)

    assert "secret-looking" not in str(info.value)


@pytest.mark.parametrize("bound", [0, -1, 0.0, True, float("nan")])
def test_preflight_requires_a_positive_bound(bound):
    with pytest.raises(ValueError, match="timeout_seconds"):
        check_endpoint_reachable(make_settings(), timeout_seconds=bound)


def test_connect_preflights_before_touching_duckdb():
    opened: list[object] = []
    module = types.ModuleType("duckdb")
    module.connect = lambda database: opened.append(database)  # type: ignore[attr-defined]
    settings = settings_for_local_port(free_local_port())

    with pytest.raises(LakeEndpointUnreachableError):
        connect(settings, preflight_timeout_seconds=2.0, duckdb_module=module)

    assert opened == []


def test_connect_skips_the_preflight_when_no_bound_is_given(monkeypatch):
    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("preflight must not run")

    monkeypatch.setattr(socket, "getaddrinfo", forbidden)

    connect(make_settings(), duckdb_module=fake_module(FakeDuckDbConnection()))


# --- real DuckDB (offline-tolerant) --------------------------------------------------------------


def _real_duckdb_with_httpfs() -> Any:
    duckdb = pytest.importorskip("duckdb")
    probe = duckdb.connect(":memory:")
    try:
        probe.execute("INSTALL httpfs; LOAD httpfs")
    except Exception:
        pytest.skip("httpfs extension is not installed and cannot be downloaded")
    finally:
        probe.close()
    return duckdb


def test_real_duckdb_accepts_the_generated_statements_and_stores_the_secret_fields():
    duckdb = _real_duckdb_with_httpfs()
    settings = make_settings(secret_access_key="sec'ret;--", access_key_id="ke'y")

    connection = connect(settings, threads=2, memory_limit="512MB", duckdb_module=duckdb)
    try:
        row = connection.execute(
            "SELECT type, secret_string FROM duckdb_secrets() WHERE name = ?",
            [LAKE_SECRET_NAME],
        ).fetchone()
        assert row is not None
        assert row[0] == "s3"
        assert "endpoint=s3.waw.io.cloud.ovh.net" in row[1]
        assert "region=waw" in row[1]
        assert "use_ssl=true" in row[1]
        assert "url_style=path" in row[1]
        assert connection.execute("SELECT current_setting('threads')").fetchone() == (2,)
        assert connection.execute("SELECT current_setting('http_retries')").fetchone() == (8,)
    finally:
        connection.close()


def _setting(connection: Any, name: str) -> Any:
    return connection.execute(f"SELECT current_setting('{name}')").fetchone()[0]


def _has_setting(connection: Any, name: str) -> bool:
    query = "SELECT count(*) FROM duckdb_settings() WHERE name = ?"
    return connection.execute(query, [name]).fetchone()[0] == 1


@pytest.mark.parametrize("path", ["connect", "bare connection"])
def test_real_duckdb_cursors_have_the_request_bound_and_reuse_connections(path):
    duckdb = _real_duckdb_with_httpfs()
    if path == "connect":
        connection = connect(make_settings(), duckdb_module=duckdb)
    else:
        connection = duckdb.connect(":memory:")
        connection.execute("LOAD httpfs")
        apply_httpfs_settings(connection)
    try:
        cursor = connection.cursor()
        # Seconds: the unit DuckDB reads http_timeout in.
        assert _setting(cursor, "http_timeout") == 30
        assert _setting(cursor, "http_retries") == 8
        # DuckDB 1.4 has no connection caching; there the builder only warns.
        if _has_setting(cursor, "httpfs_connection_caching"):
            assert _setting(cursor, "httpfs_connection_caching") is True
    finally:
        connection.close()


# --- opt-in: real OVH, read-only ------------------------------------------------------------------

LIVE_FLAG = "CS_COMMON_LIVE_OVH"
LIVE_PREFIX = "CS_COMMON_LIVE_OVH_PREFIX"


@pytest.mark.skipif(
    os.environ.get(LIVE_FLAG) != "1" or not os.environ.get(LIVE_PREFIX),
    reason=f"opt-in: set {LIVE_FLAG}=1, {LIVE_PREFIX}=<existing bucket prefix> and the OVH_S3_* "
    "contract variables (read-only credentials are enough)",
)
def test_live_ovh_lists_a_prefix_through_the_builder():
    settings = LakeSettings.from_environment()
    pattern = scan_path(settings, os.environ[LIVE_PREFIX].strip("/") + "/**")

    connection = connect(settings, preflight_timeout_seconds=10.0)
    try:
        rows = connection.execute(
            f"SELECT file FROM glob({sql_string_literal(pattern)}) LIMIT 1"
        ).fetchall()
    finally:
        connection.close()

    assert rows, "the prefix lists no object"
