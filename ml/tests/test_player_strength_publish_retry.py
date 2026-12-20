"""Bounded transient-retry guard for publish writes (finding 7).

These tests exercise the retry wrapping added around the write/swap methods on
BOTH publisher backends (TrinoSqlAlchemyPublisherBackend,
DuckDBPostgresPublisherBackend).  They use FAKE connections only -- NO live DB,
NO Docker/Trino/Postgres -- so they run fast and offline.

Acceptance shape (attempt-counting retry pattern):

  (a) a TRANSIENT error raised once, then success -> exactly ONE retry then
      eventual success (the target method is invoked twice: 1 failed + 1 ok, so
      the connection factory is called twice).
  (b) a NON-transient error (DDL/constraint/programming) -> immediate raise, NO
      retry (the connection factory is called exactly once).
"""

from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from player_strength_rating import publish  # noqa: E402
from player_strength_rating.publish import (  # noqa: E402
    DuckDBPostgresPublisherBackend,
    PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS,
    PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES,
    PlayerStrengthPublishConfig,
    TrinoSqlAlchemyPublisherBackend,
    _is_transient_publish_error,
)


# ---------------------------------------------------------------------------
# Synthetic exceptions
# ---------------------------------------------------------------------------
class _TransientConnError(Exception):
    """A momentary network fault (classified transient via message token)."""

    def __init__(self, msg: str = "server closed the connection unexpectedly (connection reset by peer)") -> None:
        super().__init__(msg)


class _NonTransientProgrammingError(Exception):
    """A DDL/constraint/programming fault (classified NON-transient)."""

    def __init__(self, msg: str = 'relation "player_strength_rating_history" already exists') -> None:
        super().__init__(msg)


# ---------------------------------------------------------------------------
# Fake psycopg2-style connection (DuckDBPostgresPublisherBackend)
# ---------------------------------------------------------------------------
class _FakeCursor:
    def __init__(self, conn: "_FakePgConn") -> None:
        self._conn = conn

    def execute(self, sql: str, *args: object, **kwargs: object) -> None:
        self._conn.executed.append(sql)
        if self._conn.raise_on_first_execute is not None:
            exc = self._conn.raise_on_first_execute
            self._conn.raise_on_first_execute = None
            raise exc


class _FakePgConn:
    def __init__(self, raise_exc: BaseException | None = None) -> None:
        self.raise_on_first_execute = raise_exc
        self.autocommit = False
        self.executed: list[str] = []
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


# ---------------------------------------------------------------------------
# Fake SQLAlchemy-style connection (TrinoSqlAlchemyPublisherBackend, used as a
# context manager: ``with self._connect() as conn:``)
# ---------------------------------------------------------------------------
class _FakeTrinoConn:
    def __init__(self, raise_exc: BaseException | None = None) -> None:
        self.raise_on_first_execute = raise_exc
        self.executed: list[object] = []

    def __enter__(self) -> "_FakeTrinoConn":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False

    def execute(self, statement: object, *args: object, **kwargs: object) -> None:
        self.executed.append(statement)
        if self.raise_on_first_execute is not None:
            exc = self.raise_on_first_execute
            self.raise_on_first_execute = None
            raise exc


class _ConnFactory:
    """Yields one connection per attempt; counts how many times it is called.

    ``exc_sequence[i]`` is the exception the i-th connection raises on its first
    ``execute`` (or None to succeed).  ``calls`` == number of attempts.
    """

    def __init__(self, conn_cls: type, exc_sequence: list[BaseException | None]) -> None:
        self._conn_cls = conn_cls
        self._exc_sequence = list(exc_sequence)
        self.calls = 0
        self.conns: list[object] = []

    def __call__(self, *args: object, **kwargs: object) -> object:
        idx = self.calls
        self.calls += 1
        exc = self._exc_sequence[idx] if idx < len(self._exc_sequence) else None
        conn = self._conn_cls(raise_exc=exc)
        self.conns.append(conn)
        return conn


@pytest.fixture(autouse=True)
def _zero_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the exponential backoff at zero so tests do not actually sleep."""
    monkeypatch.setattr(publish, "_PUBLISH_RETRY_BASE_DELAY_S", 0.0)
    # Keep the default attempt count (3) so "one retry" is observable.
    assert publish._PUBLISH_RETRY_ATTEMPTS >= 2


def _duck_backend() -> DuckDBPostgresPublisherBackend:
    return DuckDBPostgresPublisherBackend(
        platform_pg_host="127.0.0.1",
        platform_pg_port=5433,
        platform_pg_db="cs_platform",
        platform_pg_user="airflow",
        platform_pg_password="airflow",
        schema_name="_retrytest",
    )


# ===========================================================================
# Classifier
# ===========================================================================
def test_is_transient_publish_error_classification() -> None:
    # Transient by message token.
    assert _is_transient_publish_error(_TransientConnError())
    assert _is_transient_publish_error(Exception("Connection timed out"))
    assert _is_transient_publish_error(Exception("TOO MANY REQUESTS"))
    # Transient by builtin type.
    assert _is_transient_publish_error(ConnectionResetError("reset"))
    assert _is_transient_publish_error(TimeoutError("nope"))
    # NON-transient.
    assert not _is_transient_publish_error(_NonTransientProgrammingError())
    assert not _is_transient_publish_error(ValueError("bad value"))
    assert not _is_transient_publish_error(Exception('column "x" does not exist'))


# ===========================================================================
# All targeted write/swap methods are retry-wrapped on BOTH backends
# ===========================================================================
def test_target_methods_are_retry_wrapped() -> None:
    for method in (
        TrinoSqlAlchemyPublisherBackend.replace_rows,
        TrinoSqlAlchemyPublisherBackend.execute_sql,
        DuckDBPostgresPublisherBackend._bulk_insert,
        DuckDBPostgresPublisherBackend._swap_staging_into_target,
        DuckDBPostgresPublisherBackend.execute_sql,
    ):
        assert hasattr(method, "__wrapped__"), f"{method.__qualname__} is not retry-wrapped"


# ===========================================================================
# (a) transient-then-success -> exactly ONE retry then success
# (b) non-transient -> immediate raise, attempt count == 1
# ===========================================================================
def test_duckdb_swap_retries_once_on_transient_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = _duck_backend()
    factory = _ConnFactory(_FakePgConn, [_TransientConnError(), None])
    monkeypatch.setattr(backend, "_pg_connect", factory)

    # Must NOT raise: transient failure on attempt 1, success on attempt 2.
    backend._swap_staging_into_target("_retrytest", "t__staging", "t")

    assert factory.calls == 2, "expected exactly ONE retry (2 total attempts)"
    assert factory.conns[0].rolled_back is True  # first (failed) txn rolled back
    assert factory.conns[1].committed is True  # second (retry) txn committed


def test_duckdb_swap_does_not_retry_on_non_transient(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = _duck_backend()
    factory = _ConnFactory(_FakePgConn, [_NonTransientProgrammingError()])
    monkeypatch.setattr(backend, "_pg_connect", factory)

    with pytest.raises(_NonTransientProgrammingError):
        backend._swap_staging_into_target("_retrytest", "t__staging", "t")

    assert factory.calls == 1, "non-transient error must NOT be retried"
    assert factory.conns[0].rolled_back is True
    assert factory.conns[0].committed is False


def test_duckdb_execute_sql_retries_once_on_transient_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = _duck_backend()
    factory = _ConnFactory(_FakePgConn, [_TransientConnError(), None])
    monkeypatch.setattr(backend, "_pg_connect", factory)

    backend.execute_sql("DROP TABLE IF EXISTS hltv_ml.foo;\nCREATE SCHEMA IF NOT EXISTS hltv_ml;")

    assert factory.calls == 2
    assert factory.conns[1].committed is True


def test_duckdb_execute_sql_does_not_retry_on_non_transient(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = _duck_backend()
    factory = _ConnFactory(_FakePgConn, [_NonTransientProgrammingError()])
    monkeypatch.setattr(backend, "_pg_connect", factory)

    with pytest.raises(_NonTransientProgrammingError):
        backend.execute_sql("DROP TABLE IF EXISTS hltv_ml.foo;")

    assert factory.calls == 1


def test_duckdb_bulk_insert_retries_once_on_transient_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    import sqlalchemy

    backend = _duck_backend()
    # _bulk_insert builds a SQLAlchemy engine then calls DataFrame.to_sql; stub
    # both so no real DB is touched.  to_sql raises a transient error once.
    monkeypatch.setattr(sqlalchemy, "create_engine", lambda *a, **k: object())
    calls = {"n": 0}

    def _fake_to_sql(self: pd.DataFrame, *a: object, **k: object) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise _TransientConnError()

    monkeypatch.setattr(pd.DataFrame, "to_sql", _fake_to_sql, raising=True)

    rows = pd.DataFrame(
        [
            {col: _sample_value(col) for col in PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS},
        ]
    )
    backend._bulk_insert("_retrytest", "t__staging", rows, PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES)

    assert calls["n"] == 2, "expected exactly ONE retry of the bulk insert"


def test_duckdb_bulk_insert_does_not_retry_on_non_transient(monkeypatch: pytest.MonkeyPatch) -> None:
    import sqlalchemy

    backend = _duck_backend()
    monkeypatch.setattr(sqlalchemy, "create_engine", lambda *a, **k: object())
    calls = {"n": 0}

    def _fake_to_sql(self: pd.DataFrame, *a: object, **k: object) -> None:
        calls["n"] += 1
        raise _NonTransientProgrammingError()

    monkeypatch.setattr(pd.DataFrame, "to_sql", _fake_to_sql, raising=True)

    rows = pd.DataFrame(
        [
            {col: _sample_value(col) for col in PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS},
        ]
    )
    with pytest.raises(_NonTransientProgrammingError):
        backend._bulk_insert("_retrytest", "t__staging", rows, PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES)

    assert calls["n"] == 1


def test_trino_replace_rows_retries_once_on_transient_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = TrinoSqlAlchemyPublisherBackend(PlayerStrengthPublishConfig())
    factory = _ConnFactory(_FakeTrinoConn, [_TransientConnError(), None])
    monkeypatch.setattr(backend, "_connect", factory)

    empty = pd.DataFrame(columns=list(PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMNS))
    backend.replace_rows(
        "main.hltv_ml.t",
        empty,
        schema_name="main.hltv_ml",
        column_types=PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES,
        chunk_size=1000,
    )

    assert factory.calls == 2, "expected exactly ONE retry (2 total attempts)"


def test_trino_execute_sql_does_not_retry_on_non_transient(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = TrinoSqlAlchemyPublisherBackend(PlayerStrengthPublishConfig())
    factory = _ConnFactory(_FakeTrinoConn, [_NonTransientProgrammingError()])
    monkeypatch.setattr(backend, "_connect", factory)

    with pytest.raises(_NonTransientProgrammingError):
        backend.execute_sql("DROP TABLE IF EXISTS main.hltv_ml.t")

    assert factory.calls == 1, "non-transient error must NOT be retried"


def _sample_value(col: str) -> object:
    col_type = PUBLISHED_PLAYER_STRENGTH_HISTORY_COLUMN_TYPES[col]
    if col_type == "DATE":
        return "2026-01-01"
    if col_type == "TIMESTAMP WITH TIME ZONE":
        return "2026-01-01T12:00:00Z"
    if col_type == "BIGINT":
        return 1
    if col_type == "DOUBLE":
        return 1.0
    if col_type == "BOOLEAN":
        return False
    return "x"
