"""
Unit tests for the bounded exponential-backoff retry wrapping
``experiments/eval/_db.platform_pg_conn()``'s connect attempt (plan-07 2.4).

All tests patch ``psycopg2.connect`` (no live DB connection) AND replace the
``_db`` module's ``time`` reference with an in-memory fake so no test ever
performs a real (multi-second) sleep -- every test here runs instantly.
"""

from __future__ import annotations

from pathlib import Path
import sys

import psycopg2
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from experiments.eval import _db  # noqa: E402


class _FakeTime:
    """Records sleep() calls instead of actually sleeping."""

    def __init__(self) -> None:
        self.sleep_calls: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.sleep_calls.append(seconds)


@pytest.fixture(autouse=True)
def _platform_pg_environment(monkeypatch):
    """platform_pg_conn() has no credential defaults: every test here runs with a complete environment."""
    for name, value in (
        ("PLATFORM_PG_HOST", "127.0.0.1"),
        ("PLATFORM_PG_PORT", "5433"),
        ("PLATFORM_PG_DB", "cs_platform"),
        ("PLATFORM_PG_USER", "reader"),
        ("PLATFORM_PG_PASSWORD", "unit-test-password"),
    ):
        monkeypatch.setenv(name, value)


@pytest.fixture(autouse=True)
def _fake_time(monkeypatch):
    """Replace _db's `time` module reference with a no-op recorder for every
    test in this file, guaranteeing no real sleep ever happens here."""
    fake = _FakeTime()
    monkeypatch.setattr(_db, "time", fake)
    return fake


def test_platform_pg_conn_retries_transient_then_succeeds(monkeypatch, _fake_time):
    """connect fails N-1 times with psycopg2.OperationalError, then succeeds
    on the Nth attempt -> platform_pg_conn() returns the connection, using exactly
    the retry budget's worth of attempts."""
    attempts_budget = _db._PLATFORM_PG_CONNECT_RETRY_ATTEMPTS
    assert attempts_budget >= 2, "test assumes a retry budget > 1"

    sentinel_conn = object()
    calls = {"n": 0}

    def _flaky_connect(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] < attempts_budget:
            raise psycopg2.OperationalError(f"transient failure #{calls['n']}")
        return sentinel_conn

    monkeypatch.setattr(psycopg2, "connect", _flaky_connect)

    result = _db.platform_pg_conn()

    assert result is sentinel_conn
    assert calls["n"] == attempts_budget
    # one sleep between each retry (attempts_budget - 1 sleeps total)
    assert len(_fake_time.sleep_calls) == attempts_budget - 1
    # instant: no real time actually elapsed (the fake never really slept)


def test_platform_pg_conn_exhausted_budget_reraises_original_exception(monkeypatch, _fake_time):
    """Exhausting the retry budget re-raises the ORIGINAL exception instance
    (same type and message), not a wrapped/generic one."""
    original_exc = psycopg2.OperationalError("connection refused forever")

    def _always_fails(*args, **kwargs):
        raise original_exc

    monkeypatch.setattr(psycopg2, "connect", _always_fails)

    with pytest.raises(psycopg2.OperationalError) as excinfo:
        _db.platform_pg_conn()

    assert excinfo.value is original_exc
    assert str(excinfo.value) == "connection refused forever"


def test_platform_pg_conn_success_first_attempt_calls_connect_exactly_once(monkeypatch, _fake_time):
    """First-attempt success: psycopg2.connect is called EXACTLY ONCE, no
    sleep -- the byte-identical-success-path guarantee."""
    sentinel_conn = object()
    calls = {"n": 0}

    def _immediate_success(*args, **kwargs):
        calls["n"] += 1
        return sentinel_conn

    monkeypatch.setattr(psycopg2, "connect", _immediate_success)

    result = _db.platform_pg_conn()

    assert result is sentinel_conn
    assert calls["n"] == 1
    assert _fake_time.sleep_calls == []


@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: psycopg2.ProgrammingError("syntax error at or near ..."),
        lambda: ValueError("not a connection problem at all"),
    ],
)
def test_platform_pg_conn_non_transient_error_not_retried(monkeypatch, _fake_time, exc_factory):
    """A NON-transient error (psycopg2.ProgrammingError, ValueError) must NOT
    be retried -- it propagates immediately after exactly one attempt."""
    original_exc = exc_factory()
    calls = {"n": 0}

    def _non_transient_failure(*args, **kwargs):
        calls["n"] += 1
        raise original_exc

    monkeypatch.setattr(psycopg2, "connect", _non_transient_failure)

    with pytest.raises(type(original_exc)) as excinfo:
        _db.platform_pg_conn()

    assert excinfo.value is original_exc
    assert calls["n"] == 1
    assert _fake_time.sleep_calls == []
