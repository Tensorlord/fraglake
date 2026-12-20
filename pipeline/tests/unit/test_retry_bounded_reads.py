"""F7 3.4 -- unit tests for the bounded retry on SAFE network reads.

Covers:
  A. the ``call_with_retry`` helper contract (bounds, transient-then-success,
     exhaustion re-raise, non-transient pass-through, first-try unchanged), all
     with a FAKE sleep so no test ever blocks on real backoff;
  B. the ClickHouse read/write GUARD ``is_retryable_read_query``;
  C. integration at the two wrapped call sites --
       - minio_client.download_and_store_file's read-only ``requests.get``
         (retried) and its upload (NOT re-driven on first success), and
       - clickhouse_client.execute (READ retried, WRITE run exactly once).

Heavy deps (minio, clickhouse_connect) are stubbed the same way the existing
tests do (see tests/unit/test_utils_client_config_precedence.py); no network,
no Docker, no DB.
"""

from __future__ import annotations

import sys
import types

import pytest
import requests

from cs_data_pipeline.utils import retry as retry_mod
from cs_data_pipeline.utils.retry import (
    REQUESTS_TRANSIENT_EXCEPTIONS,
    call_with_retry,
    is_retryable_read_query,
)


class _Transient(Exception):
    """Stand-in transient network error for helper-level tests."""


class _Other(Exception):
    """Non-transient error that must NEVER be retried."""


# ===========================================================================
# A. call_with_retry helper contract
# ===========================================================================


def test_first_attempt_success_is_unchanged_no_sleep_single_call():
    """AC4: first-try success -> one call, no sleep, same return value."""
    slept = []
    calls = {"n": 0}

    def func():
        calls["n"] += 1
        return "value"

    result = call_with_retry(
        func,
        retry_on=(_Transient,),
        sleep=lambda s: slept.append(s),
    )

    assert result == "value"
    assert calls["n"] == 1
    assert slept == []  # no backoff on immediate success


def test_transient_failure_then_success_returns_eventual_success():
    """AC3a: transient failures then success -> returns the eventual success."""
    slept = []
    attempts = {"n": 0}

    def func():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise _Transient("temporary")
        return "recovered"

    result = call_with_retry(
        func,
        retry_on=(_Transient,),
        max_attempts=3,
        sleep=lambda s: slept.append(s),
    )

    assert result == "recovered"
    assert attempts["n"] == 3
    # Two backoffs (between the 3 attempts); no sleep after the final success.
    assert len(slept) == 2
    assert all(s >= 0 for s in slept)


def test_exhausted_reraises_last_exception_unchanged():
    """AC3b: attempts exhausted -> the last exception is re-raised as-is."""
    slept = []
    attempts = {"n": 0}

    def func():
        attempts["n"] += 1
        raise _Transient(f"down-{attempts['n']}")

    with pytest.raises(_Transient, match="down-3"):
        call_with_retry(
            func,
            retry_on=(_Transient,),
            max_attempts=3,
            sleep=lambda s: slept.append(s),
        )

    # Bound respected: exactly max_attempts calls, one fewer sleeps.
    assert attempts["n"] == 3
    assert len(slept) == 2


def test_non_transient_exception_propagates_immediately():
    """A non-listed exception is not retried -- raised after a single call."""
    slept = []
    attempts = {"n": 0}

    def func():
        attempts["n"] += 1
        raise _Other("fatal")

    with pytest.raises(_Other, match="fatal"):
        call_with_retry(
            func,
            retry_on=(_Transient,),
            max_attempts=3,
            sleep=lambda s: slept.append(s),
        )

    assert attempts["n"] == 1
    assert slept == []


def test_empty_retry_on_runs_exactly_once():
    """No transient types classified -> single-shot (today's behavior)."""
    attempts = {"n": 0}

    def func():
        attempts["n"] += 1
        raise _Transient("boom")

    with pytest.raises(_Transient):
        call_with_retry(func, retry_on=(), sleep=lambda s: None)

    assert attempts["n"] == 1


def test_max_attempts_bound_is_configurable():
    """The max_attempts bound is explicit and honored."""
    attempts = {"n": 0}

    def func():
        attempts["n"] += 1
        raise _Transient("boom")

    with pytest.raises(_Transient):
        call_with_retry(func, retry_on=(_Transient,), max_attempts=5, sleep=lambda s: None)

    assert attempts["n"] == 5


def test_requests_transient_exceptions_are_connection_and_timeout():
    """Pin the transient set used for the minio GET wrap."""
    assert requests.exceptions.ConnectionError in REQUESTS_TRANSIENT_EXCEPTIONS
    assert requests.exceptions.Timeout in REQUESTS_TRANSIENT_EXCEPTIONS
    # HTTPError (non-2xx status) is NOT transient -- must not be retried.
    assert requests.exceptions.HTTPError not in REQUESTS_TRANSIENT_EXCEPTIONS


# ===========================================================================
# B. ClickHouse read/write guard
# ===========================================================================

_READ_QUERIES = [
    "SELECT 1",
    "select count() from t",
    "   \n  SELECT * FROM t",
    "-- a leading comment\nSELECT 1",
    "# hash comment\nSELECT 1",
    "/* block\n comment */ SELECT 1",
    "-- c1\n  -- c2\n /* c3 */ SELECT 1",
    "SHOW TABLES",
    "DESCRIBE TABLE t",
    "DESC t",
    "EXISTS TABLE t",
    "WITH x AS (SELECT 1) SELECT * FROM x",
]

_WRITE_OR_UNKNOWN_QUERIES = [
    "INSERT INTO t VALUES (1)",
    "insert into t select * from s",
    "CREATE TABLE t (a Int)",
    "ALTER TABLE t ADD COLUMN b Int",
    "DROP TABLE t",
    "TRUNCATE TABLE t",
    "RENAME TABLE a TO b",
    "OPTIMIZE TABLE t FINAL",
    "ATTACH TABLE t",
    "DETACH TABLE t",
    "DELETE FROM t WHERE a = 1",
    "ALTER TABLE t UPDATE a = 1 WHERE b = 2",
    "SET max_threads = 4",
    "SYSTEM FLUSH LOGS",
    # WITH that actually feeds a write must NOT be retried.
    "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
    "-- sneaky\n/* c */ INSERT INTO t VALUES (1)",
    "",
    "   ",
    "gibberish not sql",
]


@pytest.mark.parametrize("query", _READ_QUERIES)
def test_guard_recognizes_read_queries(query):
    assert is_retryable_read_query(query) is True


@pytest.mark.parametrize("query", _WRITE_OR_UNKNOWN_QUERIES)
def test_guard_rejects_writes_and_unknown(query):
    assert is_retryable_read_query(query) is False


def test_guard_rejects_non_string():
    assert is_retryable_read_query(None) is False
    assert is_retryable_read_query(123) is False


# ===========================================================================
# C. Integration -- minio_client.download_and_store_file (GET wrapped)
# ===========================================================================


class _FakeResponse:
    def __init__(self):
        self.headers = {}
        self.raw = types.SimpleNamespace(decode_content=False)
        self.closed = False

    def raise_for_status(self):
        return None

    def close(self):
        self.closed = True


class _RecordingMinioClient:
    """Minimal MinIO client double: records put_object calls."""

    def __init__(self):
        self.put_object_calls = 0

    def bucket_exists(self, bucket):
        return True

    def make_bucket(self, bucket):  # pragma: no cover - not hit (bucket exists)
        pass

    def put_object(self, *args, **kwargs):
        self.put_object_calls += 1


@pytest.fixture()
def minio_client(monkeypatch):
    """Instantiate a real MinIOClient with minio stubbed and a recording client."""
    if "minio" not in sys.modules:
        minio_module = types.ModuleType("minio")

        class _FakeMinio:
            def __init__(self, *args, **kwargs):
                pass

            def bucket_exists(self, bucket):
                return True

        minio_module.Minio = _FakeMinio
        minio_error_module = types.ModuleType("minio.error")
        minio_error_module.S3Error = type("S3Error", (Exception,), {})
        monkeypatch.setitem(sys.modules, "minio", minio_module)
        monkeypatch.setitem(sys.modules, "minio.error", minio_error_module)

    from cs_data_pipeline.utils.minio_client import MinIOClient
    from cs_platform_common.lake_access import LakeSettings

    settings = LakeSettings.from_environment(
        {
            "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
            "OVH_S3_ACCESS_KEY_ID": "a",
            "OVH_S3_SECRET_ACCESS_KEY": "b",
            "OVH_S3_BUCKET": "lake-test-bucket",
            "OVH_S3_REGION": "waw",
        }
    )
    client = MinIOClient(settings=settings, bucket="bkt")
    recording = _RecordingMinioClient()
    client.client = recording  # swap in the recorder for put_object/bucket_exists
    return client, recording


def test_minio_get_retries_transient_then_succeeds(minio_client, monkeypatch):
    """AC1 + AC3a: transient ConnectionError on the GET is retried; upload runs once."""
    client, recording = minio_client
    import cs_data_pipeline.utils.minio_client as mc

    slept = []
    monkeypatch.setattr(retry_mod.time, "sleep", lambda s: slept.append(s))

    calls = {"n": 0}

    def fake_get(url, **kwargs):
        calls["n"] += 1
        if calls["n"] < 3:
            raise requests.exceptions.ConnectionError("transient")
        return _FakeResponse()

    monkeypatch.setattr(mc.requests, "get", fake_get)

    result = client.download_and_store_file("http://x/f.zip", "demos/f.zip")

    assert result == "s3://bkt/demos/f.zip"
    assert calls["n"] == 3  # GET retried until success
    assert recording.put_object_calls == 1  # upload happened exactly once
    assert len(slept) == 2  # backoff between the 3 GET attempts


def test_minio_get_first_try_success_no_retry(minio_client, monkeypatch):
    """AC4: first-try GET success -> single GET, no sleep, single upload."""
    client, recording = minio_client
    import cs_data_pipeline.utils.minio_client as mc

    slept = []
    monkeypatch.setattr(retry_mod.time, "sleep", lambda s: slept.append(s))

    calls = {"n": 0}

    def fake_get(url, **kwargs):
        calls["n"] += 1
        return _FakeResponse()

    monkeypatch.setattr(mc.requests, "get", fake_get)

    result = client.download_and_store_file("http://x/f.zip", "demos/f.zip")

    assert result == "s3://bkt/demos/f.zip"
    assert calls["n"] == 1
    assert slept == []
    assert recording.put_object_calls == 1


def test_minio_get_exhausted_raises_and_skips_upload(minio_client, monkeypatch):
    """AC3b: GET never recovers -> ConnectionError propagates, no upload."""
    client, recording = minio_client
    import cs_data_pipeline.utils.minio_client as mc

    monkeypatch.setattr(retry_mod.time, "sleep", lambda s: None)

    calls = {"n": 0}

    def fake_get(url, **kwargs):
        calls["n"] += 1
        raise requests.exceptions.ConnectionError("always down")

    monkeypatch.setattr(mc.requests, "get", fake_get)

    with pytest.raises(requests.exceptions.ConnectionError):
        client.download_and_store_file("http://x/f.zip", "demos/f.zip")

    assert calls["n"] == 3  # bounded to max_attempts
    assert recording.put_object_calls == 0  # write never happened


# ===========================================================================
# C. Integration -- clickhouse_client.execute (READ retried, WRITE run once)
# ===========================================================================


class _FakeCHError(Exception):
    """Stands in for clickhouse_connect OperationalError (transient)."""


class _FakeCHClient:
    def __init__(self, outcomes):
        self._outcomes = list(outcomes)
        self.query_calls = []

    def query(self, query, parameters=None):
        idx = len(self.query_calls)
        self.query_calls.append((query, parameters))
        outcome = self._outcomes[idx] if idx < len(self._outcomes) else self._outcomes[-1]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


@pytest.fixture()
def clickhouse_client_factory(monkeypatch):
    """Build a ClickHouseClient with clickhouse_connect stubbed (incl. exceptions).

    The stub exposes ``clickhouse_connect.driver.exceptions.OperationalError`` so
    the production ``_clickhouse_transient_exceptions()`` resolver classifies it
    as transient at call time.
    """
    ch = types.ModuleType("clickhouse_connect")
    ch.get_client = lambda **kwargs: None
    driver = types.ModuleType("clickhouse_connect.driver")
    driver.Client = object
    exceptions = types.ModuleType("clickhouse_connect.driver.exceptions")
    exceptions.OperationalError = _FakeCHError
    driver.exceptions = exceptions
    ch.driver = driver
    monkeypatch.setitem(sys.modules, "clickhouse_connect", ch)
    monkeypatch.setitem(sys.modules, "clickhouse_connect.driver", driver)
    monkeypatch.setitem(sys.modules, "clickhouse_connect.driver.exceptions", exceptions)

    # No real backoff.
    monkeypatch.setattr(retry_mod.time, "sleep", lambda s: None)

    from cs_data_pipeline.utils.clickhouse_client import ClickHouseClient

    def _make(outcomes):
        client = ClickHouseClient()
        fake = _FakeCHClient(outcomes)
        client._client = fake  # bypass connect() -> get_client
        return client, fake

    return _make


def test_clickhouse_read_execute_retries_transient_then_succeeds(clickhouse_client_factory):
    """AC1 + AC3a: a READ (SELECT) is retried on transient error then returns."""
    client, fake = clickhouse_client_factory([_FakeCHError("down"), _FakeCHError("down"), "RESULT"])

    result = client.execute("SELECT count() FROM t")

    assert result == "RESULT"
    assert len(fake.query_calls) == 3


def test_clickhouse_read_execute_exhausted_reraises(clickhouse_client_factory):
    """AC3b: a READ that never recovers re-raises the transient error, bounded."""
    client, fake = clickhouse_client_factory([_FakeCHError("down")])  # always raise

    with pytest.raises(_FakeCHError):
        client.execute("SELECT 1")

    assert len(fake.query_calls) == 3  # max_attempts


def test_clickhouse_write_execute_is_not_retried(clickhouse_client_factory):
    """AC3c (the crux): a WRITE (INSERT) is run EXACTLY ONCE -- never retried."""
    client, fake = clickhouse_client_factory([_FakeCHError("down")])  # would-be transient

    with pytest.raises(_FakeCHError):
        client.execute("INSERT INTO t VALUES (1)")

    assert len(fake.query_calls) == 1  # single-shot: no double-write


def test_clickhouse_read_execute_first_try_success_single_call(clickhouse_client_factory):
    """AC4: first-try READ success -> exactly one query call, same return."""
    client, fake = clickhouse_client_factory(["OK"])

    result = client.execute("SELECT 1")

    assert result == "OK"
    assert len(fake.query_calls) == 1
