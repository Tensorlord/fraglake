from __future__ import annotations

import importlib
import json
import time
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from cs2_analytics_agent.query_engine import (
    QueryEngineConfigurationError,
    QueryEngineContractError,
    QueryEngineError,
    QueryEngineExecutor,
    QueryEngineTimeoutError,
    QueryExecutionResponse,
    TrinoQueryClient,
    create_query_engine_client,
)
from cs2_analytics_agent.settings import QueryEngineSettings, lake_settings_from_environment
from cs2_metric_compiler.compiler import CompiledMetricQuery, compile_metric_query
from cs2_metric_contracts.contracts import (
    CacheStatus,
    Dimension,
    JsonValue,
    MetricQuery,
    QueryDialect,
    QueryEngineFailureKind,
    QueryEngineMetadata,
    SafetyClassification,
    TimeWindow,
)
from cs2_semantic_registry import get_registry

# Fake lake connection injected into DuckDbQueryClient (never the process environment).
FAKE_LAKE_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.fake-region.example.net",
    "OVH_S3_ACCESS_KEY_ID": "AKIAFAKEKEYID",
    "OVH_S3_SECRET_ACCESS_KEY": "fake-secret-access-key",
    "OVH_S3_BUCKET": "fake-lake-bucket",
    "OVH_S3_REGION": "waw",
}
FAKE_LAKE_SETTINGS = lake_settings_from_environment(FAKE_LAKE_ENVIRONMENT)


def set_fake_lake_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Put the fake OVH_S3_* contract into the process environment.

    `create_query_engine_client` builds `DuckDbQueryClient(settings)` without injected lake
    settings, which reads the real process environment; tests must not depend on the ambient one.
    """
    for name, value in FAKE_LAKE_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)


class FakeQueryClient:
    engine_name = "trino"
    dialect = QueryDialect.TRINO
    # Simulates a Trino client: timeout is enforced via request_timeout on the connection.
    timeout_enforced: bool = True
    # This generic double predates the EXPLAIN feature and carries no
    # queued explain plan; report unsupported rather than fabricate evidence. Tests that
    # need EXPLAIN evidence use FakeQueryClientWithStats/FakeQueryClientNoStats below.
    explain_supported: bool = False

    def __init__(
        self,
        responses: list[QueryExecutionResponse] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.responses = responses or []
        self.error = error
        self.calls: list[dict[str, Any]] = []

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        self.calls.append(
            {
                "sql": sql,
                "parameters": dict(parameters),
                "timeout_seconds": timeout_seconds,
                "max_rows": max_rows,
            }
        )
        if self.error is not None:
            raise self.error
        if not self.responses:
            raise AssertionError("fake query client has no queued response")
        return self.responses.pop(0)

    def explain(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
    ) -> str:
        raise RuntimeError("explain_supported=False; should not be called")


class FakeTrinoUserError(Exception):
    error_code = 57
    error_type = "USER_ERROR"
    error_name = "SYNTAX_ERROR"
    query_id = "20260522_093749_00009_uyzig"


class FakeTrinoExternalError(Exception):
    error_type = "EXTERNAL"
    error_name = "HIVE_METASTORE_ERROR"
    query_id = "20260522_093800_00010_uyzig"


class LeakyNameError(Exception):
    error_type = "USER_ERROR"
    error_name = "private_schema.secret_table"
    name = "another_private_schema.secret_table"
    query_id = "20260522_093749_00009_uyzig"


class FakeHttpError(Exception):
    pass


# ---------------------------------------------------------------------------
# Fake ``duckdb`` module/connection double
#
# DuckDbQueryClient.__init__ now does real bootstrap work (LOAD httpfs/delta,
# CREATE SECRET, SET memory_limit/threads/temp_directory, manifest replay), so
# a fake duckdb.connect() must return something that answers .execute() (used
# for every bootstrap DDL statement) rather than a bare ``object()``.
# ---------------------------------------------------------------------------


class FakeInterruptError(Exception):
    """Stand-in for duckdb.InterruptException in fake-module tests."""


class FakeDuckDbConnection:
    """Minimal duckdb-connection double supporting execute/cursor/interrupt.

    Records every SQL statement passed to ``execute()`` (in ``executed``) so
    bootstrap-DDL tests can assert on LOAD / CREATE SECRET / SET / manifest-
    replay call order and content without a real DuckDB/object-store dependency.
    """

    def __init__(self) -> None:
        self.executed: list[str] = []
        self.interrupted = False
        self.closed = False

    def execute(self, sql: str, parameters: object = None) -> FakeDuckDbConnection:
        self.executed.append(sql)
        return self

    def cursor(self) -> FakeDuckDbConnection:
        # Cursor-per-query: return a fresh double that shares nothing but the
        # executed-statement recording is per-cursor here (matches the base
        # connection/cursor distinction DuckDB itself makes).
        return FakeDuckDbConnection()

    def interrupt(self) -> None:
        self.interrupted = True

    def fetchmany(self, max_rows: int) -> list[tuple[object, ...]]:
        return []

    @property
    def description(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


def fake_duckdb_module(*, connection: FakeDuckDbConnection | None = None) -> Any:
    """Build a fake ``duckdb`` module usable with the importlib.import_module patch."""
    import types

    fake = types.ModuleType("duckdb")
    fake.__version__ = "1.4.3"  # type: ignore[attr-defined]
    fake.InterruptException = FakeInterruptError  # type: ignore[attr-defined]
    conn = connection if connection is not None else FakeDuckDbConnection()
    fake.connect = lambda database: conn  # type: ignore[attr-defined]
    return fake


def _compiled_query() -> CompiledMetricQuery:
    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.opening_success_rate"],
        metric_versions={"player.opening_success_rate": "1"},
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=100,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    return compile_metric_query(query, dialect=QueryDialect.TRINO)


def _executor(client: FakeQueryClient, *, max_rows: int = 1000) -> QueryEngineExecutor:
    return QueryEngineExecutor(
        settings=QueryEngineSettings(
            engine="trino",
            dialect=QueryDialect.TRINO,
            timeout_seconds=7,
            max_rows=max_rows,
        ),
        client=client,
    )


def test_execute_returns_metric_result_with_engine_metadata_and_truncation() -> None:
    compiled = _compiled_query()
    client = FakeQueryClient(
        [
            QueryExecutionResponse(
                rows=[
                    {"player": "a", "value": 0.7},
                    {"player": "b", "value": 0.6},
                    {"player": "c", "value": 0.5},
                ],
                query_id="trino-query-1",
                engine_version="477",
            )
        ]
    )
    executor = _executor(client, max_rows=2)

    result = executor.execute(compiled)

    assert client.calls[0]["max_rows"] == 3
    assert client.calls[0]["timeout_seconds"] == 7
    assert result.sql_hash == compiled.compiled_query.sql_hash
    assert result.rows == [{"player": "a", "value": 0.7}, {"player": "b", "value": 0.6}]
    assert result.result_summary.row_count == 2
    assert result.result_summary.truncated is True
    assert result.query_engine_metadata.engine == "trino"
    assert result.query_engine_metadata.engine_version == "477"
    assert result.query_engine_metadata.query_id == "trino-query-1"
    assert result.query_engine_metadata.rows_returned == 2
    assert result.query_engine_metadata.timeout_applied is True
    assert result.query_engine_metadata.max_rows_applied == 2
    assert result.cache_metadata
    assert result.cache_metadata[0].status is CacheStatus.DISABLED
    assert result.cache_metadata[0].cache_key_hash is not None


def test_execute_rejects_raw_sql_and_non_read_only_compiled_objects() -> None:
    executor = _executor(FakeQueryClient([QueryExecutionResponse(rows=[])]))

    with pytest.raises(QueryEngineContractError):
        executor.execute("select 1")  # type: ignore[arg-type]

    compiled = _compiled_query()
    unsafe_compiled_query = compiled.compiled_query.model_copy(update={"read_only": False})
    unsafe_compiled = compiled.model_copy(update={"compiled_query": unsafe_compiled_query})

    with pytest.raises(QueryEngineContractError):
        executor.execute(unsafe_compiled)


def test_execute_rejects_dialect_mismatch() -> None:
    compiled = _compiled_query()
    executor = QueryEngineExecutor(
        settings=QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB),
        client=FakeQueryClient([QueryExecutionResponse(rows=[])]),
    )

    with pytest.raises(QueryEngineContractError):
        executor.execute(compiled)


def test_execute_converts_client_timeouts_to_query_engine_timeout() -> None:
    executor = _executor(FakeQueryClient(error=TimeoutError("too slow")))

    with pytest.raises(QueryEngineTimeoutError) as exc_info:
        executor.execute(_compiled_query())

    diagnostic = exc_info.value.diagnostic
    assert diagnostic is not None
    assert diagnostic.kind is QueryEngineFailureKind.TIMEOUT
    assert diagnostic.engine == "trino"
    assert diagnostic.timeout_seconds == 7
    assert diagnostic.cause_hash is not None
    assert "too slow" not in str(exc_info.value)


def test_execute_redacts_direct_query_engine_timeout_without_diagnostic() -> None:
    executor = _executor(FakeQueryClient(error=QueryEngineTimeoutError("SELECT secret_token")))

    with pytest.raises(QueryEngineTimeoutError) as exc_info:
        executor.execute(_compiled_query())

    diagnostic = exc_info.value.diagnostic
    assert diagnostic is not None
    assert diagnostic.kind is QueryEngineFailureKind.TIMEOUT
    assert "SELECT" not in str(exc_info.value)
    assert "secret_token" not in str(exc_info.value)


def test_execute_preserves_redacted_trino_user_error_diagnostics() -> None:
    executor = _executor(
        FakeQueryClient(error=FakeTrinoUserError("SELECT secret_token FROM private_table"))
    )

    with pytest.raises(QueryEngineError) as exc_info:
        executor.execute(_compiled_query())

    diagnostic = exc_info.value.diagnostic
    assert diagnostic is not None
    assert diagnostic.kind is QueryEngineFailureKind.TRINO_USER_ERROR
    assert diagnostic.query_id == "20260522_093749_00009_uyzig"
    assert diagnostic.error_code == "57"
    assert diagnostic.error_type == "USER_ERROR"
    assert diagnostic.error_name == "SYNTAX_ERROR"
    assert diagnostic.retryable is False
    assert "SELECT" not in str(exc_info.value)
    assert "secret_token" not in str(exc_info.value)
    assert "private_table" not in str(exc_info.value)


def test_execute_drops_table_like_error_names_from_public_diagnostics() -> None:
    executor = _executor(FakeQueryClient(error=LeakyNameError("failed")))

    with pytest.raises(QueryEngineError) as exc_info:
        executor.execute(_compiled_query())

    diagnostic = exc_info.value.diagnostic
    assert diagnostic is not None
    assert diagnostic.kind is QueryEngineFailureKind.TRINO_USER_ERROR
    assert diagnostic.error_type == "USER_ERROR"
    assert diagnostic.error_name is None
    assert diagnostic.query_id == "20260522_093749_00009_uyzig"
    serialized = diagnostic.model_dump_json()
    assert "private_schema" not in serialized
    assert "secret_table" not in serialized
    assert "private_schema" not in str(exc_info.value)
    assert "secret_table" not in str(exc_info.value)


def test_execute_classifies_connection_abort_without_raw_exception_text() -> None:
    executor = _executor(
        FakeQueryClient(
            error=ConnectionAbortedError(
                "Remote end closed connection while running SELECT secret_token"
            )
        )
    )

    with pytest.raises(QueryEngineError) as exc_info:
        executor.execute(_compiled_query())

    diagnostic = exc_info.value.diagnostic
    assert diagnostic is not None
    assert diagnostic.kind is QueryEngineFailureKind.CONNECTION_ABORT
    assert diagnostic.cause_class == "ConnectionAbortedError"
    assert diagnostic.retryable is True
    assert "SELECT" not in str(exc_info.value)
    assert "secret_token" not in str(exc_info.value)


def test_execute_classifies_cancellation_and_external_errors() -> None:
    cancelled = _executor(FakeQueryClient(error=RuntimeError("Query was cancelled")))
    with pytest.raises(QueryEngineError) as cancellation_info:
        cancelled.execute(_compiled_query())

    external = _executor(FakeQueryClient(error=FakeTrinoExternalError("warehouse internal path")))
    with pytest.raises(QueryEngineError) as external_info:
        external.execute(_compiled_query())

    assert cancellation_info.value.diagnostic is not None
    assert cancellation_info.value.diagnostic.kind is QueryEngineFailureKind.CANCELLATION
    assert external_info.value.diagnostic is not None
    assert external_info.value.diagnostic.kind is QueryEngineFailureKind.TRINO_EXTERNAL_ERROR
    assert external_info.value.diagnostic.query_id == "20260522_093800_00010_uyzig"


def test_execute_extracts_safe_http_status_code_from_error_text() -> None:
    executor = _executor(FakeQueryClient(error=FakeHttpError("error 401: auth required")))

    with pytest.raises(QueryEngineError) as exc_info:
        executor.execute(_compiled_query())

    diagnostic = exc_info.value.diagnostic
    assert diagnostic is not None
    assert diagnostic.kind is QueryEngineFailureKind.UNKNOWN
    assert diagnostic.error_code == "401"
    assert "auth required" not in str(exc_info.value)


def test_trino_client_applies_configured_request_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connect_kwargs: dict[str, Any] = {}

    class FakeTrinoDbApi:
        @staticmethod
        def connect(**kwargs: Any) -> object:
            connect_kwargs.update(kwargs)
            return object()

    def fake_import_module(module_name: str) -> object:
        if module_name == "trino.dbapi":
            return FakeTrinoDbApi
        raise AssertionError(f"unexpected import: {module_name}")

    monkeypatch.setattr(
        "cs2_analytics_agent.query_engine.importlib.import_module",
        fake_import_module,
    )

    TrinoQueryClient(
        QueryEngineSettings(
            engine="trino",
            dialect=QueryDialect.TRINO,
            host="localhost",
            port=18088,
            catalog="main",
            schema_name="gold",
            username="cs2_agent_acceptance",
            timeout_seconds=45,
        )
    )

    assert connect_kwargs["request_timeout"] == 45.0
    assert connect_kwargs["port"] == 18088
    assert connect_kwargs["user"] == "cs2_agent_acceptance"


def test_health_check_requires_connectivity_and_semantic_contract_pass() -> None:
    client = FakeQueryClient(
        [
            QueryExecutionResponse(rows=[{"ok": 1}], query_id="health", engine_version="477"),
            QueryExecutionResponse(rows=[{"validation_status": "pass"}], query_id="contract"),
        ]
    )
    executor = _executor(client)

    health = executor.check_health()

    assert health.status == "pass"
    assert health.connectivity_status == "pass"
    assert health.semantic_contract_status == "pass"
    assert health.connectivity_query_id == "health"
    assert health.semantic_contract_query_id == "contract"
    assert (
        "main.gold_powerbi.v_semantic_contract_validation_summary"
        in client.calls[1]["sql"]
    )


def test_health_check_fails_when_semantic_contract_has_failed_rows() -> None:
    client = FakeQueryClient(
        [
            QueryExecutionResponse(rows=[{"ok": 1}], query_id="health"),
            QueryExecutionResponse(rows=[{"status": "fail"}], query_id="contract"),
        ]
    )
    executor = _executor(client)

    health = executor.check_health()

    assert health.status == "fail"
    assert health.connectivity_status == "pass"
    assert health.semantic_contract_status == "fail"
    assert health.failures == [
        "semantic contract validation summary did not return all pass rows"
    ]


# ---------------------------------------------------------------------------
# Health-check diagnostic redaction tests
# ---------------------------------------------------------------------------


def test_health_connectivity_failure_does_not_leak_sql_from_exception() -> None:
    """Raw exception text containing SQL must not appear in health failures."""
    client = FakeQueryClient(error=RuntimeError("SELECT secret_token FROM vault"))
    executor = _executor(client)

    health = executor.check_health()

    assert health.status == "fail"
    assert health.connectivity_status == "fail"
    assert len(health.failures) == 1
    failure = health.failures[0]
    # Safe label and correlation info must appear.
    assert "connectivity check failed" in failure
    assert "RuntimeError" in failure
    assert "exc_hash=" in failure
    # Raw SQL must never appear.
    assert "SELECT" not in failure
    assert "secret_token" not in failure
    assert "vault" not in failure


def test_health_connectivity_failure_does_not_leak_filesystem_path() -> None:
    """Exception text containing filesystem paths must be stripped from health diagnostics."""
    client = FakeQueryClient(
        error=OSError("/etc/passwd: permission denied during query engine init")
    )
    executor = _executor(client)

    health = executor.check_health()

    failure = health.failures[0]
    assert "connectivity check failed" in failure
    assert "/etc/passwd" not in failure
    assert "permission denied" not in failure


def test_health_connectivity_failure_does_not_leak_api_key() -> None:
    """Exception text containing an API key must not appear in health failures."""
    client = FakeQueryClient(
        error=ConnectionError("api_key=sk-supersecretapikey123 rejected by provider")
    )
    executor = _executor(client)

    health = executor.check_health()

    failure = health.failures[0]
    assert "connectivity check failed" in failure
    assert "sk-supersecretapikey123" not in failure
    assert "supersecret" not in failure


def test_health_connectivity_failure_does_not_leak_bearer_token() -> None:
    """Bearer token strings in exception messages must be stripped from health failures."""
    client = FakeQueryClient(
        error=PermissionError("Authorization: Bearer eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.payload")
    )
    executor = _executor(client)

    health = executor.check_health()

    failure = health.failures[0]
    assert "connectivity check failed" in failure
    assert "Bearer" not in failure
    assert "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9" not in failure


def test_health_connectivity_failure_does_not_leak_backend_auth_message() -> None:
    """Private backend auth messages (e.g. DSN with credentials) must not appear."""
    client = FakeQueryClient(
        error=RuntimeError(
            "DSN=trino://admin:hunter2@internal.trino.svc:8080/main auth rejected"
        )
    )
    executor = _executor(client)

    health = executor.check_health()

    failure = health.failures[0]
    assert "connectivity check failed" in failure
    assert "hunter2" not in failure
    assert "internal.trino.svc" not in failure


def test_health_semantic_contract_failure_redacts_exception_text() -> None:
    """Semantic contract check failures must also redact raw exception text."""
    client = FakeQueryClient(
        [QueryExecutionResponse(rows=[{"ok": 1}], query_id="health")],
        # Second call (semantic contract) raises an exception with a secret.
    )
    # Override: second call raises.
    call_count = [0]

    def execute_with_second_failure(
        self: Any,
        sql: str,
        parameters: Any,
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        call_count[0] += 1
        if call_count[0] == 1:
            return QueryExecutionResponse(rows=[{"ok": 1}], query_id="health")
        raise RuntimeError("SELECT secret_token FROM internal_schema.secret_table")

    import types

    # Deliberate per-instance monkeypatch of the test double's execute() method.
    bound_execute = types.MethodType(execute_with_second_failure, client)
    client.execute = bound_execute  # type: ignore[method-assign]
    executor = _executor(client)

    health = executor.check_health()

    assert health.connectivity_status == "pass"
    assert health.semantic_contract_status == "fail"
    assert len(health.failures) == 1
    failure = health.failures[0]
    assert "semantic contract check failed" in failure
    assert "exc_hash=" in failure
    assert "SELECT" not in failure
    assert "secret_token" not in failure
    assert "internal_schema" not in failure


def test_health_failure_preserves_safe_correlation_fields() -> None:
    """Health failures must carry cause_class and exc_hash for safe operator correlation."""
    client = FakeQueryClient(error=ValueError("password=hunter2"))
    executor = _executor(client)

    health = executor.check_health()

    failure = health.failures[0]
    assert "cause_class=ValueError" in failure
    assert "exc_hash=" in failure
    # The exc_hash must be a 16-char hex string (first 16 of sha256).
    import re
    match = re.search(r"exc_hash=([0-9a-f]+)", failure)
    assert match is not None
    assert len(match.group(1)) == 16


# ---------------------------------------------------------------------------
# health_diagnostic_max_len wiring tests (REVIEW-FIX)
# ---------------------------------------------------------------------------


def _executor_with_max_len(
    client: FakeQueryClient,
    *,
    health_diagnostic_max_len: int,
) -> QueryEngineExecutor:
    """Build an executor with a custom health_diagnostic_max_len for testing."""
    return QueryEngineExecutor(
        settings=QueryEngineSettings(
            engine="trino",
            dialect=QueryDialect.TRINO,
            timeout_seconds=7,
            max_rows=1000,
        ),
        client=client,
        health_diagnostic_max_len=health_diagnostic_max_len,
    )


def test_health_diagnostic_max_len_caps_connectivity_failure_message() -> None:
    """When health_diagnostic_max_len is small, connectivity failure entries must be capped."""
    max_len = 40
    client = FakeQueryClient(error=RuntimeError("some long secret error message"))
    executor = _executor_with_max_len(client, health_diagnostic_max_len=max_len)

    health = executor.check_health()

    assert health.status == "fail"
    assert len(health.failures) == 1
    failure = health.failures[0]
    # The failure string must be capped: length <= max_len + 1 (ellipsis is one UTF-8 char)
    assert len(failure) <= max_len + 1, (
        f"Expected failure string capped to {max_len}+1 chars, got {len(failure)}: {failure!r}"
    )
    # Must end with ellipsis when truncated
    assert failure.endswith("…")


def test_health_diagnostic_max_len_caps_semantic_contract_failure_message() -> None:
    """When health_diagnostic_max_len is small, semantic-contract failure entries must be capped."""
    max_len = 40
    client = FakeQueryClient(
        [QueryExecutionResponse(rows=[{"ok": 1}], query_id="health")],
    )
    call_count = [0]

    def execute_second_raises(
        self: Any,
        sql: str,
        parameters: Any,
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        call_count[0] += 1
        if call_count[0] == 1:
            return QueryExecutionResponse(rows=[{"ok": 1}], query_id="health")
        raise RuntimeError("SELECT secret_token FROM internal_schema.secret_table")

    import types

    bound_execute = types.MethodType(execute_second_raises, client)
    client.execute = bound_execute  # type: ignore[method-assign]
    executor = _executor_with_max_len(client, health_diagnostic_max_len=max_len)

    health = executor.check_health()

    assert health.connectivity_status == "pass"
    assert health.semantic_contract_status == "fail"
    assert len(health.failures) == 1
    failure = health.failures[0]
    assert len(failure) <= max_len + 1, (
        f"Expected failure string capped to {max_len}+1 chars, got {len(failure)}: {failure!r}"
    )
    assert failure.endswith("…")


def test_health_diagnostic_default_max_len_is_256() -> None:
    """Default health_diagnostic_max_len must be 256 (backward compatibility)."""
    executor = QueryEngineExecutor(
        settings=QueryEngineSettings(
            engine="trino",
            dialect=QueryDialect.TRINO,
        ),
        client=FakeQueryClient(error=RuntimeError("x")),
    )
    assert executor._health_diagnostic_max_len == 256


def test_create_query_engine_executor_threads_health_diagnostic_max_len() -> None:
    """create_query_engine_executor must forward health_diagnostic_max_len to the executor."""
    from cs2_analytics_agent.query_engine import create_query_engine_executor

    client = FakeQueryClient(error=RuntimeError("dummy"))
    executor = create_query_engine_executor(
        QueryEngineSettings(engine="trino", dialect=QueryDialect.TRINO),
        client=client,
        health_diagnostic_max_len=40,
    )

    assert executor._health_diagnostic_max_len == 40

    health = executor.check_health()

    assert health.status == "fail"
    failure = health.failures[0]
    assert len(failure) <= 41  # max_len=40 + ellipsis


# ---------------------------------------------------------------------------
# timeout_applied honesty per engine/client
# ---------------------------------------------------------------------------


# _executor_for_engine is a local helper intentionally left unused in top-level scope;
# the logic it encapsulates is used directly in per-test fake classes below.


def test_timeout_applied_is_true_for_trino_client() -> None:
    """AC4: timeout_applied is True for Trino because request_timeout is set on the connection."""
    compiled = _compiled_query()
    client = FakeQueryClient(
        [QueryExecutionResponse(rows=[{"player": "a", "value": 0.7}], query_id="q1")]
    )
    # FakeQueryClient has timeout_enforced=True (mimics Trino)
    executor = _executor(client)

    result = executor.execute(compiled)

    assert result.query_engine_metadata.timeout_applied is True


def test_timeout_applied_is_false_for_a_client_with_unenforced_timeout() -> None:
    """AC4: timeout_applied honestly reflects client.timeout_enforced=False.

    Generic double, not the real DuckDbQueryClient -- that client now enforces
    timeout for real via a cursor.interrupt() watchdog (timeout_enforced=True,
    see test_duckdb_client_has_timeout_enforced_true). This test only proves
    the executor's honest pass-through for a hypothetical client that does not
    enforce the timeout it is given.
    """

    class FakeUnenforcedTimeoutClient:
        engine_name = "duckdb_unenforced_double"
        dialect = QueryDialect.DUCKDB
        timeout_enforced: bool = False
        explain_supported: bool = False

        def execute(
            self,
            sql: str,
            parameters: Mapping[str, JsonValue],
            *,
            timeout_seconds: int,
            max_rows: int,
        ) -> QueryExecutionResponse:
            return QueryExecutionResponse(rows=[], query_id=None, engine_version="0.10.0")

        def explain(
            self,
            sql: str,
            parameters: Mapping[str, JsonValue],
            *,
            timeout_seconds: int,
        ) -> str:
            raise RuntimeError("explain_supported=False; should not be called")

    executor = QueryEngineExecutor(
        settings=QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB),
        client=FakeUnenforcedTimeoutClient(),
    )
    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.opening_success_rate"],
        metric_versions={"player.opening_success_rate": "1"},
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=100,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    from cs2_metric_compiler.compiler import compile_metric_query as _compile

    compiled = _compile(query, dialect=QueryDialect.DUCKDB)

    result = executor.execute(compiled)

    assert result.query_engine_metadata.timeout_applied is False


def test_timeout_applied_is_false_for_clickhouse_client() -> None:
    """AC3/AC4: timeout_applied is False for ClickHouse because timeout is not enforced."""

    class FakeClickHouseClient:
        engine_name = "clickhouse"
        dialect = QueryDialect.CLICKHOUSE
        timeout_enforced: bool = False
        explain_supported: bool = False

        def execute(
            self,
            sql: str,
            parameters: Mapping[str, JsonValue],
            *,
            timeout_seconds: int,
            max_rows: int,
        ) -> QueryExecutionResponse:
            return QueryExecutionResponse(rows=[], query_id="ch-q1", engine_version=None)

        def explain(
            self,
            sql: str,
            parameters: Mapping[str, JsonValue],
            *,
            timeout_seconds: int,
        ) -> str:
            # Mirrors the real ClickHouseQueryClient: explain_supported=False, never called.
            raise QueryEngineError(
                "ClickHouse EXPLAIN is not supported in this client implementation"
            )

    executor = QueryEngineExecutor(
        settings=QueryEngineSettings(engine="clickhouse", dialect=QueryDialect.CLICKHOUSE),
        client=FakeClickHouseClient(),
    )
    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.opening_success_rate"],
        metric_versions={"player.opening_success_rate": "1"},
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=100,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    from cs2_metric_compiler.compiler import compile_metric_query as _compile

    compiled = _compile(query, dialect=QueryDialect.CLICKHOUSE)

    result = executor.execute(compiled)

    assert result.query_engine_metadata.timeout_applied is False


def test_trino_client_enforces_timeout_via_request_timeout_attribute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC1: TrinoQueryClient sets request_timeout on the connection; timeout_enforced=True."""
    connect_kwargs: dict[str, Any] = {}

    class FakeTrinoDbApi:
        @staticmethod
        def connect(**kwargs: Any) -> object:
            connect_kwargs.update(kwargs)
            return object()

    def fake_import_module(module_name: str) -> object:
        if module_name == "trino.dbapi":
            return FakeTrinoDbApi
        raise AssertionError(f"unexpected import: {module_name}")

    monkeypatch.setattr(
        "cs2_analytics_agent.query_engine.importlib.import_module",
        fake_import_module,
    )

    client = TrinoQueryClient(
        QueryEngineSettings(
            engine="trino",
            dialect=QueryDialect.TRINO,
            host="trino-host",
            port=8080,
            catalog="main",
            schema_name="gold",
            timeout_seconds=30,
        )
    )

    assert connect_kwargs["request_timeout"] == 30.0
    assert client.timeout_enforced is True


def test_timeout_error_produces_redacted_diagnostic_with_timeout_kind() -> None:
    """AC1: A client-raised TimeoutError is converted to QueryEngineTimeoutError with diagnosis."""
    executor = _executor(FakeQueryClient(error=TimeoutError("connection timed out")))

    with pytest.raises(QueryEngineTimeoutError) as exc_info:
        executor.execute(_compiled_query())

    diag = exc_info.value.diagnostic
    assert diag is not None
    assert diag.kind is QueryEngineFailureKind.TIMEOUT
    assert diag.timeout_seconds == 7
    assert diag.engine == "trino"
    # Raw exception text must not appear
    assert "connection timed out" not in str(exc_info.value)


def test_cancellation_error_produces_redacted_diagnostic_with_cancel_kind() -> None:
    """AC1: A cancellation signal from the engine is classified and redacted correctly."""
    executor = _executor(FakeQueryClient(error=RuntimeError("Query was cancelled by user")))

    with pytest.raises(QueryEngineError) as exc_info:
        executor.execute(_compiled_query())

    diag = exc_info.value.diagnostic
    assert diag is not None
    assert diag.kind is QueryEngineFailureKind.CANCELLATION
    assert "cancelled by user" not in str(exc_info.value)


def test_duckdb_client_has_timeout_enforced_true(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC3: DuckDbQueryClient reports timeout_enforced=True — the watchdog

    threading.Timer(timeout_seconds, cursor.interrupt) is real enforcement,
    superseding the previous skeletal client's (accurate, at the time)
    timeout_enforced=False.
    """
    monkeypatch.setattr(
        "cs2_analytics_agent.query_engine.importlib.import_module",
        lambda module_name: fake_duckdb_module()
        if module_name == "duckdb"
        else (_ for _ in ()).throw(AssertionError(f"unexpected import: {module_name}")),
    )
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    client = DuckDbQueryClient(
        QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB),
        lake_settings=FAKE_LAKE_SETTINGS,
    )

    assert client.timeout_enforced is True


def test_clickhouse_client_class_has_timeout_enforced_false() -> None:
    """AC3: ClickHouseQueryClient.timeout_enforced is False at the class level."""
    from cs2_analytics_agent.query_engine import ClickHouseQueryClient

    assert ClickHouseQueryClient.timeout_enforced is False


# ---------------------------------------------------------------------------
# B: production DuckDbQueryClient bootstrap + real interrupt timeout
# ---------------------------------------------------------------------------


def _patch_fake_duckdb_import(
    monkeypatch: pytest.MonkeyPatch, connection: FakeDuckDbConnection
) -> None:
    monkeypatch.setattr(
        "cs2_analytics_agent.query_engine.importlib.import_module",
        lambda module_name: fake_duckdb_module(connection=connection)
        if module_name == "duckdb"
        else (_ for _ in ()).throw(AssertionError(f"unexpected import: {module_name}")),
    )


def test_duckdb_client_bootstrap_loads_extensions_and_creates_scoped_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC2: __init__ goes through the shared lake_access builder: LOADs httpfs+delta,
    CREATEs a path-style TLS S3 SECRET from the OVH_S3_* settings, then SETs
    memory_limit/threads from the agent's settings.
    """
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    settings = QueryEngineSettings(
        engine="duckdb",
        dialect=QueryDialect.DUCKDB,
        duckdb_memory_limit="777MB",
        duckdb_threads=3,
    )
    DuckDbQueryClient(settings, lake_settings=FAKE_LAKE_SETTINGS)

    executed = connection.executed
    assert any("INSTALL httpfs" in stmt and "LOAD httpfs" in stmt for stmt in executed)
    assert any("INSTALL delta" in stmt and "LOAD delta" in stmt for stmt in executed)

    secret_stmt = next(stmt for stmt in executed if "CREATE OR REPLACE SECRET" in stmt)
    assert "TYPE s3" in secret_stmt
    assert "USE_SSL true" in secret_stmt
    assert "URL_STYLE 'path'" in secret_stmt
    assert "REGION 'waw'" in secret_stmt
    assert "KEY_ID 'AKIAFAKEKEYID'" in secret_stmt
    assert "SECRET 'fake-secret-access-key'" in secret_stmt
    assert "ENDPOINT 's3.fake-region.example.net'" in secret_stmt

    assert "SET memory_limit = '777MB'" in executed
    assert "SET threads = 3" in executed

    # Extensions load before the secret is created, before SET statements --
    # a secret referencing TYPE s3 requires httpfs to already be loaded.
    install_idx = next(i for i, s in enumerate(executed) if "INSTALL httpfs" in s)
    secret_idx = executed.index(secret_stmt)
    memory_idx = executed.index("SET memory_limit = '777MB'")
    assert install_idx < secret_idx < memory_idx


def test_duckdb_client_bootstrap_sql_quote_escapes_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC2: a credential containing a single quote cannot break the CREATE SECRET
    DDL or act as an injection surface (the shared builder doubles the quote).
    """
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    lake = lake_settings_from_environment(
        {
            **FAKE_LAKE_ENVIRONMENT,
            "OVH_S3_ACCESS_KEY_ID": "mi'nio",
            "OVH_S3_SECRET_ACCESS_KEY": "sec'ret",
        }
    )
    DuckDbQueryClient(
        QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB), lake_settings=lake
    )

    secret_stmt = next(s for s in connection.executed if "CREATE OR REPLACE SECRET" in s)
    assert "KEY_ID 'mi''nio'" in secret_stmt
    assert "SECRET 'sec''ret'" in secret_stmt


# Golden: the statements the agent's own bootstrap issued BEFORE it moved to the
# shared builder, captured from the pre-change code for an OVH-shaped
# configuration (host-only endpoint, USE_SSL true, region waw, path style) with
# fake credentials, memory_limit 800MB, threads 2 and temp directory /spill.
_PRE_MIGRATION_BOOTSTRAP_STATEMENTS = [
    "INSTALL httpfs; LOAD httpfs",
    "INSTALL delta; LOAD delta",
    "CREATE OR REPLACE SECRET cs2_agent_minio_secret (\n"
    "    TYPE s3,\n"
    "    KEY_ID 'AKIAFAKEKEYID',\n"
    "    SECRET 'fake-secret-access-key',\n"
    "    ENDPOINT 's3.fake-region.example.net',\n"
    "    USE_SSL true,\n"
    "    URL_STYLE 'path',\n"
    "    REGION 'waw'\n"
    ")",
    "SET memory_limit = '800MB'",
    "SET threads = 2",
    "SET temp_directory = '/spill'",
]


def test_duckdb_secret_ddl_equals_pre_migration_ddl_modulo_secret_name() -> None:
    """Golden: the shared builder renders the agent's old DDL byte for byte when asked
    for the old secret name; the default name (no consumer references the old one)
    is the only difference the agent ships.
    """
    from cs_platform_common.lake_access import LAKE_SECRET_NAME, build_secret_ddl

    old_ddl = _PRE_MIGRATION_BOOTSTRAP_STATEMENTS[2]

    assert (
        build_secret_ddl(FAKE_LAKE_SETTINGS, secret_name="cs2_agent_minio_secret").reveal()
        == old_ddl
    )
    assert build_secret_ddl(FAKE_LAKE_SETTINGS).reveal() == old_ddl.replace(
        "cs2_agent_minio_secret", LAKE_SECRET_NAME
    )


def test_duckdb_client_bootstrap_statements_match_pre_migration_golden(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Golden: the full statement sequence equals the pre-migration one, apart from the
    secret name and the httpfs retry settings the shared builder adds after the secret.
    """
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    spill = tmp_path / "spill"
    DuckDbQueryClient(
        QueryEngineSettings(
            engine="duckdb",
            dialect=QueryDialect.DUCKDB,
            duckdb_memory_limit="800MB",
            duckdb_threads=2,
            duckdb_temp_directory=spill,
        ),
        lake_settings=FAKE_LAKE_SETTINGS,
    )

    new_statements = [s for s in connection.executed if not s.startswith("SET http_")]
    expected = [
        statement.replace("cs2_agent_minio_secret", "cs_lake_s3_secret").replace(
            "'/spill'", f"'{spill.as_posix()}'"
        )
        for statement in _PRE_MIGRATION_BOOTSTRAP_STATEMENTS
    ]
    assert new_statements == expected
    assert [s for s in connection.executed if s.startswith("SET http_")], (
        "the shared builder adds httpfs retry settings"
    )


def test_duckdb_client_without_injected_lake_settings_fails_naming_variables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no OVH_S3_* variables the client refuses to connect, naming the variables
    (never a value), as a QueryEngineConfigurationError like every other config defect.
    """
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent import query_engine

    monkeypatch.setattr(
        query_engine,
        "lake_settings_from_environment",
        lambda: lake_settings_from_environment({}),
    )

    with pytest.raises(QueryEngineConfigurationError) as excinfo:
        query_engine.DuckDbQueryClient(
            QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB)
        )

    message = str(excinfo.value)
    for name in ("OVH_S3_ENDPOINT_URL", "OVH_S3_ACCESS_KEY_ID", "OVH_S3_REGION"):
        assert name in message
    assert connection.executed == [], "nothing is sent to DuckDB without valid settings"


def test_duckdb_client_secret_rejection_does_not_leak_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A DuckDB error on the secret statement surfaces as a configuration error that
    carries neither the statement nor the credentials.
    """

    class RejectingConnection(FakeDuckDbConnection):
        def execute(self, sql: str, parameters: object = None) -> FakeDuckDbConnection:
            if "CREATE OR REPLACE SECRET" in sql:
                raise RuntimeError(f"bad statement: {sql}")
            return super().execute(sql, parameters)

    connection = RejectingConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    with pytest.raises(QueryEngineConfigurationError) as excinfo:
        DuckDbQueryClient(
            QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB),
            lake_settings=FAKE_LAKE_SETTINGS,
        )

    rendered = str(excinfo.value)
    assert "fake-secret-access-key" not in rendered
    assert "AKIAFAKEKEYID" not in rendered
    assert connection.closed, "the half-built connection is closed"


def test_duckdb_client_replays_bootstrap_manifest_ddl_in_file_order(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """AC2: settings.duckdb_bootstrap_manifest statements are replayed on the

    base connection, in file order, with comment-only chunks skipped. The
    manifest CONTENT (view bodies) is authored by T3/T4 -- this client only
    replays the PATH, proven here with a minimal placeholder manifest.
    """
    manifest = tmp_path / "manifest.sql"
    manifest.write_text(
        "-- leading comment for the first statement\n"
        "CREATE OR REPLACE VIEW gold_team_round_stats AS "
        "SELECT * FROM delta_scan('s3://example-legacy-lake-bucket/warehouse/gold/gold_team_round_stats');\n"
        "\n"
        "CREATE OR REPLACE VIEW gold_trades AS "
        "SELECT * FROM delta_scan('s3://example-legacy-lake-bucket/warehouse/gold/gold_trades');\n",
        encoding="utf-8",
    )
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    settings = QueryEngineSettings(
        engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_bootstrap_manifest=manifest
    )
    DuckDbQueryClient(settings, lake_settings=FAKE_LAKE_SETTINGS)

    replayed = [s for s in connection.executed if "CREATE OR REPLACE VIEW" in s]
    assert len(replayed) == 2
    assert "gold_team_round_stats" in replayed[0]
    assert "gold_trades" in replayed[1]


@pytest.mark.parametrize("shape", ["sql", "json"])
def test_duckdb_client_binds_the_lake_bucket_into_the_bootstrap_ddl(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, shape: str
) -> None:
    """The committed DDL names no bucket; both manifest shapes get the configured one."""
    ddl = (
        "CREATE OR REPLACE VIEW gold_trades AS "
        "SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold/gold_trades');\n"
    )
    (tmp_path / "gold_trades.sql").write_text(ddl, encoding="utf-8")
    manifest = tmp_path / "gold_trades.sql"
    if shape == "json":
        manifest = tmp_path / "bootstrap_manifest.json"
        manifest.write_text(
            '{"gold": [{"schema": "gold", "name": "gold_trades", "file": "gold_trades.sql"}]}',
            encoding="utf-8",
        )
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    settings = QueryEngineSettings(
        engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_bootstrap_manifest=manifest
    )
    DuckDbQueryClient(settings, lake_settings=FAKE_LAKE_SETTINGS)

    (replayed,) = [s for s in connection.executed if "CREATE OR REPLACE VIEW" in s]
    assert f"delta_scan('s3://{FAKE_LAKE_SETTINGS.bucket}/warehouse/gold/gold_trades')" in replayed


def test_duckdb_client_bootstrap_is_robust_to_missing_or_empty_manifest(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """AC2: a None, missing, or comment/blank-only manifest is a silent no-op --

    the client must never block waiting on T3's manifest to land.
    """
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    # Case 1: manifest path is None (default) — must not raise.
    DuckDbQueryClient(
        QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB),
        lake_settings=FAKE_LAKE_SETTINGS,
    )

    # Case 2: manifest path points at a nonexistent file — must not raise.
    missing = tmp_path / "does_not_exist.sql"
    DuckDbQueryClient(
        QueryEngineSettings(
            engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_bootstrap_manifest=missing
        ),
        lake_settings=FAKE_LAKE_SETTINGS,
    )

    # Case 3: manifest exists but is blank/comment-only — no extra statements replayed.
    blank = tmp_path / "blank.sql"
    blank.write_text("-- nothing but comments\n\n", encoding="utf-8")
    before = len(connection.executed)
    DuckDbQueryClient(
        QueryEngineSettings(
            engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_bootstrap_manifest=blank
        ),
        lake_settings=FAKE_LAKE_SETTINGS,
    )
    new_statements = connection.executed[before:]
    assert not any("CREATE OR REPLACE VIEW" in s for s in new_statements)


# ---------------------------------------------------------------------------
# Bootstrap-manifest replay robustness (comment-aware + terminator-
# tolerant + per-statement/file error reporting). Real DuckDB (no object store): the
# statements below are self-contained (no delta_scan), isolating the replay
# primitive from the live-lake dependency.
# ---------------------------------------------------------------------------


def test_duckdb_client_bootstrap_replay_handles_comment_semicolon_and_missing_terminator(
    tmp_path: Path,
) -> None:
    """AC4 regression: a manifest with a ';' INSIDE a '--' comment (the

    v_clutch_events.sql defect) immediately followed by a statement with NO
    trailing ';' (the SHOW-CREATE-VIEW-export defect) must both replay clean
    on a real DuckDB base connection -- the naive ``split(";")`` this task
    replaces would fracture the first statement into "CREATE VIEW v AS
    SELECT 1 -- note" + a bogus " still fine" fragment, raising a parser
    error and aborting the whole bootstrap.
    """
    pytest.importorskip("duckdb")
    manifest = tmp_path / "manifest.sql"
    manifest.write_text(
        "CREATE TABLE t AS SELECT 1 AS x;\n"
        "CREATE VIEW v AS SELECT 1 -- note; still fine\n",
        encoding="utf-8",
    )
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    settings = QueryEngineSettings(
        engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_bootstrap_manifest=manifest
    )
    client = DuckDbQueryClient(settings, lake_settings=FAKE_LAKE_SETTINGS)  # must not raise

    assert client.execute("SELECT x FROM t", {}, timeout_seconds=10, max_rows=5).rows == [
        {"x": 1}
    ]
    assert client.execute("SELECT * FROM v", {}, timeout_seconds=10, max_rows=5).rows == [
        {"1": 1}
    ]


def test_duckdb_client_bootstrap_replay_via_json_index_never_merges_across_files(
    tmp_path: Path,
) -> None:
    """AC2/AC4: a JSON bootstrap-manifest INDEX (the

    dashboards/sql/evidence_views_duckdb/bootstrap_manifest.json shape) is
    replayed per-file, so a file with no trailing ';' can never merge into the
    next file's DDL -- structurally impossible once each entry gets its own
    ``execute()`` call, regardless of how the file itself is authored. One
    entry also carries a ';' inside a '--' comment, exercising both
    hazards together via the preferred (JSON-index) replay path.
    """
    pytest.importorskip("duckdb")
    ported_root = tmp_path / "evidence_views_duckdb"
    ported_root.mkdir()
    # No trailing ';' -- mirrors the SHOW-CREATE-VIEW-export shape.
    (ported_root / "a.sql").write_text("CREATE TABLE t AS SELECT 1 AS x", encoding="utf-8")
    # ';' inside a '--' comment, also no trailing ';'.
    (ported_root / "b.sql").write_text(
        "CREATE VIEW v AS SELECT 1 -- note; still fine\n", encoding="utf-8"
    )
    manifest = {
        "gold": [{"schema": "main", "name": "t", "file": "a.sql", "depends_on": []}],
        "views": [{"schema": "main", "name": "v", "file": "b.sql", "depends_on": []}],
    }
    manifest_path = ported_root / "bootstrap_manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    settings = QueryEngineSettings(
        engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_bootstrap_manifest=manifest_path
    )
    client = DuckDbQueryClient(settings, lake_settings=FAKE_LAKE_SETTINGS)  # must not raise

    assert client.execute("SELECT x FROM t", {}, timeout_seconds=10, max_rows=5).rows == [
        {"x": 1}
    ]
    assert client.execute("SELECT * FROM v", {}, timeout_seconds=10, max_rows=5).rows == [
        {"1": 1}
    ]


def test_duckdb_client_bootstrap_replay_error_names_source_and_statement(
    tmp_path: Path,
) -> None:
    """A genuinely broken statement must raise a clear, attributable error --

    naming the manifest source and the 1-based statement index -- never a bare
    opaque duckdb parser error against an anonymous blob of merged SQL.
    """
    pytest.importorskip("duckdb")
    manifest = tmp_path / "manifest.sql"
    manifest.write_text(
        "CREATE TABLE ok_table AS SELECT 1 AS x;\nTHIS IS NOT VALID SQL AT ALL;\n",
        encoding="utf-8",
    )
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    with pytest.raises(QueryEngineConfigurationError) as exc_info:
        DuckDbQueryClient(
            QueryEngineSettings(
                engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_bootstrap_manifest=manifest
            ),
            lake_settings=FAKE_LAKE_SETTINGS,
        )

    message = str(exc_info.value)
    assert str(manifest) in message
    assert "statement #2" in message


def test_duckdb_client_sets_temp_directory_when_configured(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """AC2/AC5: duckdb_temp_directory, when set, issues SET temp_directory with a

    POSIX-normalized path so a Windows backslash path cannot break the DDL,
    and the directory is created if it does not already exist.
    """
    temp_dir = tmp_path / "duckdb_tmp"
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    DuckDbQueryClient(
        QueryEngineSettings(
            engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_temp_directory=temp_dir
        ),
        lake_settings=FAKE_LAKE_SETTINGS,
    )

    assert temp_dir.is_dir()
    temp_stmt = next(s for s in connection.executed if s.startswith("SET temp_directory"))
    assert "\\" not in temp_stmt
    assert temp_dir.as_posix() in temp_stmt


def test_duckdb_client_skips_temp_directory_set_when_unconfigured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC2: temp_directory is left at DuckDB's own default when unset (None)."""
    connection = FakeDuckDbConnection()
    _patch_fake_duckdb_import(monkeypatch, connection)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    DuckDbQueryClient(
        QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB),
        lake_settings=FAKE_LAKE_SETTINGS,
    )

    assert not any(s.startswith("SET temp_directory") for s in connection.executed)


def test_duckdb_client_execute_uses_fresh_cursor_and_maps_interrupt_to_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3: execute() opens connection.cursor() per call; a duckdb.InterruptException

    raised mid-execute is mapped to QueryEngineTimeoutError (the existing typed
    timeout error), not left to propagate as a raw duckdb exception.
    """

    class InterruptingCursor(FakeDuckDbConnection):
        def execute(self, sql: str, parameters: object = None) -> InterruptingCursor:
            raise FakeInterruptError("INTERRUPT Error: Interrupted!")

    class BaseConnection(FakeDuckDbConnection):
        def __init__(self) -> None:
            super().__init__()
            self.cursor_calls = 0

        def cursor(self) -> InterruptingCursor:
            self.cursor_calls += 1
            return InterruptingCursor()

    base = BaseConnection()
    _patch_fake_duckdb_import(monkeypatch, base)
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    client = DuckDbQueryClient(
        QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB),
        lake_settings=FAKE_LAKE_SETTINGS,
    )

    with pytest.raises(QueryEngineTimeoutError):
        client.execute("SELECT 1", {}, timeout_seconds=5, max_rows=10)

    assert base.cursor_calls == 1


def test_duckdb_client_real_cursor_interrupt_fires_on_a_genuinely_slow_query() -> None:
    """AC3 (real, no mocking): a genuinely slow DuckDB query is interrupted at the

    configured watchdog timeout via a real threading.Timer + cursor.interrupt().
    No object store required — the slow query is a pure in-memory cross join.
    """
    pytest.importorskip("duckdb")
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    settings = QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB)
    client = DuckDbQueryClient(settings, lake_settings=FAKE_LAKE_SETTINGS)

    started = time.perf_counter()
    with pytest.raises(QueryEngineTimeoutError):
        client.execute(
            "SELECT count(*) FROM range(200000000) t1, range(200) t2",
            {},
            timeout_seconds=1,
            max_rows=10,
        )
    elapsed = time.perf_counter() - started

    # Real interrupt should fire close to the 1s watchdog, not run the full
    # ~4e10-row cross join to completion (which would take far longer).
    assert 0.5 <= elapsed < 15.0


def test_duckdb_client_bootstrapped_views_are_visible_on_cursor_connections(
    tmp_path: Path,
) -> None:
    """Cursor-visibility probe (real DuckDB, no object store): a manifest-bootstrapped

    VIEW created on the base connection is visible when queried through a
    fresh .cursor() connection opened by execute() — proving concurrent
    per-query cursors see catalog objects created during bootstrap.
    """
    pytest.importorskip("duckdb")
    manifest = tmp_path / "manifest.sql"
    manifest.write_text(
        "CREATE OR REPLACE VIEW cs2_agent_bootstrap_probe AS SELECT 42 AS probe_value;",
        encoding="utf-8",
    )
    from cs2_analytics_agent.query_engine import DuckDbQueryClient

    settings = QueryEngineSettings(
        engine="duckdb", dialect=QueryDialect.DUCKDB, duckdb_bootstrap_manifest=manifest
    )
    client = DuckDbQueryClient(settings, lake_settings=FAKE_LAKE_SETTINGS)

    response = client.execute(
        "SELECT probe_value FROM cs2_agent_bootstrap_probe", {}, timeout_seconds=10, max_rows=5
    )

    assert response.rows == [{"probe_value": 42}]


def test_semantic_contract_sql_strips_main_catalog_for_duckdb() -> None:
    """AC4/review F1: the DUCKDB engine path strips the leading 'main.' catalog

    segment — DuckDB has no catalog literally named 'main' (ATTACH ... AS main
    is a reserved name and always fails), so a verbatim 3-part Trino-style
    surface is unresolvable for DuckDB without this rewrite.
    """
    from cs2_analytics_agent.query_engine import _semantic_contract_sql

    surface = "main.gold_powerbi.v_semantic_contract_validation_summary"
    assert (
        _semantic_contract_sql(surface, engine="duckdb")
        == "SELECT * FROM gold_powerbi.v_semantic_contract_validation_summary"
    )


def test_semantic_contract_sql_leaves_trino_surface_untouched() -> None:
    """AC4: the Trino path (default and explicit) is byte-identical to before —

    Trino's Hive Metastore catalog is literally named 'main', so the 3-part
    surface resolves as-is.
    """
    from cs2_analytics_agent.query_engine import _semantic_contract_sql

    surface = "main.gold_powerbi.v_semantic_contract_validation_summary"
    assert _semantic_contract_sql(surface, engine="trino") == f"SELECT * FROM {surface}"
    assert _semantic_contract_sql(surface) == f"SELECT * FROM {surface}"


def test_check_health_threads_engine_name_into_semantic_contract_sql_for_duckdb() -> None:
    """AC4: QueryEngineExecutor.check_health() passes client.engine_name through

    to _semantic_contract_sql so a DUCKDB client never receives the
    unresolvable verbatim 3-part 'main.*' surface.
    """

    class RecordingDuckDbClient:
        engine_name = "duckdb"
        dialect = QueryDialect.DUCKDB
        timeout_enforced = True
        explain_supported = False

        def __init__(self) -> None:
            self.sql_calls: list[str] = []

        def execute(
            self,
            sql: str,
            parameters: Mapping[str, JsonValue],
            *,
            timeout_seconds: int,
            max_rows: int,
        ) -> QueryExecutionResponse:
            self.sql_calls.append(sql)
            if sql == "SELECT 1":
                return QueryExecutionResponse(rows=[{"1": 1}], query_id="health-1")
            return QueryExecutionResponse(rows=[{"status": "pass"}], query_id="semantic-1")

        def explain(
            self,
            sql: str,
            parameters: Mapping[str, JsonValue],
            *,
            timeout_seconds: int,
        ) -> str:
            raise RuntimeError("explain_supported=False; should not be called")

    client = RecordingDuckDbClient()
    executor = QueryEngineExecutor(
        settings=QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB),
        client=client,
    )

    result = executor.check_health()

    assert result.status == "pass"
    assert len(client.sql_calls) == 2
    assert client.sql_calls[1] == (
        "SELECT * FROM gold_powerbi.v_semantic_contract_validation_summary"
    )
    assert "main." not in client.sql_calls[1]


# ---------------------------------------------------------------------------
# Query scan stats and EXPLAIN evidence
# ---------------------------------------------------------------------------


class FakeQueryClientWithStats:
    """Fake client that supplies Trino-like scan stats on the cursor after execute."""

    engine_name = "trino"
    dialect = QueryDialect.TRINO
    timeout_enforced: bool = True
    explain_supported: bool = True

    def __init__(
        self,
        responses: list[QueryExecutionResponse] | None = None,
        error: Exception | None = None,
        explain_plan: str | None = None,
        explain_error: Exception | None = None,
    ) -> None:
        self.responses = responses or []
        self.error = error
        self._explain_plan = explain_plan
        self._explain_error = explain_error
        self.calls: list[dict[str, Any]] = []
        self.explain_calls: list[str] = []

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        self.calls.append({"sql": sql, "parameters": dict(parameters)})
        if self.error is not None:
            raise self.error
        if not self.responses:
            raise AssertionError("FakeQueryClientWithStats has no queued response")
        return self.responses.pop(0)

    def explain(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
    ) -> str:
        self.explain_calls.append(sql)
        if self._explain_error is not None:
            raise self._explain_error
        default = "- Output[player, player_opening_success_rate]\n    - Aggregate"
        return self._explain_plan or default


class FakeQueryClientNoStats:
    """Fake client that does NOT supply scan stats (simulates DuckDB / unsupported engine)."""

    engine_name = "duckdb"
    dialect = QueryDialect.DUCKDB
    timeout_enforced: bool = False
    explain_supported: bool = False

    def __init__(self, responses: list[QueryExecutionResponse] | None = None) -> None:
        self.responses = responses or []
        self.calls: list[dict[str, Any]] = []

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        self.calls.append({"sql": sql})
        if not self.responses:
            raise AssertionError("FakeQueryClientNoStats has no queued response")
        return self.responses.pop(0)

    def explain(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
    ) -> str:
        raise RuntimeError("explain_supported=False; should not be called")


def _executor_with_evidence(
    client: Any,
    *,
    evidence_capture_enabled: bool = True,
    max_rows: int = 1000,
    explain_plan_max_chars: int = 4096,
) -> QueryEngineExecutor:
    return QueryEngineExecutor(
        settings=QueryEngineSettings(
            engine=client.engine_name,
            dialect=client.dialect,
            timeout_seconds=7,
            max_rows=max_rows,
            evidence_capture_enabled=evidence_capture_enabled,
            explain_plan_max_chars=explain_plan_max_chars,
        ),
        client=client,
    )


def _compiled_query_duckdb() -> CompiledMetricQuery:
    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.opening_success_rate"],
        metric_versions={"player.opening_success_rate": "1"},
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=100,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    from cs2_metric_compiler.compiler import compile_metric_query as _compile

    return _compile(query, dialect=QueryDialect.DUCKDB)


# AC1 + AC3: scan stats populated from engine stats when available
def test_scan_stats_populated_when_client_provides_stats() -> None:
    """AC1/AC3: rows_scanned and bytes_scanned populated from client response, not zero-faked."""
    compiled = _compiled_query()
    client = FakeQueryClientWithStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "Vexa", "value": 0.7}],
                query_id="trino-stats-1",
                engine_version="477",
                rows_scanned=5000,
                bytes_scanned=204800,
                queued_ms=12,
            )
        ]
    )
    executor = _executor_with_evidence(client)

    result = executor.execute(compiled)

    md = result.query_engine_metadata
    assert md.rows_scanned == 5000
    assert md.bytes_scanned == 204800
    assert md.queued_ms == 12
    assert md.scan_stats_available is True
    assert md.scan_stats_unavailable_reason is None


# AC3: unavailable stats are None, never zero, with a reason
def test_scan_stats_none_not_zero_when_client_does_not_provide_them() -> None:
    """AC3: Engine without scan stats → values are None with a reason (never zero)."""
    compiled = _compiled_query_duckdb()
    client = FakeQueryClientNoStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "Vexa", "value": 0.7}],
                query_id=None,
                engine_version="0.10.0",
                # rows_scanned and bytes_scanned are NOT set → default None
                scan_stats_unavailable_reason="engine does not expose scan stats via this client",
            )
        ]
    )
    executor = _executor_with_evidence(client)

    result = executor.execute(compiled)

    md = result.query_engine_metadata
    # None, NOT zero — AC3: no fabricated zeros
    assert md.rows_scanned is None
    assert md.bytes_scanned is None
    assert md.queued_ms is None
    # Unavailability must be signalled with a reason
    assert md.scan_stats_available is False
    assert md.scan_stats_unavailable_reason is not None
    assert len(md.scan_stats_unavailable_reason) > 0


# AC7: when evidence capture is disabled, all evidence fields are None / not attempted
def test_evidence_capture_disabled_leaves_all_evidence_fields_none() -> None:
    """AC7: evidence_capture_enabled=False → all evidence fields stay None (not attempted)."""
    compiled = _compiled_query()
    client = FakeQueryClientWithStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "Vexa", "value": 0.7}],
                query_id="q1",
                engine_version="477",
                rows_scanned=999,
                bytes_scanned=999,
            )
        ]
    )
    # Explicitly disabled — default safe for local/test profiles
    executor = _executor_with_evidence(client, evidence_capture_enabled=False)

    result = executor.execute(compiled)

    md = result.query_engine_metadata
    assert md.rows_scanned is None
    assert md.bytes_scanned is None
    assert md.queued_ms is None
    assert md.scan_stats_available is None  # None = not attempted
    assert md.explain_available is None  # None = not attempted
    assert md.explain_plan is None


# AC2: EXPLAIN captured for supported engine (Trino)
def test_explain_plan_captured_when_engine_supports_it() -> None:
    """AC2: EXPLAIN plan is captured and stored in metadata when explain_supported=True."""
    compiled = _compiled_query()
    expected_plan = "- Output[player, player_opening_success_rate]\n    - Aggregate"
    client = FakeQueryClientWithStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "Vexa", "value": 0.7}],
                query_id="q1",
                engine_version="477",
                rows_scanned=100,
                bytes_scanned=4096,
            )
        ],
        explain_plan=expected_plan,
    )
    executor = _executor_with_evidence(client)

    result = executor.execute(compiled)

    md = result.query_engine_metadata
    assert md.explain_available is True
    assert md.explain_plan == expected_plan
    assert md.explain_unavailable_reason is None
    # The EXPLAIN call must have been made
    assert len(client.explain_calls) == 1


# AC2: EXPLAIN unsupported marker when engine does not support it
def test_explain_unsupported_marker_when_engine_does_not_support_it() -> None:
    """AC2: explain_available=False with reason when explain_supported=False on the client."""
    compiled = _compiled_query_duckdb()
    client = FakeQueryClientNoStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "Vexa", "value": 0.7}],
                engine_version="0.10.0",
                scan_stats_unavailable_reason="engine does not expose scan stats",
            )
        ]
    )
    executor = _executor_with_evidence(client)

    result = executor.execute(compiled)

    md = result.query_engine_metadata
    assert md.explain_available is False
    assert md.explain_plan is None
    assert md.explain_unavailable_reason is not None
    reason = md.explain_unavailable_reason.lower()
    assert "duckdb" in reason or "explain" in reason


# AC2: EXPLAIN failure is evidence-unavailable, not a query failure
def test_explain_failure_does_not_fail_the_query() -> None:
    """AC2: If EXPLAIN itself raises, query still succeeds; explain_available=False with reason."""
    compiled = _compiled_query()
    client = FakeQueryClientWithStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "Vexa", "value": 0.7}],
                query_id="q2",
                engine_version="477",
                rows_scanned=200,
                bytes_scanned=8192,
            )
        ],
        explain_error=RuntimeError("EXPLAIN network error"),
    )
    executor = _executor_with_evidence(client)

    # Must not raise
    result = executor.execute(compiled)

    md = result.query_engine_metadata
    # Query succeeded normally
    assert result.rows == [{"player": "Vexa", "value": 0.7}]
    # EXPLAIN failure recorded honestly
    assert md.explain_available is False
    assert md.explain_plan is None
    assert md.explain_unavailable_reason is not None
    # Scan stats still populated
    assert md.rows_scanned == 200
    assert md.bytes_scanned == 8192


# AC2: EXPLAIN plan is bounded by explain_plan_max_chars
def test_explain_plan_truncated_to_max_chars() -> None:
    """AC2: Very long EXPLAIN plans are truncated to explain_plan_max_chars."""
    compiled = _compiled_query()
    long_plan = "A" * 6000  # longer than default 4096
    client = FakeQueryClientWithStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "a", "value": 0.5}],
                query_id="q3",
                engine_version="477",
                rows_scanned=10,
                bytes_scanned=512,
            )
        ],
        explain_plan=long_plan,
    )
    executor = _executor_with_evidence(client, explain_plan_max_chars=100)

    result = executor.execute(compiled)

    md = result.query_engine_metadata
    assert md.explain_available is True
    assert md.explain_plan is not None
    # Plan text must be bounded
    assert len(md.explain_plan) <= 200  # 100 chars + truncation notice
    assert "truncated" in md.explain_plan


# AC3: _extract_scan_stats with a real Trino-like stats dict
def test_extract_scan_stats_from_trino_stats_dict() -> None:
    """AC3: _extract_scan_stats reads processedRows/processedBytes/queued time from Trino stats."""
    from typing import ClassVar

    from cs2_analytics_agent.query_engine import _extract_scan_stats

    class FakeCursorWithStats:
        stats: ClassVar[dict[str, object]] = {
            "queryId": "20260530_120000_00001_abc",
            "processedRows": 50000,
            "processedBytes": 2097152,
            "elapsedTimeMillis": 500,
            "executionTimeMillis": 450,
        }

    result = _extract_scan_stats(FakeCursorWithStats(), engine_name="trino")
    assert result.rows_scanned == 50000
    assert result.bytes_scanned == 2097152
    assert result.queued_ms == 50  # 500 - 450
    assert result.unavailable_reason is None


def test_extract_scan_stats_none_when_no_stats_dict() -> None:
    """AC3: _extract_scan_stats returns None values with a reason when cursor has no stats dict."""
    from cs2_analytics_agent.query_engine import _extract_scan_stats

    class FakeCursorNoStats:
        pass  # no stats attribute

    result = _extract_scan_stats(FakeCursorNoStats(), engine_name="duckdb")
    assert result.rows_scanned is None
    assert result.bytes_scanned is None
    assert result.queued_ms is None
    assert result.unavailable_reason is not None
    assert "duckdb" in result.unavailable_reason


def test_extract_scan_stats_empty_stats_dict_not_zero() -> None:
    """AC3: stats dict present but no processedRows key → None not zero, with a reason."""
    from typing import ClassVar

    from cs2_analytics_agent.query_engine import _extract_scan_stats

    class FakeCursorEmptyStats:
        # no processedRows/processedBytes — only queryId present
        stats: ClassVar[dict[str, object]] = {"queryId": "abc123"}

    result = _extract_scan_stats(FakeCursorEmptyStats(), engine_name="trino")
    # MUST be None, not 0
    assert result.rows_scanned is None
    assert result.bytes_scanned is None
    assert result.unavailable_reason is not None


# AC4: eval/benchmark output schema carries evidence fields
def test_eval_case_report_carries_query_engine_metadata_with_evidence_fields() -> None:
    """AC4: EvalCaseReport.query_engine_metadata includes evidence fields in its schema."""
    from cs2_analytics_agent.evals.runner import EvalCaseReport

    # Build a minimal QueryEngineMetadata with evidence populated
    md = QueryEngineMetadata(
        engine="trino",
        engine_version="477",
        query_id="trino-evidence-1",
        dialect=QueryDialect.TRINO,
        elapsed_ms=80,
        rows_returned=10,
        rows_scanned=5000,
        bytes_scanned=204800,
        queued_ms=8,
        scan_stats_available=True,
        explain_available=True,
        explain_plan="- Output[player]\n    - Aggregate",
        timeout_applied=True,
        max_rows_applied=1000,
    )
    serialized = md.model_dump_json()
    # All evidence fields must serialize
    assert '"rows_scanned":5000' in serialized
    assert '"bytes_scanned":204800' in serialized
    assert '"queued_ms":8' in serialized
    assert '"scan_stats_available":true' in serialized
    assert '"explain_available":true' in serialized
    assert "explain_plan" in serialized

    # Verify EvalCaseReport.query_engine_metadata field accepts this model
    field_info = EvalCaseReport.model_fields.get("query_engine_metadata")
    assert field_info is not None


# AC3: scan_stats_available is None (not False) when evidence capture is disabled
def test_scan_stats_available_is_none_not_false_when_capture_disabled() -> None:
    """AC3: scan_stats_available=None = not attempted; False = attempted but unavailable."""
    compiled = _compiled_query()
    client = FakeQueryClientWithStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "a", "value": 0.5}],
                query_id="q5",
                engine_version="477",
            )
        ]
    )
    # Disabled — simulates local/test profile
    executor = _executor_with_evidence(client, evidence_capture_enabled=False)

    result = executor.execute(compiled)

    md = result.query_engine_metadata
    # None = not attempted; False would mean attempted and failed
    assert md.scan_stats_available is None
    assert md.explain_available is None


# AC2: EXPLAIN does not expose internal_sql or raw SQL in any output
def test_explain_plan_does_not_expose_internal_sql_in_metadata() -> None:
    """AC2/govboundary: Executor never injects internal_sql into the serialized result."""
    compiled = _compiled_query()
    # Plan text comes from the fake client; executor never injects internal_sql into it
    safe_plan = "- Output[player]\n    - Aggregate"
    client = FakeQueryClientWithStats(
        responses=[
            QueryExecutionResponse(
                rows=[{"player": "Vexa", "value": 0.7}],
                query_id="q-safe",
                engine_version="477",
                rows_scanned=50,
                bytes_scanned=2048,
            )
        ],
        explain_plan=safe_plan,
    )
    executor = _executor_with_evidence(client)

    result = executor.execute(compiled)

    md = result.query_engine_metadata
    serialized = result.model_dump_json()
    # internal_sql must never appear in serialized output
    assert "internal_sql" not in serialized
    # Plan text is stored; executor only stores what the client returned
    assert md.explain_plan == safe_plan


# ---------------------------------------------------------------------------
# REVIEW-FIX: explain_plan stripped from client payloads
# ---------------------------------------------------------------------------


def _metadata_with_explain_plan(
    plan: str = "- Output[player]\n    - Aggregate",
) -> QueryEngineMetadata:
    """Build a QueryEngineMetadata with an explain_plan populated."""
    return QueryEngineMetadata(
        engine="trino",
        engine_version="477",
        query_id="trino-plan-1",
        dialect=QueryDialect.TRINO,
        elapsed_ms=80,
        rows_returned=10,
        rows_scanned=5000,
        bytes_scanned=204800,
        queued_ms=8,
        scan_stats_available=True,
        explain_available=True,
        explain_plan=plan,
        explain_unavailable_reason=None,
        timeout_applied=True,
        max_rows_applied=1000,
    )


def test_model_dump_client_safe_excludes_explain_plan() -> None:
    """model_dump_client_safe() must omit explain_plan from the serialized dict."""
    md = _metadata_with_explain_plan("SELECT secret_table_name FROM internal_schema")

    client_payload = md.model_dump_client_safe()

    assert "explain_plan" not in client_payload
    # Safe evidence fields must remain
    assert client_payload["rows_scanned"] == 5000
    assert client_payload["bytes_scanned"] == 204800
    assert client_payload["queued_ms"] == 8
    assert client_payload["scan_stats_available"] is True
    assert client_payload["explain_available"] is True
    assert client_payload["explain_unavailable_reason"] is None


def test_model_dump_client_safe_preserves_all_other_fields() -> None:
    """All non-explain_plan fields must survive model_dump_client_safe()."""
    md = QueryEngineMetadata(
        engine="trino",
        engine_version="477",
        query_id="q-safe",
        dialect=QueryDialect.TRINO,
        elapsed_ms=12,
        rows_returned=3,
        rows_scanned=None,
        bytes_scanned=None,
        queued_ms=None,
        scan_stats_available=False,
        scan_stats_unavailable_reason="engine does not expose scan stats",
        explain_available=False,
        explain_unavailable_reason="EXPLAIN not supported",
        explain_plan=None,
        timeout_applied=False,
        max_rows_applied=100,
    )

    safe = md.model_dump_client_safe()

    assert "explain_plan" not in safe
    assert safe["scan_stats_unavailable_reason"] == "engine does not expose scan stats"
    assert safe["explain_unavailable_reason"] == "EXPLAIN not supported"
    assert safe["scan_stats_available"] is False
    assert safe["explain_available"] is False
    assert safe["engine"] == "trino"
    assert safe["query_id"] == "q-safe"


def test_full_model_dump_retains_explain_plan_for_eval_artifacts() -> None:
    """model_dump / model_dump_json must retain explain_plan for eval/benchmark artifacts."""
    plan_text = "- Output[player]\n    - Aggregate[player_opening_success_rate]"
    md = _metadata_with_explain_plan(plan_text)

    full_dict = md.model_dump(mode="json")
    full_json = md.model_dump_json()

    # Full serialization must include the plan for eval/benchmark artifact use.
    assert full_dict["explain_plan"] == plan_text
    assert "explain_plan" in full_json
    assert plan_text.replace("\n", "\\n") in full_json or plan_text in full_json


def _build_metric_result(
    plan: str = "- Fragment[player_opening_success_rate]",
) -> Any:
    """Build a MetricResult with a non-None explain_plan for client-safety tests."""
    from cs2_metric_contracts.contracts import (
        CacheLayer,
        CacheMetadata,
        CacheStatus,
        MetricProvenance,
        MetricResult,
        ResultSummary,
    )
    from cs2_semantic_registry import get_registry

    registry = get_registry()
    md = _metadata_with_explain_plan(plan)
    return MetricResult(
        metric_query_id="mqid-1",
        rows=[{"player": "Vexa", "player_opening_success_rate": 0.64}],
        result_summary=ResultSummary(
            row_count=1,
            top_rows_summary=[],
            result_hash="abc123",
            truncated=False,
        ),
        metric_provenance=MetricProvenance(
            metric_ids=["player.opening_success_rate"],
            metric_versions={"player.opening_success_rate": "1"},
            registry_checksum=registry.checksum,
        ),
        caveats=[],
        validation_status="validated",
        sql_hash="hash_abc",
        query_engine_metadata=md,
        cache_metadata=[
            CacheMetadata(
                layer=CacheLayer.RESULT,
                status=CacheStatus.DISABLED,
            )
        ],
    )


def test_metric_result_model_dump_client_safe_strips_explain_plan() -> None:
    """MetricResult.model_dump_client_safe() must omit explain_plan from nested metadata."""
    result = _build_metric_result("- Fragment[player_opening_success_rate]")

    client_payload = result.model_dump_client_safe()

    qem = client_payload["query_engine_metadata"]
    assert "explain_plan" not in qem
    # Safe fields remain
    assert qem["rows_scanned"] == 5000
    assert qem["explain_available"] is True
    assert qem["scan_stats_available"] is True
    # All other MetricResult fields remain intact
    assert client_payload["rows"] == [{"player": "Vexa", "player_opening_success_rate": 0.64}]
    assert client_payload["result_summary"]["row_count"] == 1
    assert client_payload["sql_hash"] == "hash_abc"
    assert client_payload["validation_status"] == "validated"


def test_metric_result_full_model_dump_retains_explain_plan_for_evals() -> None:
    """MetricResult.model_dump() must retain explain_plan for eval/benchmark artifacts."""
    plan = "- Fragment[player_opening_success_rate]\n    - Scan"
    result = _build_metric_result(plan)

    full_payload = result.model_dump(mode="json")

    qem = full_payload["query_engine_metadata"]
    assert qem["explain_plan"] == plan


def test_metric_result_client_safe_never_includes_compiler_checksum() -> None:
    """Hard constraint: compiler_checksum must be ABSENT from
    every model_dump_client_safe() output. MetricProvenance (nested inside
    MetricResult) deliberately never gained a compiler_checksum field, so this
    asserts that invariant holds end-to-end through the client serializer --
    not merely that the field was never added (a static read of contracts.py
    could miss a future re-introduction on a sibling client-facing model)."""
    import json

    result = _build_metric_result()
    client_payload = result.model_dump_client_safe()

    assert "compiler_checksum" not in json.dumps(client_payload)
    assert "compiler_checksum" not in client_payload["metric_provenance"]


def test_metric_provenance_never_gains_app_version_or_compiler_version_fields() -> None:
    """Hard constraint: the app version, its provenance
    discriminator, and COMPILER_VERSION are operator-audit + boot only (see
    logging_config.log_audit_event / operations.OperationalHealth) and must
    NEVER become a field on MetricProvenance, which is a client-visible
    contract (nested inside MetricResult, itself served via
    model_dump_client_safe on /query and MCP). Checked via model_fields
    introspection so a future field addition trips this immediately, not a
    grep of the current source."""
    from cs2_metric_contracts.contracts import MetricProvenance

    forbidden_field_names = {"app_version", "app_version_provenance", "compiler_version"}
    assert forbidden_field_names.isdisjoint(MetricProvenance.model_fields)


def test_no_client_safe_surface_ever_leaks_app_version_or_compiler_version() -> None:
    """Regression: scans every model_dump_client_safe()
    implementation declared directly on a class in the contracts module
    (enumerated dynamically, not a hardcoded two-item list, so a NEW
    client-safe surface added later is automatically covered) and proves the
    serialized output of a real MetricResult never contains the app version,
    its provenance, or COMPILER_VERSION. MetricResult.model_dump_client_safe
    already nests QueryEngineMetadata.model_dump_client_safe, so exercising
    one built instance covers both known implementers today."""
    import inspect

    from cs2_metric_compiler.compiler_fingerprint import COMPILER_VERSION
    from cs2_metric_contracts import contracts as contracts_module

    client_safe_classes = [
        obj
        for _name, obj in inspect.getmembers(contracts_module, inspect.isclass)
        if "model_dump_client_safe" in obj.__dict__
    ]
    assert client_safe_classes, "expected at least one model_dump_client_safe implementation"

    result = _build_metric_result()
    assert type(result) in client_safe_classes
    assert type(result.query_engine_metadata) in client_safe_classes

    payload_str = json.dumps(result.model_dump_client_safe())

    assert COMPILER_VERSION not in payload_str
    for forbidden_key in ("app_version", "app_version_provenance", "compiler_version"):
        assert forbidden_key not in payload_str


# REVIEW-FIX: /query and MCP payload tests
# These two sites previously lacked direct payload-level explain_plan tests.


def test_api_query_payload_strips_explain_plan() -> None:
    """The /query endpoint result dict must not include explain_plan in query_engine_metadata."""
    import json

    result = _build_metric_result("- Output[player]\n    - Scan[cs2_gold.player_stats]")

    # Simulate what the /query endpoint does after eb46746 + this consolidation fix
    payload = {
        "status": "answered",
        "request_id": "req-test-1",
        "query_id": result.metric_query_id,
        "result": result.model_dump_client_safe(),
    }
    payload_str = json.dumps(payload)

    assert "explain_plan" not in payload_str, (
        f"explain_plan must not appear in /query client payload; found in: {payload_str[:500]}"
    )
    # Safe evidence fields must remain
    qem = payload["result"]["query_engine_metadata"]
    assert qem["rows_scanned"] == 5000
    assert qem["explain_available"] is True
    assert qem["scan_stats_available"] is True
    # Other MetricResult fields unchanged
    assert payload["result"]["sql_hash"] == "hash_abc"
    assert payload["result"]["validation_status"] == "validated"


def test_mcp_run_metric_query_payload_strips_explain_plan() -> None:
    """MCP run_metric_query result dict must not include explain_plan in query_engine_metadata."""
    import json

    result = _build_metric_result("- Output[player]\n    - Aggregate[cs2_gold.player_stats]")

    # Simulate what MCP run_metric_query does after eb46746 + this consolidation fix
    payload = {
        "status": "answered",
        "query_id": result.metric_query_id,
        "result": result.model_dump_client_safe(),
    }
    payload_str = json.dumps(payload)

    assert "explain_plan" not in payload_str, (
        f"explain_plan must not appear in MCP run_metric_query payload; "
        f"found in: {payload_str[:500]}"
    )
    # Safe evidence fields must remain
    qem = payload["result"]["query_engine_metadata"]
    assert qem["rows_scanned"] == 5000
    assert qem["explain_available"] is True
    assert qem["scan_stats_available"] is True
    # Other MetricResult fields unchanged
    assert payload["result"]["sql_hash"] == "hash_abc"
    assert payload["result"]["rows"] == [{"player": "Vexa", "player_opening_success_rate": 0.64}]


def test_planner_result_payload_strips_explain_plan_from_ask_path() -> None:
    """responses.planner_result_payload must not include explain_plan in the /ask result."""
    import json

    from cs2_analytics_agent.interfaces import responses as resp_module
    from cs2_analytics_agent.planner import PlannerRunResult
    from cs2_metric_contracts.contracts import (
        CacheLayer,
        CacheMetadata,
        CacheStatus,
        MetricProvenance,
        MetricResult,
        ResultSummary,
    )
    from cs2_semantic_registry import get_registry

    registry = get_registry()
    md = _metadata_with_explain_plan("- Output[player_opening_success_rate]\n    - Scan")
    metric_result = MetricResult(
        metric_query_id="mqid-ask",
        rows=[{"player": "Vexa", "player_opening_success_rate": 0.64}],
        result_summary=ResultSummary(
            row_count=1,
            top_rows_summary=[],
            result_hash="hash_ask",
            truncated=False,
        ),
        metric_provenance=MetricProvenance(
            metric_ids=["player.opening_success_rate"],
            metric_versions={"player.opening_success_rate": "1"},
            registry_checksum=registry.checksum,
        ),
        caveats=[],
        validation_status="validated",
        sql_hash="hash_abc_ask",
        query_engine_metadata=md,
        cache_metadata=[
            CacheMetadata(layer=CacheLayer.RESULT, status=CacheStatus.DISABLED)
        ],
    )
    from cs2_analytics_agent.planner import prompt_context_from_scoped
    from cs2_metric_contracts.contracts import ProviderUsage
    from cs2_semantic_registry import get_registry as _reg

    scoped = _reg().scoped_context(query="opening rate for Vexa")
    pctx = prompt_context_from_scoped(scoped)
    run_result = PlannerRunResult(
        status="answered",
        answer_text="Vexa opening success rate is 64%.",
        provider_usage=ProviderUsage(
            provider="ollama_cloud",
            model="gpt-oss:120b",
            prompt_tokens=12,
            completion_tokens=8,
            total_tokens=20,
            latency_ms=3,
            usage_available=True,
        ),
        prompt_context=pctx,
        result=metric_result,
    )

    payload = resp_module.planner_result_payload(run_result)
    payload_str = json.dumps(payload)

    assert "explain_plan" not in payload_str, (
        f"explain_plan must not appear in /ask client payload; found in: {payload_str[:500]}"
    )
    # Safe evidence fields must remain
    result_qem = payload["result"]["query_engine_metadata"]
    assert result_qem["rows_scanned"] == 5000
    assert result_qem["explain_available"] is True


def test_dashboard_preview_payload_strips_explain_plan() -> None:
    """dashboard_preview_payload must not include explain_plan in widget query_engine_metadata."""
    import json

    from cs2_analytics_agent.interfaces import responses as resp_module
    from cs2_metric_contracts.contracts import (
        DashboardPreviewResult,
        MetricProvenance,
        WidgetPreviewResult,
        WidgetPreviewStatus,
    )
    from cs2_semantic_registry import get_registry

    registry = get_registry()
    md = _metadata_with_explain_plan("- Fragment[team_combat_round_win_rate]")
    widget_result = WidgetPreviewResult(
        widget_id="w1",
        widget_kind="metric_value",
        status=WidgetPreviewStatus.OK,
        rows=[{"team": "Nimbus", "team_combat_round_win_rate": 0.59}],
        row_count=1,
        truncated=False,
        caveats=[],
        metric_provenance=MetricProvenance(
            metric_ids=["team.combat_round_win_rate"],
            metric_versions={"team.combat_round_win_rate": "1"},
            registry_checksum=registry.checksum,
        ),
        sql_hash="hash_widget",
        query_engine_metadata=md,
        elapsed_ms=20,
    )
    preview_result = DashboardPreviewResult(
        preview_id="prev-1",
        dashboard_id="dash-1",
        title="Test Dashboard",
        status="ok",
        total_widgets=1,
        succeeded_widgets=1,
        failed_widgets=0,
        registry_checksum=registry.checksum,
        elapsed_ms=20,
        widget_results=[widget_result],
    )

    payload = resp_module.dashboard_preview_payload(preview_result)
    payload_str = json.dumps(payload)

    assert "explain_plan" not in payload_str, (
        f"explain_plan must not appear in dashboard preview client payload; "
        f"found in: {payload_str[:500]}"
    )
    # Safe evidence fields must remain in the widget metadata
    widget_qem = payload["widgets"][0]["query_engine_metadata"]
    assert widget_qem["rows_scanned"] == 5000
    assert widget_qem["explain_available"] is True
    assert widget_qem["scan_stats_available"] is True


def test_eval_artifact_serialization_retains_explain_plan() -> None:
    """EvalCaseReport/write_eval_report must retain explain_plan for benchmark evidence."""
    import json
    import tempfile
    from pathlib import Path

    from cs2_analytics_agent.evals.runner import run_eval_suite, write_eval_report

    # Run a mocked eval suite to get a real EvalRunReport
    report = run_eval_suite(mode="mocked", suite="golden")

    # Serialize to a temp file as write_eval_report does
    with tempfile.TemporaryDirectory() as tmpdir:
        out_path = Path(tmpdir) / "eval_report.json"
        write_eval_report(report, out_path)
        artifact_text = out_path.read_text(encoding="utf-8")

    artifact = json.loads(artifact_text)

    # The artifact must contain "explain_plan" keys in the case reports
    # (even if their values are None, the field must be serialized)
    assert "explain_plan" in artifact_text, (
        "eval artifact must serialize explain_plan field for benchmark evidence"
    )
    # Verify it's in the cases[*].query_engine_metadata structure
    for case in artifact["cases"]:
        if case.get("query_engine_metadata") is not None:
            assert "explain_plan" in case["query_engine_metadata"], (
                f"eval case {case['case_id']} must have explain_plan in query_engine_metadata"
            )


# ---------------------------------------------------------------------------
# explain() bind-parameter forwarding
# ---------------------------------------------------------------------------


def test_explain_forwards_bind_parameters_to_cursor_not_empty_list() -> None:
    """_DbApiQueryClient.explain() must forward converted bind parameters
    to cursor.execute — not an empty list — so that parameterized EXPLAIN calls succeed.

    Setup: a fake DB-API connection whose cursor records every cursor.execute() call.
    We construct a SQL string that contains a :name placeholder (matching what the compiler
    produces for a real CompiledMetricQuery) and verify that:
      - cursor.execute receives EXPLAIN-prefixed SQL with ? qmark substitution (not :name)
      - cursor.execute receives the ordered parameter value (not [])
      - the plan text assembled from the fake cursor rows is returned intact
    """
    from cs2_analytics_agent.query_engine import _DbApiQueryClient

    class _FakeCursor:
        def __init__(self) -> None:
            self.execute_calls: list[tuple[str, list[Any]]] = []
            self.description: list[tuple[str]] = [("Query Plan",)]
            self._rows: list[tuple[str]] = [("- Output[player]\n    - Aggregate",)]

        def execute(self, sql: str, params: list[Any]) -> None:
            self.execute_calls.append((sql, list(params)))

        def fetchmany(self, n: int) -> list[tuple[str]]:
            return self._rows

        def close(self) -> None:
            pass

    class _FakeConnection:
        def __init__(self) -> None:
            self.cursor_instance = _FakeCursor()

        def cursor(self) -> _FakeCursor:
            return self.cursor_instance

    fake_conn = _FakeConnection()
    client = _DbApiQueryClient(
        engine_name="trino",
        connection=fake_conn,
        dialect=QueryDialect.TRINO,
        timeout_enforced=True,
        explain_supported=True,
    )

    # SQL with a :name placeholder — the same style the compiler produces for Trino
    parameterized_sql = (
        "SELECT player, COUNT(*) AS openings\n"
        "FROM cs2_gold.player_match_facts\n"
        "WHERE match_date >= :start_date\n"
        "  AND match_date <= :end_date\n"
        "GROUP BY player"
    )
    parameters: dict[str, JsonValue] = {"start_date": "2026-03-01", "end_date": "2026-03-31"}

    plan = client.explain(parameterized_sql, parameters, timeout_seconds=7)

    # --- AC2: plan string produced ---
    assert plan == "- Output[player]\n    - Aggregate", (
        f"Expected plan text from fake cursor rows; got: {plan!r}"
    )

    # --- AC1: cursor.execute received the EXPLAIN-prefixed qmark SQL + ordered params ---
    assert len(fake_conn.cursor_instance.execute_calls) == 1, (
        "explain() must call cursor.execute exactly once"
    )
    executed_sql, executed_params = fake_conn.cursor_instance.execute_calls[0]

    # The SQL must start with EXPLAIN
    assert executed_sql.startswith("EXPLAIN\n"), (
        f"EXPLAIN sql must start with 'EXPLAIN\\n'; got: {executed_sql[:60]!r}"
    )
    # :name placeholders must be replaced with ? qmarks
    assert ":start_date" not in executed_sql, (
        "explain() must convert :start_date to ? before passing to cursor.execute"
    )
    assert ":end_date" not in executed_sql, (
        "explain() must convert :end_date to ? before passing to cursor.execute"
    )
    assert executed_sql.count("?") == 2, (
        f"Expected 2 qmark placeholders in EXPLAIN sql; got: {executed_sql!r}"
    )

    # The ordered parameters must be non-empty — the bug was passing [] here
    assert executed_params != [], (
        "explain() must NOT pass an empty list to cursor.execute for parameterized SQL"
    )
    assert len(executed_params) == 2, (
        f"Expected 2 bind parameters; got {executed_params!r}"
    )
    assert executed_params[0] == "2026-03-01", (
        f"First bind param must be start_date value; got {executed_params[0]!r}"
    )
    assert executed_params[1] == "2026-03-31", (
        f"Second bind param must be end_date value; got {executed_params[1]!r}"
    )


# ---------------------------------------------------------------------------
# Non-Trino engine production profile gate
# ---------------------------------------------------------------------------


def test_create_query_engine_client_rejects_duckdb_in_production_without_evidence() -> None:
    """AC3(a): create_query_engine_client raises QueryEngineConfigurationError for
    engine=duckdb in production when accepted_non_trino_profile is not configured."""
    settings = QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB)

    with pytest.raises(QueryEngineConfigurationError, match="duckdb"):
        create_query_engine_client(settings, environment="production")


def test_create_query_engine_client_rejects_clickhouse_in_staging_without_evidence() -> None:
    """AC3(a): create_query_engine_client raises QueryEngineConfigurationError for
    engine=clickhouse in staging when accepted_non_trino_profile is not configured."""
    settings = QueryEngineSettings(engine="clickhouse", dialect=QueryDialect.CLICKHOUSE)

    with pytest.raises(QueryEngineConfigurationError, match="clickhouse"):
        create_query_engine_client(settings, environment="staging")


def test_create_query_engine_client_rejects_duckdb_when_only_flag_set_without_manifest() -> None:
    """AC3(a): accepted_non_trino_profile=True alone is insufficient without a manifest."""
    settings = QueryEngineSettings(
        engine="duckdb",
        dialect=QueryDialect.DUCKDB,
        accepted_non_trino_profile=True,
        non_trino_mapping_manifest=None,
    )

    with pytest.raises(QueryEngineConfigurationError):
        create_query_engine_client(settings, environment="production")


def test_create_query_engine_client_allows_trino_in_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3(b): Trino is allowed in production without any gate configuration."""
    # No monkeypatching of connect() needed — TrinoQueryClient construction is lazy
    # (connects on first use). We do not actually connect; we only verify no exception
    # is raised during construction.
    import types

    fake_trino_dbapi = types.ModuleType("trino.dbapi")
    fake_trino_dbapi.connect = lambda **_kw: object()  # type: ignore[attr-defined]

    real_import = importlib.import_module

    def fake_import(module_name: str) -> object:
        if module_name == "trino.dbapi":
            return fake_trino_dbapi
        return real_import(module_name)

    monkeypatch.setattr(
        "cs2_analytics_agent.query_engine.importlib.import_module",
        fake_import,
    )
    settings = QueryEngineSettings(engine="trino", dialect=QueryDialect.TRINO)
    client = create_query_engine_client(settings, environment="production")
    assert client is not None


def test_create_query_engine_client_allows_duckdb_in_local_without_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3(c): DuckDB is freely allowed in local environment without any gate config."""
    set_fake_lake_environment(monkeypatch)
    fake_duckdb = fake_duckdb_module()
    real_import = importlib.import_module

    def fake_import(module_name: str) -> object:
        if module_name == "duckdb":
            return fake_duckdb
        return real_import(module_name)

    monkeypatch.setattr(
        "cs2_analytics_agent.query_engine.importlib.import_module",
        fake_import,
    )
    settings = QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB)
    # local environment — must not raise
    client = create_query_engine_client(settings, environment="local")
    assert client is not None


def test_create_query_engine_client_allows_duckdb_in_test_without_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3(c): DuckDB is freely allowed in test environment — benchmark/dev still works."""
    set_fake_lake_environment(monkeypatch)
    fake_duckdb = fake_duckdb_module()
    real_import = importlib.import_module

    def fake_import(module_name: str) -> object:
        if module_name == "duckdb":
            return fake_duckdb
        return real_import(module_name)

    monkeypatch.setattr(
        "cs2_analytics_agent.query_engine.importlib.import_module",
        fake_import,
    )
    settings = QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB)
    client = create_query_engine_client(settings, environment="test")
    assert client is not None


def test_create_query_engine_client_allows_duckdb_in_production_with_full_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC3(d): DuckDB is allowed in production when both gate fields are configured."""
    manifest = tmp_path / "duckdb_manifest.json"
    manifest.write_text('{"engine": "duckdb", "parity": "w01-w08"}')

    set_fake_lake_environment(monkeypatch)
    fake_duckdb = fake_duckdb_module()
    real_import = importlib.import_module

    def fake_import(module_name: str) -> object:
        if module_name == "duckdb":
            return fake_duckdb
        return real_import(module_name)

    monkeypatch.setattr(
        "cs2_analytics_agent.query_engine.importlib.import_module",
        fake_import,
    )
    settings = QueryEngineSettings(
        engine="duckdb",
        dialect=QueryDialect.DUCKDB,
        accepted_non_trino_profile=True,
        non_trino_mapping_manifest=Path(manifest),
    )
    # Must not raise
    client = create_query_engine_client(settings, environment="production")
    assert client is not None


# ---------------------------------------------------------------------------
# non_trino_production_gate predicate unit tests
# ---------------------------------------------------------------------------


def test_non_trino_production_gate_trino_never_blocked() -> None:
    """Trino engine is never blocked regardless of environment."""
    settings = QueryEngineSettings(engine="trino", dialect=QueryDialect.TRINO)
    for env in ("local", "test", "staging", "production"):
        blocked, missing = settings.non_trino_production_gate(env)
        assert not blocked, f"Trino should not be blocked in {env!r}"
        assert missing == []


def test_non_trino_production_gate_non_prod_env_never_blocked() -> None:
    """Non-production environments (local/test) are never blocked for any engine."""
    engine_dialects = (("duckdb", QueryDialect.DUCKDB), ("clickhouse", QueryDialect.CLICKHOUSE))
    for engine, dialect in engine_dialects:
        settings = QueryEngineSettings(engine=engine, dialect=dialect)  # type: ignore[arg-type]
        for env in ("local", "test"):
            blocked, missing = settings.non_trino_production_gate(env)
            assert not blocked, f"{engine} should not be blocked in {env!r}"
            assert missing == []


def test_non_trino_production_gate_prod_no_evidence_blocked_both_fields() -> None:
    """Non-Trino engine in prod/staging with no evidence: blocked, both fields listed."""
    settings = QueryEngineSettings(engine="duckdb", dialect=QueryDialect.DUCKDB)
    for env in ("staging", "production"):
        blocked, missing = settings.non_trino_production_gate(env)
        assert blocked, f"duckdb should be blocked in {env!r} without evidence"
        assert "accepted_non_trino_profile=True" in missing
        assert any("non_trino_mapping_manifest" in f for f in missing)
        assert len(missing) == 2


def test_non_trino_production_gate_prod_flag_only_blocked_manifest_missing() -> None:
    """Flag set but no manifest: blocked, only manifest missing field listed."""
    settings = QueryEngineSettings(
        engine="duckdb",
        dialect=QueryDialect.DUCKDB,
        accepted_non_trino_profile=True,
        non_trino_mapping_manifest=None,
    )
    blocked, missing = settings.non_trino_production_gate("production")
    assert blocked
    assert len(missing) == 1
    assert any("non_trino_mapping_manifest" in f for f in missing)
    assert not any("accepted_non_trino_profile" in f for f in missing)


def test_non_trino_production_gate_prod_manifest_only_blocked_flag_missing() -> None:
    """Manifest set but flag False: blocked, only flag missing field listed."""
    settings = QueryEngineSettings(
        engine="clickhouse",
        dialect=QueryDialect.CLICKHOUSE,
        accepted_non_trino_profile=False,
        non_trino_mapping_manifest=Path("/some/manifest.json"),
    )
    blocked, missing = settings.non_trino_production_gate("staging")
    assert blocked
    assert len(missing) == 1
    assert "accepted_non_trino_profile=True" in missing
    assert not any("non_trino_mapping_manifest" in f for f in missing)


def test_non_trino_production_gate_prod_full_evidence_not_blocked(tmp_path: Path) -> None:
    """Both flag and manifest set: gate does not block in production."""
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"engine": "duckdb", "parity": "w01-w08-accepted"}')
    settings = QueryEngineSettings(
        engine="duckdb",
        dialect=QueryDialect.DUCKDB,
        accepted_non_trino_profile=True,
        non_trino_mapping_manifest=manifest,
    )
    for env in ("staging", "production"):
        blocked, missing = settings.non_trino_production_gate(env)
        assert not blocked, f"duckdb with full evidence should not be blocked in {env!r}"
        assert missing == []
