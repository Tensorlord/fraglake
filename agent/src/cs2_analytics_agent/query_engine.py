"""Bounded query-engine execution for compiler-produced metric SQL."""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import json
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

from pydantic import Field

from cs2_analytics_agent.logging_config import redact_health_diagnostic
from cs2_analytics_agent.result_cache import ResultCache, build_result_cache_key
from cs2_analytics_agent.settings import QueryEngineSettings, lake_settings_from_environment
from cs2_metric_compiler.compiler import CompiledMetricQuery
from cs2_metric_contracts.contracts import (
    BaseContract,
    CacheLayer,
    CacheMetadata,
    CacheStatus,
    JsonScalar,
    JsonValue,
    MetricResult,
    QueryDialect,
    QueryEngineFailureDiagnostic,
    QueryEngineFailureKind,
    QueryEngineMetadata,
    ResultSummary,
)
from cs_platform_common.lake_access import (
    LakeConnectionError,
    LakeSettings,
    LakeSettingsError,
    connect as lake_connect,
)

DiagnosticSanitizer = Callable[[object | None], str | None]

_SAFE_TRINO_ERROR_TYPES = {
    "USER_ERROR",
    "EXTERNAL",
    "EXTERNAL_ERROR",
    "INTERNAL_ERROR",
    "INSUFFICIENT_RESOURCES",
}


class QueryEngineError(RuntimeError):
    """Base exception for query-engine adapter failures."""

    def __init__(
        self,
        message: str,
        *,
        diagnostic: QueryEngineFailureDiagnostic | None = None,
    ) -> None:
        super().__init__(message)
        self.diagnostic = diagnostic


class QueryEngineConfigurationError(QueryEngineError):
    """Raised when the selected query engine cannot be configured locally."""


class QueryEngineContractError(QueryEngineError):
    """Raised when a caller violates the safe execution contract."""


class QueryEngineTimeoutError(QueryEngineError):
    """Raised when the query client reports an execution timeout."""


@dataclass(frozen=True)
class QueryExecutionResponse:
    """Raw rows and optional engine metadata returned by a query client."""

    rows: Sequence[Mapping[str, Any]]
    query_id: str | None = None
    engine_version: str | None = None
    # Scan statistics — populated from engine-level stats when available.
    # None means the engine did not provide the value; callers must NOT substitute zero.
    rows_scanned: int | None = None
    bytes_scanned: int | None = None
    queued_ms: int | None = None
    # When the engine does not expose scan stats, this provides a human-readable reason.
    scan_stats_unavailable_reason: str | None = None


class QueryEngineClient(Protocol):
    """Minimal query client surface used by the safe executor."""

    engine_name: str
    dialect: QueryDialect
    # True when the client implementation enforces the timeout_seconds argument for real.
    # False means timeout_seconds is accepted by the API but not enforced; callers must
    # reflect this in QueryEngineMetadata.timeout_applied rather than claiming enforcement.
    timeout_enforced: bool
    # True when the client can run EXPLAIN (or EXPLAIN ANALYZE) against compiler-produced
    # internal SQL and return a plan string.  False means EXPLAIN is unsupported for this
    # engine client and the executor must record explain_available=False with a reason.
    explain_supported: bool

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        """Execute internal application SQL and fetch at most ``max_rows`` rows."""

    def explain(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
    ) -> str:
        """Return an EXPLAIN plan for internal application SQL.

        Only called when ``explain_supported`` is True.  Must never accept
        arbitrary SQL from callers — only compiler-produced internal SQL.
        The returned plan text is operator/benchmark evidence only — it is
        stored in eval/benchmark artifacts and NEVER serialized to API or MCP
        client payloads (see QueryEngineMetadata.model_dump_client_safe).

        Raises ``QueryEngineError`` on failure; callers should treat that as
        evidence-unavailable (plan stays None, explain_available=False).
        """


class QueryEngineHealthResult(BaseContract):
    status: Literal["pass", "fail"]
    engine: str
    engine_version: str | None = None
    connectivity_status: Literal["pass", "fail"]
    semantic_contract_status: Literal["pass", "fail"]
    semantic_contract_surface: str
    connectivity_query_id: str | None = None
    semantic_contract_query_id: str | None = None
    elapsed_ms: int
    failures: list[str] = Field(default_factory=list)


class QueryEngineExecutor:
    """Execute only compiler-produced, read-only metric query objects."""

    def __init__(
        self,
        *,
        settings: QueryEngineSettings,
        client: QueryEngineClient,
        health_diagnostic_max_len: int = 256,
        result_cache: ResultCache | None = None,
        environment: str = "",
    ) -> None:
        self.settings = settings
        self.client = client
        self._health_diagnostic_max_len = health_diagnostic_max_len
        self._result_cache = result_cache
        self._environment = environment

    def execute(self, compiled: CompiledMetricQuery) -> MetricResult:
        """Run a compiled metric query with timeout and row-limit enforcement.

        When a ``ResultCache`` is injected and caching is active, the executor
        performs a GET before executing and a SET after a fresh execution.
        A cache failure (GET or SET) degrades to a normal execute — it never
        changes answer semantics, only latency.
        """
        self._validate_compiled_query(compiled)
        compiled_query = compiled.compiled_query

        # ---------------------------------------------------------------
        # Result-cache GET (before execution)
        # ---------------------------------------------------------------
        cache = self._result_cache
        cache_key: str | None = None
        if cache is not None:
            try:
                cache_key = build_result_cache_key(
                    sql_hash=compiled_query.sql_hash,
                    bind_parameters=dict(compiled_query.bind_parameters),
                    registry_checksum=compiled_query.registry_checksum,
                    engine=self.settings.engine,
                    max_rows=self.settings.max_rows,
                    environment=self._environment,
                )
                cached_result = cache.get(cache_key)
                if cached_result is not None:
                    age = cache.age_seconds(cache_key)
                    # Rebuild cache_metadata with HIT status + age/ttl populated.
                    hit_metadata = CacheMetadata(
                        layer=CacheLayer.RESULT,
                        status=CacheStatus.HIT,
                        cache_key_hash=cache_key[:16],
                        cache_age_seconds=int(age) if age is not None else None,
                        ttl_seconds=cache.ttl_seconds,
                    )
                    return cached_result.model_copy(
                        update={"cache_metadata": [hit_metadata]}
                    )
            except Exception:
                # Cache GET failure: degrade to a fresh execute (MISS/BYPASSED).
                cache_key = None

        requested_rows = self.settings.max_rows + 1
        sql = compiled_query.internal_sql.get_secret_value()
        started = time.perf_counter()

        try:
            response = self.client.execute(
                sql,
                compiled_query.bind_parameters,
                timeout_seconds=self.settings.timeout_seconds,
                max_rows=requested_rows,
            )
        except QueryEngineTimeoutError as exc:
            if exc.diagnostic is None:
                diagnostic = _query_engine_failure_diagnostic(
                    exc,
                    engine=self.settings.engine,
                    timeout_seconds=self.settings.timeout_seconds,
                    forced_kind=QueryEngineFailureKind.TIMEOUT,
                )
                raise QueryEngineTimeoutError(
                    _diagnostic_message(
                        self.settings.engine,
                        diagnostic,
                        timeout_seconds=self.settings.timeout_seconds,
                    ),
                    diagnostic=diagnostic,
                ) from exc
            raise
        except TimeoutError as exc:
            diagnostic = _query_engine_failure_diagnostic(
                exc,
                engine=self.settings.engine,
                timeout_seconds=self.settings.timeout_seconds,
                forced_kind=QueryEngineFailureKind.TIMEOUT,
            )
            raise QueryEngineTimeoutError(
                _diagnostic_message(
                    self.settings.engine,
                    diagnostic,
                    timeout_seconds=self.settings.timeout_seconds,
                ),
                diagnostic=diagnostic,
            ) from exc
        except Exception as exc:
            diagnostic = _query_engine_failure_diagnostic(
                exc,
                engine=self.settings.engine,
                timeout_seconds=self.settings.timeout_seconds,
            )
            raise QueryEngineError(
                _diagnostic_message(self.settings.engine, diagnostic),
                diagnostic=diagnostic,
            ) from exc

        elapsed_ms = _elapsed_ms(started)
        normalized_rows = [_normalize_row(row) for row in response.rows]
        truncated = len(normalized_rows) > self.settings.max_rows
        rows = normalized_rows[: self.settings.max_rows]
        row_count = len(rows)

        # timeout_applied reflects whether the client actually enforces the timeout.
        # It is True only when the client implementation has real enforcement (e.g. Trino
        # via request_timeout + engine-level query.max-execution-time).  Clients that
        # accept timeout_seconds but do not act on it (DuckDB, ClickHouse) must report False.

        # --- evidence capture ---
        # Populate scan stats and queued time ONLY when evidence_capture_enabled=True.
        # When disabled, all evidence fields stay None so local/test profiles are unaffected.
        evidence_enabled = self.settings.evidence_capture_enabled

        if evidence_enabled:
            # Populate from QueryExecutionResponse fields set by the client.
            rows_scanned = response.rows_scanned
            bytes_scanned = response.bytes_scanned
            queued_ms = response.queued_ms
            scan_stats_available: bool | None = (
                rows_scanned is not None or bytes_scanned is not None
            )
            scan_stats_unavailable_reason: str | None = (
                response.scan_stats_unavailable_reason
                if not scan_stats_available
                else None
            )
        else:
            rows_scanned = None
            bytes_scanned = None
            queued_ms = None
            scan_stats_available = None  # None = not attempted
            scan_stats_unavailable_reason = None

        # EXPLAIN capture: only when evidence_capture_enabled and the client supports it.
        # Governed boundary: only compiler-produced sql is used; plan text is truncated
        # to explain_plan_max_chars and stored in eval/benchmark artifacts only.
        # Client-facing serialization strips explain_plan via model_dump_client_safe().
        explain_plan: str | None = None
        explain_available: bool | None = None
        explain_unavailable_reason: str | None = None

        if not evidence_enabled:
            explain_available = None  # not attempted
            explain_unavailable_reason = "evidence capture disabled by settings"
        elif not self.client.explain_supported:
            explain_available = False
            explain_unavailable_reason = (
                f"engine '{self.client.engine_name}' does not support EXPLAIN"
            )
        else:
            try:
                raw_plan = self.client.explain(
                    sql,
                    compiled_query.bind_parameters,
                    timeout_seconds=self.settings.timeout_seconds,
                )
                # Truncate to bounded length; never store more than the settings cap.
                max_chars = self.settings.explain_plan_max_chars
                plan_text = raw_plan[:max_chars]
                if len(raw_plan) > max_chars:
                    plan_text += f"\n[truncated at {max_chars} chars]"
                explain_plan = plan_text
                explain_available = True
            except Exception:
                # EXPLAIN failure is evidence-unavailable, not a query failure.
                explain_available = False
                explain_unavailable_reason = "EXPLAIN execution failed; see engine logs"

        metadata = QueryEngineMetadata(
            engine=self.client.engine_name,
            engine_version=response.engine_version,
            query_id=response.query_id,
            dialect=compiled_query.dialect,
            elapsed_ms=elapsed_ms,
            rows_returned=row_count,
            rows_scanned=rows_scanned,
            bytes_scanned=bytes_scanned,
            timeout_applied=self.client.timeout_enforced,
            max_rows_applied=self.settings.max_rows,
            semantic_contract_status="unknown",
            queued_ms=queued_ms,
            scan_stats_available=scan_stats_available,
            scan_stats_unavailable_reason=scan_stats_unavailable_reason,
            explain_plan=explain_plan,
            explain_available=explain_available,
            explain_unavailable_reason=explain_unavailable_reason,
        )
        summary = ResultSummary(
            row_count=row_count,
            top_rows_summary=rows[:5],
            result_hash=_hash_payload(rows),
            truncated=truncated,
        )
        # ---------------------------------------------------------------
        # Build cache status: MISS when cache is active, DISABLED otherwise.
        # ---------------------------------------------------------------
        if cache is not None and cache_key is not None:
            result_cache_status = CacheStatus.MISS
            result_cache_meta = CacheMetadata(
                layer=CacheLayer.RESULT,
                status=result_cache_status,
                cache_key_hash=cache_key[:16],
                ttl_seconds=cache.ttl_seconds,
            )
        else:
            result_cache_meta = CacheMetadata(
                layer=CacheLayer.RESULT,
                status=CacheStatus.DISABLED,
                cache_key_hash=_hash_payload(
                    {
                        "metric_query_id": compiled_query.metric_query_id,
                        "sql_hash": compiled_query.sql_hash,
                        "engine": self.settings.engine,
                    }
                ),
                invalidation_reason=(
                    "runtime result cache is disabled/not injected into "
                    "the bounded query-engine executor"
                ),
            )

        result = MetricResult(
            metric_query_id=compiled_query.metric_query_id,
            rows=rows,
            result_summary=summary,
            metric_provenance=compiled.metric_provenance,
            caveats=compiled.metric_provenance.caveats,
            validation_status="validated",
            sql_hash=compiled_query.sql_hash,
            query_engine_metadata=metadata,
            cache_metadata=[result_cache_meta],
        )

        # ---------------------------------------------------------------
        # Result-cache SET (after successful execution)
        # ---------------------------------------------------------------
        if cache is not None and cache_key is not None:
            with contextlib.suppress(Exception):
                cache.set(cache_key, result)

        return result

    def check_health(self) -> QueryEngineHealthResult:
        """Check engine connectivity and semantic-contract pass status."""
        started = time.perf_counter()
        failures: list[str] = []
        engine_version: str | None = None
        connectivity_query_id: str | None = None
        semantic_contract_query_id: str | None = None

        try:
            connectivity = self.client.execute(
                self.settings.health_query,
                {},
                timeout_seconds=self.settings.timeout_seconds,
                max_rows=1,
            )
            engine_version = connectivity.engine_version
            connectivity_query_id = connectivity.query_id
            connectivity_status: Literal["pass", "fail"] = "pass"
        except Exception as exc:
            failures.append(
                redact_health_diagnostic(
                    exc,
                    label="connectivity check failed",
                    max_len=self._health_diagnostic_max_len,
                )
            )
            connectivity_status = "fail"

        semantic_contract_status: Literal["pass", "fail"] = "fail"
        if connectivity_status == "pass":
            try:
                semantic = self.client.execute(
                    _semantic_contract_sql(
                        self.settings.semantic_contract_surface,
                        engine=self.client.engine_name,
                    ),
                    {},
                    timeout_seconds=self.settings.timeout_seconds,
                    max_rows=min(self.settings.max_rows + 1, 1001),
                )
                engine_version = semantic.engine_version or engine_version
                semantic_contract_query_id = semantic.query_id
                semantic_rows = [_normalize_row(row) for row in semantic.rows]
                semantic_contract_status = _semantic_contract_status(semantic_rows)
                if semantic_contract_status == "fail":
                    failures.append(
                        "semantic contract validation summary did not return all pass rows"
                    )
            except Exception as exc:
                failures.append(
                    redact_health_diagnostic(
                        exc,
                        label="semantic contract check failed",
                        max_len=self._health_diagnostic_max_len,
                    )
                )

        status: Literal["pass", "fail"] = (
            "pass"
            if connectivity_status == "pass" and semantic_contract_status == "pass"
            else "fail"
        )
        return QueryEngineHealthResult(
            status=status,
            engine=self.client.engine_name,
            engine_version=engine_version,
            connectivity_status=connectivity_status,
            semantic_contract_status=semantic_contract_status,
            semantic_contract_surface=self.settings.semantic_contract_surface,
            connectivity_query_id=connectivity_query_id,
            semantic_contract_query_id=semantic_contract_query_id,
            elapsed_ms=_elapsed_ms(started),
            failures=failures,
        )

    def _validate_compiled_query(self, compiled: object) -> None:
        if not isinstance(compiled, CompiledMetricQuery):
            raise QueryEngineContractError(
                "query engine execution only accepts compiler-produced metric queries"
            )
        compiled_query = compiled.compiled_query
        if not compiled_query.read_only:
            raise QueryEngineContractError("compiled query must be read-only")
        if compiled_query.dialect is not self.settings.dialect:
            raise QueryEngineContractError(
                "compiled query dialect does not match query-engine settings"
            )
        if self.client.dialect is not compiled_query.dialect:
            raise QueryEngineContractError("query client dialect does not match compiled query")


class _DbApiQueryClient:
    def __init__(
        self,
        *,
        engine_name: str,
        dialect: QueryDialect,
        connection: Any,
        engine_version: str | None = None,
        timeout_enforced: bool = False,
        explain_supported: bool = False,
    ) -> None:
        self.engine_name = engine_name
        self.dialect = dialect
        self._connection = connection
        self._engine_version = engine_version
        # Whether this client implementation actually enforces the timeout_seconds argument.
        self.timeout_enforced = timeout_enforced
        # Whether this client can run EXPLAIN against compiler-produced SQL.
        self.explain_supported = explain_supported

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        del timeout_seconds  # Not enforced at cursor level; Trino enforces via connection setup.
        limited_sql = _limit_sql(sql, max_rows)
        prepared_sql, ordered_parameters = _to_qmark_parameters(limited_sql, parameters)
        cursor = self._connection.cursor()
        try:
            cursor.execute(prepared_sql, ordered_parameters)
            raw_rows = cursor.fetchmany(max_rows)
            columns = _columns_from_description(getattr(cursor, "description", None))
            rows = [_row_from_sequence(columns, row) for row in raw_rows]
            scan_stats = _extract_scan_stats(cursor, engine_name=self.engine_name)
            return QueryExecutionResponse(
                rows=rows,
                query_id=_extract_query_id(cursor),
                engine_version=self._engine_version,
                rows_scanned=scan_stats.rows_scanned,
                bytes_scanned=scan_stats.bytes_scanned,
                queued_ms=scan_stats.queued_ms,
                scan_stats_unavailable_reason=scan_stats.unavailable_reason,
            )
        finally:
            close = getattr(cursor, "close", None)
            if callable(close):
                close()

    def explain(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
    ) -> str:
        """Return EXPLAIN plan text for compiler-produced SQL.

        Uses ``EXPLAIN`` (not ``EXPLAIN ANALYZE``) to avoid running the full
        query a second time.  Only called when ``explain_supported=True``.
        Never accepts arbitrary SQL — callers must only pass compiler-produced
        internal SQL from a verified ``CompiledMetricQuery``.
        """
        del timeout_seconds  # Trino enforces via connection-level request_timeout.
        # Mirror execute(): apply _to_qmark_parameters so that :name placeholders in the
        # compiler-produced SQL become positional ? markers with the ordered parameter list.
        # Passing an empty list while the SQL still contained :param placeholders caused
        # Trino to error (or silently produce no plan) for any parameterized query.
        prepared_sql, ordered_parameters = _to_qmark_parameters(sql, parameters)
        explain_sql = f"EXPLAIN\n{prepared_sql}"
        cursor = self._connection.cursor()
        try:
            cursor.execute(explain_sql, ordered_parameters)
            raw_rows = cursor.fetchmany(1000)
            columns = _columns_from_description(getattr(cursor, "description", None))
            plan_lines: list[str] = []
            for row in raw_rows:
                if columns:
                    row_dict = _row_from_sequence(columns, row)
                    plan_lines.extend(str(v) for v in row_dict.values())
                else:
                    plan_lines.extend(str(item) for item in row)
            return "\n".join(plan_lines)
        finally:
            close = getattr(cursor, "close", None)
            if callable(close):
                close()


class TrinoQueryClient(_DbApiQueryClient):
    """Optional Trino DB-API client used by the default query-engine profile.

    Timeout enforcement notes:
    - ``request_timeout`` is set on the DB-API connection and controls the HTTP-level
      request timeout for each Trino REST API call; the trino-python-client will raise
      an exception (typically ``requests.exceptions.Timeout``) if the server does not
      respond within that window.
    - Trino's ``query.max-execution-time`` property (set in
      ``deploy/trino/etc/config.properties``) independently caps query wall time at the
      engine level; Trino will cancel and FAIL any query that exceeds this limit even if
      the client does not enforce the timeout.
    - Together, ``request_timeout`` + ``query.max-execution-time`` provide real
      end-to-end timeout enforcement, so ``timeout_applied=True`` is correct for Trino.
    """

    def __init__(self, settings: QueryEngineSettings) -> None:
        trino_dbapi = _import_optional("trino.dbapi")
        kwargs: dict[str, Any] = {
            "host": settings.host,
            "port": settings.port,
            "catalog": settings.catalog,
            "schema": settings.schema_name,
            "request_timeout": float(settings.timeout_seconds),
        }
        if settings.username is not None:
            kwargs["user"] = settings.username
        if settings.password is not None:
            trino_auth = _import_optional("trino.auth")
            kwargs["auth"] = trino_auth.BasicAuthentication(
                settings.username or "",
                settings.password.get_secret_value(),
            )
            kwargs["http_scheme"] = "https"
        connection = trino_dbapi.connect(**kwargs)
        super().__init__(
            engine_name="trino",
            dialect=QueryDialect.TRINO,
            connection=connection,
            engine_version=None,
            timeout_enforced=True,
            # Trino supports EXPLAIN against compiler-produced SQL.
            explain_supported=True,
        )


class DuckDbQueryClient(_DbApiQueryClient):
    """Production DuckDB client: OVH S3/delta bootstrap + real interrupt timeout.

    The connection comes from the shared ``cs_platform_common.lake_access.connect``
    builder (LOAD httpfs+delta, CREATE SECRET from the ``OVH_S3_*`` contract with
    TLS always on, httpfs retry settings, SET memory_limit/threads/temp_directory
    from ``QueryEngineSettings``), then any bootstrap-DDL manifest is replayed.
    ``lake_settings`` is injected by tests; ``None`` builds it from the process
    environment when the client is constructed (see
    ``settings.lake_settings_from_environment``).  The base
    connection stays open for the life of the client; ``execute()`` opens a fresh
    ``.cursor()`` per query so concurrent callers (gated by the app-level
    ``max_concurrent_queries`` semaphore) never share cursor state.

    Timeout enforcement notes:
    - Unlike a bare DB-API cursor, DuckDB's ``.cursor()`` connections support
      ``.interrupt()``, which can be called from a watchdog thread to abort a
      running query.  ``execute()`` arms a ``threading.Timer(timeout_seconds,
      cursor.interrupt)`` before running the query and cancels it in a
      ``finally`` block; the resulting ``duckdb.InterruptException`` (when the
      timer fires first) is mapped to ``QueryEngineTimeoutError``.
    - ``timeout_enforced=True`` reflects this real enforcement -- this
      supersedes the previous skeletal client, which never armed a watchdog
      and therefore had to honestly report ``timeout_enforced=False``.
    """

    def __init__(
        self,
        settings: QueryEngineSettings,
        *,
        lake_settings: LakeSettings | None = None,
    ) -> None:
        duckdb_module = _import_optional("duckdb")
        self._duckdb = duckdb_module
        try:
            lake = (
                lake_settings if lake_settings is not None else lake_settings_from_environment()
            )
            connection = _bootstrap_duckdb_connection(duckdb_module, settings, lake)
        except (LakeSettingsError, LakeConnectionError) as exc:
            # Their messages name variables / exception types, never a value.
            raise QueryEngineConfigurationError(str(exc)) from exc
        super().__init__(
            engine_name="duckdb",
            dialect=QueryDialect.DUCKDB,
            connection=connection,
            engine_version=getattr(duckdb_module, "__version__", None),
            timeout_enforced=True,
            # DuckDB's EXPLAIN syntax differs from Trino; the governed evidence
            # path only supports Trino EXPLAIN in this implementation.
            explain_supported=False,
        )

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        """Execute on a fresh per-query cursor under a real interrupt watchdog.

        Overrides ``_DbApiQueryClient.execute()`` (which discards
        ``timeout_seconds`` -- accurate for Trino, which enforces timeout at the
        connection/engine level instead) to arm a ``threading.Timer`` that calls
        ``cursor.interrupt()`` if the query is still running when
        ``timeout_seconds`` elapses.  A ``duckdb.InterruptException`` raised by
        the interrupted cursor is mapped to ``QueryEngineTimeoutError``; the
        caller (``QueryEngineExecutor.execute``) attaches a full redacted
        diagnostic when one is not already present.
        """
        limited_sql = _limit_sql(sql, max_rows)
        prepared_sql, ordered_parameters = _to_qmark_parameters(limited_sql, parameters)
        cursor = self._connection.cursor()
        watchdog = threading.Timer(timeout_seconds, cursor.interrupt)
        watchdog.daemon = True
        watchdog.start()
        try:
            try:
                cursor.execute(prepared_sql, ordered_parameters)
                raw_rows = cursor.fetchmany(max_rows)
                columns = _columns_from_description(getattr(cursor, "description", None))
                rows = [_row_from_sequence(columns, row) for row in raw_rows]
                return QueryExecutionResponse(
                    rows=rows,
                    query_id=None,
                    engine_version=self._engine_version,
                    # DuckDB does not expose a Trino-style stats dict on the cursor.
                    scan_stats_unavailable_reason="engine 'duckdb' does not expose a stats dict",
                )
            except self._duckdb.InterruptException as exc:
                raise QueryEngineTimeoutError(
                    f"duckdb query interrupted by watchdog after {timeout_seconds}s"
                ) from exc
        finally:
            watchdog.cancel()
            close = getattr(cursor, "close", None)
            if callable(close):
                close()


def _bootstrap_duckdb_connection(
    duckdb_module: Any,
    settings: QueryEngineSettings,
    lake_settings: LakeSettings,
) -> Any:
    """Build the long-lived DuckDB base connection wired for OVH S3 delta access.

    Steps:
      1. ``cs_platform_common.lake_access.connect``: INSTALL/LOAD httpfs + delta,
         CREATE OR REPLACE SECRET from ``lake_settings`` (OVH_S3_* contract),
         httpfs retry settings, then SET memory_limit / threads /
         temp_directory from ``settings``, so this client never runs unbounded
         on a shared host. No endpoint preflight: the bound is the query
         timeout, as before.
      2. Replay ``settings.duckdb_bootstrap_manifest`` (robust to a
         missing/empty/None manifest -- see ``_replay_duckdb_bootstrap_manifest``).

    ``execute()`` opens a fresh ``.cursor()`` per query on top of the returned
    connection, so this base connection is shared read-only state across calls.
    """
    connection = lake_connect(
        lake_settings,
        extensions=("delta",),
        threads=int(settings.duckdb_threads),
        memory_limit=settings.duckdb_memory_limit,
        temp_directory=settings.duckdb_temp_directory,
        duckdb_module=duckdb_module,
    )

    _replay_duckdb_bootstrap_manifest(
        connection, settings.duckdb_bootstrap_manifest, lake_bucket=lake_settings.bucket
    )

    return connection


# ---------------------------------------------------------------------------
# DuckDB bootstrap-manifest replay
#
# ``settings.duckdb_bootstrap_manifest`` accepts TWO manifest shapes:
#
#   * ``.json`` (preferred, committed source of truth): the dependency-ordered
#     INDEX format --
#     ``dashboards/sql/evidence_views_duckdb/bootstrap_manifest.json`` -- a
#     mapping of layer name -> list of ``{"schema", "name", "file",
#     "depends_on", ["gold_ml_gated"]}`` entries whose ``"file"`` is relative
#     to the manifest's own parent directory.
#     ``replay_duckdb_bootstrap_manifest_index`` (below) replays each
#     referenced file SEPARATELY (its own ``execute()`` per file), in
#     ``_DUCKDB_BOOTSTRAP_MANIFEST_LAYERS`` order, skipping ``gold_ml_gated``
#     entries (the ``warehouse/gold_ml/*`` sniper marts are not locally
#     materialized). Replaying per-file means a missing trailing ``;`` in one
#     file can NEVER merge into the next file's DDL -- one of the two
#     hazards this replay guards against. This is the SAME primitive
#     ``scripts/benchmarks/duckdb_governed_parity.py``'s
#     ``replay_bootstrap_manifest`` now delegates to, so the two
#     implementations cannot drift.
#
#   * ``.sql`` (legacy / backward-compat): a single hand-authored or
#     already-assembled DDL script, replayed as one file via the same
#     statement-splitting primitive below.
#
# Both shapes replay through ``_replay_sql_statements``, which splits on
# top-level ``;`` using ``_split_sql_statements`` -- a small comment- and
# string-literal-aware scanner (see its docstring) so a ``;`` inside a ``--``
# line comment, a ``/* */`` block comment, a single-quoted string literal, or
# a double-quoted identifier is NEVER treated as a false statement boundary
# (the ``v_clutch_events.sql`` defect -- the other hazard). A script's
# final statement needs no trailing ``;``: the tail after the last real ``;``
# (or the whole text, if there is none) is still emitted and executed.
#
# Every statement executes inside its own try/except; a failure is re-raised
# as ``QueryEngineConfigurationError`` naming the source (manifest path, or the
# JSON entry's layer/schema/name/file) and the 1-based statement index, so a
# bootstrap failure is never a silent mis-split producing an opaque parser
# error against an anonymous blob of merged SQL.
#
# The committed DDL names no bucket: its lake paths carry the
# ``${OVH_S3_BUCKET}`` token, which the replay binds to ``lake_bucket`` (the
# ``OVH_S3_BUCKET`` of the lake settings) before splitting.
# ---------------------------------------------------------------------------

_BUCKET_PLACEHOLDER = "${OVH_S3_BUCKET}"

_DUCKDB_BOOTSTRAP_MANIFEST_LAYERS: tuple[str, ...] = (
    "gold",
    "views",
    # Thin agent-marts alias layer over "views" (agent.agent_player_round /
    # agent.agent_team_round); must replay after "views", before gold_powerbi.
    "agent_views",
    "gold_powerbi_base",
    "gold_powerbi_views",
    "contract_views",
)


def _replay_duckdb_bootstrap_manifest(
    connection: Any, manifest_path: Path | None, *, lake_bucket: str
) -> None:
    """Replay bootstrap DDL from ``manifest_path`` onto ``connection``, if present.

    Robust to a missing/empty/None manifest: a ``None`` path, a missing file,
    or a file containing only blank lines/comments is a silent no-op -- this
    client must never block waiting on a manifest to land. See the module
    comment above for the ``.json`` (preferred) vs ``.sql`` (legacy) dispatch
    and the shared comment-aware / terminator-tolerant replay primitives.
    """
    if manifest_path is None:
        return
    path = Path(manifest_path)
    if not path.is_file():
        return
    if path.suffix.lower() == ".json":
        replay_duckdb_bootstrap_manifest_index(connection, path, lake_bucket=lake_bucket)
        return
    _replay_sql_statements(
        connection,
        path.read_text(encoding="utf-8"),
        source=str(path),
        lake_bucket=lake_bucket,
    )


def replay_duckdb_bootstrap_manifest_index(
    connection: Any,
    manifest_path: Path,
    *,
    lake_bucket: str,
    layers: Sequence[str] = _DUCKDB_BOOTSTRAP_MANIFEST_LAYERS,
    ported_root: Path | None = None,
) -> list[dict[str, str]]:
    """Replay a JSON bootstrap-manifest INDEX onto ``connection``, per file.

    ``manifest_path`` is the ``bootstrap_manifest.json`` INDEX (see module
    comment above); each entry's ``"file"`` is resolved relative to
    ``ported_root`` (defaults to ``manifest_path.parent`` when not given
    explicitly -- the production layout, where the manifest and the ``.sql``
    files it references live in the same committed directory). Entries
    flagged ``"gold_ml_gated"`` are skipped (the gold_ml sniper marts are not
    locally materialized).

    Returns the list of replayed ``{"layer", "schema", "name"}`` records in
    replay order -- used by callers (e.g. the parity benchmark) that want a
    receipt of what ran.

    This is the SHARED primitive behind both the production
    ``DuckDbQueryClient`` bootstrap and
    ``scripts/benchmarks/duckdb_governed_parity.py``'s
    ``replay_bootstrap_manifest`` (which delegates here).
    """
    root = ported_root if ported_root is not None else manifest_path.parent
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise QueryEngineConfigurationError(
            f"DuckDB bootstrap manifest index {manifest_path} is not valid JSON: {exc}"
        ) from exc
    replayed: list[dict[str, str]] = []
    for layer in layers:
        for entry in manifest.get(layer, []):
            if entry.get("gold_ml_gated"):
                continue
            rel_file = entry.get("file")
            schema = entry.get("schema")
            name = entry.get("name")
            source = f"{manifest_path} [layer={layer} entry={schema}.{name} file={rel_file}]"
            file_path = root / str(rel_file)
            if not file_path.is_file():
                raise QueryEngineConfigurationError(
                    f"DuckDB bootstrap manifest entry references a missing file: {source}"
                )
            _replay_sql_statements(
                connection,
                file_path.read_text(encoding="utf-8"),
                source=source,
                lake_bucket=lake_bucket,
            )
            replayed.append({"layer": layer, "schema": str(schema), "name": str(name)})
    return replayed


def _replay_sql_statements(
    connection: Any, sql_text: str, *, source: str, lake_bucket: str
) -> None:
    """Execute every top-level statement in ``sql_text`` against ``connection``.

    See the module comment above ``_DUCKDB_BOOTSTRAP_MANIFEST_LAYERS`` for the
    comment-aware / terminator-tolerant contract. Blank/comment-only fragments
    are skipped. A failing statement raises ``QueryEngineConfigurationError``
    naming ``source`` and the 1-based statement index (with a bounded snippet
    of the failing statement) instead of letting an opaque duckdb parser error
    propagate against an anonymous blob of merged SQL.
    """
    bound = sql_text.replace(_BUCKET_PLACEHOLDER, lake_bucket)
    for index, statement in enumerate(_split_sql_statements(bound), start=1):
        if not _has_executable_sql_content(statement):
            continue
        cleaned = statement.strip()
        try:
            connection.execute(cleaned)
        except Exception as exc:
            snippet = cleaned[:200] + ("..." if len(cleaned) > 200 else "")
            raise QueryEngineConfigurationError(
                f"DuckDB bootstrap failed replaying statement #{index} from {source}: {exc}\n"
                f"statement: {snippet}"
            ) from exc


def _has_executable_sql_content(statement: str) -> bool:
    """True if ``statement`` has at least one non-blank, non-comment-only line."""
    return any(
        line.strip() and not line.strip().startswith("--") for line in statement.splitlines()
    )


def _split_sql_statements(sql_text: str) -> list[str]:
    """Split a SQL script into top-level ``;``-terminated statements.

    Comment- and literal-aware: a ``;`` inside a ``--`` line comment, a
    ``/* ... */`` block comment, a single-quoted string literal (with the
    standard-conforming ``''`` escape), or a double-quoted identifier (with
    the matching ``""`` escape) is NEVER treated as a statement boundary.
    This guards against a real defect:
    ``dashboards/sql/evidence_views_duckdb/v_clutch_events.sql`` has a ``;``
    inside a ``--`` comment, which a naive Python ``str.split(";")``
    fractures into two invalid fragments.

    A script with no trailing ``;`` after its final statement is handled
    naturally: the tail after the last real ``;`` (or the whole text, if
    there is no top-level ``;`` at all) is emitted as the final statement --
    no special-casing needed, since callers already skip blank/comment-only
    fragments (see ``_has_executable_sql_content``).

    Known limitations (unsupported constructs):
    This scanner does NOT handle nested block comments (``/* outer /* inner */ */``),
    DuckDB ``E'...'`` backslash-escaped string literals, or ``$$...$$`` dollar-quoting.
    These constructs are absent from the current ``evidence_views_duckdb`` manifest
    and not emitted by Trino ``SHOW CREATE VIEW``, so they are latent, not live defects.
    If any are ever introduced, per-file/per-statement error attribution via
    ``QueryEngineConfigurationError`` will make failures diagnosable.
    """
    statements: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(sql_text)
    in_line_comment = False
    in_block_comment = False
    in_single_quote = False
    in_double_quote = False
    while i < n:
        ch = sql_text[i]

        if in_line_comment:
            buf.append(ch)
            i += 1
            if ch == "\n":
                in_line_comment = False
            continue

        if in_block_comment:
            buf.append(ch)
            if ch == "*" and i + 1 < n and sql_text[i + 1] == "/":
                buf.append("/")
                i += 2
                in_block_comment = False
                continue
            i += 1
            continue

        if in_single_quote:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and sql_text[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_single_quote = False
            i += 1
            continue

        if in_double_quote:
            buf.append(ch)
            if ch == '"':
                if i + 1 < n and sql_text[i + 1] == '"':
                    buf.append('"')
                    i += 2
                    continue
                in_double_quote = False
            i += 1
            continue

        # Normal (top-level) state -- look for state transitions or a real ';'.
        if ch == "-" and i + 1 < n and sql_text[i + 1] == "-":
            in_line_comment = True
            buf.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and sql_text[i + 1] == "*":
            in_block_comment = True
            buf.append(ch)
            i += 1
            continue
        if ch == "'":
            in_single_quote = True
            buf.append(ch)
            i += 1
            continue
        if ch == '"':
            in_double_quote = True
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            statements.append("".join(buf))
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1

    if buf:
        statements.append("".join(buf))
    return statements


class ClickHouseQueryClient:
    """Optional ClickHouse client for future benchmark-accepted profiles.

    Timeout enforcement notes:
    - clickhouse-connect does support a ``query_timeout`` parameter, but this
      codebase does not yet pass it through; the ``timeout_seconds`` argument is
      accepted by the protocol but silently ignored.
    - ``timeout_applied`` will therefore be ``False`` for ClickHouse queries.
    - This is accurate: do not claim support that is not implemented.
    """

    engine_name = "clickhouse"
    dialect = QueryDialect.CLICKHOUSE
    # timeout_seconds is NOT forwarded to the clickhouse-connect client in this
    # implementation; report honestly so QueryEngineMetadata.timeout_applied=False.
    timeout_enforced: bool = False
    # ClickHouse supports EXPLAIN but the governed evidence path only implements
    # Trino EXPLAIN in this version; report honestly.
    explain_supported: bool = False

    def __init__(self, settings: QueryEngineSettings) -> None:
        clickhouse_connect = _import_optional("clickhouse_connect")
        self._client = clickhouse_connect.get_client(
            host=settings.host,
            port=settings.port,
            username=settings.username,
            password=(
                settings.password.get_secret_value()
                if settings.password is not None
                else None
            ),
            database=settings.schema_name,
        )

    def execute(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
        max_rows: int,
    ) -> QueryExecutionResponse:
        del timeout_seconds  # Not forwarded; timeout_enforced=False reflects this.
        limited_sql = _limit_sql(sql, max_rows)
        result = self._client.query(limited_sql, parameters=dict(parameters))
        columns = list(getattr(result, "column_names", ()))
        rows = [_row_from_sequence(columns, row) for row in result.result_rows[:max_rows]]
        return QueryExecutionResponse(
            rows=rows,
            query_id=getattr(result, "query_id", None),
            engine_version=None,
            # ClickHouse does not expose scan stats via this client interface.
            scan_stats_unavailable_reason="engine does not expose scan stats via this client",
        )

    def explain(
        self,
        sql: str,
        parameters: Mapping[str, JsonValue],
        *,
        timeout_seconds: int,
    ) -> str:
        # explain_supported=False; this method should not be called.
        raise QueryEngineError("ClickHouse EXPLAIN is not supported in this client implementation")


def create_query_engine_executor(
    settings: QueryEngineSettings,
    *,
    client: QueryEngineClient | None = None,
    health_diagnostic_max_len: int = 256,
    result_cache: ResultCache | None = None,
    environment: str = "",
) -> QueryEngineExecutor:
    """Create the bounded executor for the selected engine settings.

    ``health_diagnostic_max_len`` controls the character cap on health-failure
    diagnostic strings emitted by :meth:`~QueryEngineExecutor.check_health`.
    Defaults to 256 for backward compatibility; pass
    ``settings.observability.health_diagnostic_max_len`` from the caller that
    has access to :class:`~cs2_analytics_agent.settings.ObservabilitySettings`.

    ``result_cache`` is the in-process TTL+LRU result cache injected by callers
    that have access to ``Settings.cache`` (e.g. ``create_app``).  When None,
    the executor falls back to ``CacheStatus.DISABLED`` as before (backward-
    compatible: existing callers and tests are unaffected).

    ``environment`` is the ``Settings.environment`` string (e.g. "local",
    "staging") included in the cache key so that different environments sharing
    the same process (e.g. in tests) do not cross-contaminate cached results.
    """
    active_client = client or create_query_engine_client(settings, environment=environment)
    return QueryEngineExecutor(
        settings=settings,
        client=active_client,
        health_diagnostic_max_len=health_diagnostic_max_len,
        result_cache=result_cache,
        environment=environment,
    )


def create_query_engine_client(
    settings: QueryEngineSettings,
    *,
    environment: str = "",
) -> QueryEngineClient:
    """Create an optional concrete query client for the selected engine.

    In staging/production environments (``environment`` in
    ``_PRODUCTION_ENVIRONMENTS``) a non-Trino engine is refused unless
    ``settings.accepted_non_trino_profile=True`` and
    ``settings.non_trino_mapping_manifest`` is set.  This is the runtime
    twin of the Settings construction-time validator: the validator is the
    primary fail-fast; this guard catches any path that bypasses construction
    (e.g. direct ``QueryEngineSettings`` instantiation without a top-level
    ``Settings`` object).

    Local/test environments are never blocked.
    """
    blocked, missing = settings.non_trino_production_gate(environment)
    if blocked:
        raise QueryEngineConfigurationError(
            f"engine={settings.engine!r} is not an accepted production query engine "
            f"in {environment!r}. "
            "Trino is the validated production baseline. "
            f"Missing: {', '.join(missing)}."
        )
    if settings.engine == "trino":
        return TrinoQueryClient(settings)
    if settings.engine == "duckdb":
        return DuckDbQueryClient(settings)
    if settings.engine == "clickhouse":
        return ClickHouseQueryClient(settings)
    raise QueryEngineConfigurationError(f"unsupported query engine: {settings.engine}")


def _import_optional(module_name: str) -> Any:
    try:
        return importlib.import_module(module_name)
    except ImportError as exc:
        raise QueryEngineConfigurationError(
            f"optional query-engine dependency is not installed: {module_name}"
        ) from exc


def _limit_sql(sql: str, max_rows: int) -> str:
    cleaned = sql.strip().removesuffix(";")
    return f"SELECT * FROM (\n{cleaned}\n) AS cs2_agent_limited_query LIMIT {max_rows}"


def _to_qmark_parameters(
    sql: str,
    parameters: Mapping[str, JsonValue],
) -> tuple[str, list[JsonValue]]:
    ordered: list[JsonValue] = []

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in parameters:
            raise QueryEngineContractError(f"missing bind parameter: {name}")
        ordered.append(parameters[name])
        return "?"

    return re.sub(r"(?<!:):([A-Za-z_][A-Za-z0-9_]*)", replace, sql), ordered


def _columns_from_description(description: Any) -> list[str]:
    if description is None:
        return []
    columns: list[str] = []
    for item in description:
        if isinstance(item, Sequence) and item:
            columns.append(str(item[0]))
        else:
            columns.append(str(item))
    return columns


def _row_from_sequence(columns: Sequence[str], row: Sequence[Any]) -> dict[str, JsonValue]:
    if not columns:
        columns = [f"column_{index + 1}" for index in range(len(row))]
    return {
        column: _normalize_value(value)
        for column, value in zip(columns, row, strict=False)
    }


def _normalize_row(row: Mapping[str, Any]) -> dict[str, JsonValue]:
    return {str(key): _normalize_value(value) for key, value in row.items()}


def _normalize_value(value: Any) -> JsonValue:
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [_normalize_scalar(item) for item in value]
    if isinstance(value, Mapping):
        return {str(key): _normalize_scalar(item) for key, item in value.items()}
    return str(value)


def _normalize_scalar(value: Any) -> JsonScalar:
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    if isinstance(value, datetime | date):
        return value.isoformat()
    return str(value)


def _extract_query_id(cursor: object) -> str | None:
    stats = getattr(cursor, "stats", None)
    if isinstance(stats, Mapping):
        query_id = stats.get("queryId") or stats.get("query_id")
        return str(query_id) if query_id is not None else None
    query_id = getattr(cursor, "query_id", None)
    return str(query_id) if query_id is not None else None


@dataclass(frozen=True)
class _ScanStats:
    """Raw scan statistics extracted from an engine cursor after execution."""

    rows_scanned: int | None
    bytes_scanned: int | None
    queued_ms: int | None
    # Reason string set when the engine did not provide stats.
    # None when stats ARE available (or not attempted).
    unavailable_reason: str | None


def _extract_scan_stats(cursor: object, *, engine_name: str) -> _ScanStats:
    """Extract scan statistics from an engine cursor's stats dict.

    Trino exposes a ``stats`` attribute on the cursor after execution.
    The stats dict may contain:
      - ``processedRows``: rows read by the engine (rows_scanned)
      - ``processedBytes``: bytes read (bytes_scanned)
      - ``elapsedTimeMillis``, ``executionTimeMillis``: used to derive queued time
        (queued_ms = elapsedTimeMillis - executionTimeMillis when both present)

    Other engines (DuckDB, ClickHouse) do not expose this dict; they return
    unavailable_reason so the executor can record the honest absence of data.

    IMPORTANT: never substitute zero for missing values — None is the correct
    sentinel for "unavailable", consistent with the honest-metadata rule.
    """
    stats = getattr(cursor, "stats", None)
    if not isinstance(stats, Mapping):
        return _ScanStats(
            rows_scanned=None,
            bytes_scanned=None,
            queued_ms=None,
            unavailable_reason=f"engine '{engine_name}' does not expose a stats dict",
        )

    def _safe_int(key: str) -> int | None:
        value = stats.get(key)
        if value is None:
            return None
        try:
            result = int(value)
            return result if result >= 0 else None
        except (TypeError, ValueError):
            return None

    rows_scanned = _safe_int("processedRows")
    bytes_scanned = _safe_int("processedBytes")

    elapsed = _safe_int("elapsedTimeMillis")
    execution = _safe_int("executionTimeMillis")
    if elapsed is not None and execution is not None and elapsed >= execution:
        queued_ms = elapsed - execution
    else:
        queued_ms = None

    # If none of the known stat keys are present, flag as unavailable.
    if rows_scanned is None and bytes_scanned is None:
        return _ScanStats(
            rows_scanned=None,
            bytes_scanned=None,
            queued_ms=queued_ms,
            unavailable_reason=(
                "stats dict present but did not contain processedRows/processedBytes"
            ),
        )

    return _ScanStats(
        rows_scanned=rows_scanned,
        bytes_scanned=bytes_scanned,
        queued_ms=queued_ms,
        unavailable_reason=None,
    )


def _query_engine_failure_diagnostic(
    exc: BaseException,
    *,
    engine: str,
    timeout_seconds: int | None,
    forced_kind: QueryEngineFailureKind | None = None,
) -> QueryEngineFailureDiagnostic:
    error_code = _first_diagnostic_value(
        exc,
        (
            "error_code",
            "errorCode",
            "code",
            "status_code",
            "statusCode",
            "http_status",
            "httpStatus",
            "status",
        ),
        sanitizer=_safe_error_code,
    ) or _status_code_from_exception_text(exc)
    error_type = _first_diagnostic_value(
        exc,
        ("error_type", "errorType", "type"),
        sanitizer=_safe_error_type,
    )
    error_name = _first_diagnostic_value(
        exc,
        ("error_name", "errorName", "name"),
        sanitizer=_safe_error_name,
    )
    query_id = _first_diagnostic_value(
        exc,
        ("query_id", "queryId"),
        sanitizer=_safe_query_id,
    )
    kind = forced_kind or _classify_query_engine_failure(
        exc,
        engine=engine,
        error_type=error_type,
        error_name=error_name,
        error_code=error_code,
    )
    return QueryEngineFailureDiagnostic(
        kind=kind,
        engine=engine,
        cause_class=exc.__class__.__name__,
        cause_hash=_hash_payload(_cause_fingerprint(exc)),
        query_id=query_id,
        error_code=error_code,
        error_type=error_type,
        error_name=error_name,
        retryable=_failure_is_retryable(kind),
        timeout_seconds=timeout_seconds if kind is QueryEngineFailureKind.TIMEOUT else None,
    )


def _diagnostic_message(
    engine: str,
    diagnostic: QueryEngineFailureDiagnostic,
    *,
    timeout_seconds: int | None = None,
) -> str:
    if diagnostic.kind is QueryEngineFailureKind.TIMEOUT and timeout_seconds is not None:
        prefix = f"{engine} query timed out after {timeout_seconds} seconds"
    else:
        prefix = f"{engine} query execution failed"
    pieces = [
        f"failure_kind={diagnostic.kind.value}",
        f"cause_class={diagnostic.cause_class}",
        f"cause_hash={diagnostic.cause_hash}",
    ]
    for label, value in (
        ("query_id", diagnostic.query_id),
        ("error_code", diagnostic.error_code),
        ("error_type", diagnostic.error_type),
        ("error_name", diagnostic.error_name),
    ):
        if value is not None:
            pieces.append(f"{label}={value}")
    return f"{prefix} ({', '.join(pieces)})"


def _classify_query_engine_failure(
    exc: BaseException,
    *,
    engine: str,
    error_type: str | None,
    error_name: str | None,
    error_code: str | None,
) -> QueryEngineFailureKind:
    del engine
    fields = " ".join(
        item.lower()
        for item in (
            exc.__class__.__name__,
            error_type,
            error_name,
            error_code,
            str(exc),
        )
        if item
    )
    if "timeout" in fields or "timed out" in fields:
        return QueryEngineFailureKind.TIMEOUT
    if "cancel" in fields:
        return QueryEngineFailureKind.CANCELLATION
    if error_type and error_type.upper() == "USER_ERROR":
        return QueryEngineFailureKind.TRINO_USER_ERROR
    if error_type and error_type.upper() in {"EXTERNAL", "EXTERNAL_ERROR"}:
        return QueryEngineFailureKind.TRINO_EXTERNAL_ERROR
    if "user_error" in fields:
        return QueryEngineFailureKind.TRINO_USER_ERROR
    if "external_error" in fields:
        return QueryEngineFailureKind.TRINO_EXTERNAL_ERROR
    if isinstance(exc, ConnectionError) or any(
        marker in fields
        for marker in (
            "connection abort",
            "connection reset",
            "connection refused",
            "remote end closed connection",
            "remote disconnected",
            "broken pipe",
            "max retries exceeded",
            "httpconnectionpool",
        )
    ):
        return QueryEngineFailureKind.CONNECTION_ABORT
    return QueryEngineFailureKind.UNKNOWN


def _failure_is_retryable(kind: QueryEngineFailureKind) -> bool:
    return kind is not QueryEngineFailureKind.TRINO_USER_ERROR


def _first_diagnostic_value(
    root: object,
    names: Sequence[str],
    *,
    sanitizer: DiagnosticSanitizer,
) -> str | None:
    queue: list[tuple[object, int]] = [(root, 0)]
    seen: set[int] = set()
    while queue:
        current, depth = queue.pop(0)
        identity = id(current)
        if identity in seen:
            continue
        seen.add(identity)
        for name in names:
            value = _named_value(current, name)
            safe = sanitizer(value)
            if safe is not None:
                return safe
        if depth >= 3:
            continue
        for nested_name in (
            "error_code",
            "errorCode",
            "failure_info",
            "failureInfo",
            "stats",
            "cause",
            "__cause__",
            "__context__",
        ):
            nested = _named_value(current, nested_name)
            if nested is not None:
                queue.append((nested, depth + 1))
    return None


def _named_value(current: object, name: str) -> object | None:
    if isinstance(current, Mapping):
        return current.get(name)
    return getattr(current, name, None)


def _safe_query_id(value: object | None) -> str | None:
    text = _scalar_text(value)
    if text is not None and re.fullmatch(r"[A-Za-z0-9_:-]{1,128}", text):
        return text
    return None


def _safe_error_code(value: object | None) -> str | None:
    if isinstance(value, int):
        return str(value)
    text = _scalar_text(value)
    if text is not None and re.fullmatch(r"[0-9]{1,12}", text):
        return text
    return None


def _safe_error_type(value: object | None) -> str | None:
    text = _scalar_text(value)
    if text is None:
        return None
    normalized = text.upper()
    if normalized in _SAFE_TRINO_ERROR_TYPES:
        return normalized
    return None


def _safe_error_name(value: object | None) -> str | None:
    text = _scalar_text(value)
    if text is not None and re.fullmatch(r"[A-Z][A-Z0-9_]{0,127}", text):
        return text
    return None


def _scalar_text(value: object | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, int):
        return str(value)
    if not isinstance(value, str):
        return None
    text = str(value)
    if 1 <= len(text) <= 128:
        return text
    return None


def _status_code_from_exception_text(exc: BaseException) -> str | None:
    match = re.search(r"\b(?:error|status)\s+([1-5][0-9]{2})\b", str(exc), re.IGNORECASE)
    return match.group(1) if match is not None else None


def _cause_fingerprint(exc: BaseException) -> dict[str, str | None]:
    return {
        "cause_class": exc.__class__.__name__,
        "error_code": _first_diagnostic_value(
            exc,
            (
                "error_code",
                "errorCode",
                "code",
                "status_code",
                "statusCode",
                "http_status",
                "httpStatus",
                "status",
            ),
            sanitizer=_safe_error_code,
        )
        or _status_code_from_exception_text(exc),
        "error_type": _first_diagnostic_value(
            exc,
            ("error_type", "errorType", "type"),
            sanitizer=_safe_error_type,
        ),
        "error_name": _first_diagnostic_value(
            exc,
            ("error_name", "errorName", "name"),
            sanitizer=_safe_error_name,
        ),
        "query_id": _first_diagnostic_value(
            exc,
            ("query_id", "queryId"),
            sanitizer=_safe_query_id,
        ),
        "raw_exception_hash": hashlib.sha256(str(exc).encode("utf-8")).hexdigest(),
    }


def _semantic_contract_sql(surface: str, *, engine: str = "trino") -> str:
    """Return the health-check SELECT for the configured semantic-contract surface.

    ``surface`` (``QueryEngineSettings.semantic_contract_surface``) is a Trino
    3-part name, e.g. ``main.gold_powerbi.v_semantic_contract_validation_summary``.
    This string is executed VERBATIM against the client -- there is no compiler
    step in between -- so it must already be resolvable by the target engine.

    Trino's Hive Metastore catalog is literally named ``main``; DuckDB has no
    such catalog (``ATTACH ... AS main`` is a reserved name and always fails --
    see AC4/review F1), so for ``engine == "duckdb"`` the leading ``main.``
    catalog segment is stripped, leaving the 2-part ``schema.table`` reference
    that resolves against a DuckDB VIEW/table bootstrapped under that name.
    Any other engine (Trino, ClickHouse) is unaffected.
    """
    resolved_surface = surface
    if engine == "duckdb" and surface.startswith("main."):
        resolved_surface = surface.removeprefix("main.")
    return f"SELECT * FROM {resolved_surface}"


def _semantic_contract_status(rows: Sequence[Mapping[str, JsonValue]]) -> Literal["pass", "fail"]:
    if not rows:
        return "fail"
    return "pass" if all(_semantic_row_passes(row) for row in rows) else "fail"


def _semantic_row_passes(row: Mapping[str, JsonValue]) -> bool:
    lowered = {key.lower(): value for key, value in row.items()}
    for key in (
        "status",
        "validation_status",
        "contract_status",
        "pass_status",
        "result",
        "outcome",
    ):
        if key in lowered:
            return _value_is_pass(lowered[key])
    for key in ("passed", "is_valid", "valid", "success"):
        if key in lowered:
            return lowered[key] is True or _value_is_pass(lowered[key])
    if len(lowered) == 1:
        return _value_is_pass(next(iter(lowered.values())))
    return False


def _value_is_pass(value: JsonValue) -> bool:
    if value is True:
        return True
    if isinstance(value, str):
        return value.strip().lower() in {"pass", "passed", "ok", "true", "valid", "success"}
    return False


def _hash_payload(payload: object) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def cause_hash_for(exc: BaseException) -> str:
    """Public, redaction-safe correlation hash for an arbitrary exception.

    Produces the same SHA-256 fingerprint used for QueryEngineFailureDiagnostic.cause_hash,
    so callers outside this module (e.g. the planner's executor-path handler) can attach a
    correlation id without depending on the module-private fingerprint/hash helpers and
    without ever surfacing raw exception detail.
    """
    return _hash_payload(_cause_fingerprint(exc))


def _elapsed_ms(started: float) -> int:
    return max(0, round((time.perf_counter() - started) * 1000))
