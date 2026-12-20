"""FastAPI interface for governed CS2 metric analytics."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import mimetypes
import time
from dataclasses import dataclass
from importlib import resources
from pathlib import PurePosixPath
from threading import BoundedSemaphore
from typing import Annotated, Any, Protocol

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, RedirectResponse, Response
from pydantic import BaseModel, Field

from cs2_analytics_agent.composition import (
    LazyQueryEngineExecutor,
    PlannerFactory,
    build_executor,
    build_planner,
    build_validation_policy,
    configure_registry_from_settings,
    metric_query_safety_error,
)
from cs2_analytics_agent.dashboard_preview import DashboardPreviewService
from cs2_analytics_agent.dashboard_tool import DashboardDesignTool
from cs2_analytics_agent.interfaces import audit
from cs2_analytics_agent.interfaces.rate_limit import (
    FixedWindowRateLimiter,
    identity_for_request,
    identity_hmac_key,
)
from cs2_analytics_agent.interfaces.responses import (
    configuration_error,
    dashboard_design_result_payload,
    dashboard_preview_payload,
    error_payload,
    planner_result_payload,
    query_engine_error,
    rate_limit_error,
    registry_error_payload,
    unsafe_request_error,
    unsupported_request_error,
)
from cs2_analytics_agent.logging_config import (
    AuditEvent,
    configure_logging,
    resolve_app_version,
)
from cs2_analytics_agent.operations import build_operational_health
from cs2_analytics_agent.planner import MetricPlanner, MetricResultExecutor
from cs2_analytics_agent.query_engine import QueryEngineError, QueryEngineTimeoutError
from cs2_analytics_agent.settings import (
    _DEV_ENVIRONMENTS,
    SessionContextSettings,
    Settings,
    get_settings,
)
from cs2_metric_compiler.compiler import (
    MetricCompilationError,
    MetricSqlCompiler,
)
from cs2_metric_compiler.compiler_fingerprint import COMPILER_SOURCE_CHECKSUM
from cs2_metric_compiler.validator import MetricValidationError
from cs2_metric_contracts.contracts import (
    MAX_QUESTION_LEN,
    MAX_SESSION_ACTOR_LEN,
    MAX_SESSION_TURN_COUNT,
    DashboardDesignRequest,
    DashboardPreviewRequest,
    ErrorKind,
    MetricQuery,
    RedactedError,
    SafetyClassification,
    SessionContext,
    SessionTurn,
    new_id,
)
from cs2_semantic_registry import (
    SemanticRegistryError,
    get_registry,
)

__all__ = ["LazyQueryEngineExecutor", "PlannerFactory", "app", "create_app"]

_LOCAL_HOSTS = {"127.0.0.1", "::1", "localhost", "testclient"}

# Never a *served* version -- `_install_lazy_openapi_version` (below)
# always overwrites `app.version` before any OpenAPI schema is built, so this
# placeholder only exists in the instant between `FastAPI(...)` construction
# and that first schema build; no request handler can observe it.
_UNRESOLVED_OPENAPI_VERSION_PLACEHOLDER = "unresolved"


class AskRequest(BaseModel):
    """Request schema for the governed natural-language /ask endpoint.

    Follow-up / conversation semantics are EXPLICIT: the client passes prior
    turn context in ``prior_context`` on each request.  The server does NOT
    maintain a server-side session store between requests — there is no hidden
    long-term memory.  To start a fresh interaction, omit ``prior_context`` or
    set ``clear_session=true``.

    Context bounding: the server enforces ``SessionContextSettings`` limits
    (``max_turns_per_request`` and ``max_total_context_chars``).  Any turns
    beyond those limits are silently dropped before the planner receives them.
    Individual turn content is bounded by ``MAX_QUESTION_LEN`` (2000 chars)
    enforced by the ``SessionTurn`` contract.  The list itself is bounded by
    ``MAX_SESSION_TURN_COUNT`` (20 turns) at the schema level.
    """

    question: str = Field(min_length=1, max_length=MAX_QUESTION_LEN)
    session_id: str | None = Field(default=None, min_length=1, max_length=MAX_SESSION_ACTOR_LEN)
    actor_id: str | None = Field(default=None, min_length=1, max_length=MAX_SESSION_ACTOR_LEN)
    clear_session: bool = False
    # Explicit prior-turn context for follow-up questions.
    # Each turn carries a bounded content_redacted field (MAX_QUESTION_LEN).
    # The server applies additional per-request limits via SessionContextSettings.
    prior_context: list[SessionTurn] = Field(
        default_factory=list,
        max_length=MAX_SESSION_TURN_COUNT,
        description=(
            "Visible prior conversation turns for follow-up context. "
            "Bounded by MAX_SESSION_TURN_COUNT at the schema level and further "
            "by session_context.max_turns_per_request and max_total_context_chars "
            "at runtime. Omit or send clear_session=true to start a fresh interaction."
        ),
    )


class WebLoginRequest(BaseModel):
    api_key: str = Field(min_length=1, max_length=4096)


class DashboardToolRunner(Protocol):
    def design(self, request: DashboardDesignRequest) -> Any:
        """Design a governed dashboard from a typed request."""


def _install_lazy_openapi_version(app: FastAPI) -> None:
    """Defer resolving the OpenAPI document's `version` field to first schema build.

    AC1 requires `resolve_app_version()` to never run at import time, mirroring
    `resolve_build_sha()`. `create_app()` currently runs eagerly at module
    import (`app = create_app()` in this file), so calling
    `resolve_app_version()` directly inside `create_app()` would transitively
    call it at import too. Instead `app.openapi` is overridden so the actual
    resolve happens the first time FastAPI needs to *build* the schema (the
    first `/openapi.json` request, or an explicit `app.openapi()` call) --
    never merely from constructing or importing the app. `resolve_app_version()`
    is itself `@cache`d, so every later build (and every later call here) is free.

    This WRAPS FastAPI's own bound ``app.openapi``
    method rather than re-deriving the schema via a hand-rolled
    ``get_openapi(...)`` call restating every constructor kwarg. Re-deriving
    was correct today but brittle: a future FastAPI version adding a new
    schema input would silently be dropped from this copy. Capturing and
    delegating to the ORIGINAL bound method means FastAPI's own builder (and
    its own `if not self.openapi_schema` cache check) is what actually runs;
    this wrapper's only job is setting `app.version` immediately before that
    first delegated call.
    """
    original_openapi = app.openapi

    def _openapi_with_resolved_version() -> dict[str, Any]:
        if app.openapi_schema is None:
            app.version = resolve_app_version().version
        return original_openapi()

    app.openapi = _openapi_with_resolved_version  # type: ignore[method-assign]


def create_app(
    settings: Settings | None = None,
    *,
    planner: MetricPlanner | None = None,
    dashboard_tool: DashboardToolRunner | None = None,
    planner_factory: PlannerFactory | None = None,
    executor: MetricResultExecutor | None = None,
) -> FastAPI:
    active_settings = settings or get_settings()
    configure_logging(active_settings.observability)
    # Push Settings.retrieval match-score knobs into the registry
    # singleton BEFORE anything below can build it -- create_app itself reaches
    # get_registry() eagerly (dashboard tool / planner wiring), and this module
    # calls create_app() at MODULE SCOPE, so a configure placed anywhere later
    # (e.g. a lifespan hook) would hit configure_registry's fail-loud
    # post-build guard. This is THE API seam for registry configuration.
    configure_registry_from_settings(active_settings.retrieval)

    # Canonical (API-form) executor: composition.build_executor wires the
    # in-process result cache (when Settings.cache enables it), environment,
    # and health-diagnostic cap identically across every governed surface.
    # Callers may pass their own ``executor`` (e.g. in tests) to skip this.
    default_executor = executor or build_executor(active_settings)
    active_dashboard_tool = dashboard_tool or _build_dashboard_tool(active_settings)

    # App-level concurrency guard: bound the number of queries that may
    # run concurrently across /query and /ask.  The limit is configurable via
    # CS2_AGENT_QUERY_ENGINE__MAX_CONCURRENT_QUERIES (default 10).  When the semaphore
    # cannot be acquired immediately the request receives a typed 503 rather than queueing.
    _max_concurrent = active_settings.query_engine.max_concurrent_queries
    _query_semaphore: BoundedSemaphore | None = (
        BoundedSemaphore(_max_concurrent) if _max_concurrent > 0 else None
    )

    # Per-identity inbound rate limit: bounds how often ONE caller
    # may hit the billable LLM routes (/ask always; /dashboards/design when
    # security.rate_limit_scope='ask_and_dashboard'), independent of the
    # concurrency guard above. Constructed unconditionally (cheap, in-memory)
    # -- security.rate_limit_enabled gates whether _rate_limit_response ever
    # calls it, so disabling the flag restores earlier behavior exactly.
    _rate_limiter = FixedWindowRateLimiter(
        max_requests=active_settings.security.rate_limit_max_requests,
        window_seconds=active_settings.security.rate_limit_window_seconds,
        # Resolved once here (composition), not
        # read as a module global deep inside the limiter's hot sweep path.
        sweep_threshold=active_settings.security.rate_limit_sweep_threshold,
    )
    # The identity-derivation HMAC key's version is
    # resolved ONCE here from SecuritySettings (rather than baked into a
    # module constant) and threaded down into every identity_for_request()
    # call below -- never re-derived per request.
    _identity_hmac_key = identity_hmac_key(
        active_settings.security.rate_limit_identity_hmac_key_version
    )

    # Gate API docs (Swagger UI, ReDoc, OpenAPI schema) based on environment.
    # In local/test environments docs are always enabled for development convenience.
    # In staging/production docs are disabled by default; they can be re-enabled
    # explicitly by setting CS2_AGENT_SECURITY__ENABLE_API_DOCS=true (e.g., for a
    # temporarily-exposed staging instance with an operator behind API key auth).
    enable_api_docs = _resolve_enable_api_docs(active_settings)
    if enable_api_docs:
        docs_url: str | None = "/docs"
        redoc_url: str | None = "/redoc"
        openapi_url: str | None = "/openapi.json"
    else:
        docs_url = None
        redoc_url = None
        openapi_url = None

    # This is the OpenAPI document's `version` field (Swagger UI /
    # ReDoc / openapi.json), NOT the `/health` endpoint -- surfacing the
    # resolved version there is a NON-GOAL owned by a sibling task.
    # `resolve_app_version()` is `@cache`d and must NEVER run at import time
    # (AC1) or at `create_app()`-construction time -- `create_app()` itself
    # already runs eagerly at import via the module-level `app = create_app()`
    # below, so resolving the version here would transitively resolve it at
    # import too. Instead the version is a placeholder at construction and is
    # deferred all the way to first OpenAPI *schema build* (the first
    # `/openapi.json` request, or an explicit `app.openapi()` call) via
    # `_install_lazy_openapi_version` below; `resolve_app_version()`'s own
    # `@cache` keeps every subsequent build free.
    app = FastAPI(
        title=active_settings.app_name,
        version=_UNRESOLVED_OPENAPI_VERSION_PLACEHOLDER,
        docs_url=docs_url,
        redoc_url=redoc_url,
        openapi_url=openapi_url,
    )
    _install_lazy_openapi_version(app)
    app.add_exception_handler(HTTPException, _http_exception_handler)

    # Wire CORS middleware only when explicitly enabled via cors_enabled=True.
    # The allowed_origins setting controls which origins are permitted.
    # CORS is intentionally disabled by default; enable it only when a cross-origin
    # SPA or client needs access and the origin list is intentionally configured.
    if active_settings.security.cors_enabled:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(active_settings.security.allowed_origins),
            allow_credentials=True,
            allow_methods=list(active_settings.security.cors_allow_methods),
            allow_headers=list(active_settings.security.cors_allow_headers),
        )

    def auth_guard(
        request: Request,
        x_api_key: Annotated[str | None, Header(alias="x-api-key")] = None,
        authorization: Annotated[str | None, Header()] = None,
    ) -> None:
        _authorize_request(active_settings, request, x_api_key, authorization)

    protected = [Depends(auth_guard)]

    @app.get("/", include_in_schema=False)
    def web_login_page() -> Response:
        return _serve_web_asset("login.html")

    @app.get("/app", include_in_schema=False)
    def web_app_root() -> RedirectResponse:
        return RedirectResponse(url="/app/", status_code=307)

    @app.get("/app/{asset_path:path}", include_in_schema=False)
    def web_app(
        request: Request,
        asset_path: str,
        x_api_key: Annotated[str | None, Header(alias="x-api-key")] = None,
        authorization: Annotated[str | None, Header()] = None,
    ) -> Response:
        auth_error = _authorization_error(active_settings, request, x_api_key, authorization)
        if auth_error is not None:
            if auth_error.status_code in {401, 403}:
                return RedirectResponse(url="/", status_code=303)
            raise auth_error
        return _serve_web_asset(_web_app_asset_path(asset_path))

    @app.get("/web/session", include_in_schema=False)
    def web_session(
        request: Request,
    ) -> dict[str, Any]:
        return {
            "authenticated": _request_has_valid_session_cookie(active_settings, request),
            "app_path": "/app/",
        }

    @app.post("/web/login", include_in_schema=False)
    def web_login(payload: WebLoginRequest) -> JSONResponse:
        configured = active_settings.security.api_key
        if configured is None:
            raise _http_error(
                500,
                configuration_error(
                    "Web login requires a configured API key for this deployment."
                ),
            )
        if not _secret_matches(configured, payload.api_key):
            raise _http_error(
                401,
                RedactedError(
                    kind=ErrorKind.UNSAFE_REQUEST,
                    message_redacted="Valid API key is required.",
                    safety_classification=SafetyClassification.UNSAFE,
                ),
            )
        response = JSONResponse(content={"authenticated": True, "app_path": "/app/"})
        response.set_cookie(
            key=active_settings.security.web_session_cookie_name,
            value=_create_session_cookie(active_settings),
            httponly=True,
            max_age=active_settings.security.web_session_max_age_seconds,
            path="/",
            samesite=active_settings.security.web_session_same_site,
            secure=_session_cookie_secure(active_settings),
        )
        return response

    @app.post("/web/logout", include_in_schema=False)
    def web_logout() -> JSONResponse:
        response = JSONResponse(content={"authenticated": False, "app_path": "/app/"})
        response.delete_cookie(
            key=active_settings.security.web_session_cookie_name,
            path="/",
        )
        return response

    @app.get("/health", dependencies=protected)
    def health(
        external_checks: bool = Query(
            default=False,
            description="Run query-engine connectivity and semantic-contract checks.",
        ),
    ) -> dict[str, Any]:
        return build_operational_health(
            active_settings,
            run_external_checks=external_checks,
        ).model_dump(mode="json")

    @app.get("/metrics", dependencies=protected)
    def list_metrics(family: str | None = None) -> dict[str, Any]:
        registry = get_registry()
        include_staged = active_settings.semantic_registry.include_staged_metrics
        return {
            "metrics": [
                metric.model_dump(mode="json")
                for metric in registry.list_metrics(
                    family,
                    include_staged=include_staged,
                )
            ],
            "registry": registry.metadata_for_profile(include_staged=include_staged).model_dump(
                mode="json"
            ),
            "status": "ok",
        }

    @app.get("/metrics/{name}", dependencies=protected, response_model=None)
    def explain_metric(name: str) -> JSONResponse | dict[str, Any]:
        if not name.strip():
            return _error_response(unsupported_request_error("metric name is required"), 400)
        registry = get_registry()
        try:
            metric = registry.get_metric(
                name,
                include_staged=active_settings.semantic_registry.include_staged_metrics,
            )
        except SemanticRegistryError as error:
            return JSONResponse(status_code=404, content=registry_error_payload(error))
        return {
            "metric": metric.model_dump(mode="json"),
            "registry": registry.metadata_for_profile(
                include_staged=active_settings.semantic_registry.include_staged_metrics
            ).model_dump(mode="json"),
            "status": "ok",
        }

    @app.post("/query", dependencies=protected, response_model=None)
    def run_query(request: Request, query: MetricQuery) -> JSONResponse | dict[str, Any]:
        started = time.perf_counter()
        request_id = _request_id_from_request(active_settings, request)
        safety_error = metric_query_safety_error(query)
        if safety_error is not None:
            # Unified with mcp.py's byte-identical run_metric_query
            # request_refused site (Category (a): MetricQuery is
            # unconditionally in scope -- already parsed by FastAPI/pydantic,
            # ahead of registry validation).
            audit.log_query_refused(
                active_settings.observability,
                request_id=request_id,
                query=query,
                safety_error=safety_error,
                started=started,
                route="query",
                registry=get_registry(),
            )
            return _error_response(safety_error, 400)
        # Concurrency guard: acquire semaphore before executing; reject immediately if saturated.
        if _query_semaphore is not None and not _query_semaphore.acquire(blocking=False):
            audit.log_query_failure(
                active_settings.observability,
                request_id=request_id,
                query=query,
                started=started,
                route="query",
                registry=get_registry(),
                reason="query concurrency limit reached",
            )
            return _error_response(
                query_engine_error(
                    "Query concurrency limit reached. Try again shortly.",
                    retryable=True,
                ),
                503,
            )
        try:
            # Decided after an earlier review deferred it: NO
            # cache_settings here, deliberately. A compiled-query-cache HIT
            # skips the policy-dependent validation inside _compile_uncached,
            # and the cache key does not fingerprint the validation policy --
            # wiring this direct-compile surface to the process-global cache
            # would let an entry cached under the dashboard profile
            # (require_time_window=False) satisfy a /query request the query
            # profile must refuse. Wire only after the key carries a policy
            # fingerprint.
            compiled, _ = MetricSqlCompiler(
                dialect=active_settings.query_engine.dialect,
                include_staged_metrics=active_settings.semantic_registry.include_staged_metrics,
                policy=build_validation_policy(active_settings.validation.query),
            ).compile(query)
            result = default_executor.execute(compiled)
        except SemanticRegistryError as error:
            audit.log_query_failure(
                active_settings.observability,
                request_id=request_id,
                query=query,
                started=started,
                route="query",
                registry=get_registry(),
                reason=str(error),
            )
            return JSONResponse(status_code=400, content=registry_error_payload(error))
        except (MetricValidationError, MetricCompilationError) as error:
            audit.log_query_failure(
                active_settings.observability,
                request_id=request_id,
                query=query,
                started=started,
                route="query",
                registry=get_registry(),
                reason=error.error.message_redacted,
                safety_classification=error.error.safety_classification,
            )
            return _error_response(error.error, 400)
        except QueryEngineTimeoutError as error:
            audit.log_query_failure(
                active_settings.observability,
                request_id=request_id,
                query=query,
                started=started,
                route="query",
                registry=get_registry(),
                reason=str(error),
            )
            return _error_response(
                query_engine_error(
                    str(error),
                    diagnostic=error.diagnostic,
                ),
                503,
            )
        except QueryEngineError as error:
            audit.log_query_failure(
                active_settings.observability,
                request_id=request_id,
                query=query,
                started=started,
                route="query",
                registry=get_registry(),
                reason=str(error),
            )
            return _error_response(
                query_engine_error(str(error), diagnostic=error.diagnostic),
                503,
            )
        finally:
            if _query_semaphore is not None:
                _query_semaphore.release()

        # Unified with mcp.py's byte-identical run_metric_query
        # query_executed site (Category (a): MetricQuery unconditionally in
        # scope).
        audit.log_query_executed(
            active_settings.observability,
            request_id=request_id,
            query=query,
            compiled=compiled,
            result=result,
            started=started,
            route="query",
            registry=get_registry(),
        )
        return {
            "status": "answered",
            "request_id": request_id,
            "query_id": query.query_id,
            "result": result.model_dump_client_safe(),
        }

    def _ask_rate_limit_check(
        http_request: Request,
        request: AskRequest,
        x_api_key: Annotated[str | None, Header(alias="x-api-key")] = None,
        authorization: Annotated[str | None, Header()] = None,
    ) -> JSONResponse | None:
        return _rate_limit_response(
            active_settings,
            _rate_limiter,
            applies=True,
            x_api_key=x_api_key,
            authorization=authorization,
            actor_id=request.actor_id,
            session_id=request.session_id,
            request=http_request,
            hmac_key=_identity_hmac_key,
        )

    @app.post("/ask", dependencies=protected, response_model=None)
    def ask(
        http_request: Request,
        request: AskRequest,
        # B008 suppressed below: FastAPI requires Depends() as a literal
        # default value to register a sub-dependency on this endpoint --
        # Annotated[..., Depends(...)] silently drops a NESTED-closure
        # dependency reference under this module's `from __future__ import
        # annotations` (the deferred annotation string cannot resolve a local
        # closure name via get_type_hints), so the classic default-value form
        # is required here, not a style choice.
        rate_limited: JSONResponse | None = Depends(_ask_rate_limit_check),  # noqa: B008
    ) -> JSONResponse | dict[str, Any]:
        # Rate-limit check precedes the concurrency-semaphore
        # acquire below -- a rate-limited caller must never consume a
        # concurrency slot.
        if rate_limited is not None:
            return rate_limited
        started = time.perf_counter()
        request_id = _request_id_from_request(active_settings, http_request)
        session_context = _session_context_from_request(
            request, session_settings=active_settings.session_context
        )
        active_planner = planner or _build_planner(
            active_settings,
            default_executor,
            planner_factory,
        )
        # Concurrency guard: acquire semaphore before executing; reject immediately if saturated.
        if _query_semaphore is not None and not _query_semaphore.acquire(blocking=False):
            audit.emit_audit_event(
                AuditEvent(
                    event_type="query_failed",
                    status="failed",
                    request_id=request_id,
                    route="ask",
                    # Same process-wide constant as the /query
                    # route's query_failed sibling, for audit-trail symmetry.
                    compiler_checksum=COMPILER_SOURCE_CHECKSUM,
                    refusal_reason="query concurrency limit reached",
                    timing_ms=audit.elapsed_ms(started),
                    # Category (c): no MetricQuery is ever constructed on this
                    # path -- rejected before the planner runs.
                    registry_checksum=get_registry().checksum,
                    registry_version=get_registry().version,
                ),
                active_settings.observability,
            )
            return JSONResponse(
                status_code=503,
                content=error_payload(
                    query_engine_error(
                        "Query concurrency limit reached. Try again shortly.",
                        retryable=True,
                    )
                ),
            )
        try:
            result = active_planner.ask(request.question, session_context=session_context)
        finally:
            if _query_semaphore is not None:
                _query_semaphore.release()
        # Prefer the planner's own request id for correlation once available.
        request_id = result.request_id or request_id
        # AC5: log context presence without dumping user text.
        audit.log_session_context_presence(
            active_settings.observability,
            session_context,
            request_id=request_id,
        )
        audit.log_planner_result(
            active_settings.observability,
            result,
            started,
            route="ask",
            fallback_request_id=request_id,
        )
        return _planner_response(
            result,
            session_context.session_id if session_context else None,
            active_settings,
        )

    def _dashboard_rate_limit_check(
        http_request: Request,
        x_api_key: Annotated[str | None, Header(alias="x-api-key")] = None,
        authorization: Annotated[str | None, Header()] = None,
    ) -> JSONResponse | None:
        # DashboardDesignRequest carries no actor_id/session_id
        # (contracts.py) -- identity collapses straight from hashed
        # credential to host. No semaphore guards this route, so this is
        # the only inbound-cost control it has.
        return _rate_limit_response(
            active_settings,
            _rate_limiter,
            applies=active_settings.security.rate_limit_scope == "ask_and_dashboard",
            x_api_key=x_api_key,
            authorization=authorization,
            actor_id=None,
            session_id=None,
            request=http_request,
            hmac_key=_identity_hmac_key,
        )

    @app.post("/dashboards/design", dependencies=protected, response_model=None)
    def design_dashboard(
        request: DashboardDesignRequest,
        rate_limited: JSONResponse | None = Depends(_dashboard_rate_limit_check),  # noqa: B008
    ) -> JSONResponse | dict[str, Any]:
        if rate_limited is not None:
            return rate_limited
        started = time.perf_counter()
        result = active_dashboard_tool.design(request)
        # DashboardDesignTool.design() short-circuits to a bare
        # opaque string for an admission-time hostile-input reject (see
        # dashboard_tool._hostile_input_reason) -- detect that case here and
        # respond with a generic-failure status BEFORE routing through
        # _dashboard_design_response/dashboard_design_result_payload, which
        # assume a typed DashboardDesignRunResult and would otherwise never
        # see this path. Mirrors planner_status_codes["input_rejected"] (500,
        # not 400) so the HTTP status stays as opaque as the body.
        if isinstance(result, str):
            # This was the only unaudited HTTP execution route --
            # even a hostile-input reject emitted NOTHING. Mirrors /ask's
            # `input_rejected` event. Category (c): the hostile-input check
            # runs before DashboardDesignTool.design() ever builds a
            # prompt_context, so no registry-scoped result exists yet --
            # fall back to the live registry's own checksum. Unlike /ask's
            # PlannerRunResult.hostile_input_reason, DashboardDesignTool
            # does not surface the specific per-field reason code
            # (marker_run/non_ascii/...) to this caller, so this records a
            # coarse constant instead of that granular value.
            # Unified with mcp.py's byte-identical
            # suggest_clarification input_rejected site.
            audit.log_input_rejected(
                active_settings.observability,
                request_id=request.request_id,
                started=started,
                route="dashboards/design",
                registry=get_registry(),
                hostile_input_reason="hostile_input_rejected",
            )
            return JSONResponse(status_code=500, content={"message": result})
        audit.log_dashboard_design_result(active_settings.observability, result, started)
        return _dashboard_design_response(result, active_settings)

    preview_service = DashboardPreviewService(
        executor=default_executor,
        registry=get_registry(),
        include_staged_metrics=active_settings.semantic_registry.include_staged_metrics,
        policy=build_validation_policy(active_settings.validation.dashboard),
    )

    @app.post("/dashboards/preview", dependencies=protected, response_model=None)
    def preview_dashboard(
        http_request: Request,
        request: DashboardPreviewRequest,
    ) -> JSONResponse | dict[str, Any]:
        started = time.perf_counter()
        request_id = _request_id_from_request(active_settings, http_request)
        result = preview_service.preview(request)
        audit.log_dashboard_preview(
            active_settings.observability, result, started, request_id=request_id
        )
        return dashboard_preview_payload(result)

    return app


def _build_planner(
    settings: Settings,
    executor: MetricResultExecutor,
    planner_factory: PlannerFactory | None,
) -> MetricPlanner:
    return build_planner(settings, executor, planner_factory=planner_factory)


def _build_dashboard_tool(settings: Settings) -> DashboardDesignTool:
    return DashboardDesignTool(
        provider_settings=settings.dashboard_provider,
        registry=get_registry(),
        policy=build_validation_policy(settings.validation.dashboard),
        dashboard_context_limit=settings.retrieval.dashboard_context_limit,
        hostile_input_rejection=settings.security.hostile_input_rejection,
        hostile_input_marker_run_len=settings.security.hostile_input_marker_run_len,
        hostile_input_reject_non_ascii=settings.security.hostile_input_reject_non_ascii,
        # Thread the opaque-message text from
        # SecuritySettings instead of DashboardDesignTool reading the module
        # constant directly.
        generic_opaque_message=settings.security.generic_opaque_message,
    )


def _session_context_from_request(
    request: AskRequest,
    session_settings: SessionContextSettings | None = None,
) -> SessionContext | None:
    """Build a bounded, visible SessionContext from an AskRequest.

    Returns None when:
    - ``clear_session`` is True (explicit reset), OR
    - no session identification and no prior context were supplied.

    When session context settings are disabled (``session_settings.enabled=False``),
    prior_context is discarded and the function behaves as if no context was sent.

    Prior turns are bounded in two passes:
    1. Turn COUNT is capped to ``max_turns_per_request`` (oldest-first drop).
    2. Aggregate CHARACTER budget is enforced by summing content lengths and
       dropping oldest turns that exceed ``max_total_context_chars``.

    These bounds are applied BEFORE the SessionContext is constructed so the
    planner never sees turns beyond the configured limits.
    """
    if request.clear_session:
        return None

    has_identity = request.session_id is not None or request.actor_id is not None
    has_prior = bool(request.prior_context)

    if not has_identity and not has_prior:
        return None

    # If context is globally disabled, discard any prior turns and return None
    # unless the client supplied session identity (so audit trail still works).
    active_settings = session_settings or SessionContextSettings()
    if not active_settings.enabled:
        if not has_identity:
            return None
        return SessionContext(
            session_id=request.session_id or SessionContext().session_id,
            actor_id=request.actor_id,
            visible_turns=[],
        )

    # Bound: apply turn-count cap (keep the most recent N turns).
    turns = list(request.prior_context)
    max_turns = active_settings.max_turns_per_request
    if len(turns) > max_turns:
        turns = turns[-max_turns:]

    # Bound: apply aggregate character budget (drop oldest turns first).
    max_chars = active_settings.max_total_context_chars
    total_chars = sum(len(turn.content_redacted) for turn in turns)
    while turns and total_chars > max_chars:
        dropped = turns.pop(0)
        total_chars -= len(dropped.content_redacted)

    return SessionContext(
        session_id=request.session_id or SessionContext().session_id,
        actor_id=request.actor_id,
        visible_turns=turns,
    )


def _planner_response(
    result: Any, session_id: str | None, settings: Settings
) -> JSONResponse | dict[str, Any]:
    payload = planner_result_payload(result, session_id=session_id)
    # Status map externalized to Settings: see
    # InterfaceSettings.planner_status_codes; defaults are byte-for-byte
    # identical to the earlier inline literal dict.
    status_code = settings.interfaces.planner_status_codes[result.status]
    if status_code == 200:
        return payload
    return JSONResponse(status_code=status_code, content=payload)


def _dashboard_design_response(result: Any, settings: Settings) -> JSONResponse | dict[str, Any]:
    payload = dashboard_design_result_payload(result)
    # Status map externalized to Settings: see
    # InterfaceSettings.dashboard_status_codes; defaults are byte-for-byte
    # identical to the earlier inline literal dict.
    status_code = settings.interfaces.dashboard_status_codes[result.status]
    if status_code == 200:
        return payload
    return JSONResponse(status_code=status_code, content=payload)


# ---------------------------------------------------------------------------
# Authorization policies (per auth_mode strategy dispatch)
# ---------------------------------------------------------------------------
#
# Each auth mode's accept/reject logic lives behind one common policy interface
# (:class:`_AuthPolicy`).  ``_authorization_error`` selects the policy for
# ``settings.security.auth_mode`` and delegates to it; adding or altering a mode
# is a localized change (one policy + one registry entry) with no edits to the
# other modes' branches.
#
# Two shared building blocks compose the policies, and the distinction between
# them is preserved exactly — a policy never collapses one into the other:
#   * ``_api_key_authorization_error`` — the secret-based API-key (or
#     web-session-cookie) credential requirement: 500 (no key configured),
#     401 (bad/absent credential), or None (authorized).
#   * ``_local_only_gate_error`` — the ``local_only`` network-listener gate:
#     403 for a non-local client, or None otherwise.


@dataclass(frozen=True)
class _AuthContext:
    """Immutable bundle of the inputs an auth policy decides on."""

    settings: Settings
    request: Request
    x_api_key: str | None
    authorization: str | None


class _AuthPolicy(Protocol):
    """Common interface for a single auth mode's authorization decision."""

    def requires_api_key(self, settings: Settings) -> bool:
        """Whether this mode enforces API-key auth in ``settings``' environment."""

    def authorization_error(self, ctx: _AuthContext) -> HTTPException | None:
        """Return an HTTPException to reject the request, or None to allow it."""


class _ApiKeyPolicy:
    """auth_mode='api_key': always require a valid API key (or web session).

    The API key is mandatory in every environment; the ``local_only`` network
    gate is NOT a substitute and is not consulted in this mode.
    """

    def requires_api_key(self, settings: Settings) -> bool:
        return True

    def authorization_error(self, ctx: _AuthContext) -> HTTPException | None:
        return _api_key_authorization_error(ctx)


class _TrustedLocalPolicy:
    """auth_mode='trusted_local': the local-only network check is the sole gate.

    No API key is ever required; authorization succeeds unless ``local_only`` is
    set and the client is non-local.  Rejected by
    ``Settings._validate_production_auth`` in staging/production, so this path is
    reached only in local/test environments.
    """

    def requires_api_key(self, settings: Settings) -> bool:
        return False

    def authorization_error(self, ctx: _AuthContext) -> HTTPException | None:
        return _local_only_gate_error(ctx)


class _EnvironmentGatedPolicy:
    """auth_mode='local' or 'disabled': require an API key on exposed deployments.

    In staging/production (non-dev) the deployment could be externally reachable,
    so an API key is mandatory — ``local_only`` is a network-listener constraint,
    not an authentication mechanism.  In local/test the sole gate is the
    ``local_only`` host check.  This also serves as the default policy for any
    auth_mode not explicitly mapped, matching the prior fall-through semantics.
    """

    def requires_api_key(self, settings: Settings) -> bool:
        return settings.environment not in _DEV_ENVIRONMENTS

    def authorization_error(self, ctx: _AuthContext) -> HTTPException | None:
        if self.requires_api_key(ctx.settings):
            return _api_key_authorization_error(ctx)
        return _local_only_gate_error(ctx)


# The default governs 'local'/'disabled' and any auth_mode not explicitly mapped,
# matching the prior fall-through in _requires_api_key (a non-'api_key',
# non-'trusted_local' mode is API-key-gated only outside dev environments).
_DEFAULT_AUTH_POLICY: _AuthPolicy = _EnvironmentGatedPolicy()

_AUTH_POLICIES: dict[str, _AuthPolicy] = {
    "api_key": _ApiKeyPolicy(),
    "trusted_local": _TrustedLocalPolicy(),
    "local": _DEFAULT_AUTH_POLICY,
    "disabled": _DEFAULT_AUTH_POLICY,
}


def _auth_policy_for(auth_mode: str) -> _AuthPolicy:
    return _AUTH_POLICIES.get(auth_mode, _DEFAULT_AUTH_POLICY)


def _authorize_request(
    settings: Settings,
    request: Request,
    x_api_key: str | None,
    authorization: str | None,
) -> None:
    auth_error = _authorization_error(settings, request, x_api_key, authorization)
    if auth_error is not None:
        raise auth_error


def _authorization_error(
    settings: Settings,
    request: Request,
    x_api_key: str | None,
    authorization: str | None,
) -> HTTPException | None:
    policy = _auth_policy_for(settings.security.auth_mode)
    ctx = _AuthContext(
        settings=settings,
        request=request,
        x_api_key=x_api_key,
        authorization=authorization,
    )
    return policy.authorization_error(ctx)


def _api_key_authorization_error(ctx: _AuthContext) -> HTTPException | None:
    """Secret-based API-key (or web-session-cookie) credential check.

    Returns 500 when no API key is configured, 401 when the supplied credential
    is absent/invalid and no valid session cookie is present, and None when the
    request is authorized.
    """
    settings = ctx.settings
    configured = settings.security.api_key
    if configured is None:
        return _http_error(
            500,
            configuration_error(
                "API key auth is required for this deployment but no API key is configured."
            ),
        )
    supplied = ctx.x_api_key or _bearer_token(ctx.authorization)
    if supplied is not None and _secret_matches(configured, supplied):
        return None
    if _request_has_valid_session_cookie(settings, ctx.request):
        return None
    return _http_error(
        401,
        RedactedError(
            kind=ErrorKind.UNSAFE_REQUEST,
            message_redacted="Valid API key is required.",
            safety_classification=SafetyClassification.UNSAFE,
        ),
    )


def _local_only_gate_error(ctx: _AuthContext) -> HTTPException | None:
    """``local_only`` network-listener gate: 403 for a non-local client, else None."""
    settings = ctx.settings
    if settings.security.local_only and not _is_local_request(ctx.request):
        return _http_error(403, unsafe_request_error("Local-only API access is required."))
    return None


def _requires_api_key(settings: Settings) -> bool:
    """Return True if this request must be authenticated with an API key.

    Delegates to the per-mode auth policy so the requires-key decision has a
    single source of truth.  Staging and production always require an API key
    for the 'local'/'disabled' modes (the deployment could be externally
    reachable) and for 'api_key' (which requires one in every environment);
    'trusted_local' never does and delegates the sole auth gate to the
    local-host IP check.  The 'local_only' flag does NOT bypass API-key auth: it
    only restricts the listening address at the Docker/nginx layer and is not a
    substitute for secret-based auth on an exposed deployment.
    """
    return _auth_policy_for(settings.security.auth_mode).requires_api_key(settings)


def _is_local_request(request: Request) -> bool:
    host = request.client.host if request.client is not None else ""
    return host in _LOCAL_HOSTS


def _bearer_token(authorization: str | None) -> str | None:
    if authorization is None:
        return None
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    return token


def _rate_limit_response(
    settings: Settings,
    limiter: FixedWindowRateLimiter,
    *,
    applies: bool,
    x_api_key: str | None,
    authorization: str | None,
    actor_id: str | None,
    session_id: str | None,
    request: Request,
    hmac_key: bytes,
) -> JSONResponse | None:
    """Return the 429 response if this request's identity is rate-limited.

    Returns None (proceed normally) when rate limiting is disabled, does
    not apply to this route under the configured scope, or the identity is
    still within its window. The identity precedence (hashed credential >
    actor/session > host) is delegated to
    rate_limit.identity_for_request -- this function only extracts the
    raw route-specific inputs and never keys anything on the raw secret
    itself. ``hmac_key`` is resolved ONCE at composition (``create_app``,
    from ``SecuritySettings.rate_limit_identity_hmac_key_version``), never
    re-derived per request.
    """
    if not settings.security.rate_limit_enabled or not applies:
        return None
    supplied_key = x_api_key or _bearer_token(authorization)
    identity = identity_for_request(
        api_key=supplied_key,
        actor_id=actor_id,
        session_id=session_id,
        host=request.client.host if request.client is not None else "",
        hmac_key=hmac_key,
    )
    decision = limiter.check(identity)
    if decision.allowed:
        return None
    return rate_limit_error(
        "Rate limit exceeded. Try again later.",
        retry_after_seconds=decision.retry_after_seconds,
    )


def _secret_matches(secret: Any, supplied: str) -> bool:
    expected = secret.get_secret_value()
    return hmac.compare_digest(expected.encode("utf-8"), supplied.encode("utf-8"))


def _request_has_valid_session_cookie(settings: Settings, request: Request) -> bool:
    configured = settings.security.api_key
    if configured is None:
        return False
    token = request.cookies.get(settings.security.web_session_cookie_name)
    if token is None:
        return False
    payload_token, separator, signature_token = token.partition(".")
    if not separator or not payload_token or not signature_token:
        return False
    expected_signature = hmac.new(
        _session_secret(settings),
        payload_token.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    try:
        supplied_signature = _urlsafe_b64decode(signature_token)
        payload_bytes = _urlsafe_b64decode(payload_token)
        payload = json.loads(payload_bytes)
    except (ValueError, json.JSONDecodeError):
        return False
    if not hmac.compare_digest(expected_signature, supplied_signature):
        return False
    issued_at = payload.get("iat")
    if not isinstance(issued_at, int):
        return False
    age_seconds = int(time.time()) - issued_at
    return 0 <= age_seconds <= settings.security.web_session_max_age_seconds


def _create_session_cookie(settings: Settings) -> str:
    payload = json.dumps(
        {"iat": int(time.time()), "scope": "web"},
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    payload_token = _urlsafe_b64encode(payload)
    signature = hmac.new(
        _session_secret(settings),
        payload_token.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    return f"{payload_token}.{_urlsafe_b64encode(signature)}"


def _session_secret(settings: Settings) -> bytes:
    configured = settings.security.api_key
    if configured is None:
        raise ValueError("session secret requires configured api key")
    return f"{settings.app_name}:web-session:{configured.get_secret_value()}".encode()


def _urlsafe_b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _urlsafe_b64decode(value: str) -> bytes:
    padding = "=" * (-len(value) % 4)
    return base64.urlsafe_b64decode(f"{value}{padding}")


def _session_cookie_secure(settings: Settings) -> bool:
    return settings.environment not in _DEV_ENVIRONMENTS and not settings.security.local_only


def _web_app_asset_path(asset_path: str) -> str:
    if not asset_path:
        return "app/index.html"
    normalized = PurePosixPath(asset_path.replace("\\", "/"))
    parts = normalized.parts
    if normalized.is_absolute() or ".." in parts:
        raise _http_error(404, unsupported_request_error("Static asset was not found."))
    candidate = "/".join(parts)
    if not candidate:
        return "app/index.html"
    if "." not in normalized.name:
        return "app/index.html"
    return f"app/{candidate}"


def _serve_web_asset(asset_path: str) -> Response:
    resource = resources.files("cs2_analytics_agent.web").joinpath("static").joinpath(asset_path)
    if not resource.is_file():
        raise _http_error(404, unsupported_request_error("Static asset was not found."))
    media_type = mimetypes.guess_type(asset_path)[0] or "application/octet-stream"
    return Response(content=resource.read_bytes(), media_type=media_type)


def _request_id_from_request(settings: Settings, request: Request) -> str:
    header_name = settings.observability.request_id_header
    return request.headers.get(header_name) or new_id("req")


def _resolve_enable_api_docs(settings: Settings) -> bool:
    """Derive whether FastAPI docs endpoints should be active.

    Explicit setting (CS2_AGENT_SECURITY__ENABLE_API_DOCS) always wins.
    When unset (None), defaults to True in local/test and False in staging/production.
    """
    if settings.security.enable_api_docs is not None:
        return settings.security.enable_api_docs
    return settings.environment in _DEV_ENVIRONMENTS


def _http_error(status_code: int, error: RedactedError) -> HTTPException:
    return HTTPException(status_code=status_code, detail=error_payload(error))


def _error_response(error: RedactedError, status_code: int) -> JSONResponse:
    return JSONResponse(status_code=status_code, content=error_payload(error))


async def _http_exception_handler(_request: Request, exc: Exception) -> JSONResponse:
    if isinstance(exc, HTTPException) and isinstance(exc.detail, dict) and "error" in exc.detail:
        return JSONResponse(status_code=exc.status_code, content=exc.detail)
    if isinstance(exc, HTTPException):
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})
    return JSONResponse(status_code=500, content={"detail": "internal server error"})


app = create_app()
