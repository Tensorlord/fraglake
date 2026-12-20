"""Optional MCP interface exposing only governed metric tools."""

from __future__ import annotations

import importlib
import json
import time
from collections.abc import Sequence
from typing import Any

from cs2_analytics_agent.composition import (
    build_executor,
    build_validation_policy,
    configure_registry_from_settings,
    metric_query_safety_error,
)
from cs2_analytics_agent.input_gate import (
    detect_hostile_chars,
    sanitize_free_text,
)
from cs2_analytics_agent.interfaces import audit
from cs2_analytics_agent.interfaces.api import AskRequest
from cs2_analytics_agent.interfaces.responses import (
    error_payload,
    query_engine_error,
    registry_error_payload,
    sanitized_clarification_payload,
    unsupported_request_error,
)
from cs2_analytics_agent.logging_config import AuditEvent, configure_logging
from cs2_analytics_agent.planner import (
    PLAYER_METRIC_SUGGESTIONS,
    TEAM_METRIC_SUGGESTIONS,
    ClarificationRequest,
    MetricResultExecutor,
)
from cs2_analytics_agent.query_engine import QueryEngineError, QueryEngineTimeoutError
from cs2_analytics_agent.settings import Settings, get_settings
from cs2_metric_compiler.compiler import MetricCompilationError, MetricSqlCompiler
from cs2_metric_compiler.compiler_fingerprint import COMPILER_SOURCE_CHECKSUM
from cs2_metric_compiler.validator import MetricValidationError
from cs2_metric_contracts.contracts import (
    MAX_CLARIFICATION_OPTION_COUNT,
    MetricQuery,
    SafetyClassification,
    new_id,
)
from cs2_semantic_registry import (
    MetricDefinition,
    SemanticMetricRegistry,
    SemanticRegistryError,
    get_registry,
)


class McpConfigurationError(RuntimeError):
    """Raised when the optional MCP server cannot be constructed locally."""


class SafeMetricMcpTools:
    """Testable implementation behind the MCP tool decorators."""

    def __init__(
        self,
        *,
        settings: Settings,
        executor: MetricResultExecutor,
        registry: SemanticMetricRegistry | None = None,
    ) -> None:
        self.settings = settings
        self.executor = executor
        self.registry = registry or get_registry()

    def _registry_metadata(self) -> dict[str, Any]:
        return self.registry.metadata_for_profile(
            include_staged=self.settings.semantic_registry.include_staged_metrics
        ).model_dump(mode="json")

    def list_metrics(self, family: str | None = None) -> dict[str, Any]:
        """List approved metrics and registry metadata."""
        return {
            "status": "ok",
            "metrics": [
                metric.model_dump(mode="json")
                for metric in self.registry.list_metrics(
                    _blank_to_none(family),
                    include_staged=self.settings.semantic_registry.include_staged_metrics,
                )
            ],
            "registry": self._registry_metadata(),
        }

    def explain_metric(self, name: str) -> dict[str, Any]:
        """Explain one approved metric or return a redaction-safe typed error."""
        if not name.strip():
            return error_payload(unsupported_request_error("metric name is required"))
        try:
            metric = self.registry.get_metric(
                name,
                include_staged=self.settings.semantic_registry.include_staged_metrics,
            )
        except SemanticRegistryError as error:
            return registry_error_payload(error)
        # The metric dump is user-visible through the MCP chat UI; the internal
        # formula_template (how the metric is computed) is deliberately NOT
        # exposed there -- the user sees the definition, not the formula.
        metric_payload = metric.model_dump(mode="json")
        metric_payload.pop("formula_template", None)
        return {
            "status": "ok",
            "metric": metric_payload,
            "registry": self._registry_metadata(),
        }

    def run_metric_query(self, query: MetricQuery) -> dict[str, Any]:
        """Compile and execute a validated structured metric query."""
        started = time.perf_counter()
        request_id = new_id("req")
        safety_error = metric_query_safety_error(query)
        if safety_error is not None:
            # Unified with api.py's byte-identical /query
            # request_refused site (Category (a): MetricQuery is
            # unconditionally in scope).
            audit.log_query_refused(
                self.settings.observability,
                request_id=request_id,
                query=query,
                safety_error=safety_error,
                started=started,
                route="mcp/run_metric_query",
                registry=self.registry,
            )
            return error_payload(safety_error)

        try:
            # NO cache_settings here, deliberately -- same reason
            # as interfaces/api.py's /query route: a compiled-query-cache HIT
            # skips policy-dependent validation and the cache key does not
            # fingerprint the validation policy, so wiring this surface would
            # risk cross-policy contamination with dashboard-profile entries.
            compiled, _ = MetricSqlCompiler(
                dialect=self.settings.query_engine.dialect,
                registry=self.registry,
                include_staged_metrics=self.settings.semantic_registry.include_staged_metrics,
                policy=build_validation_policy(self.settings.validation.query),
            ).compile(query)
            result = self.executor.execute(compiled)
        except SemanticRegistryError as error:
            self._log_query_failure(request_id, query, started, str(error))
            return registry_error_payload(error)
        except (MetricValidationError, MetricCompilationError) as error:
            self._log_query_failure(
                request_id,
                query,
                started,
                error.error.message_redacted,
                safety_classification=error.error.safety_classification,
            )
            return error_payload(error.error)
        except QueryEngineTimeoutError as error:
            self._log_query_failure(request_id, query, started, str(error))
            return error_payload(
                query_engine_error(
                    str(error),
                    diagnostic=error.diagnostic,
                )
            )
        except QueryEngineError as error:
            self._log_query_failure(request_id, query, started, str(error))
            return error_payload(query_engine_error(str(error), diagnostic=error.diagnostic))

        # Unified with api.py's byte-identical /query query_executed
        # site (Category (a): MetricQuery unconditionally in scope).
        audit.log_query_executed(
            self.settings.observability,
            request_id=request_id,
            query=query,
            compiled=compiled,
            result=result,
            started=started,
            route="mcp/run_metric_query",
            registry=self.registry,
        )
        return {
            "status": "answered",
            "query_id": query.query_id,
            "result": result.model_dump_client_safe(),
        }

    def _log_query_failure(
        self,
        request_id: str,
        query: MetricQuery,
        started: float,
        reason: str,
        *,
        safety_classification: SafetyClassification | None = None,
    ) -> None:
        """Delegate to the unified ``audit.log_query_failure`` builder.

        Kept as a thin instance method (rather than inlining the call at each
        of run_metric_query's four call sites) so this class still reads its
        OWN injected ``self.registry``, never the module-global registry.
        """
        audit.log_query_failure(
            self.settings.observability,
            request_id=request_id,
            query=query,
            started=started,
            route="mcp/run_metric_query",
            registry=self.registry,
            reason=reason,
            safety_classification=safety_classification,
        )

    def suggest_clarification(self, request: AskRequest) -> dict[str, Any] | str:
        """Suggest a local clarification without executing a query or calling a provider."""
        started = time.perf_counter()
        request_id = new_id("req")
        # Admission-time hostile-input reject (character classes only).
        # Short-circuits to the bare opaque message (no status/error detail,
        # no registry scan) -- matching the fully-opaque-channel contract
        # shared with /ask and the dashboard design tool.
        if self.settings.security.hostile_input_rejection == "reject":
            hostile_reason = detect_hostile_chars(
                request.question,
                marker_run_len=self.settings.security.hostile_input_marker_run_len,
                reject_non_ascii=self.settings.security.hostile_input_reject_non_ascii,
            )
            if hostile_reason is not None:
                # Close the audit-parity gap with /ask's
                # `input_rejected` event, unified with api.py's byte-identical
                # /dashboards/design input_rejected site. Category (c): no
                # MetricQuery is ever in scope for this tool, so attribute to
                # the live registry checksum, no metric_ids.
                audit.log_input_rejected(
                    self.settings.observability,
                    request_id=request_id,
                    started=started,
                    route="mcp/suggest_clarification",
                    registry=self.registry,
                    hostile_input_reason=hostile_reason,
                )
                # Read off the already-injected
                # ``self.settings`` (SecuritySettings.generic_opaque_message)
                # instead of the bare module constant -- default reproduces
                # input_gate.GENERIC_OPAQUE_MESSAGE byte-for-byte.
                return self.settings.security.generic_opaque_message

        scoped_context_limit = self.settings.retrieval.scoped_context_limit
        candidates = self.registry.scoped_context(
            query=request.question,
            limit=scoped_context_limit,
            include_staged=self.settings.semantic_registry.include_staged_metrics,
            # registry.scoped_context's fallback_to_all
            # default flipped to a *meaningful* True for requested-scope empty
            # scans (previously dead). This MCP clarification path is a local,
            # deterministic tool that must keep its explicit limit=5 and its
            # question-tailored _fallback_clarification_options(question)
            # branch reachable for an empty keyword scan -- opt out of the
            # full-catalog fallback here (mirrors dashboard_tool.py's
            # scoped_context call, which was already guarded).
            fallback_to_all=False,
        )
        metrics = tuple(candidates.metrics)
        options = [
            metric.id for metric in metrics
        ] or _fallback_clarification_options(request.question)
        # ``scoped_context_limit`` (settings.retrieval) is independently bounded
        # up to 200 and is NOT capped to MAX_CLARIFICATION_OPTION_COUNT -- it also
        # sizes the ungoverned ``candidate_metrics`` list returned above. Re-cap
        # the options fed into ClarificationRequest here so a scoped_context_limit
        # > MAX_CLARIFICATION_OPTION_COUNT with enough matching metrics can never
        # raise an unhandled pydantic.ValidationError at runtime.
        options = options[:MAX_CLARIFICATION_OPTION_COUNT]
        # Run question/reason through sanitize_free_text for parity
        # with DefaultAnswerComposer.compose_clarification -- both fields are
        # static today, but this keeps the MCP path defended the same way if
        # either ever becomes provider-/registry-derived.
        clarification = ClarificationRequest(
            question=sanitize_free_text(
                "Which approved metric and bounded time window should be used?"
            ),
            reason=sanitize_free_text(
                "MCP clarification is deterministic and only uses the approved metric catalog; "
                "it does not execute queries or inspect warehouse schemas."
            ),
            options=options,
        )
        # The outcome is audited, mirroring /ask's
        # `clarification_requested` event -- category (c), no metric_ids
        # (this tool only ever returns metric CANDIDATES, never a MetricQuery).
        # compiler_checksum is a process-wide constant (never dependent on an
        # actual compile having run), stamped here as on /ask's
        # clarification_requested outcome; the event contract requires it
        # (see logging_config._EVENT_FIELD_CONTRACTS).
        audit.emit_audit_event(
            AuditEvent(
                event_type="clarification_requested",
                status="clarification",
                request_id=request_id,
                route="mcp/suggest_clarification",
                compiler_checksum=COMPILER_SOURCE_CHECKSUM,
                timing_ms=audit.elapsed_ms(started),
                registry_checksum=self.registry.checksum,
                registry_version=self.registry.version,
            ),
            self.settings.observability,
        )
        return {
            "status": "clarification_requested",
            # Route through the same shared sanitization helper
            # planner_result_payload / dashboard_design_result_payload use,
            # not a raw model_dump -- question/reason/options are constants
            # today, but this keeps the MCP structured channel from silently
            # diverging if any of them ever become provider-/user-derived.
            "clarification": sanitized_clarification_payload(clarification),
            "registry": self._registry_metadata(),
            "candidate_metrics": [_metric_reference(metric) for metric in metrics],
            "request": {
                "session_id": request.session_id,
                "actor_id": request.actor_id,
                "clear_session": request.clear_session,
            },
        }

    def metric_catalog_resource(self) -> str:
        """Return safe metric catalog documentation as JSON text."""
        payload = {
            "title": "CS2 governed metric catalog",
            "registry": self._registry_metadata(),
            "metrics": [
                _metric_document(metric)
                for metric in (
                    self.registry.get_metric(summary.id)
                    for summary in self.registry.list_metrics(
                        include_staged=self.settings.semantic_registry.include_staged_metrics
                    )
                )
            ],
            "security": _security_summary(),
        }
        return _json_text(payload)

    def metric_examples_resource(self) -> str:
        """Return selected metric examples as JSON text."""
        selected: list[dict[str, Any]] = []
        seen_families: set[str] = set()
        for summary in self.registry.list_metrics(
            include_staged=self.settings.semantic_registry.include_staged_metrics
        ):
            if summary.family in seen_families:
                continue
            metric = self.registry.get_metric(summary.id)
            selected.append(
                {
                    "metric_id": metric.id,
                    "family": metric.family,
                    "examples": [example.model_dump(mode="json") for example in metric.examples],
                    "allowed_dimensions": list(metric.allowed_dimensions),
                    "grain": metric.grain,
                }
            )
            seen_families.add(summary.family)
        return _json_text(
            {
                "title": "Selected governed metric examples",
                "registry": self._registry_metadata(),
                "examples": selected,
            }
        )

    def security_notes_resource(self) -> str:
        """Return human-readable MCP security notes."""
        notes = [
            "# CS2 MCP Security Notes",
            "",
            "This MCP server exposes governed metric tools only.",
            "",
            "- Raw SQL is unavailable because clients must submit structured `MetricQuery` "
            "objects that are validated against the semantic registry.",
            "- Query execution goes through the deterministic compiler and bounded "
            "query-engine executor; only SQL hashes, provenance, caveats, and engine "
            "metadata are returned.",
            "- There is no warehouse browser, arbitrary table scan, DDL/DML, admin, or "
            "`execute_sql` tool.",
            "- Catalog resources document approved metrics, dimensions, filters, caveats, "
            "and examples without exposing DDL, credentials, or internal SQL text.",
        ]
        return "\n".join(notes)


def create_mcp_server(
    settings: Settings | None = None,
    *,
    executor: MetricResultExecutor | None = None,
    registry: SemanticMetricRegistry | None = None,
) -> Any:
    """Create the optional MCP server without contacting external services."""
    active_settings = settings or get_settings()
    if not active_settings.security.mcp_enabled:
        raise McpConfigurationError(
            "MCP server is disabled. Set CS2_AGENT_SECURITY__MCP_ENABLED=true to enable it."
        )

    # Push Settings.retrieval match-score knobs into the registry
    # singleton BEFORE SafeMetricMcpTools below reaches get_registry().
    configure_registry_from_settings(active_settings.retrieval)

    fast_mcp_cls = _load_fast_mcp()
    # Canonical (API-form) executor via the composition root: MCP now gets the
    # same result-cache + environment + health-diagnostic-cap wiring as the API
    # and CLI surfaces. This is an intentional, deliberate caching GAIN for MCP
    # (previously MCP's default executor never built a result cache) -- see
    # composition.build_executor's module docstring and
    # test_mcp_default_executor_gains_result_cache_via_composition.
    default_executor = executor or build_executor(active_settings)
    tools = SafeMetricMcpTools(
        settings=active_settings,
        executor=default_executor,
        registry=registry,
    )
    server = fast_mcp_cls(
        name="cs2-analytics-agent",
        instructions=(
            "Use only governed CS2 metric tools. Do not request raw SQL, table browsing, "
            "DDL/DML, credentials, or query-engine administration."
        ),
    )

    @server.tool(name="list_metrics")  # type: ignore[untyped-decorator]
    def list_metrics(family: str | None = None) -> dict[str, Any]:
        """List approved CS2 metrics, optionally filtered by family."""
        return tools.list_metrics(family=family)

    @server.tool(name="explain_metric")  # type: ignore[untyped-decorator]
    def explain_metric(name: str) -> dict[str, Any]:
        """Explain one approved metric by id, name, or synonym."""
        return tools.explain_metric(name)

    @server.tool(name="run_metric_query")  # type: ignore[untyped-decorator]
    def run_metric_query(query: MetricQuery) -> dict[str, Any]:
        """Run a governed structured metric query through validator/compiler/executor."""
        return tools.run_metric_query(query)

    @server.tool(name="suggest_clarification")  # type: ignore[untyped-decorator]
    def suggest_clarification(request: AskRequest) -> Any:
        # The return type annotation is ``Any`` (NOT ``dict[str,
        # Any]`` and NOT ``dict[str, Any] | str``) -- FastMCP inspects this
        # decorated function's own annotation to decide both its
        # structured-output schema AND whether to validate/convert the
        # runtime return value:
        #   - ``dict[str, Any]``: validates the return value against a
        #     dict schema, so the bare-string reject path (see
        #     SafeMetricMcpTools.suggest_clarification) fails Pydantic
        #     validation at runtime.
        #   - ``dict[str, Any] | str``: schema-generation nests every
        #     dict-shaped result under an extra "result" key, breaking
        #     every existing (non-reject) caller of this tool.
        #   - ``Any``: FastMCP skips structured-content validation/wrapping
        #     entirely and falls back to plain unstructured text content,
        #     which is correct for both shapes this tool can now return.
        """Suggest a deterministic clarification without executing a query."""
        return tools.suggest_clarification(request)

    @server.resource(  # type: ignore[untyped-decorator]
        "cs2://metrics/catalog",
        name="metric_catalog",
        description="Approved CS2 metric catalog documentation.",
        mime_type="application/json",
    )
    def metric_catalog() -> str:
        return tools.metric_catalog_resource()

    @server.resource(  # type: ignore[untyped-decorator]
        "cs2://metrics/examples",
        name="metric_examples",
        description="Selected examples for approved CS2 metrics.",
        mime_type="application/json",
    )
    def metric_examples() -> str:
        return tools.metric_examples_resource()

    @server.resource(  # type: ignore[untyped-decorator]
        "cs2://security/mcp",
        name="mcp_security_notes",
        description="Security notes for the governed MCP metric interface.",
        mime_type="text/markdown",
    )
    def security_notes() -> str:
        return tools.security_notes_resource()

    return server


def main() -> None:
    """Run the optional MCP server over stdio.

    An earlier change deleted the compiler checksum boot-verification
    (``_verify_compiler_checksum_pin``) that used to run here first; the
    hand-maintained pin it enforced is gone, so startup now only configures
    logging and serves.

    Calls ``configure_logging`` here too,
    mirroring ``interfaces.api.create_app``. Before this, ``cs2-agent-mcp``
    was the one real entrypoint that never called ``configure_logging`` at
    all -- the ``audit_contract`` logger had no handler and no
    ``propagate=False``, so a genuine contract violation on THIS surface
    still hit raw stderr via ``logging.lastResort``, even after AC1/AC2
    fixed every other entrypoint. (MCP is, notably, the surface whose own
    emitter this same task had to widen a contract for -- see
    ``suggest_clarification`` above.) Deliberately does NOT thread a single
    resolved ``Settings`` instance into ``create_mcp_server`` below (which
    would change that call's signature and its existing
    ``test_mcp_main_*`` fakes) -- ``get_settings()`` is ``@lru_cache``d, so
    calling it a second time inside ``create_mcp_server`` is a cache hit,
    not a re-resolve.
    """
    configure_logging(get_settings().observability)
    create_mcp_server().run(transport="stdio")


def _load_fast_mcp() -> type[Any]:
    try:
        module = importlib.import_module("mcp.server.fastmcp")
    except ImportError as exc:
        raise McpConfigurationError(
            "Optional MCP dependency is not installed. Install with the `mcp` extra."
        ) from exc
    fast_mcp = vars(module).get("FastMCP")
    if not isinstance(fast_mcp, type):
        raise McpConfigurationError("Installed MCP package does not expose FastMCP.")
    return fast_mcp


def _blank_to_none(value: str | None) -> str | None:
    if value is None or not value.strip():
        return None
    return value


def _metric_reference(metric: MetricDefinition) -> dict[str, Any]:
    return {
        "id": metric.id,
        "name": metric.name,
        "family": metric.family,
        "description": metric.description,
        "acceptance_status": metric.acceptance.status,
        "grain": metric.grain,
        "examples": [example.question for example in metric.examples[:2]],
    }


def _fallback_clarification_options(question: str) -> list[str]:
    normalized_question = question.strip().lower()
    if "team" in normalized_question:
        return list(TEAM_METRIC_SUGGESTIONS)
    return list(PLAYER_METRIC_SUGGESTIONS)


def _metric_document(metric: MetricDefinition) -> dict[str, Any]:
    return {
        "id": metric.id,
        "name": metric.name,
        "version": metric.version,
        "family": metric.family,
        "description": metric.description,
        "acceptance": metric.acceptance.model_dump(mode="json"),
        # formula_template (how the metric is computed) is deliberately NOT
        # exposed on MCP surfaces -- clients see the definition, not the
        # formula (same rule as explain_metric).
        "source_view": metric.source_view,
        "allowed_dimensions": list(metric.allowed_dimensions),
        "allowed_filters": list(metric.allowed_filters),
        "default_filters": list(metric.default_filters),
        "grain": metric.grain,
        "caveats": list(metric.caveats),
        "examples": [example.model_dump(mode="json") for example in metric.examples],
        "synonyms": list(metric.synonyms),
    }


def _security_summary() -> dict[str, Sequence[str]]:
    return {
        "allowed_tools": (
            "list_metrics",
            "explain_metric",
            "run_metric_query",
            "suggest_clarification",
        ),
        "disallowed_capabilities": (
            "execute_sql",
            "warehouse_browser",
            "arbitrary_table_scan",
            "query_engine_admin",
            "ddl_dml",
        ),
    }


def _json_text(payload: object) -> str:
    return json.dumps(payload, indent=2, sort_keys=True)
