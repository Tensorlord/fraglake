"""Audit-event builder helpers shared by the HTTP/CLI/MCP surfaces.

Before this refactor, ``_elapsed_ms``/``_query_attribution``/the status-event
maps and their builder helpers were triple-defined (api.py, cli.py, mcp.py)
because ``interfaces/api.py`` cannot be imported from ``cli.py``/``mcp.py``
without paying its module-level ``app = create_app()`` construction cost at
import time. This module collapses that duplication into ONE home while
staying a LEAF itself -- it MUST NOT import ``interfaces.api`` (that is the
exact cycle the pre-refactor duplication existed to avoid). Only genuine leaf
modules are imported here: ``logging_config``, ``compiler_fingerprint``,
``semantic_registry``, ``contracts``, ``settings``. ``compiler`` is imported
ONLY under ``TYPE_CHECKING`` (``CompiledMetricQuery`` is used solely
as a parameter annotation on ``log_query_executed``, resolved lazily thanks
to ``from __future__ import annotations`` below) -- it is itself a leaf too
(verified: ``compiler.py`` imports only ``compiled_query_cache``,
``compiler_fingerprint``, ``contracts``, ``semantic_registry``, ``validator``,
never ``interfaces.*``), but there is no reason to pay even its import cost
at runtime here when the annotation never needs to be evaluated.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, cast

from cs2_analytics_agent.logging_config import (
    AuditEvent,
    check_audit_event_contract,
    log_audit_event,
)
from cs2_analytics_agent.settings import ObservabilitySettings
from cs2_metric_compiler.compiler_fingerprint import COMPILER_SOURCE_CHECKSUM
from cs2_metric_contracts.contracts import (
    MetricQuery,
    MetricResult,
    RedactedError,
    SafetyClassification,
    SessionContext,
    new_id,
)
from cs2_semantic_registry import SemanticMetricRegistry, get_registry

if TYPE_CHECKING:
    from cs2_metric_compiler.compiler import CompiledMetricQuery

__all__ = [
    "DASHBOARD_RESULT_STATUS_EVENTS",
    "DEFAULT_DASHBOARD_RESULT_EVENT",
    "DEFAULT_PLANNER_RESULT_STATUS_EVENT",
    "PLANNER_RESULT_STATUS_EVENTS",
    "check_audit_event_contract",
    "elapsed_ms",
    "emit_audit_event",
    "log_dashboard_design_result",
    "log_dashboard_preview",
    "log_eval_run",
    "log_input_rejected",
    "log_planner_result",
    "log_query_executed",
    "log_query_failure",
    "log_query_refused",
    "log_session_context_presence",
    "query_attribution",
]


def elapsed_ms(started: float) -> int:
    return max(0, round((time.perf_counter() - started) * 1000))


def emit_audit_event(event: AuditEvent, settings: ObservabilitySettings) -> None:
    """Validate ``event`` against its field-set contract, then
    emit it. THE required entry point for every real audit-event call site
    in this package (and the inline sites in api.py/mcp.py) -- never call
    ``logging_config.log_audit_event`` directly from production code.

    Replaces a deleted call-stack-inspection
    mechanism in ``logging_config.log_audit_event`` that decided, by
    introspecting who happened to be calling, whether to validate. That
    silently skipped validation for any caller shape that wasn't a direct
    synchronous call from a module literally under
    ``cs2_analytics_agent.interfaces`` -- a ``functools.wraps`` decorator,
    ``threading.Thread(target=...)``, ``loop.call_soon(...)``, or a
    base-class method defined OUTSIDE ``interfaces/`` disabled the whole
    invariant with zero tripwire, and there was no signal at all if a NEW
    call site was simply written to call ``log_audit_event`` directly by
    mistake. Routing every real call site through this one explicit,
    grep-able wrapper instead makes "is this call site validated" answerable
    by reading the call site itself -- calls ``check_audit_event_contract``
    every real site in this package uses, never ``log_audit_event`` raw.

    The handful of pre-existing, narrowly-scoped unit tests elsewhere that
    construct a deliberately minimal ``AuditEvent`` directly to test
    ``log_audit_event``'s OWN redaction/capping mechanics in isolation call
    ``log_audit_event`` directly (not this wrapper) and stay unvalidated,
    exactly as before -- with no scoping magic required to keep them that
    way, since they simply never call this function at all.
    """
    check_audit_event_contract(event)
    log_audit_event(event, settings)


def query_attribution(
    metric_ids: list[str] | None, registry_checksum: str | None
) -> tuple[str, list[str] | None]:
    """Resolve the (registry_checksum, metric_ids) pair for a CONDITIONAL audit site.

    Only for call sites where a MetricQuery/MetricProvenance MAY be absent:
    ``log_planner_result`` (a refusal can precede
    MetricQuery construction) and the dashboard WIDGET-FAILED site in
    ``log_dashboard_preview`` (a widget can fail before it reaches
    compilation). When one WAS in scope, its own registry_checksum/metric_ids
    describe what the request actually targeted -- pass those straight
    through. When none was in scope, fall back to the live registry's
    checksum and omit metric_ids (there is no per-query context to
    attribute).

    Sites where a MetricQuery/MetricProvenance is UNCONDITIONALLY in scope
    (the ``/query`` and ``mcp.run_metric_query`` sites; the dashboard
    WIDGET-EXECUTED site) must NOT route through this helper -- they pass
    their query's/provenance's own fields directly, with no fallback branch
    to obscure that guarantee.
    """
    if registry_checksum is not None:
        return registry_checksum, metric_ids
    return get_registry().checksum, None


#: Dispatch map replacing an inline
#: `result.status == ...` `elif` chain: maps a `PlannerRunResult.status`
#: value to its `(event_type, status)` audit-event pair. This map
#: now covers BOTH the HTTP /ask route and `cli.ask` -- the two were
#: byte-identical duplicates (`_PLANNER_RESULT_STATUS_EVENTS` in api.py,
#: `_ASK_RESULT_STATUS_EVENTS` in cli.py) collapsed into this one map by the
#: refactor. Any status NOT present here falls through to
#: `DEFAULT_PLANNER_RESULT_STATUS_EVENT`.
PLANNER_RESULT_STATUS_EVENTS: dict[str, tuple[str, str]] = {
    "answered": ("answer_returned", "ok"),
    "clarification_requested": ("clarification_requested", "clarification"),
    "refused": ("request_refused", "refused"),
    "input_rejected": ("input_rejected", "rejected"),
}
DEFAULT_PLANNER_RESULT_STATUS_EVENT: tuple[str, str] = ("query_failed", "failed")

# DashboardDesignRunResult.status -> (event_type, status) audit-event
# map, mirroring PLANNER_RESULT_STATUS_EVENTS. "provider_failed" (the one
# status not present here) falls through to DEFAULT_DASHBOARD_RESULT_EVENT,
# matching that dict's own fallthrough default.
DASHBOARD_RESULT_STATUS_EVENTS: dict[str, tuple[str, str]] = {
    "designed": ("dashboard_design_completed", "ok"),
    "clarification_requested": ("clarification_requested", "clarification"),
    "refused": ("request_refused", "refused"),
}
DEFAULT_DASHBOARD_RESULT_EVENT: tuple[str, str] = ("query_failed", "failed")


def log_query_failure(
    settings: ObservabilitySettings,
    *,
    request_id: str,
    query: MetricQuery,
    started: float,
    route: str,
    registry: SemanticMetricRegistry,
    reason: str,
    safety_classification: SafetyClassification | None = None,
) -> None:
    """Unified ``query_failed`` audit event for ``/query`` and ``mcp.run_metric_query``.

    Collapses the pre-refactor api.py free function and mcp.py
    method (byte-identical apart from ``route`` and their registry source)
    into one. ``registry`` is passed explicitly -- never resolved via the
    module-global ``get_registry()`` here -- so the MCP call site keeps
    reading its OWN injected registry (``self.registry``) for
    ``registry_version``, exactly as it did before this unification; the
    api.py call site passes ``get_registry()``.

    ``query_failed`` is the FAILED sibling of ``query_executed`` and is
    shared across every error path on both surfaces -- some occur AFTER a
    successful compile, others occur before or instead of one. Rather than
    branch per-exception-type, this always stamps the live process-wide
    ``COMPILER_SOURCE_CHECKSUM`` -- the same constant ``request_refused``
    already uses -- so operator forensics on a failed query never has a gap
    relative to its ``query_executed`` sibling.

    Category (a): a MetricQuery is unconditionally in scope here.
    """
    emit_audit_event(
        AuditEvent(
            event_type="query_failed",
            status="failed",
            request_id=request_id,
            route=route,
            metric_query_id=query.query_id,
            compiler_checksum=COMPILER_SOURCE_CHECKSUM,
            refusal_reason=reason,
            timing_ms=elapsed_ms(started),
            safety_classification=safety_classification or query.safety_classification,
            registry_checksum=query.registry_checksum,
            registry_version=registry.version,
            metric_ids=query.metric_ids,
        ),
        settings,
    )


def log_query_executed(
    settings: ObservabilitySettings,
    *,
    request_id: str,
    query: MetricQuery,
    compiled: CompiledMetricQuery,
    result: MetricResult,
    started: float,
    route: str,
    registry: SemanticMetricRegistry,
) -> None:
    """Unified ``query_executed`` audit event for ``/query`` and ``mcp.run_metric_query``.

    Collapses the pre-refactor api.py and mcp.py inline
    constructions (byte-identical apart from ``route`` and their registry
    source) into one, following ``log_query_failure``'s precedent above --
    ``registry`` is passed explicitly, never resolved via the module-global
    ``get_registry()`` here, so the MCP call site keeps reading its OWN
    injected registry (``self.registry``) for ``registry_version``.

    Category (a): a MetricQuery is unconditionally in scope here.
    """
    emit_audit_event(
        AuditEvent(
            event_type="query_executed",
            status="ok",
            request_id=request_id,
            route=route,
            metric_query_id=query.query_id,
            sql_hash=result.sql_hash,
            compiler_checksum=compiled.metadata.compiler_checksum,
            query_engine_metadata=result.query_engine_metadata,
            timing_ms=elapsed_ms(started),
            cache_status=(result.cache_metadata[0].status if result.cache_metadata else None),
            safety_classification=query.safety_classification,
            registry_checksum=query.registry_checksum,
            registry_version=registry.version,
            metric_ids=query.metric_ids,
        ),
        settings,
    )


def log_query_refused(
    settings: ObservabilitySettings,
    *,
    request_id: str,
    query: MetricQuery,
    safety_error: RedactedError,
    started: float,
    route: str,
    registry: SemanticMetricRegistry,
) -> None:
    """Unified ``request_refused`` audit event for ``/query`` and ``mcp.run_metric_query``.

    Collapses the two ``request_refused`` sites that turned
    out to be byte-identical apart from ``route``/registry source, following
    ``log_query_failure``'s precedent.

    Category (a): a MetricQuery is unconditionally in scope here -- no
    compile occurred for a refused request, so ``compiler_checksum`` is the
    live process-identity checksum only, included so an operator can still
    correlate a refusal with the compiler version running at the time.
    """
    emit_audit_event(
        AuditEvent(
            event_type="request_refused",
            status="refused",
            request_id=request_id,
            route=route,
            metric_query_id=query.query_id,
            compiler_checksum=COMPILER_SOURCE_CHECKSUM,
            refusal_reason=safety_error.message_redacted,
            timing_ms=elapsed_ms(started),
            safety_classification=safety_error.safety_classification,
            registry_checksum=query.registry_checksum,
            registry_version=registry.version,
            metric_ids=query.metric_ids,
        ),
        settings,
    )


def log_input_rejected(
    settings: ObservabilitySettings,
    *,
    request_id: str,
    started: float,
    route: str,
    registry: SemanticMetricRegistry,
    hostile_input_reason: str,
) -> None:
    """Unified ``input_rejected`` audit event for ``/dashboards/design`` and
    ``mcp.suggest_clarification``.

    Both admission-time hostile-input-reject sites were
    byte-identical apart from ``route``/registry source/the specific reason
    string, following ``log_query_failure``'s precedent. Category (c): no
    MetricQuery is ever in scope for either admission gate -- ``registry`` is
    passed explicitly (never the module-global ``get_registry()``) so the MCP
    call site keeps reading its own injected registry, exactly as
    ``log_query_failure``/``log_query_refused`` do above.
    """
    emit_audit_event(
        AuditEvent(
            event_type="input_rejected",
            status="rejected",
            request_id=request_id,
            route=route,
            timing_ms=elapsed_ms(started),
            safety_classification=SafetyClassification.UNSAFE,
            registry_checksum=registry.checksum,
            registry_version=registry.version,
            extra={"hostile_input_reason": hostile_input_reason},
        ),
        settings,
    )


def log_session_context_presence(
    settings: ObservabilitySettings,
    session_context: SessionContext | None,
    *,
    request_id: str,
) -> None:
    """Emit an audit record describing context PRESENCE without user text (AC5).

    Logs session_id, actor_id, and the turn count so operators can observe
    whether follow-up context was active, without emitting raw user content.
    """
    # Category (c): a session-context event has no MetricQuery in scope at
    # all (it fires before the planner runs) -- attribute to the registry
    # as a whole, no metric_ids.
    if session_context is None:
        emit_audit_event(
            AuditEvent(
                event_type="session_context_absent",
                status="ok",
                request_id=request_id,
                route="ask",
                registry_checksum=get_registry().checksum,
                registry_version=get_registry().version,
                extra={"session_id": None, "session_turn_count": "0"},
            ),
            settings,
        )
    else:
        emit_audit_event(
            AuditEvent(
                event_type="session_context_present",
                status="ok",
                request_id=request_id,
                route="ask",
                registry_checksum=get_registry().checksum,
                registry_version=get_registry().version,
                extra={
                    "session_id": session_context.session_id,
                    "actor_id": session_context.actor_id,
                    "session_turn_count": str(len(session_context.visible_turns)),
                },
            ),
            settings,
        )


def log_planner_result(
    settings: ObservabilitySettings,
    result: Any,
    started: float,
    *,
    route: str,
    fallback_request_id: str | None = None,
) -> None:
    """Audit a completed ``PlannerRunResult``, for both HTTP ``/ask`` and ``cli.ask``.

    This collapses the pre-refactor ``api.py._log_planner_result``
    and ``cli.py._log_ask_result`` -- byte-identical apart from ``route`` and
    ``fallback_request_id`` (the HTTP route needs a fallback id for
    correlation before the planner's own ``request_id`` is known; ``cli.ask``
    never needed one, which is byte-equivalent to always passing
    ``fallback_request_id=None`` here, since ``result.request_id`` is always
    populated by the time either caller logs).

    The outcome event always carries ``compiler_checksum=
    COMPILER_SOURCE_CHECKSUM``, regardless of ``result.status``. Closes the
    gap where an ANSWERED (real compile, ``sql_hash`` populated) ``/ask``/
    ``cli.ask`` record carried zero compiler attribution while ``/query``'s
    ``query_executed`` sibling did. Stamping the SAME live process-wide
    constant on every status (not just the compiled "answered" branch) is
    correct, not a shortcut: a compiled query's own
    ``CompiledQueryMetadata.compiler_checksum`` is never actually a
    per-query value -- ``compiler.py`` always sets it to this same
    ``COMPILER_SOURCE_CHECKSUM`` constant -- so this is byte-equal to what a
    real compile on this input would have produced, and it matches the
    existing ``log_query_failure``/``log_query_refused`` precedent of
    stamping the live process identity even when no compile occurred
    (refusal / input-rejected / provider-failure fall-through). No
    per-status branch is needed. This initially made
    ``compiler_checksum`` an unbounded "extra" field (warning-only, never a
    hard failure -- see ``check_audit_event_contract``) for
    ``answer_returned``/``clarification_requested`` -- resolved in that same
    task by widening both contracts' ``_EVENT_FIELD_CONTRACTS`` entries
    (logging_config.py) to require it, since it is genuinely always present
    here.
    """
    metric_query = result.metric_query
    metric_query_id = metric_query.query_id if metric_query is not None else None
    query_result = result.result
    refusal_reason = result.refusal.reason if result.refusal is not None else None
    clarification_reason = (
        result.clarification.reason if result.clarification is not None else None
    )
    event_type, status = PLANNER_RESULT_STATUS_EVENTS.get(
        result.status, DEFAULT_PLANNER_RESULT_STATUS_EVENT
    )
    # Category (b), CONDITIONAL: result.metric_query is None whenever a
    # refusal/rejection precedes MetricQuery construction (e.g. an /ask or
    # cli.ask request refused by the planner before it ever minted a query).
    registry_checksum, metric_ids = query_attribution(
        metric_query.metric_ids if metric_query is not None else None,
        metric_query.registry_checksum if metric_query is not None else None,
    )
    request_id = cast(str, result.request_id or fallback_request_id)
    emit_audit_event(
        AuditEvent(
            event_type=event_type,
            status=status,
            request_id=request_id,
            route=route,
            metric_query_id=metric_query_id,
            sql_hash=query_result.sql_hash if query_result is not None else None,
            compiler_checksum=COMPILER_SOURCE_CHECKSUM,
            query_engine_metadata=(
                query_result.query_engine_metadata if query_result is not None else None
            ),
            refusal_reason=refusal_reason,
            clarification_reason=clarification_reason,
            timing_ms=elapsed_ms(started),
            cache_status=(
                query_result.cache_metadata[0].status
                if query_result is not None and query_result.cache_metadata
                else None
            ),
            safety_classification=(
                result.error.safety_classification if result.error is not None else None
            ),
            registry_checksum=registry_checksum,
            registry_version=get_registry().version,
            metric_ids=metric_ids,
            # Internal-only audit trail for an admission-time
            # hostile-input reject. Never surfaced to the caller -- audit_sink
            # is a server-side log, and extra values are redacted via
            # redact_free_text before being emitted (see log_audit_event).
            extra={"hostile_input_reason": getattr(result, "hostile_input_reason", None)},
        ),
        settings,
    )


def log_dashboard_design_result(
    settings: ObservabilitySettings,
    result: Any,
    started: float,
) -> None:
    """Emit the audit record for a completed (non-hostile-reject) /dashboards/design run.

    Category (b)-shaped but UNCONDITIONAL here: DashboardDesignTool.design()
    always constructs ``prompt_context`` before returning any of the four
    ``DashboardDesignRunResult`` statuses this covers (see dashboard_tool.py)
    -- so ``result.prompt_context.registry_checksum`` is never a fallback, it
    is the checksum of the registry actually scoped for this request. No
    ``metric_ids``: like ``dashboard_preview_completed``'s overall (non-per-
    widget) event, one design run can reference metrics across many
    sections/widgets, so there is no single query-scoped id list to report.

    Like ``log_planner_result``'s sibling fix above, every emitted
    event carries ``compiler_checksum=COMPILER_SOURCE_CHECKSUM``
    unconditionally -- same rationale (the constant is never actually
    per-query, so this is byte-equal to a real compile's value on the
    "designed" path, and matches ``log_query_failure``/``log_query_refused``'s
    precedent for the no-compile-occurred paths). An earlier change widened
    ``dashboard_design_completed``/``clarification_requested``'s
    ``_EVENT_FIELD_CONTRACTS`` entries (logging_config.py) to require it,
    resolving what was initially an unbounded "extra field" diagnostic.
    """
    event_type, status = DASHBOARD_RESULT_STATUS_EVENTS.get(
        result.status, DEFAULT_DASHBOARD_RESULT_EVENT
    )
    emit_audit_event(
        AuditEvent(
            event_type=event_type,
            status=status,
            request_id=result.request_id,
            route="dashboards/design",
            compiler_checksum=COMPILER_SOURCE_CHECKSUM,
            refusal_reason=result.refusal.reason if result.refusal is not None else None,
            clarification_reason=(
                result.clarification.reason if result.clarification is not None else None
            ),
            timing_ms=elapsed_ms(started),
            safety_classification=(
                result.error.safety_classification if result.error is not None else None
            ),
            registry_checksum=result.prompt_context.registry_checksum,
            registry_version=get_registry().version,
        ),
        settings,
    )


def log_dashboard_preview(
    settings: ObservabilitySettings,
    result: Any,
    started: float,
    *,
    request_id: str,
) -> None:
    """Emit per-preview and per-widget audit events for a dashboard preview run."""
    widget_outcomes = [
        {"widget_id": w.widget_id, "widget_kind": w.widget_kind, "status": str(w.status)}
        for w in result.widget_results
    ]
    emit_audit_event(
        AuditEvent(
            event_type="dashboard_preview_completed",
            status="ok" if result.status == "ok" else "failed",
            request_id=request_id,
            route="dashboards/preview",
            timing_ms=elapsed_ms(started),
            safety_classification=result.safety_classification,
            # Category (c): no single MetricQuery covers a whole preview run
            # (it can span several widgets' worth of queries) -- attribute to
            # the registry as a whole. DashboardPreviewResult.registry_checksum
            # is already the same value get_registry().checksum would return
            # (set from self.registry.checksum in DashboardPreviewService.preview).
            registry_checksum=result.registry_checksum,
            registry_version=get_registry().version,
        ),
        settings,
    )
    # Per-widget audit entries for traceability.
    for w in result.widget_results:
        if w.status.value != "ok":
            # Category (b), CONDITIONAL: metric_provenance is set on the
            # EXECUTION_FAILED branch (compiled against a real metric, then
            # failed at execution -- the operationally interesting case,
            # which DOES carry attribution) and None on VALIDATION_FAILED /
            # COMPILATION_FAILED / unsupported-metric (failed before a
            # provenance could exist).
            provenance = w.metric_provenance
            checksum, ids = query_attribution(
                provenance.metric_ids if provenance is not None else None,
                provenance.registry_checksum if provenance is not None else None,
            )
            emit_audit_event(
                AuditEvent(
                    event_type="dashboard_widget_failed",
                    status="failed",
                    request_id=request_id,
                    route="dashboards/preview",
                    metric_query_id=None,
                    sql_hash=w.sql_hash,
                    # Symmetry with dashboard_widget_executed's
                    # own compiler_checksum below -- same source (process-wide
                    # constant, since WidgetPreviewResult carries no per-widget
                    # compiler_checksum field).
                    compiler_checksum=COMPILER_SOURCE_CHECKSUM,
                    query_engine_metadata=w.query_engine_metadata,
                    timing_ms=w.elapsed_ms,
                    safety_classification=w.safety_classification,
                    registry_checksum=checksum,
                    registry_version=get_registry().version,
                    metric_ids=ids,
                ),
                settings,
            )
        elif w.widget_kind == "narrative":
            # Narrative widgets carry no data binding at all --
            # DashboardPreviewService.preview() short-circuits them straight
            # to OK without ever building a MetricQuery, so there is no
            # query in scope here, same reasoning as category (c) elsewhere
            # in this module (e.g. session-context events). This is
            # unrelated to the widget-FAILED conditional above: it is not a
            # failure being masked, it is a widget kind that never had a
            # governed query to attribute.
            emit_audit_event(
                AuditEvent(
                    event_type="dashboard_widget_executed",
                    status="ok",
                    request_id=request_id,
                    route="dashboards/preview",
                    metric_query_id=None,
                    sql_hash=w.sql_hash,
                    compiler_checksum=COMPILER_SOURCE_CHECKSUM,
                    query_engine_metadata=w.query_engine_metadata,
                    timing_ms=w.elapsed_ms,
                    safety_classification=w.safety_classification,
                    registry_checksum=get_registry().checksum,
                    registry_version=get_registry().version,
                ),
                settings,
            )
        else:
            # UNCONDITIONAL for DATA widgets: DashboardPreviewService.
            # _preview_data_widget step 5 always sets
            # metric_provenance=result.metric_provenance on a status=OK data
            # widget result -- no fallback branch here, unlike the
            # widget-FAILED site above.
            provenance = w.metric_provenance
            # A bare `assert` here would be stripped under `python -O`; the
            # following `provenance.registry_checksum` access would still
            # fail (AttributeError on None), just with a less-descriptive
            # error. Raise explicitly so the invariant -- and the failure
            # message pointing at its source -- survive `-O`.
            if provenance is None:
                raise AssertionError(
                    "invariant broken: a status=OK data WidgetPreviewResult must "
                    "always carry metric_provenance (see "
                    "dashboard_preview.DashboardPreviewService._preview_data_widget "
                    "step 5)"
                )
            emit_audit_event(
                AuditEvent(
                    event_type="dashboard_widget_executed",
                    status="ok",
                    request_id=request_id,
                    route="dashboards/preview",
                    metric_query_id=None,
                    sql_hash=w.sql_hash,
                    # For symmetry, every
                    # dashboard_widget_executed event carries the same process-wide
                    # compiler_checksum as its narrative-widget and widget-FAILED
                    # siblings above -- WidgetPreviewResult carries no per-widget
                    # compiler_checksum field to use instead.
                    compiler_checksum=COMPILER_SOURCE_CHECKSUM,
                    query_engine_metadata=w.query_engine_metadata,
                    timing_ms=w.elapsed_ms,
                    safety_classification=w.safety_classification,
                    registry_checksum=provenance.registry_checksum,
                    registry_version=get_registry().version,
                    metric_ids=provenance.metric_ids,
                ),
                settings,
            )
    del widget_outcomes  # captured in structured log context above


def log_eval_run(
    settings: ObservabilitySettings,
    report: Any,
    started: float,
    *,
    suite: str,
    mode: str,
) -> None:
    """Audit a `cs2-agent eval run` invocation.

    ``eval run`` executes governed queries (with ``include_staged_metrics
    =True``) across every case in the suite. Category (c): an eval run spans
    many cases/queries, so no single MetricQuery is in scope -- attribute to
    the registry snapshot the whole run used (``report.registry_checksum``,
    the report's OWN field, not a fallback -- ``run_eval_suite`` already
    resolves it from ``get_registry()`` once for the whole run). Suite/mode
    /case counts ride as free-text extras (redaction is a no-op for these
    values, same pattern as ``session_turn_count`` elsewhere).
    """
    emit_audit_event(
        AuditEvent(
            event_type="eval_suite_executed",
            status=report.status,
            request_id=new_id("req"),
            route="cli/eval_run",
            timing_ms=elapsed_ms(started),
            registry_checksum=report.registry_checksum,
            registry_version=report.registry_version,
            extra={
                "eval_suite": suite,
                "eval_mode": mode,
                "eval_total_cases": str(report.total_cases),
                "eval_passed_cases": str(report.passed_cases),
                "eval_failed_cases": str(report.failed_cases),
            },
        ),
        settings,
    )
