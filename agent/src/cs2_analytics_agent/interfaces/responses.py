"""Shared response helpers for CLI and HTTP interfaces."""

from __future__ import annotations

from typing import Any, Literal

from fastapi.responses import JSONResponse

from cs2_analytics_agent.dashboard_tool import DashboardDesignRunResult
from cs2_analytics_agent.input_gate import sanitize_free_text
from cs2_analytics_agent.logging_config import cap_message_text
from cs2_analytics_agent.planner import ClarificationRequest, PlannerRunResult, Refusal
from cs2_metric_contracts.contracts import (
    DashboardPreviewResult,
    ErrorKind,
    QueryEngineFailureDiagnostic,
    RedactedError,
    SafetyClassification,
)
from cs2_semantic_registry import SemanticRegistryError


def error_payload(error: RedactedError, *, status: Literal["error"] = "error") -> dict[str, Any]:
    return {"status": status, "error": error.model_dump(mode="json")}


def registry_error_payload(error: SemanticRegistryError) -> dict[str, Any]:
    return error_payload(error.error)


def sanitized_clarification_payload(clarification: ClarificationRequest) -> dict[str, Any]:
    # The structured channel is a separate exposure surface from
    # the templated answer_text (finding: a raw refusal/clarification
    # model_dump lets the same off-domain/injected prose the answer_text
    # sanitization targets ride out unsanitized via payload["clarification"]
    # / payload["refusal"], which first-party UI renders in PREFERENCE to
    # answer_text). Sanitize every free-text field here too, at the single
    # point both payload builders below share, so any consumer of the
    # structured channel gets the same guarantee as the templated text.
    dumped = clarification.model_dump(mode="json")
    dumped["question"] = sanitize_free_text(dumped["question"])
    dumped["reason"] = sanitize_free_text(dumped["reason"])
    dumped["options"] = [sanitize_free_text(option) for option in dumped["options"]]
    return dumped


def sanitized_refusal_payload(refusal: Refusal) -> dict[str, Any]:
    # See sanitized_clarification_payload above.
    dumped = refusal.model_dump(mode="json")
    dumped["reason"] = sanitize_free_text(dumped["reason"])
    return dumped


def planner_result_payload(
    result: PlannerRunResult,
    *,
    session_id: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "request_id": result.request_id,
        "session_id": session_id,
        "answer_text": result.answer_text,
        "provider_usage": result.provider_usage.model_dump(mode="json"),
        "prompt_context": {
            "registry_version": result.prompt_context.registry_version,
            "registry_checksum": result.prompt_context.registry_checksum,
            "context_hash": result.prompt_context.context_hash,
            "families": result.prompt_context.families,
            "metric_ids": [metric.id for metric in result.prompt_context.metrics],
        },
    }
    # Fully-opaque channel for an admission-time hostile-input
    # reject -- withhold the "status" key itself (not just refusal/error,
    # which are already None and therefore already omitted below) so a
    # caller cannot fingerprint the admission gate from the response body.
    # answer_text is always the bare GENERIC_OPAQUE_MESSAGE for this status.
    if result.status != "input_rejected":
        payload["status"] = result.status
    if result.intent is not None:
        payload["intent"] = result.intent.model_dump(mode="json")
    if result.clarification is not None:
        payload["clarification"] = sanitized_clarification_payload(result.clarification)
    if result.refusal is not None:
        payload["refusal"] = sanitized_refusal_payload(result.refusal)
    if result.metric_query is not None:
        payload["metric_query"] = result.metric_query.model_dump(mode="json")
    if result.result is not None:
        payload["result"] = result.result.model_dump_client_safe()
    if result.error is not None:
        payload["error"] = result.error.model_dump(mode="json")
    return payload


def _sanitized_spec_value(value: Any) -> Any:
    """Strip markup, code fences and hostile characters from a dashboard spec's text.

    The spec's text is model-written and echoes the caller's audience and use case, so a
    client may render it. Filter values are query data that ``/dashboards/preview`` binds
    as parameters, and stay as they are.
    """
    if isinstance(value, str):
        # Sanitizing only removes, so this cap never truncates a long narrative.
        return sanitize_free_text(value, max_len=len(value))
    if isinstance(value, list):
        return [_sanitized_spec_value(item) for item in value]
    if isinstance(value, dict):
        return {
            key: item if key == "value" else _sanitized_spec_value(item)
            for key, item in value.items()
        }
    return value


def dashboard_design_result_payload(result: DashboardDesignRunResult) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "status": result.status,
        "request_id": result.request_id,
        "provider_usage": result.provider_usage.model_dump(mode="json"),
        "prompt_context": {
            "registry_version": result.prompt_context.registry_version,
            "registry_checksum": result.prompt_context.registry_checksum,
            "context_hash": result.prompt_context.context_hash,
            "families": result.prompt_context.families,
            "metric_ids": [metric.id for metric in result.prompt_context.metrics],
        },
    }
    if result.spec is not None:
        payload["spec"] = _sanitized_spec_value(result.spec.model_dump(mode="json"))
    if result.clarification is not None:
        payload["clarification"] = sanitized_clarification_payload(result.clarification)
    if result.refusal is not None:
        payload["refusal"] = sanitized_refusal_payload(result.refusal)
    if result.error is not None:
        payload["error"] = result.error.model_dump(mode="json")
    return payload


def dashboard_preview_payload(result: DashboardPreviewResult) -> dict[str, Any]:
    """Build a redaction-safe preview payload from a DashboardPreviewResult.

    Internal SQL is never included.  Widget rows, provenance, sql_hash,
    and query-engine metadata are safe to return to callers.
    """
    widget_payloads: list[dict[str, Any]] = []
    for widget_result in result.widget_results:
        widget_payload: dict[str, Any] = {
            "widget_id": widget_result.widget_id,
            "widget_kind": widget_result.widget_kind,
            "status": widget_result.status,
            "row_count": widget_result.row_count,
            "truncated": widget_result.truncated,
            "caveats": widget_result.caveats,
            "safety_classification": widget_result.safety_classification,
            "elapsed_ms": widget_result.elapsed_ms,
        }
        if widget_result.rows:
            widget_payload["rows"] = widget_result.rows
        if widget_result.metric_provenance is not None:
            widget_payload["metric_provenance"] = widget_result.metric_provenance.model_dump(
                mode="json"
            )
        if widget_result.sql_hash is not None:
            widget_payload["sql_hash"] = widget_result.sql_hash
        if widget_result.query_engine_metadata is not None:
            widget_payload["query_engine_metadata"] = (
                widget_result.query_engine_metadata.model_dump_client_safe()
            )
        if widget_result.error is not None:
            widget_payload["error"] = widget_result.error.model_dump(mode="json")
        widget_payloads.append(widget_payload)

    return {
        "status": result.status,
        "preview_id": result.preview_id,
        "dashboard_id": result.dashboard_id,
        "title": result.title,
        "total_widgets": result.total_widgets,
        "succeeded_widgets": result.succeeded_widgets,
        "failed_widgets": result.failed_widgets,
        "registry_checksum": result.registry_checksum,
        "safety_classification": result.safety_classification,
        "elapsed_ms": result.elapsed_ms,
        "widgets": widget_payloads,
    }


def unsafe_request_error(message: str) -> RedactedError:
    return RedactedError(
        kind=ErrorKind.UNSAFE_REQUEST,
        message_redacted=cap_message_text(message),
        safety_classification=SafetyClassification.UNSAFE,
    )


def unsupported_request_error(message: str) -> RedactedError:
    return RedactedError(
        kind=ErrorKind.UNSUPPORTED_METRIC,
        message_redacted=cap_message_text(message),
        safety_classification=SafetyClassification.UNSUPPORTED,
    )


def clarification_required_error(message: str) -> RedactedError:
    return RedactedError(
        kind=ErrorKind.CLARIFICATION_REQUIRED,
        message_redacted=cap_message_text(message),
        safety_classification=SafetyClassification.NEEDS_CLARIFICATION,
    )


def configuration_error(message: str, *, retryable: bool = False) -> RedactedError:
    return RedactedError(
        kind=ErrorKind.CONFIGURATION,
        message_redacted=cap_message_text(message),
        retryable=retryable,
    )


def query_engine_error(
    message: str,
    *,
    retryable: bool = True,
    diagnostic: QueryEngineFailureDiagnostic | None = None,
) -> RedactedError:
    return RedactedError(
        kind=ErrorKind.QUERY_ENGINE,
        message_redacted=cap_message_text(message),
        retryable=diagnostic.retryable if diagnostic is not None else retryable,
        cause_hash=diagnostic.cause_hash if diagnostic is not None else None,
        query_engine_failure=diagnostic,
    )


def rate_limit_error(message: str, *, retry_after_seconds: int) -> JSONResponse:
    """Build the 429 response for a per-identity rate-limit refusal.

    Unlike the other helpers in this module (which return a bare
    RedactedError for the caller to wrap), this one returns the concrete
    JSONResponse directly: a 429 refusal is meaningless without its
    Retry-After header, and building that header is the one piece of
    this response that is inherently HTTP-shaped, not CLI-shaped. Route
    handlers should return this value as-is from a rate-limit dependency
    check -- never re-wrap it in another JSONResponse, which would drop the
    header.
    """
    error = RedactedError(
        kind=ErrorKind.RATE_LIMITED,
        message_redacted=cap_message_text(message),
        retryable=True,
    )
    return JSONResponse(
        status_code=429,
        content=error_payload(error),
        headers={"Retry-After": str(max(1, retry_after_seconds))},
    )
