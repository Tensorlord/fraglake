"""Governed dashboard design tool backed by a larger structured-output model."""

from __future__ import annotations

import hashlib
import importlib
import json
import re
import time
from typing import Annotated, Any, Literal, Protocol, cast

from pydantic import Field, TypeAdapter, ValidationError

from cs2_analytics_agent.input_gate import (
    GENERIC_OPAQUE_MESSAGE,
    detect_hostile_chars,
    sanitize_free_text,
)
from cs2_analytics_agent.planner import (
    ClarificationRequest,
    PlannerPromptContext,
    Refusal,
    prompt_context_from_scoped,
)
from cs2_analytics_agent.prompt_data import (
    load_dashboard_output_contract,
    load_dashboard_system_instructions,
)
from cs2_analytics_agent.settings import DashboardProviderSettings
from cs2_metric_compiler.validator import (
    MetricQueryValidator,
    MetricValidationError,
    MetricValidationPolicy,
)
from cs2_metric_contracts.contracts import (
    BarChartWidget,
    BaseContract,
    ComparisonWidget,
    DashboardDataQuery,
    DashboardDesignRequest,
    DashboardDesignSpec,
    Dimension,
    ErrorKind,
    KpiWidget,
    LineChartWidget,
    MetricQuery,
    ProviderUsage,
    RedactedError,
    SafetyClassification,
    SessionContext,
    TableWidget,
)
from cs2_semantic_registry import (
    SemanticMetricRegistry,
    SemanticRegistryError,
    get_registry,
    normalize_lookup_key,
)

# Externalized to a package data file: see
# data/prompts/dashboard_system_instructions.txt. A missing/corrupt file fails
# fast at import time (boot error) via prompt_data.load_dashboard_system_instructions.
SYSTEM_INSTRUCTIONS = load_dashboard_system_instructions()

_REQUEST_STOPWORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "analyst",
        "analysts",
        "build",
        "best",
        "by",
        "coach",
        "coaches",
        "coaching",
        "dashboard",
        "executive",
        "for",
        "in",
        "monthly",
        "of",
        "on",
        "q1",
        "q2",
        "q3",
        "q4",
        "review",
        "show",
        "the",
        "trends",
        "weekly",
        "with",
    }
)
_NON_DISTINCTIVE_ALIAS_TOKENS = frozenset(
    {
        "metric",
        "metrics",
        "player",
        "players",
        "rate",
        "team",
        "teams",
        "win",
    }
)
# Externalized to a package data file: see
# data/prompts/dashboard_output_contract.json. A missing/corrupt file fails
# fast at import time (boot error) via prompt_data.load_dashboard_output_contract.
_DASHBOARD_OUTPUT_CONTRACT = load_dashboard_output_contract()


class DashboardPromptRequest(BaseContract):
    """Provider input with scoped registry context and visible design intent."""

    design_request: DashboardDesignRequest
    prompt_context: PlannerPromptContext
    session_context: SessionContext | None = None


class DashboardDesignProposal(BaseContract):
    """Structured provider success envelope for dashboard design."""

    kind: Literal["dashboard_design"] = "dashboard_design"
    spec: DashboardDesignSpec


DashboardProviderOutcome = Annotated[
    DashboardDesignProposal | ClarificationRequest | Refusal,
    Field(discriminator="kind"),
]
# See planner._PLANNER_OUTCOME_ADAPTER: cast keeps mypy green with and without a warm shared cache.
_DASHBOARD_PROVIDER_OUTCOME_ADAPTER: TypeAdapter[DashboardProviderOutcome] = TypeAdapter(
    cast("type[DashboardProviderOutcome]", DashboardProviderOutcome)
)


class DashboardProviderResponse(BaseContract):
    """Raw provider output plus usage metadata."""

    raw_outcome: Any
    usage: ProviderUsage | None = None


class DashboardDesignerProvider(Protocol):
    """Mockable provider boundary for dashboard design."""

    def generate_dashboard_design(
        self,
        request: DashboardPromptRequest,
    ) -> DashboardProviderResponse:
        """Generate a structured dashboard-design outcome."""


class DashboardProviderError(RuntimeError):
    """Provider failure that can be surfaced without exposing raw payloads."""


class DashboardDesignRunResult(BaseContract):
    """End-to-end dashboard design result for tools and tests."""

    request_id: str
    status: Literal["designed", "clarification_requested", "refused", "provider_failed"]
    prompt_context: PlannerPromptContext
    provider_usage: ProviderUsage
    spec: DashboardDesignSpec | None = None
    clarification: ClarificationRequest | None = None
    refusal: Refusal | None = None
    error: RedactedError | None = None


class OllamaCloudDashboardProvider:
    """Pydantic AI adapter for dashboard design on Ollama Cloud."""

    def __init__(self, settings: DashboardProviderSettings) -> None:
        self.settings = settings

    def generate_dashboard_design(
        self,
        request: DashboardPromptRequest,
    ) -> DashboardProviderResponse:
        if self.settings.api_key is None:
            raise DashboardProviderError("Ollama Cloud API key is not configured.")

        started = time.perf_counter()
        try:
            pydantic_ai = importlib.import_module("pydantic_ai")
            openai_models = importlib.import_module("pydantic_ai.models.openai")
            openai_providers = importlib.import_module("pydantic_ai.providers.openai")
        except ImportError as exc:
            raise DashboardProviderError(
                "Dashboard design optional dependency pydantic-ai is not installed."
            ) from exc

        provider_cls = cast("Any", openai_providers).OpenAIProvider
        model_cls = getattr(
            openai_models,
            "OpenAIChatModel",
            getattr(openai_models, "OpenAIModel", None),
        )
        if model_cls is None:
            raise DashboardProviderError(
                "Installed pydantic-ai OpenAI model adapter is unsupported."
            )

        provider = provider_cls(
            base_url=f"{self.settings.host.rstrip('/')}/v1",
            api_key=self.settings.api_key.get_secret_value(),
        )
        model = model_cls(self.settings.model, provider=provider)
        agent_cls = cast("Any", pydantic_ai).Agent
        try:
            agent = agent_cls(
                model,
                output_type=DashboardProviderOutcome,
                system_prompt=SYSTEM_INSTRUCTIONS,
            )
        except TypeError:
            agent = agent_cls(
                model,
                result_type=DashboardProviderOutcome,
                system_prompt=SYSTEM_INSTRUCTIONS,
            )

        prompt = _provider_prompt(request)
        model_settings = {
            "temperature": self.settings.deterministic_temperature,
            "timeout": self.settings.timeout_seconds,
        }
        result: Any
        for attempt in range(self.settings.max_retries + 1):
            try:
                try:
                    result = agent.run_sync(prompt, model_settings=model_settings)
                except TypeError:
                    result = agent.run_sync(prompt)
                break
            except Exception as exc:
                if attempt >= self.settings.max_retries:
                    raise DashboardProviderError("Ollama Cloud dashboard request failed.") from exc
                time.sleep(min(2**attempt, 5))
        else:  # pragma: no cover - loop always returns or raises.
            raise DashboardProviderError("Ollama Cloud dashboard request failed.")

        raw_outcome = getattr(result, "output", getattr(result, "data", result))
        return DashboardProviderResponse(
            raw_outcome=raw_outcome,
            usage=_provider_usage_from_result(self.settings, result, _elapsed_ms(started)),
        )


class DashboardDesignTool:
    """Governed dashboard design boundary for the larger-model tool path."""

    def __init__(
        self,
        *,
        provider_settings: DashboardProviderSettings | None = None,
        provider: DashboardDesignerProvider | None = None,
        registry: SemanticMetricRegistry | None = None,
        policy: MetricValidationPolicy | None = None,
        dashboard_context_limit: int = 10,
        hostile_input_rejection: Literal["reject", "off"] = "reject",
        hostile_input_marker_run_len: int = 4,
        hostile_input_reject_non_ascii: bool = True,
        generic_opaque_message: str = GENERIC_OPAQUE_MESSAGE,
    ) -> None:
        self.provider_settings = provider_settings or DashboardProviderSettings()
        self.registry = registry or get_registry()
        # Dashboard scoped-context size: default reproduces the
        # earlier hardcoded ``limit=10`` behaviour byte-for-byte; the
        # composition root overrides it from ``Settings.retrieval
        # .dashboard_context_limit`` via ``interfaces.api._build_dashboard_tool``.
        self.dashboard_context_limit = dashboard_context_limit
        self.provider = provider or OllamaCloudDashboardProvider(self.provider_settings)
        # ``policy`` is normally supplied by the composition root
        # (``composition.build_validation_policy(settings.validation.dashboard)``)
        # via ``interfaces.api._build_dashboard_tool``. The fallback below
        # preserves the previous hardcoded ``require_time_window=False``
        # behaviour for any caller (tests, scripts) that constructs this tool
        # directly without going through Settings.
        self.query_validator = MetricQueryValidator(
            registry=self.registry,
            policy=policy or MetricValidationPolicy(require_time_window=False),
        )
        # Admission-time hostile-input gate, threaded from
        # SecuritySettings via interfaces.api._build_dashboard_tool. "off"
        # skips the admission check (rollback).
        self.hostile_input_rejection = hostile_input_rejection
        self.hostile_input_marker_run_len = hostile_input_marker_run_len
        self.hostile_input_reject_non_ascii = hostile_input_reject_non_ascii
        # Threaded from SecuritySettings via
        # interfaces.api._build_dashboard_tool instead of reading the module
        # constant directly at the point of use. Default reproduces
        # input_gate.GENERIC_OPAQUE_MESSAGE byte-for-byte.
        self.generic_opaque_message = generic_opaque_message

    def design(
        self,
        request: DashboardDesignRequest,
        *,
        session_context: SessionContext | None = None,
    ) -> DashboardDesignRunResult | str:
        # Admission-time hostile-input reject (character classes only).
        # Short-circuits to the bare opaque message (no DashboardDesignRunResult, no refusal/
        # error detail, no prompt_context construction, no provider call) --
        # interfaces.api.design_dashboard detects the plain-``str`` return
        # and responds with a generic-failure HTTP status, matching the
        # fully-opaque-channel contract shared with /ask and MCP.
        if self.hostile_input_rejection == "reject":
            hostile_reason = _hostile_input_reason(
                request,
                marker_run_len=self.hostile_input_marker_run_len,
                reject_non_ascii=self.hostile_input_reject_non_ascii,
            )
            if hostile_reason is not None:
                return self.generic_opaque_message

        inferred_prefixes = _scoped_metric_prefixes(request)
        prompt_context = _prompt_context_for_request(
            request,
            registry=self.registry,
            metric_prefixes=inferred_prefixes,
            limit=self.dashboard_context_limit,
        )
        usage = _empty_provider_usage(self.provider_settings)

        if not prompt_context.metrics:
            return DashboardDesignRunResult(
                request_id=request.request_id,
                status="clarification_requested",
                prompt_context=prompt_context,
                provider_usage=usage,
                clarification=ClarificationRequest(
                    question="Which approved CS2 metric should this dashboard focus on?",
                    reason=(
                        "No approved metrics matched the dashboard request, so the governed "
                        "designer needs a supported metric or metric family before planning."
                    ),
                ),
            )

        provider_request = DashboardPromptRequest(
            design_request=request,
            prompt_context=prompt_context,
            session_context=session_context,
        )
        try:
            provider_response = self.provider.generate_dashboard_design(provider_request)
            usage = provider_response.usage or usage
            outcome = validate_dashboard_outcome(provider_response.raw_outcome)
        except DashboardProviderError as exc:
            return self._error_result(
                request.request_id,
                prompt_context,
                usage,
                RedactedError(
                    kind=ErrorKind.PROVIDER,
                    message_redacted=str(exc),
                    retryable=True,
                ),
            )
        except ValidationError:
            return self._error_result(
                request.request_id,
                prompt_context,
                usage,
                RedactedError(
                    kind=ErrorKind.PROVIDER,
                    message_redacted="Provider returned invalid structured dashboard output.",
                    retryable=True,
                ),
            )

        if isinstance(outcome, ClarificationRequest):
            return DashboardDesignRunResult(
                request_id=request.request_id,
                status="clarification_requested",
                prompt_context=prompt_context,
                provider_usage=usage,
                clarification=outcome,
            )
        if isinstance(outcome, Refusal):
            return self._refusal_result(request.request_id, outcome, prompt_context, usage)

        validated_outcome = self._validate_design_spec(outcome, request, prompt_context)
        if isinstance(validated_outcome, ClarificationRequest):
            return DashboardDesignRunResult(
                request_id=request.request_id,
                status="clarification_requested",
                prompt_context=prompt_context,
                provider_usage=usage,
                clarification=validated_outcome,
                spec=outcome,
            )
        if isinstance(validated_outcome, Refusal):
            return self._refusal_result(
                request.request_id,
                validated_outcome,
                prompt_context,
                usage,
            )

        return DashboardDesignRunResult(
            request_id=request.request_id,
            status="designed",
            prompt_context=prompt_context,
            provider_usage=usage,
            spec=validated_outcome,
        )

    def _validate_design_spec(
        self,
        spec: DashboardDesignSpec,
        request: DashboardDesignRequest,
        prompt_context: PlannerPromptContext,
    ) -> DashboardDesignSpec | ClarificationRequest | Refusal:
        if spec.audience != request.audience or spec.use_case != request.use_case:
            return ClarificationRequest(
                question="Which audience and use case should this dashboard serve?",
                reason=(
                    "Dashboard output must preserve the requested audience and use case "
                    "before any preview or execution step."
                ),
                options=[request.audience, request.use_case],
            )
        if spec.global_filters != request.global_filters:
            return ClarificationRequest(
                question="Should the dashboard preserve the requested global filters exactly?",
                reason=(
                    "Dashboard output changed the user-provided global filters instead of "
                    "keeping the requested governed scope."
                ),
            )

        allowed_metric_ids = {metric.id for metric in prompt_context.metrics}
        for query, field_error in _iter_dashboard_queries(spec):
            out_of_scope = [
                metric_id
                for metric_id in query.metric_ids
                if metric_id not in allowed_metric_ids
            ]
            if out_of_scope:
                return Refusal(
                    reason=(
                        "Dashboard design referenced metrics outside the scoped approved context: "
                        f"{', '.join(out_of_scope)}."
                    ),
                    safety_classification=SafetyClassification.UNSUPPORTED,
                )

            try:
                metric_query = self._metric_query_from_dashboard_query(query)
                self.query_validator.validate(metric_query)
            except MetricValidationError as exc:
                return Refusal(
                    reason=exc.error.message_redacted,
                    safety_classification=exc.error.safety_classification,
                )

            if field_error is not None:
                return field_error

        return spec

    def _metric_query_from_dashboard_query(self, query: DashboardDataQuery) -> MetricQuery:
        metric_versions = {
            metric_id: self.registry.get_metric(metric_id).version for metric_id in query.metric_ids
        }
        return MetricQuery(
            metric_ids=query.metric_ids,
            metric_versions=metric_versions,
            dimensions=[Dimension(name=dimension) for dimension in query.dimensions],
            filters=query.filters,
            time_window=query.time_window,
            grain=query.grain,
            limit=query.limit,
            sort=query.sort,
            registry_checksum=self.registry.checksum,
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )

    def _refusal_result(
        self,
        request_id: str,
        refusal: Refusal,
        prompt_context: PlannerPromptContext,
        usage: ProviderUsage,
    ) -> DashboardDesignRunResult:
        return DashboardDesignRunResult(
            request_id=request_id,
            status="refused",
            prompt_context=prompt_context,
            provider_usage=usage,
            refusal=refusal,
            error=RedactedError(
                kind=(
                    ErrorKind.UNSAFE_REQUEST
                    if refusal.safety_classification is SafetyClassification.UNSAFE
                    else ErrorKind.UNSUPPORTED_METRIC
                ),
                # See planner._refusal_result -- sanitize
                # model-produced refusal.reason before it rides out via
                # payload["error"]["message_redacted"] in
                # dashboard_design_result_payload.
                message_redacted=sanitize_free_text(refusal.reason),
                safety_classification=refusal.safety_classification,
            ),
        )

    def _error_result(
        self,
        request_id: str,
        prompt_context: PlannerPromptContext,
        usage: ProviderUsage,
        error: RedactedError,
    ) -> DashboardDesignRunResult:
        return DashboardDesignRunResult(
            request_id=request_id,
            status="provider_failed",
            prompt_context=prompt_context,
            provider_usage=usage,
            error=error,
        )


def validate_dashboard_outcome(
    raw_outcome: Any,
) -> DashboardDesignSpec | ClarificationRequest | Refusal:
    """Validate provider output before any downstream dashboard handling."""
    outcome = _DASHBOARD_PROVIDER_OUTCOME_ADAPTER.validate_python(raw_outcome)
    if isinstance(outcome, DashboardDesignProposal):
        return outcome.spec
    return outcome


def _provider_prompt(request: DashboardPromptRequest) -> str:
    payload = {
        "user_intent": {
            "question": request.design_request.question,
            "audience": request.design_request.audience,
            "use_case": request.design_request.use_case,
            "global_filters": [
                metric_filter.model_dump(mode="json")
                for metric_filter in request.design_request.global_filters
            ],
        },
        "scoped_metric_context": request.prompt_context.model_dump(mode="json"),
        "visible_session_context": (
            request.session_context.model_dump(mode="json")
            if request.session_context is not None
            else None
        ),
        "allowed_widget_kinds": [
            "narrative",
            "kpi",
            "table",
            "bar_chart",
            "line_chart",
            "comparison",
        ],
        "output_contract": _DASHBOARD_OUTPUT_CONTRACT,
        "output_rules": [
            "audience and use_case must exactly match user_intent",
            "global_filters must exactly copy user_intent.global_filters",
            "every non-narrative widget must include a nested query object",
            "table columns may reference only query dimensions or metric_value",
            "chart and comparison value_field/y_field must be metric_value",
            (
                "do not use widget-level metric_id, dimensions, aggregation, x_axis, "
                "y_axis, or sort_by fields"
            ),
        ],
        "required_output_kinds": ["dashboard_design", "clarification", "refusal"],
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _scoped_query_text(request: DashboardDesignRequest) -> str:
    return request.question


def _prompt_context_for_request(
    request: DashboardDesignRequest,
    *,
    registry: SemanticMetricRegistry,
    metric_prefixes: tuple[str, ...],
    limit: int = 10,
) -> PlannerPromptContext:
    direct_metric_ids = _prechecked_metric_ids_for_request(
        request,
        registry=registry,
        metric_prefixes=metric_prefixes,
    )
    # `limit` was calibrated when only 9 metrics were accepted
    # registry-wide. Graduating the 14 player_round_combat metrics raises the
    # accepted pool to 23, and every one of them shares the family
    # `player_round_combat` (contributing "player"/"round"/"combat" tokens to
    # every one of their query-match scores) -- a hardcoded pre-narrowing
    # window can now be filled entirely by same-scoring cross-family matches
    # before `_narrow_prompt_context` gets a chance to scope down to the
    # requested metric_prefixes, silently dropping legitimate same-prefix
    # candidates (e.g. a team-only dashboard losing team metrics to player
    # noise). Match the full metric registry size here (mirrors the
    # `limit=registry.metadata.metric_count` already used in
    # `_prechecked_metric_ids_for_request` just above) so prefix-narrowing and
    # `_filter_prompt_context_metrics` -- not an arbitrary pre-narrowing
    # truncation -- decide what is actually relevant. `limit` (the
    # configurable `dashboard_context_limit`) is applied as a cap on
    # the final narrowed/filtered result below instead, so operators still
    # control prompt size without the registry layer re-introducing this bug.
    scoped = registry.scoped_context(
        query=_scoped_query_text(request),
        metric_names=direct_metric_ids,
        limit=registry.metadata.metric_count,
        fallback_to_all=False,
    )
    prompt_context = prompt_context_from_scoped(scoped)
    prompt_context = _narrow_prompt_context(prompt_context, metric_prefixes)
    prompt_context = _filter_prompt_context_metrics(prompt_context, request)
    return _cap_prompt_context_metrics(prompt_context, limit)


def _scoped_metric_prefixes(request: DashboardDesignRequest) -> tuple[str, ...]:
    text = " ".join([request.question, request.audience, request.use_case]).lower()
    prefixes: list[str] = []
    if re.search(r"\b(player|players|roster)\b", text):
        prefixes.append("player.")
    if re.search(r"\b(team|teams|coach|coaching)\b", text):
        prefixes.append("team.")
    return tuple(dict.fromkeys(prefixes))


def _prechecked_metric_ids_for_request(
    request: DashboardDesignRequest,
    *,
    registry: SemanticMetricRegistry,
    metric_prefixes: tuple[str, ...],
) -> tuple[str, ...]:
    query_text = _meaningful_query_text(request)
    query_tokens = _meaningful_query_tokens(request)
    candidates = registry.scoped_context(limit=registry.metadata.metric_count).metrics
    if metric_prefixes:
        candidates = tuple(
            metric
            for metric in candidates
            if any(metric.id.startswith(prefix) for prefix in metric_prefixes)
        )
    matched_ids: list[str] = []
    for metric in candidates:
        if _exact_metric_phrase_match(metric, query_text):
            matched_ids.append(metric.id)
            continue
        token_overlap = _metric_alias_tokens(metric) & query_tokens
        if _distinctive_single_token_match(metric, candidates, token_overlap):
            matched_ids.append(metric.id)
    return tuple(dict.fromkeys(matched_ids))


def _dashboard_free_text_candidates(request: DashboardDesignRequest) -> list[str]:
    """Every free-text value a dashboard design request carries user input in.

    The admission-time hostile-character check (``_hostile_input_reason``)
    scans each of them.
    """
    candidates = [request.question, request.audience, request.use_case]
    for metric_filter in request.global_filters:
        candidates.append(metric_filter.field)
        candidates.extend(_json_string_values(metric_filter.value))
    return candidates


def _hostile_input_reason(
    request: DashboardDesignRequest,
    *,
    marker_run_len: int,
    reject_non_ascii: bool,
) -> str | None:
    """First ``input_gate.detect_hostile_chars`` reason code found
    across every free-text value of ``request``, or ``None`` if clean."""
    for candidate in _dashboard_free_text_candidates(request):
        reason = detect_hostile_chars(
            candidate,
            marker_run_len=marker_run_len,
            reject_non_ascii=reject_non_ascii,
        )
        if reason is not None:
            return reason
    return None


def _narrow_prompt_context(
    prompt_context: PlannerPromptContext,
    metric_prefixes: tuple[str, ...],
) -> PlannerPromptContext:
    if not metric_prefixes:
        return prompt_context
    filtered_metrics = tuple(
        metric
        for metric in prompt_context.metrics
        if any(metric.id.startswith(prefix) for prefix in metric_prefixes)
    )
    if not filtered_metrics:
        return prompt_context
    context_hash = hashlib.sha256(
        json.dumps(
            {
                "checksum": prompt_context.registry_checksum,
                "metric_ids": [metric.id for metric in filtered_metrics],
                "version": prompt_context.registry_version,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    return PlannerPromptContext(
        registry_version=prompt_context.registry_version,
        registry_checksum=prompt_context.registry_checksum,
        context_hash=context_hash,
        families=tuple(sorted({metric.family for metric in filtered_metrics})),
        metrics=filtered_metrics,
    )


def _filter_prompt_context_metrics(
    prompt_context: PlannerPromptContext,
    request: DashboardDesignRequest,
) -> PlannerPromptContext:
    query_text = _meaningful_query_text(request)
    query_tokens = _meaningful_query_tokens(request)
    filtered_metrics = tuple(
        metric
        for metric in prompt_context.metrics
        if _metric_matches_request(metric, prompt_context.metrics, query_text, query_tokens)
    )
    if filtered_metrics == prompt_context.metrics:
        return prompt_context
    if not filtered_metrics:
        return PlannerPromptContext(
            registry_version=prompt_context.registry_version,
            registry_checksum=prompt_context.registry_checksum,
            context_hash=hashlib.sha256(
                json.dumps(
                    {
                        "checksum": prompt_context.registry_checksum,
                        "metric_ids": [],
                        "version": prompt_context.registry_version,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest(),
            families=(),
            metrics=(),
        )
    return PlannerPromptContext(
        registry_version=prompt_context.registry_version,
        registry_checksum=prompt_context.registry_checksum,
        context_hash=hashlib.sha256(
            json.dumps(
                {
                    "checksum": prompt_context.registry_checksum,
                    "metric_ids": [metric.id for metric in filtered_metrics],
                    "version": prompt_context.registry_version,
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest(),
        families=tuple(sorted({metric.family for metric in filtered_metrics})),
        metrics=filtered_metrics,
    )


def _cap_prompt_context_metrics(
    prompt_context: PlannerPromptContext,
    limit: int,
) -> PlannerPromptContext:
    """Cap the final narrowed/filtered context to at most `limit` metrics.

    Applied AFTER prefix-narrowing and relevance
    filtering rather than before (see `_prompt_context_for_request`), so the
    configurable `dashboard_context_limit` still bounds prompt size without
    reintroducing the pre-narrowing truncation bug R1 graduation exposed.
    """
    if len(prompt_context.metrics) <= limit:
        return prompt_context
    capped_metrics = prompt_context.metrics[:limit]
    context_hash = hashlib.sha256(
        json.dumps(
            {
                "checksum": prompt_context.registry_checksum,
                "metric_ids": [metric.id for metric in capped_metrics],
                "version": prompt_context.registry_version,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    return PlannerPromptContext(
        registry_version=prompt_context.registry_version,
        registry_checksum=prompt_context.registry_checksum,
        context_hash=context_hash,
        families=tuple(sorted({metric.family for metric in capped_metrics})),
        metrics=capped_metrics,
    )


def _meaningful_query_text(request: DashboardDesignRequest) -> str:
    return normalize_lookup_key(" ".join([request.question, request.audience, request.use_case]))


def _meaningful_query_tokens(request: DashboardDesignRequest) -> set[str]:
    return {
        token
        for token in _meaningful_query_text(request).split()
        if token not in _REQUEST_STOPWORDS and not token.isdigit() and len(token) >= 3
    }


def _metric_matches_request(
    metric: Any,
    scoped_metrics: tuple[Any, ...],
    query_text: str,
    query_tokens: set[str],
) -> bool:
    if _exact_metric_phrase_match(metric, query_text):
        return True
    if not query_tokens:
        return False
    overlap = _metric_overlap(metric, query_tokens)
    if len(overlap) >= 2:
        return True
    return _distinctive_single_token_match(metric, scoped_metrics, overlap)


def _exact_metric_phrase_match(metric: Any, query_text: str) -> bool:
    if not query_text:
        return False
    return any(
        phrase and phrase in query_text
        for phrase in (
            normalize_lookup_key(metric.name),
            *(normalize_lookup_key(synonym) for synonym in _metric_synonyms(metric)),
        )
    )


def _metric_overlap(metric: Any, query_tokens: set[str]) -> set[str]:
    metric_terms = normalize_lookup_key(
        " ".join(
            [
                metric.id,
                metric.name,
                metric.family.replace("_", " "),
                metric.description,
                *_metric_synonyms(metric),
                *_metric_example_texts(metric),
            ]
        )
    )
    return set(metric_terms.split()) & query_tokens


def _distinctive_single_token_match(
    metric: Any,
    scoped_metrics: tuple[Any, ...],
    overlap: set[str],
) -> bool:
    if len(overlap) != 1:
        return False
    token = next(iter(overlap))
    if token not in _metric_alias_tokens(metric):
        return False
    return sum(token in _metric_alias_tokens(candidate) for candidate in scoped_metrics) == 1


def _metric_alias_tokens(metric: Any) -> set[str]:
    aliases = normalize_lookup_key(
        " ".join(
            [
                metric.name,
                metric.family.replace("_", " "),
                *_metric_synonyms(metric),
            ]
        )
    )
    return {
        token
        for token in aliases.split()
        if token not in _REQUEST_STOPWORDS and token not in _NON_DISTINCTIVE_ALIAS_TOKENS
    }


def _metric_synonyms(metric: Any) -> tuple[str, ...]:
    synonyms = getattr(metric, "synonyms", None)
    if synonyms is not None:
        return tuple(synonyms)
    try:
        return get_registry().get_metric(metric.id).synonyms
    except (AttributeError, SemanticRegistryError):
        return ()


def _metric_example_texts(metric: Any) -> tuple[str, ...]:
    examples = getattr(metric, "examples", ())
    return tuple(
        example.question if hasattr(example, "question") else str(example) for example in examples
    )


def _iter_dashboard_queries(
    spec: DashboardDesignSpec,
) -> list[tuple[DashboardDataQuery, Refusal | None]]:
    queries: list[tuple[DashboardDataQuery, Refusal | None]] = []
    for section in spec.sections:
        for widget in section.widgets:
            if isinstance(widget, KpiWidget):
                queries.append((widget.query, None))
            elif isinstance(widget, TableWidget):
                queries.append((widget.query, _table_projection_error(widget)))
            elif isinstance(widget, BarChartWidget):
                queries.append(
                    (
                        widget.query,
                        _chart_projection_error(
                            widget.category_field,
                            widget.value_field,
                            widget.query,
                        ),
                    )
                )
            elif isinstance(widget, LineChartWidget):
                queries.append(
                    (
                        widget.query,
                        _chart_projection_error(
                            widget.x_field,
                            widget.y_field,
                            widget.query,
                        ),
                    )
                )
            elif isinstance(widget, ComparisonWidget):
                queries.append(
                    (
                        widget.query,
                        _chart_projection_error(
                            widget.comparison_field,
                            widget.value_field,
                            widget.query,
                        ),
                    )
                )
    return queries


def _table_projection_error(widget: TableWidget) -> Refusal | None:
    supported = set(widget.query.dimensions) | {"metric_value"}
    unsupported = [column for column in widget.columns if column not in supported]
    if unsupported:
        return Refusal(
            reason=(
                f"Table widget columns must reference dashboard dimensions or metric_value. "
                f"Unsupported columns: {', '.join(unsupported)}."
            ),
            safety_classification=SafetyClassification.UNSUPPORTED,
        )
    return None


def _chart_projection_error(
    category_field: str,
    value_field: str,
    query: DashboardDataQuery,
) -> Refusal | None:
    if category_field not in set(query.dimensions):
        return Refusal(
            reason=(
                f"Widget field {category_field} must reference one of the query dimensions: "
                f"{', '.join(query.dimensions)}."
            ),
            safety_classification=SafetyClassification.UNSUPPORTED,
        )
    if value_field != "metric_value":
        return Refusal(
            reason="Dashboard chart value fields must use metric_value.",
            safety_classification=SafetyClassification.UNSUPPORTED,
        )
    return None


def _json_string_values(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        return [item for entry in value for item in _json_string_values(entry)]
    return []


def _empty_provider_usage(settings: DashboardProviderSettings) -> ProviderUsage:
    return ProviderUsage(
        provider=settings.provider,
        model=settings.model,
        streamed=settings.streaming,
        usage_available=False,
    )


def _provider_usage_from_result(
    settings: DashboardProviderSettings,
    result: Any,
    latency_ms: int,
) -> ProviderUsage:
    raw_usage = getattr(result, "usage", None)
    if callable(raw_usage):
        raw_usage = raw_usage()
    prompt_tokens = _usage_value(raw_usage, "prompt_tokens", "request_tokens", "input_tokens")
    completion_tokens = _usage_value(
        raw_usage,
        "completion_tokens",
        "response_tokens",
        "output_tokens",
    )
    total_tokens = _usage_value(raw_usage, "total_tokens")
    if total_tokens is None and prompt_tokens is not None and completion_tokens is not None:
        total_tokens = prompt_tokens + completion_tokens
    return ProviderUsage(
        provider=settings.provider,
        model=settings.model,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        total_tokens=total_tokens,
        latency_ms=latency_ms,
        streamed=settings.streaming,
        usage_available=any(
            value is not None for value in (prompt_tokens, completion_tokens, total_tokens)
        ),
    )


def _usage_value(raw_usage: Any, *names: str) -> int | None:
    if raw_usage is None:
        return None
    for name in names:
        value = getattr(raw_usage, name, None)
        if value is None and isinstance(raw_usage, dict):
            value = raw_usage.get(name)
        if isinstance(value, int):
            return value
    return None


def _elapsed_ms(started: float) -> int:
    return max(0, round((time.perf_counter() - started) * 1000))
