"""Governed dashboard preview service.

Accepts a validated DashboardDesignSpec, re-validates every widget binding
against the semantic registry, executes each data widget's approved metric
query through the existing governed execution path, and returns a
redaction-safe DashboardPreviewResult.

No raw SQL is returned.  No dashboard-specific arbitrary query path is added.
All data widget queries are translated to MetricQuery and executed through
the existing MetricSqlCompiler + executor boundary.
"""

from __future__ import annotations

import time
from typing import Literal, Protocol

from cs2_analytics_agent.query_engine import QueryEngineError, QueryEngineTimeoutError
from cs2_metric_compiler.compiler import (
    CompiledMetricQuery,
    MetricCompilationError,
    MetricSqlCompiler,
)
from cs2_metric_compiler.validator import (
    MetricQueryValidator,
    MetricValidationError,
    MetricValidationPolicy,
)
from cs2_metric_contracts.contracts import (
    BarChartWidget,
    ComparisonWidget,
    DashboardDataQuery,
    DashboardPreviewRequest,
    DashboardPreviewResult,
    Dimension,
    ErrorKind,
    KpiWidget,
    LineChartWidget,
    MetricQuery,
    MetricResult,
    NarrativeWidget,
    RedactedError,
    SafetyClassification,
    TableWidget,
    WidgetPreviewResult,
    WidgetPreviewStatus,
)
from cs2_semantic_registry import SemanticRegistryError, get_registry
from cs2_semantic_registry.registry import SemanticMetricRegistry


class PreviewExecutor(Protocol):
    """Minimal executor surface used by the preview service."""

    def execute(self, compiled: CompiledMetricQuery) -> MetricResult:
        """Execute a compiled governed metric query."""


class DashboardPreviewService:
    """Validate and materialize governed dashboard previews.

    Every data widget binding is re-validated against the registry before
    execution.  Partial failures are captured per widget.  No SQL is returned.
    """

    def __init__(
        self,
        *,
        executor: PreviewExecutor,
        registry: SemanticMetricRegistry | None = None,
        include_staged_metrics: bool = False,
        policy: MetricValidationPolicy | None = None,
    ) -> None:
        self.executor = executor
        self.registry = registry or get_registry()
        self.include_staged_metrics = include_staged_metrics
        # ``policy`` is normally supplied by the composition root
        # (``composition.build_validation_policy(settings.validation.dashboard)``)
        # via ``interfaces.api.create_app``. The fallback below preserves the
        # previous hardcoded ``require_time_window=False`` behaviour for any
        # caller (tests, scripts) that constructs this service directly
        # without going through Settings.
        # Fix: previously ``self.compiler`` was built with NO policy
        # (so its *internal* validate() call -- MetricSqlCompiler._compile_uncached
        # re-validates every query before rendering SQL -- silently defaulted to
        # require_time_window=True), while ``self.validator`` (used for the
        # separate step-2 pre-validate) explicitly set require_time_window=False.
        # That gap was never exercised by tests (every existing widget fixture
        # supplies a time_window), but it meant a real widget query with no
        # time_window would pass step 2 and then fail at step 3 (compile).
        # Both are now built from the SAME resolved policy so the dashboard
        # profile's require_time_window=False applies consistently end-to-end.
        resolved_policy = policy or MetricValidationPolicy(require_time_window=False)
        # NO cache_settings here, deliberately. This surface runs
        # under the dashboard profile (require_time_window=False); a
        # compiled-query-cache HIT skips policy-dependent validation and the
        # cache key does not fingerprint the policy, so caching widget
        # compiles here could later satisfy a query-profile /query request
        # that must be refused for a missing time window.
        self.compiler = MetricSqlCompiler(
            registry=self.registry,
            include_staged_metrics=include_staged_metrics,
            policy=resolved_policy,
        )
        self.validator = MetricQueryValidator(
            registry=self.registry,
            policy=resolved_policy,
            include_staged_metrics=include_staged_metrics,
        )

    def preview(self, request: DashboardPreviewRequest) -> DashboardPreviewResult:
        """Validate all widget bindings and execute data widgets.

        Returns a DashboardPreviewResult with per-widget statuses.
        """
        global_started = time.perf_counter()
        spec = request.spec
        widget_results: list[WidgetPreviewResult] = []

        for section in spec.sections:
            for widget in section.widgets:
                if isinstance(widget, NarrativeWidget):
                    # Narrative widgets have no data binding to execute.
                    widget_results.append(
                        WidgetPreviewResult(
                            widget_id=widget.widget_id,
                            widget_kind=widget.kind,
                            status=WidgetPreviewStatus.OK,
                            # Narrative widgets carry no data binding, so
                            # they are inherently safe — classify explicitly now
                            # that the contract default is fail-closed UNCLASSIFIED.
                            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
                        )
                    )
                else:
                    widget_results.append(self._preview_data_widget(widget))

        succeeded = sum(1 for w in widget_results if w.status is WidgetPreviewStatus.OK)
        failed = sum(1 for w in widget_results if w.status is not WidgetPreviewStatus.OK)
        total = len(widget_results)

        overall_status: Literal["ok", "partial", "failed"]
        if failed == 0:
            overall_status = "ok"
        elif succeeded > 0:
            overall_status = "partial"
        else:
            overall_status = "failed"

        return DashboardPreviewResult(
            preview_id=request.preview_id,
            dashboard_id=spec.dashboard_id,
            title=spec.title,
            status=overall_status,
            widget_results=widget_results,
            total_widgets=total,
            succeeded_widgets=succeeded,
            failed_widgets=failed,
            registry_checksum=self.registry.checksum,
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
            elapsed_ms=_elapsed_ms(global_started),
        )

    def _preview_data_widget(
        self,
        widget: KpiWidget | TableWidget | BarChartWidget | LineChartWidget | ComparisonWidget,
    ) -> WidgetPreviewResult:
        query = widget.query
        widget_started = time.perf_counter()

        # Step 1: translate dashboard query -> MetricQuery using the same
        # pattern as DashboardDesignTool._metric_query_from_dashboard_query.
        try:
            metric_query = self._metric_query_from_dashboard_query(query)
        except (SemanticRegistryError, ValueError) as exc:
            return WidgetPreviewResult(
                widget_id=widget.widget_id,
                widget_kind=widget.kind,
                status=WidgetPreviewStatus.VALIDATION_FAILED,
                error=RedactedError(
                    kind=ErrorKind.UNSUPPORTED_METRIC,
                    message_redacted=str(exc),
                    safety_classification=SafetyClassification.UNSUPPORTED,
                ),
                safety_classification=SafetyClassification.UNSUPPORTED,
                elapsed_ms=_elapsed_ms(widget_started),
            )

        # Step 2: validate the MetricQuery through the existing validator.
        try:
            self.validator.validate(metric_query)
        except MetricValidationError as exc:
            return WidgetPreviewResult(
                widget_id=widget.widget_id,
                widget_kind=widget.kind,
                status=WidgetPreviewStatus.VALIDATION_FAILED,
                error=exc.error,
                safety_classification=exc.error.safety_classification,
                elapsed_ms=_elapsed_ms(widget_started),
            )

        # Step 3: compile via MetricSqlCompiler (governed path).
        try:
            compiled, _ = self.compiler.compile(metric_query)
        except (MetricValidationError, MetricCompilationError) as exc:
            return WidgetPreviewResult(
                widget_id=widget.widget_id,
                widget_kind=widget.kind,
                status=WidgetPreviewStatus.COMPILATION_FAILED,
                error=exc.error,
                safety_classification=exc.error.safety_classification,
                elapsed_ms=_elapsed_ms(widget_started),
            )
        except SemanticRegistryError as exc:
            return WidgetPreviewResult(
                widget_id=widget.widget_id,
                widget_kind=widget.kind,
                status=WidgetPreviewStatus.COMPILATION_FAILED,
                error=exc.error,
                safety_classification=SafetyClassification.UNSUPPORTED,
                elapsed_ms=_elapsed_ms(widget_started),
            )

        # Step 4: execute through the bounded query-engine executor.
        try:
            result = self.executor.execute(compiled)
        except (QueryEngineTimeoutError, QueryEngineError) as exc:
            diagnostic = exc.diagnostic
            return WidgetPreviewResult(
                widget_id=widget.widget_id,
                widget_kind=widget.kind,
                status=WidgetPreviewStatus.EXECUTION_FAILED,
                sql_hash=compiled.metadata.sql_hash,
                metric_provenance=compiled.metric_provenance,
                error=RedactedError(
                    kind=ErrorKind.QUERY_ENGINE,
                    message_redacted=str(exc),
                    retryable=diagnostic.retryable if diagnostic is not None else True,
                    cause_hash=diagnostic.cause_hash if diagnostic is not None else None,
                    query_engine_failure=diagnostic,
                ),
                # The query was validated + compiled through the governed
                # path (steps 2-3 passed); execution failed for operational
                # reasons, so it stays SAFE — set explicitly now that the contract
                # default is fail-closed UNCLASSIFIED.
                safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
                elapsed_ms=_elapsed_ms(widget_started),
            )

        # Step 5: return a redaction-safe widget result.
        return WidgetPreviewResult(
            widget_id=widget.widget_id,
            widget_kind=widget.kind,
            status=WidgetPreviewStatus.OK,
            rows=result.rows,
            row_count=result.result_summary.row_count,
            truncated=result.result_summary.truncated,
            caveats=result.caveats,
            metric_provenance=result.metric_provenance,
            sql_hash=result.sql_hash,
            query_engine_metadata=result.query_engine_metadata,
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
            elapsed_ms=_elapsed_ms(widget_started),
        )

    def _metric_query_from_dashboard_query(self, query: DashboardDataQuery) -> MetricQuery:
        """Translate a validated DashboardDataQuery to a governed MetricQuery.

        Mirrors DashboardDesignTool._metric_query_from_dashboard_query exactly.
        """
        metric_versions = {
            metric_id: self.registry.get_metric(metric_id).version
            for metric_id in query.metric_ids
        }
        return MetricQuery(
            metric_ids=query.metric_ids,
            metric_versions=metric_versions,
            dimensions=[Dimension(name=dim) for dim in query.dimensions],
            filters=query.filters,
            time_window=query.time_window,
            grain=query.grain,
            limit=query.limit,
            sort=query.sort,
            registry_checksum=self.registry.checksum,
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )


def _elapsed_ms(started: float) -> int:
    return max(0, round((time.perf_counter() - started) * 1000))
