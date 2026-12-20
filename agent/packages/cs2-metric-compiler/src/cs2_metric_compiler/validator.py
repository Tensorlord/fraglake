"""Validation boundary for governed metric queries."""

from __future__ import annotations

import re
from collections.abc import Sequence

from pydantic import Field

from cs2_metric_contracts.contracts import (
    DEFAULT_TIME_WINDOW_LABEL,
    MINIMUM_SAMPLE_FIELD_PREFIX as MINIMUM_SAMPLE_FIELD_PREFIX,
    TIME_WINDOW_REQUIRED_MESSAGE,
    WINDOW_FILTER_FIELDS as WINDOW_FILTER_FIELDS,
    BaseContract,
    ErrorKind,
    FilterOperator,
    JsonValue,
    MetricFilter,
    MetricQuery,
    RedactedError,
    SafetyClassification,
)
from cs2_semantic_registry import (
    MetricDefinition,
    SemanticMetricRegistry,
    SemanticRegistryError,
    get_registry,
)

_SQL_FRAGMENT_RE = re.compile(
    r"\b("
    r"select|insert|update|delete|drop|alter|create|truncate|merge|grant|revoke|"
    r"execute|call|copy|attach|detach|pragma|from|join|union"
    r")\b|--|/\*|\*/|;",
    re.IGNORECASE,
)

_UNSUPPORTED_FILTER_OPERATORS = {FilterOperator.CONTAINS}

# recent_n_periods must positively bound the window: EQ (exactly the Nth-most-
# recent period) or LTE (the most recent N periods) only -- GT/GTE/NE/IN/BETWEEN
# would describe an unbounded or inverted window, which the DENSE_RANK rank
# column can't render safely.
_WINDOW_FILTER_OPERATORS = frozenset({FilterOperator.EQ, FilterOperator.LTE})
_MIN_WINDOW_N = 1
_MAX_WINDOW_N = 50


class MetricValidationPolicy(BaseContract):
    """Configurable safety limits for metric query validation."""

    require_time_window: bool = True
    max_unbounded_result_limit: int = Field(default=25, gt=0, le=1000)
    max_filter_list_values: int = Field(default=50, gt=0, le=500)
    max_filter_string_value_length: int = Field(default=200, gt=0, le=2000)


class MetricQueryValidationResult(BaseContract):
    """Resolved registry context for a validated metric query."""

    query: MetricQuery
    metrics: tuple[MetricDefinition, ...]
    metric_ids: tuple[str, ...]
    dimensions: tuple[str, ...]
    filter_fields: tuple[str, ...]
    sort_fields: tuple[str, ...]
    registry_checksum: str


class MetricValidationError(Exception):
    """Programmatic validation failure with a redaction-safe error payload."""

    def __init__(self, error: RedactedError) -> None:
        self.error = error
        super().__init__(error.message_redacted)


class MetricQueryValidator:
    """Validate structured metric queries against the semantic registry."""

    def __init__(
        self,
        registry: SemanticMetricRegistry | None = None,
        policy: MetricValidationPolicy | None = None,
        *,
        include_staged_metrics: bool = False,
    ) -> None:
        self.registry = registry or get_registry()
        self.policy = policy or MetricValidationPolicy()
        self.include_staged_metrics = include_staged_metrics

    def validate(self, query: MetricQuery) -> MetricQueryValidationResult:
        """Validate and resolve a metric query without rendering SQL."""
        self._require_safe_classification(query)
        self._reject_raw_sql_fragments(query)
        self._require_registry_checksum(query)
        metrics = self._resolve_metrics(query.metric_ids)
        self._require_metric_versions(query, metrics)
        self._require_compatible_grain(query, metrics)

        dimensions = tuple(dimension.name for dimension in query.dimensions)
        self._require_unique_values("dimensions", dimensions)
        self._require_supported_dimensions(metrics, dimensions)

        filter_fields = tuple(metric_filter.field for metric_filter in query.filters)
        self._require_supported_filters(metrics, query.filters)
        self._require_time_and_scan_bounds(query)

        sort_fields = tuple(sort.field for sort in query.sort)
        self._require_supported_sort_fields(metrics, dimensions, sort_fields)

        return MetricQueryValidationResult(
            query=query,
            metrics=metrics,
            metric_ids=tuple(metric.id for metric in metrics),
            dimensions=dimensions,
            filter_fields=filter_fields,
            sort_fields=sort_fields,
            registry_checksum=self.registry.checksum,
        )

    def _require_safe_classification(self, query: MetricQuery) -> None:
        if query.safety_classification is not SafetyClassification.SAFE_METRIC_QUERY:
            self._raise(
                ErrorKind.UNSAFE_REQUEST,
                "Metric query was not classified as safe.",
                safety_classification=query.safety_classification,
            )

    def _reject_raw_sql_fragments(self, query: MetricQuery) -> None:
        # Only scan structural identifiers for SQL fragments.  Filter *values*
        # are always rendered as bind parameters by the compiler, so they must
        # NOT be scanned here — legitimate player/team/map names may legally
        # contain words like "drop", "select", or a semicolon character.
        # Value shape and length bounds are enforced separately in
        # _require_filter_value_shape / _require_filter_value_bounds.
        structural: list[str] = [*query.metric_ids, query.grain]
        structural.extend(dimension.name for dimension in query.dimensions)
        structural.extend(metric_filter.field for metric_filter in query.filters)
        structural.extend(sort.field for sort in query.sort)

        if any(_SQL_FRAGMENT_RE.search(candidate) for candidate in structural):
            self._raise(
                ErrorKind.UNSAFE_REQUEST,
                "Raw SQL fragments are not accepted in metric queries.",
                safety_classification=SafetyClassification.UNSAFE,
            )

    def _require_registry_checksum(self, query: MetricQuery) -> None:
        if query.registry_checksum != self.registry.checksum:
            self._raise(
                ErrorKind.VALIDATION,
                "Metric query registry checksum does not match the active registry.",
            )

    def _resolve_metrics(self, metric_ids: Sequence[str]) -> tuple[MetricDefinition, ...]:
        resolved: list[MetricDefinition] = []
        seen: set[str] = set()
        for metric_id in metric_ids:
            try:
                metric = self.registry.get_metric(
                    metric_id,
                    include_staged=self.include_staged_metrics,
                )
            except SemanticRegistryError as error:
                raise MetricValidationError(error.error) from error
            if metric.id in seen:
                self._raise(ErrorKind.VALIDATION, f"Duplicate metric requested: {metric.id}.")
            resolved.append(metric)
            seen.add(metric.id)
        return tuple(resolved)

    def _require_metric_versions(
        self,
        query: MetricQuery,
        metrics: Sequence[MetricDefinition],
    ) -> None:
        for metric in metrics:
            requested_version = query.metric_versions.get(metric.id)
            if requested_version is not None and requested_version != metric.version:
                self._raise(
                    ErrorKind.VALIDATION,
                    f"Metric version mismatch for {metric.id}.",
                )

    def _require_compatible_grain(
        self,
        query: MetricQuery,
        metrics: Sequence[MetricDefinition],
    ) -> None:
        grains = {metric.grain for metric in metrics}
        if query.grain not in grains or len(grains) != 1:
            self._raise(
                ErrorKind.VALIDATION,
                "Metric query grain must match all requested metric grains.",
            )

        if len(metrics) > 1:
            source_views = {metric.source_view for metric in metrics}
            families = {metric.family for metric in metrics}
            template_prefixes = {
                metric.formula_template.template_id.split("_", maxsplit=1)[0] for metric in metrics
            }
            if len(source_views) != 1 or len(families) != 1 or len(template_prefixes) != 1:
                self._raise(
                    ErrorKind.VALIDATION,
                    "Multi-metric queries require a shared grain, source view, and family.",
                )

    def _require_supported_dimensions(
        self,
        metrics: Sequence[MetricDefinition],
        dimensions: Sequence[str],
    ) -> None:
        for metric in metrics:
            unsupported = tuple(
                dimension for dimension in dimensions if dimension not in metric.allowed_dimensions
            )
            if unsupported:
                self._raise(
                    ErrorKind.UNSUPPORTED_DIMENSION,
                    (
                        f"Unsupported dimensions for {metric.id}: {', '.join(unsupported)}. "
                        f"Allowed dimensions: {', '.join(metric.allowed_dimensions)}."
                    ),
                )

    def _require_supported_filters(
        self,
        metrics: Sequence[MetricDefinition],
        filters: Sequence[MetricFilter],
    ) -> None:
        for metric_filter in filters:
            if metric_filter.operator in _UNSUPPORTED_FILTER_OPERATORS:
                self._raise(
                    ErrorKind.VALIDATION,
                    f"Unsupported filter operator for {metric_filter.field}.",
                )
            if metric_filter.value_is_redacted:
                self._raise(
                    ErrorKind.VALIDATION,
                    f"Redacted filter values cannot be compiled for {metric_filter.field}.",
                )
            self._require_filter_value_shape(metric_filter)
            self._require_minimum_sample_filter(metric_filter)
            self._require_window_filter(metric_filter)

        for metric in metrics:
            unsupported = tuple(
                metric_filter.field
                for metric_filter in filters
                if metric_filter.field not in metric.allowed_filters
            )
            if unsupported:
                self._raise(
                    ErrorKind.VALIDATION,
                    (
                        f"Unsupported filters for {metric.id}: {', '.join(unsupported)}. "
                        f"Allowed filters: {', '.join(metric.allowed_filters)}."
                    ),
                )

    def _require_filter_value_shape(self, metric_filter: MetricFilter) -> None:
        value = metric_filter.value
        if isinstance(value, dict):
            self._raise(
                ErrorKind.VALIDATION,
                f"Structured object filters are not supported for {metric_filter.field}.",
            )
        if isinstance(value, list) and len(value) > self.policy.max_filter_list_values:
            self._raise(
                ErrorKind.VALIDATION,
                f"Filter list for {metric_filter.field} exceeds the configured maximum.",
            )
        self._require_filter_value_bounds(metric_filter)

    def _require_filter_value_bounds(self, metric_filter: MetricFilter) -> None:
        """Enforce length and type bounds on bind-parameter values.

        Filter values are passed to the query engine as parameterized bind
        values — they are never interpolated into SQL.  This method enforces
        size/type constraints so that values remain bounded and well-typed,
        without scanning their text content for SQL keywords.
        """
        max_len = self.policy.max_filter_string_value_length
        value = metric_filter.value
        field = metric_filter.field

        if isinstance(value, str) and len(value) > max_len:
            self._raise(
                ErrorKind.VALIDATION,
                f"Filter string value for {field} exceeds the maximum allowed length.",
            )
        if isinstance(value, list):
            for item in value:
                if isinstance(item, str) and len(item) > max_len:
                    self._raise(
                        ErrorKind.VALIDATION,
                        f"Filter list item for {field} exceeds the maximum allowed length.",
                    )

    def _require_minimum_sample_filter(self, metric_filter: MetricFilter) -> None:
        if not metric_filter.field.startswith(MINIMUM_SAMPLE_FIELD_PREFIX):
            return
        if metric_filter.operator not in {FilterOperator.EQ, FilterOperator.GT, FilterOperator.GTE}:
            self._raise(
                ErrorKind.VALIDATION,
                f"Minimum sample filter {metric_filter.field} must not lower sample bounds.",
            )
        value = metric_filter.value
        if not isinstance(value, int | float) or isinstance(value, bool) or value < 0:
            self._raise(
                ErrorKind.VALIDATION,
                f"Minimum sample filter {metric_filter.field} requires a non-negative number.",
            )

    def _require_window_filter(self, metric_filter: MetricFilter) -> None:
        if metric_filter.field not in WINDOW_FILTER_FIELDS:
            return
        if metric_filter.operator not in _WINDOW_FILTER_OPERATORS:
            self._raise(
                ErrorKind.VALIDATION,
                f"Window filter {metric_filter.field} must use eq or lte.",
            )
        value = metric_filter.value
        if (
            not isinstance(value, int)
            or isinstance(value, bool)
            or not (_MIN_WINDOW_N <= value <= _MAX_WINDOW_N)
        ):
            self._raise(
                ErrorKind.VALIDATION,
                (
                    f"Window filter {metric_filter.field} requires an integer between "
                    f"{_MIN_WINDOW_N} and {_MAX_WINDOW_N}."
                ),
            )

    def _require_time_and_scan_bounds(self, query: MetricQuery) -> None:
        has_complete_time_window = (
            query.time_window is not None
            and query.time_window.start is not None
            and query.time_window.end is not None
        )
        if self.policy.require_time_window and not has_complete_time_window:
            self._raise(
                ErrorKind.CLARIFICATION_REQUIRED,
                TIME_WINDOW_REQUIRED_MESSAGE,
            )

        # The planner may inject a default (last-90-days) window
        # when a question carries no date signal at all. That injected
        # window is tagged with DEFAULT_TIME_WINDOW_LABEL so it still
        # counts as "unbounded" for this scan-size guard -- an implicit
        # default must never be able to rescue a broad, unfiltered,
        # over-limit request from the refusal it would otherwise get.
        is_default_injected_window = (
            query.time_window is not None and query.time_window.label == DEFAULT_TIME_WINDOW_LABEL
        )
        has_selective_filter = any(
            _is_selective_filter(metric_filter) for metric_filter in query.filters
        )
        if (
            (not has_complete_time_window or is_default_injected_window)
            and not has_selective_filter
            and query.limit > self.policy.max_unbounded_result_limit
        ):
            self._raise(
                ErrorKind.VALIDATION,
                "Metric query would perform a broad unbounded scan.",
            )

    def _require_supported_sort_fields(
        self,
        metrics: Sequence[MetricDefinition],
        dimensions: Sequence[str],
        sort_fields: Sequence[str],
    ) -> None:
        if not sort_fields:
            return
        metric_sort_fields = {
            metric.id for metric in metrics
        } | {
            metric.formula_template.template_id for metric in metrics
        }
        if len(metrics) == 1:
            metric_sort_fields |= {"metric_value", "value"}
        supported = set(dimensions) | metric_sort_fields
        unsupported = tuple(sort_field for sort_field in sort_fields if sort_field not in supported)
        if unsupported:
            self._raise(
                ErrorKind.VALIDATION,
                f"Unsupported sort fields: {', '.join(unsupported)}.",
            )

    def _require_unique_values(self, label: str, values: Sequence[str]) -> None:
        seen: set[str] = set()
        for value in values:
            if value in seen:
                self._raise(ErrorKind.VALIDATION, f"Duplicate {label} value: {value}.")
            seen.add(value)

    def _raise(
        self,
        kind: ErrorKind,
        message: str,
        *,
        safety_classification: SafetyClassification = SafetyClassification.UNSUPPORTED,
    ) -> None:
        raise MetricValidationError(
            RedactedError(
                kind=kind,
                message_redacted=message,
                safety_classification=safety_classification,
            )
        )


def validate_metric_query(
    query: MetricQuery,
    *,
    registry: SemanticMetricRegistry | None = None,
    policy: MetricValidationPolicy | None = None,
    include_staged_metrics: bool = False,
) -> MetricQueryValidationResult:
    """Validate a structured metric query with the default registry."""
    return MetricQueryValidator(
        registry=registry,
        policy=policy,
        include_staged_metrics=include_staged_metrics,
    ).validate(query)


def _string_values(value: JsonValue) -> tuple[str, ...]:
    if isinstance(value, str):
        return (value,)
    if isinstance(value, list):
        return tuple(item for item in value if isinstance(item, str))
    if isinstance(value, dict):
        return tuple(item for item in value.values() if isinstance(item, str))
    return ()


def _is_selective_filter(metric_filter: MetricFilter) -> bool:
    # recent_n_periods is NON-selective: it bounds each entity's OWN
    # row count (via the DENSE_RANK rank column), not the total scan size across
    # every entity in scope, so it must never rescue a broad unbounded scan from
    # the max_unbounded_result_limit guard the way a real narrowing filter does.
    return (
        metric_filter.field not in {"date", *WINDOW_FILTER_FIELDS}
        and not metric_filter.field.startswith(MINIMUM_SAMPLE_FIELD_PREFIX)
    )
