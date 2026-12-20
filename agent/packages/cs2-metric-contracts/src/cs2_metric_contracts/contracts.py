"""Typed contracts shared by the agent boundaries.

The contracts intentionally describe governed metric queries and audit metadata,
not unrestricted SQL interfaces.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from enum import StrEnum
from typing import Annotated, Any, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator


def utc_now() -> datetime:
    return datetime.now(UTC)


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex}"


JsonScalar = str | int | float | bool | None
JsonValue = JsonScalar | list[JsonScalar] | dict[str, JsonScalar]


class SafetyClassification(StrEnum):
    # Non-committal, fail-closed default for governed contracts. An object
    # constructed OUTSIDE the validated planner path carries this value and can
    # never silently inherit "safe". The planner / validator / preview mint sites
    # set SAFE_METRIC_QUERY explicitly only after their checks pass; refusal paths
    # set UNSAFE / UNSUPPORTED / NEEDS_CLARIFICATION explicitly.
    UNCLASSIFIED = "unclassified"
    SAFE_METRIC_QUERY = "safe_metric_query"
    NEEDS_CLARIFICATION = "needs_clarification"
    UNSUPPORTED = "unsupported"
    UNSAFE = "unsafe"


class FilterOperator(StrEnum):
    EQ = "eq"
    NE = "ne"
    LT = "lt"
    LTE = "lte"
    GT = "gt"
    GTE = "gte"
    IN = "in"
    NOT_IN = "not_in"
    BETWEEN = "between"
    CONTAINS = "contains"


class SortDirection(StrEnum):
    ASC = "asc"
    DESC = "desc"


class QueryDialect(StrEnum):
    TRINO = "trino"
    DUCKDB = "duckdb"
    CLICKHOUSE = "clickhouse"


class QueryEngineFailureKind(StrEnum):
    TIMEOUT = "timeout"
    CANCELLATION = "cancellation"
    CONNECTION_ABORT = "connection_abort"
    TRINO_USER_ERROR = "trino_user_error"
    TRINO_EXTERNAL_ERROR = "trino_external_error"
    UNKNOWN = "unknown"


class CacheLayer(StrEnum):
    SEMANTIC_REGISTRY = "semantic_registry"
    SCOPED_CONTEXT = "scoped_context"
    COMPILED_QUERY = "compiled_query"
    RESULT = "result"
    HEALTH_CONTRACT = "health_contract"
    PROVIDER_METADATA = "provider_metadata"


class CacheStatus(StrEnum):
    DISABLED = "disabled"
    MISS = "miss"
    HIT = "hit"
    BYPASSED = "bypassed"
    INVALIDATED = "invalidated"


class FindingOutcome(StrEnum):
    ANSWERED = "answered"
    CLARIFICATION_REQUESTED = "clarification_requested"
    REFUSED = "refused"
    VALIDATION_FAILED = "validation_failed"
    EXECUTION_FAILED = "execution_failed"
    PROVIDER_FAILED = "provider_failed"


class RetentionClass(StrEnum):
    DEFAULT = "default"
    DEBUG = "debug"
    SENSITIVE = "sensitive"
    DELETE_REQUESTED = "delete_requested"


class ErrorKind(StrEnum):
    CONFIGURATION = "configuration"
    CLARIFICATION_REQUIRED = "clarification_required"
    UNSUPPORTED_METRIC = "unsupported_metric"
    UNSUPPORTED_DIMENSION = "unsupported_dimension"
    UNSAFE_REQUEST = "unsafe_request"
    VALIDATION = "validation"
    COMPILATION = "compilation"
    QUERY_ENGINE = "query_engine"
    PROVIDER = "provider"
    # Per-identity inbound rate limit exceeded (429 + Retry-After).
    RATE_LIMITED = "rate_limited"


class AuditEventType(StrEnum):
    REQUEST_RECEIVED = "request_received"
    INTENT_RESOLVED = "intent_resolved"
    CLARIFICATION_REQUESTED = "clarification_requested"
    REQUEST_REFUSED = "request_refused"
    QUERY_VALIDATED = "query_validated"
    QUERY_COMPILED = "query_compiled"
    QUERY_EXECUTED = "query_executed"
    ANSWER_RETURNED = "answer_returned"
    SECURITY_EVENT = "security_event"


class BaseContract(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_assignment=True)


MAX_QUESTION_LEN: int = 2000
MAX_SESSION_ACTOR_LEN: int = 256
MAX_NAME_LEN: int = 128
MAX_REASON_LEN: int = 512
MAX_FILTER_STRING_LEN: int = 512
MAX_DIMENSION_COUNT: int = 10
MAX_FILTER_COUNT: int = 20
MAX_SORT_COUNT: int = 5
MAX_METRIC_ID_COUNT: int = 5
MAX_CLARIFICATION_OPTION_COUNT: int = 5
MAX_SESSION_TURN_COUNT: int = 20
MAX_ASSUMPTION_COUNT: int = 10
MAX_ASSUMPTION_LEN: int = MAX_REASON_LEN


# Sentinel TimeWindow.label used when the planner injects a
# default window because the question carried no date signal at all
# (never set when a user-attempted date was parsed, even a rejected one).
# The validator keys the broad_unbounded_scan guard off this label so an
# injected default window can never quietly rescue a would-be broad
# unbounded scan from that check.
DEFAULT_TIME_WINDOW_LABEL: str = "planner_default_last_90_days"

# Generic time-window-required validation message. Shared so the
# planner can recognize it and swap in a more specific explanation when the
# question carried a date signal that was attempted but rejected (start >
# end, an unparsable date) rather than no date signal at all.
TIME_WINDOW_REQUIRED_MESSAGE: str = "Metric query requires an explicit bounded time window."

# Reserved filter field name(s) that route to the ordered-window /
# last-N primitive's DENSE_RANK rank column rather than a normal scalar
# condition. Single L1 definition, imported downward by the
# registry (window/filter closed coupling), the validator, and the compiler.
WINDOW_FILTER_FIELDS: frozenset[str] = frozenset({"recent_n_periods"})

# Minimum-sample guard field prefix (``min_<measure_id>``) that
# routes to a HAVING aggregate rather than a WHERE condition. Single L1
# definition, imported downward by the validator and the compiler.
MINIMUM_SAMPLE_FIELD_PREFIX: str = "min_"


class TimeWindow(BaseContract):
    start: date | None = None
    end: date | None = None
    label: str | None = Field(default=None, max_length=MAX_NAME_LEN)

    @model_validator(mode="after")
    def validate_bounds(self) -> TimeWindow:
        if self.start is not None and self.end is not None and self.start > self.end:
            msg = "time window start must be before or equal to end"
            raise ValueError(msg)
        return self


class Dimension(BaseContract):
    name: str = Field(min_length=1, max_length=MAX_NAME_LEN)
    label: str | None = Field(default=None, max_length=MAX_NAME_LEN)
    grain: str | None = Field(default=None, max_length=MAX_NAME_LEN)


class MetricFilter(BaseContract):
    field: str = Field(min_length=1, max_length=MAX_NAME_LEN)
    operator: FilterOperator
    value: JsonValue
    value_is_redacted: bool = False

    @field_validator("value")
    @classmethod
    def validate_operator_value(cls, value: JsonValue, info: Any) -> JsonValue:
        operator = info.data.get("operator")
        if operator in {FilterOperator.IN, FilterOperator.NOT_IN} and not isinstance(value, list):
            msg = "in and not_in filters require a list value"
            raise ValueError(msg)
        if operator is FilterOperator.BETWEEN and (
            not isinstance(value, list) or len(value) != 2
        ):
            msg = "between filters require a two-item list value"
            raise ValueError(msg)
        if isinstance(value, str) and len(value) > MAX_FILTER_STRING_LEN:
            msg = (
                f"filter string value exceeds maximum length of {MAX_FILTER_STRING_LEN} characters"
            )
            raise ValueError(msg)
        if isinstance(value, list):
            for item in value:
                if isinstance(item, str) and len(item) > MAX_FILTER_STRING_LEN:
                    msg = (
                        f"filter list element exceeds maximum length of "
                        f"{MAX_FILTER_STRING_LEN} characters"
                    )
                    raise ValueError(msg)
        return value


class SortSpec(BaseContract):
    field: str = Field(min_length=1, max_length=MAX_NAME_LEN)
    direction: SortDirection = SortDirection.DESC


class WindowScope(StrEnum):
    # Closed vocabulary for WindowSpec.window_scope. ENTITY is the only
    # supported scope today (partition_by identifies the entity -- e.g. a player
    # -- whose most-recent periods are ranked). Reserved so a future scope (e.g.
    # a team-vs-team head-to-head window) is additive, not a breaking type change.
    ENTITY = "entity"


class WindowSpec(BaseContract):
    """Ordered-window / last-N (``recent_n_periods``) primitive.

    Restricts an aggregation to each partition's most-recent N rows, where N is
    supplied by the ``recent_n_periods`` filter. ``order_by`` / ``partition_by``
    are DIMENSION names (not raw physical columns) resolved through the same
    source-column mapping the rest of the compiler uses. ``period_grain`` is
    reserved metadata for future refinements (currently unused). A metric that
    sets ``window`` MUST also carry the reserved ``recent_n_periods`` filter in
    its ``allowed_filters`` (and vice versa) -- enforced by
    ``MetricDefinition._validate_window`` and ``validator._require_window_filter``
    -- so the filter and the mechanism that renders it are always shipped together.
    """

    order_by: tuple[str, ...] = Field(min_length=1, max_length=5)
    partition_by: tuple[str, ...] = Field(min_length=1, max_length=5)
    # Closed vocabulary -- reserved metadata for future refinements
    # (currently unused by the compiler) but constrained to the map|match
    # grain the acceptance criteria named, not an unconstrained string.
    period_grain: Literal["map", "match"]
    direction: SortDirection = SortDirection.DESC
    window_scope: WindowScope = WindowScope.ENTITY

    @field_validator("order_by", "partition_by")
    @classmethod
    def require_non_empty_items(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        stripped = tuple(value.strip() for value in values)
        if any(not value for value in stripped):
            msg = "window order_by/partition_by must not contain empty values"
            raise ValueError(msg)
        return stripped


class SessionTurn(BaseContract):
    role: Literal["user", "assistant", "system"]
    content_redacted: str = Field(min_length=1, max_length=MAX_QUESTION_LEN)
    created_at: datetime = Field(default_factory=utc_now)


class SessionContext(BaseContract):
    session_id: str = Field(
        default_factory=lambda: new_id("ses"), max_length=MAX_SESSION_ACTOR_LEN
    )
    actor_id: str | None = Field(default=None, max_length=MAX_SESSION_ACTOR_LEN)
    visible_turns: list[SessionTurn] = Field(
        default_factory=list, max_length=MAX_SESSION_TURN_COUNT
    )
    last_metric_query_summary: dict[str, JsonValue] | None = None
    last_clarification_id: str | None = None
    expires_at: datetime | None = None


class AnalyticalIntent(BaseContract):
    normalized_question: str = Field(min_length=1, max_length=MAX_QUESTION_LEN)
    requested_metric: str | None = Field(default=None, max_length=MAX_NAME_LEN)
    requested_metric_family: str | None = Field(default=None, max_length=MAX_NAME_LEN)
    dimensions: list[Dimension] = Field(default_factory=list, max_length=MAX_DIMENSION_COUNT)
    filters: list[MetricFilter] = Field(default_factory=list, max_length=MAX_FILTER_COUNT)
    time_window: TimeWindow | None = None
    grain: str | None = Field(default=None, max_length=MAX_NAME_LEN)
    sort: list[SortSpec] = Field(default_factory=list, max_length=MAX_SORT_COUNT)
    limit: int | None = Field(default=None, gt=0, le=1000)
    comparison_request: str | None = Field(default=None, max_length=MAX_QUESTION_LEN)
    ambiguity_markers: list[str] = Field(default_factory=list)
    # Fail-closed default (was SAFE_METRIC_QUERY). An intent minted outside
    # the validated planner path must NOT inherit "safe" for free.
    safety_classification: SafetyClassification = SafetyClassification.UNCLASSIFIED


class MetricQuery(BaseContract):
    # HUMAN COMMENT: What is that value "mq" is that default id always?
    # Bounded like every other identifier/name field on this contract (cf. `grain`
    # below). query_id is caller-supplied on the /query surface and is emitted to
    # the audit log as `metric_query_id`; unbounded it let an authenticated caller
    # write arbitrary text -- including secret-shaped strings -- into audit records
    # BEFORE registry validation ran (api.py logs a request_refused event first).
    # The generated default is "mq_" + 32 hex = 35 chars, so MAX_NAME_LEN is ample.
    # No `pattern` constraint: these ids are opaque and callers legitimately supply
    # their own formats (e.g. "20260522_093749_00009_uyzig").
    query_id: str = Field(default_factory=lambda: new_id("mq"), max_length=MAX_NAME_LEN)
    # MAX_METRIC_ID_COUNT (above) bounds the LIST length, but a bare
    # `list[str]` puts no cap on any INDIVIDUAL id -- pre-validation (this is
    # caller-supplied request data, checked against the registry later, not
    # here), a single element could be arbitrarily long. Annotate each item
    # with its own max_length so the unbounded-item gap can't be used to grow
    # an audit payload. No `pattern`: ids legitimately contain `/` and spaces
    # (`k/d`, `k/d/a`, `Combat Rating`, `opening success rate`) resolvable via
    # the synonym index -- any charset tighter than that would silently break
    # resolution.
    metric_ids: list[Annotated[str, Field(max_length=MAX_NAME_LEN)]] = Field(
        min_length=1, max_length=MAX_METRIC_ID_COUNT
    )
    metric_versions: dict[str, str] = Field(default_factory=dict)
    dimensions: list[Dimension] = Field(default_factory=list, max_length=MAX_DIMENSION_COUNT)
    filters: list[MetricFilter] = Field(default_factory=list, max_length=MAX_FILTER_COUNT)
    time_window: TimeWindow | None = None
    grain: str = Field(max_length=MAX_NAME_LEN)
    limit: int = Field(default=100, gt=0, le=1000)
    sort: list[SortSpec] = Field(default_factory=list, max_length=MAX_SORT_COUNT)
    requester_context: SessionContext | None = None
    registry_checksum: str = Field(min_length=8)
    # Fail-closed default (was SAFE_METRIC_QUERY). The governed mint sites
    # (planner / dashboard tools) set SAFE explicitly; the validator's
    # _require_safe_classification then rejects any query that reaches it as
    # UNCLASSIFIED (i.e. built via a bypass that skipped the planner).
    safety_classification: SafetyClassification = SafetyClassification.UNCLASSIFIED

    @field_validator("metric_ids")
    @classmethod
    def normalize_metric_ids(cls, metric_ids: list[str]) -> list[str]:
        normalized = [metric_id.strip() for metric_id in metric_ids]
        if any(not metric_id for metric_id in normalized):
            msg = "metric ids must be non-empty"
            raise ValueError(msg)
        return normalized


class DashboardDataQuery(BaseContract):
    metric_ids: list[str] = Field(min_length=1)
    dimensions: list[str] = Field(default_factory=list)
    filters: list[MetricFilter] = Field(default_factory=list)
    time_window: TimeWindow | None = None
    grain: str = Field(min_length=1)
    sort: list[SortSpec] = Field(default_factory=list)
    limit: int = Field(default=100, gt=0, le=1000)

    @field_validator("metric_ids", "dimensions")
    @classmethod
    def normalize_string_list(cls, values: list[str]) -> list[str]:
        normalized = [value.strip() for value in values]
        if any(not value for value in normalized):
            msg = "dashboard query lists must not contain empty values"
            raise ValueError(msg)
        return normalized
    #HUMAN COMMENT: I think there should be more validations here


class DashboardDesignRequest(BaseContract):
    # HUMAN COMMENT: IS it always dreq or is it default value?
    request_id: str = Field(default_factory=lambda: new_id("dreq"))
    question: str = Field(min_length=1)
    audience: str = Field(min_length=1)
    use_case: str = Field(min_length=1)
    global_filters: list[MetricFilter] = Field(default_factory=list)


class DashboardWidgetBase(BaseContract):
    widget_id: str = Field(default_factory=lambda: new_id("dw"))
    title: str = Field(min_length=1)
    description: str | None = None


class NarrativeWidget(DashboardWidgetBase):
    kind: Literal["narrative"] = "narrative"
    body: str = Field(min_length=1)


class KpiWidget(DashboardWidgetBase):
    kind: Literal["kpi"] = "kpi"
    query: DashboardDataQuery
    value_label: str = Field(min_length=1)
    comparison_label: str | None = None


class TableWidget(DashboardWidgetBase):
    kind: Literal["table"] = "table"
    query: DashboardDataQuery
    columns: list[str] = Field(min_length=1)

    @field_validator("columns")
    @classmethod
    def normalize_columns(cls, columns: list[str]) -> list[str]:
        normalized = [column.strip() for column in columns]
        if any(not column for column in normalized):
            msg = "table widget columns must be non-empty"
            raise ValueError(msg)
        return normalized


class BarChartWidget(DashboardWidgetBase):
    kind: Literal["bar_chart"] = "bar_chart"
    query: DashboardDataQuery
    category_field: str = Field(min_length=1)
    value_field: str = Field(default="metric_value", min_length=1)


class LineChartWidget(DashboardWidgetBase):
    kind: Literal["line_chart"] = "line_chart"
    query: DashboardDataQuery
    x_field: str = Field(min_length=1)
    y_field: str = Field(default="metric_value", min_length=1)


class ComparisonWidget(DashboardWidgetBase):
    kind: Literal["comparison"] = "comparison"
    query: DashboardDataQuery
    comparison_field: str = Field(min_length=1)
    value_field: str = Field(default="metric_value", min_length=1)

# HUMAN COMMENT: This can be simplified , strategy pattern again ? Adding new
# widget is adding that reusable code.
DashboardWidget = Annotated[
    NarrativeWidget
    | KpiWidget
    | TableWidget
    | BarChartWidget
    | LineChartWidget
    | ComparisonWidget,
    Field(discriminator="kind"),
]


class DashboardSection(BaseContract):
    section_id: str = Field(default_factory=lambda: new_id("dsec"))
    title: str = Field(min_length=1)
    summary: str | None = None
    widgets: list[DashboardWidget] = Field(min_length=1)


class DashboardDesignSpec(BaseContract):
    dashboard_id: str = Field(default_factory=lambda: new_id("dash"))
    title: str = Field(min_length=1)
    audience: str = Field(min_length=1)
    use_case: str = Field(min_length=1)
    global_filters: list[MetricFilter] = Field(default_factory=list)
    sections: list[DashboardSection] = Field(min_length=1)


class DashboardDesignResult(BaseContract):
    request_id: str
    spec: DashboardDesignSpec
    provider_usage: ProviderUsage | None = None
    generated_at: datetime = Field(default_factory=utc_now)


class WidgetPreviewStatus(StrEnum):
    OK = "ok"
    VALIDATION_FAILED = "validation_failed"
    EXECUTION_FAILED = "execution_failed"
    COMPILATION_FAILED = "compilation_failed"


class WidgetPreviewResult(BaseContract):
    """Per-widget preview result — never exposes internal SQL."""

    widget_id: str
    widget_kind: str
    status: WidgetPreviewStatus
    rows: list[dict[str, JsonValue]] = Field(default_factory=list)
    row_count: int = Field(default=0, ge=0)
    truncated: bool = False
    caveats: list[str] = Field(default_factory=list)
    metric_provenance: MetricProvenance | None = None
    sql_hash: str | None = None
    query_engine_metadata: QueryEngineMetadata | None = None
    error: RedactedError | None = None
    # Fail-closed default (was SAFE_METRIC_QUERY). The dashboard-preview
    # mint sites set SAFE explicitly on governed success/operational paths.
    safety_classification: SafetyClassification = SafetyClassification.UNCLASSIFIED
    elapsed_ms: int | None = Field(default=None, ge=0)


class DashboardPreviewRequest(BaseContract):
    """Request to preview a validated DashboardDesignSpec."""

    preview_id: str = Field(default_factory=lambda: new_id("dprev"))
    spec: DashboardDesignSpec


class DashboardPreviewResult(BaseContract):
    """Redaction-safe dashboard preview payload — never emits internal SQL."""

    preview_id: str
    dashboard_id: str
    title: str
    status: Literal["ok", "partial", "failed"]
    widget_results: list[WidgetPreviewResult] = Field(default_factory=list)
    total_widgets: int = Field(default=0, ge=0)
    succeeded_widgets: int = Field(default=0, ge=0)
    failed_widgets: int = Field(default=0, ge=0)
    registry_checksum: str
    # Fail-closed default (was SAFE_METRIC_QUERY). The dashboard-preview
    # mint site sets SAFE explicitly after the governed preview completes.
    safety_classification: SafetyClassification = SafetyClassification.UNCLASSIFIED
    elapsed_ms: int | None = Field(default=None, ge=0)

# HUMAN COMMENT: Shouldnt Queries be an interface and CompiledQuery and MetricQuery
# should implement that interface. This will help in future if we want to add more queries.
class CompiledQuery(BaseContract):
    compiled_query_id: str = Field(default_factory=lambda: new_id("cq"))
    metric_query_id: str
    dialect: QueryDialect
    template_id: str = Field(min_length=1)
    template_version: str = Field(min_length=1)
    internal_sql: SecretStr = Field(repr=False)
    bind_parameters: dict[str, JsonValue] = Field(default_factory=dict)
    sql_hash: str = Field(min_length=16)
    registry_checksum: str = Field(min_length=8)
    estimated_row_count: int | None = Field(default=None, ge=0)
    bounded_result_shape: dict[str, JsonValue] = Field(default_factory=dict)
    read_only: bool = True
    # The single, statement-level LIMIT-governing ORDER BY column
    # (unquoted identifier) and its direction, populated by the compiler at
    # render time -- carried STRUCTURALLY rather than re-derived by a
    # downstream consumer regex-parsing the rendered ``internal_sql`` text.
    # None only when the compiled statement carries no statement-level
    # ORDER BY at all. A window-function ORDER BY embedded inside an
    # ``OVER (...)`` clause (see compiler._render_windowed_source) is NEVER
    # reflected here -- only the trailing, LIMIT-governing ORDER BY is.
    sort_key_column: str | None = None
    sort_key_direction: Literal["ASC", "DESC"] | None = None

    @field_validator("read_only")
    @classmethod
    def require_read_only(cls, read_only: bool) -> bool:
        if not read_only:
            msg = "compiled queries must be read-only"
            raise ValueError(msg)
        return read_only


class CompiledQueryMetadata(BaseContract):
    metric_query_id: str
    dialect: QueryDialect
    template_id: str
    template_version: str
    sql_hash: str
    bind_parameter_hash: str
    registry_checksum: str
    # Content-derived checksum of the compiler's declared source set
    # (compiler_fingerprint.COMPILER_SOURCE_CHECKSUM), threaded through so the
    # operator audit trail can correlate a compiled query with the compiler
    # version that produced it. Defaults to "" so the pre-existing eval-runner
    # construction site (evals/runner.py:_compiled_query_metadata), which has
    # no compiler instance to read the constant from, keeps validating without
    # a required-field change. This field is server-side/operator-only; never add
    # this to MetricProvenance or any other client-visible contract.
    compiler_checksum: str = ""
    read_only: bool = True

    #HUMAN COMMENT: SHOULDNT there be more values to validate?
    @field_validator("read_only")
    @classmethod
    def require_read_only(cls, read_only: bool) -> bool:
        if not read_only:
            msg = "compiled query metadata must be read-only"
            raise ValueError(msg)
        return read_only


class MetricProvenance(BaseContract):
    metric_ids: list[str] = Field(min_length=1)
    metric_versions: dict[str, str] = Field(default_factory=dict)
    registry_checksum: str = Field(min_length=8)
    # schema/epoch identifier for the registry that produced this
    # result, alongside the content-hash `registry_checksum` above. Defaulted
    # (not required) so the compiler.py production construction site is the
    # only one that must supply it -- test fixtures that build a
    # MetricProvenance directly are unaffected. Unlike `build_sha`/
    # `compiler_version` (audit-event-only, never adopted here respectively),
    # `registry_version` IS safe for this already-client-visible contract:
    # client channels were stripped of internal identifiers, but
    # MetricProvenance itself (via MetricResult.model_dump_client_safe) was
    # never one of them -- it is the client's own explanation of what was
    # computed. Do not add `build_sha` here; that stays audit-event-only.
    registry_version: str | None = None
    source_views: list[str] = Field(default_factory=list)
    template_ids: list[str] = Field(default_factory=list)
    caveats: list[str] = Field(default_factory=list)

# HUMAN COMMENT: For that much amount of parameters we should add dataclass
# that contains the cluster of parameters
class QueryEngineMetadata(BaseContract):
    engine: str
    engine_version: str | None = None
    query_id: str | None = None
    dialect: QueryDialect
    elapsed_ms: int | None = Field(default=None, ge=0)
    rows_returned: int | None = Field(default=None, ge=0)
    rows_scanned: int | None = Field(default=None, ge=0)
    bytes_scanned: int | None = Field(default=None, ge=0)
    timeout_applied: bool = False
    max_rows_applied: int | None = Field(default=None, gt=0)
    semantic_contract_status: Literal["unknown", "pass", "fail"] = "unknown"
    # --- query evidence fields ---
    # queued_ms: time the query spent waiting in the engine queue before execution.
    # Populated from Trino stats.elapsedTimeMillis - stats.executionTimeMillis when
    # both values are present; None when the engine does not expose queue time.
    queued_ms: int | None = Field(default=None, ge=0)
    # scan_stats_available: None = not attempted (evidence capture disabled);
    # True = engine provided rows_scanned / bytes_scanned; False = engine does not
    # expose scan stats (or they were unavailable for this query).
    scan_stats_available: bool | None = None
    # scan_stats_unavailable_reason: populated when scan_stats_available is False,
    # explains why — e.g. "engine does not expose scan stats" or "stats dict absent".
    scan_stats_unavailable_reason: str | None = None
    # explain_plan: EXPLAIN plan text for the governed internal SQL, truncated to
    # explain_plan_max_chars.  NOT client-facing; emitted only to operator/benchmark
    # eval artifacts (EvalCaseReport / write_eval_report).  None when
    # explain_supported is False or evidence capture is disabled.
    explain_plan: str | None = None
    # explain_available: None = not attempted; True = plan captured; False = unsupported.
    explain_available: bool | None = None
    # explain_unavailable_reason: explains why explain_available is False, e.g.
    # "engine does not support EXPLAIN" or "EXPLAIN capture disabled by settings".
    explain_unavailable_reason: str | None = None

    def model_dump_client_safe(self) -> dict[str, Any]:
        """Serialize for client-facing API/MCP payloads, stripping explain_plan.

        The explain_plan field is operator/benchmark evidence only — it exposes
        table names, column names, predicates, and query shape, which must not
        reach API or MCP consumers.  All other evidence fields (scan stats,
        explain_available, explain_unavailable_reason, queued_ms) are safe and
        are included.  Use model_dump / model_dump_json (not this method) for
        eval/benchmark artifact serialization where the full plan is needed.
        """
        return self.model_dump(mode="json", exclude={"explain_plan"})

# HUMAN COMMENT: For that amount of parameters we should add dataclass that
# contains the cluster of parameters
class QueryEngineFailureDiagnostic(BaseContract):
    """Redacted query-engine failure metadata safe for reports and API errors."""

    kind: QueryEngineFailureKind
    engine: str
    cause_class: str
    cause_hash: str
    query_id: str | None = None
    error_code: str | None = None
    error_type: str | None = None
    error_name: str | None = None
    retryable: bool = True
    timeout_seconds: int | None = Field(default=None, gt=0)


class CacheMetadata(BaseContract):
    layer: CacheLayer
    status: CacheStatus
    cache_key_hash: str | None = None
    cache_age_seconds: int | None = Field(default=None, ge=0)
    ttl_seconds: int | None = Field(default=None, ge=0)
    disk_cap_mb: int | None = Field(default=None, ge=0)
    invalidation_reason: str | None = None


class ProviderUsage(BaseContract):
    provider: str
    model: str
    prompt_tokens: int | None = Field(default=None, ge=0)
    completion_tokens: int | None = Field(default=None, ge=0)
    total_tokens: int | None = Field(default=None, ge=0)
    latency_ms: int | None = Field(default=None, ge=0)
    streamed: bool = False
    usage_available: bool = False


class SecurityEvent(BaseContract):
    event_type: str
    reason_redacted: str
    safety_classification: SafetyClassification = SafetyClassification.UNSAFE
    evidence_hash: str | None = None


class ResultSummary(BaseContract):
    row_count: int = Field(ge=0)
    aggregate_highlights: dict[str, JsonValue] = Field(default_factory=dict)
    top_rows_summary: list[dict[str, JsonValue]] = Field(default_factory=list)
    result_hash: str | None = None
    truncated: bool = False


class MetricResult(BaseContract):
    result_id: str = Field(default_factory=lambda: new_id("mr"))
    metric_query_id: str
    rows: list[dict[str, JsonValue]] = Field(default_factory=list)
    result_summary: ResultSummary
    metric_provenance: MetricProvenance
    caveats: list[str] = Field(default_factory=list)
    validation_status: Literal["validated", "failed"]
    sql_hash: str
    query_engine_metadata: QueryEngineMetadata
    cache_metadata: list[CacheMetadata] = Field(default_factory=list)
    answer_text_redacted: str | None = None

    def model_dump_client_safe(self) -> dict[str, Any]:
        """Serialize for client-facing API/MCP payloads, stripping operator-only evidence.

        This is the single authoritative client serializer for MetricResult.  It strips
        explain_plan (which exposes table names, column names, predicates, and query
        shape) from the nested query_engine_metadata before the payload reaches any
        API or MCP consumer.  All other fields — rows, result_summary, provenance,
        scan stats, explain_available, queued_ms, etc. — are included unchanged.

        Use model_dump / model_dump_json (not this method) for eval/benchmark artifact
        serialization where the full explain_plan is required.
        """
        data = self.model_dump(mode="json")
        data["query_engine_metadata"] = self.query_engine_metadata.model_dump_client_safe()
        return data


class RedactedError(BaseContract):
    kind: ErrorKind
    message_redacted: str
    request_id: str | None = None
    safety_classification: SafetyClassification = SafetyClassification.UNSUPPORTED
    retryable: bool = False
    cause_hash: str | None = None
    query_engine_failure: QueryEngineFailureDiagnostic | None = None


class AuditEvent(BaseContract):
    event_id: str = Field(default_factory=lambda: new_id("aud"))
    request_id: str
    session_id: str | None = None
    actor_id: str | None = None
    route: str | None = None
    event_type: AuditEventType
    status: Literal["ok", "clarification", "refused", "failed"]
    reason_redacted: str | None = None
    timing_ms: int | None = Field(default=None, ge=0)
    cache_status: CacheStatus | None = None
    safety_classification: SafetyClassification | None = None
    correlation_ids: dict[str, str] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)

# HUMAN COMMENT: For that much amount of parameters we should add dataclass
# that contains the cluster of parameters
class FindingRecord(BaseContract):
    finding_id: str = Field(default_factory=lambda: new_id("find"))
    request_id: str
    session_id: str | None = None
    actor_id: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    completed_at: datetime | None = None
    question_redacted: str
    question_hash: str
    outcome: FindingOutcome
    resolved_intent: AnalyticalIntent | None = None
    metric_query: MetricQuery | None = None
    metric_provenance: MetricProvenance | None = None
    compiled_query: CompiledQueryMetadata | None = None
    result_summary: ResultSummary | None = None
    caveats: list[str] = Field(default_factory=list)
    query_engine_metadata: QueryEngineMetadata | None = None
    provider_metadata: ProviderUsage | None = None
    cache_metadata: list[CacheMetadata] = Field(default_factory=list)
    security_events: list[SecurityEvent] = Field(default_factory=list)
    answer_text_redacted: str | None = None
    prompt_context_hashes: list[str] = Field(default_factory=list)
    retention_class: RetentionClass = RetentionClass.DEFAULT
