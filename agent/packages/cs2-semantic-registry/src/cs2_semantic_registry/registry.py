"""Semantic metric registry retrieval API."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, NoReturn

from pydantic import Field, field_validator, model_validator

from cs2_metric_contracts.contracts import (
    WINDOW_FILTER_FIELDS as WINDOW_FILTER_FIELDS,
    BaseContract,
    ErrorKind,
    RedactedError,
    WindowSpec,
)
from cs2_semantic_registry import catalog as _catalog_module
from cs2_semantic_registry.catalog import (
    DEFAULT_METRICS,
    DEFAULT_SEMANTIC_MODELS,
    EXPECTED_REGISTRY_CHECKSUM,
    REGISTRY_VERSION,
    RegistryLock,
)

# Identity snapshots of the packaged catalog tuples, captured at
# import time (before any test monkeypatches the module-level `DEFAULT_METRICS`
# / `DEFAULT_SEMANTIC_MODELS` names in *this* module's namespace via
# `unittest.mock.patch.object`). `get_registry()` only enforces the
# EXPECTED_REGISTRY_CHECKSUM pin when it is building a registry from these
# EXACT (identity-compared) canonical objects -- a monkeypatched catalog (used
# throughout test_registry_cache.py to simulate a definition change) is a
# deliberately different object and is never checked against the pin.
_CANONICAL_DEFAULT_METRICS = DEFAULT_METRICS
_CANONICAL_DEFAULT_SEMANTIC_MODELS = DEFAULT_SEMANTIC_MODELS

_logger = logging.getLogger(__name__)

APPROVED_SOURCE_PREFIXES = ("main.evidence_views.", "main.gold_powerbi.", "main.agent.")

EXACT_QUERY_MATCH_SCORE = 10
MIN_QUERY_MATCH_SCORE = 2
IGNORED_QUERY_MATCH_TOKENS = frozenset(
    {
        "a",
        "an",
        "and",
        "at",
        "best",
        "but",
        "by",
        "compare",
        "explain",
        "for",
        "from",
        "had",
        "highest",
        "in",
        "instead",
        "is",
        "least",
        "lowest",
        "me",
        "most",
        "of",
        "on",
        "or",
        "same",
        "show",
        "since",
        "tell",
        "than",
        "that",
        "the",
        "to",
        "use",
        "what",
        "when",
        "where",
        "which",
        "who",
        "window",
        "with",
    }
)
IGNORED_DATE_TOKENS = frozenset(
    {
        "april",
        "august",
        "december",
        "february",
        "january",
        "july",
        "june",
        "march",
        "may",
        "november",
        "october",
        "q1",
        "q2",
        "q3",
        "q4",
        "quarter",
        "september",
        "today",
        "tomorrow",
        "week",
        "year",
        "yesterday",
    }
)


def normalize_lookup_key(value: str) -> str:
    """Normalize user-facing metric keys without exposing schema internals."""
    normalized = value.strip().lower()
    normalized = re.sub(r"[\s_.-]+", " ", normalized)
    return re.sub(r"\s+", " ", normalized).strip()


class FormulaTemplateRef(BaseContract):
    template_id: str = Field(min_length=1)
    version: str = Field(min_length=1)
    description: str = Field(min_length=1)


class MetricExample(BaseContract):
    question: str = Field(min_length=1)
    dimensions: tuple[str, ...] = ()
    filters: tuple[str, ...] = ()


class MetricAcceptance(BaseContract):
    status: Literal["accepted", "staged"]
    summary: str = Field(min_length=1)
    evidence: tuple[str, ...] = ()
    # known_broken is orthogonal to `status`: `status` describes the
    # accept/stage acceptance lifecycle (whether eval/live evidence has been
    # reviewed), while `known_broken` flags a metric whose `source_view` has
    # been confirmed absent on every query engine, so it can never execute
    # regardless of acceptance status. A metric can be "staged" (on track for
    # promotion) without being broken; a "known_broken" metric additionally
    # cannot be promoted until a real view is authored.
    # Machine-legible marker consumed by tests and docs, not an execution gate.
    known_broken: bool = False
    known_broken_reason: str | None = None

    @field_validator("evidence")
    @classmethod
    def require_non_empty_evidence(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        stripped = tuple(value.strip() for value in values)
        if any(not value for value in stripped):
            msg = "acceptance evidence entries must not be empty"
            raise ValueError(msg)
        return stripped

    @field_validator("known_broken_reason")
    @classmethod
    def strip_known_broken_reason(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None

    @model_validator(mode="after")
    def require_reason_when_known_broken(self) -> MetricAcceptance:
        if self.known_broken and not self.known_broken_reason:
            msg = "known_broken=True requires a non-empty known_broken_reason"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def known_broken_and_accepted_are_mutually_exclusive(
        self,
    ) -> MetricAcceptance:
        if self.known_broken and self.status == "accepted":
            msg = (
                "known_broken=True and status='accepted' are mutually exclusive: "
                "a broken metric cannot be accepted until its source_view is authored"
            )
            raise ValueError(msg)
        return self


# ---------------------------------------------------------------------------
# Semantic model / measure / composition schema
#
# A `SemanticModel` exposes additive `Measure`s over a single approved gold
# view; a `MetricDefinition.composition` assembles those measures into a
# simple / ratio / derived metric.  The physical SUM()/COUNT() wrapping and the
# composition -> TemplateSpec synthesis are the compiler's job; this
# module only owns the SCHEMA, the registry INDEX, and the load-time structural
# GATES that keep the vocabulary closed and additivity-safe.
# ---------------------------------------------------------------------------

# A measure expr is a physical column identifier or the literal "1" (used by
# COUNT(*)-style round counters).  Anything else (SQL fragments, functions,
# star, dotted paths) is rejected so a measure can never smuggle raw SQL.
_MEASURE_EXPR_RE = re.compile(r"1|[A-Za-z_][A-Za-z0-9_]*")

# Closed vocabulary for a derived composition `expression`: measure-id
# identifiers, the NULLIF function, binary + - * /, parentheses, commas, and
# non-negative integer literals (only to support NULLIF(measure, 0)).
_DERIVED_EXPRESSION_TOKEN_RE = re.compile(
    r"\s+|(?P<ident>[A-Za-z_][A-Za-z0-9_]*)|(?P<int>\d+)|(?P<punct>[+\-*/(),])"
)
_WHITELISTED_COMPOSITION_FUNCTIONS = frozenset({"nullif"})

# Closed vocabulary for a dispersion composition's OUTER spread
# function (rendered by compiler._render_dispersion_fn). Mirrors the Literal on
# DispersionInner.dispersion_fn below -- checked again here as defense-in-depth
# (never actually reachable while the Literal holds, same precedent as the
# op-whitelist check in parse_derived_measure_refs).
_ALLOWED_DISPERSION_FUNCTIONS = frozenset(
    {"stddev_samp", "stddev_pop", "coefficient_of_variation", "iqr"}
)


def _strip_composition_ref(value: str) -> str:
    """Shared ref-shape validator for a non-blank composition reference string.

    Used by both ``MetricComposition``'s optional measure/numerator/denominator/
    expression fields and ``DispersionInner``'s required measure/period_grain
    fields -- same shape (non-empty after stripping), different optionality.
    """
    stripped = value.strip()
    if not stripped:
        msg = "composition references must not be blank"
        raise ValueError(msg)
    return stripped


def _raise_composition_op_whitelist(metric_id: str) -> NoReturn:
    msg = (
        f"composition for metric '{metric_id}' derived expression uses a "
        f"non-whitelisted operator or function (allowed: + - * /, NULLIF)"
    )
    raise ValueError(msg)


def parse_derived_measure_refs(metric_id: str, expression: str) -> tuple[str, ...]:
    """Tokenize a derived composition expression; return referenced measure ids.

    Raises ``ValueError`` if the expression contains any token outside the closed
    vocabulary, a function call other than NULLIF, an adjacent-character sequence
    that the single-char lexer would otherwise wave through (SQL comment markers
    ``--`` / ``/*`` / ``*/`` or the ``**`` operator), unbalanced parentheses, or
    (for a derived metric) zero measure references.  These are TARGETED
    rejections, not a full arithmetic grammar -- recursive expression validation
    is the compiler's concern.  Pure and side-effect free.
    """
    # (1) SQL comment markers -- the lexer treats '-', '/', '*' as independent
    # single-char tokens, so an ADJACENT pair would slip through.  Rejecting the
    # 2-char sequences leaves legitimate separated subtraction ("a - b") intact.
    for marker in ("--", "/*", "*/"):
        if marker in expression:
            msg = (
                f"composition for metric '{metric_id}' derived expression must not contain "
                f"SQL comment markers (--, /*, */)"
            )
            raise ValueError(msg)
    # (2) '**' is not a whitelisted operator (only single '*' multiply is).
    if "**" in expression:
        msg = (
            f"composition for metric '{metric_id}' derived expression must not contain the "
            f"double-star operator"
        )
        raise ValueError(msg)
    # (2b) parenthesis balance (arity is otherwise unchecked).
    if expression.count("(") != expression.count(")"):
        msg = (
            f"composition for metric '{metric_id}' derived expression has unbalanced parentheses"
        )
        raise ValueError(msg)

    tokens: list[tuple[str | None, str]] = []
    pos = 0
    length = len(expression)
    while pos < length:
        match = _DERIVED_EXPRESSION_TOKEN_RE.match(expression, pos)
        if match is None:
            _raise_composition_op_whitelist(metric_id)
        pos = match.end()
        if match.lastgroup is None:
            continue  # whitespace run
        tokens.append((match.lastgroup, match.group()))

    measure_refs: list[str] = []
    for index, (kind, text) in enumerate(tokens):
        if kind != "ident":
            continue
        followed_by_call = index + 1 < len(tokens) and tokens[index + 1] == ("punct", "(")
        if text.lower() in _WHITELISTED_COMPOSITION_FUNCTIONS:
            if not followed_by_call:
                _raise_composition_op_whitelist(metric_id)
            continue
        if followed_by_call:
            # a function call whose name is not on the whitelist
            _raise_composition_op_whitelist(metric_id)
        measure_refs.append(text)

    # (3) a derived metric that aggregates no measure (e.g. "1 + 1") is
    # meaningless and would silently skip the additivity/single-model gates.
    if not measure_refs:
        msg = (
            f"derived composition for metric '{metric_id}' must reference at least one measure"
        )
        raise ValueError(msg)
    return tuple(measure_refs)


class Measure(BaseContract):
    id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    agg: Literal["sum", "count", "count_distinct"]
    expr: str = Field(min_length=1)
    additive: bool
    non_additive_reason: str | None = None
    window_seconds: int | None = Field(default=None, gt=0)

    @field_validator("expr")
    @classmethod
    def require_physical_column_or_one(cls, expr: str) -> str:
        stripped = expr.strip()
        if _MEASURE_EXPR_RE.fullmatch(stripped) is None:
            msg = "measure expr must be a physical column identifier or the literal '1'"
            raise ValueError(msg)
        return stripped

    @field_validator("non_additive_reason")
    @classmethod
    def strip_non_additive_reason(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None

    @model_validator(mode="after")
    def require_reason_when_non_additive(self) -> Measure:
        if not self.additive and not self.non_additive_reason:
            msg = "additive=False measures require a non_additive_reason"
            raise ValueError(msg)
        return self


class SemanticModel(BaseContract):
    id: str = Field(min_length=1)
    source_view: str = Field(min_length=1)
    source_sql_by_dialect: dict[str, str] | None = None
    grain: tuple[str, ...] = Field(min_length=1)
    dimensions: dict[str, str] = Field(default_factory=dict)
    allowed_filters: tuple[str, ...] = ()
    measures: tuple[Measure, ...] = Field(min_length=1)
    # Dimension names (must already be keys of `dimensions`) that are
    # valid "period" grains for a dispersion composition's inner per-period
    # GROUP BY -- e.g. `map` for a per-map-across-a-player's-maps dispersion.
    # Empty by default: a model with no period_keys simply cannot back any
    # dispersion metric (closed vocabulary; see MetricComposition below).
    period_keys: tuple[str, ...] = ()

    @field_validator("source_view")
    @classmethod
    def require_approved_source_view(cls, source_view: str) -> str:
        if not source_view.startswith(APPROVED_SOURCE_PREFIXES):
            msg = "semantic model source views must use approved evidence or gold PowerBI surfaces"
            raise ValueError(msg)
        return source_view

    @field_validator("grain", "allowed_filters", "period_keys")
    @classmethod
    def require_non_empty_items(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        stripped = tuple(value.strip() for value in values)
        if any(not value for value in stripped):
            msg = "semantic model string lists must not contain empty values"
            raise ValueError(msg)
        return stripped

    @field_validator("dimensions")
    @classmethod
    def require_non_empty_dimension_mapping(cls, mapping: dict[str, str]) -> dict[str, str]:
        cleaned: dict[str, str] = {}
        for name, column in mapping.items():
            clean_name = name.strip()
            clean_column = column.strip()
            if not clean_name or not clean_column:
                msg = "semantic model dimensions must map non-empty names to non-empty columns"
                raise ValueError(msg)
            cleaned[clean_name] = clean_column
        return cleaned

    @model_validator(mode="after")
    def require_unique_measure_ids(self) -> SemanticModel:
        seen: set[str] = set()
        for measure in self.measures:
            if measure.id in seen:
                msg = f"duplicate measure id within semantic model '{self.id}': {measure.id}"
                raise ValueError(msg)
            seen.add(measure.id)
        return self

    @model_validator(mode="after")
    def require_period_keys_are_known_dimensions(self) -> SemanticModel:
        unknown = set(self.period_keys) - set(self.dimensions)
        if unknown:
            msg = (
                f"semantic model '{self.id}' period_keys reference dimensions not defined on "
                f"this model: {sorted(unknown)}"
            )
            raise ValueError(msg)
        return self


class DispersionInner(BaseContract):
    """Inner per-period aggregation for a dispersion composition.

    A dispersion metric is intrinsically TWO-LEVEL: this describes how ONE
    measure is aggregated PER PERIOD (e.g. ``SUM(damage_dealt)`` per map) --
    the OUTER spread function (``dispersion_fn``) then measures the variance of
    that per-period value ACROSS periods. ``period_grain`` is a dimension NAME
    (not a physical column) that must be a member of the referenced semantic
    model's ``period_keys`` -- enforced by ``SemanticMetricRegistry.
    _validate_composition``, not here, since validating it requires the model,
    which this class does not have access to in isolation.
    """

    measure: str = Field(min_length=1)
    period_grain: str = Field(min_length=1)
    dispersion_fn: Literal["stddev_samp", "stddev_pop", "coefficient_of_variation", "iqr"]

    @field_validator("measure", "period_grain")
    @classmethod
    def strip_ref(cls, value: str) -> str:
        return _strip_composition_ref(value)


class MetricComposition(BaseContract):
    metric_type: Literal["simple", "ratio", "derived", "dispersion"]
    semantic_model: str = Field(min_length=1)
    measure: str | None = None
    numerator: str | None = None
    denominator: str | None = None
    expression: str | None = None
    # Set ONLY when metric_type == "dispersion"; forbidden on every
    # other metric_type (enforced below, mirroring how simple/ratio/derived
    # already forbid each other's fields).
    dispersion: DispersionInner | None = None

    @field_validator("measure", "numerator", "denominator", "expression")
    @classmethod
    def strip_optional_ref(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _strip_composition_ref(value)

    @model_validator(mode="after")
    def require_refs_for_metric_type(self) -> MetricComposition:
        if self.metric_type == "simple":
            if not self.measure:
                msg = "simple composition requires a 'measure' reference"
                raise ValueError(msg)
            if self.numerator or self.denominator or self.expression or self.dispersion:
                msg = (
                    "simple composition must not set numerator, denominator, expression, "
                    "or dispersion"
                )
                raise ValueError(msg)
        elif self.metric_type == "ratio":
            if not self.numerator or not self.denominator:
                msg = "ratio composition requires 'numerator' and 'denominator' references"
                raise ValueError(msg)
            if self.measure or self.expression or self.dispersion:
                msg = "ratio composition must not set measure, expression, or dispersion"
                raise ValueError(msg)
        elif self.metric_type == "derived":
            if not self.expression:
                msg = "derived composition requires an 'expression'"
                raise ValueError(msg)
            if self.measure or self.numerator or self.denominator or self.dispersion:
                msg = (
                    "derived composition must not set measure, numerator, denominator, "
                    "or dispersion"
                )
                raise ValueError(msg)
        elif self.metric_type == "dispersion":
            if self.dispersion is None:
                msg = "dispersion composition requires a 'dispersion' spec"
                raise ValueError(msg)
            if self.measure or self.numerator or self.denominator or self.expression:
                msg = (
                    "dispersion composition must not set measure, numerator, denominator, "
                    "or expression"
                )
                raise ValueError(msg)
        else:  # pragma: no cover - unreachable while metric_type stays a closed Literal
            msg = f"composition has an unsupported metric_type '{self.metric_type}'"
            raise ValueError(msg)
        return self


class MetricDefinition(BaseContract):
    id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    version: str = Field(min_length=1)
    family: str = Field(min_length=1)
    description: str = Field(min_length=1)
    formula_template: FormulaTemplateRef
    source_view: str = Field(min_length=1)
    allowed_dimensions: tuple[str, ...] = Field(min_length=1)
    allowed_filters: tuple[str, ...] = ()
    default_filters: tuple[str, ...] = ()
    grain: str = Field(min_length=1)
    caveats: tuple[str, ...] = Field(min_length=1)
    examples: tuple[MetricExample, ...] = Field(min_length=1)
    synonyms: tuple[str, ...] = ()
    acceptance: MetricAcceptance
    # Composition is OPTIONAL and additive to the legacy path;
    # formula_template stays REQUIRED so composed metrics still author a stub the
    # provenance/alias path reads.  Legacy metrics leave this None.
    composition: MetricComposition | None = None
    # Ordered-window / last-N primitive. OPTIONAL; when set, the
    # reserved `recent_n_periods` filter becomes available and MUST be
    # closed-coupled into allowed_filters -- see `_validate_window` below.
    window: WindowSpec | None = None

    @field_validator("source_view")
    @classmethod
    def require_approved_source_view(cls, source_view: str) -> str:
        if not source_view.startswith(APPROVED_SOURCE_PREFIXES):
            msg = "metric source views must use approved evidence or gold PowerBI surfaces"
            raise ValueError(msg)
        return source_view

    @field_validator("allowed_dimensions", "allowed_filters", "default_filters", "synonyms")
    @classmethod
    def require_non_empty_items(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        stripped = tuple(value.strip() for value in values)
        if any(not value for value in stripped):
            msg = "registry string lists must not contain empty values"
            raise ValueError(msg)
        return stripped

    @model_validator(mode="after")
    def _validate_window(self) -> MetricDefinition:
        """Closed coupling: `window` and the reserved
        `recent_n_periods` filter must be set TOGETHER -- never one without the
        other. A metric that ships `window` but forgets `recent_n_periods` in
        `allowed_filters` would render a DENSE_RANK subquery nobody can ever
        filter on; a metric that advertises `recent_n_periods` without `window`
        would let that filter reach the compiler with no rank column to test
        against. Also defends that every `order_by` / `partition_by` dimension
        name is a real, advertised dimension of this metric (so the compiler's
        source-column mapping can resolve it)."""
        has_window = self.window is not None
        has_window_filter = bool(WINDOW_FILTER_FIELDS & set(self.allowed_filters))
        if has_window != has_window_filter:
            msg = (
                f"metric '{self.id}': window and the reserved recent_n_periods filter "
                f"must be set together (window={'set' if has_window else 'unset'}, "
                f"recent_n_periods in allowed_filters={has_window_filter})"
            )
            raise ValueError(msg)
        if self.window is not None:
            referenced = {*self.window.order_by, *self.window.partition_by}
            unknown = referenced - set(self.allowed_dimensions)
            if unknown:
                msg = (
                    f"metric '{self.id}' window order_by/partition_by references dimensions "
                    f"not in allowed_dimensions: {sorted(unknown)}"
                )
                raise ValueError(msg)
        return self


class MetricSummary(BaseContract):
    id: str
    name: str
    family: str
    version: str
    grain: str
    source_view: str
    description: str
    acceptance_status: Literal["accepted", "staged"]
    acceptance_summary: str


class RegistryMetadata(BaseContract):
    profile: Literal["accepted", "all"]
    version: str
    checksum: str
    invalidation_key: str
    metric_count: int
    accepted_metric_count: int
    staged_metric_count: int
    hidden_staged_metric_count: int = 0
    families: tuple[str, ...]
    source_views: tuple[str, ...]


class ScopedMetricContext(BaseContract):
    version: str
    checksum: str
    invalidation_key: str
    context_hash: str
    metrics: tuple[MetricDefinition, ...]
    families: tuple[str, ...]
    # True when an empty keyword scan on a requested scope engaged the
    # `fallback_to_all` full-catalog fallback (see `scoped_context` docstring
    # below) rather than a normal keyword-matched candidate set. Consumers
    # that render this context into an LLM prompt (planner.py
    # prompt_context_from_scoped) use this to trim non-essential per-metric
    # detail (caveats/examples) that a full ~23-metric catalog dump would
    # otherwise push past the R2 fallback's ~8k prompt-token soft target.
    # Defaults to False so the one existing construction site below is the
    # only place that needs to set it explicitly.
    fallback_engaged: bool = False


class SemanticRegistryError(Exception):
    """Base class for programmatic registry failures."""

    def __init__(self, error: RedactedError) -> None:
        self.error = error
        super().__init__(error.message_redacted)


class UnknownMetricError(SemanticRegistryError):
    def __init__(self, metric: str) -> None:
        super().__init__(
            RedactedError(
                kind=ErrorKind.UNSUPPORTED_METRIC,
                message_redacted=f"Unknown metric: {metric}",
            )
        )


class StagedMetricError(SemanticRegistryError):
    def __init__(self, metric: str) -> None:
        super().__init__(
            RedactedError(
                kind=ErrorKind.UNSUPPORTED_METRIC,
                message_redacted=(
                    f"Metric is staged and unavailable for production planning: {metric}"
                ),
            )
        )


class UnsupportedDimensionError(SemanticRegistryError):
    def __init__(self, metric_id: str, dimensions: Sequence[str], allowed: Sequence[str]) -> None:
        unsupported = ", ".join(dimensions)
        allowed_dimensions = ", ".join(allowed)
        super().__init__(
            RedactedError(
                kind=ErrorKind.UNSUPPORTED_DIMENSION,
                message_redacted=(
                    f"Unsupported dimensions for {metric_id}: {unsupported}. "
                    f"Allowed dimensions: {allowed_dimensions}"
                ),
            )
        )
        self.metric_id = metric_id
        self.dimensions = tuple(dimensions)
        self.allowed_dimensions = tuple(allowed)


class UnknownSemanticModelError(SemanticRegistryError):
    def __init__(self, model_id: str) -> None:
        super().__init__(
            RedactedError(
                kind=ErrorKind.UNSUPPORTED_METRIC,
                message_redacted=f"Unknown semantic model: {model_id}",
            )
        )
        self.model_id = model_id


class UnknownMeasureError(SemanticRegistryError):
    def __init__(self, measure_id: str) -> None:
        super().__init__(
            RedactedError(
                kind=ErrorKind.UNSUPPORTED_METRIC,
                message_redacted=f"Unknown measure: {measure_id}",
            )
        )
        self.measure_id = measure_id


class SemanticMetricRegistry:
    """In-memory semantic registry built from approved metric definitions."""

    def __init__(
        self,
        metrics: Sequence[MetricDefinition],
        version: str,
        semantic_models: Sequence[SemanticModel] = (),
        *,
        min_query_match_score: int = MIN_QUERY_MATCH_SCORE,
        exact_query_match_score: int = EXACT_QUERY_MATCH_SCORE,
    ) -> None:
        self.version = version
        self._metrics = tuple(metrics)
        self._semantic_models = tuple(semantic_models)
        # Retrieval scoring knobs: defaults reproduce the earlier
        # module-constant behaviour byte-for-byte for any caller that constructs
        # a registry directly. ``get_registry()`` builds the process-wide
        # singleton with the scores last pushed via ``configure_registry()`` --
        # it no longer reads Settings itself.
        self._min_query_match_score = min_query_match_score
        self._exact_query_match_score = exact_query_match_score
        self._metrics_by_id: dict[str, MetricDefinition] = {}
        self._lookup_index: dict[str, str] = {}
        self._families: dict[str, list[MetricDefinition]] = {}
        self._semantic_models_by_id: dict[str, SemanticModel] = {}
        self._measures_by_id: dict[str, Measure] = {}
        self._measure_model_by_id: dict[str, str] = {}
        self._validate_and_index()
        self.checksum = self._calculate_checksum()
        self.invalidation_key = f"{self.version}:{self.checksum}"

    @classmethod
    def from_raw(
        cls,
        raw_metrics: Iterable[dict[str, object]],
        *,
        version: str = REGISTRY_VERSION,
        raw_semantic_models: Iterable[dict[str, object]] = (),
        min_query_match_score: int = MIN_QUERY_MATCH_SCORE,
        exact_query_match_score: int = EXACT_QUERY_MATCH_SCORE,
    ) -> SemanticMetricRegistry:
        return cls(
            tuple(MetricDefinition.model_validate(metric) for metric in raw_metrics),
            version,
            semantic_models=tuple(
                SemanticModel.model_validate(model) for model in raw_semantic_models
            ),
            min_query_match_score=min_query_match_score,
            exact_query_match_score=exact_query_match_score,
        )

    @property
    def min_query_match_score(self) -> int:
        """Keyword-overlap floor a metric must reach to match a query.

        Exposed so cache-key builders (``scoped_context_cache``) can fold the
        active scores into their keys: two registries built from the SAME
        catalog with DIFFERENT scores share a checksum (the checksum covers
        catalog content only) but must never share a cache entry.
        """
        return self._min_query_match_score

    @property
    def exact_query_match_score(self) -> int:
        """Score assigned on an exact substring match.

        See ``min_query_match_score`` for why this is public.
        """
        return self._exact_query_match_score

    @property
    def metadata(self) -> RegistryMetadata:
        return self.metadata_for_profile(include_staged=True)

    def metadata_for_profile(self, *, include_staged: bool) -> RegistryMetadata:
        visible_metrics = self._visible_metrics(include_staged=include_staged)
        accepted_metric_count = len(
            tuple(metric for metric in visible_metrics if metric.acceptance.status == "accepted")
        )
        staged_metric_count = len(visible_metrics) - accepted_metric_count
        hidden_staged_metric_count = (
            len(tuple(metric for metric in self._metrics if metric.acceptance.status == "staged"))
            - staged_metric_count
        )
        return RegistryMetadata(
            profile="all" if include_staged else "accepted",
            version=self.version,
            checksum=self.checksum,
            invalidation_key=self.invalidation_key,
            metric_count=len(visible_metrics),
            accepted_metric_count=accepted_metric_count,
            staged_metric_count=staged_metric_count,
            hidden_staged_metric_count=hidden_staged_metric_count,
            families=tuple(
                sorted(
                    {
                        normalize_lookup_key(metric.family).replace(" ", "_")
                        for metric in visible_metrics
                    }
                )
            ),
            source_views=tuple(sorted({metric.source_view for metric in visible_metrics})),
        )

    def list_metrics(
        self,
        family: str | None = None,
        *,
        include_staged: bool = False,
    ) -> tuple[MetricSummary, ...]:
        metrics = (
            self.discover_family(family, include_staged=include_staged)
            if family is not None
            else self._visible_metrics(include_staged=include_staged)
        )
        return tuple(
            MetricSummary(
                id=metric.id,
                name=metric.name,
                family=metric.family,
                version=metric.version,
                grain=metric.grain,
                source_view=metric.source_view,
                description=metric.description,
                acceptance_status=metric.acceptance.status,
                acceptance_summary=metric.acceptance.summary,
            )
            for metric in metrics
        )

    def get_metric(self, name: str, *, include_staged: bool = True) -> MetricDefinition:
        key = normalize_lookup_key(name)
        metric_id = self._lookup_index.get(key)
        if metric_id is None:
            raise UnknownMetricError(name)
        metric = self._metrics_by_id[metric_id]
        if not include_staged and metric.acceptance.status != "accepted":
            raise StagedMetricError(metric.id)
        return metric

    def discover_family(
        self,
        family: str,
        *,
        include_staged: bool = False,
    ) -> tuple[MetricDefinition, ...]:
        key = normalize_lookup_key(family).replace(" ", "_")
        return self._filter_visible_metrics(
            self._families.get(key, ()),
            include_staged=include_staged,
        )

    def require_dimensions(self, metric_name: str, dimensions: Sequence[str]) -> MetricDefinition:
        metric = self.get_metric(metric_name)
        allowed = set(metric.allowed_dimensions)
        unsupported = tuple(dimension for dimension in dimensions if dimension not in allowed)
        if unsupported:
            raise UnsupportedDimensionError(metric.id, unsupported, metric.allowed_dimensions)
        return metric

    def scoped_context(
        self,
        *,
        query: str | None = None,
        metric_names: Sequence[str] = (),
        families: Sequence[str] = (),
        limit: int = 10,
        include_staged: bool = False,
        fallback_to_all: bool = True,
    ) -> ScopedMetricContext:
        candidates: list[MetricDefinition] = []
        requested_scope = bool(metric_names or families or (query is not None and query.strip()))
        for metric_name in metric_names:
            candidates.append(self.get_metric(metric_name, include_staged=include_staged))
        for family in families:
            candidates.extend(self.discover_family(family, include_staged=include_staged))

        if query is not None and query.strip():
            candidates.extend(self._match_query(query, include_staged=include_staged))

        # `fallback_to_all` used to be dead once a scope was requested
        # (explicit metric names/families, or a keyword query) -- an empty
        # keyword scan on a requested scope fell straight through to zero
        # candidates and the caller (planner) had to refuse the question
        # locally, even though the registry itself was healthy. Make the flag
        # meaningful there too: an empty scan under a *requested* scope now
        # also falls back to the full visible catalog when `fallback_to_all`
        # is set, and -- unlike the bounded default/candidate path -- bypasses
        # `limit` entirely, handing the caller the whole visible catalog so a
        # downstream provider (not a keyword heuristic) makes the refusal
        # call, instead of the registry silently starving it of candidates.
        fallback_engaged = requested_scope and not candidates and fallback_to_all
        source_metrics: Sequence[MetricDefinition]
        if fallback_engaged:
            source_metrics = self._visible_metrics(include_staged=include_staged)
        elif requested_scope:
            source_metrics = candidates
        else:
            source_metrics = (
                self._visible_metrics(include_staged=include_staged)
                if fallback_to_all
                else candidates
            )

        effective_limit = len(source_metrics) if fallback_engaged else limit
        deduped: list[MetricDefinition] = []
        seen: set[str] = set()
        for metric in source_metrics:
            if metric.id not in seen:
                deduped.append(metric)
                seen.add(metric.id)
            if len(deduped) >= effective_limit:
                break

        if fallback_engaged and _logger.isEnabledFor(logging.INFO):
            _logger.info(
                "scoped_context_fallback_to_all_engaged metric_count=%d "
                "context_chars_estimate=%d include_staged=%s",
                len(deduped),
                _estimate_context_chars(deduped),
                include_staged,
            )

        context_hash = self._hash_payload(
            {
                "checksum": self.checksum,
                "metric_ids": [metric.id for metric in deduped],
                "version": self.version,
            }
        )
        return ScopedMetricContext(
            version=self.version,
            checksum=self.checksum,
            invalidation_key=self.invalidation_key,
            context_hash=context_hash,
            metrics=tuple(deduped),
            families=tuple(sorted({metric.family for metric in deduped})),
            fallback_engaged=fallback_engaged,
        )

    def get_semantic_model(self, model_id: str) -> SemanticModel:
        model = self._semantic_models_by_id.get(model_id)
        if model is None:
            raise UnknownSemanticModelError(model_id)
        return model

    def get_measure(self, measure_id: str) -> Measure:
        measure = self._measures_by_id.get(measure_id)
        if measure is None:
            raise UnknownMeasureError(measure_id)
        return measure

    def list_semantic_models(self) -> tuple[SemanticModel, ...]:
        return self._semantic_models

    def measures_for_model(self, model_id: str) -> tuple[Measure, ...]:
        return self.get_semantic_model(model_id).measures

    @property
    def semantic_model_count(self) -> int:
        return len(self._semantic_models)

    def _validate_and_index(self) -> None:
        # Index semantic models + measures FIRST so composition gates can resolve
        # the closed vocabulary, then index metrics, then validate compositions.
        for model in self._semantic_models:
            self._add_semantic_model(model)
        for metric in self._metrics:
            self._add_metric(metric)
        for metric in self._metrics:
            self._validate_composition(metric)

    def _add_semantic_model(self, model: SemanticModel) -> None:
        if model.id in self._semantic_models_by_id:
            msg = f"duplicate semantic model id: {model.id}"
            raise ValueError(msg)
        self._semantic_models_by_id[model.id] = model
        for measure in model.measures:
            if measure.id in self._measures_by_id:
                msg = f"duplicate measure id: {measure.id}"
                raise ValueError(msg)
            self._measures_by_id[measure.id] = measure
            self._measure_model_by_id[measure.id] = model.id

    def _referenced_measure_ids(
        self, metric_id: str, composition: MetricComposition
    ) -> tuple[str, ...]:
        if composition.metric_type == "simple":
            return (composition.measure,) if composition.measure is not None else ()
        if composition.metric_type == "ratio":
            return tuple(
                ref
                for ref in (composition.numerator, composition.denominator)
                if ref is not None
            )
        if composition.metric_type == "dispersion":
            # Fail-closed: route the inner measure through the SAME
            # additive / single-model gates below as any other composition --
            # a dispersion metric over a non-additive or foreign-model measure
            # must be rejected at load, identically to "simple".
            dispersion = composition.dispersion
            return (dispersion.measure,) if dispersion is not None else ()
        expression = composition.expression
        if expression is None:
            return ()
        return parse_derived_measure_refs(metric_id, expression)

    def _validate_composition(self, metric: MetricDefinition) -> None:
        """Structural composition gates enforced at registry load.

        Every gate is a pure function of ``(composition, model, measures)`` and
        raises ``ValueError`` with a gate-specific message so a bad metric fails
        in ``pytest`` at construction, never per request.
        """
        composition = metric.composition
        if composition is None:
            return

        model = self._semantic_models_by_id.get(composition.semantic_model)
        if model is None:
            msg = (
                f"composition for metric '{metric.id}' references unknown semantic model "
                f"'{composition.semantic_model}'"
            )
            raise ValueError(msg)

        # (c) op-whitelist is enforced inside parse_derived_measure_refs for the
        # derived case; simple/ratio have no free-form expression.
        measure_refs = self._referenced_measure_ids(metric.id, composition)

        owning_models: set[str] = set()
        for measure_id in measure_refs:
            measure = self._measures_by_id.get(measure_id)
            if measure is None:
                # (d) unknown measure -- closed vocabulary, ids only.
                msg = (
                    f"composition for metric '{metric.id}' references unknown measure "
                    f"'{measure_id}'"
                )
                raise ValueError(msg)
            owning_models.add(self._measure_model_by_id[measure_id])
            if not measure.additive:
                # (a) additivity -- a non-additive measure cannot enter a
                # SUM / ratio / derived composition.
                msg = (
                    f"composition for metric '{metric.id}' references non-additive measure "
                    f"'{measure_id}'"
                )
                raise ValueError(msg)

        # (b) single-model -- all referenced measures must belong to the named
        # semantic model; a reference to any other model's measure spans models.
        if owning_models and owning_models != {composition.semantic_model}:
            msg = (
                f"composition for metric '{metric.id}' references measures spanning multiple "
                f"semantic models"
            )
            raise ValueError(msg)

        # (d) unknown dimension -- every advertised dimension must be defined on
        # the semantic model (closed vocabulary).
        for dimension in metric.allowed_dimensions:
            if dimension not in model.dimensions:
                msg = (
                    f"composition for metric '{metric.id}' allows dimension '{dimension}' "
                    f"that is not defined on semantic model '{model.id}'"
                )
                raise ValueError(msg)

        # Dispersion-specific gates: period_grain must be one of the
        # model's advertised period_keys (closed vocabulary -- a dispersion
        # metric can never invent an ungoverned period grain), dispersion_fn
        # must be in the allowed set (defense-in-depth; the Literal on
        # DispersionInner already enforces this), and iqr -- not yet
        # production-ready across DuckDB/Trino dialects (no shared native
        # PERCENTILE_CONT parity evidence) -- may only ship staged.
        if composition.metric_type == "dispersion":
            dispersion = composition.dispersion
            assert dispersion is not None  # require_refs_for_metric_type guarantees this
            if dispersion.period_grain not in model.period_keys:
                msg = (
                    f"composition for metric '{metric.id}' dispersion period_grain "
                    f"'{dispersion.period_grain}' is not in semantic model '{model.id}' "
                    f"period_keys {sorted(model.period_keys)}"
                )
                raise ValueError(msg)
            if dispersion.dispersion_fn not in _ALLOWED_DISPERSION_FUNCTIONS:
                msg = (
                    f"composition for metric '{metric.id}' dispersion_fn "
                    f"'{dispersion.dispersion_fn}' is not in the allowed set "
                    f"{sorted(_ALLOWED_DISPERSION_FUNCTIONS)}"
                )
                raise ValueError(msg)
            if dispersion.dispersion_fn == "iqr" and metric.acceptance.status != "staged":
                msg = (
                    f"metric '{metric.id}' uses the iqr dispersion function, which has no "
                    "shared production-ready PERCENTILE_CONT dual-dialect parity evidence yet "
                    "-- it must remain staged (acceptance.status='staged') until graduated"
                )
                raise ValueError(msg)

    def _add_metric(self, metric: MetricDefinition) -> None:
        if metric.id in self._metrics_by_id:
            msg = f"duplicate metric id: {metric.id}"
            raise ValueError(msg)
        self._metrics_by_id[metric.id] = metric
        family_key = normalize_lookup_key(metric.family).replace(" ", "_")
        self._families.setdefault(family_key, []).append(metric)

        lookup_values = (metric.id, metric.name, *metric.synonyms)
        for lookup_value in lookup_values:
            key = normalize_lookup_key(lookup_value)
            existing_metric_id = self._lookup_index.get(key)
            if existing_metric_id is not None and existing_metric_id != metric.id:
                msg = f"duplicate metric lookup key: {lookup_value}"
                raise ValueError(msg)
            self._lookup_index[key] = metric.id

    def _match_query(self, query: str, *, include_staged: bool) -> tuple[MetricDefinition, ...]:
        normalized_query = normalize_lookup_key(query)
        scored: list[tuple[int, MetricDefinition]] = []
        for metric in self._visible_metrics(include_staged=include_staged):
            score = self._score_metric(normalized_query, metric)
            if score >= self._min_query_match_score:
                scored.append((score, metric))
        scored.sort(key=lambda item: (-item[0], item[1].id))
        return tuple(metric for _, metric in scored)

    def _visible_metrics(self, *, include_staged: bool) -> tuple[MetricDefinition, ...]:
        return self._filter_visible_metrics(self._metrics, include_staged=include_staged)

    @staticmethod
    def _filter_visible_metrics(
        metrics: Sequence[MetricDefinition],
        *,
        include_staged: bool,
    ) -> tuple[MetricDefinition, ...]:
        if include_staged:
            return tuple(metrics)
        return tuple(metric for metric in metrics if metric.acceptance.status == "accepted")

    def _score_metric(self, normalized_query: str, metric: MetricDefinition) -> int:
        query_tokens = _match_tokens(normalized_query)
        if not query_tokens:
            return 0
        haystacks = (
            metric.id,
            metric.name,
            metric.family,
            metric.description,
            *metric.synonyms,
            *(example.question for example in metric.examples),
        )
        score = 0
        for value in haystacks:
            normalized_value = normalize_lookup_key(value)
            value_tokens = _match_tokens(normalized_value)
            if not value_tokens:
                continue
            if normalized_value and normalized_value in normalized_query:
                score = max(score, self._exact_query_match_score)
                continue
            score = max(score, len(value_tokens & query_tokens))
        return score

    def _calculate_checksum(self) -> str:
        # Semantic models feed the checksum too: a measure/expr change alters the
        # compiled SQL, so it MUST invalidate the cache + provenance.
        # DEFAULT_SEMANTIC_MODELS ships the `player_round` model, so
        # its measures are serialized into "semantic_models" here and any edit to a
        # measure/expr correctly shifts the checksum (cache key + provenance).
        payload = {
            "version": self.version,
            "metrics": [metric.model_dump(mode="json") for metric in self._metrics],
            "semantic_models": [model.model_dump(mode="json") for model in self._semantic_models],
        }
        return self._hash_payload(payload)

    @staticmethod
    def _hash_payload(payload: object) -> str:
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


################################################################################
# Module-level singleton registry cache
#
# Design: a single cached SemanticMetricRegistry instance is held at module
# level behind a threading.Lock so concurrent calls from a threadpool build it
# at most once.
#
# Invalidation: checksum only. If DEFAULT_METRICS / REGISTRY_VERSION changes
# (e.g. a hot-reload or monkeypatch in tests), the cached checksum differs
# from the freshly-computed one; the cache is discarded and rebuilt. There is
# NO time-based expiry and NO cache.enabled consult: the registry
# is a process-lifetime singleton, invalidated only by a catalog change or an
# explicit reset_registry_cache() / configure_registry() call. The former
# Settings.cache.semantic_registry_ttl_seconds knob survives as display-only
# metadata on the /health cache layer; Settings.cache.enabled no longer
# reaches the registry at all. Both mechanisms were deleted here because the
# lazy Settings reads behind them were an L2 -> L4 upward dependency that
# blocked extracting the registry layer.
#
# Retrieval scoring knobs: get_registry() takes NO arguments and
# there is no construction site to pass Settings.retrieval scores to, so the
# composition roots push them in via configure_registry() (through
# composition.configure_registry_from_settings): interfaces.api.create_app,
# interfaces.cli._load_settings, interfaces.mcp.create_mcp_server. A process
# that reaches get_registry() WITHOUT any of those boot points gets the module
# constants (MIN_QUERY_MATCH_SCORE / EXACT_QUERY_MATCH_SCORE) -- notably,
# CS2_AGENT_RETRIEVAL__MIN_QUERY_MATCH_SCORE / _EXACT_QUERY_MATCH_SCORE env
# vars are honoured ONLY at the composition roots, never by a lazy Settings
# read here.
#
# configure_registry() contract:
#   * It clears the singleton ITSELF, so callers never need a separate
#     reset_registry_cache() call -- the "configure before first use"
#     ordering is mechanical, not a fragile convention.
#   * It RAISES RuntimeError when called with DIFFERENT scores after a build:
#     a post-build reconfiguration is almost always a misplaced boot call
#     (e.g. a lifespan hook that runs after the singleton was already
#     memoized), and failing loud beats silently serving the wrong scores.
#   * reset_registry_cache() restores the DEFAULT (unconfigured) scores as
#     well as clearing the singleton, so the autouse pytest fixture in
#     conftest.py gives every test a clean slate.
#
# HIT/MISS observability: get_registry() returns only a SemanticMetricRegistry
# (its signature must not change).  Cache hit/miss status is tracked internally
# in _RegistryCacheState.last_status so that tests and diagnostics can inspect
# it.  A CacheMetadata value is NOT emitted here because there is no
# MetricResult wrapper to attach it to; callers that want cache observability
# can call get_registry_cache_status() which returns the last CacheStatus.
################################################################################

# ---------------------------------------------------------------------------
# Retrieval configuration
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RegistryRetrievalConfig:
    """Retrieval scoring knobs for the process-wide registry singleton.

    Defaults are the module constants, reproducing the behaviour of any
    process that never calls ``configure_registry()`` (and of the earlier
    fallback path byte-for-byte). Constructed from ``Settings.retrieval`` by
    ``composition.configure_registry_from_settings`` -- this module must NOT
    import Settings (that upward L2 -> L4 dependency is exactly what
    this design removes).
    """

    min_query_match_score: int = MIN_QUERY_MATCH_SCORE
    exact_query_match_score: int = EXACT_QUERY_MATCH_SCORE


# ---------------------------------------------------------------------------
# Internal state
# ---------------------------------------------------------------------------


class _RegistryCacheState:
    """Mutable singleton holding the cached registry and its metadata."""

    __slots__ = ("catalog_id", "checksum", "last_status", "registry")

    def __init__(self) -> None:
        self.registry: SemanticMetricRegistry | None = None
        self.checksum: str | None = None
        self.catalog_id: int | None = None  # id(DEFAULT_METRICS) at last build/validation
        # last observed CacheStatus string — for tests / diagnostics
        self.last_status: str = "miss"


_registry_cache = _RegistryCacheState()
_registry_lock = threading.Lock()
# Scores the NEXT build will use (and the current singleton WAS built with,
# once built). Mutated only via configure_registry() / reset_registry_cache().
_active_retrieval_config = RegistryRetrievalConfig()


def _compute_default_checksum() -> str:
    """Compute a cheap checksum of DEFAULT_METRICS + REGISTRY_VERSION.

    We use the same _hash_payload mechanism as SemanticMetricRegistry but
    operate on the *raw* dict tuples (no MetricDefinition objects) so we can
    detect a definition change WITHOUT rebuilding the full registry first.
    """
    canonical = json.dumps(
        {
            "version": REGISTRY_VERSION,
            "metrics": list(DEFAULT_METRICS),
            "semantic_models": list(DEFAULT_SEMANTIC_MODELS),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _clear_registry_cache_locked() -> None:
    """Drop the cached singleton. Caller MUST hold ``_registry_lock``."""
    _registry_cache.registry = None
    _registry_cache.checksum = None
    _registry_cache.catalog_id = None
    _registry_cache.last_status = "miss"


def _verify_default_registry_checksum_pin(registry: SemanticMetricRegistry) -> None:
    """Refuse to boot if the packaged default catalog's checksum drifted.

    Only applies when the registry currently bound to ``DEFAULT_METRICS`` /
    ``DEFAULT_SEMANTIC_MODELS`` in THIS module's namespace are identity-equal to
    the canonical objects captured at import time -- i.e. the real packaged
    catalog, not a test's ``patch.object`` substitute (those intentionally
    change catalog content to exercise cache invalidation and must not be
    pin-checked). Raises ``RuntimeError`` on mismatch: an unreviewed edit to
    ``data/registry/*.yaml`` (including a silent ``acceptance.status`` flip)
    without a conscious re-pin of ``data/registry/registry.lock.json`` via
    ``cs2-agent registry pin --write``.
    """
    if (
        DEFAULT_METRICS is not _CANONICAL_DEFAULT_METRICS
        or DEFAULT_SEMANTIC_MODELS is not _CANONICAL_DEFAULT_SEMANTIC_MODELS
    ):
        return
    if registry.checksum != EXPECTED_REGISTRY_CHECKSUM:
        msg = (
            "Semantic metric registry checksum mismatch: the packaged catalog "
            "(cs2_semantic_registry.catalog.DEFAULT_METRICS / "
            f"DEFAULT_SEMANTIC_MODELS) hashes to {registry.checksum!r}, but the "
            f"pinned EXPECTED_REGISTRY_CHECKSUM is {EXPECTED_REGISTRY_CHECKSUM!r}. "
            "This means data/registry/*.yaml changed (e.g. a metric was added, "
            "removed, edited, or an acceptance.status flipped) without a "
            "conscious re-pin of data/registry/registry.lock.json. If this "
            "change is intentional, regenerate the pin with "
            "`cs2-agent registry pin --write` and re-run "
            "`cs2-agent eval run --mode mocked --suite all` to confirm "
            "the change did not silently affect eval outcomes."
        )
        raise RuntimeError(msg)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def compute_registry_lock() -> RegistryLock:
    """Recompute the registry lock values from the CURRENT packaged catalog.

    Pure read: builds a fresh SemanticMetricRegistry from DEFAULT_METRICS /
    DEFAULT_SEMANTIC_MODELS (the same construction ``get_registry()`` performs)
    and derives ``checksum`` / ``metric_count`` / ``accepted_count`` from it.
    Called by `cs2-agent registry pin` (both the read-only verify path and the
    opt-in ``--write`` path) -- never at import or boot time.
    """
    registry = SemanticMetricRegistry.from_raw(
        DEFAULT_METRICS,
        version=REGISTRY_VERSION,
        raw_semantic_models=DEFAULT_SEMANTIC_MODELS,
    )
    return RegistryLock(
        registry_version=REGISTRY_VERSION,
        checksum=registry.checksum,
        metric_count=len(DEFAULT_METRICS),
        accepted_count=sum(
            1 for metric in DEFAULT_METRICS if metric["acceptance"]["status"] == "accepted"
        ),
    )


def write_registry_lock(path: Path | None = None) -> RegistryLock:
    """OPT-IN regeneration of ``data/registry/registry.lock.json``.

    Recomputes the lock from the current packaged catalog and rewrites the
    lock file deterministically (fixed key order, 2-space indent, trailing
    newline) so an intentional re-pin produces a minimal, reviewable diff.
    Called ONLY from the explicit `cs2-agent registry pin --write` command --
    never as part of a normal test run or boot. Returns the written lock.
    """
    lock = compute_registry_lock()
    resolved = path if path is not None else _catalog_module.REGISTRY_LOCK_PATH
    payload = {
        "registry_version": lock.registry_version,
        "checksum": lock.checksum,
        "metric_count": lock.metric_count,
        "accepted_count": lock.accepted_count,
    }
    resolved.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8", newline="\n")
    return lock


def get_registry() -> SemanticMetricRegistry:
    """Return the SemanticMetricRegistry for the current process.

    The registry is built once and cached in a module-level singleton.
    Subsequent calls return the same instance unless the checksum of
    DEFAULT_METRICS / REGISTRY_VERSION has changed (invalidation by
    definition change). There is no time-based expiry.

    The retrieval match-score knobs come from the last configure_registry()
    call (module constants when never configured) -- this function does NOT
    read Settings.

    Thread-safe: a threading.Lock guards the singleton read/build path.
    """
    with _registry_lock:
        # 1. Fast-path: try to return a valid cached instance.
        rebuild_reason = "miss"  # default reason for any rebuild
        if _registry_cache.registry is not None:
            # Finding 1: identity short-circuit — skip full hash when catalog
            # object is the same (common HIT path).
            current_catalog_id = id(DEFAULT_METRICS)
            if current_catalog_id == _registry_cache.catalog_id:
                # Catalog object unchanged → checksum is definitely the same.
                _registry_cache.last_status = "hit"
                return _registry_cache.registry
            # Catalog id differs (reassigned/monkeypatched) — full checksum.
            current_checksum = _compute_default_checksum()
            if current_checksum == _registry_cache.checksum:
                # Same content despite new id (e.g. equal-but-different object).
                # Accept as HIT and update the stored id so next call is fast.
                _registry_cache.catalog_id = current_catalog_id
                _registry_cache.last_status = "hit"
                return _registry_cache.registry
            # Checksum mismatch — fall through to rebuild (Finding 2: keep reason).
            rebuild_reason = "invalidated"

        # 2. Slow-path: build a fresh registry with the configured retrieval
        # scores and cache it.
        registry = SemanticMetricRegistry.from_raw(
            DEFAULT_METRICS,
            raw_semantic_models=DEFAULT_SEMANTIC_MODELS,
            min_query_match_score=_active_retrieval_config.min_query_match_score,
            exact_query_match_score=_active_retrieval_config.exact_query_match_score,
        )
        _verify_default_registry_checksum_pin(registry)
        _registry_cache.registry = registry
        _registry_cache.checksum = registry.checksum
        _registry_cache.catalog_id = id(DEFAULT_METRICS)  # store id after build
        _registry_cache.last_status = rebuild_reason  # Finding 2: correct status
        return registry


def configure_registry(*, retrieval: RegistryRetrievalConfig) -> None:
    """Push retrieval scoring knobs into the process-wide registry singleton.

    Composition roots call this BEFORE the first get_registry() (via
    ``composition.configure_registry_from_settings``). The singleton is
    cleared HERE so the caller never needs a separate reset_registry_cache()
    -- ordering is mechanical: after this returns, the next get_registry()
    builds with these scores.

    Raises ``RuntimeError`` when called with DIFFERENT scores after a build:
    the memoized singleton can no longer be reconfigured without silently
    changing behaviour for code that already captured it, and a post-build
    reconfiguration is almost always a misplaced boot call (e.g. a lifespan
    hook running after create_app already memoized the singleton). Fail loud,
    never silently no-op. Calling again with the SAME scores is idempotent.
    """
    global _active_retrieval_config
    with _registry_lock:
        if _registry_cache.registry is not None and retrieval != _active_retrieval_config:
            msg = (
                "configure_registry() called with retrieval scores "
                f"(min={retrieval.min_query_match_score}, "
                f"exact={retrieval.exact_query_match_score}) that differ from the "
                "scores the already-built registry singleton was memoized with "
                f"(min={_active_retrieval_config.min_query_match_score}, "
                f"exact={_active_retrieval_config.exact_query_match_score}). "
                "This is a boot-ordering bug: the composition root must configure "
                "the registry BEFORE anything builds it (for the API that is "
                "create_app() immediately after get_settings(), NOT a lifespan "
                "hook). Refusing to silently no-op."
            )
            raise RuntimeError(msg)
        _active_retrieval_config = retrieval
        _clear_registry_cache_locked()


def reset_registry_cache() -> None:
    """Clear the module-level registry cache AND restore default retrieval scores.

    Call this whenever DEFAULT_METRICS or REGISTRY_VERSION is patched
    (e.g. in tests) so get_registry() re-builds on the next call. Also resets
    the configure_registry() scores to the module constants, so the autouse
    pytest fixture in conftest.py gives every test a fully clean slate.
    """
    global _active_retrieval_config
    with _registry_lock:
        _clear_registry_cache_locked()
        _active_retrieval_config = RegistryRetrievalConfig()


def get_registry_cache_status() -> str:
    """Return the last observed cache status string ('hit', 'miss', 'invalidated').

    Intended for tests and diagnostics only.  The status reflects the outcome
    of the most recent get_registry() call (or 'miss' if the cache has been
    reset / never populated).
    """
    with _registry_lock:
        return _registry_cache.last_status


def registry_error_payload(error: SemanticRegistryError) -> dict[str, object]:
    return {"error": error.error.model_dump(mode="json")}


def registry_status_literal(error: SemanticRegistryError) -> Literal["error"]:
    return "error"


def _match_tokens(value: str) -> set[str]:
    return {
        token
        for token in normalize_lookup_key(value).split()
        if len(token) > 1
        and not token.isdigit()
        and token not in IGNORED_QUERY_MATCH_TOKENS
        and token not in IGNORED_DATE_TOKENS
    }


def _estimate_context_chars(metrics: Sequence[MetricDefinition]) -> int:
    """Cheap size proxy for observability logging only (~4 chars/token heuristic).

    Not an authoritative token count -- ``ProviderUsage.prompt_tokens`` from the
    actual provider call is the source of truth for billed/observed usage. This
    exists purely so an operator can see the fallback path's context growth in
    logs without waiting on a live provider round-trip.
    """
    return sum(
        len(metric.id) + len(metric.name) + len(metric.description) for metric in metrics
    )
