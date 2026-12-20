"""Deterministic SQL compiler for approved metric queries."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date
from typing import ClassVar, Literal, NoReturn, Protocol

from pydantic import SecretStr

from cs2_metric_compiler.compiled_query_cache import (
    build_compiled_query_cache_key,
    get_compiled_query_cache,
)
from cs2_metric_compiler.compiler_fingerprint import COMPILER_SOURCE_CHECKSUM
from cs2_metric_compiler.validator import (
    MetricQueryValidationResult,
    MetricQueryValidator,
    MetricValidationError,
    MetricValidationPolicy,
)
from cs2_metric_contracts.contracts import (
    MINIMUM_SAMPLE_FIELD_PREFIX as MINIMUM_SAMPLE_FIELD_PREFIX,
    WINDOW_FILTER_FIELDS as WINDOW_FILTER_FIELDS,
    BaseContract,
    CacheLayer,
    CacheMetadata,
    CacheStatus,
    CompiledQuery,
    CompiledQueryMetadata,
    ErrorKind,
    FilterOperator,
    JsonScalar,
    JsonValue,
    MetricFilter,
    MetricProvenance,
    MetricQuery,
    QueryDialect,
    RedactedError,
    SortDirection,
    WindowSpec,
)
from cs2_semantic_registry import (
    DispersionInner,
    Measure,
    MetricComposition,
    MetricDefinition,
    SemanticMetricRegistry,
    SemanticRegistryError,
    get_registry,
)

#HUMAN COMMENT: Too many hardcodes, config!


class CompiledQueryCacheSettings(Protocol):
    """Narrow structural view of the cache knobs ``MetricSqlCompiler`` reads.

    Satisfied structurally by ``settings.CacheSettings`` (L4) without
    compiler.py (L3) importing the settings layer -- the dependency stays
    one-directional (this replaces the former TYPE_CHECKING
    ``CacheSettings`` import).
    """

    enabled: bool
    compiled_query_ttl_seconds: int


_COLUMN_PLACEHOLDER_RE = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*)\}")
_DEFAULT_FILTER_RE = re.compile(
    r"^\s*(?P<field>[a-zA-Z_][a-zA-Z0-9_]*)\s*"
    r"(?P<operator>>=|<=|!=|=|>|<|in)\s*"
    r"(?P<value>.+?)\s*$",
    re.IGNORECASE,
)
_SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Synthetic column name for the DENSE_RANK rank emitted by the windowed source
# wrap (`_render_source`). Never a real physical/dimension column, so it can
# never collide with an approved source_view's columns.
_WINDOW_RANK_COLUMN = "_window_rank"

# Reserved default_filters field routing to the dispersion
# primitive's OUTER n_periods HAVING guard (not a `min_<measure_id>` -- there
# is deliberately NO "periods" measure on any semantic model; a period count
# is the row count of the inner per-period subquery, produced only by
# `_render_dispersion_sql`). Synthetic outer alias mirrors `_WINDOW_RANK_COLUMN`
# above: never a real physical/dimension column.
_DISPERSION_MIN_PERIODS_FIELD = "min_periods"
_DISPERSION_N_PERIODS_COLUMN = "n_periods"
# Synthetic inner-subquery column aliases for the per-period grain key / value.
_DISPERSION_PERIOD_ALIAS = "_dispersion_period"
_DISPERSION_VALUE_ALIAS = "_dispersion_period_value"

# Defense-in-depth sentinel written to TemplateSpec.value_expression
# for a dispersion spec. Never actually rendered on the correct path (the
# top-of-_render_sql dispatch always routes a dispersion spec to
# _render_dispersion_sql instead) -- deliberately NOT valid SQL, so if a future
# refactor ever bypassed both that dispatch and the positive per-spec guard
# below, this string would fail to compile rather than silently rendering
# something plausible-looking.
_DISPERSION_UNRENDERABLE_SENTINEL = "__DISPERSION_COMPOSITION_NOT_FLAT_RENDERABLE__"

# Closed lexer + identifier regex for a derived composition expression.
# The lexer emits one token per measure id / integer / operator / paren / comma
# (whitespace has no capture group); the identifier regex drives the measure-id ->
# agg-wrapped-physical rewrite. NULLIF is the only whitelisted function.
_DERIVED_EXPRESSION_LEXER_RE = re.compile(
    r"\s+"
    r"|(?P<ident>[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<int>\d+)"
    r"|(?P<op>[+\-*/])"
    r"|(?P<lparen>\()"
    r"|(?P<rparen>\))"
    r"|(?P<comma>,)"
)
_DERIVED_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# Measure IDs matching these keywords (case-insensitive) cannot be referenced bare in
# derived expressions — they are treated as function calls, not aggregated measures.
_WHITELISTED_DERIVED_FUNCTIONS = frozenset({"nullif"})


@dataclass(frozen=True)
class _DispersionSpec:
    """Resolved two-level dispersion rendering plan.

    ``inner_aggregation`` / ``inner_column`` describe the per-PERIOD aggregate
    (e.g. ``SUM(damage_dealt)``) that becomes one row of the inner per-period
    subquery in ``MetricSqlCompiler._render_dispersion_sql``; ``period_dimension``
    is the DIMENSION NAME (resolved the same way any other dimension is, via
    ``TemplateSpec.source_columns``) added to the inner GROUP BY to define what
    one "period" is; ``dispersion_fn`` selects the OUTER spread function
    (``_render_dispersion_fn``) that measures variance ACROSS those periods.
    """

    inner_aggregation: str
    inner_column: str
    period_dimension: str
    dispersion_fn: str


@dataclass(frozen=True)
class TemplateSpec:
    """Approved executable SQL fragment for one registry formula template."""

    metric_id: str
    template_id: str
    version: str
    value_expression: str
    sample_columns: tuple[str, ...]
    minimum_filter_columns: Mapping[str, str]
    source_columns: Mapping[str, str] | None = None
    source_sql: str | None = None
    source_sql_by_dialect: Mapping[QueryDialect, str] | None = None
    source_views: tuple[str, ...] | None = None
    # Per-column declared aggregation for the sample-column
    # (`_render_sql` SELECT) and `minimum_filter`->HAVING emit paths, keyed by the
    # sample/min-filter COLUMN NAME (the value stored in ``sample_columns`` and in
    # ``minimum_filter_columns``). A missing entry defaults to ``"sum"`` so every
    # legacy ``DEFAULT_TEMPLATE_REGISTRY`` spec (which never sets this) renders
    # byte-identical. Composed metrics populate it from each measure's declared
    # agg so a ``count`` measure emits ``COUNT(*)`` and ``count_distinct`` emits
    # ``COUNT(DISTINCT expr)`` instead of an unconditional ``SUM(...)``.
    column_aggregations: Mapping[str, str] | None = None
    # Ordered-window / last-N primitive: when set, `_render_source`
    # wraps the governed source in a DENSE_RANK subquery keyed by
    # window.partition_by / window.order_by, and a `recent_n_periods` filter
    # (routed by `_window_rank_conditions`) filters the outer query on the
    # resulting rank column. None for every legacy/non-windowed spec --
    # `_render_source` reproduces its EXACT prior output when this is None, so
    # bit-exact parity for every pre-existing metric is untouched.
    window: WindowSpec | None = None
    # Two-level dispersion rendering plan; when set, this spec MUST
    # be rendered exclusively by `_render_dispersion_sql` (the flat
    # `_render_sql` path raises a positive guard if it ever sees one -- see
    # that method). `value_expression` above is a non-renderable sentinel for
    # a dispersion spec (defense-in-depth, never actually read on this path).
    dispersion: _DispersionSpec | None = None

    def source_sql_for_dialect(self, dialect: QueryDialect) -> str | None:
        """Return the inline source SQL to use for ``dialect``.

        Falls back to the dialect-agnostic ``source_sql`` (the Trino-authored
        body) when no dialect-specific override is registered. This lets
        TRINO/CLICKHOUSE rendering stay byte-identical to before this method
        existed while DUCKDB gets its own body where the Trino-only
        ``ARRAY[...]`` / ``CROSS JOIN UNNEST`` idiom does not translate.
        """
        if self.source_sql_by_dialect is not None:
            override = self.source_sql_by_dialect.get(dialect)
            if override is not None:
                return override
        return self.source_sql


class CompiledMetricQuery(BaseContract):
    """Compiler output with internal SQL, metadata, and immutable provenance."""

    compiled_query: CompiledQuery
    metadata: CompiledQueryMetadata
    metric_provenance: MetricProvenance


class MetricCompilationError(Exception):
    """Programmatic compilation failure with a redaction-safe error payload."""

    def __init__(self, error: RedactedError) -> None:
        self.error = error
        super().__init__(error.message_redacted)


class MetricSqlCompiler:
    """Render validated metric queries to deterministic read-only SQL."""

    def __init__(
        self,
        *,
        dialect: QueryDialect = QueryDialect.TRINO,
        registry: SemanticMetricRegistry | None = None,
        policy: MetricValidationPolicy | None = None,
        template_registry: Mapping[str, TemplateSpec] | None = None,
        include_staged_metrics: bool = False,
        cache_settings: CompiledQueryCacheSettings | None = None,
    ) -> None:
        self.dialect = dialect
        self.registry = registry or get_registry()
        self.include_staged_metrics = include_staged_metrics
        self.validator = MetricQueryValidator(
            registry=self.registry,
            policy=policy,
            include_staged_metrics=include_staged_metrics,
        )
        self.template_registry = template_registry or DEFAULT_TEMPLATE_REGISTRY
        self._cache_settings = cache_settings

    def compile(
        self,
        query: MetricQuery,
    ) -> tuple[CompiledMetricQuery, CacheMetadata | None]:
        """Validate and compile a structured metric query.

        Returns
        -------
        tuple[CompiledMetricQuery, CacheMetadata | None]
            The compiled query result, plus ``CacheMetadata`` when
            ``cache_settings`` was provided (HIT/MISS/DISABLED), or ``None``
            when no cache settings were supplied (legacy / no-cache mode).

        Cache behaviour
        ---------------
        When ``cache_settings`` is provided and caching is enabled:

        1. The composite cache key is built from ``MetricQuery`` inputs
           *before* any expensive compilation work.
        2. If a live cache entry is found (HIT), the cached
           ``CompiledMetricQuery`` is returned immediately — no SQL rendering.
        3. On a MISS the full compile runs and the result is stored in the
           cache before returning.
        4. Only successful compilations are cached; exceptions propagate as-is
           (no negative caching).

        When caching is disabled (``cache_settings.enabled=False`` or
        ``compiled_query_ttl_seconds <= 0``), compilation proceeds exactly
        as before and ``CacheMetadata(status=DISABLED)`` is returned.
        """
        # ------------------------------------------------------------------
        # 1. Determine cache configuration (pre-compile, cheap)
        # ------------------------------------------------------------------
        settings = self._cache_settings
        cache_enabled = (
            settings is not None
            and settings.enabled
            and settings.compiled_query_ttl_seconds > 0
        )

        if settings is not None and not cache_enabled:
            # Cache settings provided but disabled (enabled=False or ttl=0).
            result = self._compile_uncached(query)
            disabled_meta = CacheMetadata(
                layer=CacheLayer.COMPILED_QUERY,
                status=CacheStatus.DISABLED,
            )
            return result, disabled_meta

        if not cache_enabled:
            # No cache_settings at all — legacy path, no CacheMetadata returned.
            return self._compile_uncached(query), None

        # ------------------------------------------------------------------
        # 2. Build key from pre-compile inputs (BEFORE _render_sql)
        # ------------------------------------------------------------------
        assert settings is not None  # guaranteed by cache_enabled check above
        ttl = settings.compiled_query_ttl_seconds
        cache = get_compiled_query_cache()
        key = build_compiled_query_cache_key(
            query,
            dialect=self.dialect,
            registry_checksum=self.registry.checksum,
            include_staged_metrics=self.include_staged_metrics,
            compiler_checksum=COMPILER_SOURCE_CHECKSUM,
        )

        # ------------------------------------------------------------------
        # 3. Cache GET (HIT skips all compilation work)
        # ------------------------------------------------------------------
        cached = cache.get(key, ttl_seconds=ttl)
        if cached is not None:
            # Refresh the per-request metric_query_id so downstream
            # observability (query_engine.py, evals/runner.py) correlates
            # this execution under the CURRENT request's id — not the id of
            # the first request that populated the cache.
            #
            # ``cache.get()`` already returns a deep copy, so we update the
            # copy only; the stored cache entry retains its original id and
            # is never mutated here.  model_copy(update=...) is the safe path
            # for BaseContract (validate_assignment=True).
            refreshed_compiled_query = cached.compiled_query.model_copy(
                update={"metric_query_id": query.query_id}
            )
            refreshed_metadata = cached.metadata.model_copy(
                update={"metric_query_id": query.query_id}
            )
            cached = cached.model_copy(
                update={
                    "compiled_query": refreshed_compiled_query,
                    "metadata": refreshed_metadata,
                }
            )
            age = cache.age_seconds(key, ttl_seconds=ttl)
            hit_meta = CacheMetadata(
                layer=CacheLayer.COMPILED_QUERY,
                status=CacheStatus.HIT,
                cache_key_hash=key[0][:16],  # abbreviated metric_ids_hash; no SQL
                cache_age_seconds=int(age) if age is not None else None,
                ttl_seconds=ttl,
            )
            return cached, hit_meta

        # ------------------------------------------------------------------
        # 4. MISS — run the full compile, cache only on success
        # ------------------------------------------------------------------
        result = self._compile_uncached(query)
        cache.set(key, result)
        miss_meta = CacheMetadata(
            layer=CacheLayer.COMPILED_QUERY,
            status=CacheStatus.MISS,
            cache_key_hash=key[0][:16],
            ttl_seconds=ttl,
        )
        return result, miss_meta

    def _compile_uncached(self, query: MetricQuery) -> CompiledMetricQuery:
        """Run the full compile pipeline without any cache interaction.

        Raises ``MetricValidationError`` or ``MetricCompilationError`` on
        failure — never caches error results (the caller handles this).
        """
        try:
            validation = self.validator.validate(query)
        except MetricValidationError:
            raise

        specs = self._resolve_template_specs(validation.metrics)
        self._require_template_compatibility(validation.metrics, specs)

        sql, bind_parameters, (sort_key_column, sort_key_direction) = self._render_sql(
            validation, specs
        )
        self._require_read_only_sql(sql)
        sql_hash = _hash_text(sql)
        bind_parameter_hash = _hash_payload(bind_parameters)

        primary_spec = specs[0]
        compiled_query = CompiledQuery(
            metric_query_id=query.query_id,
            dialect=self.dialect,
            template_id=primary_spec.template_id,
            template_version=primary_spec.version,
            internal_sql=SecretStr(sql),
            bind_parameters=bind_parameters,
            sql_hash=sql_hash,
            registry_checksum=self.registry.checksum,
            bounded_result_shape={
                "dimensions": list(validation.dimensions),
                "metrics": [metric.id for metric in validation.metrics],
                "limit": query.limit,
            },
            read_only=True,
            sort_key_column=sort_key_column,
            sort_key_direction=sort_key_direction,
        )
        metadata = CompiledQueryMetadata(
            metric_query_id=query.query_id,
            dialect=self.dialect,
            template_id=primary_spec.template_id,
            template_version=primary_spec.version,
            sql_hash=sql_hash,
            bind_parameter_hash=bind_parameter_hash,
            registry_checksum=self.registry.checksum,
            compiler_checksum=COMPILER_SOURCE_CHECKSUM,
            read_only=True,
        )
        provenance = MetricProvenance(
            metric_ids=[metric.id for metric in validation.metrics],
            metric_versions={metric.id: metric.version for metric in validation.metrics},
            registry_checksum=self.registry.checksum,
            registry_version=self.registry.version,
            source_views=sorted(
                {
                    source_view
                    for metric, spec in zip(validation.metrics, specs, strict=True)
                    for source_view in (spec.source_views or (metric.source_view,))
                }
            ),
            template_ids=[spec.template_id for spec in specs],
            caveats=sorted({caveat for metric in validation.metrics for caveat in metric.caveats}),
        )
        return CompiledMetricQuery(
            compiled_query=compiled_query,
            metadata=metadata,
            metric_provenance=provenance,
        )

    def _resolve_template_specs(
        self,
        metrics: Sequence[MetricDefinition],
    ) -> tuple[TemplateSpec, ...]:
        specs: list[TemplateSpec] = []
        for metric in metrics:
            spec: TemplateSpec | None
            if metric.composition is not None:
                # Composed metrics have no DEFAULT_TEMPLATE_REGISTRY
                # entry — synthesize an approved spec from the semantic model +
                # composition. template_id/version come from the formula_template
                # stub so the provenance gate below stays satisfied.
                spec = self._synthesize_composed_spec(metric)
            else:
                spec = self.template_registry.get(metric.id)
            if spec is None:
                raise MetricCompilationError(
                    RedactedError(
                        kind=ErrorKind.COMPILATION,
                        message_redacted=f"No approved SQL template for metric {metric.id}.",
                    )
                )
            if (
                spec.template_id != metric.formula_template.template_id
                or spec.version != metric.formula_template.version
            ):
                raise MetricCompilationError(
                    RedactedError(
                        kind=ErrorKind.COMPILATION,
                        message_redacted=(
                            f"SQL template provenance mismatch for metric {metric.id}."
                        ),
                    )
                )
            # The metric's `window` (validated by
            # `MetricDefinition._validate_window`, coupled 1:1 with its
            # `recent_n_periods` filter) is the source of truth for whether a
            # metric is windowed -- not the template path it happened to
            # resolve through. `_synthesize_composed_spec` already carries it,
            # but a template-registry entry (the non-composed path) is a
            # static spec with `window=None`; propagate it here too so a
            # future non-composed windowed metric doesn't silently compile
            # without its DENSE_RANK wrap.
            if metric.window is not None and spec.window is None:
                spec = replace(spec, window=metric.window)
            specs.append(spec)
        return tuple(specs)

    def _synthesize_composed_spec(self, metric: MetricDefinition) -> TemplateSpec:
        """Synthesize a ``TemplateSpec`` from a metric's composition.

        Composed metrics carry no ``DEFAULT_TEMPLATE_REGISTRY`` entry; their
        executable fragment is derived from the referenced ``SemanticModel`` and
        ``MetricComposition``. Each measure's DECLARED aggregation is written
        LITERALLY into ``value_expression`` (``SUM(expr)`` / ``COUNT(*)`` /
        ``COUNT(DISTINCT expr)``) and also recorded per sample / min-filter column
        in ``column_aggregations`` so the generalized sample-column and HAVING
        paths emit the right aggregate. ``template_id`` / ``version`` are read from
        the metric's ``formula_template`` stub so the provenance-equality gate in
        ``_resolve_template_specs`` passes.

        The registry gates composition validity at load; this method re-validates
        model resolution, measure membership, and additivity as defense-in-depth,
        and (for derived metrics) enforces parenthesis NESTING + operator ARITY —
        the grammar gap deliberately deferred to this layer, where the expression
        first becomes SQL.
        """
        composition = metric.composition
        assert composition is not None  # caller guards; narrows for mypy
        try:
            model = self.registry.get_semantic_model(composition.semantic_model)
        except SemanticRegistryError as error:
            raise MetricCompilationError(error.error) from error

        measures_by_id = {measure.id: measure for measure in model.measures}

        # source_columns: every measure id -> physical expr first (so sample
        # columns and multi-metric shared rendering resolve), then dimension
        # name -> physical column (dimensions win on any name collision).
        source_columns: dict[str, str] = {
            measure.id: measure.expr for measure in model.measures
        }
        source_columns.update(model.dimensions)

        source_sql_by_dialect: dict[QueryDialect, str] | None = None
        if model.source_sql_by_dialect is not None:
            source_sql_by_dialect = {
                QueryDialect(dialect): body
                for dialect, body in model.source_sql_by_dialect.items()
            }

        if composition.metric_type == "dispersion":
            # Dispersion SKIPS both _compose_value_expression and
            # _compose_sample_and_minimum_filters entirely -- there is no
            # single-level value_expression or min_<measure_id> sample column
            # for a two-level dispersion query; _render_dispersion_sql renders
            # it from scratch. Early-return here so this method never even
            # calls _compose_value_expression's dispatch table (which has no
            # "dispersion" entry -- see _synthesize_dispersion_spec's docstring).
            return self._synthesize_dispersion_spec(
                metric, composition, measures_by_id, source_columns, source_sql_by_dialect
            )

        value_expression = self._compose_value_expression(metric, composition, measures_by_id)
        sample_columns, minimum_filter_columns, column_aggregations = (
            self._compose_sample_and_minimum_filters(metric, measures_by_id)
        )

        return TemplateSpec(
            metric_id=metric.id,
            template_id=metric.formula_template.template_id,
            version=metric.formula_template.version,
            value_expression=value_expression,
            sample_columns=sample_columns,
            minimum_filter_columns=minimum_filter_columns,
            source_columns=source_columns,
            source_sql=None,
            source_sql_by_dialect=source_sql_by_dialect,
            source_views=None,
            column_aggregations=column_aggregations,
            # Carry the metric's window spec (if any) through to the
            # compiled TemplateSpec so _render_source / _window_rank_conditions
            # can render the DENSE_RANK wrap + rank-column filter.
            window=metric.window,
        )

    def _synthesize_dispersion_spec(
        self,
        metric: MetricDefinition,
        composition: MetricComposition,
        measures_by_id: Mapping[str, Measure],
        source_columns: Mapping[str, str],
        source_sql_by_dialect: Mapping[QueryDialect, str] | None,
    ) -> TemplateSpec:
        """Synthesize a dispersion ``TemplateSpec``.

        Deliberately does NOT call ``_compose_value_expression`` (it has no
        ``"dispersion"`` entry in ``_COMPOSITION_VALUE_RENDERERS`` -- reaching it
        with a dispersion composition would raise via ``_raise_composition``,
        but that path is UNREACHABLE from here because we never call it) nor
        ``_compose_sample_and_minimum_filters`` (there is no ``min_<measure_id>``
        sample-column routing for a two-level dispersion query). The returned
        spec's ``value_expression`` is a non-renderable sentinel string --
        defense-in-depth only; the REAL backstop against ever flat-rendering a
        dispersion spec is the positive per-spec guard in ``_render_sql``.
        """
        if metric.window is not None:
            # The ordered-window and dispersion
            # primitives are not composable: _render_dispersion_sql never
            # consults `spec.window`, so a metric declaring BOTH would silently
            # drop its DENSE_RANK wrap. Reject explicitly rather than letting
            # that happen quietly.
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted=(
                        f"Metric {metric.id} cannot combine a dispersion composition with an "
                        "ordered window in the same metric."
                    ),
                )
            )
        dispersion: DispersionInner | None = composition.dispersion
        assert dispersion is not None  # registry gate guarantees this
        measure = self._resolve_composed_measure(metric.id, measures_by_id, dispersion.measure)
        return TemplateSpec(
            metric_id=metric.id,
            template_id=metric.formula_template.template_id,
            version=metric.formula_template.version,
            value_expression=_DISPERSION_UNRENDERABLE_SENTINEL,
            sample_columns=(),
            minimum_filter_columns={},
            source_columns=source_columns,
            source_sql=None,
            source_sql_by_dialect=source_sql_by_dialect,
            source_views=None,
            column_aggregations=None,
            window=metric.window,
            dispersion=_DispersionSpec(
                inner_aggregation=measure.agg,
                inner_column=measure.expr,
                period_dimension=dispersion.period_grain,
                dispersion_fn=dispersion.dispersion_fn,
            ),
        )

    def _compose_value_expression(
        self,
        metric: MetricDefinition,
        composition: MetricComposition,
        measures_by_id: Mapping[str, Measure],
    ) -> str:
        """Dispatch composed-value rendering by ``composition.metric_type``.

        Each composition type owns a renderer registered in
        ``_COMPOSITION_VALUE_RENDERERS`` under the shared
        ``(metric, composition, measures_by_id) -> str`` signature, so a NEW
        composition type is additive: implement one renderer and add one registry
        entry — no edit to the existing simple / ratio / derived renderers (the
        ``if metric_type == ...`` branch chain this replaced required exactly such
        an edit). An unregistered ``metric_type`` — unreachable while the registry
        pins ``MetricComposition.metric_type`` to a closed ``Literal``, guarded here
        as defense-in-depth — raises a clear composition error rather than silently
        rendering nothing.
        """
        renderer = self._COMPOSITION_VALUE_RENDERERS.get(composition.metric_type)
        if renderer is None:
            _raise_composition(
                metric.id,
                f"has an unsupported metric_type '{composition.metric_type}'",
            )
        return renderer(self, metric, composition, measures_by_id)

    def _render_simple_composition(
        self,
        metric: MetricDefinition,
        composition: MetricComposition,
        measures_by_id: Mapping[str, Measure],
    ) -> str:
        measure = self._resolve_composed_measure(
            metric.id, measures_by_id, composition.measure
        )
        return _measure_value_fragment(measure)

    def _render_ratio_composition(
        self,
        metric: MetricDefinition,
        composition: MetricComposition,
        measures_by_id: Mapping[str, Measure],
    ) -> str:
        numerator = self._resolve_composed_measure(
            metric.id, measures_by_id, composition.numerator
        )
        denominator = self._resolve_composed_measure(
            metric.id, measures_by_id, composition.denominator
        )
        return (
            f"CAST({_measure_value_fragment(numerator)} AS DOUBLE) / "
            f"NULLIF({_measure_value_fragment(denominator)}, 0)"
        )

    def _render_derived_composition(
        self,
        metric: MetricDefinition,
        composition: MetricComposition,
        measures_by_id: Mapping[str, Measure],
    ) -> str:
        expression = composition.expression
        if expression is None:  # defensive; the registry gate guarantees non-None
            _raise_composition(metric.id, "derived composition is missing its expression")
        _validate_derived_expression(metric.id, expression)
        return self._render_derived_value_expression(metric, expression, measures_by_id)

    # Strategy dispatch table for composed value-expression rendering, keyed by
    # ``MetricComposition.metric_type``. Each renderer shares the
    # ``(metric, composition, measures_by_id) -> str`` signature; registering a new
    # composition type here (plus its renderer above) needs NO edit to the existing
    # entries. Values are the unbound renderer functions — ``_compose_value_expression``
    # passes ``self`` explicitly.
    _COMPOSITION_VALUE_RENDERERS: ClassVar[dict[str, _CompositionRenderer]] = {
        "simple": _render_simple_composition,
        "ratio": _render_ratio_composition,
        "derived": _render_derived_composition,
    }

    def _render_derived_value_expression(
        self,
        metric: MetricDefinition,
        expression: str,
        measures_by_id: Mapping[str, Measure],
    ) -> str:
        """Rewrite a validated derived expression's measure ids to agg-wrapped
        physical placeholders, preserving the author's spacing/parentheses.

        Each agg-substituted measure fragment is wrapped in ``CAST(... AS DOUBLE)``
        so derived ARITHMETIC is float-safe on every engine.  Without this a
        derived DIVISION of two integer measures (e.g. KDA
        ``(kills + assists) / NULLIF(deaths, 0)``) would truncate on engines whose
        ``/`` is integer division for BIGINT/BIGINT (Trino) while returning a float
        on DuckDB -- a DuckDB<->Trino parity breach.  Casting BOTH operands to
        DOUBLE makes the division float on both, mirroring the DOUBLE-safety the
        ``ratio`` path already has (``CAST(<num> AS DOUBLE) / NULLIF(<den>, 0)``).
        Integer literals (``0`` in ``NULLIF(deaths, 0)``, the ``2`` in
        ``kills * 2``) are NOT identifiers, so the regex leaves them uncast, which
        is correct -- only the aggregated measure fragments are promoted.
        """

        def _replace(match: re.Match[str]) -> str:
            identifier = match.group(0)
            if identifier.lower() in _WHITELISTED_DERIVED_FUNCTIONS:
                return identifier
            measure = self._resolve_composed_measure(metric.id, measures_by_id, identifier)
            return f"CAST({_measure_value_fragment(measure)} AS DOUBLE)"

        return _DERIVED_IDENTIFIER_RE.sub(_replace, expression)

    def _compose_sample_and_minimum_filters(
        self,
        metric: MetricDefinition,
        measures_by_id: Mapping[str, Measure],
    ) -> tuple[tuple[str, ...], dict[str, str], dict[str, str]]:
        """Route ``min_<measure_id>`` guards to sample columns + HAVING metadata.

        A composed metric advertises minimum-sample guards as ``min_<measure_id>``
        filter fields (in ``allowed_filters`` and/or ``default_filters``). Each maps
        to the model measure ``<measure_id>``: that measure becomes a sample column
        (emitted as ``<agg>(...) AS "<measure_id>"``) and the HAVING target, carrying
        its declared aggregation so a round ``COUNT(*)`` guard renders correctly
        rather than as an unconditional ``SUM``.
        """
        minimum_fields: set[str] = set()
        for filter_field in metric.allowed_filters:
            if filter_field.startswith(MINIMUM_SAMPLE_FIELD_PREFIX):
                minimum_fields.add(filter_field)
        for raw_filter in metric.default_filters:
            match = _DEFAULT_FILTER_RE.match(raw_filter)
            if match is not None:
                field = match.group("field") or ""
                if field.startswith(MINIMUM_SAMPLE_FIELD_PREFIX):
                    minimum_fields.add(field)

        sample_columns: list[str] = []
        minimum_filter_columns: dict[str, str] = {}
        column_aggregations: dict[str, str] = {}
        for field in sorted(minimum_fields):
            measure_id = field[len(MINIMUM_SAMPLE_FIELD_PREFIX) :]
            measure = self._resolve_composed_measure(metric.id, measures_by_id, measure_id)
            minimum_filter_columns[field] = measure.id
            column_aggregations[measure.id] = measure.agg
            if measure.id not in sample_columns:
                sample_columns.append(measure.id)
        return tuple(sample_columns), minimum_filter_columns, column_aggregations

    def _resolve_composed_measure(
        self,
        metric_id: str,
        measures_by_id: Mapping[str, Measure],
        measure_ref: str | None,
    ) -> Measure:
        if measure_ref is None:  # defensive; the composition gate guarantees presence
            _raise_composition(metric_id, "is missing a required measure reference")
        measure = measures_by_id.get(measure_ref)
        if measure is None:
            _raise_composition(
                metric_id, f"references measure '{measure_ref}' outside its semantic model"
            )
        if not measure.additive:
            _raise_composition(metric_id, f"references non-additive measure '{measure_ref}'")
        return measure

    def _require_template_compatibility(
        self,
        metrics: Sequence[MetricDefinition],
        specs: Sequence[TemplateSpec],
    ) -> None:
        if len(metrics) < 2:
            return
        source_views = {metric.source_view for metric in metrics}
        grains = {metric.grain for metric in metrics}
        source_sql = {spec.source_sql for spec in specs}
        if len(source_views) != 1 or len(grains) != 1 or len(source_sql) != 1:
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted=(
                        "Multi-metric compilation requires shared source mapping and grain."
                    ),
                )
            )
        template_ids = {spec.template_id for spec in specs}
        if len(template_ids) != len(specs):
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted="Duplicate templates cannot be compiled together.",
                )
            )
        # A windowed spec's DENSE_RANK wrap is a property of the
        # shared source (it changes what "FROM <source_view>" resolves to for
        # the whole query), so every windowed metric combined together must
        # declare the SAME window -- never a mix of distinct windows, and
        # never a window silently ignored because it isn't specs[0].
        windows = [spec.window for spec in specs if spec.window is not None]
        if windows and any(window != windows[0] for window in windows[1:]):
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted=(
                        "Multi-metric compilation requires a single shared window spec."
                    ),
                )
            )

    def _render_sql(
        self,
        validation: MetricQueryValidationResult,
        specs: Sequence[TemplateSpec],
    ) -> tuple[str, dict[str, JsonValue], tuple[str, Literal["ASC", "DESC"]]]:
        # Structural dispatch: a dispersion spec is intrinsically
        # two-level and cannot be rendered by the flat single-level machinery
        # below (there is no single value_expression -- see TemplateSpec.dispersion
        # docstring). Dispatch BEFORE any flat-rendering work begins.
        if any(spec.dispersion is not None for spec in specs):
            return self._render_dispersion_sql(validation, specs)
        return self._render_flat_sql(validation, specs)

    def _render_flat_sql(
        self,
        validation: MetricQueryValidationResult,
        specs: Sequence[TemplateSpec],
    ) -> tuple[str, dict[str, JsonValue], tuple[str, Literal["ASC", "DESC"]]]:
        """The flat single-level rendering path (every non-dispersion metric).

        Split out from ``_render_sql`` so the positive per-spec dispersion guard
        below is directly callable/testable in isolation from the dispatch that
        makes it unreachable on the real path.
        """
        bind_builder = _BindBuilder()
        metric = validation.metrics[0]
        metric_spec = specs[0]
        query = validation.query
        # `_require_template_compatibility` guarantees every spec's
        # window is either None or the same shared WindowSpec, so any spec
        # carrying it identifies the windowed source -- resolve it explicitly
        # rather than assuming the windowed metric is always specs[0].
        window_spec = next((spec for spec in specs if spec.window is not None), metric_spec)

        select_expressions = []
        for dimension in validation.dimensions:
            quoted_dimension = _quote_identifier(dimension, self.dialect)
            source_dimension = self._render_source_column(dimension, metric_spec)
            select_expressions.append(f"  {source_dimension} AS {quoted_dimension}")
        for spec in specs:
            # POSITIVE per-spec guard -- THE backstop against ever
            # flat-rendering a dispersion spec. The dispatch above already
            # routes every dispersion query away from this loop; this raise is
            # unreachable on the correct path and exists purely so a future
            # refactor that bypassed/removed that dispatch fails LOUD here
            # instead of silently rendering `spec.value_expression`'s
            # non-renderable sentinel into the SELECT list.
            if spec.dispersion is not None:
                raise MetricCompilationError(
                    RedactedError(
                        kind=ErrorKind.COMPILATION,
                        message_redacted=(
                            f"Dispersion metric {spec.metric_id} cannot be rendered by the "
                            "flat single-level compiler path."
                        ),
                    )
                )
            alias = _quote_identifier(_metric_alias(spec), self.dialect)
            select_expressions.append(f"  {self._render_metric_expression(spec)} AS {alias}")
        column_aggregations = _merge_column_aggregations(specs)
        sample_columns = _dedupe(
            column for spec in specs for column in spec.sample_columns
        )
        for column in sample_columns:
            quoted_column = _quote_identifier(column, self.dialect)
            source_column = self._render_source_column(column, metric_spec)
            aggregate = _aggregate_sql(column_aggregations.get(column, "sum"), source_column)
            select_expressions.append(f"  {aggregate} AS {quoted_column}")

        where_conditions: list[str] = []
        having_conditions: list[str] = []
        if query.time_window is not None and query.time_window.start is not None:
            where_conditions.append(
                self._render_scalar_condition(
                    "date",
                    FilterOperator.GTE,
                    query.time_window.start,
                    bind_builder,
                    metric_spec,
                )
            )
        if query.time_window is not None and query.time_window.end is not None:
            where_conditions.append(
                self._render_scalar_condition(
                    "date",
                    FilterOperator.LTE,
                    query.time_window.end,
                    bind_builder,
                    metric_spec,
                )
            )

        all_filters = [*query.filters, *self._default_filters(validation.metrics)]
        minimum_filter_columns = _merge_minimum_filter_columns(specs)
        for metric_filter in all_filters:
            if metric_filter.field in minimum_filter_columns:
                aggregate_column = minimum_filter_columns[metric_filter.field]
                having_conditions.append(
                    self._render_aggregate_condition(
                        aggregate_column,
                        column_aggregations.get(aggregate_column, "sum"),
                        metric_filter.operator,
                        metric_filter.value,
                        bind_builder,
                        metric_spec,
                    )
                )
            elif metric_filter.field in WINDOW_FILTER_FIELDS:
                where_conditions.append(
                    self._window_rank_conditions(metric_filter, bind_builder, window_spec)
                )
            else:
                where_conditions.append(
                    self._render_scalar_condition(
                        metric_filter.field,
                        metric_filter.operator,
                        metric_filter.value,
                        bind_builder,
                        metric_spec,
                    )
                )

        group_by = [
            self._render_source_column(dimension, metric_spec)
            for dimension in validation.dimensions
        ]
        order_by_items = self._order_by_items(validation, specs)
        order_by = self._render_order_by(order_by_items)

        sql_lines = [
            "SELECT",
            ",\n".join(select_expressions),
            f"FROM {self._render_source(metric.source_view, window_spec, query, bind_builder)}",
        ]
        if where_conditions:
            sql_lines.append("WHERE " + "\n  AND ".join(where_conditions))
        if group_by:
            sql_lines.append("GROUP BY " + ", ".join(group_by))
        if having_conditions:
            sql_lines.append("HAVING " + "\n  AND ".join(having_conditions))
        sql_lines.append("ORDER BY " + order_by)
        sql_lines.append(f"LIMIT {query.limit}")
        sort_key = self._limit_governing_sort_key(order_by_items)
        return "\n".join(sql_lines), bind_builder.parameters, sort_key

    def _render_dispersion_sql(
        self,
        validation: MetricQueryValidationResult,
        specs: Sequence[TemplateSpec],
    ) -> tuple[str, dict[str, JsonValue], tuple[str, Literal["ASC", "DESC"]]]:
        """Two-level dispersion rendering.

        An INNER subquery aggregates ONE measure PER PERIOD (grouped by the
        outer dimensions plus the dispersion's ``period_grain`` dimension);
        the OUTER query then measures the SPREAD of that per-period value
        ACROSS periods (STDDEV/CV/IQR), grouped by the outer dimensions only,
        and re-emits its own ``COUNT(*) AS n_periods`` -- the count of periods
        folded into each outer group. A ``min_periods`` default filter (there
        is deliberately NO ``min_<measure_id>`` sample-column routing here --
        see ``_DISPERSION_MIN_PERIODS_FIELD``) is rendered against that outer
        ``n_periods`` count via ``_render_aggregate_condition`` (the SAME
        aggregate-HAVING helper the flat path uses for min_<measure> guards),
        so a group with fewer periods than the guard requires -- notably the
        single-period case, where ``STDDEV_SAMP`` is mathematically undefined
        (division by ``n - 1 = 0``) -- is dropped before it ever reaches the
        caller. Every other filter (dimension equality, the outer date-window
        bounds) narrows PERIOD ROWS and is rendered into the INNER WHERE.

        Bypasses the flat single-level SELECT/WHERE/GROUP BY/HAVING assembly
        in ``_render_sql`` entirely -- a dispersion metric is an aggregate OF
        an aggregate, not a per-row aggregate, so it has no single shared
        shape with the rest of the compiler's metrics.
        """
        if len(specs) != 1:
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted=(
                        "Dispersion metrics cannot be combined with other metrics in one query."
                    ),
                )
            )
        bind_builder = _BindBuilder()
        metric = validation.metrics[0]
        spec = specs[0]
        dispersion = spec.dispersion
        assert dispersion is not None  # caller (_render_sql dispatch) guarantees this
        query = validation.query

        period_column = _quote_identifier(_DISPERSION_PERIOD_ALIAS, self.dialect)
        value_column = _quote_identifier(_DISPERSION_VALUE_ALIAS, self.dialect)

        inner_select = [
            f"  {self._render_source_column(dimension, spec)} AS "
            f"{_quote_identifier(dimension, self.dialect)}"
            for dimension in validation.dimensions
        ]
        period_source = self._render_source_column(dispersion.period_dimension, spec)
        inner_select.append(f"  {period_source} AS {period_column}")
        inner_aggregate = _aggregate_sql(
            dispersion.inner_aggregation,
            self._render_source_column(dispersion.inner_column, spec),
        )
        inner_select.append(f"  {inner_aggregate} AS {value_column}")

        inner_where: list[str] = []
        if query.time_window is not None and query.time_window.start is not None:
            inner_where.append(
                self._render_scalar_condition(
                    "date", FilterOperator.GTE, query.time_window.start, bind_builder, spec
                )
            )
        if query.time_window is not None and query.time_window.end is not None:
            inner_where.append(
                self._render_scalar_condition(
                    "date", FilterOperator.LTE, query.time_window.end, bind_builder, spec
                )
            )

        all_filters = [*query.filters, *self._default_filters(validation.metrics)]
        outer_having: list[str] = []
        for metric_filter in all_filters:
            if metric_filter.field == _DISPERSION_MIN_PERIODS_FIELD:
                outer_having.append(
                    self._render_aggregate_condition(
                        _DISPERSION_N_PERIODS_COLUMN,
                        "count",
                        metric_filter.operator,
                        metric_filter.value,
                        bind_builder,
                        spec,
                    )
                )
            else:
                inner_where.append(
                    self._render_scalar_condition(
                        metric_filter.field,
                        metric_filter.operator,
                        metric_filter.value,
                        bind_builder,
                        spec,
                    )
                )

        inner_group_by = [
            self._render_source_column(dimension, spec) for dimension in validation.dimensions
        ]
        inner_group_by.append(period_source)

        inner_lines = [
            "SELECT",
            ",\n".join(inner_select),
            f"FROM {self._render_source(metric.source_view, spec, query, bind_builder)}",
        ]
        if inner_where:
            inner_lines.append("WHERE " + "\n  AND ".join(inner_where))
        inner_lines.append("GROUP BY " + ", ".join(inner_group_by))
        inner_sql = "\n".join(inner_lines)

        outer_select = [
            f"  {_quote_identifier(dimension, self.dialect)}" for dimension in validation.dimensions
        ]
        metric_alias = _quote_identifier(_metric_alias(spec), self.dialect)
        dispersion_expr = self._render_dispersion_fn(dispersion.dispersion_fn, value_column)
        outer_select.append(f"  {dispersion_expr} AS {metric_alias}")
        n_periods_alias = _quote_identifier(_DISPERSION_N_PERIODS_COLUMN, self.dialect)
        outer_select.append(f"  COUNT(*) AS {n_periods_alias}")

        outer_group_by = [
            _quote_identifier(dimension, self.dialect) for dimension in validation.dimensions
        ]
        periods_alias = _quote_identifier("periods", self.dialect)
        order_by_items = self._order_by_items(validation, specs)
        order_by = self._render_order_by(order_by_items)

        sql_lines = [
            "SELECT",
            ",\n".join(outer_select),
            f"FROM (\n{inner_sql}\n) AS {periods_alias}",
        ]
        if outer_group_by:
            sql_lines.append("GROUP BY " + ", ".join(outer_group_by))
        if outer_having:
            sql_lines.append("HAVING " + "\n  AND ".join(outer_having))
        sql_lines.append("ORDER BY " + order_by)
        sql_lines.append(f"LIMIT {query.limit}")
        sort_key = self._limit_governing_sort_key(order_by_items)
        return "\n".join(sql_lines), bind_builder.parameters, sort_key

    def _render_dispersion_fn(self, dispersion_fn: str, column: str) -> str:
        """Render the OUTER spread function over the per-period value.

        Closed, fail-closed dispatch mirroring ``_aggregate_sql``: any
        ``dispersion_fn`` outside this set raises rather than silently falling
        through. ``column`` is already a quoted identifier (the inner
        subquery's per-period value alias).
        """
        if dispersion_fn == "stddev_samp":
            return f"STDDEV_SAMP({column})"
        if dispersion_fn == "stddev_pop":
            return f"STDDEV_POP({column})"
        if dispersion_fn == "coefficient_of_variation":
            return f"STDDEV_SAMP({column}) / NULLIF(AVG({column}), 0)"
        if dispersion_fn == "iqr":
            return (
                f"PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY {column}) - "
                f"PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {column})"
            )
        raise MetricCompilationError(
            RedactedError(
                kind=ErrorKind.COMPILATION,
                message_redacted=f"Unsupported dispersion function: {dispersion_fn}.",
            )
        )

    def _render_metric_expression(self, spec: TemplateSpec) -> str:
        return _COLUMN_PLACEHOLDER_RE.sub(
            lambda match: self._render_source_column(match.group(1), spec),
            spec.value_expression,
        )

    def _render_scalar_condition(
        self,
        field: str,
        operator: FilterOperator,
        value: JsonValue | date,
        bind_builder: _BindBuilder,
        spec: TemplateSpec,
    ) -> str:
        identifier = self._render_source_column(field, spec)
        cast_bind_as = "DATE" if field == "date" else None
        return _render_condition(
            identifier,
            operator,
            value,
            bind_builder,
            cast_bind_as=cast_bind_as,
        )

    def _render_aggregate_condition(
        self,
        column: str,
        aggregation: str,
        operator: FilterOperator,
        value: JsonValue,
        bind_builder: _BindBuilder,
        spec: TemplateSpec,
    ) -> str:
        expression = _aggregate_sql(aggregation, self._render_source_column(column, spec))
        return _render_condition(expression, operator, value, bind_builder)

    def _render_source_column(self, column: str, spec: TemplateSpec) -> str:
        mapped = (spec.source_columns or {}).get(column, column)
        if _SQL_IDENTIFIER_RE.fullmatch(mapped):
            return _quote_identifier(mapped, self.dialect)
        return mapped

    def _render_source(
        self,
        source_view: str,
        spec: TemplateSpec,
        query: MetricQuery,
        bind_builder: _BindBuilder,
    ) -> str:
        source_sql = spec.source_sql_for_dialect(self.dialect)
        if source_sql is None:
            base = _quote_qualified_name(source_view, self.dialect)
        else:
            base = f"(\n{source_sql.strip()}\n)"
        source_alias = _quote_identifier("source", self.dialect)
        if spec.window is None:
            if source_sql is None:
                return base
            return f"{base} AS {source_alias}"
        return self._render_windowed_source(base, spec, query, bind_builder, source_alias)

    def _render_windowed_source(
        self,
        base: str,
        spec: TemplateSpec,
        query: MetricQuery,
        bind_builder: _BindBuilder,
        source_alias: str,
    ) -> str:
        """Wrap `base` in a DENSE_RANK subquery keyed by
        `spec.window.partition_by` / `order_by`, so a `recent_n_periods` filter
        can later test the outer query against the resulting rank column
        (`_window_rank_conditions`).

        AS-OF / LEAKAGE GUARD: when the query carries a bounded
        `time_window.end`, that bound is pushed into THIS subquery's WHERE --
        ahead of the DENSE_RANK computation -- so a row dated after the query's
        as-of end can never occupy a rank slot and shift which HISTORICAL rows
        count among the most-recent N. Without this, DENSE_RANK would rank over
        the full unbounded source and a future row could silently displace a
        legitimate historical one from the last-N window even though the future
        row itself is excluded from the final output by the ordinary outer
        `date` WHERE condition.

        The inner SELECT quotes an alias-qualified star (`SELECT "source".*`)
        rather than a bare `SELECT *` -- `_require_read_only_sql` forbids the
        literal substring "select *" as an unbounded-column guard, and an
        alias-qualified star over a fully governed, column-known view does not
        trip that guard while remaining exactly as safe (every column comes
        from the approved source_view/source_sql).
        """
        window = spec.window
        assert window is not None  # caller guards
        as_of_condition = ""
        if query.time_window is not None and query.time_window.end is not None:
            date_column = self._render_source_column("date", spec)
            as_of_bind = _bind_expression(
                bind_builder, query.time_window.end, cast_bind_as="DATE"
            )
            as_of_condition = f" WHERE {date_column} <= {as_of_bind}"
        partition_cols = ", ".join(
            self._render_source_column(dimension, spec) for dimension in window.partition_by
        )
        order_cols = ", ".join(
            f"{self._render_source_column(dimension, spec)} {_window_sql_direction(window)}"
            for dimension in window.order_by
        )
        rank_column = _quote_identifier(_WINDOW_RANK_COLUMN, self.dialect)
        return (
            f"(\n"
            f"  SELECT {source_alias}.*, DENSE_RANK() OVER ("
            f"PARTITION BY {partition_cols} ORDER BY {order_cols}"
            f") AS {rank_column}\n"
            f"  FROM {base} AS {source_alias}{as_of_condition}\n"
            f") AS {source_alias}"
        )

    def _window_rank_conditions(
        self,
        metric_filter: MetricFilter,
        bind_builder: _BindBuilder,
        spec: TemplateSpec,
    ) -> str:
        """Route a `recent_n_periods` filter to the rank column the
        windowed `_render_source` wrap emits, instead of a normal scalar
        condition (there is no physical `recent_n_periods` column)."""
        if spec.window is None:
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted=(
                        f"Window filter {metric_filter.field} requires a windowed template."
                    ),
                )
            )
        rank_column = _quote_identifier(_WINDOW_RANK_COLUMN, self.dialect)
        return _render_condition(
            rank_column, metric_filter.operator, metric_filter.value, bind_builder
        )

    def _order_by_items(
        self,
        validation: MetricQueryValidationResult,
        specs: Sequence[TemplateSpec],
    ) -> list[tuple[str, Literal["ASC", "DESC"]]]:
        """The statement-level ORDER BY as STRUCTURED (unquoted
        column, direction) pairs, in priority order.

        This is the single source of truth both ``_render_order_by`` (SQL
        text) and ``_limit_governing_sort_key`` (the CompiledQuery contract
        field) derive from -- neither the rendered SQL string nor a
        downstream consumer ever needs to re-parse it back out of text.

        RETIRED invariant: the earlier harness regex
        (``_extract_order_by``) additionally fail-loud'ed if it detected what
        LOOKED LIKE more than one statement-level ``ORDER BY`` occurrence in
        the rendered SQL TEXT -- a defense against that separate, later text
        re-parse desynchronizing from what the compiler actually rendered
        (exactly this desync was the bug). That invariant has no
        successor here and needs none: ``_render_order_by`` and
        ``_limit_governing_sort_key`` both consume THIS SAME list within one
        render call, so the rendered SQL and the structural sort key cannot
        diverge by construction -- there is no second extraction pass left
        for a text/structure mismatch to occur in.
        """
        if not validation.query.sort:
            return [(_metric_alias(specs[0]), "DESC")]
        metric_aliases = {
            metric.id: _metric_alias(spec)
            for metric, spec in zip(validation.metrics, specs, strict=True)
        }
        metric_aliases.update({spec.template_id: _metric_alias(spec) for spec in specs})
        metric_aliases["metric_value"] = _metric_alias(specs[0])
        metric_aliases["value"] = _metric_alias(specs[0])
        items: list[tuple[str, Literal["ASC", "DESC"]]] = []
        for sort in validation.query.sort:
            field = metric_aliases.get(sort.field, sort.field)
            direction: Literal["ASC", "DESC"] = (
                "ASC" if sort.direction is SortDirection.ASC else "DESC"
            )
            items.append((field, direction))
        return items

    def _render_order_by(
        self, order_by_items: Sequence[tuple[str, Literal["ASC", "DESC"]]]
    ) -> str:
        return ", ".join(
            f"{_quote_identifier(field, self.dialect)} {direction}"
            for field, direction in order_by_items
        )

    def _limit_governing_sort_key(
        self, order_by_items: Sequence[tuple[str, Literal["ASC", "DESC"]]]
    ) -> tuple[str, Literal["ASC", "DESC"]]:
        """The (column, direction) pair that governs the LIMIT
        truncation boundary for this statement -- the LEADING sort key.

        A multi-column ``ORDER BY`` (``MetricQuery.sort`` legitimately allows
        up to ``MAX_SORT_COUNT``, e.g. "top 25 players by X, ties broken by
        team") is NOT ambiguous here: SQL evaluates ``ORDER BY`` left to
        right, so the leading column alone determines which rows are tied at
        the Nth position -- the trailing columns only order WITHIN that tie,
        they never change which rows fall on which side of the truncation
        boundary. Keying a tie-stable comparator (e.g. the DuckDB/Trino
        governed parity harness) on the leading column is therefore a
        conservative approximation: for ``ORDER BY a DESC, b ASC``, rows
        where ``a == a_N`` form a superset of the genuinely arbitrary set
        (``a == a_N AND b == b_N``). ``_stable_tokens`` collapses this
        superset into a ``(value, count)`` pair, discarding per-row identity.
        Sound and safe but conservative. Latent consequence: if a
        multi-sort workload were added to ``METRIC_WORKLOAD_SPECS``,
        DuckDB-vs-Trino row-membership differences within the ``a == a_N``
        band would be masked. Currently not live.

        Reserve the LOUD FAIL (``MetricCompilationError``)
        for the genuinely underivable case -- an EMPTY ``order_by_items`` --
        which ``_order_by_items`` never actually produces today (it always
        falls back to the metric-value column when ``query.sort`` is empty),
        so this raise is unreached defense-in-depth, not a live guard. Do
        NOT raise merely because there is more than one sort column: that
        would reject an in-contract, planner-reachable multi-sort query
        (``MetricQueryIntent.sort`` advertises up to 5 items) for no
        emitted-SQL reason -- the statement still renders one perfectly
        well-defined statement-level ``ORDER BY`` clause either way.
        """
        if not order_by_items:
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted=(
                        "Cannot name a LIMIT-governing sort key: the statement-level "
                        "ORDER BY is empty."
                    ),
                )
            )
        return order_by_items[0]

    def _default_filters(self, metrics: Sequence[MetricDefinition]) -> tuple[MetricFilter, ...]:
        parsed: list[MetricFilter] = []
        for raw_filter in _dedupe(raw for metric in metrics for raw in metric.default_filters):
            parsed.append(_parse_default_filter(raw_filter))
        return tuple(parsed)

    def _require_read_only_sql(self, sql: str) -> None:
        normalized = sql.lstrip().lower()
        if not normalized.startswith("select"):
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted="Compiled SQL must be a read-only SELECT statement.",
                )
            )
        forbidden = re.compile(
            r"\b(insert|update|delete|drop|alter|create|truncate|merge|grant|revoke)\b|;",
            re.IGNORECASE,
        )
        if "select *" in normalized or forbidden.search(sql):
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted="Compiled SQL contains a disallowed construct.",
                )
            )


# Type alias for composition renderer callables: unbound methods that render a
# composed metric value expression to SQL. Each renderer receives the compiler
# instance, metric definition, composition spec, and available measures.
_CompositionRenderer = Callable[
    [MetricSqlCompiler, MetricDefinition, MetricComposition, Mapping[str, Measure]],
    str,
]


class _BindBuilder:
    def __init__(self) -> None:
        self._index = 0
        self.parameters: dict[str, JsonValue] = {}

    def add(self, value: JsonValue | date) -> str:
        self._index += 1
        name = f"p{self._index:03d}"
        self.parameters[name] = _json_value(value)
        return f":{name}"


def compile_metric_query(
    query: MetricQuery,
    *,
    dialect: QueryDialect = QueryDialect.TRINO,
    registry: SemanticMetricRegistry | None = None,
    policy: MetricValidationPolicy | None = None,
    include_staged_metrics: bool = False,
) -> CompiledMetricQuery:
    """Compile a structured metric query with the default compiler (no cache).

    This is the legacy / no-cache convenience wrapper.  It unpacks the
    ``(CompiledMetricQuery, CacheMetadata | None)`` tuple returned by
    ``MetricSqlCompiler.compile()`` and returns only the compiled result,
    preserving the original signature for callers that do not need cache
    metadata.
    """
    result, _ = MetricSqlCompiler(
        dialect=dialect,
        registry=registry,
        policy=policy,
        include_staged_metrics=include_staged_metrics,
    ).compile(query)
    return result


def _render_condition(
    expression: str,
    operator: FilterOperator,
    value: JsonValue | date,
    bind_builder: _BindBuilder,
    *,
    cast_bind_as: str | None = None,
) -> str:
    if operator is FilterOperator.IN or operator is FilterOperator.NOT_IN:
        if not isinstance(value, list):
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted="IN filters require a list value.",
                )
            )
        placeholders = ", ".join(
            _bind_expression(bind_builder, item, cast_bind_as=cast_bind_as) for item in value
        )
        sql_operator = "IN" if operator is FilterOperator.IN else "NOT IN"
        return f"{expression} {sql_operator} ({placeholders})"
    if operator is FilterOperator.BETWEEN:
        if not isinstance(value, list) or len(value) != 2:
            raise MetricCompilationError(
                RedactedError(
                    kind=ErrorKind.COMPILATION,
                    message_redacted="BETWEEN filters require exactly two values.",
                )
            )
        lower = _bind_expression(bind_builder, value[0], cast_bind_as=cast_bind_as)
        upper = _bind_expression(bind_builder, value[1], cast_bind_as=cast_bind_as)
        return f"{expression} BETWEEN {lower} AND {upper}"
    comparison_operator = {
        FilterOperator.EQ: "=",
        FilterOperator.NE: "!=",
        FilterOperator.LT: "<",
        FilterOperator.LTE: "<=",
        FilterOperator.GT: ">",
        FilterOperator.GTE: ">=",
    }.get(operator)
    if comparison_operator is None:
        raise MetricCompilationError(
            RedactedError(
                kind=ErrorKind.COMPILATION,
                message_redacted=f"Unsupported filter operator: {operator}.",
            )
        )
    return (
        f"{expression} {comparison_operator} "
        f"{_bind_expression(bind_builder, value, cast_bind_as=cast_bind_as)}"
    )


def _bind_expression(
    bind_builder: _BindBuilder,
    value: JsonValue | date,
    *,
    cast_bind_as: str | None = None,
) -> str:
    placeholder = bind_builder.add(value)
    if cast_bind_as is None:
        return placeholder
    return f"CAST({placeholder} AS {cast_bind_as})"


def _parse_default_filter(raw_filter: str) -> MetricFilter:
    match = _DEFAULT_FILTER_RE.match(raw_filter)
    if match is None:
        raise MetricCompilationError(
            RedactedError(
                kind=ErrorKind.COMPILATION,
                message_redacted="Registry default filter is not compiler-readable.",
            )
        )
    field = match.group("field") or ""
    operator_token = match.group("operator") or ""
    operator = _operator_from_token(operator_token.lower())
    raw_value = (match.group("value") or "").strip()
    if operator is FilterOperator.IN:
        raw_items = raw_value.removeprefix("(").removesuffix(")").split(",")
        value: JsonValue = [
            item.strip().strip("'\"")
            for item in raw_items
        ]
    else:
        value = _parse_scalar(raw_value)
    return MetricFilter(field=field, operator=operator, value=value)


def _operator_from_token(token: str) -> FilterOperator:
    return {
        "=": FilterOperator.EQ,
        "!=": FilterOperator.NE,
        ">": FilterOperator.GT,
        ">=": FilterOperator.GTE,
        "<": FilterOperator.LT,
        "<=": FilterOperator.LTE,
        "in": FilterOperator.IN,
    }[token]


def _parse_scalar(value: str) -> JsonScalar:
    stripped = value.strip().strip("'\"")
    if stripped.lower() == "true":
        return True
    if stripped.lower() == "false":
        return False
    try:
        return int(stripped)
    except ValueError:
        try:
            return float(stripped)
        except ValueError:
            return stripped


def _quote_qualified_name(name: str, dialect: QueryDialect) -> str:
    parts = name.split(".")
    if dialect is QueryDialect.DUCKDB and len(parts) > 1 and parts[0] == "main":
        # DuckDB has no `main` catalog for these governed views (only the
        # embedded/attached default catalog with plain schema.table names).
        # TRINO and CLICKHOUSE keep the full 3-part `main.<schema>.<view>`
        # qualified name below unchanged.
        #
        # This strip is safe: governed source_views are ALWAYS 3-part
        # (`main.<schema>.<view>`, enforced by registry.py APPROVED_SOURCE_PREFIXES),
        # so a 2-part `main.<table>` where `main` is a real schema never occurs.
        # Extend this guard if that assumption changes.
        parts = parts[1:]
    return ".".join(_quote_identifier(part, dialect) for part in parts)


def _quote_identifier(identifier: str, dialect: QueryDialect) -> str:
    quote = "`" if dialect is QueryDialect.CLICKHOUSE else '"'
    escaped = identifier.replace(quote, quote * 2)
    return f"{quote}{escaped}{quote}"


def _json_value(value: JsonValue | date) -> JsonValue:
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, list):
        return [_json_scalar(item) for item in value]
    if isinstance(value, dict):
        return {key: _json_scalar(item) for key, item in value.items()}
    return _json_scalar(value)


def _json_scalar(value: JsonScalar | date) -> JsonScalar:
    if isinstance(value, date):
        return value.isoformat()
    return value


def _metric_alias(spec: TemplateSpec) -> str:
    return spec.template_id


def _window_sql_direction(window: WindowSpec) -> str:
    return "ASC" if window.direction is SortDirection.ASC else "DESC"


def _merge_minimum_filter_columns(specs: Sequence[TemplateSpec]) -> dict[str, str]:
    merged: dict[str, str] = {}
    for spec in specs:
        for field, column in spec.minimum_filter_columns.items():
            existing = merged.get(field)
            if existing is not None and existing != column:
                raise MetricCompilationError(
                    RedactedError(
                        kind=ErrorKind.COMPILATION,
                        message_redacted=f"Conflicting minimum filter mapping for {field}.",
                    )
                )
            merged[field] = column
    return merged


def _merge_column_aggregations(specs: Sequence[TemplateSpec]) -> dict[str, str]:
    """Merge per-column declared aggregations across all specs in a query.

    Legacy specs never set ``column_aggregations`` (``None``), so the merged map is
    empty and every column falls back to ``"sum"`` — keeping the legacy render
    paths byte-identical. Conflicting aggregations for the same column name across
    metrics are rejected (mirrors ``_merge_minimum_filter_columns``).
    """
    merged: dict[str, str] = {}
    for spec in specs:
        for column, aggregation in (spec.column_aggregations or {}).items():
            existing = merged.get(column)
            if existing is not None and existing != aggregation:
                raise MetricCompilationError(
                    RedactedError(
                        kind=ErrorKind.COMPILATION,
                        message_redacted=f"Conflicting aggregation mapping for {column}.",
                    )
                )
            merged[column] = aggregation
    return merged


def _aggregate_sql(aggregation: str, inner: str) -> str:
    """Render a physical SQL aggregate for a declared measure aggregation.

    ``inner`` is the already-rendered (or ``{placeholder}``) column reference the
    aggregate wraps. ``count`` deliberately ignores ``inner`` and emits
    ``COUNT(*)`` (a round/row counter); ``sum`` and ``count_distinct`` wrap it.
    Unknown aggregations are rejected so a malformed measure can never smuggle an
    arbitrary function into the rendered SQL.
    """
    if aggregation == "sum":
        return f"SUM({inner})"
    if aggregation == "count":
        return "COUNT(*)"
    if aggregation == "count_distinct":
        return f"COUNT(DISTINCT {inner})"
    raise MetricCompilationError(
        RedactedError(
            kind=ErrorKind.COMPILATION,
            message_redacted=f"Unsupported measure aggregation: {aggregation}.",
        )
    )


def _measure_value_fragment(measure: Measure) -> str:
    """Return the ``value_expression`` fragment for a measure: its declared agg
    wrapping a ``{physical_column}`` placeholder (``count`` needs no column)."""
    return _aggregate_sql(measure.agg, "{" + measure.expr + "}")


def _raise_composition(metric_id: str, detail: str) -> NoReturn:
    raise MetricCompilationError(
        RedactedError(
            kind=ErrorKind.COMPILATION,
            message_redacted=f"Composition for metric {metric_id} {detail}.",
        )
    )


def _raise_derived(metric_id: str, detail: str) -> NoReturn:
    raise MetricCompilationError(
        RedactedError(
            kind=ErrorKind.COMPILATION,
            message_redacted=f"Derived composition for metric {metric_id} {detail}.",
        )
    )


def _tokenize_derived_expression(metric_id: str, expression: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    pos = 0
    length = len(expression)
    while pos < length:
        match = _DERIVED_EXPRESSION_LEXER_RE.match(expression, pos)
        if match is None:
            _raise_derived(metric_id, "contains an unrecognized token")
        pos = match.end()
        kind = match.lastgroup
        if kind is None:
            continue  # whitespace run (no capture group)
        tokens.append((kind, match.group()))
    return tokens


def _validate_derived_expression(metric_id: str, expression: str) -> None:
    """Validate a derived composition expression's grammar (nesting + arity).

    The registry deferred a real grammar check: its registry-load guard is count-based
    parenthesis balance plus an operator/function whitelist, so it accepts
    mis-NESTED parentheses (``)a+b(`` balances by count) and unchecked operator
    ARITY (``kills +``). Because the expression becomes rendered SQL,
    this is the correct layer to reject malformed expressions. A recursive-descent
    parse over the closed grammar::

        expr   := term (('+' | '-') term)*
        term   := factor (('*' | '/') factor)*
        factor := IDENT | INT | '(' expr ')' | NULLIF '(' expr ',' expr ')'

    enforces proper/balanced nesting, binary-operator arity, NULLIF's exact
    2-arity, rejects any non-whitelisted function call, and requires at least one
    measure reference. Pure; raises ``MetricCompilationError`` on any violation.
    """
    for marker in ("--", "/*", "*/", "**"):
        if marker in expression:
            _raise_derived(metric_id, "must not contain SQL comment or '**' markers")
    tokens = _tokenize_derived_expression(metric_id, expression)
    _DerivedExpressionParser(metric_id, tokens).parse()


class _DerivedExpressionParser:
    """Recursive-descent validator for a derived composition expression."""

    def __init__(self, metric_id: str, tokens: list[tuple[str, str]]) -> None:
        self._metric_id = metric_id
        self._tokens = tokens
        self._pos = 0
        self._measure_ref_count = 0

    def parse(self) -> None:
        self._parse_expr()
        if self._pos != len(self._tokens):
            _raise_derived(self._metric_id, "has trailing tokens after a complete expression")
        if self._measure_ref_count == 0:
            _raise_derived(self._metric_id, "must reference at least one measure")

    def _peek(self) -> tuple[str, str] | None:
        return self._tokens[self._pos] if self._pos < len(self._tokens) else None

    def _advance(self) -> tuple[str, str]:
        token = self._tokens[self._pos]
        self._pos += 1
        return token

    def _parse_expr(self) -> None:
        self._parse_term()
        while True:
            token = self._peek()
            if token is None or token[0] != "op" or token[1] not in ("+", "-"):
                break
            self._advance()
            self._parse_term()

    def _parse_term(self) -> None:
        self._parse_factor()
        while True:
            token = self._peek()
            if token is None or token[0] != "op" or token[1] not in ("*", "/"):
                break
            self._advance()
            self._parse_factor()

    def _parse_factor(self) -> None:
        token = self._peek()
        if token is None:
            _raise_derived(self._metric_id, "ends with a missing operand")
        kind, text = token
        if kind == "int":
            self._advance()
            return
        if kind == "lparen":
            self._advance()
            self._parse_expr()
            closing = self._peek()
            if closing is None or closing[0] != "rparen":
                _raise_derived(self._metric_id, "has unbalanced or misnested parentheses")
            self._advance()
            return
        if kind == "ident":
            self._advance()
            if text.lower() in _WHITELISTED_DERIVED_FUNCTIONS:
                self._parse_nullif_call()
            else:
                following = self._peek()
                if following is not None and following[0] == "lparen":
                    _raise_derived(self._metric_id, f"calls a non-whitelisted function '{text}'")
                self._measure_ref_count += 1
            return
        # An operator, comma, or ')' in operand position is an arity/nesting error.
        _raise_derived(self._metric_id, "has a misplaced operator, comma, or parenthesis")

    def _parse_nullif_call(self) -> None:
        opening = self._peek()
        if opening is None or opening[0] != "lparen":
            _raise_derived(self._metric_id, "uses NULLIF without a parenthesized argument list")
        self._advance()  # consume '('
        argument_count = 1
        self._parse_expr()
        while True:
            separator = self._peek()
            if separator is None or separator[0] != "comma":
                break
            self._advance()
            self._parse_expr()
            argument_count += 1
        closing = self._peek()
        if closing is None or closing[0] != "rparen":
            _raise_derived(self._metric_id, "has unbalanced or misnested parentheses")
        self._advance()  # consume ')'
        if argument_count != 2:
            _raise_derived(self._metric_id, "requires NULLIF to take exactly two arguments")


def _dedupe(values: Iterable[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    deduped: list[str] = []
    for value in values:
        if not isinstance(value, str):
            continue
        if value not in seen:
            deduped.append(value)
            seen.add(value)
    return tuple(deduped)


def _hash_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _hash_payload(payload: object) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


_PLAYER_EVIDENCE_COLUMNS = {
    "date": "match_date",
    "match": "event_name",
    "map": "map_name",
    "team": "team_name",
    "player": "player_name",
    "side": "player_side",
    "rounds_played": "player_rounds",
    # Own-team tier bridge columns, added to v_player_round_combat via
    # the LEFT JOIN onto gold.agent_team_rank_asof (and carried through the
    # player evidence metric views' filter_dims). Filters compile to plain
    # bind-param WHERE clauses on the mapped column.
    "team_tier": "team_tier",
    "team_world_rank": "team_world_rank",
}

_TEAM_ROUND_COMBAT_COLUMNS = {
    "date": "match_date",
    "match": "match_id",
    "map": "map_name",
    "team": "team_name",
    "opponent": "opponent_name",
    "side": "team_side",
    "rounds_won": "round_won",
    "rounds_played": "1",
    # Opponent-tier bridge dimension, added to agent_team_round via
    # the LEFT JOIN onto gold.agent_team_rank_asof.
    "opponent_tier": "opponent_tier",
}

_PISTOL_FOLLOWUP_COLUMNS = {
    "date": "match_date",
    "match": "match_id",
    "map": "map_name",
    "team": "team_name",
    "opponent": "opponent_name",
    "side": "pistol_side",
    "second_round_wins_after_pistol": "wins_next_3_total",
    "pistol_win_opportunities": "followup_rounds_available",
}

_CLUTCH_SOURCE_SQL = """
SELECT
  match_date AS "date",
  event_name AS "match",
  map_name AS "map",
  team_name AS "team",
  player_name AS "player",
  player_side AS "side",
  team_tier,
  team_world_rank,
  clutch_type,
  clutches,
  clutches_won
FROM main.evidence_views.v_player_clutching_metrics
CROSS JOIN UNNEST(
  ARRAY['1v1', '1v2', '1v3', '1v4', '1v5'],
  ARRAY[
    clutch_1v1_attempts,
    clutch_1v2_attempts,
    clutch_1v3_attempts,
    clutch_1v4_attempts,
    clutch_1v5_attempts
  ],
  ARRAY[
    clutch_1v1_wins,
    clutch_1v2_wins,
    clutch_1v3_wins,
    clutch_1v4_wins,
    clutch_1v5_wins
  ]
) AS clutch_rows(clutch_type, clutches, clutches_won)
"""

_SNIPING_SOURCE_SQL = """
SELECT
  match_date AS "date",
  event_name AS "match",
  map_name AS "map",
  team_name AS "team",
  player_name AS "player",
  player_side AS "side",
  team_tier,
  team_world_rank,
  weapon_class,
  player_rounds AS sniper_rounds,
  scoped_opening_kills
FROM main.evidence_views.v_player_sniping_metrics
CROSS JOIN UNNEST(
  ARRAY['awp', 'scoped_rifle'],
  ARRAY[awp_opening_kills, ssg08_opening_kills]
) AS sniper_rows(weapon_class, scoped_opening_kills)
"""

_OBJECTIVE_SOURCE_SQL = """
WITH round_team_context AS (
  SELECT
    match_id,
    map_partition,
    round_num,
    MAX(CASE WHEN UPPER(team_side) = 'T' THEN team_name END) AS t_team_name,
    MAX(CASE WHEN UPPER(team_side) = 'CT' THEN team_name END) AS ct_team_name
  FROM main.gold_powerbi.v_team_round_stats
  GROUP BY match_id, map_partition, round_num
)
SELECT
  objective.match_date AS "date",
  objective.match_id AS "match",
  objective.map_name AS "map",
  teams.t_team_name AS "team",
  teams.ct_team_name AS "opponent",
  'T' AS "side",
  objective.bomb_site AS site,
  'plant' AS objective_type,
  objective.plant_attempts AS objective_opportunities,
  objective.successful_plants AS objective_successes
FROM main.gold_powerbi.v_objective_events AS objective
JOIN round_team_context AS teams
  ON objective.match_id = teams.match_id
 AND objective.map_partition = teams.map_partition
 AND objective.round_num = teams.round_num
WHERE objective.plant_attempts > 0
  AND teams.t_team_name IS NOT NULL
  AND teams.ct_team_name IS NOT NULL
UNION ALL
SELECT
  objective.match_date AS "date",
  objective.match_id AS "match",
  objective.map_name AS "map",
  teams.ct_team_name AS "team",
  teams.t_team_name AS "opponent",
  'CT' AS "side",
  objective.bomb_site AS site,
  'defuse' AS objective_type,
  objective.defuse_attempts AS objective_opportunities,
  objective.successful_defuses AS objective_successes
FROM main.gold_powerbi.v_objective_events AS objective
JOIN round_team_context AS teams
  ON objective.match_id = teams.match_id
 AND objective.map_partition = teams.map_partition
 AND objective.round_num = teams.round_num
WHERE objective.defuse_attempts > 0
  AND teams.t_team_name IS NOT NULL
  AND teams.ct_team_name IS NOT NULL
UNION ALL
SELECT
  objective.match_date AS "date",
  objective.match_id AS "match",
  objective.map_name AS "map",
  teams.ct_team_name AS "team",
  teams.t_team_name AS "opponent",
  'CT' AS "side",
  objective.bomb_site AS site,
  'retake' AS objective_type,
  objective.successful_plants AS objective_opportunities,
  objective.successful_defuses AS objective_successes
FROM main.gold_powerbi.v_objective_events AS objective
JOIN round_team_context AS teams
  ON objective.match_id = teams.match_id
 AND objective.map_partition = teams.map_partition
 AND objective.round_num = teams.round_num
WHERE objective.successful_plants > 0
  AND teams.t_team_name IS NOT NULL
  AND teams.ct_team_name IS NOT NULL
"""

# --- DuckDB dialect bodies -------------------------------------------------
#
# DuckDB has no `main` catalog for these governed views (catalog-drop only:
# `main.<schema>.<view>` becomes `<schema>.<view>`), and its multi-arg
# `UNNEST(arr1, arr2, ...)` form is NOT the same operation as Trino's
# `CROSS JOIN UNNEST(arr1, arr2, ...)` — on DuckDB the second positional
# argument to `UNNEST(...)` is parsed as `max_depth`/binds to a scalar
# recursion-depth overload and fails to resolve for array arguments, e.g.:
#   BinderException: No function matches unnest(INTEGER[], INTEGER[])
# The DuckDB-native equivalent is the "separate SELECT-list column" idiom:
# one `UNNEST([...]) AS alias` per array in the SELECT list. DuckDB then
# zips equal-length UNNESTs positionally (row-for-row), which is exactly
# Trino's multi-array `CROSS JOIN UNNEST` semantics for equal-length arrays.

_CLUTCH_SOURCE_SQL_DUCKDB = """
SELECT
  match_date AS "date",
  event_name AS "match",
  map_name AS "map",
  team_name AS "team",
  player_name AS "player",
  player_side AS "side",
  team_tier,
  team_world_rank,
  UNNEST(['1v1', '1v2', '1v3', '1v4', '1v5']) AS clutch_type,
  UNNEST([
    clutch_1v1_attempts,
    clutch_1v2_attempts,
    clutch_1v3_attempts,
    clutch_1v4_attempts,
    clutch_1v5_attempts
  ]) AS clutches,
  UNNEST([
    clutch_1v1_wins,
    clutch_1v2_wins,
    clutch_1v3_wins,
    clutch_1v4_wins,
    clutch_1v5_wins
  ]) AS clutches_won
FROM evidence_views.v_player_clutching_metrics
"""

_SNIPING_SOURCE_SQL_DUCKDB = """
SELECT
  match_date AS "date",
  event_name AS "match",
  map_name AS "map",
  team_name AS "team",
  player_name AS "player",
  player_side AS "side",
  team_tier,
  team_world_rank,
  UNNEST(['awp', 'scoped_rifle']) AS weapon_class,
  player_rounds AS sniper_rounds,
  UNNEST([awp_opening_kills, ssg08_opening_kills]) AS scoped_opening_kills
FROM evidence_views.v_player_sniping_metrics
"""

_OBJECTIVE_SOURCE_SQL_DUCKDB = """
WITH round_team_context AS (
  SELECT
    match_id,
    map_partition,
    round_num,
    MAX(CASE WHEN UPPER(team_side) = 'T' THEN team_name END) AS t_team_name,
    MAX(CASE WHEN UPPER(team_side) = 'CT' THEN team_name END) AS ct_team_name
  FROM gold_powerbi.v_team_round_stats
  GROUP BY match_id, map_partition, round_num
)
SELECT
  objective.match_date AS "date",
  objective.match_id AS "match",
  objective.map_name AS "map",
  teams.t_team_name AS "team",
  teams.ct_team_name AS "opponent",
  'T' AS "side",
  objective.bomb_site AS site,
  'plant' AS objective_type,
  objective.plant_attempts AS objective_opportunities,
  objective.successful_plants AS objective_successes
FROM gold_powerbi.v_objective_events AS objective
JOIN round_team_context AS teams
  ON objective.match_id = teams.match_id
 AND objective.map_partition = teams.map_partition
 AND objective.round_num = teams.round_num
WHERE objective.plant_attempts > 0
  AND teams.t_team_name IS NOT NULL
  AND teams.ct_team_name IS NOT NULL
UNION ALL
SELECT
  objective.match_date AS "date",
  objective.match_id AS "match",
  objective.map_name AS "map",
  teams.ct_team_name AS "team",
  teams.t_team_name AS "opponent",
  'CT' AS "side",
  objective.bomb_site AS site,
  'defuse' AS objective_type,
  objective.defuse_attempts AS objective_opportunities,
  objective.successful_defuses AS objective_successes
FROM gold_powerbi.v_objective_events AS objective
JOIN round_team_context AS teams
  ON objective.match_id = teams.match_id
 AND objective.map_partition = teams.map_partition
 AND objective.round_num = teams.round_num
WHERE objective.defuse_attempts > 0
  AND teams.t_team_name IS NOT NULL
  AND teams.ct_team_name IS NOT NULL
UNION ALL
SELECT
  objective.match_date AS "date",
  objective.match_id AS "match",
  objective.map_name AS "map",
  teams.ct_team_name AS "team",
  teams.t_team_name AS "opponent",
  'CT' AS "side",
  objective.bomb_site AS site,
  'retake' AS objective_type,
  objective.successful_plants AS objective_opportunities,
  objective.successful_defuses AS objective_successes
FROM gold_powerbi.v_objective_events AS objective
JOIN round_team_context AS teams
  ON objective.match_id = teams.match_id
 AND objective.map_partition = teams.map_partition
 AND objective.round_num = teams.round_num
WHERE objective.successful_plants > 0
  AND teams.t_team_name IS NOT NULL
  AND teams.ct_team_name IS NOT NULL
"""


DEFAULT_TEMPLATE_REGISTRY: dict[str, TemplateSpec] = {
    "player.combat_rating": TemplateSpec(
        metric_id="player.combat_rating",
        template_id="player_combat_rating",
        version="1",
        value_expression=(
            "(0.45 * SUM({kills}) + 0.35 * SUM({damage}) / 100.0 "
            "- 0.20 * SUM({deaths})) / NULLIF(SUM({rounds_played}), 0)"
        ),
        sample_columns=("rounds_played",),
        minimum_filter_columns={"min_rounds": "rounds_played"},
        source_columns={
            "date": "match_date",
            "map": "map_name",
            "match": "match_id",
            "player": "player_name",
            "team": "clan_name",
            "damage": "damage_dealt",
        },
    ),
    "player.opening_success_rate": TemplateSpec(
        metric_id="player.opening_success_rate",
        template_id="player_opening_success_rate",
        version="1",
        value_expression=(
            "CAST(SUM({opening_kills}) AS DOUBLE) / "
            "NULLIF(SUM({opening_duel_opportunities}), 0)"
        ),
        sample_columns=("rounds_played", "opening_duel_opportunities"),
        minimum_filter_columns={
            "min_rounds": "rounds_played",
            "min_opening_duels": "opening_duel_opportunities",
        },
        source_columns={
            **_PLAYER_EVIDENCE_COLUMNS,
            "opening_duel_opportunities": "opening_attempts",
        },
    ),
    "player.entry_success_rate": TemplateSpec(
        metric_id="player.entry_success_rate",
        template_id="player_entry_success_rate",
        version="1",
        value_expression="CAST(SUM({entry_kills}) AS DOUBLE) / NULLIF(SUM({entry_attempts}), 0)",
        sample_columns=("entry_attempts",),
        minimum_filter_columns={"min_entry_attempts": "entry_attempts"},
    ),
    "player.trade_success_rate": TemplateSpec(
        metric_id="player.trade_success_rate",
        template_id="player_trade_success_rate",
        version="1",
        value_expression=(
            "CAST(SUM({trade_kills}) AS DOUBLE) / NULLIF(SUM({trade_opportunities}), 0)"
        ),
        sample_columns=("trade_opportunities",),
        minimum_filter_columns={"min_trade_opportunities": "trade_opportunities"},
        source_columns={
            **_PLAYER_EVIDENCE_COLUMNS,
            "trade_opportunities": "traded_teammate_events",
        },
    ),
    "player.clutch_win_rate": TemplateSpec(
        metric_id="player.clutch_win_rate",
        template_id="player_clutch_win_rate",
        version="1",
        value_expression="CAST(SUM({clutches_won}) AS DOUBLE) / NULLIF(SUM({clutches}), 0)",
        sample_columns=("clutches",),
        minimum_filter_columns={"min_clutches": "clutches"},
        source_sql=_CLUTCH_SOURCE_SQL,
        source_sql_by_dialect={QueryDialect.DUCKDB: _CLUTCH_SOURCE_SQL_DUCKDB},
    ),
    "player.sniper_opening_pick_rate": TemplateSpec(
        metric_id="player.sniper_opening_pick_rate",
        template_id="player_sniper_opening_pick_rate",
        version="1",
        value_expression=(
            "CAST(SUM({scoped_opening_kills}) AS DOUBLE) / "
            "NULLIF(SUM({sniper_rounds}), 0)"
        ),
        sample_columns=("sniper_rounds",),
        minimum_filter_columns={"min_sniper_rounds": "sniper_rounds"},
        source_sql=_SNIPING_SOURCE_SQL,
        source_sql_by_dialect={QueryDialect.DUCKDB: _SNIPING_SOURCE_SQL_DUCKDB},
    ),
    "player.utility_flash_impact": TemplateSpec(
        metric_id="player.utility_flash_impact",
        template_id="player_utility_flash_impact",
        version="1",
        value_expression=(
            "(SUM({enemies_flashed}) + 2.0 * SUM({flash_assisted_kills})) / "
            "NULLIF(SUM({rounds_played}), 0)"
        ),
        sample_columns=("rounds_played",),
        minimum_filter_columns={"min_rounds": "rounds_played"},
        source_columns={
            **_PLAYER_EVIDENCE_COLUMNS,
            "enemies_flashed": "enemy_flashes",
            "flash_assisted_kills": "flash_assists",
        },
    ),
    "team.pistol_follow_up_conversion_rate": TemplateSpec(
        metric_id="team.pistol_follow_up_conversion_rate",
        template_id="team_pistol_follow_up_conversion_rate",
        version="1",
        value_expression=(
            "CAST(SUM({second_round_wins_after_pistol}) AS DOUBLE) / "
            "NULLIF(SUM({pistol_win_opportunities}), 0)"
        ),
        sample_columns=("pistol_win_opportunities",),
        minimum_filter_columns={"min_pistol_wins": "pistol_win_opportunities"},
        source_columns=_PISTOL_FOLLOWUP_COLUMNS,
    ),
    "team.combat_round_win_rate": TemplateSpec(
        metric_id="team.combat_round_win_rate",
        template_id="team_combat_round_win_rate",
        version="1",
        value_expression="CAST(SUM({rounds_won}) AS DOUBLE) / NULLIF(SUM({rounds_played}), 0)",
        sample_columns=("rounds_played",),
        minimum_filter_columns={"min_rounds": "rounds_played"},
        source_columns=_TEAM_ROUND_COMBAT_COLUMNS,
    ),
    "team.economy_buy_conversion_rate": TemplateSpec(
        metric_id="team.economy_buy_conversion_rate",
        template_id="team_economy_buy_conversion_rate",
        version="1",
        value_expression="CAST(SUM({rounds_won}) AS DOUBLE) / NULLIF(SUM({rounds_played}), 0)",
        sample_columns=("rounds_played",),
        minimum_filter_columns={"min_rounds": "rounds_played"},
        source_columns={**_TEAM_ROUND_COMBAT_COLUMNS, "buy_type": "buy_type"},
    ),
    "team.objective_conversion_rate": TemplateSpec(
        metric_id="team.objective_conversion_rate",
        template_id="team_objective_conversion_rate",
        version="1",
        value_expression=(
            "CAST(SUM({objective_successes}) AS DOUBLE) / "
            "NULLIF(SUM({objective_opportunities}), 0)"
        ),
        sample_columns=("objective_opportunities",),
        minimum_filter_columns={"min_objective_opportunities": "objective_opportunities"},
        source_sql=_OBJECTIVE_SOURCE_SQL,
        source_sql_by_dialect={QueryDialect.DUCKDB: _OBJECTIVE_SOURCE_SQL_DUCKDB},
        source_views=(
            "main.gold_powerbi.v_objective_events",
            "main.gold_powerbi.v_team_round_stats",
        ),
    ),
}
