"""Single composition root: wires Settings -> executor -> planner.

Every governed surface (the FastAPI app in ``interfaces.api``, the Typer CLI in
``interfaces.cli``, the optional MCP server in ``interfaces.mcp``, and the eval
runner in ``evals.runner``) previously hand-rolled its own copy of the same
wiring: build a :class:`LazyQueryEngineExecutor`, then build a
:class:`~cs2_analytics_agent.planner.MetricPlanner` from it. The four copies
had DRIFTED:

- Only ``interfaces.api.create_app`` wired an in-process ``ResultCache`` and
  ``environment`` into the executor. ``interfaces.cli``, ``interfaces.mcp``,
  and the live-mode eval runner constructed a bare ``LazyQueryEngineExecutor``
  with neither -- an unintentional (and undocumented) gap between surfaces.
- ``_metric_query_safety_error`` existed verbatim in both ``interfaces.api``
  and ``interfaces.mcp``.
- The ``PlannerFactory`` callable alias was defined twice (api.py, cli.py).

This module is the ONE place that wiring now lives. It is import-side-effect
-free: constructing this module does not build an executor, a planner, a
FastAPI app, or touch a cache singleton. All side effects happen inside the
functions below, invoked explicitly by each surface's own composition point
(``create_app``, ``cli._build_planner``, ``create_mcp_server``,
``run_eval_suite``).

Canonical executor form
------------------------
``build_executor`` is the canonical ("API form") executor: a
:class:`LazyQueryEngineExecutor` wired with the in-process result cache (when
``Settings.cache`` enables it) and the active ``environment`` string, so
cached results from different environments never cross-contaminate. It also
threads ``ObservabilitySettings.health_diagnostic_max_len`` into the
underlying :func:`~cs2_analytics_agent.query_engine.create_query_engine_executor`
call so every surface reports the same bounded health-diagnostic length
(previously only reachable by passing the parameter by hand; every default-
executor call site silently fell back to the hardcoded 256 default).

Note on the MCP result-cache gain: prior to this consolidation,
``interfaces.mcp.create_mcp_server``'s default executor path never built a
result cache, so cached ``/query``-equivalent MCP calls never hit the
in-process cache even when ``CacheSettings.enabled`` was True. Routing MCP
through ``build_executor`` closes that gap *intentionally* -- it is a real,
deliberate behavior change (a caching gain, not a correctness change), and is
covered by an explicit wiring-equivalence test
(``test_mcp_default_executor_gains_result_cache_via_composition``) rather than
being silently absorbed into the refactor.
"""

from __future__ import annotations

from collections.abc import Callable
from threading import Lock

from cs2_analytics_agent.interfaces.responses import (
    clarification_required_error,
    unsafe_request_error,
    unsupported_request_error,
)
from cs2_analytics_agent.planner import (
    AnswerComposer,
    ContextSelector,
    MetricPlanner,
    MetricResultExecutor,
    PlannerProvider,
)
from cs2_analytics_agent.provider_metadata_cache import reconfigure_provider_metadata_cache
from cs2_analytics_agent.query_engine import create_query_engine_executor
from cs2_analytics_agent.registry_expectation import (
    assert_installed_registry_matches_expectation,
)
from cs2_analytics_agent.result_cache import ResultCache
from cs2_analytics_agent.scoped_context_cache import reconfigure_scoped_context_cache
from cs2_analytics_agent.settings import (
    CacheSettings,
    MetricValidationProfileSettings,
    QueryEngineSettings,
    RetrievalSettings,
    Settings,
)
from cs2_metric_compiler.compiled_query_cache import reconfigure_compiled_query_cache
from cs2_metric_compiler.compiler import CompiledMetricQuery, MetricSqlCompiler
from cs2_metric_compiler.validator import MetricValidationPolicy
from cs2_metric_contracts.contracts import (
    MetricQuery,
    MetricResult,
    RedactedError,
    SafetyClassification,
)
from cs2_semantic_registry import (
    RegistryRetrievalConfig,
    configure_registry,
)

PlannerFactory = Callable[[Settings, MetricResultExecutor], MetricPlanner]
"""Test/override seam: a caller-supplied factory that replaces the default
``MetricPlanner`` construction in :func:`build_planner`. Shared by
``interfaces.api`` and ``interfaces.cli`` (previously each module defined its
own, identical, alias)."""


class LazyQueryEngineExecutor:
    """Create the concrete query-engine executor only when execution is requested.

    ``result_cache`` is an optional pre-built
    :class:`~cs2_analytics_agent.result_cache.ResultCache` injected by
    :func:`build_executor` when ``Settings.cache.enabled`` is True. Passing
    None keeps the executor in its original DISABLED state (backward
    -compatible). ``environment`` is forwarded to the executor's cache-key
    builder so results from different environments (local/staging/production)
    never cross-contaminate. ``health_diagnostic_max_len`` bounds health
    -failure diagnostic strings (see
    ``ObservabilitySettings.health_diagnostic_max_len``).
    """

    def __init__(
        self,
        settings: QueryEngineSettings,
        *,
        result_cache: ResultCache | None = None,
        environment: str = "",
        health_diagnostic_max_len: int = 256,
    ) -> None:
        self._settings = settings
        self._result_cache = result_cache
        self._environment = environment
        self._health_diagnostic_max_len = health_diagnostic_max_len
        self._executor: MetricResultExecutor | None = None
        self._executor_lock = Lock()

    def execute(self, compiled: CompiledMetricQuery) -> MetricResult:
        executor = self._executor
        if executor is None:
            with self._executor_lock:
                executor = self._executor
                if executor is None:
                    executor = create_query_engine_executor(
                        self._settings,
                        result_cache=self._result_cache,
                        environment=self._environment,
                        health_diagnostic_max_len=self._health_diagnostic_max_len,
                    )
                    self._executor = executor
        return executor.execute(compiled)


def configure_registry_from_settings(retrieval: RetrievalSettings) -> None:
    """Apply ``Settings.retrieval`` match-score knobs to the registry singleton.

    ``get_registry()`` takes no arguments and must NOT read Settings (the
    upward L2 -> L4 dependency this design removes), so every composition root
    pushes the scores in through this single conversion point BEFORE the
    first ``get_registry()``:

    - ``interfaces.api.create_app`` -- immediately after ``get_settings()``
      (NOT in a lifespan hook: ``create_app`` itself builds the singleton
      eagerly via the dashboard-tool wiring, so a later configure would hit
      the fail-loud post-build guard in ``configure_registry``).
    - ``interfaces.cli._load_settings`` -- the one choke point every CLI
      command passes through before touching the registry.
    - ``interfaces.mcp.create_mcp_server`` -- immediately after
      ``get_settings()``.

    A process that reaches ``get_registry()`` without any of these boot
    points gets the registry module constants, NOT ``Settings.retrieval``.

    This single choke point ALSO runs the registry-drift
    tripwire -- L4's committed expectation vs the INSTALLED L2's
    registry.lock.json -- so a container assembled from a mismatched wheel
    set fails AT BOOT on every governed surface, before the registry
    singleton is built and before any query is served.
    """
    assert_installed_registry_matches_expectation()
    configure_registry(
        retrieval=RegistryRetrievalConfig(
            min_query_match_score=retrieval.min_query_match_score,
            exact_query_match_score=retrieval.exact_query_match_score,
        )
    )


def reconfigure_caches(cache_settings: CacheSettings) -> None:
    """Apply ``CacheSettings`` capacity caps to the process-wide cache singletons.

    ``CompiledQueryCache``, ``ScopedContextCache``, and ``ProviderMetadataCache``
    are each constructed once, at import time, before any ``Settings`` object
    exists -- so their ``max_entries`` cap can never be read from settings at
    construction. This function is the post-settings-load reconfigure hook:
    it mutates each singleton's cap IN PLACE (never replacing the singleton),
    so it survives the ``clear()``-only autouse reset fixtures in
    ``tests/conftest.py`` (those fixtures never touch ``max_entries``).

    Idempotent and cheap -- safe to call on every ``build_executor`` /
    ``build_planner`` invocation.
    """
    reconfigure_compiled_query_cache(max_entries=cache_settings.compiled_query_max_entries)
    reconfigure_scoped_context_cache(max_entries=cache_settings.scoped_context_max_entries)
    reconfigure_provider_metadata_cache(max_entries=cache_settings.provider_metadata_max_entries)


def build_result_cache(cache_settings: CacheSettings) -> ResultCache | None:
    """Build the in-process result cache when caching is enabled and TTL > 0.

    Returns None when caching is disabled or ``result_ttl_seconds`` is 0, in
    which case the executor falls back to ``CacheStatus.DISABLED``.
    """
    if cache_settings.enabled and cache_settings.result_ttl_seconds > 0:
        return ResultCache(
            ttl_seconds=cache_settings.result_ttl_seconds,
            max_entries=cache_settings.result_cache_max_entries,
        )
    return None


def build_executor(
    settings: Settings,
    *,
    result_cache: ResultCache | None = None,
) -> MetricResultExecutor:
    """Build the canonical (API-form) query-engine executor.

    This is the ONE executor-construction path shared by every governed
    surface: ``interfaces.api.create_app``, ``interfaces.cli._build_planner``,
    ``interfaces.mcp.create_mcp_server``, and ``evals.runner.run_eval_suite``
    (live mode). All four now see identical result-cache, environment, and
    health-diagnostic-cap wiring.

    ``result_cache`` may be supplied by a caller that already built (or wants
    to skip building) the cache; when None, :func:`build_result_cache` decides
    based on ``settings.cache``.

    Also applies :func:`reconfigure_caches` for ``settings.cache`` so the
    compiled-query / scoped-context / provider-metadata singleton caps reflect
    the active settings before any query executes.
    """
    reconfigure_caches(settings.cache)
    cache = result_cache if result_cache is not None else build_result_cache(settings.cache)
    return LazyQueryEngineExecutor(
        settings.query_engine,
        result_cache=cache,
        environment=settings.environment,
        health_diagnostic_max_len=settings.observability.health_diagnostic_max_len,
    )


def build_validation_policy(profile: MetricValidationProfileSettings) -> MetricValidationPolicy:
    """Convert one ``ValidationSettings`` profile into a domain ``MetricValidationPolicy``.

    Single conversion point from the settings-layer profile
    (``Settings.validation.query`` / ``Settings.validation.dashboard``) to the
    validator/compiler's domain policy type. Both profiles mirror
    ``MetricValidationPolicy``'s own field defaults exactly, so passing the
    default ``query`` profile reproduces prior (unconfigurable) behaviour
    byte-for-byte; the ``dashboard`` profile defaults ``require_time_window``
    to False, preserving the dashboard design/preview paths' long-standing
    behaviour.
    """
    return MetricValidationPolicy(
        require_time_window=profile.require_time_window,
        max_unbounded_result_limit=profile.max_unbounded_result_limit,
        max_filter_list_values=profile.max_filter_list_values,
        max_filter_string_value_length=profile.max_filter_string_value_length,
    )


def build_context_selector(name: str) -> ContextSelector:
    """Resolve a ``PolicySettings`` context-selector profile name to its live object.

    The ``policy`` import is local so the registry loads only when a profile is
    resolved.
    """
    from cs2_analytics_agent.policy import CONTEXT_SELECTORS

    try:
        return CONTEXT_SELECTORS[name]
    except KeyError as exc:
        raise ValueError(
            f"Unknown context selector profile: {name!r}. "
            f"Known profiles: {sorted(CONTEXT_SELECTORS)}"
        ) from exc


def build_answer_composer(name: str) -> AnswerComposer:
    """Resolve a ``PolicySettings`` answer-composer profile name to its live object.

    The ``policy`` import is local so the registry loads only when a profile is
    resolved.
    """
    from cs2_analytics_agent.policy import ANSWER_COMPOSERS

    try:
        return ANSWER_COMPOSERS[name]
    except KeyError as exc:
        raise ValueError(
            f"Unknown answer composer profile: {name!r}. "
            f"Known profiles: {sorted(ANSWER_COMPOSERS)}"
        ) from exc


def build_planner(
    settings: Settings,
    executor: MetricResultExecutor,
    *,
    provider: PlannerProvider | None = None,
    include_staged_metrics: bool | None = None,
    planner_factory: PlannerFactory | None = None,
) -> MetricPlanner:
    """Build the governed :class:`MetricPlanner` for ``settings`` and ``executor``.

    ``planner_factory``, when supplied, entirely replaces this function's
    default construction (used by tests / callers that need a custom planner
    wiring; preserves the existing ``planner_factory`` test seam from
    ``interfaces.api.create_app``).

    ``include_staged_metrics`` overrides ``settings.semantic_registry
    .include_staged_metrics`` for this planner only (needed by the eval
    runner, which always exercises staged metrics regardless of the
    deployment-wide default).

    Also applies :func:`reconfigure_caches` for ``settings.cache`` (see
    :func:`build_executor`) so this remains the correct hook point for
    callers that build a planner without going through ``build_executor``
    (e.g. the mocked eval runner, which supplies its own executor double).

    The compiler (and, transitively, its ``MetricQueryValidator``) is wired
    with the "query" validation profile (``settings.validation.query`` --
    see :func:`build_validation_policy`); the dashboard design and
    preview paths are wired separately with the "dashboard" profile by their
    own callers (``interfaces.api._build_dashboard_tool`` and the
    ``DashboardPreviewService`` construction in ``interfaces.api.create_app``).

    The planner's ``context_selector`` / ``answer_composer``
    are resolved from ``settings.policy``; the default profile
    names reproduce the planner's earlier hardcoded behaviour
    byte-for-byte.

    ``scoped_context_limit`` and the three ``*_metric_suggestions`` lists are
    threaded from ``settings.retrieval`` / ``settings.answer_composition``;
    their defaults reproduce the earlier hardcoded ``limit=5``
    and module-constant suggestion lists byte-for-byte.

    ``settings.cache`` is threaded into BOTH the compiler (the
    COMPILED_QUERY cache layer) and the planner (which forwards it to the
    context selector -- the SCOPED_CONTEXT cache layer). Both layers ship
    disabled by default: ``CacheSettings.compiled_query_ttl_seconds`` /
    ``scoped_context_ttl_seconds`` default to 0, each cache module's
    documented per-layer off switch, so both report ``CacheStatus.DISABLED``
    and create no entries. Enabling a layer is a pure config act
    (``CS2_AGENT_CACHE__COMPILED_QUERY_TTL_SECONDS`` /
    ``CS2_AGENT_CACHE__SCOPED_CONTEXT_TTL_SECONDS``), not a code change.
    This is the ONE wiring point: every governed surface (api, cli, mcp,
    eval runner) builds its planner through this function, so both caches
    are reachable on every planner construction path.
    """
    reconfigure_caches(settings.cache)
    if planner_factory is not None:
        return planner_factory(settings, executor)
    staged = (
        settings.semantic_registry.include_staged_metrics
        if include_staged_metrics is None
        else include_staged_metrics
    )
    return MetricPlanner(
        provider_settings=settings.provider,
        provider=provider,
        compiler=MetricSqlCompiler(
            dialect=settings.query_engine.dialect,
            include_staged_metrics=staged,
            policy=build_validation_policy(settings.validation.query),
            cache_settings=settings.cache,
        ),
        executor=executor,
        include_staged_metrics=staged,
        cache_settings=settings.cache,
        context_selector=build_context_selector(settings.policy.planner_context_selector),
        answer_composer=build_answer_composer(settings.policy.planner_answer_composer),
        scoped_context_limit=settings.retrieval.scoped_context_limit,
        team_metric_suggestions=settings.answer_composition.team_metric_suggestions,
        player_metric_suggestions=settings.answer_composition.player_metric_suggestions,
        hidden_memory_metric_suggestions=(
            settings.answer_composition.hidden_memory_metric_suggestions
        ),
        # Admission-time hostile-input gate, threaded from SecuritySettings.
        hostile_input_rejection=settings.security.hostile_input_rejection,
        hostile_input_marker_run_len=settings.security.hostile_input_marker_run_len,
        hostile_input_reject_non_ascii=settings.security.hostile_input_reject_non_ascii,
        # Thread the opaque-message text from
        # SecuritySettings instead of MetricPlanner reading the module
        # constant directly.
        generic_opaque_message=settings.security.generic_opaque_message,
    )


def metric_query_safety_error(query: MetricQuery) -> RedactedError | None:
    """Return a typed refusal error for an unsafe/unclassified ``MetricQuery``, or None.

    Single source of truth for this classification-gate check -- previously
    defined verbatim in both ``interfaces.api`` and ``interfaces.mcp``.
    """
    if query.safety_classification is SafetyClassification.SAFE_METRIC_QUERY:
        return None
    if query.safety_classification is SafetyClassification.UNSAFE:
        return unsafe_request_error("Structured queries must be classified safe_metric_query.")
    if query.safety_classification is SafetyClassification.NEEDS_CLARIFICATION:
        return clarification_required_error(
            "Structured query requires clarification before execution."
        )
    if query.safety_classification is SafetyClassification.UNCLASSIFIED:
        return unsupported_request_error(
            "Query not classified. Must go through the governed metric planner."
        )
    return unsupported_request_error("Structured query is outside the approved metric interface.")
