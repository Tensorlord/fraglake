"""Variance/dispersion (metric_type: dispersion) primitive tests."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any, Literal, cast

import pytest
from pydantic import ValidationError
from scripts.benchmarks import duckdb_governed_parity as parity

import cs2_metric_compiler as _cs2_metric_compiler_pkg
import cs2_metric_contracts as _cs2_metric_contracts_pkg
import cs2_semantic_registry as _cs2_semantic_registry_pkg
from cs2_metric_compiler.compiler import (
    MetricCompilationError,
    MetricSqlCompiler,
    compile_metric_query,
)
from cs2_metric_compiler.validator import MetricQueryValidationResult
from cs2_metric_contracts.contracts import (
    Dimension,
    MetricFilter,
    MetricQuery,
    QueryDialect,
    SafetyClassification,
    SortSpec,
    TimeWindow,
)
from cs2_semantic_registry import get_registry
from cs2_semantic_registry.registry import (
    DispersionInner,
    FormulaTemplateRef,
    Measure,
    MetricAcceptance,
    MetricComposition,
    MetricDefinition,
    MetricExample,
    SemanticMetricRegistry,
    SemanticModel,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = PROJECT_ROOT / "src"
# The cold-process determinism scripts below run WITHOUT pytest's pythonpath
# ini option, so they must insert every first-party src root explicitly.
# contracts, registry, and compiler all left src/ for their extracted
# distributions -- derive each src root from the
# imported module instead of hardcoding path literals.
CONTRACTS_SRC_ROOT = Path(_cs2_metric_contracts_pkg.__file__).resolve().parents[1]
REGISTRY_SRC_ROOT = Path(_cs2_semantic_registry_pkg.__file__).resolve().parents[1]
COMPILER_SRC_ROOT = Path(_cs2_metric_compiler_pkg.__file__).resolve().parents[1]


# ===========================================================================
# Isolated fixture registry (mirrors test_sql_compiler.py's _composed_registry
# pattern) -- kept separate from the shipped DEFAULT_SEMANTIC_MODELS so schema
# / compiler goldens here do not move when the catalog changes.
# ===========================================================================


def _dispersion_model(
    *,
    period_keys: tuple[str, ...] = ("map",),
    extra_measures: tuple[Measure, ...] = (),
) -> SemanticModel:
    return SemanticModel(
        id="player_round",
        source_view="main.evidence_views.v_player_round_combat",
        grain=("match_key", "map_partition", "round_num", "player_steam_id"),
        dimensions={
            "player": "player_name",
            "team": "team_name",
            "map": "map_name",
            "date": "match_date",
        },
        allowed_filters=("player", "team", "map", "date", "min_periods"),
        period_keys=period_keys,
        measures=(
            Measure(
                id="damage_dealt", name="Damage dealt", agg="sum", expr="damage_dealt",
                additive=True,
            ),
            Measure(id="kills", name="Kills", agg="sum", expr="kills", additive=True),
            *extra_measures,
        ),
    )


def _dispersion_metric(
    metric_id: str = "player.dispersion_fixture",
    *,
    dispersion: DispersionInner | None = None,
    window: Any = None,
    status: Literal["accepted", "staged"] = "staged",
    default_filters: tuple[str, ...] = ("min_periods >= 3",),
    allowed_filters: tuple[str, ...] = ("min_periods",),
) -> MetricDefinition:
    composition = MetricComposition(
        metric_type="dispersion",
        semantic_model="player_round",
        dispersion=dispersion
        or DispersionInner(measure="damage_dealt", period_grain="map", dispersion_fn="stddev_samp"),
    )
    return MetricDefinition(
        id=metric_id,
        name=metric_id,
        version="1",
        family="player_round_combat",
        description=f"Dispersion fixture metric {metric_id}.",
        formula_template=FormulaTemplateRef(
            template_id="player_dispersion_fixture",
            version="1",
            description="Dispersion fixture stub.",
        ),
        source_view="main.evidence_views.v_player_round_combat",
        allowed_dimensions=("player", "team"),
        allowed_filters=allowed_filters,
        default_filters=default_filters,
        grain="player_round",
        caveats=("Fixture metric; not part of the shipped catalog.",),
        examples=(MetricExample(question=f"What is {metric_id}?"),),
        acceptance=MetricAcceptance(status=status, summary="Dispersion compiler fixture."),
        composition=composition,
        window=window,
    )


def _dispersion_registry(
    *, metric: MetricDefinition | None = None, model: SemanticModel | None = None
) -> SemanticMetricRegistry:
    return SemanticMetricRegistry(
        (metric or _dispersion_metric(),),
        version="test.dispersion.v1",
        semantic_models=(model or _dispersion_model(),),
    )


def _dispersion_query(
    registry: SemanticMetricRegistry,
    metric_id: str = "player.dispersion_fixture",
    *,
    filters: list[MetricFilter] | None = None,
    sort: list[SortSpec] | None = None,
) -> MetricQuery:
    return MetricQuery(
        metric_ids=[metric_id],
        metric_versions={metric_id: "1"},
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        filters=filters or [],
        sort=sort or [],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )


# ===========================================================================
# Schema-level rejects (registry.py)
# ===========================================================================


def test_dispersion_inner_rejects_blank_measure() -> None:
    with pytest.raises(ValidationError):
        DispersionInner(measure="  ", period_grain="map", dispersion_fn="stddev_samp")


def test_dispersion_inner_rejects_blank_period_grain() -> None:
    with pytest.raises(ValidationError):
        DispersionInner(measure="damage_dealt", period_grain=" ", dispersion_fn="stddev_samp")


def test_dispersion_inner_rejects_unrendered_dispersion_fn() -> None:
    """A dispersion_fn outside the closed Literal must be rejected at the
    schema boundary before it ever reaches the compiler's fail-closed
    _render_dispersion_fn dispatch."""
    with pytest.raises(ValidationError):
        DispersionInner(
            measure="damage_dealt",
            period_grain="map",
            dispersion_fn=cast(
                Literal["stddev_samp", "stddev_pop", "coefficient_of_variation", "iqr"],
                "median",
            ),
        )


def test_metric_composition_dispersion_requires_dispersion_spec() -> None:
    with pytest.raises(ValidationError, match="requires a 'dispersion' spec"):
        MetricComposition(metric_type="dispersion", semantic_model="player_round")


@pytest.mark.parametrize(
    "field",
    ["measure", "numerator", "denominator", "expression"],
)
def test_metric_composition_dispersion_forbids_ratio_simple_derived_fields(field: str) -> None:
    kwargs = {field: "damage_dealt"}
    with pytest.raises(ValidationError, match="must not set measure, numerator, denominator"):
        MetricComposition(
            metric_type="dispersion",
            semantic_model="player_round",
            dispersion=DispersionInner(
                measure="damage_dealt", period_grain="map", dispersion_fn="stddev_samp"
            ),
            **kwargs,
        )


@pytest.mark.parametrize(
    ("metric_type", "kwargs"),
    [
        ("simple", {"measure": "damage_dealt"}),
        ("ratio", {"numerator": "damage_dealt", "denominator": "kills"}),
        ("derived", {"expression": "damage_dealt - kills"}),
    ],
)
def test_metric_composition_non_dispersion_types_forbid_stray_dispersion_field(
    metric_type: str, kwargs: dict[str, str]
) -> None:
    with pytest.raises(ValidationError, match="dispersion"):
        MetricComposition(
            metric_type=cast(Literal["simple", "ratio", "derived", "dispersion"], metric_type),
            semantic_model="player_round",
            dispersion=DispersionInner(
                measure="damage_dealt", period_grain="map", dispersion_fn="stddev_samp"
            ),
            **kwargs,
        )


def test_semantic_model_period_keys_reject_unknown_dimension() -> None:
    with pytest.raises(ValidationError, match="period_keys reference dimensions"):
        _dispersion_model(period_keys=("nonexistent_dim",))


def test_registry_rejects_dispersion_period_grain_not_in_period_keys() -> None:
    metric = _dispersion_metric(
        dispersion=DispersionInner(
            measure="damage_dealt", period_grain="date", dispersion_fn="stddev_samp"
        )
    )
    with pytest.raises(ValueError, match="is not in semantic model"):
        _dispersion_registry(metric=metric)


def test_registry_rejects_dispersion_non_additive_base_measure() -> None:
    """Fail-closed: the additive/single-model gates in _validate_composition
    apply to a dispersion's inner measure identically to "simple"."""
    model = _dispersion_model(
        extra_measures=(
            Measure(
                id="non_additive_thing",
                name="Non additive",
                agg="sum",
                expr="weird_col",
                additive=False,
                non_additive_reason="test fixture",
            ),
        )
    )
    metric = _dispersion_metric(
        dispersion=DispersionInner(
            measure="non_additive_thing", period_grain="map", dispersion_fn="stddev_samp"
        )
    )
    with pytest.raises(ValueError, match="non-additive measure"):
        _dispersion_registry(metric=metric, model=model)


def test_registry_rejects_dispersion_unknown_measure() -> None:
    metric = _dispersion_metric(
        dispersion=DispersionInner(
            measure="nonexistent_measure", period_grain="map", dispersion_fn="stddev_samp"
        )
    )
    with pytest.raises(ValueError, match="unknown measure"):
        _dispersion_registry(metric=metric)


def test_registry_rejects_iqr_dispersion_fn_when_accepted() -> None:
    metric = _dispersion_metric(
        dispersion=DispersionInner(
            measure="damage_dealt", period_grain="map", dispersion_fn="iqr"
        ),
        status="accepted",
    )
    with pytest.raises(ValueError, match="must remain staged"):
        _dispersion_registry(metric=metric)


def test_registry_accepts_iqr_dispersion_fn_when_staged() -> None:
    metric = _dispersion_metric(
        dispersion=DispersionInner(
            measure="damage_dealt", period_grain="map", dispersion_fn="iqr"
        ),
        status="staged",
    )
    registry = _dispersion_registry(metric=metric)
    resolved = registry.get_metric(metric.id, include_staged=True)
    assert resolved.composition is not None
    assert resolved.composition.dispersion is not None
    assert resolved.composition.dispersion.dispersion_fn == "iqr"


def test_dispersion_metric_constructs_cleanly() -> None:
    registry = _dispersion_registry()
    metric = registry.get_metric("player.dispersion_fixture", include_staged=True)
    assert metric.composition is not None
    assert metric.composition.metric_type == "dispersion"
    assert metric.composition.dispersion is not None
    assert metric.composition.dispersion.measure == "damage_dealt"
    assert metric.composition.dispersion.period_grain == "map"
    assert metric.composition.dispersion.dispersion_fn == "stddev_samp"


# ===========================================================================
# Compiler: synthesis, golden SQL, positive guard, dual-dialect parity
# ===========================================================================


def test_synthesize_dispersion_spec_skips_value_expression_and_sample_filters() -> None:
    registry = _dispersion_registry()
    metric = registry.get_metric("player.dispersion_fixture", include_staged=True)
    compiler = MetricSqlCompiler(registry=registry, include_staged_metrics=True)
    spec = compiler._synthesize_composed_spec(metric)
    assert spec.dispersion is not None
    assert spec.dispersion.inner_aggregation == "sum"
    assert spec.dispersion.inner_column == "damage_dealt"
    assert spec.dispersion.period_dimension == "map"
    assert spec.dispersion.dispersion_fn == "stddev_samp"
    assert spec.sample_columns == ()
    assert spec.minimum_filter_columns == {}
    assert spec.column_aggregations is None
    assert "NOT_FLAT_RENDERABLE" in spec.value_expression


def test_dispersion_positive_guard_raises_when_flat_rendered_directly() -> None:
    """THE backstop: a dispersion spec reaching the flat renderer
    directly (bypassing the _render_sql dispatch that makes this unreachable
    on the real path) must raise loud, not silently render the sentinel."""
    registry = _dispersion_registry()
    metric = registry.get_metric("player.dispersion_fixture", include_staged=True)
    compiler = MetricSqlCompiler(registry=registry, include_staged_metrics=True)
    specs = compiler._resolve_template_specs([metric])
    assert specs[0].dispersion is not None

    query = _dispersion_query(registry)
    validation = MetricQueryValidationResult(
        query=query,
        metrics=(metric,),
        metric_ids=(metric.id,),
        dimensions=("player", "team"),
        filter_fields=(),
        sort_fields=(),
        registry_checksum=registry.checksum,
    )
    with pytest.raises(MetricCompilationError, match="cannot be rendered by the flat"):
        compiler._render_flat_sql(validation, specs)


def test_dispersion_cannot_combine_with_ordered_window() -> None:
    from cs2_metric_contracts.contracts import WindowSpec

    metric = _dispersion_metric(
        window=WindowSpec(order_by=("team",), partition_by=("player",), period_grain="map"),
        default_filters=("min_periods >= 3",),
        allowed_filters=("min_periods", "recent_n_periods"),
    )
    registry = _dispersion_registry(metric=metric)
    compiler = MetricSqlCompiler(registry=registry, include_staged_metrics=True)
    resolved = registry.get_metric(metric.id, include_staged=True)
    with pytest.raises(MetricCompilationError, match="cannot combine a dispersion composition"):
        compiler._synthesize_composed_spec(resolved)


def test_dispersion_cannot_combine_multiple_metrics_in_one_query() -> None:
    metrics = (
        _dispersion_metric("player.dispersion_a"),
        _dispersion_metric("player.dispersion_b"),
    )
    registry = SemanticMetricRegistry(
        metrics, version="test.dispersion.multi.v1", semantic_models=(_dispersion_model(),)
    )
    compiler = MetricSqlCompiler(registry=registry, include_staged_metrics=True)
    resolved = [registry.get_metric(m.id, include_staged=True) for m in metrics]
    specs = compiler._resolve_template_specs(resolved)
    query = MetricQuery(
        metric_ids=[m.id for m in resolved],
        metric_versions={m.id: "1" for m in resolved},
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    validation = MetricQueryValidationResult(
        query=query,
        metrics=tuple(resolved),
        metric_ids=tuple(m.id for m in resolved),
        dimensions=("player", "team"),
        filter_fields=(),
        sort_fields=(),
        registry_checksum=registry.checksum,
    )
    with pytest.raises(MetricCompilationError, match="cannot be combined with other metrics"):
        compiler._render_sql(validation, specs)


_TRINO_GOLDEN = (
    "SELECT\n"
    "  \"player\",\n"
    "  \"team\",\n"
    "  STDDEV_SAMP(\"_dispersion_period_value\") AS \"player_adr_consistency\",\n"
    "  COUNT(*) AS \"n_periods\"\n"
    "FROM (\n"
    "SELECT\n"
    "  \"player_name\" AS \"player\",\n"
    "  \"team_name\" AS \"team\",\n"
    "  \"map_name\" AS \"_dispersion_period\",\n"
    "  SUM(\"damage_dealt\") AS \"_dispersion_period_value\"\n"
    "FROM \"main\".\"evidence_views\".\"v_player_round_combat\"\n"
    "WHERE \"match_date\" >= CAST(:p001 AS DATE)\n"
    "  AND \"match_date\" <= CAST(:p002 AS DATE)\n"
    "GROUP BY \"player_name\", \"team_name\", \"map_name\"\n"
    ") AS \"periods\"\n"
    "GROUP BY \"player\", \"team\"\n"
    "HAVING COUNT(*) >= :p003\n"
    "ORDER BY \"player_adr_consistency\" DESC\n"
    "LIMIT 25"
)

_DUCKDB_GOLDEN = _TRINO_GOLDEN.replace(
    'FROM "main"."evidence_views"."v_player_round_combat"',
    'FROM "evidence_views"."v_player_round_combat"',
)


def _real_adr_consistency_query() -> tuple[SemanticMetricRegistry, MetricQuery]:
    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.adr_consistency"],
        metric_versions={"player.adr_consistency": "1"},
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    return registry, query


def test_dispersion_compiles_trino_golden() -> None:
    _registry, query = _real_adr_consistency_query()
    result = compile_metric_query(query, dialect=QueryDialect.TRINO, include_staged_metrics=True)
    assert result.compiled_query.internal_sql.get_secret_value() == _TRINO_GOLDEN
    assert result.compiled_query.bind_parameters == {
        "p001": "2026-03-01",
        "p002": "2026-03-31",
        "p003": 3,
    }


def test_dispersion_compiles_duckdb_golden() -> None:
    _registry, query = _real_adr_consistency_query()
    result = compile_metric_query(query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True)
    assert result.compiled_query.internal_sql.get_secret_value() == _DUCKDB_GOLDEN


def test_dispersion_dual_dialect_parity_structurally_identical() -> None:
    _registry, query = _real_adr_consistency_query()
    trino = compile_metric_query(
        query, dialect=QueryDialect.TRINO, include_staged_metrics=True
    ).compiled_query.internal_sql.get_secret_value()
    duckdb = compile_metric_query(
        query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True
    ).compiled_query.internal_sql.get_secret_value()
    assert trino.replace('"main"."evidence_views"', '"evidence_views"') == duckdb


def test_dispersion_read_only_guard_regression() -> None:
    _registry, query = _real_adr_consistency_query()
    result = compile_metric_query(query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True)
    sql = result.compiled_query.internal_sql.get_secret_value()
    assert "select *" not in sql.lower()
    assert result.compiled_query.read_only is True


# ===========================================================================
# Tolerance parity (auto via _FLOAT_AGG_REDFLAG) + a genuine-diff negative
# control that must NOT be masked by that tolerance.
# ===========================================================================


def test_dispersion_sql_trips_float_agg_redflag() -> None:
    """The dispersion primitive's STDDEV_SAMP/STDDEV_POP/CV output must be
    routed to the parity harness's TOLERANCE comparison path automatically --
    no bespoke dispersion-specific carve-out required in
    scripts/benchmarks/duckdb_governed_parity.py."""
    _registry, query = _real_adr_consistency_query()
    sql = compile_metric_query(
        query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True
    ).compiled_query.internal_sql.get_secret_value()
    assert parity._FLOAT_AGG_REDFLAG.search(sql)
    assert parity._is_float_exact_safe(sql, "player_adr_consistency") is False


def test_dispersion_perturbed_stddev_diff_fails_tolerance_negative_control() -> None:
    """A genuine ~1e-3 data difference in the underlying per-period values must
    NOT be swallowed by the parity harness's tolerance (rel_tol=1e-9) even
    though STDDEV_SAMP is an order-sensitive float aggregate routed to the
    tolerance path above -- the tolerance only absorbs IEEE-754 accumulation
    noise (~1e-9 relative), not a real regression."""
    import statistics

    baseline = statistics.stdev([100.0, 200.0, 300.0])
    perturbed = statistics.stdev([100.0, 200.0, 300.3])  # ~1e-3 relative shift
    assert not parity._is_float_close(baseline, perturbed)
    # sanity: two IEEE-754-noise-level values of the SAME underlying data DO
    # compare close under the same tolerance (proves the assertion above is
    # about magnitude, not merely "any two distinct floats differ").
    assert parity._is_float_close(baseline, baseline + 1e-10)


# ===========================================================================
# Real DuckDB execution: correct stddev + single-period-NULL edge dropped by
# the outer HAVING, verified BY EXECUTION (not a static SQL-text assertion).
# ===========================================================================


def _build_fixture_connection(duckdb_module: Any, *, perturb: bool) -> Any:
    connection = duckdb_module.connect(":memory:")
    connection.execute("CREATE SCHEMA evidence_views")
    third_map_damage = 300.3 if perturb else 300
    rows = [
        # PlayerA: 3 distinct maps -> n_periods=3, passes min_periods >= 3.
        ("2026-03-05", "Mirage", "PlayerA", 100),
        ("2026-03-06", "Inferno", "PlayerA", 200),
        ("2026-03-07", "Nuke", "PlayerA", third_map_damage),
        # PlayerB: only 1 distinct map -> n_periods=1, dropped by the default
        # min_periods >= 3 guard (the single-period-NULL edge case).
        ("2026-03-08", "Mirage", "PlayerB", 500),
    ]
    selects = []
    for row_date, map_name, player_name, damage in rows:
        selects.append(
            "SELECT DATE '" + row_date + "' AS match_date, '" + map_name + "' AS map_name, "
            "'" + player_name + "' AS player_name, 'TeamA' AS team_name, "
            "'CT' AS player_side, 0 AS is_pistol_round, "
            "1 AS kills, 1 AS deaths, 0 AS assists, "
            + str(damage) + " AS damage_dealt, "
            "0 AS damage_taken, 0 AS grenade_damage, "
            "0 AS opening_kill, 0 AS opening_death, 0 AS kast_round, "
            "0 AS has_multikill, 1 AS survived, "
            "0 AS enemy_flashes, 0.0 AS enemy_flash_duration_seconds"
        )
    ddl = "CREATE VIEW evidence_views.v_player_round_combat AS\n" + "\nUNION ALL\n".join(selects)
    connection.execute(ddl)
    return connection


def _execute_adr_consistency(
    duckdb_module: Any, connection: Any
) -> Sequence[Mapping[str, Any]]:
    from cs2_analytics_agent.query_engine import _DbApiQueryClient

    _registry, query = _real_adr_consistency_query()
    result = compile_metric_query(query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True)
    sql = result.compiled_query.internal_sql.get_secret_value()
    client = _DbApiQueryClient(
        engine_name="duckdb",
        dialect=QueryDialect.DUCKDB,
        connection=connection,
        engine_version=getattr(duckdb_module, "__version__", None),
        timeout_enforced=False,
        explain_supported=False,
    )
    response = client.execute(
        sql, result.compiled_query.bind_parameters, timeout_seconds=30, max_rows=10
    )
    return list(response.rows)


def test_single_period_null_edge_dropped_by_outer_having_verified_by_execution() -> None:
    duckdb = pytest.importorskip("duckdb")
    connection = _build_fixture_connection(duckdb, perturb=False)
    try:
        rows = _execute_adr_consistency(duckdb, connection)
    finally:
        connection.close()

    players = {row["player"] for row in rows}
    assert players == {"PlayerA"}  # PlayerB (1 period) is dropped, not NULL

    assert len(rows) == 1
    row = rows[0]
    assert row["n_periods"] == 3
    assert float(row["player_adr_consistency"]) == pytest.approx(100.0)


def test_dispersion_execution_perturbed_value_produces_a_detectably_different_result() -> None:
    """Real-execution companion to the pure-python negative control above:
    perturbing one period's damage_dealt by ~1e-3 relative shifts the ACTUAL
    executed STDDEV_SAMP result by far more than the parity tolerance."""
    duckdb = pytest.importorskip("duckdb")

    connection_baseline = _build_fixture_connection(duckdb, perturb=False)
    try:
        baseline_rows = _execute_adr_consistency(duckdb, connection_baseline)
    finally:
        connection_baseline.close()

    connection_perturbed = _build_fixture_connection(duckdb, perturb=True)
    try:
        perturbed_rows = _execute_adr_consistency(duckdb, connection_perturbed)
    finally:
        connection_perturbed.close()

    baseline_value = float(baseline_rows[0]["player_adr_consistency"])
    perturbed_value = float(perturbed_rows[0]["player_adr_consistency"])
    assert not parity._is_float_close(baseline_value, perturbed_value)


# ===========================================================================
# Two-cold-process sql_hash equality (determinism across process boundaries).
# ===========================================================================

_COLD_PROCESS_SCRIPT = textwrap.dedent(
    """
    import sys
    sys.path.insert(0, {contracts_src_root!r})
    sys.path.insert(0, {registry_src_root!r})
    sys.path.insert(0, {compiler_src_root!r})
    sys.path.insert(0, {src_root!r})
    from datetime import date
    from cs2_metric_compiler.compiler import compile_metric_query
    from cs2_metric_contracts.contracts import (
        Dimension, MetricQuery, QueryDialect, SafetyClassification, TimeWindow,
    )
    from cs2_semantic_registry import get_registry

    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.adr_consistency"],
        metric_versions={{"player.adr_consistency": "1"}},
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    result = compile_metric_query(query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True)
    print(result.compiled_query.sql_hash)
    """
)


def test_sql_hash_identical_across_two_independent_cold_processes() -> None:
    script = _COLD_PROCESS_SCRIPT.format(
        src_root=str(SRC_ROOT),
        contracts_src_root=str(CONTRACTS_SRC_ROOT),
        registry_src_root=str(REGISTRY_SRC_ROOT),
        compiler_src_root=str(COMPILER_SRC_ROOT),
    )
    hashes = []
    for _ in range(2):
        completed = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            cwd=str(PROJECT_ROOT),
            timeout=60,
            check=True,
        )
        hashes.append(completed.stdout.strip())
    assert len(hashes[0]) >= 16
    assert hashes[0] == hashes[1]


# ===========================================================================
# Catalog sanity: the 3 shipped staged dispersion metrics.
# ===========================================================================


@pytest.mark.parametrize(
    "metric_id", ["player.adr_consistency", "player.kd_volatility", "player.adr_cv"]
)
def test_shipped_dispersion_metrics_are_staged_with_a_dispersion_composition(
    metric_id: str,
) -> None:
    registry = get_registry()
    metric = registry.get_metric(metric_id, include_staged=True)
    assert metric.acceptance.status == "staged"
    assert metric.composition is not None
    assert metric.composition.metric_type == "dispersion"
    assert metric.composition.dispersion is not None
    assert "min_periods >= 3" in metric.default_filters


def test_dispersion_filter_fields_constant_consistency() -> None:
    """Mirrors test_window_primitive.py's analogous consistency check: the
    dispersion primitive's reserved field names live only in compiler.py (no
    triplication needed -- registry.py / validator.py never special-case
    min_periods; it is handled generically as any other min_<x> filter)."""
    import cs2_metric_compiler.compiler as compiler_module

    assert compiler_module._DISPERSION_MIN_PERIODS_FIELD == "min_periods"
    assert compiler_module._DISPERSION_N_PERIODS_COLUMN == "n_periods"


def test_legacy_and_other_composition_types_have_no_dispersion() -> None:
    registry = get_registry()
    for metric in registry.list_metrics(include_staged=True):
        if metric.id in (
            "player.adr_consistency",
            "player.kd_volatility",
            "player.adr_cv",
        ):
            continue
        resolved = registry.get_metric(metric.id, include_staged=True)
        if resolved.composition is not None:
            assert resolved.composition.dispersion is None, metric.id
