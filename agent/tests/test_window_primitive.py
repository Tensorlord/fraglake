"""Ordered-window / last-N (recent_n_periods) primitive tests."""

from __future__ import annotations

import copy
import subprocess
import sys
import textwrap
from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

import cs2_metric_compiler as _cs2_metric_compiler_pkg
import cs2_metric_contracts as _cs2_metric_contracts_pkg
import cs2_semantic_registry as _cs2_semantic_registry_pkg
from cs2_metric_compiler.compiler import (
    MetricCompilationError,
    MetricSqlCompiler,
    compile_metric_query,
)
from cs2_metric_compiler.validator import (
    MetricQueryValidator,
    MetricValidationError,
    _is_selective_filter,
)
from cs2_metric_contracts.contracts import (
    Dimension,
    FilterOperator,
    JsonScalar,
    JsonValue,
    MetricFilter,
    MetricQuery,
    QueryDialect,
    SafetyClassification,
    SortDirection,
    TimeWindow,
    WindowScope,
    WindowSpec,
)
from cs2_semantic_registry import get_registry
from cs2_semantic_registry.catalog import DEFAULT_METRICS
from cs2_semantic_registry.registry import MetricDefinition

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


def _raw_form_last_5() -> dict[str, Any]:
    for raw in DEFAULT_METRICS:
        if raw["id"] == "player.form_last_5":
            return copy.deepcopy(raw)
    raise AssertionError("player.form_last_5 not found in DEFAULT_METRICS")


def _form_last_5_query(
    *, recent_n_periods: int | None, window_end: date = date(2026, 4, 30)
) -> MetricQuery:
    registry = get_registry()
    filters: list[MetricFilter] = []
    if recent_n_periods is not None:
        filters.append(
            MetricFilter(
                field="recent_n_periods", operator=FilterOperator.LTE, value=recent_n_periods
            )
        )
    return MetricQuery(
        metric_ids=["player.form_last_5"],
        metric_versions={"player.form_last_5": "1"},
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        filters=filters,
        time_window=TimeWindow(start=date(2026, 3, 1), end=window_end),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )


def test_window_spec_rejects_empty_order_by_and_partition_by() -> None:
    with pytest.raises(ValidationError):
        WindowSpec(order_by=(), partition_by=("player",), period_grain="map")
    with pytest.raises(ValidationError):
        WindowSpec(order_by=("date",), partition_by=(), period_grain="map")


def test_window_spec_rejects_blank_dimension_names() -> None:
    with pytest.raises(ValidationError):
        WindowSpec(order_by=("date", "   "), partition_by=("player",), period_grain="map")


def test_window_spec_defaults() -> None:
    spec = WindowSpec(order_by=("date",), partition_by=("player",), period_grain="map")
    assert spec.direction == SortDirection.DESC
    assert spec.window_scope == WindowScope.ENTITY


def test_window_and_recent_n_periods_must_be_set_together_window_without_filter() -> None:
    raw = _raw_form_last_5()
    raw["allowed_filters"] = [f for f in raw["allowed_filters"] if f != "recent_n_periods"]
    with pytest.raises(ValidationError, match="must be set together"):
        MetricDefinition.model_validate(raw)


def test_window_and_recent_n_periods_must_be_set_together_filter_without_window() -> None:
    raw = _raw_form_last_5()
    raw["window"] = None
    with pytest.raises(ValidationError, match="must be set together"):
        MetricDefinition.model_validate(raw)


def test_window_order_by_must_reference_an_allowed_dimension() -> None:
    raw = _raw_form_last_5()
    raw["window"]["order_by"] = ["nonexistent_dim"]
    with pytest.raises(ValidationError, match="not in allowed_dimensions"):
        MetricDefinition.model_validate(raw)


def test_window_partition_by_must_reference_an_allowed_dimension() -> None:
    raw = _raw_form_last_5()
    raw["window"]["partition_by"] = ["nonexistent_dim"]
    with pytest.raises(ValidationError, match="not in allowed_dimensions"):
        MetricDefinition.model_validate(raw)


def test_valid_form_last_5_metric_constructs_cleanly() -> None:
    raw = _raw_form_last_5()
    metric = MetricDefinition.model_validate(raw)
    assert metric.window is not None
    assert metric.window.order_by == ("date",)
    assert metric.window.partition_by == ("player",)
    assert "recent_n_periods" in metric.allowed_filters


def test_legacy_metrics_have_no_window() -> None:
    registry = get_registry()
    for metric in registry.list_metrics(include_staged=True):
        if metric.id == "player.form_last_5":
            continue
        resolved = registry.get_metric(metric.id, include_staged=True)
        assert resolved.window is None, metric.id


@pytest.mark.parametrize(
    "operator",
    [
        FilterOperator.GT,
        FilterOperator.GTE,
        FilterOperator.NE,
        FilterOperator.IN,
        FilterOperator.BETWEEN,
    ],
)
def test_require_window_filter_rejects_unsupported_operators(operator: FilterOperator) -> None:
    validator = MetricQueryValidator()
    value: JsonValue = [1, 2] if operator in (FilterOperator.IN, FilterOperator.BETWEEN) else 5
    metric_filter = MetricFilter(field="recent_n_periods", operator=operator, value=value)
    with pytest.raises(MetricValidationError, match="must use eq or lte"):
        validator._require_window_filter(metric_filter)


@pytest.mark.parametrize("bad_value", ["five", 5.5, True, -1, 0, 51, 1000])
def test_require_window_filter_rejects_out_of_bounds_or_non_integer_values(
    bad_value: JsonScalar,
) -> None:
    validator = MetricQueryValidator()
    metric_filter = MetricFilter(
        field="recent_n_periods", operator=FilterOperator.LTE, value=bad_value
    )
    with pytest.raises(MetricValidationError, match="integer between 1 and 50"):
        validator._require_window_filter(metric_filter)


@pytest.mark.parametrize("good_value", [1, 5, 50])
@pytest.mark.parametrize("operator", [FilterOperator.EQ, FilterOperator.LTE])
def test_require_window_filter_accepts_bounded_integers(
    good_value: int, operator: FilterOperator
) -> None:
    validator = MetricQueryValidator()
    metric_filter = MetricFilter(field="recent_n_periods", operator=operator, value=good_value)
    validator._require_window_filter(metric_filter)


def test_require_window_filter_ignores_non_window_fields() -> None:
    validator = MetricQueryValidator()
    metric_filter = MetricFilter(field="player", operator=FilterOperator.GT, value="x")
    validator._require_window_filter(metric_filter)


def test_is_selective_filter_flip_recent_n_periods_is_non_selective() -> None:
    window_filter = MetricFilter(field="recent_n_periods", operator=FilterOperator.LTE, value=5)
    assert _is_selective_filter(window_filter) is False
    ordinary_filter = MetricFilter(field="player", operator=FilterOperator.EQ, value="Kryo")
    assert _is_selective_filter(ordinary_filter) is True


def test_recent_n_periods_alone_does_not_rescue_a_broad_unbounded_scan() -> None:
    """recent_n_periods must be NON-selective: with a policy that
    makes the time window optional (require_time_window=False, mirroring the
    dashboard profile), a query with no time window, a recent_n_periods
    filter, and a limit above the unbounded-scan threshold must still be
    refused as a broad unbounded scan -- an ordinary selective filter (e.g.
    player=X) WOULD rescue such a query, so this proves recent_n_periods does
    not."""
    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.form_last_5"],
        metric_versions={"player.form_last_5": "1"},
        dimensions=[Dimension(name="player")],
        filters=[MetricFilter(field="recent_n_periods", operator=FilterOperator.LTE, value=5)],
        time_window=None,
        grain="player_round",
        limit=1000,  # above max_unbounded_result_limit (default 25)
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    from cs2_metric_compiler.validator import MetricValidationPolicy

    validator = MetricQueryValidator(
        policy=MetricValidationPolicy(require_time_window=False, max_unbounded_result_limit=25),
        include_staged_metrics=True,
    )
    with pytest.raises(MetricValidationError, match="broad unbounded scan"):
        validator.validate(query)


_TRINO_GOLDEN = (
    "SELECT\n"
    "  \"player_name\" AS \"player\",\n"
    "  \"team_name\" AS \"team\",\n"
    "  CAST(SUM(\"kills\") AS DOUBLE) / NULLIF(SUM(\"deaths\"), 0) AS \"player_form_last_n\",\n"
    "  COUNT(*) AS \"rounds\"\n"
    "FROM (\n"
    "  SELECT \"source\".*, DENSE_RANK() OVER (PARTITION BY \"player_name\" ORDER BY "
    "\"match_date\" DESC) AS \"_window_rank\"\n"
    "  FROM \"main\".\"evidence_views\".\"v_player_round_combat\" AS \"source\" WHERE "
    "\"match_date\" <= CAST(:p004 AS DATE)\n"
    ") AS \"source\"\n"
    "WHERE \"match_date\" >= CAST(:p001 AS DATE)\n"
    "  AND \"match_date\" <= CAST(:p002 AS DATE)\n"
    "  AND \"_window_rank\" <= :p003\n"
    "GROUP BY \"player_name\", \"team_name\"\n"
    "ORDER BY \"player_form_last_n\" DESC\n"
    "LIMIT 25"
)

_DUCKDB_GOLDEN = (
    "SELECT\n"
    "  \"player_name\" AS \"player\",\n"
    "  \"team_name\" AS \"team\",\n"
    "  CAST(SUM(\"kills\") AS DOUBLE) / NULLIF(SUM(\"deaths\"), 0) AS \"player_form_last_n\",\n"
    "  COUNT(*) AS \"rounds\"\n"
    "FROM (\n"
    "  SELECT \"source\".*, DENSE_RANK() OVER (PARTITION BY \"player_name\" ORDER BY "
    "\"match_date\" DESC) AS \"_window_rank\"\n"
    "  FROM \"evidence_views\".\"v_player_round_combat\" AS \"source\" WHERE "
    "\"match_date\" <= CAST(:p004 AS DATE)\n"
    ") AS \"source\"\n"
    "WHERE \"match_date\" >= CAST(:p001 AS DATE)\n"
    "  AND \"match_date\" <= CAST(:p002 AS DATE)\n"
    "  AND \"_window_rank\" <= :p003\n"
    "GROUP BY \"player_name\", \"team_name\"\n"
    "ORDER BY \"player_form_last_n\" DESC\n"
    "LIMIT 25"
)


def test_player_form_last_5_compiles_trino_golden() -> None:
    result = compile_metric_query(
        _form_last_5_query(recent_n_periods=5),
        dialect=QueryDialect.TRINO,
        include_staged_metrics=True,
    )
    assert result.compiled_query.internal_sql.get_secret_value() == _TRINO_GOLDEN
    assert result.compiled_query.bind_parameters == {
        "p001": "2026-03-01",
        "p002": "2026-04-30",
        "p003": 5,
        "p004": "2026-04-30",
    }


def test_player_form_last_5_compiles_duckdb_golden() -> None:
    result = compile_metric_query(
        _form_last_5_query(recent_n_periods=5),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
    assert result.compiled_query.internal_sql.get_secret_value() == _DUCKDB_GOLDEN


def test_dual_dialect_parity_structurally_identical_aside_from_catalog_prefix() -> None:
    trino = compile_metric_query(
        _form_last_5_query(recent_n_periods=5),
        dialect=QueryDialect.TRINO,
        include_staged_metrics=True,
    ).compiled_query.internal_sql.get_secret_value()
    duckdb = compile_metric_query(
        _form_last_5_query(recent_n_periods=5),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    ).compiled_query.internal_sql.get_secret_value()
    assert trino.replace("\"main\".\"evidence_views\"", "\"evidence_views\"") == duckdb


def test_read_only_guard_regression_select_source_star_form() -> None:
    result = compile_metric_query(
        _form_last_5_query(recent_n_periods=5),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
    sql = result.compiled_query.internal_sql.get_secret_value()
    assert "select *" not in sql.lower()
    assert "SELECT \"source\".*" in sql
    assert result.compiled_query.read_only is True


def test_window_none_leaves_legacy_source_rendering_byte_identical() -> None:
    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.kd_ratio"],
        metric_versions={"player.kd_ratio": "1"},
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 4, 1), end=date(2026, 4, 30)),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )
    result = compile_metric_query(query, dialect=QueryDialect.TRINO, include_staged_metrics=True)
    sql = result.compiled_query.internal_sql.get_secret_value()
    assert "DENSE_RANK" not in sql
    assert "_window_rank" not in sql
    # player.kd_ratio's source_view was repointed
    # from main.evidence_views.v_player_round_combat to the governed
    # main.agent.agent_player_round thin alias (a bare `SELECT *` over the same
    # view). The assertion's intent is unchanged -- window=None must still emit
    # the plain legacy source rendering with no DENSE_RANK wrap -- only the
    # expected source name moves with the repoint.
    assert "FROM \"main\".\"agent\".\"agent_player_round\"\n" in sql


def test_wrong_n_produces_a_bind_parameter_hash_mismatch() -> None:
    result_5 = compile_metric_query(
        _form_last_5_query(recent_n_periods=5),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
    result_4 = compile_metric_query(
        _form_last_5_query(recent_n_periods=4),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
    assert (
        result_5.compiled_query.internal_sql.get_secret_value()
        == result_4.compiled_query.internal_sql.get_secret_value()
    )
    assert result_5.compiled_query.bind_parameters != result_4.compiled_query.bind_parameters
    assert result_5.metadata.bind_parameter_hash != result_4.metadata.bind_parameter_hash
    assert result_5.compiled_query.sql_hash == result_4.compiled_query.sql_hash


def _build_fixture_connection(duckdb_module: Any, *, include_future_row: bool) -> Any:
    connection = duckdb_module.connect(":memory:")
    connection.execute("CREATE SCHEMA evidence_views")
    rows = [
        ("2026-04-01", 1, 1),
        ("2026-04-05", 2, 1),
        ("2026-04-10", 1, 2),
        ("2026-04-15", 3, 1),
        ("2026-04-20", 2, 2),
        ("2026-04-25", 1, 1),
    ]
    if include_future_row:
        rows.append(("2026-05-15", 100, 1))

    selects = []
    for row_date, kills, deaths in rows:
        selects.append(
            "SELECT DATE " + "\x27" + row_date + "\x27" + " AS match_date, "
            + "\x27Mirage\x27 AS map_name, "
            + "\x27Kryo\x27 AS player_name, \x27Vertex\x27 AS team_name, "
            + "\x27CT\x27 AS player_side, "
            + "0 AS is_pistol_round, "
            + str(kills) + " AS kills, " + str(deaths) + " AS deaths, 0 AS assists, "
            + "0 AS damage_dealt, 0 AS damage_taken, 0 AS grenade_damage, "
            + "0 AS opening_kill, 0 AS opening_death, 0 AS kast_round, "
            + "0 AS has_multikill, 0 AS survived, "
            + "0 AS enemy_flashes, 0.0 AS enemy_flash_duration_seconds"
        )
    ddl = "CREATE VIEW evidence_views.v_player_round_combat AS\n" + "\nUNION ALL\n".join(selects)
    connection.execute(ddl)
    return connection


def _execute_form_last_5(duckdb_module: Any, connection: Any) -> float:
    from cs2_analytics_agent.query_engine import _DbApiQueryClient

    result = compile_metric_query(
        _form_last_5_query(recent_n_periods=5, window_end=date(2026, 4, 30)),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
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
        sql,
        result.compiled_query.bind_parameters,
        timeout_seconds=30,
        max_rows=10,
    )
    assert len(response.rows) == 1
    return float(response.rows[0]["player_form_last_n"])


def test_future_dated_row_does_not_change_historical_recent_n_periods_result() -> None:
    duckdb = pytest.importorskip("duckdb")

    connection_without_future = _build_fixture_connection(duckdb, include_future_row=False)
    try:
        value_without_future = _execute_form_last_5(duckdb, connection_without_future)
    finally:
        connection_without_future.close()

    connection_with_future = _build_fixture_connection(duckdb, include_future_row=True)
    try:
        value_with_future = _execute_form_last_5(duckdb, connection_with_future)
    finally:
        connection_with_future.close()

    expected = 9 / 7
    assert value_without_future == pytest.approx(expected)
    assert value_with_future == pytest.approx(expected)
    assert value_with_future == value_without_future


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
        Dimension, FilterOperator, MetricFilter, MetricQuery, QueryDialect,
        SafetyClassification, TimeWindow,
    )
    from cs2_semantic_registry import get_registry

    registry = get_registry()
    query = MetricQuery(
        metric_ids=["player.form_last_5"],
        metric_versions={{"player.form_last_5": "1"}},
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        filters=[MetricFilter(field="recent_n_periods", operator=FilterOperator.LTE, value=5)],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 4, 30)),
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


def test_guard_field_constants_have_a_single_contracts_definition() -> None:
    """The window/min-sample guard constants are defined ONCE, in contracts.

    ``WINDOW_FILTER_FIELDS`` and ``MINIMUM_SAMPLE_FIELD_PREFIX``
    live in ``cs2_metric_contracts.contracts`` (L1); every former mirror
    (compiler.py, validator.py, registry.py) imports the same object. The
    identity (``is``) assertions are the drift guard: a re-introduced local
    copy -- even a value-identical one -- fails here.
    """
    import cs2_metric_compiler.compiler as compiler_module
    import cs2_metric_compiler.validator as validator_module
    import cs2_semantic_registry.registry as registry_module
    from cs2_metric_contracts import contracts as contracts_module

    assert compiler_module.WINDOW_FILTER_FIELDS is contracts_module.WINDOW_FILTER_FIELDS
    assert registry_module.WINDOW_FILTER_FIELDS is contracts_module.WINDOW_FILTER_FIELDS
    assert validator_module.WINDOW_FILTER_FIELDS is contracts_module.WINDOW_FILTER_FIELDS
    assert (
        compiler_module.MINIMUM_SAMPLE_FIELD_PREFIX
        is contracts_module.MINIMUM_SAMPLE_FIELD_PREFIX
    )
    assert (
        validator_module.MINIMUM_SAMPLE_FIELD_PREFIX
        is contracts_module.MINIMUM_SAMPLE_FIELD_PREFIX
    )

    # Value pins (non-vacuity: a value change in contracts turns these RED).
    window_fields = contracts_module.WINDOW_FILTER_FIELDS
    prefix = contracts_module.MINIMUM_SAMPLE_FIELD_PREFIX
    assert window_fields == frozenset({"recent_n_periods"})
    assert prefix == "min_"


def _multi_metric_query(*, metric_ids: list[str]) -> MetricQuery:
    registry = get_registry()
    return MetricQuery(
        metric_ids=metric_ids,
        metric_versions=dict.fromkeys(metric_ids, "1"),
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        filters=[MetricFilter(field="recent_n_periods", operator=FilterOperator.LTE, value=5)],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 4, 30)),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )


def test_windowed_metric_not_first_still_applies_dense_rank_wrap() -> None:
    """A windowed metric combined with a
    non-windowed metric that shares its source/grain must still render the
    DENSE_RANK wrap and window-rank filter, even when the windowed metric is
    NOT specs[0] -- proves `_render_sql` no longer keys window rendering
    exclusively off the first spec.

    No two metrics in the current registry both declare `recent_n_periods`
    in `allowed_filters` (form_last_5 is the only windowed metric today), so
    the ordinary validated public path cannot yet exercise this combination
    -- this drives `_render_sql` directly against a hand-built validation
    result, mirroring exactly what the validator would produce for such a
    query once a second windowed metric exists."""
    from cs2_metric_compiler.validator import MetricQueryValidationResult

    registry = get_registry()
    compiler = MetricSqlCompiler(registry=registry, include_staged_metrics=True)
    avg_flash = registry.get_metric("player.avg_flash_duration", include_staged=True)
    form_last_5 = registry.get_metric("player.form_last_5", include_staged=True)
    specs = compiler._resolve_template_specs([avg_flash, form_last_5])
    assert specs[0].window is None
    assert specs[1].window is not None

    query = _multi_metric_query(metric_ids=[avg_flash.id, form_last_5.id])
    validation = MetricQueryValidationResult(
        query=query,
        metrics=(avg_flash, form_last_5),
        metric_ids=(avg_flash.id, form_last_5.id),
        dimensions=("player", "team"),
        filter_fields=("recent_n_periods",),
        sort_fields=(),
        registry_checksum=registry.checksum,
    )
    sql, _, _ = compiler._render_sql(validation, specs)
    assert "DENSE_RANK() OVER" in sql
    assert '"_window_rank" <= :p' in sql


def test_multi_metric_compilation_rejects_mismatched_window_specs() -> None:
    """Combining two windowed specs with
    DIFFERENT window definitions must be refused explicitly (loud
    MetricCompilationError), not silently resolved by picking one of them."""
    registry = get_registry()
    compiler = MetricSqlCompiler(registry=registry, include_staged_metrics=True)
    # Partner metric moved from
    # player.avg_flash_duration to player.adr_consistency. An earlier change repointed
    # avg_flash_duration's source_view to the main.agent.agent_player_round
    # alias while player.form_last_5 still names
    # main.evidence_views.v_player_round_combat, so the pair now trips the
    # EARLIER shared-source-mapping guard and never reaches the window-spec
    # guard this test exists to cover. adr_consistency shares both the source
    # view and the grain with form_last_5, restoring the test's premise. The
    # assertion itself is unchanged.
    partner = registry.get_metric("player.adr_consistency", include_staged=True)
    form_last_5 = registry.get_metric("player.form_last_5", include_staged=True)
    specs = compiler._resolve_template_specs([partner, form_last_5])
    assert specs[1].window is not None
    mismatched_window = specs[1].window.model_copy(update={"partition_by": ("team",)})
    tampered_specs = (replace(specs[0], window=mismatched_window), specs[1])
    with pytest.raises(MetricCompilationError, match="single shared window spec"):
        compiler._require_template_compatibility([partner, form_last_5], tampered_specs)


def test_window_order_by_over_function_call_resolves_correct_sort_key() -> None:
    """Regression for the documented ``_OVER_CLAUSE_RE`` [^()]*
    non-nesting hole in the (now-deleted) DuckDB/Trino governed parity
    harness regex.

    Construction: the windowed source's own ``OVER (...)`` clause carries a
    TWO-column window ORDER BY where the second column resolves to a
    FUNCTION CALL (``UPPER(match_date)``, unquoted, with a nested paren) --
    while the first column stays a normal quoted dimension
    (``"map_name"``). This is the exact shape that used to defeat the
    now-deleted harness regex:

    - ``_OVER_CLAUSE_RE = re.compile(r"OVER\\s*\\([^()]*\\)")`` cannot match
      through the nested ``UPPER(...)`` paren, so it fails to strip the
      ``OVER (...)`` clause at all.
    - With the clause left unstripped, ``_ORDER_BY_RE`` (which only
      requires a quoted column immediately after ``ORDER BY``) then matches
      the window's own quoted ``"map_name"`` ORDER BY as a SECOND
      statement-level match, alongside the real trailing
      ``ORDER BY "player_form_last_n" DESC`` -- and the old
      ``_extract_order_by`` raised ``ValueError: expected exactly one
      ORDER BY ... found 2`` on exactly this SQL (verified empirically
      against the pre-fix harness code).

    A bare ``ORDER BY f(x)`` (the function call as the SOLE window sort
    column) never actually reached that ValueError under the old regex --
    ``_ORDER_BY_RE`` requires a quote immediately after "ORDER BY", so an
    unquoted function-call expression is invisible to it either way. The
    two-column construction here is the one that empirically reproduces the
    documented bug class, not just recites it.

    The NEW structural path never touches SQL text at all: it resolves the
    single LIMIT-governing sort key directly from ``_order_by_items``, so
    this nested-paren window clause cannot perturb it.
    """
    registry = get_registry()
    compiler = MetricSqlCompiler(registry=registry, include_staged_metrics=True)
    metric = registry.get_metric("player.form_last_5", include_staged=True)
    (orig_spec,) = compiler._resolve_template_specs([metric])
    assert orig_spec.window is not None

    tampered_window = orig_spec.window.model_copy(update={"order_by": ("map", "date")})
    tampered_source_columns = dict(orig_spec.source_columns or {})
    tampered_source_columns["date"] = "UPPER(match_date)"
    tampered_spec = replace(
        orig_spec, window=tampered_window, source_columns=tampered_source_columns
    )

    query = _form_last_5_query(recent_n_periods=5)
    validator = MetricQueryValidator(registry=registry, include_staged_metrics=True)
    validation = validator.validate(query)

    sql, _, sort_key = compiler._render_flat_sql(validation, (tampered_spec,))

    # Sanity: the nested-paren window ORDER BY is really present in the SQL.
    assert 'ORDER BY "map_name" DESC, UPPER(match_date) DESC' in sql
    assert 'ORDER BY "player_form_last_n" DESC' in sql

    # The structural sort key is correct regardless -- no SQL text parsing,
    # no ambiguity, no false "multiple ORDER BY" trip.
    assert sort_key == ("player_form_last_n", "DESC")
