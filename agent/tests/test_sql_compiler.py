from datetime import date
from pathlib import Path

import pytest

from cs2_metric_compiler.compiler import (
    _OBJECTIVE_SOURCE_SQL,
    _OBJECTIVE_SOURCE_SQL_DUCKDB,
    DEFAULT_TEMPLATE_REGISTRY,
    MetricCompilationError,
    MetricSqlCompiler,
    TemplateSpec,
    _validate_derived_expression,
    compile_metric_query,
)
from cs2_metric_compiler.validator import MetricValidationError
from cs2_metric_contracts.contracts import (
    Dimension,
    ErrorKind,
    FilterOperator,
    MetricFilter,
    MetricQuery,
    QueryDialect,
    SafetyClassification,
    SortDirection,
    SortSpec,
    TimeWindow,
)
from cs2_semantic_registry import get_registry
from cs2_semantic_registry.catalog import DEFAULT_METRICS
from cs2_semantic_registry.registry import (
    FormulaTemplateRef,
    Measure,
    MetricAcceptance,
    MetricComposition,
    MetricDefinition,
    MetricExample,
    SemanticMetricRegistry,
    SemanticModel,
)


def _query(
    metric_id: str,
    *,
    dimensions: list[Dimension],
    grain: str,
    filters: list[MetricFilter] | None = None,
    sort: list[SortSpec] | None = None,
) -> MetricQuery:
    registry = get_registry()
    return MetricQuery(
        metric_ids=[metric_id],
        metric_versions={metric_id: "1"},
        dimensions=dimensions,
        filters=filters or [],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain=grain,
        limit=100,
        sort=sort or [],
        registry_checksum=registry.checksum,
        # Governed-query fixture — classify SAFE explicitly (the contract
        # default is now fail-closed UNCLASSIFIED).
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )


def test_compile_opening_success_rate_snapshot() -> None:
    result = compile_metric_query(
        _query(
            "player.opening_success_rate",
            dimensions=[Dimension(name="player"), Dimension(name="team")],
            grain="player_match",
        ),
        dialect=QueryDialect.TRINO,
    )

    assert result.compiled_query.template_id == "player_opening_success_rate"
    assert result.compiled_query.dialect is QueryDialect.TRINO
    assert result.compiled_query.sql_hash == result.metadata.sql_hash
    assert result.metric_provenance.metric_ids == ["player.opening_success_rate"]
    assert result.metric_provenance.source_views == [
        "main.evidence_views.v_player_opening_metrics"
    ]
    assert result.compiled_query.internal_sql.get_secret_value() == (
        'SELECT\n'
        '  "player_name" AS "player",\n'
        '  "team_name" AS "team",\n'
        '  CAST(SUM("opening_kills") AS DOUBLE) / '
        'NULLIF(SUM("opening_attempts"), 0) AS '
        '"player_opening_success_rate",\n'
        '  SUM("player_rounds") AS "rounds_played",\n'
        '  SUM("opening_attempts") AS "opening_duel_opportunities"\n'
        'FROM "main"."evidence_views"."v_player_opening_metrics"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name", "team_name"\n'
        'HAVING SUM("player_rounds") >= :p003\n'
        '  AND SUM("opening_attempts") >= :p004\n'
        'ORDER BY "player_opening_success_rate" DESC\n'
        'LIMIT 100'
    )
    assert result.compiled_query.bind_parameters == {
        "p001": "2026-03-01",
        "p002": "2026-03-31",
        "p003": 100,
        "p004": 20,
    }


def test_compile_team_tier_filter_maps_to_own_team_rank_column() -> None:
    """A team_tier / team_world_rank filter compiles to a plain bind-param
    WHERE clause on the own-team rank columns carried by the evidence views."""
    result = compile_metric_query(
        _query(
            "player.opening_success_rate",
            dimensions=[Dimension(name="player"), Dimension(name="team")],
            grain="player_match",
            filters=[
                MetricFilter(
                    field="team_tier",
                    operator=FilterOperator.EQ,
                    value="top20",
                ),
                MetricFilter(
                    field="team_world_rank",
                    operator=FilterOperator.LTE,
                    value=150,
                ),
            ],
        ),
        dialect=QueryDialect.TRINO,
    )

    sql = result.compiled_query.internal_sql.get_secret_value()
    assert '"team_tier" = :p003' in sql
    assert '"team_world_rank" <= :p004' in sql
    assert result.compiled_query.bind_parameters["p003"] == "top20"
    assert result.compiled_query.bind_parameters["p004"] == 150


def test_compile_team_tier_filter_rejected_for_non_allowlisted_metric() -> None:
    """team_tier is gated by the registry allowlist -- a metric whose
    allowed_filters does not list it must be rejected before compilation."""
    with pytest.raises(MetricValidationError) as exc_info:
        compile_metric_query(
            _query(
                "player.combat_rating",
                dimensions=[Dimension(name="player"), Dimension(name="team")],
                grain="player_match",
                filters=[
                    MetricFilter(
                        field="team_tier",
                        operator=FilterOperator.EQ,
                        value="top20",
                    ),
                ],
            ),
            dialect=QueryDialect.TRINO,
            include_staged_metrics=True,
        )

    assert "Unsupported filters for player.combat_rating" in str(exc_info.value)
    assert exc_info.value.error.kind is ErrorKind.VALIDATION


def test_compile_player_combat_rating_uses_live_powerbi_summary_columns() -> None:
    result = compile_metric_query(
        _query(
            "player.combat_rating",
            dimensions=[Dimension(name="player"), Dimension(name="team")],
            grain="player_match",
        ),
        dialect=QueryDialect.TRINO,
        include_staged_metrics=True,
    )

    assert result.metric_provenance.source_views == [
        "main.gold_powerbi.v_match_player_summary"
    ]
    assert result.compiled_query.internal_sql.get_secret_value() == (
        'SELECT\n'
        '  "player_name" AS "player",\n'
        '  "clan_name" AS "team",\n'
        '  (0.45 * SUM("kills") + 0.35 * SUM("damage_dealt") / 100.0 '
        '- 0.20 * SUM("deaths")) / NULLIF(SUM("rounds_played"), 0) AS '
        '"player_combat_rating",\n'
        '  SUM("rounds_played") AS "rounds_played"\n'
        'FROM "main"."gold_powerbi"."v_match_player_summary"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name", "clan_name"\n'
        'HAVING SUM("rounds_played") >= :p003\n'
        'ORDER BY "player_combat_rating" DESC\n'
        'LIMIT 100'
    )


def test_compile_player_utility_flash_impact_by_map_snapshot() -> None:
    result = compile_metric_query(
        _query(
            "player.utility_flash_impact",
            dimensions=[Dimension(name="map")],
            grain="player_round",
            sort=[SortSpec(field="value", direction=SortDirection.DESC)],
        )
    )

    assert result.compiled_query.internal_sql.get_secret_value() == (
        'SELECT\n'
        '  "map_name" AS "map",\n'
        '  (SUM("enemy_flashes") + 2.0 * SUM("flash_assists")) / '
        'NULLIF(SUM("player_rounds"), 0) AS "player_utility_flash_impact",\n'
        '  SUM("player_rounds") AS "rounds_played"\n'
        'FROM "main"."evidence_views"."v_player_utility_metrics"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "map_name"\n'
        'HAVING SUM("player_rounds") >= :p003\n'
        'ORDER BY "player_utility_flash_impact" DESC\n'
        'LIMIT 100'
    )


def test_compile_clutch_win_rate_preserves_live_source_semantics() -> None:
    result = compile_metric_query(
        _query(
            "player.clutch_win_rate",
            dimensions=[
                Dimension(name="player"),
                Dimension(name="team"),
                Dimension(name="clutch_type"),
            ],
            grain="player_round",
        ),
        dialect=QueryDialect.TRINO,
    )

    sql = result.compiled_query.internal_sql.get_secret_value()

    assert result.metric_provenance.metric_ids == ["player.clutch_win_rate"]
    assert result.metric_provenance.source_views == [
        "main.evidence_views.v_player_clutching_metrics"
    ]
    assert result.compiled_query.read_only is True
    assert "FROM main.evidence_views.v_player_clutching_metrics" in sql
    assert "CROSS JOIN UNNEST" in sql
    assert "ARRAY['1v1', '1v2', '1v3', '1v4', '1v5']" in sql
    assert '"clutch_type" AS "clutch_type"' in sql
    assert 'SUM("clutches") AS "clutches"' in sql
    assert 'HAVING SUM("clutches") >= :p003' in sql
    assert result.compiled_query.bind_parameters == {
        "p001": "2026-03-01",
        "p002": "2026-03-31",
        "p003": 5,
    }


def test_compile_sniper_opening_pick_rate_preserves_live_source_semantics() -> None:
    result = compile_metric_query(
        _query(
            "player.sniper_opening_pick_rate",
            dimensions=[
                Dimension(name="player"),
                Dimension(name="team"),
                Dimension(name="weapon_class"),
            ],
            grain="player_match",
        ),
        dialect=QueryDialect.TRINO,
    )

    sql = result.compiled_query.internal_sql.get_secret_value()

    assert result.metric_provenance.metric_ids == ["player.sniper_opening_pick_rate"]
    assert result.metric_provenance.source_views == [
        "main.evidence_views.v_player_sniping_metrics"
    ]
    assert result.compiled_query.read_only is True
    assert "FROM main.evidence_views.v_player_sniping_metrics" in sql
    assert "CROSS JOIN UNNEST" in sql
    assert "ARRAY['awp', 'scoped_rifle']" in sql
    assert '"weapon_class" AS "weapon_class"' in sql
    assert 'SUM("sniper_rounds") AS "sniper_rounds"' in sql
    assert '"weapon_class" IN (:p003, :p004)' in sql
    assert 'HAVING SUM("sniper_rounds") >= :p005' in sql
    assert result.compiled_query.bind_parameters == {
        "p001": "2026-03-01",
        "p002": "2026-03-31",
        "p003": "awp",
        "p004": "scoped_rifle",
        "p005": 20,
    }


def test_compile_team_round_win_rate_by_buy_type_snapshot() -> None:
    result = compile_metric_query(
        _query(
            "team.economy_buy_conversion_rate",
            dimensions=[Dimension(name="team"), Dimension(name="buy_type")],
            grain="team_round",
            filters=[
                MetricFilter(field="buy_type", operator=FilterOperator.IN, value=["full", "eco"])
            ],
            sort=[SortSpec(field="team.economy_buy_conversion_rate", direction=SortDirection.DESC)],
        ),
        dialect=QueryDialect.DUCKDB,
    )

    assert result.compiled_query.internal_sql.get_secret_value() == (
        'SELECT\n'
        '  "team_name" AS "team",\n'
        '  "buy_type" AS "buy_type",\n'
        '  CAST(SUM("round_won") AS DOUBLE) / NULLIF(SUM(1), 0) AS '
        '"team_economy_buy_conversion_rate",\n'
        '  SUM(1) AS "rounds_played"\n'
        'FROM "agent"."agent_team_round"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        '  AND "buy_type" IN (:p003, :p004)\n'
        'GROUP BY "team_name", "buy_type"\n'
        'HAVING SUM(1) >= :p005\n'
        'ORDER BY "team_economy_buy_conversion_rate" DESC\n'
        'LIMIT 100'
    )
    assert result.compiled_query.bind_parameters == {
        "p001": "2026-03-01",
        "p002": "2026-03-31",
        "p003": "full",
        "p004": "eco",
        "p005": 20,
    }
    # DuckDB drops the `main` catalog (2-part quoted names);
    # the source_view's governed identity string keeps its `main.` prefix in
    # provenance metadata regardless of dialect (Non-Goal: no identity change).
    assert result.metric_provenance.source_views == ["main.agent.agent_team_round"]
    assert "main" not in result.compiled_query.internal_sql.get_secret_value().lower()


def test_objective_source_sql_covers_plant_defuse_and_retake_with_round_team_context() -> None:
    assert "WITH round_team_context AS (" in _OBJECTIVE_SOURCE_SQL
    assert "FROM main.gold_powerbi.v_team_round_stats" in _OBJECTIVE_SOURCE_SQL
    assert 'teams.t_team_name AS "team"' in _OBJECTIVE_SOURCE_SQL
    assert 'teams.t_team_name AS "opponent"' in _OBJECTIVE_SOURCE_SQL
    assert "'plant' AS objective_type" in _OBJECTIVE_SOURCE_SQL
    assert "'defuse' AS objective_type" in _OBJECTIVE_SOURCE_SQL
    assert "'retake' AS objective_type" in _OBJECTIVE_SOURCE_SQL
    assert 'teams.ct_team_name AS "opponent"' in _OBJECTIVE_SOURCE_SQL
    assert 'teams.ct_team_name AS "team"' in _OBJECTIVE_SOURCE_SQL
    assert 'objective.successful_plants AS objective_opportunities' in _OBJECTIVE_SOURCE_SQL
    assert 'CAST(NULL AS varchar) AS "side"' not in _OBJECTIVE_SOURCE_SQL
    assert 'CAST(NULL AS varchar) AS "opponent"' not in _OBJECTIVE_SOURCE_SQL


def test_compile_objective_conversion_supports_side_opponent_grouping_and_filters() -> None:
    result = compile_metric_query(
        _query(
            "team.objective_conversion_rate",
            dimensions=[
                Dimension(name="team"),
                Dimension(name="side"),
                Dimension(name="opponent"),
                Dimension(name="objective_type"),
            ],
            grain="team_round",
            filters=[
                MetricFilter(field="objective_type", operator=FilterOperator.EQ, value="retake"),
                MetricFilter(field="side", operator=FilterOperator.EQ, value="CT"),
                MetricFilter(field="opponent", operator=FilterOperator.EQ, value="Nimbus"),
            ],
        ),
        dialect=QueryDialect.TRINO,
    )

    sql = result.compiled_query.internal_sql.get_secret_value()

    assert result.metric_provenance.source_views == [
        "main.gold_powerbi.v_objective_events",
        "main.gold_powerbi.v_team_round_stats",
    ]
    assert '  "team" AS "team",' in sql
    assert '  "side" AS "side",' in sql
    assert '  "opponent" AS "opponent",' in sql
    assert '  "objective_type" AS "objective_type",' in sql
    assert '"objective_type" = :p003' in sql
    assert '"side" = :p004' in sql
    assert '"opponent" = :p005' in sql
    assert 'GROUP BY "team", "side", "opponent", "objective_type"' in sql
    assert "'retake' AS objective_type" in sql
    assert 'CAST(NULL AS varchar) AS "side"' not in sql
    assert 'CAST(NULL AS varchar) AS "opponent"' not in sql
    assert result.compiled_query.bind_parameters == {
        "p001": "2026-03-01",
        "p002": "2026-03-31",
        "p003": "retake",
        "p004": "CT",
        "p005": "Nimbus",
        "p006": 10,
    }


@pytest.mark.parametrize(
    ("objective_type", "side"),
    [
        ("plant", "T"),
        ("defuse", "CT"),
        ("retake", "CT"),
    ],
)
def test_compile_objective_conversion_supports_objective_type_side_filter_combinations(
    objective_type: str,
    side: str,
) -> None:
    result = compile_metric_query(
        _query(
            "team.objective_conversion_rate",
            dimensions=[Dimension(name="team"), Dimension(name="objective_type")],
            grain="team_round",
            filters=[
                MetricFilter(
                    field="objective_type",
                    operator=FilterOperator.EQ,
                    value=objective_type,
                ),
                MetricFilter(field="side", operator=FilterOperator.EQ, value=side),
            ],
        ),
        dialect=QueryDialect.TRINO,
    )

    sql = result.compiled_query.internal_sql.get_secret_value()

    assert '"objective_type" = :p003' in sql
    assert '"side" = :p004' in sql
    assert f"'{objective_type}' AS objective_type" in sql
    assert result.compiled_query.bind_parameters == {
        "p001": "2026-03-01",
        "p002": "2026-03-31",
        "p003": objective_type,
        "p004": side,
        "p005": 10,
    }


def test_compiler_rejects_raw_sql_like_metric_request() -> None:
    registry = get_registry()
    with pytest.raises(MetricValidationError) as exc_info:
        compile_metric_query(
            MetricQuery(
                metric_ids=["select * from matches"],
                grain="player_match",
                time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
                registry_checksum=registry.checksum,
                # Classify SAFE so this test still exercises the raw-SQL
                # structural rejection (not the classification gate).
                safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
            )
        )

    assert exc_info.value.error.kind is ErrorKind.UNSAFE_REQUEST


def test_compiler_renders_approved_multi_metric_query() -> None:
    base_metric = dict(DEFAULT_METRICS[1])
    sibling_metric = dict(base_metric)
    sibling_metric["id"] = "player.opening_attempt_rate"
    sibling_metric["name"] = "Opening attempt rate"
    sibling_metric["formula_template"] = {
        "template_id": "player_opening_attempt_rate",
        "version": "1",
        "description": "Opening opportunities per round.",
    }
    sibling_metric["synonyms"] = ("opening attempts",)
    registry = SemanticMetricRegistry.from_raw((base_metric, sibling_metric))
    template_registry = {
        **DEFAULT_TEMPLATE_REGISTRY,
        "player.opening_attempt_rate": TemplateSpec(
            metric_id="player.opening_attempt_rate",
            template_id="player_opening_attempt_rate",
            version="1",
            value_expression=(
                "CAST(SUM({opening_duel_opportunities}) AS DOUBLE) / "
                "NULLIF(SUM({rounds_played}), 0)"
            ),
            sample_columns=("rounds_played", "opening_duel_opportunities"),
            minimum_filter_columns={
                "min_rounds": "rounds_played",
                "min_opening_duels": "opening_duel_opportunities",
            },
        ),
    }
    query = MetricQuery(
        metric_ids=["player.opening_success_rate", "player.opening_attempt_rate"],
        metric_versions={
            "player.opening_success_rate": "1",
            "player.opening_attempt_rate": "1",
        },
        dimensions=[Dimension(name="player")],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_match",
        limit=50,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )

    result, _ = MetricSqlCompiler(
        registry=registry,
        template_registry=template_registry,
    ).compile(query)

    sql = result.compiled_query.internal_sql.get_secret_value()
    assert '"player_opening_success_rate"' in sql
    assert '"player_opening_attempt_rate"' in sql
    assert result.metric_provenance.template_ids == [
        "player_opening_success_rate",
        "player_opening_attempt_rate",
    ]


# ---------------------------------------------------------------------------
# DUCKDB dialect — catalog-drop + per-dialect source_sql templates
# ---------------------------------------------------------------------------


def test_duckdb_dialect_drops_main_catalog_for_plain_view_metrics() -> None:
    """AC1: `_quote_qualified_name`/`_render_source` drop the `main` catalog
    for DUCKDB (2-part quoted `"schema"."view"` names). Governed identity
    strings in provenance (`metric.source_view`) keep their `main.` prefix
    regardless of dialect — this is metadata, not rendered SQL (Non-Goal)."""
    opening = compile_metric_query(
        _query(
            "player.opening_success_rate",
            dimensions=[Dimension(name="player"), Dimension(name="team")],
            grain="player_match",
        ),
        dialect=QueryDialect.DUCKDB,
    )
    opening_sql = opening.compiled_query.internal_sql.get_secret_value()
    assert 'FROM "evidence_views"."v_player_opening_metrics"' in opening_sql
    assert "main" not in opening_sql.lower()
    assert opening.metric_provenance.source_views == [
        "main.evidence_views.v_player_opening_metrics"
    ]

    combat = compile_metric_query(
        _query(
            "player.combat_rating",
            dimensions=[Dimension(name="player"), Dimension(name="team")],
            grain="player_match",
        ),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
    combat_sql = combat.compiled_query.internal_sql.get_secret_value()
    assert 'FROM "gold_powerbi"."v_match_player_summary"' in combat_sql
    assert "main" not in combat_sql.lower()
    assert combat.metric_provenance.source_views == ["main.gold_powerbi.v_match_player_summary"]

    utility = compile_metric_query(
        _query(
            "player.utility_flash_impact",
            dimensions=[Dimension(name="map")],
            grain="player_round",
            sort=[SortSpec(field="value", direction=SortDirection.DESC)],
        ),
        dialect=QueryDialect.DUCKDB,
    )
    utility_sql = utility.compiled_query.internal_sql.get_secret_value()
    assert 'FROM "evidence_views"."v_player_utility_metrics"' in utility_sql
    assert "main" not in utility_sql.lower()
    assert utility.metric_provenance.source_views == [
        "main.evidence_views.v_player_utility_metrics"
    ]


def test_duckdb_dialect_uses_separate_select_list_unnest_for_clutch_and_sniping() -> None:
    """AC2: the clutch/sniping DuckDB source bodies use the DuckDB-native
    "separate SELECT-list column" idiom — `UNNEST([...]) AS a, UNNEST([...])
    AS b` — instead of Trino's multi-arg `CROSS JOIN UNNEST(arr1, arr2)`,
    which fails to bind on DuckDB (the second array argument is parsed as a
    `max_depth` argument, not a second list to zip):
        BinderException: No function matches unnest(INTEGER[], INTEGER[])
    DuckDB zips multiple same-length `UNNEST(...)` calls in the SELECT list
    positionally (verified against real DuckDB 1.4.3 during implementation).
    """
    clutch = compile_metric_query(
        _query(
            "player.clutch_win_rate",
            dimensions=[
                Dimension(name="player"),
                Dimension(name="team"),
                Dimension(name="clutch_type"),
            ],
            grain="player_round",
        ),
        dialect=QueryDialect.DUCKDB,
    )
    clutch_sql = clutch.compiled_query.internal_sql.get_secret_value()
    assert "FROM evidence_views.v_player_clutching_metrics" in clutch_sql
    assert "main" not in clutch_sql.lower()
    assert "ARRAY[" not in clutch_sql
    assert "CROSS JOIN UNNEST" not in clutch_sql
    assert "UNNEST(['1v1', '1v2', '1v3', '1v4', '1v5']) AS clutch_type" in clutch_sql
    assert "UNNEST([\n    clutch_1v1_attempts," in clutch_sql
    assert "UNNEST([\n    clutch_1v1_wins," in clutch_sql
    assert clutch.metric_provenance.source_views == [
        "main.evidence_views.v_player_clutching_metrics"
    ]

    sniping = compile_metric_query(
        _query(
            "player.sniper_opening_pick_rate",
            dimensions=[
                Dimension(name="player"),
                Dimension(name="team"),
                Dimension(name="weapon_class"),
            ],
            grain="player_match",
        ),
        dialect=QueryDialect.DUCKDB,
    )
    sniping_sql = sniping.compiled_query.internal_sql.get_secret_value()
    assert "FROM evidence_views.v_player_sniping_metrics" in sniping_sql
    assert "main" not in sniping_sql.lower()
    assert "ARRAY[" not in sniping_sql
    assert "CROSS JOIN UNNEST" not in sniping_sql
    assert "UNNEST(['awp', 'scoped_rifle']) AS weapon_class" in sniping_sql
    assert "UNNEST([awp_opening_kills, ssg08_opening_kills]) AS scoped_opening_kills" in sniping_sql
    assert sniping.metric_provenance.source_views == [
        "main.evidence_views.v_player_sniping_metrics"
    ]


def test_objective_source_sql_duckdb_drops_main_catalog_only() -> None:
    """AC2: `_OBJECTIVE_SOURCE_SQL_DUCKDB` differs from the Trino-authored
    `_OBJECTIVE_SOURCE_SQL` by catalog-prefix drop only — the round-team
    context CTE, join, and plant/defuse/retake union semantics are
    untouched."""
    assert "WITH round_team_context AS (" in _OBJECTIVE_SOURCE_SQL_DUCKDB
    assert "FROM gold_powerbi.v_team_round_stats" in _OBJECTIVE_SOURCE_SQL_DUCKDB
    assert "FROM gold_powerbi.v_objective_events AS objective" in _OBJECTIVE_SOURCE_SQL_DUCKDB
    assert "main" not in _OBJECTIVE_SOURCE_SQL_DUCKDB.lower()
    assert "'plant' AS objective_type" in _OBJECTIVE_SOURCE_SQL_DUCKDB
    assert "'defuse' AS objective_type" in _OBJECTIVE_SOURCE_SQL_DUCKDB
    assert "'retake' AS objective_type" in _OBJECTIVE_SOURCE_SQL_DUCKDB
    # Catalog-prefix drop only: restoring the `main.` prefix reproduces the
    # Trino-authored body byte-for-byte (no other semantic drift permitted).
    assert (
        _OBJECTIVE_SOURCE_SQL_DUCKDB.replace("gold_powerbi", "main.gold_powerbi")
        == _OBJECTIVE_SOURCE_SQL
    )


def test_compile_objective_conversion_rate_duckdb_drops_main_catalog() -> None:
    result = compile_metric_query(
        _query(
            "team.objective_conversion_rate",
            dimensions=[
                Dimension(name="team"),
                Dimension(name="side"),
                Dimension(name="opponent"),
                Dimension(name="objective_type"),
            ],
            grain="team_round",
            filters=[
                MetricFilter(field="objective_type", operator=FilterOperator.EQ, value="retake"),
                MetricFilter(field="side", operator=FilterOperator.EQ, value="CT"),
            ],
        ),
        dialect=QueryDialect.DUCKDB,
    )
    sql = result.compiled_query.internal_sql.get_secret_value()
    assert "main" not in sql.lower()
    assert "ARRAY[" not in sql
    assert "CROSS JOIN UNNEST" not in sql
    assert "FROM gold_powerbi.v_objective_events AS objective" in sql
    assert "FROM gold_powerbi.v_team_round_stats" in sql
    assert result.metric_provenance.source_views == [
        "main.gold_powerbi.v_objective_events",
        "main.gold_powerbi.v_team_round_stats",
    ]


def test_trino_and_clickhouse_stay_catalog_prefixed_after_duckdb_addition() -> None:
    """AC1: TRINO/CLICKHOUSE rendering must be BYTE-UNCHANGED by the DUCKDB
    catalog-drop addition. Checked for both dialects across every rendering
    path touched by this task: a plain 3-part view (`_quote_qualified_name`)
    and both source_sql templates that gained a DuckDB-only override (clutch,
    sniping) — proving `source_sql_for_dialect` falls back to the original
    Trino-authored body unchanged when no override exists for the dialect.
    """
    opening_query = _query(
        "player.opening_success_rate",
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        grain="player_match",
    )
    clutch_query = _query(
        "player.clutch_win_rate",
        dimensions=[
            Dimension(name="player"),
            Dimension(name="team"),
            Dimension(name="clutch_type"),
        ],
        grain="player_round",
    )
    sniping_query = _query(
        "player.sniper_opening_pick_rate",
        dimensions=[
            Dimension(name="player"),
            Dimension(name="team"),
            Dimension(name="weapon_class"),
        ],
        grain="player_match",
    )

    for dialect, quote in ((QueryDialect.TRINO, '"'), (QueryDialect.CLICKHOUSE, "`")):
        opening_sql = compile_metric_query(
            opening_query, dialect=dialect
        ).compiled_query.internal_sql.get_secret_value()
        assert (
            f"FROM {quote}main{quote}.{quote}evidence_views{quote}."
            f"{quote}v_player_opening_metrics{quote}"
        ) in opening_sql

        clutch_sql = compile_metric_query(
            clutch_query, dialect=dialect
        ).compiled_query.internal_sql.get_secret_value()
        assert "FROM main.evidence_views.v_player_clutching_metrics" in clutch_sql
        assert "CROSS JOIN UNNEST" in clutch_sql
        assert "ARRAY['1v1', '1v2', '1v3', '1v4', '1v5']" in clutch_sql

        sniping_sql = compile_metric_query(
            sniping_query, dialect=dialect
        ).compiled_query.internal_sql.get_secret_value()
        assert "FROM main.evidence_views.v_player_sniping_metrics" in sniping_sql
        assert "CROSS JOIN UNNEST" in sniping_sql
        assert "ARRAY['awp', 'scoped_rifle']" in sniping_sql


def test_duckdb_dialect_compiles_all_registry_metrics_without_main_or_trino_only_constructs() -> (
    None
):
    """OBSERVABLE OUTCOME: `compile_metric_query(dialect=DUCKDB)`
    over ALL accepted+staged metrics yields SQL with no `main` catalog
    reference and no Trino-only `ARRAY[`/`CROSS JOIN UNNEST` construct."""
    registry = get_registry()
    for raw in DEFAULT_METRICS:
        metric_id = raw["id"]
        dims = [Dimension(name=name) for name in raw["allowed_dimensions"][:2]]
        query = MetricQuery(
            metric_ids=[metric_id],
            metric_versions={metric_id: raw["version"]},
            dimensions=dims,
            time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
            grain=raw["grain"],
            limit=100,
            registry_checksum=registry.checksum,
            safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
        )
        result = compile_metric_query(
            query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True
        )
        sql = result.compiled_query.internal_sql.get_secret_value()
        assert "main" not in sql.lower(), f"{metric_id}: unexpected `main` catalog in DUCKDB SQL"
        assert "ARRAY[" not in sql, f"{metric_id}: unexpected Trino ARRAY[ in DUCKDB SQL"
        assert "CROSS JOIN UNNEST" not in sql, f"{metric_id}: unexpected CROSS JOIN UNNEST"


def test_entry_success_rate_duckdb_compiles_clean_but_is_compile_only() -> None:
    """AC3 carve-out: `player.entry_success_rate` (catalog.py:128) points at
    `main.evidence_views.v_player_entry_attempts`, a pre-existing orphan view
    that exists nowhere (tracked as separate follow-up work; this view is
    NOT authored here). It must still compile clean for DUCKDB but is
    never executed against a fixture.

    RECONCILED: the metric's `acceptance.known_broken` annotation
    (catalog.py) now formally documents this same fact (source view absent on
    every engine, metric never ran live). This hard-coded compile-only carve-out
    is intentionally KEPT rather than removed — the DuckDB execute gate below
    has no fixture view for `v_player_entry_attempts` and authoring one (or the
    real production view) is explicitly out of scope here. See
    `test_entry_success_rate_known_broken_annotation_matches_execute_gate_carveout`
    for the pinned relationship between the annotation and this carve-out.
    """
    result = compile_metric_query(
        _query(
            "player.entry_success_rate",
            dimensions=[Dimension(name="player"), Dimension(name="team")],
            grain="player_round",
        ),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
    sql = result.compiled_query.internal_sql.get_secret_value()
    assert "main" not in sql.lower()
    assert "ARRAY[" not in sql
    assert "CROSS JOIN UNNEST" not in sql
    assert 'FROM "evidence_views"."v_player_entry_attempts"' in sql
    assert result.metric_provenance.source_views == ["main.evidence_views.v_player_entry_attempts"]


def test_duckdb_execute_gate_runs_every_executable_metric_against_real_duckdb() -> None:
    """AC3 EXECUTE-GATE: every accepted+staged metric's DUCKDB-compiled SQL
    (except the `player.entry_success_rate` carve-out above) actually
    EXECUTES against a real in-memory DuckDB connection with tiny 2-part
    fixture views (`schema.view`, no `main` catalog) — through the exact
    production execution path used by `DuckDbQueryClient`
    (`_DbApiQueryClient.execute` -> `_limit_sql` + `_to_qmark_parameters` ->
    real `cursor.execute`/`fetchmany`). This is a real DuckDB round trip, not
    a mocked engine or a static-only assertion.

    NOTE: `player.entry_success_rate` is omitted from
    `_DUCKDB_EXECUTE_GATE_METRIC_DIMENSIONS` below on purpose, not merely
    because it is `staged` (`player.combat_rating` is also staged and DOES
    run through this gate). It is omitted because its `source_view`
    (`main.evidence_views.v_player_entry_attempts`) does not exist on any
    engine, so there is no fixture view to execute it against here. This is
    a hard carve-out that cannot be generically derived from
    `acceptance.status` alone — it is pinned to `acceptance.known_broken`
    instead; see the reconciliation test below.
    """
    duckdb = pytest.importorskip("duckdb")
    from cs2_analytics_agent.query_engine import _DbApiQueryClient

    Path(_DUCKDB_EXECUTE_GATE_TMP_DIR).mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(":memory:")
    connection.execute("SET memory_limit='512MB'")
    connection.execute(f"SET temp_directory='{_DUCKDB_EXECUTE_GATE_TMP_DIR}'")
    connection.execute("CREATE SCHEMA evidence_views")
    connection.execute("CREATE SCHEMA gold_powerbi")
    connection.execute("CREATE SCHEMA agent")  # Thin agent-marts alias views
    for statement in _DUCKDB_EXECUTE_GATE_FIXTURE_VIEWS:
        connection.execute(statement)

    client = _DbApiQueryClient(
        engine_name="duckdb",
        dialect=QueryDialect.DUCKDB,
        connection=connection,
        engine_version=getattr(duckdb, "__version__", None),
        timeout_enforced=False,
        explain_supported=False,
    )

    metrics_by_id = {raw["id"]: raw for raw in DEFAULT_METRICS}
    executed_metric_ids: list[str] = []
    try:
        for metric_id, dimension_names in _DUCKDB_EXECUTE_GATE_METRIC_DIMENSIONS.items():
            raw = metrics_by_id[metric_id]
            query = _query(
                metric_id,
                dimensions=[Dimension(name=name) for name in dimension_names],
                grain=raw["grain"],
            )
            compiled_result = compile_metric_query(
                query, dialect=QueryDialect.DUCKDB, include_staged_metrics=True
            )
            sql = compiled_result.compiled_query.internal_sql.get_secret_value()
            assert "main" not in sql.lower(), metric_id
            assert "ARRAY[" not in sql, metric_id
            assert "CROSS JOIN UNNEST" not in sql, metric_id

            response = client.execute(
                sql,
                compiled_result.compiled_query.bind_parameters,
                timeout_seconds=30,
                max_rows=50,
            )
            # A real DuckDB round trip happened — `rows` is a list with >=1 row,
            # confirming the query binds and produces results through the
            # production execution path (_DbApiQueryClient.execute ->
            # _limit_sql + _to_qmark_parameters -> real cursor.execute/fetchmany).
            assert isinstance(response.rows, list), metric_id
            row_count = len(response.rows)
            assert row_count > 0, f"{metric_id}: expected >=1 row, got {row_count}"
            executed_metric_ids.append(metric_id)
    finally:
        connection.close()

    assert executed_metric_ids == list(_DUCKDB_EXECUTE_GATE_METRIC_DIMENSIONS)
    # every accepted+staged metric except the known-broken compile-only carve-out
    # (player.entry_success_rate — see acceptance.known_broken) ran for real
    assert set(executed_metric_ids) | {"player.entry_success_rate"} == {
        raw["id"] for raw in DEFAULT_METRICS
    }


def test_entry_success_rate_known_broken_annotation_matches_execute_gate_carveout() -> None:
    """Reconciliation: pin the relationship between the catalog's
    machine-legible `known_broken` annotation and the hard-coded DuckDB
    execute-gate carve-out above, so the two cannot silently drift apart.

    Disposition: RETIRE (not author). `player.entry_success_rate`'s
    `source_view` (`main.evidence_views.v_player_entry_attempts`) exists on
    neither Trino nor DuckDB and the metric has never executed live. Authoring
    the view would require the full metric-acceptance lifecycle (a stable
    view in the shared SSOT dir + a Trino equivalent + cross-engine live
    execution + eval evidence + registry/docs updates) which is out of scope
    here. The metric definition is kept (reversible) and flagged broken rather
    than deleted or silently promoted.

    If this metric is ever added to `_DUCKDB_EXECUTE_GATE_METRIC_DIMENSIONS`
    (i.e. a real fixture/production view is authored), `acceptance.known_broken`
    must be flipped back to `False` in the same change, or this test will fail.
    """
    registry = get_registry()
    metric = registry.get_metric("player.entry_success_rate", include_staged=True)

    assert metric.acceptance.known_broken is True
    assert metric.acceptance.known_broken_reason
    assert "v_player_entry_attempts" in metric.acceptance.known_broken_reason
    # the hard-coded execute-gate carve-out is exactly the known-broken metric
    assert metric.id not in _DUCKDB_EXECUTE_GATE_METRIC_DIMENSIONS
    known_broken_ids = {
        raw["id"]
        for raw in DEFAULT_METRICS
        if raw.get("acceptance", {}).get("known_broken")
    }
    assert known_broken_ids == {"player.entry_success_rate"}
    assert known_broken_ids.isdisjoint(_DUCKDB_EXECUTE_GATE_METRIC_DIMENSIONS)


_DUCKDB_EXECUTE_GATE_TMP_DIR = str(Path(__file__).resolve().parents[1] / "tmp_duckdb")

_DUCKDB_EXECUTE_GATE_FIXTURE_VIEWS: tuple[str, ...] = (
    """
    CREATE VIEW gold_powerbi.v_match_player_summary AS
    SELECT
      DATE '2026-03-05' AS match_date, 'Mirage' AS map_name, 'M1' AS match_id,
      'Kryo' AS player_name, 'Vertex' AS clan_name,
      2200 AS damage_dealt, 22 AS kills, 14 AS deaths, 100 AS rounds_played
    """,
    """
    CREATE VIEW gold_powerbi.v_objective_events AS
    SELECT
      DATE '2026-03-05' AS match_date, 'M1' AS match_id, 'Mirage' AS map_name,
      'M1' AS map_partition, 1 AS round_num, 'A' AS bomb_site,
      12 AS plant_attempts, 8 AS successful_plants,
      10 AS defuse_attempts, 6 AS successful_defuses
    """,
    """
    CREATE VIEW gold_powerbi.v_team_round_stats AS
    SELECT 'M1' AS match_id, 'M1' AS map_partition, 1 AS round_num,
           'T' AS team_side, 'Vertex' AS team_name
    UNION ALL
    SELECT 'M1' AS match_id, 'M1' AS map_partition, 1 AS round_num,
           'CT' AS team_side, 'Nimbus' AS team_name
    """,
    """
    CREATE VIEW evidence_views.v_player_opening_metrics AS
    SELECT
      DATE '2026-03-05' AS match_date, 'M1' AS event_name, 'Mirage' AS map_name,
      'Vertex' AS team_name, 'Kryo' AS player_name, 'CT' AS player_side,
      -- Own-team HLTV rank columns, mirroring the real view's
      -- carry-through of the agent_team_rank_asof bridge columns.
      'top20' AS team_tier, 5 AS team_world_rank,
      100 AS player_rounds, 15 AS opening_kills, 25 AS opening_attempts
    """,
    """
    CREATE VIEW evidence_views.v_player_trading_metrics AS
    SELECT
      DATE '2026-03-05' AS match_date, 'M1' AS event_name, 'Mirage' AS map_name,
      'Vertex' AS team_name, 'Kryo' AS player_name, 'CT' AS player_side,
      'top20' AS team_tier, 5 AS team_world_rank,
      100 AS player_rounds, 12 AS trade_kills, 25 AS traded_teammate_events
    """,
    """
    CREATE VIEW evidence_views.v_player_clutching_metrics AS
    SELECT
      DATE '2026-03-05' AS match_date, 'M1' AS event_name, 'Mirage' AS map_name,
      'Vertex' AS team_name, 'Kryo' AS player_name, 'CT' AS player_side,
      'top20' AS team_tier, 5 AS team_world_rank,
      6 AS clutch_1v1_attempts, 5 AS clutch_1v2_attempts, 0 AS clutch_1v3_attempts,
      0 AS clutch_1v4_attempts, 0 AS clutch_1v5_attempts,
      3 AS clutch_1v1_wins, 2 AS clutch_1v2_wins, 0 AS clutch_1v3_wins,
      0 AS clutch_1v4_wins, 0 AS clutch_1v5_wins
    """,
    """
    CREATE VIEW evidence_views.v_player_sniping_metrics AS
    SELECT
      DATE '2026-03-05' AS match_date, 'M1' AS event_name, 'Mirage' AS map_name,
      'Vertex' AS team_name, 'Kryo' AS player_name, 'CT' AS player_side,
      'top20' AS team_tier, 5 AS team_world_rank,
      100 AS player_rounds, 8 AS awp_opening_kills, 2 AS ssg08_opening_kills
    """,
    """
    CREATE VIEW evidence_views.v_player_utility_metrics AS
    SELECT
      DATE '2026-03-05' AS match_date, 'M1' AS event_name, 'Mirage' AS map_name,
      'Vertex' AS team_name, 'Kryo' AS player_name, 'CT' AS player_side,
      'top20' AS team_tier, 5 AS team_world_rank,
      100 AS player_rounds, 15 AS enemy_flashes, 8 AS flash_assists
    """,
    """
    CREATE VIEW evidence_views.v_pistol_followup AS
    SELECT
      DATE '2026-03-05' AS match_date, 'M1' AS match_id, 'Mirage' AS map_name,
      'Vertex' AS team_name, 'Nimbus' AS opponent_name, 'CT' AS pistol_side,
      5 AS wins_next_3_total, 6 AS followup_rounds_available
    """,
    # player_round semantic-model view. Two rounds so COUNT(*) and the
    # SUM measures aggregate to non-trivial values; deaths>0 so the ratio metrics
    # return real (non-NULL) numbers through the real DuckDB round trip.
    # Two MORE rows on DISTINCT maps (Inferno, Nuke) so Kryo has 3
    # distinct map periods -- the dispersion primitive's default min_periods >= 3
    # guard needs >=3 periods to return a row at all through this real
    # DuckDB round trip.
    """
    CREATE VIEW evidence_views.v_player_round_combat AS
    SELECT
      DATE '2026-03-05' AS match_date, 'Mirage' AS map_name,
      'Kryo' AS player_name, 'Vertex' AS team_name, 'CT' AS player_side,
      0 AS is_pistol_round,
      2 AS kills, 1 AS deaths, 1 AS assists,
      150 AS damage_dealt, 90 AS damage_taken, 20 AS grenade_damage,
      1 AS opening_kill, 0 AS opening_death, 1 AS kast_round,
      1 AS has_multikill, 1 AS survived,
      3 AS enemy_flashes, 5.4 AS enemy_flash_duration_seconds
    UNION ALL
    SELECT
      DATE '2026-03-06' AS match_date, 'Mirage' AS map_name,
      'Kryo' AS player_name, 'Vertex' AS team_name, 'T' AS player_side,
      0 AS is_pistol_round,
      1 AS kills, 1 AS deaths, 0 AS assists,
      80 AS damage_dealt, 100 AS damage_taken, 0 AS grenade_damage,
      0 AS opening_kill, 1 AS opening_death, 1 AS kast_round,
      0 AS has_multikill, 0 AS survived,
      2 AS enemy_flashes, 3.1 AS enemy_flash_duration_seconds
    UNION ALL
    SELECT
      DATE '2026-03-10' AS match_date, 'Inferno' AS map_name,
      'Kryo' AS player_name, 'Vertex' AS team_name, 'CT' AS player_side,
      0 AS is_pistol_round,
      3 AS kills, 2 AS deaths, 1 AS assists,
      200 AS damage_dealt, 120 AS damage_taken, 10 AS grenade_damage,
      1 AS opening_kill, 0 AS opening_death, 1 AS kast_round,
      1 AS has_multikill, 1 AS survived,
      4 AS enemy_flashes, 4.0 AS enemy_flash_duration_seconds
    UNION ALL
    SELECT
      DATE '2026-03-15' AS match_date, 'Nuke' AS map_name,
      'Kryo' AS player_name, 'Vertex' AS team_name, 'T' AS player_side,
      0 AS is_pistol_round,
      1 AS kills, 2 AS deaths, 2 AS assists,
      100 AS damage_dealt, 140 AS damage_taken, 0 AS grenade_damage,
      0 AS opening_kill, 1 AS opening_death, 0 AS kast_round,
      0 AS has_multikill, 0 AS survived,
      1 AS enemy_flashes, 2.0 AS enemy_flash_duration_seconds
    """,
    """
    CREATE VIEW evidence_views.v_team_round_combat AS
    SELECT
      DATE '2026-03-05' AS match_date,
      CONCAT('M', 1 + ROW_NUMBER() OVER ()) AS match_id,
      'Mirage' AS map_name,
      'Vertex' AS team_name, 'Nimbus' AS opponent_name, 'CT' AS team_side,
      1 AS round_won, 'full' AS buy_type,
      -- Opponent-tier bridge columns, mirroring the LEFT JOIN onto
      -- gold.agent_team_rank_asof that the real agent_team_round view carries
      -- (see dashboards/sql/evidence_views_duckdb/agent_team_round.sql) -- lets
      -- the DUCKDB execute-gate below actually group team.combat_round_win_rate
      -- / team.economy_buy_conversion_rate by opponent_tier, not just compile it.
      'top10' AS opponent_tier, 8 AS opponent_world_rank
    FROM (
      SELECT 1 FROM (
        VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),
               (11),(12),(13),(14),(15),(16),(17),(18),(19),(20),
               (21),(22),(23),(24),(25),(26),(27),(28),(29),(30),
               (31),(32),(33),(34),(35),(36),(37),(38),(39),(40),
               (41),(42),(43),(44),(45),(46),(47),(48),(49),(50),
               (51),(52),(53),(54),(55),(56),(57),(58),(59),(60),
               (61),(62),(63),(64),(65),(66),(67),(68),(69),(70),
               (71),(72),(73),(74),(75),(76),(77),(78),(79),(80),
               (81),(82),(83),(84),(85),(86),(87),(88),(89),(90),
               (91),(92),(93),(94),(95),(96),(97),(98),(99),(100)
      ) AS t(n)
    )
    """,
    # Thin agent-marts alias views over the two fixture views above --
    # mirrors the real dashboards/sql/evidence_views_duckdb/agent_*.sql shape, so
    # the DUCKDB execute-gate below (which now compiles player.* / team.combat_*
    # metrics against agent.agent_player_round / agent.agent_team_round now that
    # source_view points at them) has something real to execute against.
    """
    CREATE VIEW agent.agent_player_round AS
    SELECT * FROM evidence_views.v_player_round_combat
    """,
    """
    CREATE VIEW agent.agent_team_round AS
    SELECT * FROM evidence_views.v_team_round_combat
    """,
    # agent_team_map outcome-mart fixture -- three decided maps for the
    # same team/opponent pair (>= the min_maps_decided >= 3 / min_pistols_played >=
    # 6 default filters on the staged team_map ratio metrics) so the team_map
    # semantic-model measures (maps_played, maps_won, maps_decided,
    # rounds_for/against(_decided), won_first/second_half, pistols_played/won) all
    # aggregate to non-trivial, non-NULL values through the real DuckDB round trip.
    """
    CREATE VIEW agent.agent_team_map AS
    SELECT
      DATE '2026-03-05' AS match_date, 'M1' AS event_name, 'Mirage' AS map_name,
      'Vertex' AS team_name, 'Nimbus' AS opponent_name,
      1 AS map_won, 1 AS map_decided,
      16 AS rounds_for, 10 AS rounds_against,
      16 AS rounds_for_decided, 10 AS rounds_against_decided,
      1 AS won_first_half, 0 AS won_second_half,
      2 AS pistols_played, 1 AS pistols_won,
      'top10' AS opponent_tier, 8 AS opponent_world_rank
    UNION ALL
    SELECT
      DATE '2026-03-06' AS match_date, 'M1' AS event_name, 'Inferno' AS map_name,
      'Vertex' AS team_name, 'Nimbus' AS opponent_name,
      0 AS map_won, 1 AS map_decided,
      9 AS rounds_for, 16 AS rounds_against,
      9 AS rounds_for_decided, 16 AS rounds_against_decided,
      0 AS won_first_half, 1 AS won_second_half,
      2 AS pistols_played, 1 AS pistols_won,
      'top10' AS opponent_tier, 8 AS opponent_world_rank
    UNION ALL
    SELECT
      DATE '2026-03-07' AS match_date, 'M1' AS event_name, 'Ancient' AS map_name,
      'Vertex' AS team_name, 'Nimbus' AS opponent_name,
      1 AS map_won, 1 AS map_decided,
      16 AS rounds_for, 12 AS rounds_against,
      16 AS rounds_for_decided, 12 AS rounds_against_decided,
      1 AS won_first_half, 1 AS won_second_half,
      2 AS pistols_played, 2 AS pistols_won,
      'top10' AS opponent_tier, 8 AS opponent_world_rank
    """,
)

# NOTE: `player.entry_success_rate` is deliberately absent from this dict.
# Its source_view (`main.evidence_views.v_player_entry_attempts`)
# does not exist on any engine and there is no fixture view for it below, so
# it cannot be executed. This is pinned to the catalog's
# `acceptance.known_broken` annotation by
# test_entry_success_rate_known_broken_annotation_matches_execute_gate_carveout.
# Do not add a fixture view here just to make this metric "pass" — that would
# fabricate coverage for a metric this task explicitly retires rather than
# authors. Only remove the omission once a real view is authored (out of
# scope here) and `acceptance.known_broken` is flipped to `False`.
_DUCKDB_EXECUTE_GATE_METRIC_DIMENSIONS: dict[str, list[str]] = {
    "player.combat_rating": ["player", "team"],
    "player.opening_success_rate": ["player", "team"],
    "player.trade_success_rate": ["player", "team"],
    "player.clutch_win_rate": ["player", "team", "clutch_type"],
    "player.sniper_opening_pick_rate": ["player", "team", "weapon_class"],
    "player.utility_flash_impact": ["player", "team"],
    "team.pistol_follow_up_conversion_rate": ["team", "opponent"],
    # opponent_tier is exercised alongside the pre-existing dimensions
    # here (not swapped in) so this single gate run still covers both the
    # original team/opponent grouping AND a real GROUP BY over the opponent_tier
    # column added to the v_team_round_combat fixture above -- the column that
    # source_view=main.agent.agent_team_round carries via the real LEFT JOIN onto
    # gold.agent_team_rank_asof, previously only exercised on the team_map side
    # (team.map_win_rate_vs_tier below), not on team_round metrics.
    "team.combat_round_win_rate": ["team", "opponent", "opponent_tier"],
    "team.economy_buy_conversion_rate": ["team", "buy_type", "opponent_tier"],
    "team.objective_conversion_rate": ["team", "opponent", "side", "objective_type"],
    # The staged composed player_round metrics execute for
    # real against the v_player_round_combat fixture view above (simple / ratio /
    # derived + a COUNT(*) rounds guard), through the same DuckDB round trip.
    "player.kd_ratio": ["player", "team"],
    "player.kda_ratio": ["player", "team"],
    "player.kast": ["player", "team"],
    "player.adr": ["player", "team"],
    "player.damage_per_kill": ["player", "team"],
    "player.opening_kill_share": ["player", "team"],
    "player.multikill_rate": ["player", "team"],
    "player.survival_rate": ["player", "team"],
    "player.kills": ["player", "team"],
    "player.deaths": ["player", "team"],
    "player.assists": ["player", "team"],
    "player.kd_diff": ["player", "team"],
    "player.damage_taken_per_round": ["player", "team"],
    # Phase-1b: the flash-duration ratio executes for real against the
    # two additive flash columns added to the v_player_round_combat fixture above.
    "player.avg_flash_duration": ["player", "team"],
    # The new team_map composed metrics execute for real against the
    # agent.agent_team_map fixture above (simple count / 4 ratios / 1 derived).
    "team.maps_played": ["team"],
    "team.map_win_rate": ["team", "opponent"],
    "team.round_win_rate_per_map": ["team", "opponent"],
    "team.first_half_win_rate": ["team", "opponent"],
    "team.second_half_win_rate": ["team", "opponent"],
    "team.pistol_round_win_rate": ["team", "opponent"],
    # Opponent-tier bridge: staged team.map_win_rate_vs_tier executes
    # for real against the opponent_tier / opponent_world_rank columns added to
    # the agent.agent_team_map fixture above.
    "team.map_win_rate_vs_tier": ["team", "opponent_tier"],
    # The ordered-window / last-N primitive's first consumer. The
    # DENSE_RANK wrap executes for real even with no recent_n_periods filter
    # supplied (the wrap is unconditional on metric.window, independent of
    # whether the query happens to filter on the rank column).
    "player.form_last_5": ["player", "team"],
    # The dispersion primitive's first consumers. Kryo has 3 distinct
    # map periods in the fixture above, so the default min_periods >= 3 outer
    # HAVING guard passes and a real row comes back through the two-level SQL.
    "player.adr_consistency": ["player", "team"],
    "player.kd_volatility": ["player", "team"],
    "player.adr_cv": ["player", "team"],
}


# ===========================================================================
# Composition -> TemplateSpec resolver + generalized agg emit (C1)
#
# Proves the compiler with STAGED composed metrics over an in-test `player_round`
# semantic-model FIXTURE (kept isolated from the shipped DEFAULT_SEMANTIC_MODELS
# so these goldens do not move when the catalog changes; the real player_round
# model now ships and is covered by the tests further below).
# Covers: simple / ratio / derived compilation in both dialects, a
# count_distinct measure rendering COUNT(DISTINCT ...), the generalized
# sample-column + HAVING agg emit (a round COUNT(*) guard), the compile-time
# derived-grammar (nesting + arity) gate, and cross-recompile hash determinism.
# ===========================================================================


def _player_round_model() -> SemanticModel:
    """In-test `player_round` semantic model fixture (not shipped)."""
    return SemanticModel(
        id="player_round",
        source_view="main.evidence_views.v_player_round_combat",
        grain=("match_key", "map_partition", "round_num", "player_steam_id"),
        dimensions={
            "player": "player_name",
            "team": "team_name",
            "side": "player_side",
            "map": "map_name",
            "date": "match_date",
        },
        allowed_filters=("player", "team", "side", "map", "min_rounds"),
        measures=(
            Measure(id="kills", name="Kills", agg="sum", expr="kills", additive=True),
            Measure(id="deaths", name="Deaths", agg="sum", expr="deaths", additive=True),
            # id != expr: proves the measure-id -> physical-expr indirection.
            Measure(
                id="opening_kills",
                name="Opening kills",
                agg="sum",
                expr="opening_kill",
                additive=True,
            ),
            # count measure -> COUNT(*) (the round denominator); its `expr` ("1")
            # is intentionally discarded by the COUNT(*) form.
            Measure(id="rounds", name="Rounds", agg="count", expr="1", additive=True),
            # count_distinct measure -> COUNT(DISTINCT expr). Marked additive here
            # only so it may enter a composition in this rendering fixture; the real
            # additivity policy for distinct counts is a modeling decision.
            Measure(
                id="matches",
                name="Distinct matches",
                agg="count_distinct",
                expr="match_key",
                additive=True,
            ),
        ),
    )


def _composed_metric(
    metric_id: str,
    template_id: str,
    composition: MetricComposition,
    *,
    allowed_dimensions: tuple[str, ...] = ("player", "team", "map", "side"),
    allowed_filters: tuple[str, ...] = (),
    default_filters: tuple[str, ...] = (),
) -> MetricDefinition:
    return MetricDefinition(
        id=metric_id,
        name=metric_id,
        version="1",
        family="player_round_combat",
        description=f"Composed fixture metric {metric_id}.",
        formula_template=FormulaTemplateRef(
            template_id=template_id,
            version="1",
            description="Composed fixture stub.",
        ),
        source_view="main.evidence_views.v_player_round_combat",
        allowed_dimensions=allowed_dimensions,
        allowed_filters=allowed_filters,
        default_filters=default_filters,
        grain="player_round",
        caveats=("Fixture metric; not part of the shipped catalog.",),
        examples=(MetricExample(question=f"What is {metric_id}?"),),
        acceptance=MetricAcceptance(status="staged", summary="Composed compiler fixture."),
        composition=composition,
    )


def _composed_metrics() -> tuple[MetricDefinition, ...]:
    return (
        _composed_metric(
            "player.kills",
            "player_kills",
            MetricComposition(
                metric_type="simple", semantic_model="player_round", measure="kills"
            ),
        ),
        _composed_metric(
            "player.deaths",
            "player_deaths",
            MetricComposition(
                metric_type="simple", semantic_model="player_round", measure="deaths"
            ),
        ),
        _composed_metric(
            "player.rounds",
            "player_rounds",
            MetricComposition(
                metric_type="simple", semantic_model="player_round", measure="rounds"
            ),
        ),
        _composed_metric(
            "player.distinct_matches",
            "player_distinct_matches",
            MetricComposition(
                metric_type="simple", semantic_model="player_round", measure="matches"
            ),
        ),
        _composed_metric(
            "player.opening_kill_share",
            "player_opening_kill_share",
            MetricComposition(
                metric_type="ratio",
                semantic_model="player_round",
                numerator="opening_kills",
                denominator="kills",
            ),
            allowed_filters=("min_rounds",),
            default_filters=("min_rounds >= 20",),
        ),
        _composed_metric(
            "player.kd_diff",
            "player_kd_diff",
            MetricComposition(
                metric_type="derived",
                semantic_model="player_round",
                expression="kills - deaths",
            ),
        ),
    )


def _composed_registry() -> SemanticMetricRegistry:
    return SemanticMetricRegistry(
        _composed_metrics(),
        version="test.composed.v1",
        semantic_models=(_player_round_model(),),
    )


def _composed_query(
    registry: SemanticMetricRegistry,
    metric_ids: list[str],
    dimensions: list[str],
    *,
    filters: list[MetricFilter] | None = None,
    sort: list[SortSpec] | None = None,
    limit: int = 100,
) -> MetricQuery:
    return MetricQuery(
        metric_ids=metric_ids,
        metric_versions={metric_id: "1" for metric_id in metric_ids},
        dimensions=[Dimension(name=name) for name in dimensions],
        filters=filters or [],
        time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
        grain="player_round",
        limit=limit,
        sort=sort or [],
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )


def _compile_composed(
    registry: SemanticMetricRegistry,
    metric_ids: list[str],
    dimensions: list[str],
    dialect: QueryDialect,
    **query_kwargs: object,
) -> str:
    result, _ = MetricSqlCompiler(
        registry=registry,
        dialect=dialect,
        include_staged_metrics=True,
    ).compile(_composed_query(registry, metric_ids, dimensions, **query_kwargs))  # type: ignore[arg-type]
    return result.compiled_query.internal_sql.get_secret_value()


def test_default_semantic_models_ship_player_round() -> None:
    """Was the empty-models scope guard: Phase-1a now authors
    the real `player_round` model, so DEFAULT_SEMANTIC_MODELS carried exactly it.
    An earlier change added a SECOND model, `team_map`, over the new agent_team_map outcome
    mart. The in-test fixtures above still prove the composed compiler path in
    isolation."""
    from cs2_semantic_registry.catalog import DEFAULT_SEMANTIC_MODELS

    assert len(DEFAULT_SEMANTIC_MODELS) == 2
    assert DEFAULT_SEMANTIC_MODELS[0]["id"] == "player_round"
    assert (
        DEFAULT_SEMANTIC_MODELS[0]["source_view"]
        == "main.agent.agent_player_round"
    )
    assert DEFAULT_SEMANTIC_MODELS[1]["id"] == "team_map"
    assert (
        DEFAULT_SEMANTIC_MODELS[1]["source_view"]
        == "main.agent.agent_team_map"
    )


def test_compose_simple_sum_measure_renders_sum_trino() -> None:
    registry = _composed_registry()
    result, _ = MetricSqlCompiler(
        registry=registry, dialect=QueryDialect.TRINO, include_staged_metrics=True
    ).compile(_composed_query(registry, ["player.kills"], ["player"]))
    assert result.compiled_query.template_id == "player_kills"
    assert result.metric_provenance.source_views == ["main.evidence_views.v_player_round_combat"]
    assert result.compiled_query.internal_sql.get_secret_value() == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  SUM("kills") AS "player_kills"\n'
        'FROM "main"."evidence_views"."v_player_round_combat"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name"\n'
        'ORDER BY "player_kills" DESC\n'
        "LIMIT 100"
    )


def test_compose_simple_count_measure_renders_count_star_trino() -> None:
    registry = _composed_registry()
    sql = _compile_composed(registry, ["player.rounds"], ["player"], QueryDialect.TRINO)
    assert sql == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  COUNT(*) AS "player_rounds"\n'
        'FROM "main"."evidence_views"."v_player_round_combat"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name"\n'
        'ORDER BY "player_rounds" DESC\n'
        "LIMIT 100"
    )


def test_compose_count_distinct_measure_renders_count_distinct_both_dialects() -> None:
    registry = _composed_registry()
    trino = _compile_composed(
        registry, ["player.distinct_matches"], ["player"], QueryDialect.TRINO
    )
    assert '  COUNT(DISTINCT "match_key") AS "player_distinct_matches"' in trino
    assert 'FROM "main"."evidence_views"."v_player_round_combat"' in trino

    duckdb = _compile_composed(
        registry, ["player.distinct_matches"], ["player"], QueryDialect.DUCKDB
    )
    assert duckdb == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  COUNT(DISTINCT "match_key") AS "player_distinct_matches"\n'
        'FROM "evidence_views"."v_player_round_combat"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name"\n'
        'ORDER BY "player_distinct_matches" DESC\n'
        "LIMIT 100"
    )
    assert "main" not in duckdb.lower()


def test_compose_ratio_with_min_rounds_guard_renders_count_star_having_trino() -> None:
    """Ratio metric: CAST(<num> AS DOUBLE) / NULLIF(<den>, 0), plus the C1
    generalization — the `min_rounds` guard targets the `rounds` COUNT measure,
    so both the sample-column emit and the HAVING emit render COUNT(*), NOT SUM."""
    registry = _composed_registry()
    sql = _compile_composed(
        registry, ["player.opening_kill_share"], ["player", "team"], QueryDialect.TRINO
    )
    assert sql == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  "team_name" AS "team",\n'
        '  CAST(SUM("opening_kill") AS DOUBLE) / NULLIF(SUM("kills"), 0) AS '
        '"player_opening_kill_share",\n'
        '  COUNT(*) AS "rounds"\n'
        'FROM "main"."evidence_views"."v_player_round_combat"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name", "team_name"\n'
        'HAVING COUNT(*) >= :p003\n'
        'ORDER BY "player_opening_kill_share" DESC\n'
        "LIMIT 100"
    )


def test_compose_ratio_duckdb_drops_main_catalog() -> None:
    registry = _composed_registry()
    sql = _compile_composed(
        registry, ["player.opening_kill_share"], ["player"], QueryDialect.DUCKDB
    )
    assert sql == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  CAST(SUM("opening_kill") AS DOUBLE) / NULLIF(SUM("kills"), 0) AS '
        '"player_opening_kill_share",\n'
        '  COUNT(*) AS "rounds"\n'
        'FROM "evidence_views"."v_player_round_combat"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name"\n'
        'HAVING COUNT(*) >= :p003\n'
        'ORDER BY "player_opening_kill_share" DESC\n'
        "LIMIT 100"
    )
    assert "main" not in sql.lower()


def test_compose_derived_expression_both_dialects() -> None:
    registry = _composed_registry()
    trino = _compile_composed(
        registry, ["player.kd_diff"], ["player", "team"], QueryDialect.TRINO
    )
    # Derived arithmetic is DOUBLE-cast per operand so division is float-safe on
    # every engine (Trino BIGINT/BIGINT truncation cannot occur). Subtraction is
    # numerically unaffected by the cast; the DOUBLE form is the parity-safe one.
    assert trino == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  "team_name" AS "team",\n'
        '  CAST(SUM("kills") AS DOUBLE) - CAST(SUM("deaths") AS DOUBLE) AS "player_kd_diff"\n'
        'FROM "main"."evidence_views"."v_player_round_combat"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name", "team_name"\n'
        'ORDER BY "player_kd_diff" DESC\n'
        "LIMIT 100"
    )
    duckdb = _compile_composed(
        registry, ["player.kd_diff"], ["player", "team"], QueryDialect.DUCKDB
    )
    assert (
        '  CAST(SUM("kills") AS DOUBLE) - CAST(SUM("deaths") AS DOUBLE) AS "player_kd_diff"'
        in duckdb
    )
    assert "main" not in duckdb.lower()


def test_compose_multi_metric_shared_grain_renders_both() -> None:
    """[C2] Two composed metrics in ONE MetricQuery pass the shared grain/source/
    family/template-prefix gate and render side by side (no sample columns)."""
    registry = _composed_registry()
    sql = _compile_composed(
        registry, ["player.kills", "player.deaths"], ["player"], QueryDialect.TRINO
    )
    assert sql == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  SUM("kills") AS "player_kills",\n'
        '  SUM("deaths") AS "player_deaths"\n'
        'FROM "main"."evidence_views"."v_player_round_combat"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name"\n'
        'ORDER BY "player_kills" DESC\n'
        "LIMIT 100"
    )


def test_composed_provenance_and_hash_fields_populated() -> None:
    registry = _composed_registry()
    result, _ = MetricSqlCompiler(
        registry=registry, dialect=QueryDialect.TRINO, include_staged_metrics=True
    ).compile(_composed_query(registry, ["player.kd_diff"], ["player"]))
    assert result.compiled_query.sql_hash == result.metadata.sql_hash
    assert result.compiled_query.registry_checksum == registry.checksum
    assert result.metric_provenance.template_ids == ["player_kd_diff"]
    assert result.compiled_query.read_only is True


# --- C1 legacy byte-identity guard -----------------------------------------


def test_legacy_template_metric_still_defaults_to_sum_after_c1_generalization() -> None:
    """A legacy DEFAULT_TEMPLATE_REGISTRY metric (no composition, no
    column_aggregations) must keep emitting SUM(...) in both the sample-column
    and HAVING paths after the C1 agg generalization — byte-identical."""
    sql = compile_metric_query(
        _query(
            "player.opening_success_rate",
            dimensions=[Dimension(name="player")],
            grain="player_match",
        ),
        dialect=QueryDialect.TRINO,
    ).compiled_query.internal_sql.get_secret_value()
    assert '  SUM("player_rounds") AS "rounds_played"' in sql
    assert '  SUM("opening_attempts") AS "opening_duel_opportunities"' in sql
    assert 'HAVING SUM("player_rounds") >= :p003' in sql
    assert 'AND SUM("opening_attempts") >= :p004' in sql


# --- Compile-time derived-grammar gate (nesting + arity) --------------------


@pytest.mark.parametrize(
    "expression",
    [
        "kills - deaths",
        "kills + deaths",
        "kills * 2 - deaths",
        "(kills - deaths) / rounds",
        "NULLIF(kills, 0)",
        "kills / NULLIF(deaths, 0)",
        "(kills + opening_kills) - deaths",
    ],
)
def test_validate_derived_expression_accepts_well_formed(expression: str) -> None:
    _validate_derived_expression("player.fixture", expression)  # must not raise


@pytest.mark.parametrize(
    "expression",
    [
        "kills +",  # trailing binary operator (missing operand)
        "+ kills",  # leading binary operator
        "* kills",  # leading operator
        "kills deaths",  # two operands, no operator
        "kills + deaths)(",  # count-balanced but mis-nested / trailing
        "kills)( deaths",  # count-balanced but mis-nested
        "kills ** deaths",  # double-star operator
        "NULLIF(kills)",  # NULLIF wrong arity (1 != 2)
        "NULLIF(kills, deaths, rounds)",  # NULLIF wrong arity (3 != 2)
        "()",  # empty parentheses
        "kills - -- deaths",  # SQL comment marker
        "42 + 7",  # no measure reference
    ],
)
def test_validate_derived_expression_rejects_malformed(expression: str) -> None:
    with pytest.raises(MetricCompilationError) as exc_info:
        _validate_derived_expression("player.fixture", expression)
    assert exc_info.value.error.kind is ErrorKind.COMPILATION


def test_compiler_rejects_registry_accepted_but_misnested_derived_expression() -> None:
    """End-to-end: an expression that PASSES the registry's weaker count-based
    paren gate is still rejected by the compiler's nesting/arity gate
    at synth time (closing the deferred grammar gap in the correct layer)."""
    model = _player_round_model()
    # `kills + deaths)(` is count-balanced (1 `(`, 1 `)`) and has measure refs, so
    # the registry load gate accepts it; the compiler must reject it.
    bad = _composed_metric(
        "player.bad_derived",
        "player_bad_derived",
        MetricComposition(
            metric_type="derived",
            semantic_model="player_round",
            expression="kills + deaths)(",
        ),
    )
    registry = SemanticMetricRegistry(
        (bad,), version="test.bad.v1", semantic_models=(model,)
    )
    with pytest.raises(MetricCompilationError) as exc_info:
        MetricSqlCompiler(
            registry=registry, dialect=QueryDialect.TRINO, include_staged_metrics=True
        ).compile(_composed_query(registry, ["player.bad_derived"], ["player"]))
    assert exc_info.value.error.kind is ErrorKind.COMPILATION


def test_compile_multi_column_sort_key_compiles_and_yields_leading_key() -> None:
    """A statement-level ORDER BY with MORE THAN ONE
    sort column ("top N by X, ties broken by Y") is NOT ambiguous and must
    keep compiling: ``MetricQuery.sort`` legitimately allows up to
    ``MAX_SORT_COUNT`` (5) items, ``MetricQueryIntent``'s pydantic-ai output
    schema advertises the same, and a real planner-produced query like "top
    25 players by opening success rate, ties broken by team name" is exactly
    this shape. Rejecting it at compile time would be a live production
    regression with no emitted-SQL justification (the multi-column ORDER BY
    still renders fine; see the golden SQL below).

    SQL evaluates ``ORDER BY`` left to right, so the LEADING column alone
    determines which rows are tied at the Nth LIMIT position -- trailing
    columns only order WITHIN that tie and never move a row across the
    truncation boundary. ``CompiledQuery.sort_key_column``/
    ``sort_key_direction`` therefore carry the leading column, which is
    exactly the tie-stable comparator's harness needs (see
    ``MetricSqlCompiler._limit_governing_sort_key``)."""
    query = _query(
        "player.kd_ratio",
        dimensions=[Dimension(name="player"), Dimension(name="team")],
        grain="player_round",
        sort=[
            SortSpec(field="value", direction=SortDirection.DESC),
            SortSpec(field="team", direction=SortDirection.ASC),
        ],
    )
    result = compile_metric_query(query)
    sql = result.compiled_query.internal_sql.get_secret_value()

    # Expressivity is unchanged: both sort columns are still rendered.
    assert 'ORDER BY "player_kd_ratio" DESC, "team" ASC' in sql

    # The structural sort key is the LEADING column -- the one that governs
    # the LIMIT truncation boundary.
    assert result.compiled_query.sort_key_column == "player_kd_ratio"
    assert result.compiled_query.sort_key_direction == "DESC"


def test_compile_empty_order_by_items_fails_loud() -> None:
    """The loud-fail guard in
    ``MetricSqlCompiler._limit_governing_sort_key`` is reserved for a
    genuinely underivable sort key (an EMPTY structural ORDER BY), not for
    an in-contract multi-column one. ``_order_by_items`` never actually
    produces an empty list on the real compiler path today (it falls back to
    the metric-value column when ``query.sort`` is empty), so this drives the
    guard directly to prove it still fires for the case it exists for."""
    compiler = MetricSqlCompiler(registry=get_registry(), include_staged_metrics=True)
    with pytest.raises(MetricCompilationError, match="ORDER BY is empty") as exc_info:
        compiler._limit_governing_sort_key([])
    assert exc_info.value.error.kind is ErrorKind.COMPILATION


# --- Determinism (in-process; cross-process proven by scripts/determinism) --


def test_composed_sql_hash_deterministic_across_recompiles() -> None:
    hashes = set()
    for _ in range(3):
        registry = _composed_registry()
        result, _ = MetricSqlCompiler(
            registry=registry, dialect=QueryDialect.TRINO, include_staged_metrics=True
        ).compile(
            _composed_query(
                registry,
                ["player.opening_kill_share"],
                ["player", "team"],
            )
        )
        hashes.add(result.compiled_query.sql_hash)
    assert len(hashes) == 1


# ===========================================================================
# The SHIPPED player_round model + 13 composed metrics compile against
# the REAL registry (get_registry) over the real v_player_round_combat columns.
# This is the proof the catalog is authored correctly (real column mapping +
# composition correctness), distinct from the in-test fixtures above.
# ===========================================================================

# (metric_id, expected value-expression fragment in the rendered SELECT)
_SHIPPED_PLAYER_ROUND_METRICS: tuple[tuple[str, str], ...] = (
    ("player.kd_ratio", 'CAST(SUM("kills") AS DOUBLE) / NULLIF(SUM("deaths"), 0)'),
    (
        "player.kda_ratio",
        '(CAST(SUM("kills") AS DOUBLE) + CAST(SUM("assists") AS DOUBLE)) / '
        'NULLIF(CAST(SUM("deaths") AS DOUBLE), 0)',
    ),
    ("player.kast", 'CAST(SUM("kast_round") AS DOUBLE) / NULLIF(COUNT(*), 0)'),
    ("player.adr", 'CAST(SUM("damage_dealt") AS DOUBLE) / NULLIF(COUNT(*), 0)'),
    ("player.damage_per_kill", 'CAST(SUM("damage_dealt") AS DOUBLE) / NULLIF(SUM("kills"), 0)'),
    (
        "player.opening_kill_share",
        'CAST(SUM("opening_kill") AS DOUBLE) / NULLIF(SUM("kills"), 0)',
    ),
    ("player.multikill_rate", 'CAST(SUM("has_multikill") AS DOUBLE) / NULLIF(COUNT(*), 0)'),
    ("player.survival_rate", 'CAST(SUM("survived") AS DOUBLE) / NULLIF(COUNT(*), 0)'),
    ("player.kills", 'SUM("kills") AS "player_kills"'),
    ("player.deaths", 'SUM("deaths") AS "player_deaths"'),
    ("player.assists", 'SUM("assists") AS "player_assists"'),
    (
        "player.kd_diff",
        'CAST(SUM("kills") AS DOUBLE) - CAST(SUM("deaths") AS DOUBLE) AS "player_kd_diff"',
    ),
    (
        "player.damage_taken_per_round",
        'CAST(SUM("damage_taken") AS DOUBLE) / NULLIF(COUNT(*), 0)',
    ),
    # Phase-1b flash-duration ratio over the two additive flash
    # primitives; byte-identical value_expression in both dialects (modulo the
    # `main` catalog prefix on the FROM clause).
    (
        "player.avg_flash_duration",
        'CAST(SUM("enemy_flash_duration_seconds") AS DOUBLE) / NULLIF(SUM("enemy_flashes"), 0)',
    ),
)


def _shipped_player_round_query(metric_ids: list[str], dimensions: list[str]) -> MetricQuery:
    registry = get_registry()
    return MetricQuery(
        metric_ids=metric_ids,
        metric_versions={metric_id: "1" for metric_id in metric_ids},
        dimensions=[Dimension(name=name) for name in dimensions],
        time_window=TimeWindow(start=date(2026, 4, 1), end=date(2026, 4, 30)),
        grain="player_round",
        limit=25,
        registry_checksum=registry.checksum,
        safety_classification=SafetyClassification.SAFE_METRIC_QUERY,
    )


@pytest.mark.parametrize(("metric_id", "value_fragment"), _SHIPPED_PLAYER_ROUND_METRICS)
@pytest.mark.parametrize("dialect", [QueryDialect.TRINO, QueryDialect.DUCKDB])
def test_shipped_player_round_metric_compiles_both_dialects(
    metric_id: str, value_fragment: str, dialect: QueryDialect
) -> None:
    """Each of the 13 shipped composed metrics compiles from the REAL registry in
    BOTH dialects, mapping its measures to the real physical columns; DuckDB drops
    the `main` catalog while TRINO keeps it."""
    result = compile_metric_query(
        _shipped_player_round_query([metric_id], ["player", "team"]),
        dialect=dialect,
        include_staged_metrics=True,
    )
    sql = result.compiled_query.internal_sql.get_secret_value()
    leaf = metric_id.split(".", 1)[1]

    assert sql.lstrip().lower().startswith("select")
    assert result.compiled_query.template_id == f"player_{leaf}"
    assert result.metric_provenance.source_views == [
        "main.agent.agent_player_round"
    ]
    assert value_fragment in sql
    if dialect is QueryDialect.DUCKDB:
        assert "main" not in sql.lower(), f"{metric_id}: unexpected `main` in DuckDB SQL"
        assert 'FROM "agent"."agent_player_round"' in sql
    else:
        assert 'FROM "main"."agent"."agent_player_round"' in sql
    assert "ARRAY[" not in sql
    assert "CROSS JOIN UNNEST" not in sql


def test_shipped_multi_metric_kd_ratio_and_kast_compiles_trino_golden() -> None:
    """[C2 / AC4] A single MetricQuery naming two shipped composed metrics
    (player.kd_ratio + player.kast) passes the validator grain/family/template gate
    AND the compiler template-compatibility gate, and renders one shared FROM +
    GROUP BY with both aggregate expressions. Byte-exact TRINO golden."""
    result = compile_metric_query(
        _shipped_player_round_query(["player.kd_ratio", "player.kast"], ["player"]),
        dialect=QueryDialect.TRINO,
        include_staged_metrics=True,
    )
    assert result.compiled_query.internal_sql.get_secret_value() == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  CAST(SUM("kills") AS DOUBLE) / NULLIF(SUM("deaths"), 0) AS "player_kd_ratio",\n'
        '  CAST(SUM("kast_round") AS DOUBLE) / NULLIF(COUNT(*), 0) AS "player_kast",\n'
        '  COUNT(*) AS "rounds"\n'
        'FROM "main"."agent"."agent_player_round"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name"\n'
        'ORDER BY "player_kd_ratio" DESC\n'
        "LIMIT 25"
    )


def test_shipped_multi_metric_kd_ratio_and_kast_compiles_duckdb_golden() -> None:
    """[C2 / AC4] Same two-metric query renders the DuckDB body (no `main`
    catalog). Byte-exact DUCKDB golden."""
    result = compile_metric_query(
        _shipped_player_round_query(["player.kd_ratio", "player.kast"], ["player"]),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
    assert result.compiled_query.internal_sql.get_secret_value() == (
        "SELECT\n"
        '  "player_name" AS "player",\n'
        '  CAST(SUM("kills") AS DOUBLE) / NULLIF(SUM("deaths"), 0) AS "player_kd_ratio",\n'
        '  CAST(SUM("kast_round") AS DOUBLE) / NULLIF(COUNT(*), 0) AS "player_kast",\n'
        '  COUNT(*) AS "rounds"\n'
        'FROM "agent"."agent_player_round"\n'
        'WHERE "match_date" >= CAST(:p001 AS DATE)\n'
        '  AND "match_date" <= CAST(:p002 AS DATE)\n'
        'GROUP BY "player_name"\n'
        'ORDER BY "player_kd_ratio" DESC\n'
        "LIMIT 25"
    )


def test_shipped_kda_ratio_is_double_safe_and_executes_to_float_on_duckdb() -> None:
    """MAJOR fix (review round 1): the derived metric player.kda_ratio must divide
    in DOUBLE, not BIGINT, so it is engine-parity-safe.

    Both operands of the derived division render ``CAST(... AS DOUBLE)``, so the
    SQL is float division on EVERY engine: DuckDB ``/`` and Trino ``DOUBLE/DOUBLE``
    both do float division (Trino's truncating BIGINT/BIGINT path is never taken).
    We execute the exact compiled DuckDB SQL against a real in-memory DuckDB whose
    single round has (kills, assists, deaths) = (5, 3, 5): (5 + 3) / 5 = 1.6 — the
    FLOAT value, not the 1 an un-cast BIGINT division would truncate to. The
    identical DOUBLE-cast SQL divides DOUBLE/DOUBLE on Trino, so the value is 1.6
    there too (parity by construction; Trino not run here)."""
    duckdb = pytest.importorskip("duckdb")
    from cs2_analytics_agent.query_engine import _DbApiQueryClient

    result = compile_metric_query(
        _shipped_player_round_query(["player.kda_ratio"], ["player"]),
        dialect=QueryDialect.DUCKDB,
        include_staged_metrics=True,
    )
    sql = result.compiled_query.internal_sql.get_secret_value()
    # DOUBLE-safety is visible in the SQL: every measure fragment is cast, so the
    # division cannot truncate on any engine.
    assert 'CAST(SUM("kills") AS DOUBLE)' in sql
    assert 'CAST(SUM("assists") AS DOUBLE)' in sql
    assert 'NULLIF(CAST(SUM("deaths") AS DOUBLE), 0)' in sql

    connection = duckdb.connect(":memory:")
    try:
        connection.execute("CREATE SCHEMA agent")
        connection.execute(
            """
            CREATE VIEW agent.agent_player_round AS
            SELECT DATE '2026-04-05' AS match_date, 'Mirage' AS map_name,
                   'Kryo' AS player_name, 'Vertex' AS team_name, 'CT' AS player_side,
                   0 AS is_pistol_round,
                   5 AS kills, 5 AS deaths, 3 AS assists,
                   150 AS damage_dealt, 90 AS damage_taken, 20 AS grenade_damage,
                   1 AS opening_kill, 0 AS opening_death, 1 AS kast_round,
                   1 AS has_multikill, 1 AS survived
            """
        )
        client = _DbApiQueryClient(
            engine_name="duckdb",
            dialect=QueryDialect.DUCKDB,
            connection=connection,
            engine_version=getattr(duckdb, "__version__", None),
            timeout_enforced=False,
            explain_supported=False,
        )
        response = client.execute(
            sql,
            result.compiled_query.bind_parameters,
            timeout_seconds=30,
            max_rows=10,
        )
    finally:
        connection.close()

    assert len(response.rows) == 1
    value = response.rows[0]["player_kda_ratio"]
    assert isinstance(value, float)
    assert abs(value - 1.6) < 1e-9, value


def test_compile_metric_query_provenance_carries_registry_version() -> None:
    """MetricProvenance.registry_version is populated by the
    compiler's single production construction site (compiler.py), alongside
    the pre-existing registry_checksum -- both describe the registry that
    produced the answer, distinguishing content hash from schema/epoch."""
    registry = get_registry()
    result = compile_metric_query(
        _query(
            "player.opening_success_rate",
            dimensions=[Dimension(name="player")],
            grain="player_match",
        ),
        dialect=QueryDialect.TRINO,
    )

    assert result.metric_provenance.registry_version == registry.version
    assert result.metric_provenance.registry_checksum == registry.checksum
