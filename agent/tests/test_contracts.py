from datetime import date
from typing import Any

import pytest
from pydantic import SecretStr, ValidationError

from cs2_metric_contracts.contracts import (
    BarChartWidget,
    ComparisonWidget,
    CompiledQuery,
    CompiledQueryMetadata,
    DashboardDataQuery,
    DashboardDesignRequest,
    DashboardDesignResult,
    DashboardDesignSpec,
    DashboardSection,
    FilterOperator,
    KpiWidget,
    LineChartWidget,
    MetricFilter,
    MetricQuery,
    NarrativeWidget,
    QueryDialect,
    SortDirection,
    SortSpec,
    TableWidget,
    TimeWindow,
)


def test_metric_query_accepts_valid_governed_payload() -> None:
    query = MetricQuery(
        metric_ids=["player.opening_success_rate"],
        metric_versions={"player.opening_success_rate": "1"},
        grain="player_match",
        time_window=TimeWindow(start=date(2026, 1, 1), end=date(2026, 3, 31)),
        filters=[
            MetricFilter(field="rounds_played", operator=FilterOperator.GTE, value=100),
        ],
        registry_checksum="registry123",
    )

    assert query.limit == 100
    assert query.metric_ids == ["player.opening_success_rate"]


def test_metric_query_requires_metric_and_bounded_limit() -> None:
    with pytest.raises(ValidationError):
        MetricQuery(
            metric_ids=[],
            grain="player_match",
            limit=5000,
            registry_checksum="registry123",
        )


def test_filter_operator_shapes_are_validated() -> None:
    with pytest.raises(ValidationError):
        MetricFilter(field="team", operator=FilterOperator.IN, value="not-a-list")


def test_compiled_query_must_be_read_only_and_redacts_sql_repr() -> None:
    compiled = CompiledQuery(
        metric_query_id="mq_123",
        dialect=QueryDialect.TRINO,
        template_id="opening_success",
        template_version="1",
        internal_sql=SecretStr("select * from approved_view"),
        sql_hash="0123456789abcdef",
        registry_checksum="registry123",
    )

    assert compiled.read_only is True
    assert "approved_view" not in repr(compiled)

    with pytest.raises(ValidationError):
        CompiledQuery(
            metric_query_id="mq_123",
            dialect=QueryDialect.TRINO,
            template_id="opening_success",
            template_version="1",
            internal_sql=SecretStr("drop table x"),
            sql_hash="0123456789abcdef",
            registry_checksum="registry123",
            read_only=False,
        )


def test_compiled_query_metadata_must_be_read_only() -> None:
    metadata = CompiledQueryMetadata(
        metric_query_id="mq_123",
        dialect=QueryDialect.TRINO,
        template_id="opening_success",
        template_version="1",
        sql_hash="0123456789abcdef",
        bind_parameter_hash="fedcba9876543210",
        registry_checksum="registry123",
    )

    assert metadata.read_only is True

    with pytest.raises(ValidationError):
        CompiledQueryMetadata(
            metric_query_id="mq_123",
            dialect=QueryDialect.TRINO,
            template_id="opening_success",
            template_version="1",
            sql_hash="0123456789abcdef",
            bind_parameter_hash="fedcba9876543210",
            registry_checksum="registry123",
            read_only=False,
        )


def test_time_window_requires_ordered_bounds() -> None:
    with pytest.raises(ValidationError):
        TimeWindow(start=date(2026, 3, 31), end=date(2026, 1, 1))


def _dashboard_query() -> DashboardDataQuery:
    return DashboardDataQuery(
        metric_ids=["team.round_win_rate"],
        dimensions=["team", "map"],
        filters=[MetricFilter(field="date", operator=FilterOperator.GTE, value="2026-01-01")],
        time_window=TimeWindow(start=date(2026, 1, 1), end=date(2026, 3, 31)),
        grain="team_round",
        sort=[SortSpec(field="metric_value", direction=SortDirection.DESC)],
        limit=10,
    )


def test_dashboard_design_spec_accepts_all_governed_widget_types() -> None:
    spec = DashboardDesignSpec(
        title="Executive team performance review",
        audience="Coaching staff",
        use_case="Weekly competitive review",
        global_filters=[
            MetricFilter(field="team", operator=FilterOperator.EQ, value="Team Nimbus"),
        ],
        sections=[
            DashboardSection(
                title="Overview",
                widgets=[
                    NarrativeWidget(
                        title="Context",
                        body="Focus on opening fights and team-round outcomes for Q1 2026.",
                    ),
                    KpiWidget(
                        title="Round win rate",
                        value_label="Win rate",
                        query=_dashboard_query(),
                    ),
                    TableWidget(
                        title="By map table",
                        query=_dashboard_query(),
                        columns=["team", "map", "metric_value"],
                    ),
                    BarChartWidget(
                        title="Wins by map",
                        query=_dashboard_query(),
                        category_field="map",
                    ),
                    LineChartWidget(
                        title="Trend by date",
                        query=DashboardDataQuery(
                            metric_ids=["team.round_win_rate"],
                            dimensions=["date"],
                            time_window=TimeWindow(
                                start=date(2026, 1, 1),
                                end=date(2026, 3, 31),
                            ),
                            grain="team_round",
                            limit=31,
                        ),
                        x_field="date",
                    ),
                    ComparisonWidget(
                        title="Side comparison",
                        query=DashboardDataQuery(
                            metric_ids=["team.round_win_rate"],
                            dimensions=["side"],
                            grain="team_round",
                            limit=2,
                        ),
                        comparison_field="side",
                    ),
                ],
            )
        ],
    )
    request = DashboardDesignRequest(
        question="Build an executive dashboard for team round performance.",
        audience="Coaching staff",
        use_case="Weekly prep",
        global_filters=spec.global_filters,
    )
    result = DashboardDesignResult(request_id=request.request_id, spec=spec)

    assert [widget.kind for widget in spec.sections[0].widgets] == [
        "narrative",
        "kpi",
        "table",
        "bar_chart",
        "line_chart",
        "comparison",
    ]
    kpi_widget = result.spec.sections[0].widgets[1]
    assert isinstance(kpi_widget, KpiWidget)
    assert kpi_widget.query.metric_ids == ["team.round_win_rate"]
    assert request.global_filters[0].field == "team"


def _add_widget_sql(payload: dict[str, Any]) -> None:
    payload["sections"][0]["widgets"][1].update({"sql": "select * from x"})


def _add_query_internal_sql(payload: dict[str, Any]) -> None:
    payload["sections"][0]["widgets"][1]["query"].update({"internal_sql": "select *"})


def _add_widget_table(payload: dict[str, Any]) -> None:
    payload["sections"][0]["widgets"][2].update({"table": "raw_matches"})


def _add_widget_code(payload: dict[str, Any]) -> None:
    payload["sections"][0]["widgets"][0].update({"code": "console.log('x')"})


@pytest.mark.parametrize(
    ("mutator", "field_name"),
    [
        (_add_widget_sql, "sql"),
        (_add_query_internal_sql, "internal_sql"),
        (_add_widget_table, "table"),
        (_add_widget_code, "code"),
    ],
)
def test_dashboard_design_spec_rejects_unknown_and_unsafe_fields(
    mutator: Any,
    field_name: str,
) -> None:
    payload = {
        "title": "Executive dashboard",
        "audience": "Coaching staff",
        "use_case": "Review",
        "global_filters": [],
        "sections": [
            {
                "title": "Overview",
                "widgets": [
                    {
                        "kind": "narrative",
                        "title": "Narrative",
                        "body": "Overview text",
                    },
                    {
                        "kind": "kpi",
                        "title": "KPI",
                        "value_label": "Win rate",
                        "query": {
                            "metric_ids": ["team.round_win_rate"],
                            "dimensions": ["team"],
                            "grain": "team_round",
                            "limit": 10,
                        },
                    },
                    {
                        "kind": "table",
                        "title": "Table",
                        "columns": ["team", "metric_value"],
                        "query": {
                            "metric_ids": ["team.round_win_rate"],
                            "dimensions": ["team"],
                            "grain": "team_round",
                            "limit": 10,
                        },
                    },
                ],
            }
        ],
    }

    mutator(payload)

    with pytest.raises(ValidationError) as exc_info:
        DashboardDesignSpec.model_validate(payload)

    assert field_name in str(exc_info.value)


def test_dashboard_data_query_allows_only_governed_query_shape() -> None:
    with pytest.raises(ValidationError):
        DashboardDataQuery(
            metric_ids=["team.round_win_rate"],
            dimensions=["team"],
            grain="team_round",
            limit=10,
            registry_checksum="registry123",  # type: ignore[call-arg]
        )
