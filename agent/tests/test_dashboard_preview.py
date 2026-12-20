"""Tests for governed dashboard preview validation and materialization.

Covers:
- Per-widget validation, compilation, and execution through fake executor
- Partial failure representation (per widget, typed redacted errors)
- Redaction-safe payload (no internal SQL leakage)
- API route integration with auth guard
- Audit events emitted per widget outcome
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi.testclient import TestClient

from cs2_analytics_agent.dashboard_preview import DashboardPreviewService
from cs2_analytics_agent.interfaces.api import create_app
from cs2_analytics_agent.interfaces.responses import dashboard_preview_payload
from cs2_analytics_agent.query_engine import QueryEngineError, QueryEngineTimeoutError
from cs2_analytics_agent.settings import Settings
from cs2_metric_compiler.compiler import CompiledMetricQuery
from cs2_metric_contracts.contracts import (
    DashboardDesignSpec,
    DashboardPreviewRequest,
    MetricResult,
    QueryDialect,
    QueryEngineFailureDiagnostic,
    QueryEngineFailureKind,
    QueryEngineMetadata,
    ResultSummary,
    SafetyClassification,
    WidgetPreviewStatus,
)
from cs2_semantic_registry import get_registry

# ---------------------------------------------------------------------------
# Fake executor helpers
# ---------------------------------------------------------------------------


class FakeExecutor:
    """Returns a MetricResult for every compiled query received."""

    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        error: Exception | None = None,
    ) -> None:
        self._rows = rows or [{"metric_value": 0.75}]
        self._error = error
        self.calls: list[CompiledMetricQuery] = []

    def execute(self, compiled: CompiledMetricQuery) -> MetricResult:
        self.calls.append(compiled)
        if self._error is not None:
            raise self._error
        return MetricResult(
            metric_query_id=compiled.compiled_query.metric_query_id,
            rows=list(self._rows),
            result_summary=ResultSummary(
                row_count=len(self._rows),
                top_rows_summary=self._rows[:5],
                truncated=False,
            ),
            metric_provenance=compiled.metric_provenance,
            caveats=compiled.metric_provenance.caveats,
            validation_status="validated",
            sql_hash=compiled.compiled_query.sql_hash,
            query_engine_metadata=QueryEngineMetadata(
                engine="fake",
                dialect=QueryDialect.DUCKDB,
                elapsed_ms=3,
                rows_returned=len(self._rows),
                timeout_applied=True,
                max_rows_applied=1000,
                semantic_contract_status="unknown",
            ),
        )


# ---------------------------------------------------------------------------
# Spec fixtures
# ---------------------------------------------------------------------------


def _team_kpi_spec() -> DashboardDesignSpec:
    """Minimal valid team KPI spec with a single section."""
    return DashboardDesignSpec.model_validate(
        {
            "title": "Team Win Rate Dashboard",
            "audience": "Coaching staff",
            "use_case": "Weekly review",
            "global_filters": [{"field": "team", "operator": "eq", "value": "Team Nimbus"}],
            "sections": [
                {
                    "title": "Overview",
                    "widgets": [
                        {
                            "kind": "narrative",
                            "title": "Context",
                            "body": "Track governed team round win metrics.",
                        },
                        {
                            "kind": "kpi",
                            "title": "Win Rate",
                            "value_label": "Win rate",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": [],
                                "filters": [],
                                "time_window": {
                                    "start": "2026-01-01",
                                    "end": "2026-03-31",
                                },
                                "grain": "team_round",
                                "limit": 1,
                            },
                        },
                    ],
                }
            ],
        }
    )


_Q1_2026 = {"start": "2026-01-01", "end": "2026-03-31"}


def _multi_widget_spec() -> DashboardDesignSpec:
    """Spec with KPI, table, bar_chart, line_chart, and comparison widgets."""
    return DashboardDesignSpec.model_validate(
        {
            "title": "Multi-widget dashboard",
            "audience": "Analysts",
            "use_case": "Performance review",
            "sections": [
                {
                    "title": "Performance",
                    "widgets": [
                        {
                            "kind": "kpi",
                            "title": "KPI",
                            "value_label": "Value",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": [],
                                "time_window": _Q1_2026,
                                "grain": "team_round",
                                "limit": 1,
                            },
                        },
                        {
                            "kind": "table",
                            "title": "By map",
                            "columns": ["map", "metric_value"],
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": ["map"],
                                "time_window": _Q1_2026,
                                "grain": "team_round",
                                "sort": [{"field": "metric_value", "direction": "desc"}],
                                "limit": 10,
                            },
                        },
                        {
                            "kind": "bar_chart",
                            "title": "By map bar",
                            "category_field": "map",
                            "value_field": "metric_value",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": ["map"],
                                "time_window": _Q1_2026,
                                "grain": "team_round",
                                "limit": 10,
                            },
                        },
                        {
                            "kind": "line_chart",
                            "title": "Over time",
                            "x_field": "date",
                            "y_field": "metric_value",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": ["date"],
                                "time_window": _Q1_2026,
                                "grain": "team_round",
                                "sort": [{"field": "date", "direction": "asc"}],
                                "limit": 50,
                            },
                        },
                        {
                            "kind": "comparison",
                            "title": "Map comparison",
                            "comparison_field": "map",
                            "value_field": "metric_value",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": ["map"],
                                "time_window": _Q1_2026,
                                "grain": "team_round",
                                "limit": 10,
                            },
                        },
                    ],
                }
            ],
        }
    )


def _kpi_spec_without_time_window() -> DashboardDesignSpec:
    """Otherwise-valid KPI widget with NO time_window on its query.

    Dashboards have always designed widgets without a per-widget time window
    (see DashboardDesignTool / DashboardPreviewService docstrings) -- the
    query-path validation policy requires one, but the dashboard profile
    does not.
    """
    return DashboardDesignSpec.model_validate(
        {
            "title": "No time window dashboard",
            "audience": "Analysts",
            "use_case": "Review",
            "sections": [
                {
                    "title": "Overview",
                    "widgets": [
                        {
                            "kind": "kpi",
                            "title": "Win Rate",
                            "value_label": "Win rate",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": [],
                                "grain": "team_round",
                                "limit": 1,
                            },
                        },
                    ],
                }
            ],
        }
    )


def _spec_with_unknown_metric() -> DashboardDesignSpec:
    return DashboardDesignSpec.model_validate(
        {
            "title": "Bad metric dashboard",
            "audience": "Analysts",
            "use_case": "Review",
            "sections": [
                {
                    "title": "Section",
                    "widgets": [
                        {
                            "kind": "kpi",
                            "title": "Bad widget",
                            "value_label": "Value",
                            "query": {
                                "metric_ids": ["nonexistent.fake_metric"],
                                "dimensions": [],
                                "grain": "player_match",
                                "limit": 1,
                            },
                        },
                    ],
                }
            ],
        }
    )


def _spec_with_unsupported_dimension() -> DashboardDesignSpec:
    return DashboardDesignSpec.model_validate(
        {
            "title": "Bad dimension dashboard",
            "audience": "Analysts",
            "use_case": "Review",
            "sections": [
                {
                    "title": "Section",
                    "widgets": [
                        {
                            "kind": "kpi",
                            "title": "Bad dimension widget",
                            "value_label": "Value",
                            "query": {
                                "metric_ids": ["team.combat_round_win_rate"],
                                "dimensions": ["password"],
                                "grain": "team_round",
                                "limit": 1,
                            },
                        },
                    ],
                }
            ],
        }
    )


# ---------------------------------------------------------------------------
# DashboardPreviewService tests
# ---------------------------------------------------------------------------


class TestDashboardPreviewService:
    def _service(self, executor: FakeExecutor | None = None) -> DashboardPreviewService:
        return DashboardPreviewService(
            executor=executor or FakeExecutor(),
            registry=get_registry(),
        )

    def test_narrative_widget_succeeds_without_execution(self) -> None:
        executor = FakeExecutor()
        service = self._service(executor)
        spec = _team_kpi_spec()
        spec_dict = spec.model_dump()
        spec_dict["sections"][0]["widgets"] = [
            {"kind": "narrative", "title": "Context", "body": "Track governed metrics."}
        ]
        narrative_spec = DashboardDesignSpec.model_validate(spec_dict)

        result = service.preview(DashboardPreviewRequest(spec=narrative_spec))

        assert result.status == "ok"
        assert result.total_widgets == 1
        assert result.succeeded_widgets == 1
        assert result.failed_widgets == 0
        assert executor.calls == []

    def test_kpi_widget_executes_via_metric_query_path(self) -> None:
        executor = FakeExecutor(rows=[{"metric_value": 0.65}])
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))

        # 2 widgets: narrative + kpi
        assert result.total_widgets == 2
        assert result.succeeded_widgets == 2
        assert result.status == "ok"
        # Executor called once for the KPI widget
        assert len(executor.calls) == 1
        kpi_result = result.widget_results[1]
        assert kpi_result.widget_kind == "kpi"
        assert kpi_result.status is WidgetPreviewStatus.OK
        assert kpi_result.rows == [{"metric_value": 0.65}]
        assert kpi_result.row_count == 1
        assert kpi_result.sql_hash is not None
        assert kpi_result.metric_provenance is not None

    def test_kpi_widget_without_time_window_succeeds_via_dashboard_profile(self) -> None:
        """Regression: dashboard profile's require_time_window=False must
        apply end-to-end (validate step 2 AND compile step 3), not just the
        separately-held pre-validator. Before this task, ``self.compiler`` had
        no policy wired at all and silently defaulted to require_time_window=True,
        so a widget query with no time_window would have failed at compile.
        """
        executor = FakeExecutor(rows=[{"metric_value": 0.65}])
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_kpi_spec_without_time_window()))

        assert result.status == "ok"
        assert result.total_widgets == 1
        assert result.succeeded_widgets == 1
        assert result.failed_widgets == 0
        kpi_result = result.widget_results[0]
        assert kpi_result.status is WidgetPreviewStatus.OK
        assert len(executor.calls) == 1

    def test_all_widget_kinds_execute_successfully(self) -> None:
        executor = FakeExecutor(rows=[{"map": "Dust2", "metric_value": 0.6}])
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_multi_widget_spec()))

        assert result.status == "ok"
        assert result.total_widgets == 5
        assert result.succeeded_widgets == 5
        assert result.failed_widgets == 0
        assert len(executor.calls) == 5

    def test_unknown_metric_produces_validation_failed_widget(self) -> None:
        executor = FakeExecutor()
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_spec_with_unknown_metric()))

        assert result.status == "failed"
        assert result.failed_widgets == 1
        assert executor.calls == []
        bad_widget = result.widget_results[0]
        assert bad_widget.status is WidgetPreviewStatus.VALIDATION_FAILED
        assert bad_widget.error is not None

    def test_unsupported_dimension_produces_validation_failed_widget(self) -> None:
        executor = FakeExecutor()
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_spec_with_unsupported_dimension()))

        assert result.status == "failed"
        bad_widget = result.widget_results[0]
        assert bad_widget.status is WidgetPreviewStatus.VALIDATION_FAILED
        assert bad_widget.error is not None
        # Executor must NOT be called when validation fails
        assert executor.calls == []

    def test_execution_failure_produces_per_widget_error(self) -> None:
        diagnostic = QueryEngineFailureDiagnostic(
            kind=QueryEngineFailureKind.UNKNOWN,
            engine="fake",
            cause_class="RuntimeError",
            cause_hash="deadbeef" * 4,
            retryable=True,
        )
        error = QueryEngineError("fake engine failure", diagnostic=diagnostic)
        executor = FakeExecutor(error=error)
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))

        # Narrative succeeds; KPI fails
        assert result.status == "partial"
        assert result.succeeded_widgets == 1
        assert result.failed_widgets == 1
        kpi_result = result.widget_results[1]
        assert kpi_result.status is WidgetPreviewStatus.EXECUTION_FAILED
        assert kpi_result.error is not None
        assert kpi_result.error.retryable is True

    def test_timeout_error_produces_execution_failed_widget(self) -> None:
        diagnostic = QueryEngineFailureDiagnostic(
            kind=QueryEngineFailureKind.TIMEOUT,
            engine="fake",
            cause_class="TimeoutError",
            cause_hash="cafebabe" * 4,
            retryable=True,
            timeout_seconds=20,
        )
        error = QueryEngineTimeoutError("fake timeout", diagnostic=diagnostic)
        executor = FakeExecutor(error=error)
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))

        kpi_result = result.widget_results[1]
        assert kpi_result.status is WidgetPreviewStatus.EXECUTION_FAILED

    def test_partial_failure_status_when_some_widgets_succeed(self) -> None:
        """Mix a good widget with a bad widget to confirm 'partial' status."""
        call_count = 0

        class PartialExecutor:
            def execute(self, compiled: CompiledMetricQuery) -> MetricResult:
                nonlocal call_count
                call_count += 1
                # First call succeeds, second raises
                if call_count == 2:
                    raise QueryEngineError("second widget failed")
                return MetricResult(
                    metric_query_id=compiled.compiled_query.metric_query_id,
                    rows=[{"metric_value": 0.7}],
                    result_summary=ResultSummary(
                        row_count=1, top_rows_summary=[], truncated=False
                    ),
                    metric_provenance=compiled.metric_provenance,
                    caveats=[],
                    validation_status="validated",
                    sql_hash=compiled.compiled_query.sql_hash,
                    query_engine_metadata=QueryEngineMetadata(
                        engine="fake",
                        dialect=QueryDialect.DUCKDB,
                        elapsed_ms=1,
                        rows_returned=1,
                        timeout_applied=True,
                        max_rows_applied=1000,
                        semantic_contract_status="unknown",
                    ),
                )

        service = DashboardPreviewService(executor=PartialExecutor(), registry=get_registry())
        result = service.preview(DashboardPreviewRequest(spec=_multi_widget_spec()))

        assert result.status == "partial"
        assert result.succeeded_widgets >= 1
        assert result.failed_widgets >= 1

    def test_result_never_exposes_internal_sql(self) -> None:
        executor = FakeExecutor(rows=[{"metric_value": 0.55}])
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))
        payload = dashboard_preview_payload(result)

        # Serialize to JSON and scan for SQL keywords that shouldn't appear
        payload_text = json.dumps(payload)
        assert "SELECT" not in payload_text
        assert "internal_sql" not in payload_text
        assert "FROM " not in payload_text

    def test_registry_checksum_present_in_result(self) -> None:
        service = self._service()
        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))

        assert result.registry_checksum
        assert len(result.registry_checksum) >= 8

    def test_preview_id_propagated_from_request(self) -> None:
        service = self._service()
        request = DashboardPreviewRequest(preview_id="dprev_test123", spec=_team_kpi_spec())

        result = service.preview(request)

        assert result.preview_id == "dprev_test123"

    def test_safety_classification_always_safe_metric_query(self) -> None:
        service = self._service()
        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))

        assert result.safety_classification is SafetyClassification.SAFE_METRIC_QUERY
        for widget_result in result.widget_results:
            if widget_result.status is WidgetPreviewStatus.OK:
                assert widget_result.safety_classification is SafetyClassification.SAFE_METRIC_QUERY

    def test_metric_provenance_present_in_successful_widget(self) -> None:
        executor = FakeExecutor()
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))

        kpi_result = result.widget_results[1]
        assert kpi_result.metric_provenance is not None
        assert "team.combat_round_win_rate" in kpi_result.metric_provenance.metric_ids

    def test_caveats_forwarded_from_metric_result(self) -> None:
        executor = FakeExecutor()
        service = self._service(executor)

        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))

        kpi_result = result.widget_results[1]
        # caveats may be empty for this metric, but the field must exist
        assert isinstance(kpi_result.caveats, list)

    def test_elapsed_ms_present_on_data_widgets(self) -> None:
        """Data widgets must have elapsed_ms recorded; narrative widgets may not."""
        service = self._service()
        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))

        # KPI widget (index 1) should always have elapsed_ms
        kpi_result = result.widget_results[1]
        assert kpi_result.elapsed_ms is not None
        assert kpi_result.elapsed_ms >= 0


# ---------------------------------------------------------------------------
# Payload redaction tests
# ---------------------------------------------------------------------------


class TestDashboardPreviewPayload:
    def _service(self) -> DashboardPreviewService:
        return DashboardPreviewService(executor=FakeExecutor(), registry=get_registry())

    def test_payload_has_required_keys(self) -> None:
        service = self._service()
        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))
        payload = dashboard_preview_payload(result)

        assert "status" in payload
        assert "preview_id" in payload
        assert "dashboard_id" in payload
        assert "title" in payload
        assert "registry_checksum" in payload
        assert "safety_classification" in payload
        assert "widgets" in payload

    def test_payload_no_internal_sql_field(self) -> None:
        service = self._service()
        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))
        payload_text = json.dumps(dashboard_preview_payload(result))

        assert "internal_sql" not in payload_text
        assert "SELECT" not in payload_text

    def test_payload_widget_has_metric_provenance_and_sql_hash(self) -> None:
        service = self._service()
        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))
        payload = dashboard_preview_payload(result)

        kpi_widget = payload["widgets"][1]
        assert "metric_provenance" in kpi_widget
        assert "sql_hash" in kpi_widget
        assert "query_engine_metadata" in kpi_widget

    def test_failed_widget_has_typed_error(self) -> None:
        diagnostic = QueryEngineFailureDiagnostic(
            kind=QueryEngineFailureKind.TIMEOUT,
            engine="fake",
            cause_class="TimeoutError",
            cause_hash="cafebabe" * 4,
            retryable=True,
            timeout_seconds=20,
        )
        error = QueryEngineTimeoutError("timed out", diagnostic=diagnostic)
        service = DashboardPreviewService(
            executor=FakeExecutor(error=error), registry=get_registry()
        )
        result = service.preview(DashboardPreviewRequest(spec=_team_kpi_spec()))
        payload = dashboard_preview_payload(result)

        # Narrative widget succeeds; KPI widget fails
        kpi_payload = payload["widgets"][1]
        assert kpi_payload["status"] == "execution_failed"
        assert "error" in kpi_payload
        error_data = kpi_payload["error"]
        assert error_data["kind"] == "query_engine"
        assert "internal_sql" not in json.dumps(error_data)


# ---------------------------------------------------------------------------
# API route integration tests
# ---------------------------------------------------------------------------


def _test_settings() -> Settings:
    return Settings(environment="test")


def _test_client_with_fake_executor(
    executor: FakeExecutor | None = None,
) -> TestClient:
    active_executor = executor or FakeExecutor()
    app = create_app(
        settings=_test_settings(),
        executor=active_executor,
    )
    return TestClient(app, raise_server_exceptions=True)


class TestDashboardPreviewAPIRoute:
    def test_preview_route_returns_200_for_valid_spec(self) -> None:
        client = _test_client_with_fake_executor()
        spec = _team_kpi_spec()
        payload = {"spec": spec.model_dump(mode="json")}

        response = client.post("/dashboards/preview", json=payload)

        assert response.status_code == 200
        data = response.json()
        assert data["status"] in ("ok", "partial", "failed")
        assert "widgets" in data

    def test_preview_route_requires_auth_in_production_env(self) -> None:
        """In non-test environments, requests without auth should get 401."""
        from cs2_analytics_agent.settings import SecuritySettings

        prod_settings = Settings(
            environment="production",
            security=SecuritySettings(
                api_key="test-secret-key-padded-to-32-plus-characters",  # type: ignore[arg-type]
                auth_mode="api_key",
            ),
        )
        app = create_app(settings=prod_settings, executor=FakeExecutor())
        client = TestClient(app, raise_server_exceptions=False)
        spec = _team_kpi_spec()
        payload = {"spec": spec.model_dump(mode="json")}

        response = client.post("/dashboards/preview", json=payload)

        assert response.status_code == 401

    def test_preview_route_response_has_no_sql_leakage(self) -> None:
        client = _test_client_with_fake_executor()
        spec = _team_kpi_spec()
        payload = {"spec": spec.model_dump(mode="json")}

        response = client.post("/dashboards/preview", json=payload)

        response_text = response.text
        assert "internal_sql" not in response_text
        assert "SELECT" not in response_text

    def test_preview_route_partial_failure_still_returns_200(self) -> None:
        """Partial previews (some widgets OK, some failed) return 200 with mixed statuses."""
        call_count = 0

        class PartialExecutor:
            def execute(self, compiled: CompiledMetricQuery) -> MetricResult:
                nonlocal call_count
                call_count += 1
                if call_count == 1:
                    raise QueryEngineError("first widget failed")
                return MetricResult(
                    metric_query_id=compiled.compiled_query.metric_query_id,
                    rows=[],
                    result_summary=ResultSummary(row_count=0, truncated=False),
                    metric_provenance=compiled.metric_provenance,
                    caveats=[],
                    validation_status="validated",
                    sql_hash=compiled.compiled_query.sql_hash,
                    query_engine_metadata=QueryEngineMetadata(
                        engine="fake",
                        dialect=QueryDialect.DUCKDB,
                        elapsed_ms=1,
                        rows_returned=0,
                        timeout_applied=True,
                        max_rows_applied=1000,
                        semantic_contract_status="unknown",
                    ),
                )

        app = create_app(settings=_test_settings(), executor=PartialExecutor())
        client = TestClient(app, raise_server_exceptions=True)
        spec = _multi_widget_spec()
        payload = {"spec": spec.model_dump(mode="json")}

        response = client.post("/dashboards/preview", json=payload)

        assert response.status_code == 200
        data = response.json()
        assert data["status"] in ("partial", "failed")

    def test_dashboard_widget_failed_audit_event_carries_compiler_checksum(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """dashboard_widget_failed must carry compiler_checksum,
        symmetric with its dashboard_widget_executed sibling -- exercised
        end-to-end through the real /dashboards/preview route, not a
        synthetic call, so a silent regression on this audit path is caught."""
        import logging

        from cs2_metric_compiler.compiler_fingerprint import COMPILER_SOURCE_CHECKSUM

        caplog.set_level("INFO", logger="cs2_analytics_agent.audit")
        audit_logger = logging.getLogger("cs2_analytics_agent.audit")
        audit_logger.addHandler(caplog.handler)
        try:
            failing_executor = FakeExecutor(error=QueryEngineError("widget execution failed"))
            app = create_app(settings=_test_settings(), executor=failing_executor)
            client = TestClient(app, raise_server_exceptions=True)
            spec = _team_kpi_spec()
            payload = {"spec": spec.model_dump(mode="json")}

            response = client.post("/dashboards/preview", json=payload)
        finally:
            audit_logger.removeHandler(caplog.handler)

        assert response.status_code == 200
        records = [
            r for r in caplog.records if getattr(r, "event_type", None) == "dashboard_widget_failed"
        ]
        assert records, "expected at least one dashboard_widget_failed audit record"
        assert records[-1].__dict__.get("compiler_checksum") == COMPILER_SOURCE_CHECKSUM

    def test_preview_route_widget_statuses_match_execution_outcomes(self) -> None:
        executor = FakeExecutor(rows=[{"metric_value": 0.77}])
        client = _test_client_with_fake_executor(executor)
        spec = _team_kpi_spec()
        payload = {"spec": spec.model_dump(mode="json")}

        response = client.post("/dashboards/preview", json=payload)

        data = response.json()
        kpi_widget = data["widgets"][1]
        assert kpi_widget["status"] == "ok"
        assert kpi_widget["row_count"] == 1
        assert "sql_hash" in kpi_widget
        assert "metric_provenance" in kpi_widget

    def test_preview_route_no_time_window_widget_succeeds_by_default(self) -> None:
        """create_app's DashboardPreviewService must be wired with the
        dashboard profile (require_time_window=False) end-to-end via
        composition.build_validation_policy, not just when constructed by hand."""
        client = _test_client_with_fake_executor(FakeExecutor(rows=[{"metric_value": 0.65}]))
        spec = _kpi_spec_without_time_window()
        payload = {"spec": spec.model_dump(mode="json")}

        response = client.post("/dashboards/preview", json=payload)

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "ok"
        assert data["widgets"][0]["status"] == "ok"

    def test_preview_route_dashboard_profile_env_override_requires_time_window(self) -> None:
        """CS2_AGENT_VALIDATION__DASHBOARD__REQUIRE_TIME_WINDOW=true must
        flip the dashboard preview path to reject widgets with no time_window."""
        settings = Settings(
            environment="test",
            validation={"dashboard": {"require_time_window": True}},  # type: ignore[arg-type]
        )
        app = create_app(settings=settings, executor=FakeExecutor())
        client = TestClient(app, raise_server_exceptions=True)
        spec = _kpi_spec_without_time_window()
        payload = {"spec": spec.model_dump(mode="json")}

        response = client.post("/dashboards/preview", json=payload)

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "failed"
        assert data["widgets"][0]["status"] == "validation_failed"
