from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import monitoring


def _request_payload() -> dict:
    return {
        "match_datetime": "2026-03-01 18:00:00",
        "best_of": 3,
        "match_format": "Online",
        "team_x_hltv_id": 6665,
        "team_y_hltv_id": 4608,
    }


@pytest.fixture(autouse=True)
def _reset_monitoring_store() -> None:
    monitoring.reset_metrics()
    yield
    monitoring.reset_metrics()


def test_missing_feature_and_drift_metrics_are_recorded() -> None:
    monitoring.record_missing_features("occurrence", missing_cells=2, observed_cells=10)
    monitoring.record_missing_features("decider", missing_cells=1, observed_cells=10)
    monitoring.record_prediction_distribution("p_occurrence", [0.1, 0.2, 0.8, 0.9])
    monitoring.record_prediction_distribution("p_occurrence", [0.9, 0.9, 0.95, 0.8])

    snapshot = monitoring.metrics_snapshot()
    data_quality = snapshot["data_quality"]
    drift = snapshot["model_behavior"]["prediction_distribution_drift"]["p_occurrence"]

    assert data_quality["missing_feature_cells_total"] == 3
    assert data_quality["observed_feature_cells_total"] == 20
    assert data_quality["missing_feature_rate"] == pytest.approx(0.15, abs=1e-12)
    assert drift["updates"] == 2
    assert drift["last"] >= 0.0


def test_delayed_label_evaluation_tracks_accuracy_and_lag() -> None:
    request = _request_payload()
    monitoring.record_prediction_payload(
        request_payload=request,
        predictions=[
            {"candidate_map": "Ancient", "p_occurrence": 0.75},
            {"candidate_map": "Nuke", "p_occurrence": 0.25},
        ],
        predicted_at_epoch=100.0,
    )

    result = monitoring.record_delayed_label(
        request_payload=request,
        actual_map="Ancient",
        observed_at="1970-01-01T00:03:00Z",
    )
    snapshot = monitoring.metrics_snapshot()
    delayed = snapshot["model_behavior"]["delayed_label_performance"]

    assert result["matched_prediction"] is True
    assert result["top1_correct"] is True
    assert delayed["processed_total"] == 1
    assert delayed["top1_accuracy"] == 1.0
    assert delayed["average_label_lag_seconds"] == pytest.approx(80.0, abs=1e-12)


def test_dependency_probe_metrics_track_reachability_latency_and_errors() -> None:
    monitoring.record_dependency_probe("mlflow_registry", latency_seconds=0.2, success=True)
    monitoring.record_dependency_probe(
        "mlflow_registry",
        latency_seconds=0.4,
        success=False,
        error_code="registry_probe_failed",
        error_message="connection refused",
    )

    snapshot = monitoring.metrics_snapshot()
    dependency = snapshot["dependencies"]["mlflow_registry"]

    assert dependency["checks_total"] == 2
    assert dependency["checks_failed_total"] == 1
    assert dependency["error_rate"] == pytest.approx(0.5, abs=1e-12)
    assert dependency["consecutive_failures"] == 1
    assert dependency["errors_by_code"]["registry_probe_failed"] == 1
    assert dependency["last_probe_success"] is False
    assert dependency["latency"]["p95_seconds"] >= 0.2


def test_prometheus_exposition_contains_stack_native_metrics() -> None:
    monitoring.record_request_result(latency_seconds=0.4, success=True)
    monitoring.record_request_result(latency_seconds=0.8, success=False, error_code="database_unavailable")
    monitoring.record_missing_features("occurrence", missing_cells=2, observed_cells=10)
    monitoring.record_prediction_distribution("p_occurrence", [0.1, 0.2, 0.8, 0.9])
    monitoring.record_prediction_distribution("p_occurrence", [0.8, 0.85, 0.9, 0.95])
    monitoring.record_dependency_probe(
        "mlflow_registry",
        latency_seconds=0.3,
        success=False,
        error_code="registry_probe_failed",
    )

    exposition = monitoring.prometheus_exposition()

    assert "# TYPE cs_map_prediction_service_requests_total counter" in exposition
    assert '# TYPE cs_map_prediction_data_missing_feature_rate_by_target gauge' in exposition
    assert 'cs_map_prediction_service_errors_by_code_total{code="database_unavailable"} 1' in exposition
    assert 'cs_map_prediction_data_missing_feature_rate_by_target{target="occurrence"} 0.2' in exposition
    assert 'cs_map_prediction_model_prediction_distribution_drift_last{metric="p_occurrence"}' in exposition
    assert 'cs_map_prediction_dependency_up{dependency="mlflow_registry"} 0' in exposition
    assert 'cs_map_prediction_dependency_errors_by_code_total{code="registry_probe_failed",dependency="mlflow_registry"} 1' in exposition
