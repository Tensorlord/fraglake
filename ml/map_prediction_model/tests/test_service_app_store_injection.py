"""Proves MonitoringStore is injected via FastAPI Depends(get_store).

These tests demonstrate that:
  1. With NO override, every monitoring-observing endpoint (/metrics,
     /metrics/prometheus, /predict/*, /predict, /predict/ordered,
     /monitoring/labels) observes the real module-level `monitoring.STORE`
     singleton (production wiring is unchanged).
  2. With an override via `app.dependency_overrides[get_store]`, a test
     double is used by ALL of those same endpoints -- including
     success-path recording, db-error recording, registry-probe recording,
     retired-family error recording, delayed-label ingestion, and the
     Prometheus exposition -- WITHOUT monkeypatching the module `STORE`
     global. DI coverage is complete: there is no longer a
     split-brain where some paths bypass the override.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List
import sys

from fastapi.testclient import TestClient
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import monitoring
import predict_match_maps as pmm
import service_app


def _valid_request() -> dict:
    return {
        "match_datetime": "2026-03-01 18:00:00",
        "best_of": 3,
        "match_format": "Online",
        "team_x_hltv_id": 6665,
        "team_y_hltv_id": 4608,
    }


def _valid_ordered_request() -> dict:
    payload = _valid_request()
    payload["starting_team"] = "team_x"
    return payload


def _settings_with_db() -> service_app.ServiceSettings:
    return service_app.ServiceSettings(
        db_url="postgresql://map_model_infer_ro:pass@localhost:5432/db",
        db_expected_role="map_model_infer_ro",
        allow_legacy_db_env=False,
        artifacts_dir=str(service_app.BASE_DIR / "artifacts"),
        occurrence_model=None,
        decider_model=None,
        ordered_model=None,
        report_path=None,
        model_source="artifacts",
        mlflow_config=service_app.pmm.DEFAULT_MLFLOW_CONFIG_PATH,
        registry_stage="Production",
        registry_version_occurrence=None,
        registry_version_decider=None,
        registry_version_ordered_matrix=None,
        registry_fallback_to_artifacts=False,
        scoring_sql_path=service_app.pmm.DEFAULT_SCORING_SQL_PATH,
        db_connect_timeout_seconds=1,
        db_statement_timeout_ms=1000,
        db_max_attempts=1,
        db_retry_backoff_seconds=0.0,
        mlflow_probe_degraded_latency_seconds=1.5,
        mlflow_probe_degraded_error_rate=0.2,
        mlflow_probe_error_rate_min_samples=5,
    )


@pytest.fixture(autouse=True)
def _reset_monitoring_store() -> None:
    monitoring.reset_metrics()
    yield
    service_app.app.dependency_overrides.pop(service_app.get_store, None)
    monitoring.reset_metrics()


@dataclass
class FakeMonitoringStore:
    """Test double implementing every MonitoringStore method these endpoints use."""

    recorded_results: List[Dict[str, Any]] = field(default_factory=list)
    recorded_dependency_probes: List[Dict[str, Any]] = field(default_factory=list)
    recorded_delayed_labels: List[Dict[str, Any]] = field(default_factory=list)
    snapshot_marker: str = "FAKE_STORE_SNAPSHOT"

    def record_request_result(
        self,
        latency_seconds: float,
        success: bool,
        error_code: str | None = None,
    ) -> None:
        self.recorded_results.append(
            {
                "latency_seconds": latency_seconds,
                "success": success,
                "error_code": error_code,
            }
        )

    def record_dependency_probe(
        self,
        dependency: str,
        latency_seconds: float,
        success: bool,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        self.recorded_dependency_probes.append(
            {
                "dependency": dependency,
                "latency_seconds": latency_seconds,
                "success": success,
                "error_code": error_code,
                "error_message": error_message,
            }
        )

    def record_delayed_label(
        self,
        request_payload: Dict[str, Any],
        actual_map: str,
        observed_at: Any = None,
    ) -> Dict[str, Any]:
        self.recorded_delayed_labels.append(
            {
                "request_payload": request_payload,
                "actual_map": actual_map,
                "observed_at": observed_at,
            }
        )
        return {
            "matched_prediction": False,
            "request_key": "fake-key",
            "message": "No pending prediction found for delayed label payload.",
        }

    def snapshot(self) -> Dict[str, Any]:
        return {"marker": self.snapshot_marker, "requests_total": len(self.recorded_results)}


def _invalid_team_id_request() -> dict:
    return {
        "match_datetime": "2026-03-01 18:00:00",
        "best_of": 3,
        "match_format": "Online",
        "team_x_hltv_id": "not-an-int",
        "team_y_hltv_id": 4608,
    }


def test_metrics_uses_real_store_singleton_with_no_override() -> None:
    """Without dependency_overrides, /metrics reflects the real monitoring.STORE."""
    client = TestClient(service_app.app)

    response = client.get("/metrics")

    assert response.status_code == 200
    payload = response.json()
    # Real MonitoringStore.snapshot() shape (not the fake double's shape).
    assert "service" in payload
    assert payload == monitoring.STORE.snapshot()


def test_metrics_endpoint_uses_overridden_store_without_monkeypatching_module_store() -> None:
    """app.dependency_overrides swaps the store the /metrics handler observes.

    Crucially, `monitoring.STORE` itself is never monkeypatched/reassigned.
    """
    fake_store = FakeMonitoringStore()
    service_app.app.dependency_overrides[service_app.get_store] = lambda: fake_store

    client = TestClient(service_app.app)
    response = client.get("/metrics")

    assert response.status_code == 200
    assert response.json() == {"marker": "FAKE_STORE_SNAPSHOT", "requests_total": 0}

    # The real singleton is untouched -- it was never monkeypatched.
    assert monitoring.STORE.snapshot()["service"]["requests_total"] == 0


def test_predict_validation_failure_records_on_overridden_store_not_real_singleton() -> None:
    """A validation failure (the former service_app.py:471 STORE reference)
    records onto the injected store, not the real monitoring.STORE, when an
    override is installed.
    """
    fake_store = FakeMonitoringStore()
    service_app.app.dependency_overrides[service_app.get_store] = lambda: fake_store

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=_invalid_team_id_request())

    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "invalid_input"

    # Recorded on the fake double...
    assert len(fake_store.recorded_results) == 1
    assert fake_store.recorded_results[0]["success"] is False
    assert fake_store.recorded_results[0]["error_code"] == "invalid_input"

    # ...and NOT on the real singleton.
    assert monitoring.STORE.snapshot()["service"]["requests_total"] == 0


def test_predict_validation_failure_records_on_real_singleton_with_no_override() -> None:
    """With no override, the same validation-failure path still records onto
    the real monitoring.STORE singleton -- production wiring is unchanged.
    """
    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=_invalid_team_id_request())

    assert response.status_code == 422

    service_metrics = monitoring.STORE.snapshot()["service"]
    assert service_metrics["requests_total"] == 1
    assert service_metrics["requests_failed_total"] == 1


def test_predict_success_path_records_on_overridden_store_when_override_present(
    monkeypatch,
) -> None:
    """Completing the DI inverts the old split-brain pin: a
    successful prediction now records onto the injected override, NOT onto
    the real module-level monitoring.STORE, when an override is installed.
    """
    fake_store = FakeMonitoringStore()
    service_app.app.dependency_overrides[service_app.get_store] = lambda: fake_store

    # Mock pmm.run_prediction to return a minimal success response
    request_payload = {
        "match_datetime": "2026-03-01 18:00:00",
        "best_of": 3,
        "match_format": "Online",
        "team_x_hltv_id": 6665,
        "team_y_hltv_id": 4608,
    }
    response_payload = {
        "request": request_payload,
        "predictions": [
            {
                "team_role": "team_x",
                "candidate_map": "Ancient",
                "probability": 0.7,
                "rank": 1,
            }
        ],
        "invariants": {
            "probability_sum": 1.0,
            "probability_sum_tolerance": 1e-6,
            "rank_tie_break": "candidate_map_ascending",
        },
    }

    def _fake_run_prediction(_args):
        monitoring.record_prediction_payload(
            request_payload, response_payload["predictions"], predicted_at_epoch=100.0
        )
        return request_payload, None, response_payload

    monkeypatch.setattr(service_app.pmm, "run_prediction", _fake_run_prediction)
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=request_payload)

    assert response.status_code == 200

    # Verify the fake store DID record the success (full DI coverage).
    assert len(fake_store.recorded_results) == 1
    assert fake_store.recorded_results[0]["success"] is True

    # Verify the real singleton was NOT touched by this request.
    assert monitoring.STORE.snapshot()["service"]["requests_total"] == 0


def test_predict_success_path_records_on_real_singleton_with_no_override(
    monkeypatch,
) -> None:
    """With no override, the success path still records onto the real
    module-level monitoring.STORE -- production wiring is unchanged.
    """
    request_payload = _valid_request()
    response_payload = {
        "request": request_payload,
        "predictions": [
            {
                "team_role": "team_x",
                "candidate_map": "Ancient",
                "probability": 0.7,
                "rank": 1,
            }
        ],
        "invariants": {
            "probability_sum": 1.0,
            "probability_sum_tolerance": 1e-6,
            "rank_tie_break": "candidate_map_ascending",
        },
    }

    def _fake_run_prediction(_args):
        return request_payload, None, response_payload

    monkeypatch.setattr(service_app.pmm, "run_prediction", _fake_run_prediction)
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=request_payload)

    assert response.status_code == 200
    service_metrics = monitoring.STORE.snapshot()["service"]
    assert service_metrics["requests_total"] == 1
    assert service_metrics["requests_failed_total"] == 0


def test_predict_db_error_records_on_overridden_store_when_override_present(
    monkeypatch,
) -> None:
    """The db-error request-result recording site (former service_app.py
    ~:603/:624) now observes a get_store override too.
    """
    fake_store = FakeMonitoringStore()
    service_app.app.dependency_overrides[service_app.get_store] = lambda: fake_store

    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (_ for _ in ()).throw(service_app.pmm.DatabaseAccessError("db down")),
    )
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=_valid_request())

    assert response.status_code == 503
    assert len(fake_store.recorded_results) == 1
    assert fake_store.recorded_results[0]["success"] is False
    assert fake_store.recorded_results[0]["error_code"] == "database_unavailable"

    # Real singleton untouched.
    assert monitoring.STORE.snapshot()["service"]["requests_total"] == 0


def test_predict_db_error_records_on_real_singleton_with_no_override(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (_ for _ in ()).throw(service_app.pmm.DatabaseAccessError("db down")),
    )
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=_valid_request())

    assert response.status_code == 503
    service_metrics = monitoring.STORE.snapshot()["service"]
    assert service_metrics["requests_total"] == 1
    assert service_metrics["errors_by_code"]["database_unavailable"] == 1


def test_predict_registry_error_records_probe_and_result_on_overridden_store(
    monkeypatch,
) -> None:
    """The registry-probe recording site (former service_app.py ~:615) now
    observes a get_store override too.
    """
    fake_store = FakeMonitoringStore()
    service_app.app.dependency_overrides[service_app.get_store] = lambda: fake_store

    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (_ for _ in ()).throw(service_app.pmm.RegistryLoadError("mlflow unavailable")),
    )
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=_valid_request())

    assert response.status_code == 503
    assert response.json()["detail"]["code"] == "model_registry_unavailable"

    assert len(fake_store.recorded_dependency_probes) == 1
    assert fake_store.recorded_dependency_probes[0]["dependency"] == "mlflow_registry"
    assert fake_store.recorded_dependency_probes[0]["success"] is False
    assert len(fake_store.recorded_results) == 1
    assert fake_store.recorded_results[0]["error_code"] == "model_registry_unavailable"

    # Real singleton untouched by either recording call.
    real_snapshot = monitoring.STORE.snapshot()
    assert real_snapshot["service"]["requests_total"] == 0
    assert real_snapshot["dependencies"] == {}


def test_predict_registry_error_records_on_real_singleton_with_no_override(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (_ for _ in ()).throw(service_app.pmm.RegistryLoadError("mlflow unavailable")),
    )
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=_valid_request())

    assert response.status_code == 503
    snapshot = monitoring.STORE.snapshot()
    assert snapshot["service"]["errors_by_code"]["model_registry_unavailable"] == 1
    assert snapshot["dependencies"]["mlflow_registry"]["checks_failed_total"] == 1


@pytest.mark.parametrize(
    "path,payload,expected_family",
    [
        ("/predict", _valid_request(), "legacy"),
        ("/predict/ordered", _valid_ordered_request(), pmm.ORDERED_TARGET),
    ],
)
def test_retired_family_error_records_on_overridden_store_when_override_present(
    path: str, payload: dict, expected_family: str
) -> None:
    """The retired-model-family error recording site (former service_app.py
    ~:640) now observes a get_store override too.
    """
    fake_store = FakeMonitoringStore()
    service_app.app.dependency_overrides[service_app.get_store] = lambda: fake_store

    client = TestClient(service_app.app)
    response = client.post(path, json=payload)

    assert response.status_code == 410
    assert len(fake_store.recorded_results) == 1
    assert fake_store.recorded_results[0]["success"] is False

    assert monitoring.STORE.snapshot()["service"]["requests_total"] == 0


@pytest.mark.parametrize(
    "path,payload",
    [
        ("/predict", _valid_request()),
        ("/predict/ordered", _valid_ordered_request()),
    ],
)
def test_retired_family_error_records_on_real_singleton_with_no_override(path: str, payload: dict) -> None:
    client = TestClient(service_app.app)
    response = client.post(path, json=payload)

    assert response.status_code == 410
    assert monitoring.STORE.snapshot()["service"]["requests_total"] == 1


def test_ingest_delayed_label_records_on_overridden_store_when_override_present() -> None:
    """The /monitoring/labels endpoint now observes a get_store override too."""
    fake_store = FakeMonitoringStore()
    service_app.app.dependency_overrides[service_app.get_store] = lambda: fake_store

    request = _valid_request()
    client = TestClient(service_app.app)
    response = client.post(
        "/monitoring/labels",
        json={"request": request, "actual_map": "Ancient", "observed_at": "1970-01-01T00:03:00Z"},
    )

    # The fake store reports no matched prediction (it doesn't track pending
    # predictions), so the endpoint surfaces 404 -- what matters here is that
    # the call landed on the override, not the real singleton.
    assert response.status_code == 404
    assert len(fake_store.recorded_delayed_labels) == 1
    assert fake_store.recorded_delayed_labels[0]["actual_map"] == "Ancient"

    assert monitoring.STORE.snapshot()["model_behavior"]["delayed_label_performance"]["processed_total"] == 0


def test_ingest_delayed_label_records_on_real_singleton_with_no_override() -> None:
    request = _valid_request()
    monitoring.record_prediction_payload(
        request_payload=request,
        predictions=[
            {"candidate_map": "Ancient", "p_occurrence": 0.8},
            {"candidate_map": "Nuke", "p_occurrence": 0.2},
        ],
        predicted_at_epoch=100.0,
    )

    client = TestClient(service_app.app)
    response = client.post(
        "/monitoring/labels",
        json={"request": request, "actual_map": "Ancient", "observed_at": "1970-01-01T00:03:00Z"},
    )

    assert response.status_code == 200
    delayed = monitoring.STORE.snapshot()["model_behavior"]["delayed_label_performance"]
    assert delayed["processed_total"] == 1
    assert delayed["top1_accuracy"] == 1.0


def test_metrics_prometheus_uses_overridden_store_snapshot_when_override_present() -> None:
    """The /metrics/prometheus endpoint now observes a get_store override too.

    We populate the REAL singleton with one recorded request first, so if the
    endpoint (bug-for-bug) fell back to `monitoring.STORE` the exposition
    text would show `..._requests_total 1`. The override's flat-shaped fake
    snapshot has no "service" key, so prometheus_exposition renders 0 for
    every service metric when fed the fake -- a genuine, non-vacuous
    divergence from what the real singleton would render.
    """
    monitoring.record_request_result(latency_seconds=0.05, success=True)
    assert monitoring.STORE.snapshot()["service"]["requests_total"] == 1

    fake_store = FakeMonitoringStore()
    service_app.app.dependency_overrides[service_app.get_store] = lambda: fake_store

    client = TestClient(service_app.app)
    response = client.get("/metrics/prometheus")

    assert response.status_code == 200
    assert response.text == monitoring.prometheus_exposition(fake_store.snapshot())
    assert "cs_map_prediction_service_requests_total 0" in response.text
    assert "cs_map_prediction_service_requests_total 1" not in response.text


def test_metrics_prometheus_uses_real_store_snapshot_with_no_override() -> None:
    monitoring.record_request_result(latency_seconds=0.05, success=True)
    assert monitoring.STORE.snapshot()["service"]["requests_total"] == 1

    client = TestClient(service_app.app)
    response = client.get("/metrics/prometheus")

    assert response.status_code == 200
    assert response.text == monitoring.prometheus_exposition(monitoring.STORE.snapshot())
    assert "cs_map_prediction_service_requests_total 1" in response.text
