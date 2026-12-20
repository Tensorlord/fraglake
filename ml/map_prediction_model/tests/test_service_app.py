from dataclasses import replace
from pathlib import Path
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
    monitoring.reset_metrics()


def test_health_returns_ok() -> None:
    client = TestClient(service_app.app)
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_ready_returns_503_when_readiness_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        service_app,
        "collect_readiness_status",
        lambda _settings: {
            "checks": {"runtime_dependencies": "ok", "mlflow_registry_dependency": "unavailable"},
            "errors": [{"code": "database", "message": "down"}],
            "dependencies": {"mlflow": {"status": "unavailable"}},
        },
    )
    client = TestClient(service_app.app)
    response = client.get("/ready")

    assert response.status_code == 503
    payload = response.json()
    assert payload["status"] == "not_ready"
    assert payload["errors"][0]["code"] == "database"
    assert payload["dependencies"]["mlflow"]["status"] == "unavailable"


def test_ready_returns_200_when_readiness_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        service_app,
        "collect_readiness_status",
        lambda _settings: {
            "checks": {"database": "ok", "mlflow_registry_dependency": "ok"},
            "errors": [],
            "dependencies": {"mlflow": {"status": "ok"}},
        },
    )
    client = TestClient(service_app.app)
    response = client.get("/ready")

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "ready"
    assert payload["checks"]["database"] == "ok"
    assert payload["dependencies"]["mlflow"]["status"] == "ok"


def test_load_settings_uses_strict_defaults_and_ignores_legacy_db_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MAP_MODEL_INFER_DB_URL", raising=False)
    monkeypatch.delenv("MAP_MODEL_ALLOW_LEGACY_DB_ENV", raising=False)
    monkeypatch.setenv("MAP_MODEL_DATABASE_URL", "postgresql://legacy_user:pass@localhost:5432/db")
    monkeypatch.setenv("DATABASE_URL", "postgresql://legacy_user:pass@localhost:5432/db")

    settings = service_app.load_settings()

    assert settings.db_url is None
    assert settings.allow_legacy_db_env is False
    assert settings.model_source == "registry"
    assert settings.registry_fallback_to_artifacts is False


def test_metrics_returns_monitoring_snapshot() -> None:
    client = TestClient(service_app.app)
    response = client.get("/metrics")

    assert response.status_code == 200
    payload = response.json()
    assert "service" in payload
    assert "data_quality" in payload
    assert "model_behavior" in payload


def test_prometheus_metrics_returns_text_exposition() -> None:
    monitoring.record_request_result(latency_seconds=0.25, success=True)
    client = TestClient(service_app.app)
    response = client.get("/metrics/prometheus")

    assert response.status_code == 200
    assert "# TYPE cs_map_prediction_service_requests_total counter" in response.text
    assert response.headers["content-type"].startswith("text/plain")


def test_predict_team_pick_unordered_v2_records_success_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    request = _valid_request()
    response_payload = {
        "request": request,
        "predictions": [
            {
                "team_role": "team_x",
                "candidate_map": "Ancient",
                "probability": 0.7,
                "rank": 1,
            },
            {
                "team_role": "team_y",
                "candidate_map": "Nuke",
                "probability": 0.3,
                "rank": 1,
            },
        ],
        "invariants": {
            "probability_sum": 1.0,
            "probability_sum_tolerance": 1e-6,
            "rank_tie_break": "candidate_map_ascending",
        },
    }

    def _fake_run_prediction(_args):
        monitoring.record_prediction_payload(request, response_payload["predictions"], predicted_at_epoch=100.0)
        return request, None, response_payload

    monkeypatch.setattr(service_app.pmm, "run_prediction", _fake_run_prediction)
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    predict_response = client.post("/predict/team-pick/unordered-v2", json=request)
    assert predict_response.status_code == 200

    metrics_response = client.get("/metrics")
    service_metrics = metrics_response.json()["service"]
    assert service_metrics["requests_total"] == 1
    assert service_metrics["requests_failed_total"] == 0
    assert service_metrics["error_rate"] == 0.0


@pytest.mark.parametrize(
    ("path", "request_payload", "expected_family"),
    [
        ("/predict", _valid_request(), "legacy"),
        ("/predict/ordered", _valid_ordered_request(), pmm.ORDERED_TARGET),
    ],
)
def test_retired_http_routes_return_410_before_prediction(
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    request_payload: dict,
    expected_family: str,
) -> None:
    def _unexpected_run_prediction(_args):
        raise AssertionError("retired routes must not execute prediction")

    def _unexpected_load_settings():
        raise AssertionError("retired routes must not load runtime settings")

    monkeypatch.setattr(service_app.pmm, "run_prediction", _unexpected_run_prediction)
    monkeypatch.setattr(service_app, "load_settings", _unexpected_load_settings)

    client = TestClient(service_app.app)
    response = client.post(path, json=request_payload)

    assert response.status_code == 410
    payload = response.json()["detail"]
    assert payload["code"] == "model_family_retired"
    assert payload["retired_family"] == expected_family
    assert "/predict/team-pick/unordered-v2" in payload["replacement"]["http_routes"]
    assert "/predict/team-pick/ordered-v2" in payload["replacement"]["http_routes"]
    assert "/predict/leftover-v2" in payload["replacement"]["http_routes"]
    assert pmm.TEAM_PICK_UNORDERED_V2_TARGET in payload["replacement"]["cli_modes"]
    assert pmm.TEAM_PICK_ORDERED_V2_TARGET in payload["replacement"]["cli_modes"]
    assert pmm.LEFTOVER_V2_TARGET in payload["replacement"]["cli_modes"]
    assert "compatibility window" in payload["compatibility_window_note"]

    metrics_response = client.get("/metrics")
    service_metrics = metrics_response.json()["service"]
    assert service_metrics["requests_total"] == 1
    assert service_metrics["requests_failed_total"] == 1
    assert service_metrics["errors_by_code"]["model_family_retired"] == 1


@pytest.mark.parametrize(
    ("path", "request_payload", "expected_mode", "expected_starting_team", "response_payload"),
    [
        (
            "/predict/team-pick/unordered-v2",
            _valid_request(),
            pmm.TEAM_PICK_UNORDERED_V2_TARGET,
            None,
            {
                "request": _valid_request(),
                "predictions": [
                    {
                        "team_role": "team_x",
                        "candidate_map": "Ancient",
                        "probability": 0.7,
                        "rank": 1,
                    }
                ],
                "invariants": {
                    "team_role_probability_sums": [
                        {"team_role": "team_x", "probability_sum": 1.0},
                        {"team_role": "team_y", "probability_sum": 1.0},
                    ],
                    "team_role_probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
                    "rank_tie_break": "candidate_map_ascending",
                },
            },
        ),
        (
            "/predict/team-pick/ordered-v2",
            _valid_ordered_request(),
            pmm.TEAM_PICK_ORDERED_V2_TARGET,
            "team_x",
            {
                "request": _valid_ordered_request(),
                "predictions": [
                    {
                        "team_role": "team_x",
                        "candidate_map": "Ancient",
                        "probability": 0.7,
                        "rank": 1,
                    }
                ],
                "invariants": {
                    "team_role_probability_sums": [
                        {"team_role": "team_x", "probability_sum": 1.0},
                        {"team_role": "team_y", "probability_sum": 1.0},
                    ],
                    "team_role_probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
                    "rank_tie_break": "candidate_map_ascending",
                },
            },
        ),
        (
            "/predict/leftover-v2",
            _valid_request(),
            pmm.LEFTOVER_V2_TARGET,
            None,
            {
                "request": _valid_request(),
                "predictions": [
                    {
                        "candidate_map": "Ancient",
                        "probability": 0.7,
                        "rank": 1,
                    }
                ],
                "invariants": {
                    "probability_sum": 1.0,
                    "probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
                    "rank_tie_break": "candidate_map_ascending",
                },
            },
        ),
    ],
)
def test_predict_v2_endpoints_route_to_explicit_v2_modes(
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    request_payload: dict,
    expected_mode: str,
    expected_starting_team: str | None,
    response_payload: dict,
) -> None:
    captured: dict = {}

    def _fake_run_prediction(args):
        captured["inference_mode"] = args.inference_mode
        captured["starting_team"] = args.starting_team
        return request_payload, None, response_payload

    monkeypatch.setattr(service_app.pmm, "run_prediction", _fake_run_prediction)
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post(path, json=request_payload)

    assert response.status_code == 200
    assert captured["inference_mode"] == expected_mode
    assert captured["starting_team"] == expected_starting_team


@pytest.mark.parametrize(
    ("path", "request_payload"),
    [
        ("/predict/team-pick/unordered-v2", {**_valid_request(), "best_of": 1}),
        ("/predict/team-pick/ordered-v2", {**_valid_ordered_request(), "best_of": 1}),
    ],
)
def test_predict_v2_team_pick_endpoints_return_not_applicable_for_bo1(path: str, request_payload: dict) -> None:
    client = TestClient(service_app.app)
    response = client.post(path, json=request_payload)

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "not_applicable"
    assert payload["detail"]["reason"] == pmm.TEAM_PICK_NOT_APPLICABLE_REASON


def test_predict_leftover_v2_accepts_missing_match_format(monkeypatch: pytest.MonkeyPatch) -> None:
    request_payload = _valid_request()
    request_payload.pop("match_format")

    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (
            request_payload,
            None,
            {
                "request": request_payload,
                "predictions": [{"candidate_map": "Ancient", "probability": 1.0, "rank": 1}],
                "invariants": {
                    "probability_sum": 1.0,
                    "probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
                    "rank_tie_break": "candidate_map_ascending",
                },
            },
        ),
    )
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=request_payload)

    assert response.status_code == 200
    assert "match_format" not in response.json()["request"]


def test_predict_leftover_v2_response_exposes_registry_model_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    request_payload = _valid_request()
    settings = replace(
        _settings_with_db(),
        model_source="registry",
        registry_alias_leftover_v2="champion",
    )

    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (
            request_payload,
            None,
            {
                "request": request_payload,
                "predictions": [{"candidate_map": "Ancient", "probability": 1.0, "rank": 1}],
                "invariants": {
                    "probability_sum": 1.0,
                    "probability_sum_tolerance": pmm.DECIDER_SUM_TOLERANCE,
                    "rank_tie_break": "candidate_map_ascending",
                },
            },
        ),
    )
    monkeypatch.setattr(
        service_app.pmm,
        "check_registry_readiness",
        lambda _args: {
            pmm.LEFTOVER_V2_TARGET: {
                "registered_model_name": "cs_map_prediction_leftover_v2",
                "resolved_version": "42",
                "current_stage": "Production",
                "model_uri": "models:/cs_map_prediction_leftover_v2/42",
            }
        },
    )
    monkeypatch.setattr(service_app, "load_settings", lambda: settings)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=request_payload)

    assert response.status_code == 200
    metadata = response.json()["metadata"]
    assert metadata["target"] == pmm.LEFTOVER_V2_TARGET
    assert metadata["model_source"] == "mlflow_registry"
    assert metadata["registry_stage"] == "Production"
    assert metadata["requested_alias"] == "champion"
    assert metadata["registered_model_name"] == "cs_map_prediction_leftover_v2"
    assert metadata["resolved_version"] == "42"
    assert metadata["prediction"]["prediction_count"] == 1


@pytest.mark.parametrize(
    ("path", "request_payload"),
    [
        ("/predict/team-pick/unordered-v2", {**_valid_request(), "team_x_hltv_id": "not-an-int"}),
        ("/predict/team-pick/ordered-v2", {**_valid_ordered_request(), "team_x_hltv_id": "not-an-int"}),
        ("/predict/leftover-v2", {**_valid_request(), "team_x_hltv_id": "not-an-int"}),
    ],
)
def test_predict_v2_endpoints_reject_non_integer_team_ids(path: str, request_payload: dict) -> None:
    client = TestClient(service_app.app)
    response = client.post(path, json=request_payload)

    assert response.status_code == 422
    payload = response.json()
    assert payload["detail"]["code"] == "invalid_input"
    assert payload["detail"]["field"] == "team_x_hltv_id"


def test_predict_team_pick_ordered_v2_requires_starting_team() -> None:
    client = TestClient(service_app.app)
    response = client.post("/predict/team-pick/ordered-v2", json=_valid_request())

    assert response.status_code == 422
    payload = response.json()
    assert payload["detail"]["code"] == "invalid_input"
    assert payload["detail"]["field"] == "starting_team"


def test_predict_team_pick_ordered_v2_rejects_invalid_starting_team_value() -> None:
    request = _valid_ordered_request()
    request["starting_team"] = 123

    client = TestClient(service_app.app)
    response = client.post("/predict/team-pick/ordered-v2", json=request)

    assert response.status_code == 422
    payload = response.json()
    assert payload["detail"]["code"] == "invalid_input"
    assert payload["detail"]["field"] == "starting_team"


def test_predict_ordered_retirement_takes_precedence_over_starting_team_validation() -> None:
    client = TestClient(service_app.app)
    response = client.post("/predict/ordered", json=_valid_request())
    assert response.status_code == 410
    assert response.json()["detail"]["code"] == "model_family_retired"


def test_predict_records_failure_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    request = _valid_request()

    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (_ for _ in ()).throw(service_app.pmm.DatabaseAccessError("db down")),
    )
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    predict_response = client.post("/predict/leftover-v2", json=request)
    assert predict_response.status_code == 503

    metrics_response = client.get("/metrics")
    service_metrics = metrics_response.json()["service"]
    assert service_metrics["requests_total"] == 1
    assert service_metrics["requests_failed_total"] == 1
    assert service_metrics["errors_by_code"]["database_unavailable"] == 1


def test_collect_readiness_status_returns_explicit_registry_error(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _settings_with_db()
    settings = service_app.ServiceSettings(
        **{
            **settings.__dict__,
            "model_source": "registry",
            "readiness_include_legacy_targets": True,
        }
    )
    monkeypatch.setattr(service_app.pmm, "_require_runtime_dependencies", lambda: None)
    monkeypatch.setattr(service_app.pmm, "resolve_scoring_schema", lambda _args: [])
    monkeypatch.setattr(
        service_app.pmm,
        "check_registry_readiness",
        lambda _args: (_ for _ in ()).throw(service_app.pmm.RegistryLoadError("mlflow unavailable")),
    )
    monkeypatch.setattr(service_app.pmm, "resolve_report_path", lambda _args: Path("dummy_report.json"))
    monkeypatch.setattr(service_app.pmm, "load_json", lambda _path: {"targets": {"ordered_matrix": {}}})
    monkeypatch.setattr(service_app.pmm, "resolve_inference_db_url", lambda _args: "postgresql://ok")
    monkeypatch.setattr(service_app.pmm, "resolve_db_retry_policy", lambda _args: object())
    monkeypatch.setattr(service_app.pmm, "check_database_connectivity", lambda _url, _policy: None)

    status = service_app.collect_readiness_status(settings)

    assert any(error["code"] == "model_registry_unavailable" for error in status["errors"])
    assert status["checks"]["mlflow_registry_dependency"] == "unavailable"
    assert status["dependencies"]["mlflow"]["status"] == "unavailable"
    dependency_metrics = monitoring.metrics_snapshot()["dependencies"]["mlflow_registry"]
    assert dependency_metrics["checks_total"] >= 1
    assert dependency_metrics["checks_failed_total"] >= 1


def test_collect_readiness_status_reports_mlflow_dependency_success(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _settings_with_db()
    settings = service_app.ServiceSettings(
        **{
            **settings.__dict__,
            "model_source": "registry",
            "mlflow_probe_degraded_latency_seconds": 1000.0,
        }
    )
    monkeypatch.setattr(service_app.pmm, "_require_runtime_dependencies", lambda: None)
    monkeypatch.setattr(service_app.pmm, "resolve_scoring_schema", lambda _args: [])
    probed_modes: list[str] = []
    loaded_report_targets: list[str] = []

    def _fake_check_registry_readiness(args):
        mode = getattr(args, "inference_mode", "")
        probed_modes.append(mode)
        return {
            mode: {
                "registered_model_name": f"cs_map_prediction_{mode}",
                "resolved_version": "7",
                "current_stage": "Production",
                "model_uri": f"models:/cs_map_prediction_{mode}/7",
            }
        }

    def _fake_load_inference_report(_args, target=None):
        loaded_report_targets.append(target)
        return {
            "targets": {
                str(target): {
                    "feature_profile": {"feature_profile_hash": "hash", "base_profile": "test"}
                }
            }
        }

    monkeypatch.setattr(service_app.pmm, "check_registry_readiness", _fake_check_registry_readiness)
    monkeypatch.setattr(service_app.pmm, "load_inference_report", _fake_load_inference_report)
    monkeypatch.setattr(
        service_app.pmm,
        "resolve_report_path",
        lambda _args: (_ for _ in ()).throw(AssertionError("v2 readiness should not require a local report path")),
    )
    monkeypatch.setattr(
        service_app.pmm,
        "check_ordered_artifact_consistency",
        lambda **_kwargs: (_ for _ in ()).throw(AssertionError("legacy ordered consistency should not run")),
    )
    monkeypatch.setattr(service_app.pmm, "resolve_inference_db_url", lambda _args: "postgresql://ok")
    monkeypatch.setattr(service_app.pmm, "resolve_db_retry_policy", lambda _args: object())
    monkeypatch.setattr(service_app.pmm, "check_database_connectivity", lambda _url, _policy: None)

    status = service_app.collect_readiness_status(settings)

    expected_targets = list(service_app.ACTIVE_V2_READINESS_TARGETS)
    assert probed_modes == expected_targets
    assert loaded_report_targets == expected_targets
    assert status["errors"] == []
    assert status["checks"]["model_registry"] == "ok"
    assert "model_registry_ordered" not in status["checks"]
    assert status["checks"]["mlflow_registry_dependency"] == "ok"
    assert "ordered_active_map_consistency" not in status["checks"]
    assert status["dependencies"]["mlflow"]["status"] == "ok"
    assert set(status["dependencies"]["mlflow"]["registry_models"]) == set(expected_targets)


def test_collect_readiness_status_reports_ordered_registry_error(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _settings_with_db()
    settings = service_app.ServiceSettings(
        **{
            **settings.__dict__,
            "model_source": "registry",
            "readiness_include_legacy_targets": True,
        }
    )
    monkeypatch.setattr(service_app.pmm, "_require_runtime_dependencies", lambda: None)
    monkeypatch.setattr(service_app.pmm, "resolve_scoring_schema", lambda _args: [])

    def _fake_check_registry_readiness(args):
        if getattr(args, "inference_mode", "legacy") == "ordered":
            raise service_app.pmm.RegistryLoadError("ordered_matrix registry model unavailable")
        return {
            "occurrence": {"registered_model_name": "occ_model", "resolved_version": "12"},
            "decider": {"registered_model_name": "dec_model", "resolved_version": "7"},
        }

    monkeypatch.setattr(service_app.pmm, "check_registry_readiness", _fake_check_registry_readiness)
    monkeypatch.setattr(service_app.pmm, "resolve_report_path", lambda _args: Path("dummy_report.json"))
    monkeypatch.setattr(service_app.pmm, "load_json", lambda _path: {"targets": {"ordered_matrix": {}}})
    monkeypatch.setattr(service_app.pmm, "resolve_inference_db_url", lambda _args: "postgresql://ok")
    monkeypatch.setattr(service_app.pmm, "resolve_db_retry_policy", lambda _args: object())
    monkeypatch.setattr(service_app.pmm, "check_database_connectivity", lambda _url, _policy: None)

    status = service_app.collect_readiness_status(settings)

    assert any(error["code"] == "model_registry_ordered_unavailable" for error in status["errors"])
    assert status["checks"]["model_registry"] == "ok"
    assert status["checks"]["mlflow_registry_dependency"] == "unavailable"


def test_collect_readiness_status_reports_stale_model_report_deployment(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _settings_with_db()
    settings = service_app.ServiceSettings(
        **{
            **settings.__dict__,
            "model_source": "registry",
            "readiness_include_legacy_targets": True,
        }
    )
    monkeypatch.setattr(service_app.pmm, "_require_runtime_dependencies", lambda: None)
    monkeypatch.setattr(service_app.pmm, "resolve_scoring_schema", lambda _args: [])
    monkeypatch.setattr(
        service_app.pmm,
        "check_registry_readiness",
        lambda _args: {
            "occurrence": {"registered_model_name": "occ_model", "resolved_version": "12"},
            "decider": {"registered_model_name": "dec_model", "resolved_version": "7"},
            "ordered_matrix": {"registered_model_name": "ord_model", "resolved_version": "4"},
        },
    )
    monkeypatch.setattr(service_app.pmm, "resolve_report_path", lambda _args: Path("dummy_report.json"))
    monkeypatch.setattr(
        service_app.pmm,
        "load_json",
        lambda _path: {
            "targets": {
                "ordered_matrix": {
                    "ordered_active_map_filter": {"pool": {"active_maps": ["ancient", "inferno", "mirage"]}}
                }
            }
        },
    )

    def _raise_stale(**_kwargs):
        raise service_app.pmm.PredictionContractError(
            "stale_model_report_deployment",
            "model/report mismatch",
            field="targets.ordered_matrix.ordered_active_map_filter.pool.active_maps",
        )

    monkeypatch.setattr(service_app.pmm, "check_ordered_artifact_consistency", _raise_stale)
    monkeypatch.setattr(service_app.pmm, "resolve_inference_db_url", lambda _args: "postgresql://ok")
    monkeypatch.setattr(service_app.pmm, "resolve_db_retry_policy", lambda _args: object())
    monkeypatch.setattr(service_app.pmm, "check_database_connectivity", lambda _url, _policy: None)

    status = service_app.collect_readiness_status(settings)

    assert any(error["code"] == "stale_model_report_deployment" for error in status["errors"])
    assert status["checks"]["ordered_active_map_consistency"] == "failed"


def test_predict_returns_explicit_registry_unavailable_error(monkeypatch: pytest.MonkeyPatch) -> None:
    request = _valid_request()
    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (_ for _ in ()).throw(service_app.pmm.RegistryLoadError("mlflow unavailable")),
    )
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/leftover-v2", json=request)

    assert response.status_code == 503
    payload = response.json()
    assert payload["detail"]["code"] == "model_registry_unavailable"

    metrics_response = client.get("/metrics")
    service_metrics = metrics_response.json()["service"]
    assert service_metrics["errors_by_code"]["model_registry_unavailable"] == 1
    dependency_metrics = metrics_response.json()["dependencies"]["mlflow_registry"]
    assert dependency_metrics["checks_total"] == 1
    assert dependency_metrics["checks_failed_total"] == 1


def test_predict_returns_service_unavailable_for_stale_model_report_error(monkeypatch: pytest.MonkeyPatch) -> None:
    request = _valid_ordered_request()
    monkeypatch.setattr(
        service_app.pmm,
        "run_prediction",
        lambda _args: (_ for _ in ()).throw(
            service_app.pmm.PredictionContractError(
                "stale_model_report_deployment",
                "model/report mismatch",
            )
        ),
    )
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/team-pick/ordered-v2", json=request)

    assert response.status_code == 503
    payload = response.json()
    assert payload["detail"]["code"] == "stale_model_report_deployment"


def test_predict_ordered_retired_route_ignores_missing_starting_team() -> None:
    client = TestClient(service_app.app)
    response = client.post("/predict/ordered", json=_valid_request())

    assert response.status_code == 410
    payload = response.json()
    assert payload["detail"]["code"] == "model_family_retired"
    assert payload["detail"]["retired_family"] == pmm.ORDERED_TARGET


def test_predict_ordered_retired_route_ignores_invalid_starting_team() -> None:
    request = _valid_ordered_request()
    request["starting_team"] = "coin_flip"

    client = TestClient(service_app.app)
    response = client.post("/predict/ordered", json=request)

    assert response.status_code == 410
    payload = response.json()
    assert payload["detail"]["code"] == "model_family_retired"
    assert payload["detail"]["retired_family"] == pmm.ORDERED_TARGET


def test_predict_ordered_retired_route_does_not_execute_prediction(monkeypatch: pytest.MonkeyPatch) -> None:
    request = _valid_ordered_request()

    def _unexpected_run_prediction(_args):
        raise AssertionError("retired ordered route must not execute prediction")

    monkeypatch.setattr(service_app.pmm, "run_prediction", _unexpected_run_prediction)
    monkeypatch.setattr(service_app, "load_settings", _settings_with_db)

    client = TestClient(service_app.app)
    response = client.post("/predict/ordered", json=request)

    assert response.status_code == 410
    assert response.json()["detail"]["code"] == "model_family_retired"


def test_ingest_delayed_label_records_performance() -> None:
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
    label_response = client.post(
        "/monitoring/labels",
        json={
            "request": request,
            "actual_map": "Ancient",
            "observed_at": "1970-01-01T00:03:00Z",
        },
    )

    assert label_response.status_code == 200
    result = label_response.json()["result"]
    assert result["top1_correct"] is True

    metrics_response = client.get("/metrics")
    delayed = metrics_response.json()["model_behavior"]["delayed_label_performance"]
    assert delayed["processed_total"] == 1
    assert delayed["top1_accuracy"] == 1.0
    assert delayed["pending_predictions"] == 0
