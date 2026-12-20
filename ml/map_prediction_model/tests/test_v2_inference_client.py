from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import v2_inference_client as client_mod


def _request() -> client_mod.V2PredictionRequest:
    return client_mod.V2PredictionRequest(
        match_datetime="2026-03-01 18:00:00",
        best_of=3,
        match_format="Online",
        team_x_hltv_id=6665,
        team_y_hltv_id=4608,
    )


def _metadata(target: client_mod.V2InferenceTarget) -> dict:
    return {
        "target": target.value,
        "model_source": "mlflow_registry",
        "registry_stage": "Production",
        "registered_model_name": f"cs_map_prediction_{target.value}",
        "resolved_version": "42",
        "requested_alias": "champion",
        "requested_version": None,
        "current_stage": "Production",
        "model_uri": f"models:/cs_map_prediction_{target.value}/42",
        "prediction": {"status": "ok", "prediction_count": 1},
    }


def _payload_for_target(target: client_mod.V2InferenceTarget) -> dict:
    request = _request().to_payload()
    payload = {
        "request": request,
        "metadata": _metadata(target),
        "invariants": {"rank_tie_break": "candidate_map_ascending"},
    }
    if target == client_mod.V2InferenceTarget.LEFTOVER_V2:
        payload["predictions"] = [{"candidate_map": "Ancient", "probability": 1.0, "rank": 1}]
        payload["invariants"] = {
            "probability_sum": 1.0,
            "probability_sum_tolerance": 1e-6,
            "rank_tie_break": "candidate_map_ascending",
        }
    else:
        payload["predictions"] = [
            {
                "team_role": "team_x",
                "candidate_map": "Ancient",
                "probability": 1.0,
                "rank": 1,
            }
        ]
        payload["invariants"] = {"rank_tie_break": "candidate_map_ascending_within_team_role"}
    return payload


class _Response:
    def __init__(self, status_code: int, payload: dict) -> None:
        self.status_code = status_code
        self._payload = payload

    def json(self) -> dict:
        return self._payload


class _FakeHttpClient:
    def __init__(self, payloads_by_route: dict[str, dict], status_code: int = 200) -> None:
        self.payloads_by_route = payloads_by_route
        self.status_code = status_code
        self.calls: list[tuple[str, dict]] = []

    def post(self, url: str, **kwargs):
        self.calls.append((url, dict(kwargs.get("json", {}))))
        return _Response(self.status_code, self.payloads_by_route[url])


class _TimeoutHttpClient:
    def post(self, _url: str, **_kwargs):
        raise client_mod.httpx.ReadTimeout("simulated timeout")


@pytest.mark.parametrize(
    ("target", "method_name", "expected_prediction_type"),
    [
        (
            client_mod.V2InferenceTarget.TEAM_PICK_UNORDERED_V2,
            "predict_team_pick_unordered",
            client_mod.TeamPickPrediction,
        ),
        (
            client_mod.V2InferenceTarget.TEAM_PICK_ORDERED_V2,
            "predict_team_pick_ordered",
            client_mod.TeamPickPrediction,
        ),
        (
            client_mod.V2InferenceTarget.LEFTOVER_V2,
            "predict_leftover",
            client_mod.LeftoverPrediction,
        ),
    ],
)
def test_v2_client_posts_typed_requests_to_each_active_v2_route(
    target: client_mod.V2InferenceTarget,
    method_name: str,
    expected_prediction_type: type,
) -> None:
    route = client_mod.V2_TARGET_ROUTES[target]
    fake_http = _FakeHttpClient({route: _payload_for_target(target)})
    client = client_mod.V2InferenceClient(http_client=fake_http)

    method = getattr(client, method_name)
    if target == client_mod.V2InferenceTarget.TEAM_PICK_ORDERED_V2:
        response = method(_request(), starting_team="team_x")
    else:
        response = method(_request())

    assert fake_http.calls[0][0] == route
    assert response.target == target
    assert response.metadata.model_source == "mlflow_registry"
    assert response.metadata.registered_model_name == f"cs_map_prediction_{target.value}"
    assert response.metadata.resolved_version == "42"
    assert isinstance(response.predictions[0], expected_prediction_type)


def test_v2_client_route_table_excludes_legacy_routes() -> None:
    routes = set(client_mod.V2_TARGET_ROUTES.values())

    assert "/predict" not in routes
    assert "/predict/ordered" not in routes
    assert routes == {
        "/predict/team-pick/unordered-v2",
        "/predict/team-pick/ordered-v2",
        "/predict/leftover-v2",
    }


def test_v2_client_rejects_local_artifacts_without_explicit_debug_flag() -> None:
    with pytest.raises(client_mod.V2InferenceClientConfigError, match="debug-only"):
        client_mod.V2InferenceClientConfig(model_source=client_mod.V2ModelSource.LOCAL_ARTIFACTS_DEBUG)

    config = client_mod.V2InferenceClientConfig(
        model_source=client_mod.V2ModelSource.LOCAL_ARTIFACTS_DEBUG,
        allow_local_artifacts_debug=True,
    )

    assert config.model_source == client_mod.V2ModelSource.LOCAL_ARTIFACTS_DEBUG


def test_v2_client_preserves_user_actionable_service_error_metadata() -> None:
    route = client_mod.V2_TARGET_ROUTES[client_mod.V2InferenceTarget.LEFTOVER_V2]
    fake_http = _FakeHttpClient(
        {
            route: {
                "detail": {
                    "code": "model_registry_unavailable",
                    "message": "MLflow registry unavailable",
                    "details": {
                        "target": "leftover_v2",
                        "user_action": "Check MLflow availability and model aliases.",
                    },
                }
            }
        },
        status_code=503,
    )
    client = client_mod.V2InferenceClient(http_client=fake_http)

    with pytest.raises(client_mod.V2InferenceServiceError) as exc:
        client.predict_leftover(_request())

    assert exc.value.code == "model_registry_unavailable"
    assert exc.value.status_code == 503
    assert exc.value.details["target"] == "leftover_v2"
    assert "MLflow" in exc.value.details["user_action"]


def test_v2_client_maps_http_timeout_to_service_error() -> None:
    client = client_mod.V2InferenceClient(
        config=client_mod.V2InferenceClientConfig(
            base_url="http://127.0.0.1:18080",
            timeout_seconds=12,
        ),
        http_client=_TimeoutHttpClient(),
    )

    with pytest.raises(client_mod.V2InferenceServiceError) as exc:
        client.predict_team_pick_unordered(_request())

    assert exc.value.code == "request_timeout"
    assert exc.value.status_code == 0
    assert exc.value.details["timeout_seconds"] == 12
    assert "12" in exc.value.message


def test_v2_client_requires_response_metadata() -> None:
    route = client_mod.V2_TARGET_ROUTES[client_mod.V2InferenceTarget.LEFTOVER_V2]
    payload = _payload_for_target(client_mod.V2InferenceTarget.LEFTOVER_V2)
    payload.pop("metadata")
    fake_http = _FakeHttpClient({route: payload})
    client = client_mod.V2InferenceClient(http_client=fake_http)

    with pytest.raises(client_mod.V2InferenceContractError) as exc:
        client.predict_leftover(_request())

    assert exc.value.code == "missing_metadata"
