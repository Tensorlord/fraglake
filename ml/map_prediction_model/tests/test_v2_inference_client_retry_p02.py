"""P0.2 characterization tests: retry-with-backoff at the v2_inference_client
V2InferenceClient._post HTTP boundary.

Same fail-then-succeed / permanent-failure pattern as
test_registry_loader_retry_p02.py, applied to the httpx POST boundary.
Retry is scoped to httpx.TimeoutException / httpx.RequestError only -- HTTP
4xx responses never raise an exception from ``_post`` (status_code is
inspected by the caller after the POST returns), so they are never retried.
"""

from __future__ import annotations

import os
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import _retry
import env_bootstrap
import v2_inference_client as client_mod


@pytest.fixture(autouse=True)
def _no_real_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep retry-backoff sleeps out of wall-clock test time (deterministic + fast)."""
    monkeypatch.setattr(_retry.time, "sleep", lambda _seconds: None)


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
        "invariants": {"probability_sum": 1.0, "probability_sum_tolerance": 1e-6, "rank_tie_break": "candidate_map_ascending"},
        "predictions": [{"candidate_map": "Ancient", "probability": 1.0, "rank": 1}],
    }
    return payload


class _Response:
    def __init__(self, status_code: int, payload: dict) -> None:
        self.status_code = status_code
        self._payload = payload

    def json(self) -> dict:
        return self._payload


class _FlakyHttpClient:
    """HTTP client double whose ``post`` raises N-1 times, then succeeds."""

    def __init__(
        self,
        route: str,
        payload: dict,
        *,
        fail_times: int = 0,
        permanent: bool = False,
        exception_factory=lambda: client_mod.httpx.ReadTimeout("simulated timeout"),
        status_code: int = 200,
    ) -> None:
        self.route = route
        self.payload = payload
        self.fail_times = fail_times
        self.permanent = permanent
        self.exception_factory = exception_factory
        self.status_code = status_code
        self.call_count = 0

    def post(self, url: str, **kwargs):
        self.call_count += 1
        if self.permanent or self.fail_times > 0:
            if not self.permanent:
                self.fail_times -= 1
            raise self.exception_factory()
        return _Response(self.status_code, self.payload)


# ---------------------------------------------------------------------------
# httpx.TimeoutException retry
# ---------------------------------------------------------------------------


def test_v2_client_post_flaky_timeout_then_succeeds() -> None:
    route = client_mod.V2_TARGET_ROUTES[client_mod.V2InferenceTarget.LEFTOVER_V2]
    fake_http = _FlakyHttpClient(
        route,
        _payload_for_target(client_mod.V2InferenceTarget.LEFTOVER_V2),
        fail_times=2,
        exception_factory=lambda: client_mod.httpx.ReadTimeout("simulated timeout"),
    )
    client = client_mod.V2InferenceClient(http_client=fake_http)

    response = client.predict_leftover(_request())

    assert response.target == client_mod.V2InferenceTarget.LEFTOVER_V2
    assert fake_http.call_count == 3


def test_v2_client_post_permanent_timeout_raises_same_service_error(
) -> None:
    route = client_mod.V2_TARGET_ROUTES[client_mod.V2InferenceTarget.LEFTOVER_V2]
    fake_http = _FlakyHttpClient(
        route,
        _payload_for_target(client_mod.V2InferenceTarget.LEFTOVER_V2),
        permanent=True,
        exception_factory=lambda: client_mod.httpx.ReadTimeout("simulated timeout"),
    )
    client = client_mod.V2InferenceClient(http_client=fake_http)

    with pytest.raises(client_mod.V2InferenceServiceError) as exc:
        client.predict_leftover(_request())

    assert exc.value.code == "request_timeout"
    assert exc.value.status_code == 0
    assert fake_http.call_count == client_mod._http_retry_policy().max_attempts


# ---------------------------------------------------------------------------
# httpx.RequestError (connection error, not a timeout) retry
# ---------------------------------------------------------------------------


def test_v2_client_post_flaky_connect_error_then_succeeds() -> None:
    route = client_mod.V2_TARGET_ROUTES[client_mod.V2InferenceTarget.TEAM_PICK_UNORDERED_V2]
    payload = _payload_for_target(client_mod.V2InferenceTarget.TEAM_PICK_UNORDERED_V2)
    payload["predictions"] = [{"team_role": "team_x", "candidate_map": "Ancient", "probability": 1.0, "rank": 1}]
    payload["invariants"] = {"rank_tie_break": "candidate_map_ascending_within_team_role"}
    fake_http = _FlakyHttpClient(
        route,
        payload,
        fail_times=1,
        exception_factory=lambda: client_mod.httpx.ConnectError("simulated connection error"),
    )
    client = client_mod.V2InferenceClient(http_client=fake_http)

    response = client.predict_team_pick_unordered(_request())

    assert response.target == client_mod.V2InferenceTarget.TEAM_PICK_UNORDERED_V2
    assert fake_http.call_count == 2


def test_v2_client_post_permanent_connect_error_raises_same_service_error() -> None:
    route = client_mod.V2_TARGET_ROUTES[client_mod.V2InferenceTarget.TEAM_PICK_UNORDERED_V2]
    payload = _payload_for_target(client_mod.V2InferenceTarget.TEAM_PICK_UNORDERED_V2)
    fake_http = _FlakyHttpClient(
        route,
        payload,
        permanent=True,
        exception_factory=lambda: client_mod.httpx.ConnectError("simulated connection error"),
    )
    client = client_mod.V2InferenceClient(http_client=fake_http)

    with pytest.raises(client_mod.V2InferenceServiceError) as exc:
        client.predict_team_pick_unordered(_request())

    assert exc.value.code == "service_unreachable"
    assert exc.value.status_code == 0
    assert fake_http.call_count == client_mod._http_retry_policy().max_attempts


# ---------------------------------------------------------------------------
# HTTP 4xx is not an exception at all -- never retried, resolved on the
# first (and only) call.
# ---------------------------------------------------------------------------


def test_v2_client_post_4xx_response_is_never_retried() -> None:
    route = client_mod.V2_TARGET_ROUTES[client_mod.V2InferenceTarget.LEFTOVER_V2]
    fake_http = _FlakyHttpClient(
        route,
        {
            "detail": {
                "code": "invalid_input",
                "message": "bad request",
            }
        },
        status_code=400,
    )
    client = client_mod.V2InferenceClient(http_client=fake_http)

    with pytest.raises(client_mod.V2InferenceServiceError) as exc:
        client.predict_leftover(_request())

    assert exc.value.status_code == 400
    assert fake_http.call_count == 1


# ---------------------------------------------------------------------------
# Anti-starvation characterization: V2InferenceClient has
# no other module on its call path that loads the project .env (unlike
# registry_loader.py, whose retry policy sits behind
# mlflow_utils.load_mlflow_tracking_config()'s first-use load). Without
# V2InferenceClient.__init__ calling load_project_env() itself,
# _http_retry_policy() would silently read an unpopulated environment and
# freeze to the hard-coded defaults, ignoring an operator-set
# MAP_MODEL_V2_INFERENCE_RETRY_MAX_ATTEMPTS in `.env`.
# ---------------------------------------------------------------------------


def test_v2_client_construction_loads_project_env_and_honors_retry_override(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env_var = "MAP_MODEL_V2_INFERENCE_RETRY_MAX_ATTEMPTS"

    # Clean slate: the var must be ABSENT from the OS env itself (it may only
    # reach os.environ via the .env file below), and monkeypatch.delenv
    # records "did not exist" so it is scrubbed again on teardown even though
    # load_project_env() mutates os.environ directly (not through monkeypatch).
    monkeypatch.delenv(env_var, raising=False)

    # Force env_bootstrap's "loaded once" latch back to its pre-import state
    # so this test's load_project_env() call actually re-reads the .env file
    # (module-global state that would otherwise short-circuit after any
    # earlier test/import in this process already triggered a load).
    monkeypatch.setattr(env_bootstrap, "_LOADED", False)
    monkeypatch.setattr(env_bootstrap, "_LOADED_PATH", None)

    env_file = tmp_path / "retry.env"
    env_file.write_text(f"{env_var}=7\n", encoding="utf-8")
    monkeypatch.setenv("MAP_MODEL_ENV_FILE", str(env_file))

    # BEFORE: import alone (module already imported at collection time) does
    # not populate the env -- the lazy accessor still reads the hard-coded
    # default because nothing has run load_project_env() yet in this test.
    assert env_var not in os.environ
    assert client_mod._http_retry_policy().max_attempts == 3

    # First-use path: constructing the client is what must load the project
    # .env before any retry policy is resolved.
    client_mod.V2InferenceClient(http_client=_FlakyHttpClient("/x", {}))

    # AFTER: the .env-set override is now honored -- no starvation.
    assert os.environ[env_var] == "7"
    assert client_mod._http_retry_policy().max_attempts == 7
