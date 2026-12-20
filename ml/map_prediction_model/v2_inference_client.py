"""Typed v2-only inference client for map prediction consumers."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping, Protocol, Sequence

import httpx

import predict_match_maps as pmm
from _retry import RetryPolicy, env_float, env_int, retry_call
from env_bootstrap import load_project_env

LOGGER = logging.getLogger(__name__)

# Bounded-attempts + exponential-backoff policy for the v2 inference HTTP
# POST boundary. Only network-level failures (timeouts / connection errors)
# are retryable -- HTTP 4xx responses are not exceptions here (they are
# inspected via response.status_code after `_post` returns) and are never
# retried.
#
# Resolved lazily (not as a module-level constant): unlike registry_loader.py
# (whose call path already runs mlflow_utils.load_mlflow_tracking_config(),
# which loads the project .env on first use), nothing else on
# V2InferenceClient's call path loads the project .env. V2InferenceClient.__init__
# below now calls load_project_env() itself for that reason, before any
# request is issued -- but evaluating this policy's env reads
# (MAP_MODEL_V2_INFERENCE_RETRY_MAX_ATTEMPTS/_BACKOFF_SECONDS) as a module
# constant at import time would still race that load (this module imports
# predict_match_maps, whose own module-level load_project_env() call used to
# incidentally populate .env before this constant was evaluated; that eager
# call is now deferred, so evaluating this policy at import time here would
# silently read an unpopulated environment). Calling this at the retry site
# instead keeps it behind V2InferenceClient.__init__'s load.
def _http_retry_policy() -> RetryPolicy:
    return RetryPolicy(
        max_attempts=env_int("MAP_MODEL_V2_INFERENCE_RETRY_MAX_ATTEMPTS", 3),
        backoff_seconds=env_float("MAP_MODEL_V2_INFERENCE_RETRY_BACKOFF_SECONDS", 0.05),
    )


def _on_http_retry_attempt(attempt: int, max_attempts: int, exc: BaseException) -> None:
    LOGGER.warning(
        "V2 inference HTTP POST failed (%s/%s): %s",
        attempt,
        max_attempts,
        exc,
    )


class V2InferenceTarget(str, Enum):
    TEAM_PICK_UNORDERED_V2 = pmm.TEAM_PICK_UNORDERED_V2_TARGET
    TEAM_PICK_ORDERED_V2 = pmm.TEAM_PICK_ORDERED_V2_TARGET
    LEFTOVER_V2 = pmm.LEFTOVER_V2_TARGET


class V2ModelSource(str, Enum):
    MLFLOW_PRODUCTION = "mlflow_production"
    LOCAL_ARTIFACTS_DEBUG = "local_artifacts_debug"


V2_TARGET_ROUTES: Mapping[V2InferenceTarget, str] = {
    V2InferenceTarget.TEAM_PICK_UNORDERED_V2: "/predict/team-pick/unordered-v2",
    V2InferenceTarget.TEAM_PICK_ORDERED_V2: "/predict/team-pick/ordered-v2",
    V2InferenceTarget.LEFTOVER_V2: "/predict/leftover-v2",
}


class _PostClient(Protocol):
    def post(self, url: str, **kwargs: Any) -> Any:
        ...


@dataclass(frozen=True)
class V2InferenceClientConfig:
    base_url: str = "http://127.0.0.1:8080"
    model_source: V2ModelSource = V2ModelSource.MLFLOW_PRODUCTION
    timeout_seconds: float = 10.0
    allow_local_artifacts_debug: bool = False

    def __post_init__(self) -> None:
        source = V2ModelSource(self.model_source)
        object.__setattr__(self, "model_source", source)
        if source == V2ModelSource.LOCAL_ARTIFACTS_DEBUG and not self.allow_local_artifacts_debug:
            raise V2InferenceClientConfigError(
                "Local artifact inference is debug-only. Set allow_local_artifacts_debug=True explicitly."
            )


@dataclass(frozen=True)
class V2PredictionRequest:
    match_datetime: str
    best_of: int
    team_x_hltv_id: int
    team_y_hltv_id: int
    match_format: str | None = None

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "match_datetime": self.match_datetime,
            "best_of": self.best_of,
            "team_x_hltv_id": self.team_x_hltv_id,
            "team_y_hltv_id": self.team_y_hltv_id,
        }
        if self.match_format is not None:
            payload["match_format"] = self.match_format
        return payload


@dataclass(frozen=True)
class TeamPickPrediction:
    team_role: str
    candidate_map: str
    probability: float
    rank: int


@dataclass(frozen=True)
class LeftoverPrediction:
    candidate_map: str
    probability: float
    rank: int


@dataclass(frozen=True)
class ModelReferenceMetadata:
    target: V2InferenceTarget
    model_source: str
    registered_model_name: str | None
    resolved_version: str | None
    requested_alias: str | None
    requested_version: str | None
    current_stage: str | None
    model_uri: str | None
    registry_stage: str | None
    prediction: Mapping[str, Any]

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any], target: V2InferenceTarget) -> "ModelReferenceMetadata":
        metadata = payload.get("metadata")
        if not isinstance(metadata, Mapping):
            raise V2InferenceContractError(
                "missing_metadata",
                "V2 response is missing model metadata.",
                details={"target": target.value},
            )
        return cls(
            target=target,
            model_source=str(metadata.get("model_source", "")),
            registered_model_name=_optional_str(metadata.get("registered_model_name")),
            resolved_version=_optional_str(metadata.get("resolved_version")),
            requested_alias=_optional_str(metadata.get("requested_alias")),
            requested_version=_optional_str(metadata.get("requested_version")),
            current_stage=_optional_str(metadata.get("current_stage")),
            model_uri=_optional_str(metadata.get("model_uri")),
            registry_stage=_optional_str(metadata.get("registry_stage")),
            prediction=_mapping_or_empty(metadata.get("prediction")),
        )


@dataclass(frozen=True)
class V2PredictionResponse:
    target: V2InferenceTarget
    request: Mapping[str, Any]
    metadata: ModelReferenceMetadata
    predictions: Sequence[TeamPickPrediction] | Sequence[LeftoverPrediction]
    invariants: Mapping[str, Any]
    status: str = "ok"
    detail: Mapping[str, Any] | None = None
    raw_payload: Mapping[str, Any] | None = None

    @classmethod
    def from_payload(cls, target: V2InferenceTarget, payload: Mapping[str, Any]) -> "V2PredictionResponse":
        metadata = ModelReferenceMetadata.from_payload(payload, target)
        request = _mapping_or_error(payload.get("request"), "request")
        invariants = _mapping_or_empty(payload.get("invariants"))
        status = str(payload.get("status", "ok"))
        detail = payload.get("detail")
        prediction_rows = payload.get("predictions", [])
        if not isinstance(prediction_rows, list):
            raise V2InferenceContractError("invalid_response", "V2 predictions must be an array.", field="predictions")

        if target == V2InferenceTarget.LEFTOVER_V2:
            predictions: Sequence[TeamPickPrediction] | Sequence[LeftoverPrediction] = [
                LeftoverPrediction(
                    candidate_map=str(row["candidate_map"]),
                    probability=float(row["probability"]),
                    rank=int(row["rank"]),
                )
                for row in prediction_rows
            ]
        else:
            predictions = [
                TeamPickPrediction(
                    team_role=str(row["team_role"]),
                    candidate_map=str(row["candidate_map"]),
                    probability=float(row["probability"]),
                    rank=int(row["rank"]),
                )
                for row in prediction_rows
            ]

        return cls(
            target=target,
            request=request,
            metadata=metadata,
            predictions=predictions,
            invariants=invariants,
            status=status,
            detail=detail if isinstance(detail, Mapping) else None,
            raw_payload=payload,
        )


class V2InferenceClientConfigError(ValueError):
    pass


class V2InferenceContractError(ValueError):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        field: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.field = field
        self.details = dict(details or {})


class V2InferenceServiceError(RuntimeError):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int,
        field: str | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.field = field
        self.details = dict(details or {})


class V2InferenceClient:
    """Small HTTP client that exposes only active v2 prediction modes."""

    def __init__(
        self,
        config: V2InferenceClientConfig | None = None,
        *,
        http_client: _PostClient | None = None,
    ) -> None:
        # First-use path: nothing else on this client's call path loads the
        # project .env (see the _http_retry_policy docstring above), so this
        # constructor loads it once here, before any retry policy is
        # resolved or any request is issued.
        load_project_env()
        self.config = config or V2InferenceClientConfig()
        if http_client is None:
            self._http_client: _PostClient = httpx.Client(base_url=self.config.base_url)
            self._owns_http_client = True
        else:
            self._http_client = http_client
            self._owns_http_client = False

    def close(self) -> None:
        close = getattr(self._http_client, "close", None)
        if self._owns_http_client and callable(close):
            close()

    def __enter__(self) -> "V2InferenceClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def predict_team_pick_unordered(self, request: V2PredictionRequest) -> V2PredictionResponse:
        return self.predict(V2InferenceTarget.TEAM_PICK_UNORDERED_V2, request)

    def predict_team_pick_ordered(self, request: V2PredictionRequest, *, starting_team: str) -> V2PredictionResponse:
        return self.predict(
            V2InferenceTarget.TEAM_PICK_ORDERED_V2,
            request,
            starting_team=starting_team,
        )

    def predict_leftover(self, request: V2PredictionRequest) -> V2PredictionResponse:
        return self.predict(V2InferenceTarget.LEFTOVER_V2, request)

    def predict(
        self,
        target: V2InferenceTarget,
        request: V2PredictionRequest,
        *,
        starting_team: str | None = None,
    ) -> V2PredictionResponse:
        target = V2InferenceTarget(target)
        payload = request.to_payload()
        if target == V2InferenceTarget.TEAM_PICK_ORDERED_V2:
            payload["starting_team"] = _require_starting_team(starting_team)

        try:
            if target == V2InferenceTarget.TEAM_PICK_UNORDERED_V2:
                payload = pmm.validate_team_pick_request_payload(payload, require_starting_team=False)
            elif target == V2InferenceTarget.TEAM_PICK_ORDERED_V2:
                payload = pmm.validate_team_pick_request_payload(payload, require_starting_team=True)
            else:
                payload = pmm.validate_request_payload(payload)
        except pmm.PredictionContractError as exc:
            raise V2InferenceContractError(
                exc.code,
                exc.message,
                field=exc.field,
                details=exc.details,
            ) from exc

        route = V2_TARGET_ROUTES[target]
        response = self._post(route, payload)
        response_payload = _json_payload(response)
        if int(getattr(response, "status_code", 0)) >= 400:
            raise _service_error_from_payload(response.status_code, response_payload)
        return V2PredictionResponse.from_payload(target, response_payload)

    def _post(self, route: str, payload: Mapping[str, Any]) -> Any:
        try:
            return retry_call(
                lambda: self._http_client.post(route, json=dict(payload), timeout=self.config.timeout_seconds),
                policy=_http_retry_policy(),
                retryable_exceptions=(httpx.TimeoutException, httpx.RequestError),
                on_attempt=_on_http_retry_attempt,
            )
        except httpx.TimeoutException as exc:
            raise V2InferenceServiceError(
                "request_timeout",
                f"Prediction service did not respond within {self.config.timeout_seconds:g} seconds.",
                status_code=0,
                details={
                    "base_url": self.config.base_url,
                    "route": route,
                    "timeout_seconds": self.config.timeout_seconds,
                },
            ) from exc
        except httpx.RequestError as exc:
            raise V2InferenceServiceError(
                "service_unreachable",
                f"Prediction service could not be reached at {self.config.base_url}.",
                status_code=0,
                details={
                    "base_url": self.config.base_url,
                    "route": route,
                    "error": str(exc),
                },
            ) from exc
        except TypeError:
            return self._http_client.post(route, json=dict(payload))


def _require_starting_team(starting_team: str | None) -> str:
    if starting_team is None:
        raise V2InferenceContractError(
            "invalid_input",
            "team_pick_ordered_v2 requires starting_team.",
            field="starting_team",
        )
    return starting_team


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _mapping_or_empty(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _mapping_or_error(value: Any, field: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise V2InferenceContractError("invalid_response", f"{field} must be an object.", field=field)
    return value


def _json_payload(response: Any) -> Mapping[str, Any]:
    payload = response.json()
    if not isinstance(payload, Mapping):
        raise V2InferenceContractError("invalid_response", "Service response JSON must be an object.")
    return payload


def _service_error_from_payload(status_code: int, payload: Mapping[str, Any]) -> V2InferenceServiceError:
    detail = payload.get("detail")
    if not isinstance(detail, Mapping):
        return V2InferenceServiceError(
            "service_error",
            "V2 inference service request failed.",
            status_code=status_code,
        )
    return V2InferenceServiceError(
        str(detail.get("code", "service_error")),
        str(detail.get("message", "V2 inference service request failed.")),
        status_code=status_code,
        field=_optional_str(detail.get("field")),
        details=_mapping_or_empty(detail.get("details")),
    )
