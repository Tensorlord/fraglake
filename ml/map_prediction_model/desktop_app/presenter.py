"""Presenter and view-model logic for the v2 desktop inference app."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Callable, Mapping, Protocol

from ._bootstrap import ensure_map_prediction_path

ensure_map_prediction_path()

from v2_inference_client import (  # noqa: E402
    LeftoverPrediction,
    ModelReferenceMetadata,
    TeamPickPrediction,
    V2InferenceClient,
    V2InferenceClientConfig,
    V2InferenceClientConfigError,
    V2InferenceContractError,
    V2InferenceServiceError,
    V2InferenceTarget,
    V2PredictionRequest,
    V2PredictionResponse,
)


AVAILABLE_MODES: tuple[str, str, str] = (
    V2InferenceTarget.TEAM_PICK_UNORDERED_V2.value,
    V2InferenceTarget.TEAM_PICK_ORDERED_V2.value,
    V2InferenceTarget.LEFTOVER_V2.value,
)

BEST_OF_VALUES: tuple[int, int, int] = (1, 3, 5)
STARTING_TEAMS: tuple[str, str] = ("team_x", "team_y")

logger = logging.getLogger(__name__)


class _PredictionClient(Protocol):
    def predict(
        self,
        target: V2InferenceTarget,
        request: V2PredictionRequest,
        *,
        starting_team: str | None = None,
    ) -> V2PredictionResponse:
        ...

    def close(self) -> None:
        ...


ClientFactory = Callable[[V2InferenceClientConfig], _PredictionClient]


@dataclass(frozen=True)
class DesktopFormInput:
    mode: str
    match_datetime: str
    best_of: str | int
    team_x_hltv_id: str | int
    team_y_hltv_id: str | int
    match_format: str = ""
    starting_team: str = ""
    base_url: str = "http://127.0.0.1:8080"
    timeout_seconds: str | float = 10.0


@dataclass(frozen=True)
class ValidationIssue:
    field: str
    message: str


@dataclass(frozen=True)
class PredictionResultRow:
    rank: int
    candidate_map: str
    probability: float
    team_role: str | None = None

    @property
    def probability_percent(self) -> str:
        return f"{self.probability * 100:.1f}%"


@dataclass(frozen=True)
class ModelMetadataViewModel:
    target: str
    model_source: str
    registered_model_name: str
    resolved_version: str
    requested_alias: str
    current_stage: str
    model_uri: str

    @classmethod
    def from_metadata(cls, metadata: ModelReferenceMetadata) -> "ModelMetadataViewModel":
        return cls(
            target=metadata.target.value,
            model_source=metadata.model_source or "unknown",
            registered_model_name=metadata.registered_model_name or "unreported",
            resolved_version=metadata.resolved_version or "unreported",
            requested_alias=metadata.requested_alias or "unreported",
            current_stage=metadata.current_stage or metadata.registry_stage or "unreported",
            model_uri=metadata.model_uri or "unreported",
        )


@dataclass(frozen=True)
class PredictionViewModel:
    mode: str
    status: str
    rows: tuple[PredictionResultRow, ...]
    metadata: ModelMetadataViewModel
    invariants: Mapping[str, object]


@dataclass(frozen=True)
class UserVisibleError:
    title: str
    message: str
    field: str | None = None
    code: str | None = None

    def formatted(self) -> str:
        parts = []
        if self.code:
            parts.append(f"{self.code}:")
        parts.append(self.message)
        if self.field:
            parts.append(f"Field: {self.field}.")
        return " ".join(parts)


class V2DesktopPresenter:
    def __init__(self, client_factory: ClientFactory | None = None) -> None:
        self._client_factory = client_factory or V2InferenceClient

    def modes(self) -> tuple[str, str, str]:
        return AVAILABLE_MODES

    def validate(self, form: DesktopFormInput) -> tuple[ValidationIssue, ...]:
        issues: list[ValidationIssue] = []
        try:
            target = V2InferenceTarget(form.mode)
        except ValueError:
            issues.append(ValidationIssue("mode", "Select one of the supported v2 prediction modes."))
            target = None

        _parse_datetime(form.match_datetime, issues)
        _parse_best_of(form.best_of, issues)
        team_x = _parse_positive_int(form.team_x_hltv_id, "team_x_hltv_id", "Team X HLTV ID", issues)
        team_y = _parse_positive_int(form.team_y_hltv_id, "team_y_hltv_id", "Team Y HLTV ID", issues)
        if team_x is not None and team_y is not None and team_x == team_y:
            issues.append(ValidationIssue("team_y_hltv_id", "Team X and Team Y must use different HLTV IDs."))
        if target == V2InferenceTarget.TEAM_PICK_ORDERED_V2 and form.starting_team not in STARTING_TEAMS:
            issues.append(ValidationIssue("starting_team", "Choose whether team_x or team_y starts."))
        _parse_timeout(form.timeout_seconds, issues)
        if not str(form.base_url).strip():
            issues.append(ValidationIssue("base_url", "Enter the inference service base URL."))
        return tuple(issues)

    def predict(self, form: DesktopFormInput) -> PredictionViewModel | UserVisibleError:
        issues = self.validate(form)
        if issues:
            return UserVisibleError(
                "Input needs attention",
                " ".join(f"{issue.field}: {issue.message}" for issue in issues),
            )

        target = V2InferenceTarget(form.mode)
        request = V2PredictionRequest(
            match_datetime=str(form.match_datetime).strip(),
            best_of=int(form.best_of),
            team_x_hltv_id=int(form.team_x_hltv_id),
            team_y_hltv_id=int(form.team_y_hltv_id),
            match_format=_optional_text(form.match_format),
        )
        config = V2InferenceClientConfig(
            base_url=str(form.base_url).strip(),
            timeout_seconds=float(form.timeout_seconds),
        )
        client = self._client_factory(config)
        try:
            response = client.predict(
                target,
                request,
                starting_team=form.starting_team if target == V2InferenceTarget.TEAM_PICK_ORDERED_V2 else None,
            )
        except V2InferenceContractError as exc:
            return UserVisibleError("Input needs attention", exc.message, field=exc.field, code=exc.code)
        except V2InferenceServiceError as exc:
            return UserVisibleError("Prediction service unavailable", exc.message, field=exc.field, code=exc.code)
        except V2InferenceClientConfigError as exc:
            return UserVisibleError("Configuration needs attention", str(exc), code="configuration_error")
        except Exception:
            logger.exception("Unhandled exception during v2 prediction request.")
            return UserVisibleError(
                "Prediction failed",
                "The prediction could not be completed. Check the service URL and runtime configuration.",
                code="prediction_failed",
            )
        finally:
            close = getattr(client, "close", None)
            if callable(close):
                close()

        return _response_to_view_model(response)


def _response_to_view_model(response: V2PredictionResponse) -> PredictionViewModel:
    return PredictionViewModel(
        mode=response.target.value,
        status=response.status,
        rows=tuple(_prediction_to_row(prediction) for prediction in response.predictions),
        metadata=ModelMetadataViewModel.from_metadata(response.metadata),
        invariants=response.invariants,
    )


def _prediction_to_row(prediction: TeamPickPrediction | LeftoverPrediction) -> PredictionResultRow:
    return PredictionResultRow(
        rank=prediction.rank,
        candidate_map=prediction.candidate_map,
        probability=prediction.probability,
        team_role=getattr(prediction, "team_role", None),
    )


def _parse_datetime(value: str, issues: list[ValidationIssue]) -> None:
    text = str(value).strip()
    if not text:
        issues.append(ValidationIssue("match_datetime", "Enter the scheduled match date and time."))
        return
    try:
        datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        issues.append(ValidationIssue("match_datetime", "Use an ISO-8601 datetime such as 2026-03-01 18:00:00."))


def _parse_best_of(value: str | int, issues: list[ValidationIssue]) -> int | None:
    parsed = _parse_int(value, "best_of", "Best of", issues)
    if parsed is not None and parsed not in BEST_OF_VALUES:
        issues.append(ValidationIssue("best_of", "Choose 1, 3, or 5."))
        return None
    return parsed


def _parse_positive_int(
    value: str | int,
    field: str,
    label: str,
    issues: list[ValidationIssue],
) -> int | None:
    parsed = _parse_int(value, field, label, issues)
    if parsed is not None and parsed < 1:
        issues.append(ValidationIssue(field, f"{label} must be at least 1."))
        return None
    return parsed


def _parse_int(value: str | int, field: str, label: str, issues: list[ValidationIssue]) -> int | None:
    try:
        return int(str(value).strip())
    except ValueError:
        issues.append(ValidationIssue(field, f"{label} must be a whole number."))
        return None


def _parse_timeout(value: str | float, issues: list[ValidationIssue]) -> float | None:
    try:
        parsed = float(str(value).strip())
    except ValueError:
        issues.append(ValidationIssue("timeout_seconds", "Timeout must be a number of seconds."))
        return None
    if parsed <= 0:
        issues.append(ValidationIssue("timeout_seconds", "Timeout must be greater than zero."))
        return None
    return parsed


def _optional_text(value: str) -> str | None:
    text = str(value).strip()
    return text or None
