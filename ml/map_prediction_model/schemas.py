"""Request/response contract: constants, JSON-schema-like dicts, the
PredictionContractError type, and pure request/response validation and
normalization helpers for predict_match_maps.py.

Extracted from predict_match_maps.py as part of R7: this is pure
code motion. None of the functions below reference any symbol that tests
monkeypatch via ``monkeypatch.setattr(pmm, "<symbol>", ...)`` on the
predict_match_maps module -- they are safe to relocate because predict_match_maps.py
re-exports every name here, and callers that DO need monkeypatch-transparency
remain defined in predict_match_maps.py itself.
"""

from __future__ import annotations

import argparse
import math
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Sequence

try:
    import numpy as np
except ImportError:
    np = None

from v2_config import V2_TARGET_NAMES, V2_TEAM_PICK_TARGETS

if TYPE_CHECKING:
    import pandas as pd

LEGACY_TARGETS = ("occurrence", "decider")
TARGETS = LEGACY_TARGETS
ORDERED_TARGET = "ordered_matrix"
TEAM_PICK_UNORDERED_V2_TARGET = "team_pick_unordered_v2"
TEAM_PICK_ORDERED_V2_TARGET = "team_pick_ordered_v2"
LEFTOVER_V2_TARGET = "leftover_v2"
V2_TARGETS = tuple(sorted(V2_TARGET_NAMES))
TEAM_PICK_V2_TARGETS = tuple(sorted(V2_TEAM_PICK_TARGETS))
INFERENCE_MODES = ("legacy", "ordered", TEAM_PICK_ORDERED_V2_TARGET, TEAM_PICK_UNORDERED_V2_TARGET, LEFTOVER_V2_TARGET)
RETIRED_MODEL_FAMILY_ERROR_CODE = "model_family_retired"
RETIRED_INFERENCE_MODES = ("legacy", "ordered")
RETIRED_MODEL_FAMILY_REPLACEMENT_MODES = (
    TEAM_PICK_UNORDERED_V2_TARGET,
    TEAM_PICK_ORDERED_V2_TARGET,
    LEFTOVER_V2_TARGET,
)
RETIRED_MODEL_FAMILY_REPLACEMENT_ROUTES = (
    "/predict/team-pick/unordered-v2",
    "/predict/team-pick/ordered-v2",
    "/predict/leftover-v2",
)
RETIRED_MODEL_FAMILY_COMPATIBILITY_NOTE = (
    "This retired interface is kept only for the compatibility window and will be removed after the "
    "v2-only cutover. Use the v2 routes or CLI inference modes instead."
)
DECIDER_SUM_TOLERANCE = 1e-6
ORDERED_STARTING_TEAMS = ("team_x", "team_y")
DEFAULT_SCORING_SQL_PATH = str(Path(__file__).with_name("05_map_prediction_scoring_function_alias.sql"))
DEFAULT_MLFLOW_CONFIG_PATH = str(Path(__file__).with_name("config").joinpath("mlflow.yaml"))
DEFAULT_DB_CONNECT_TIMEOUT_SECONDS = 5
DEFAULT_DB_STATEMENT_TIMEOUT_MS = 15000
DEFAULT_DB_MAX_ATTEMPTS = 3
DEFAULT_DB_RETRY_BACKOFF_SECONDS = 1.0

REQUEST_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "match_datetime",
        "best_of",
        "team_x_hltv_id",
        "team_y_hltv_id",
    ],
    "properties": {
        "match_datetime": {"type": "string", "minLength": 1},
        "best_of": {"type": "integer", "enum": [1, 3, 5]},
        "match_format": {"type": "string", "minLength": 1},
        "team_x_hltv_id": {"type": "integer", "minimum": 1},
        "team_y_hltv_id": {"type": "integer", "minimum": 1},
    },
}

TEAM_PICK_NOT_APPLICABLE_REASON = "best_of_1_not_applicable_for_team_pick_targets"

TEAM_PICK_NOT_APPLICABLE_DETAIL_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["reason", "best_of", "supported_best_of_values"],
    "properties": {
        "reason": {"type": "string", "enum": [TEAM_PICK_NOT_APPLICABLE_REASON]},
        "best_of": {"type": "integer", "enum": [1]},
        "supported_best_of_values": {
            "type": "array",
            "minItems": 2,
            "items": {"type": "integer", "enum": [3, 5]},
        },
    },
}

TEAM_PICK_NOT_APPLICABLE_RESPONSE_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["request", "status", "detail"],
    "properties": {
        "request": REQUEST_SCHEMA,
        "status": {"type": "string", "enum": ["not_applicable"]},
        "detail": TEAM_PICK_NOT_APPLICABLE_DETAIL_SCHEMA,
    },
}

ORDERED_REQUEST_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [*REQUEST_SCHEMA["required"], "starting_team"],
    "properties": {
        **REQUEST_SCHEMA["properties"],
        "starting_team": {"type": "string", "enum": list(ORDERED_STARTING_TEAMS)},
    },
}

TEAM_PICK_ORDERED_NOT_APPLICABLE_RESPONSE_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["request", "status", "detail"],
    "properties": {
        "request": ORDERED_REQUEST_SCHEMA,
        "status": {"type": "string", "enum": ["not_applicable"]},
        "detail": TEAM_PICK_NOT_APPLICABLE_DETAIL_SCHEMA,
    },
}

TEAM_PICK_RESPONSE_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["request", "predictions", "invariants"],
    "properties": {
        "request": REQUEST_SCHEMA,
        "predictions": {
            "type": "array",
            "minItems": 1,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["team_role", "candidate_map", "probability", "rank"],
                "properties": {
                    "team_role": {"type": "string", "enum": list(ORDERED_STARTING_TEAMS)},
                    "candidate_map": {"type": "string", "minLength": 1},
                    "probability": {"type": "number", "minimum": 0.0, "maximum": 1.0},
                    "rank": {"type": "integer", "minimum": 1},
                },
            },
        },
        "invariants": {
            "type": "object",
            "additionalProperties": False,
            "required": ["rank_tie_break"],
            "properties": {
                "rank_tie_break": {"type": "string", "enum": ["candidate_map_ascending_within_team_role"]},
            },
        },
    },
}

TEAM_PICK_ORDERED_RESPONSE_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["request", "predictions", "invariants"],
    "properties": {
        "request": ORDERED_REQUEST_SCHEMA,
        "predictions": TEAM_PICK_RESPONSE_SCHEMA["properties"]["predictions"],
        "invariants": {
            "type": "object",
            "additionalProperties": False,
            "required": ["team_probability_sums", "team_probability_sum_tolerance", "rank_tie_break"],
            "properties": {
                "team_probability_sums": {
                    "type": "array",
                    "minItems": 1,
                    "items": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": ["team_role", "probability_sum"],
                        "properties": {
                            "team_role": {"type": "string", "enum": list(ORDERED_STARTING_TEAMS)},
                            "probability_sum": {"type": "number", "minimum": 0.0, "maximum": 1.0},
                        },
                    },
                },
                "team_probability_sum_tolerance": {"type": "number", "minimum": 0.0},
                "rank_tie_break": {"type": "string", "enum": ["candidate_map_ascending_within_team_role"]},
            },
        },
    },
}

LEFTOVER_V2_RESPONSE_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["request", "predictions", "invariants"],
    "properties": {
        "request": REQUEST_SCHEMA,
        "predictions": {
            "type": "array",
            "minItems": 1,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["candidate_map", "probability", "rank"],
                "properties": {
                    "candidate_map": {"type": "string", "minLength": 1},
                    "probability": {"type": "number", "minimum": 0.0, "maximum": 1.0},
                    "rank": {"type": "integer", "minimum": 1},
                },
            },
        },
        "invariants": {
            "type": "object",
            "additionalProperties": False,
            "required": ["probability_sum", "probability_sum_tolerance", "rank_tie_break"],
            "properties": {
                "probability_sum": {"type": "number", "minimum": 0.0, "maximum": 1.0},
                "probability_sum_tolerance": {"type": "number", "minimum": 0.0},
                "rank_tie_break": {"type": "string", "enum": ["candidate_map_ascending"]},
            },
        },
    },
}


class PredictionContractError(ValueError):
    """Stable, typed prediction contract error."""

    def __init__(
        self,
        code: str,
        message: str,
        field: str | None = None,
        details: Dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.field = field
        self.details = details or {}

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"code": self.code, "message": self.message}
        if self.field:
            payload["field"] = self.field
        if self.details:
            payload["details"] = self.details
        return payload


def retired_model_family_error_payload(mode_or_family: str) -> Dict[str, Any]:
    normalized = str(mode_or_family or "").strip().lower()
    if normalized in {"ordered", ORDERED_TARGET}:
        retired_family = ORDERED_TARGET
        interface = "ordered"
        message = (
            "The ordered_matrix model family is retired. Use v2 CLI modes "
            "team_pick_ordered_v2, team_pick_unordered_v2, or leftover_v2."
        )
    else:
        retired_family = "legacy"
        interface = "legacy"
        message = (
            "The legacy occurrence/decider model family is retired. Use v2 CLI modes "
            "team_pick_unordered_v2, team_pick_ordered_v2, or leftover_v2."
        )
    return {
        "code": RETIRED_MODEL_FAMILY_ERROR_CODE,
        "message": message,
        "retired_family": retired_family,
        "retired_interface": interface,
        "replacement": {
            "http_routes": list(RETIRED_MODEL_FAMILY_REPLACEMENT_ROUTES),
            "cli_modes": list(RETIRED_MODEL_FAMILY_REPLACEMENT_MODES),
        },
        "compatibility_window_note": RETIRED_MODEL_FAMILY_COMPATIBILITY_NOTE,
    }


def retired_model_family_error(mode_or_family: str) -> PredictionContractError:
    payload = retired_model_family_error_payload(mode_or_family)
    details = {key: value for key, value in payload.items() if key not in {"code", "message"}}
    return PredictionContractError(
        payload["code"],
        payload["message"],
        field="inference_mode",
        details=details,
    )


def ensure_inference_mode_not_retired(mode: str) -> None:
    if mode in RETIRED_INFERENCE_MODES:
        raise retired_model_family_error(mode)


def _join_field(parent: str, child: str) -> str:
    return f"{parent}.{child}" if parent else child


def _is_valid_number(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return math.isfinite(float(value))
    return False


def validate_payload_against_schema(
    payload: Any,
    schema: Dict[str, Any],
    *,
    code: str,
    field: str = "",
) -> None:
    expected_type = schema.get("type")

    if expected_type == "object":
        if not isinstance(payload, dict):
            raise PredictionContractError(code, "Expected object.", field=field or "<root>")

        properties: Dict[str, Dict[str, Any]] = schema.get("properties", {})
        required_fields = schema.get("required", [])
        for required_field in required_fields:
            if required_field not in payload:
                raise PredictionContractError(
                    code,
                    "Missing required field.",
                    field=_join_field(field, required_field),
                )

        if schema.get("additionalProperties") is False:
            allowed = set(properties.keys())
            extra = sorted(set(payload.keys()) - allowed)
            if extra:
                raise PredictionContractError(
                    code,
                    "Unexpected field provided.",
                    field=_join_field(field, extra[0]),
                )

        for key, sub_schema in properties.items():
            if key in payload:
                validate_payload_against_schema(
                    payload[key],
                    sub_schema,
                    code=code,
                    field=_join_field(field, key),
                )
        return

    if expected_type == "array":
        if not isinstance(payload, list):
            raise PredictionContractError(code, "Expected array.", field=field)
        min_items = schema.get("minItems")
        if min_items is not None and len(payload) < int(min_items):
            raise PredictionContractError(
                code,
                f"Array must contain at least {int(min_items)} items.",
                field=field,
            )
        item_schema = schema.get("items")
        if item_schema:
            for idx, item in enumerate(payload):
                validate_payload_against_schema(
                    item,
                    item_schema,
                    code=code,
                    field=f"{field}[{idx}]",
                )
        return

    if expected_type == "string":
        if not isinstance(payload, str):
            raise PredictionContractError(code, "Expected string.", field=field)
        min_length = schema.get("minLength")
        if min_length is not None and len(payload.strip()) < int(min_length):
            raise PredictionContractError(code, "String is too short.", field=field)
    elif expected_type == "integer":
        if isinstance(payload, bool) or not isinstance(payload, int):
            raise PredictionContractError(code, "Expected integer.", field=field)
    elif expected_type == "number":
        if not _is_valid_number(payload):
            raise PredictionContractError(code, "Expected finite number.", field=field)
    elif expected_type == "boolean":
        if not isinstance(payload, bool):
            raise PredictionContractError(code, "Expected boolean.", field=field)
    elif expected_type is not None:
        raise PredictionContractError(code, f"Unsupported schema type '{expected_type}'.", field=field)

    enum_values = schema.get("enum")
    if enum_values is not None and payload not in enum_values:
        raise PredictionContractError(code, f"Value must be one of {enum_values}.", field=field)

    if _is_valid_number(payload):
        minimum = schema.get("minimum")
        if minimum is not None and float(payload) < float(minimum):
            raise PredictionContractError(code, f"Value must be >= {minimum}.", field=field)

        maximum = schema.get("maximum")
        if maximum is not None and float(payload) > float(maximum):
            raise PredictionContractError(code, f"Value must be <= {maximum}.", field=field)


def _coerce_int(value: Any, field: str) -> int:
    if value is None:
        raise PredictionContractError("invalid_input", "Missing required field.", field=field)
    if isinstance(value, bool):
        raise PredictionContractError("invalid_input", "Expected integer.", field=field)
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise PredictionContractError("invalid_input", "Expected integer.", field=field)
        try:
            return int(stripped)
        except ValueError as exc:
            raise PredictionContractError("invalid_input", "Expected integer.", field=field) from exc
    raise PredictionContractError("invalid_input", "Expected integer.", field=field)


def validate_request_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    if not isinstance(payload, dict):
        raise PredictionContractError("invalid_input", "Expected object.", field="<root>")

    required_fields = REQUEST_SCHEMA["required"]
    for field_name in required_fields:
        if field_name not in payload:
            raise PredictionContractError("invalid_input", "Missing required field.", field=field_name)

    allowed_fields = set(REQUEST_SCHEMA["properties"].keys())
    extra_fields = sorted(set(payload.keys()) - allowed_fields)
    if extra_fields:
        raise PredictionContractError("invalid_input", "Unexpected field provided.", field=extra_fields[0])

    match_datetime = str(payload["match_datetime"]).strip()
    try:
        datetime.fromisoformat(match_datetime.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PredictionContractError(
            "invalid_input",
            "Invalid datetime format. Use ISO-8601 format.",
            field="match_datetime",
        ) from exc

    best_of = _coerce_int(payload["best_of"], "best_of")
    team_x = _coerce_int(payload["team_x_hltv_id"], "team_x_hltv_id")
    team_y = _coerce_int(payload["team_y_hltv_id"], "team_y_hltv_id")
    normalized_payload = {
        "match_datetime": match_datetime,
        "best_of": best_of,
        "team_x_hltv_id": team_x,
        "team_y_hltv_id": team_y,
    }
    if payload.get("match_format") is not None:
        match_format = str(payload.get("match_format", "")).strip()
        if not match_format:
            raise PredictionContractError("invalid_input", "String is too short.", field="match_format")
        normalized_payload["match_format"] = match_format

    validate_payload_against_schema(normalized_payload, REQUEST_SCHEMA, code="invalid_input")

    if team_x == team_y:
        raise PredictionContractError(
            "invalid_input",
            "team_x_hltv_id and team_y_hltv_id must be different.",
            field="team_y_hltv_id",
        )

    return {
        **normalized_payload,
    }


def resolve_inference_mode(args: argparse.Namespace | None) -> str:
    if args is None:
        return "legacy"
    mode = str(getattr(args, "inference_mode", "legacy") or "").strip().lower()
    if mode not in INFERENCE_MODES:
        raise PredictionContractError(
            "invalid_input",
            f"inference_mode must be one of {list(INFERENCE_MODES)}.",
            field="inference_mode",
        )
    return mode


def validate_ordered_request_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    base = validate_request_payload(
        {
            "match_datetime": payload.get("match_datetime"),
            "best_of": payload.get("best_of"),
            "match_format": payload.get("match_format"),
            "team_x_hltv_id": payload.get("team_x_hltv_id"),
            "team_y_hltv_id": payload.get("team_y_hltv_id"),
        }
    )
    starting_team = str(payload.get("starting_team", "")).strip().lower()
    if starting_team not in ORDERED_STARTING_TEAMS:
        raise PredictionContractError(
            "invalid_input",
            f"starting_team must be one of {list(ORDERED_STARTING_TEAMS)}.",
            field="starting_team",
        )

    ordered_payload = {
        **base,
        "starting_team": starting_team,
    }
    validate_payload_against_schema(
        ordered_payload,
        ORDERED_REQUEST_SCHEMA,
        code="invalid_input",
    )
    return ordered_payload


def validate_team_pick_request_payload(
    payload: Dict[str, Any],
    *,
    require_starting_team: bool,
) -> Dict[str, Any]:
    return validate_ordered_request_payload(payload) if require_starting_team else validate_request_payload(payload)


def build_team_pick_not_applicable_response_payload(request_payload: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "request": request_payload,
        "status": "not_applicable",
        "detail": {
            "reason": TEAM_PICK_NOT_APPLICABLE_REASON,
            "best_of": 1,
            "supported_best_of_values": [3, 5],
        },
    }


def _resolve_starting_team_hltv_id(request_payload: Dict[str, Any]) -> int:
    starting_team = str(request_payload["starting_team"])
    if starting_team == "team_x":
        return int(request_payload["team_x_hltv_id"])
    if starting_team == "team_y":
        return int(request_payload["team_y_hltv_id"])
    raise PredictionContractError(
        "invalid_input",
        f"starting_team must be one of {list(ORDERED_STARTING_TEAMS)}.",
        field="starting_team",
    )


def normalize_decider_probability(raw_prob: np.ndarray) -> np.ndarray:
    if np is None:
        raise ValueError("Missing runtime dependencies for normalization.")
    p = np.clip(np.asarray(raw_prob, dtype=float), a_min=0.0, a_max=None)
    if p.size == 0:
        return p
    s = float(p.sum())
    if s <= 0.0:
        return np.full_like(p, 1.0 / len(p))
    return p / s


def normalize_probability_within_groups(raw_prob: np.ndarray, groups: Sequence[Any]) -> np.ndarray:
    if np is None:
        raise ValueError("Missing runtime dependencies for normalization.")
    p = np.clip(np.asarray(raw_prob, dtype=float), a_min=0.0, a_max=None)
    if p.size == 0:
        return p
    if len(groups) != int(p.shape[0]):
        raise ValueError("Group labels length must match probability vector length.")

    group_indices: Dict[Any, List[int]] = {}
    for idx, group in enumerate(groups):
        group_indices.setdefault(group, []).append(idx)

    normalized = np.zeros_like(p, dtype=float)
    for indices in group_indices.values():
        group_prob = p[indices]
        group_sum = float(group_prob.sum())
        if group_sum <= 0.0:
            normalized[indices] = 1.0 / len(indices)
            continue
        normalized[indices] = group_prob / group_sum
    return normalized


def _contract_probability(value: Any) -> float:
    probability = float(value)
    if not math.isfinite(probability):
        return probability
    if -DECIDER_SUM_TOLERANCE <= probability < 0.0:
        return 0.0
    if 1.0 < probability <= 1.0 + DECIDER_SUM_TOLERANCE:
        return 1.0
    return probability


def _assign_deterministic_rank(df: pd.DataFrame, probability_col: str, rank_col: str) -> None:
    ordered = (
        df.sort_values([probability_col, "candidate_map"], ascending=[False, True], kind="mergesort")
        .reset_index()
        .rename(columns={"index": "_original_index"})
    )
    ordered[rank_col] = list(range(1, len(ordered) + 1))
    rank_map = dict(zip(ordered["_original_index"].tolist(), ordered[rank_col].tolist()))
    df[rank_col] = df.index.to_series().map(rank_map).astype(int)


def _assign_deterministic_rank_within_groups(
    df: pd.DataFrame,
    probability_col: str,
    rank_col: str,
    group_col: str,
) -> None:
    if group_col not in df.columns:
        raise ValueError(f"Missing grouping column '{group_col}' for deterministic rank assignment.")

    rank_map: Dict[int, int] = {}
    for _, group in df.groupby(group_col, sort=True):
        ordered = (
            group.sort_values([probability_col, "candidate_map"], ascending=[False, True], kind="mergesort")
            .reset_index()
            .rename(columns={"index": "_original_index"})
        )
        ordered[rank_col] = list(range(1, len(ordered) + 1))
        rank_map.update(dict(zip(ordered["_original_index"].tolist(), ordered[rank_col].tolist())))
    df[rank_col] = df.index.to_series().map(rank_map).astype(int)


def build_team_pick_response_payload(
    request_payload: Dict[str, Any],
    out_df: pd.DataFrame,
    *,
    include_probability_sums: bool,
) -> Dict[str, Any]:
    predictions = [
        {
            "team_role": str(row.team_role),
            "candidate_map": str(row.candidate_map),
            "probability": _contract_probability(row.probability),
            "rank": int(row.rank),
        }
        for row in out_df.itertuples(index=False)
    ]
    invariants: Dict[str, Any] = {
        "rank_tie_break": "candidate_map_ascending_within_team_role",
    }
    if include_probability_sums:
        probability_sums = (
            out_df.groupby("team_role", sort=True)["probability"].sum().reset_index().sort_values("team_role")
        )
        invariants["team_probability_sums"] = [
            {
                "team_role": str(row.team_role),
                "probability_sum": _contract_probability(row.probability),
            }
            for row in probability_sums.itertuples(index=False)
        ]
        invariants["team_probability_sum_tolerance"] = DECIDER_SUM_TOLERANCE

    return {
        "request": request_payload,
        "predictions": predictions,
        "invariants": invariants,
    }


def build_leftover_v2_response_payload(request_payload: Dict[str, Any], out_df: pd.DataFrame) -> Dict[str, Any]:
    predictions = [
        {
            "candidate_map": str(row.candidate_map),
            "probability": _contract_probability(row.probability),
            "rank": int(row.rank),
        }
        for row in out_df.itertuples(index=False)
    ]
    return {
        "request": request_payload,
        "predictions": predictions,
        "invariants": {
            "probability_sum": _contract_probability(math.fsum(float(x) for x in out_df["probability"].tolist())),
            "probability_sum_tolerance": DECIDER_SUM_TOLERANCE,
            "rank_tie_break": "candidate_map_ascending",
        },
    }


def validate_team_pick_response_payload(
    payload: Dict[str, Any],
    *,
    require_starting_team: bool,
    require_probability_sums: bool,
) -> None:
    if payload.get("status") == "not_applicable":
        schema = (
            TEAM_PICK_ORDERED_NOT_APPLICABLE_RESPONSE_SCHEMA
            if require_starting_team
            else TEAM_PICK_NOT_APPLICABLE_RESPONSE_SCHEMA
        )
        validate_payload_against_schema(payload, schema, code="invalid_output")
        request_payload = validate_team_pick_request_payload(
            payload["request"],
            require_starting_team=require_starting_team,
        )
        if request_payload != payload["request"]:
            raise PredictionContractError(
                "invalid_output",
                "Response request payload is not normalized.",
                field="request",
            )
        if int(request_payload["best_of"]) != 1:
            raise PredictionContractError(
                "invalid_output",
                "not_applicable team-pick responses are only valid for best_of=1.",
                field="request.best_of",
            )
        return

    schema = TEAM_PICK_ORDERED_RESPONSE_SCHEMA if require_probability_sums else TEAM_PICK_RESPONSE_SCHEMA
    validate_payload_against_schema(payload, schema, code="invalid_output")

    request_payload = validate_team_pick_request_payload(payload["request"], require_starting_team=require_starting_team)
    if request_payload != payload["request"]:
        raise PredictionContractError(
            "invalid_output",
            "Response request payload is not normalized.",
            field="request",
        )

    predictions = payload["predictions"]
    team_role_to_ranks: Dict[str, List[int]] = {}
    team_role_to_probabilities: Dict[str, float] = {}
    seen_keys: set[tuple[str, str]] = set()
    for row in predictions:
        team_role = str(row["team_role"])
        candidate_map = str(row["candidate_map"])
        row_key = (team_role, candidate_map)
        if row_key in seen_keys:
            raise PredictionContractError(
                "invalid_output",
                "Duplicate candidate_map for team_role.",
                field="predictions",
                details={"team_role": team_role, "candidate_map": candidate_map},
            )
        seen_keys.add(row_key)
        team_role_to_ranks.setdefault(team_role, []).append(int(row["rank"]))
        team_role_to_probabilities[team_role] = team_role_to_probabilities.get(team_role, 0.0) + float(row["probability"])

    for team_role, ranks in sorted(team_role_to_ranks.items()):
        expected_ranks = list(range(1, len(ranks) + 1))
        if sorted(ranks) != expected_ranks:
            raise PredictionContractError(
                "invalid_output",
                "rank must be a unique contiguous sequence starting at 1 within each team_role.",
                field="rank",
                details={"team_role": team_role},
            )
        ordered = [row for row in predictions if str(row["team_role"]) == team_role]
        ordered = sorted(ordered, key=lambda row: (-float(row["probability"]), str(row["candidate_map"])))
        for expected_rank, row in enumerate(ordered, start=1):
            if int(row["rank"]) != expected_rank:
                raise PredictionContractError(
                    "invalid_output",
                    "rank violates deterministic tie-break contract within team_role.",
                    field="rank",
                    details={"team_role": team_role, "candidate_map": row["candidate_map"]},
                )

    if require_probability_sums:
        for team_role, probability_sum in team_role_to_probabilities.items():
            if abs(probability_sum - 1.0) > DECIDER_SUM_TOLERANCE:
                raise PredictionContractError(
                    "invalid_output",
                    "Team probabilities must sum to 1 within tolerance.",
                    field="predictions",
                    details={
                        "team_role": team_role,
                        "sum": probability_sum,
                        "target": 1.0,
                        "tolerance": DECIDER_SUM_TOLERANCE,
                    },
                )
        invariant_rows = payload["invariants"]["team_probability_sums"]
        invariant_sums = {str(row["team_role"]): float(row["probability_sum"]) for row in invariant_rows}
        if set(invariant_sums) != set(team_role_to_probabilities):
            raise PredictionContractError(
                "invalid_output",
                "invariants.team_probability_sums team roles do not match predictions.",
                field="invariants.team_probability_sums",
            )
        for team_role, probability_sum in team_role_to_probabilities.items():
            if abs(float(invariant_sums[team_role]) - probability_sum) > 1e-12:
                raise PredictionContractError(
                    "invalid_output",
                    "invariants.team_probability_sums does not match prediction rows.",
                    field="invariants.team_probability_sums",
                    details={"team_role": team_role, "expected": probability_sum, "actual": invariant_sums[team_role]},
                )
        if float(payload["invariants"]["team_probability_sum_tolerance"]) != DECIDER_SUM_TOLERANCE:
            raise PredictionContractError(
                "invalid_output",
                "invariants.team_probability_sum_tolerance does not match contract tolerance.",
                field="invariants.team_probability_sum_tolerance",
            )


def validate_leftover_v2_response_payload(payload: Dict[str, Any]) -> None:
    validate_payload_against_schema(payload, LEFTOVER_V2_RESPONSE_SCHEMA, code="invalid_output")

    request_payload = validate_request_payload(payload["request"])
    if request_payload != payload["request"]:
        raise PredictionContractError(
            "invalid_output",
            "Response request payload is not normalized.",
            field="request",
        )

    predictions = payload["predictions"]
    candidate_maps = [str(row["candidate_map"]) for row in predictions]
    if len(set(candidate_maps)) != len(candidate_maps):
        raise PredictionContractError(
            "invalid_output",
            "candidate_map values must be unique per response.",
            field="predictions",
        )
    ranks = sorted(int(row["rank"]) for row in predictions)
    if ranks != list(range(1, len(predictions) + 1)):
        raise PredictionContractError(
            "invalid_output",
            "rank must be a unique contiguous sequence starting at 1.",
            field="rank",
        )
    probability_sum = math.fsum(float(row["probability"]) for row in predictions)
    if abs(probability_sum - 1.0) > DECIDER_SUM_TOLERANCE:
        raise PredictionContractError(
            "invalid_output",
            "probability must sum to 1 within tolerance.",
            field="predictions",
            details={"sum": probability_sum, "target": 1.0, "tolerance": DECIDER_SUM_TOLERANCE},
        )
    ordered = sorted(predictions, key=lambda row: (-float(row["probability"]), str(row["candidate_map"])))
    for expected_rank, row in enumerate(ordered, start=1):
        if int(row["rank"]) != expected_rank:
            raise PredictionContractError(
                "invalid_output",
                "rank violates deterministic tie-break contract.",
                field="rank",
                details={"candidate_map": row["candidate_map"]},
            )
    if abs(float(payload["invariants"]["probability_sum"]) - probability_sum) > 1e-12:
        raise PredictionContractError(
            "invalid_output",
            "invariants.probability_sum does not match prediction rows.",
            field="invariants.probability_sum",
        )
    if float(payload["invariants"]["probability_sum_tolerance"]) != DECIDER_SUM_TOLERANCE:
        raise PredictionContractError(
            "invalid_output",
            "invariants.probability_sum_tolerance does not match contract tolerance.",
            field="invariants.probability_sum_tolerance",
        )
