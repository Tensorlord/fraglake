"""HTTP wrapper for map prediction inference service."""

from __future__ import annotations

import argparse
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List

from env_bootstrap import load_project_env
from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import JSONResponse, PlainTextResponse

import monitoring
import predict_match_maps as pmm
from monitoring import MonitoringStore

LOGGER = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = str(raw).strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    return default


@dataclass(frozen=True)
class ServiceSettings:
    db_url: str | None
    db_expected_role: str
    allow_legacy_db_env: bool
    artifacts_dir: str
    occurrence_model: str | None
    decider_model: str | None
    ordered_model: str | None
    report_path: str | None
    model_source: str
    mlflow_config: str
    registry_stage: str
    registry_version_occurrence: str | None
    registry_version_decider: str | None
    registry_version_ordered_matrix: str | None
    registry_fallback_to_artifacts: bool
    scoring_sql_path: str
    db_connect_timeout_seconds: int
    db_statement_timeout_ms: int
    db_max_attempts: int
    db_retry_backoff_seconds: float
    mlflow_probe_degraded_latency_seconds: float
    mlflow_probe_degraded_error_rate: float
    mlflow_probe_error_rate_min_samples: int
    readiness_include_legacy_targets: bool = False
    team_pick_unordered_v2_model: str | None = None
    team_pick_ordered_v2_model: str | None = None
    leftover_v2_model: str | None = None
    registry_version_team_pick_unordered_v2: str | None = None
    registry_version_team_pick_ordered_v2: str | None = None
    registry_version_leftover_v2: str | None = None
    registry_alias_team_pick_unordered_v2: str | None = None
    registry_alias_team_pick_ordered_v2: str | None = None
    registry_alias_leftover_v2: str | None = None


def load_settings() -> ServiceSettings:
    # First-use path: every request handler below (/ready, /predict/*) calls
    # load_settings() before reading any env-backed setting, so loading the
    # project .env here (rather than at module import) guarantees env is
    # populated before any settings value is read, without eagerly loading
    # .env just because the module (and therefore `app`) was imported.
    load_project_env()
    return ServiceSettings(
        db_url=os.getenv("MAP_MODEL_INFER_DB_URL"),
        db_expected_role=os.getenv("MAP_MODEL_INFER_DB_ROLE", pmm.DEFAULT_INFERENCE_DB_ROLE),
        allow_legacy_db_env=_env_bool("MAP_MODEL_ALLOW_LEGACY_DB_ENV", False),
        artifacts_dir=os.getenv("MAP_MODEL_ARTIFACTS_DIR", str(BASE_DIR / "artifacts")),
        occurrence_model=os.getenv("MAP_MODEL_OCCURRENCE_MODEL"),
        decider_model=os.getenv("MAP_MODEL_DECIDER_MODEL"),
        ordered_model=os.getenv("MAP_MODEL_ORDERED_MATRIX_MODEL"),
        report_path=os.getenv("MAP_MODEL_REPORT_PATH"),
        model_source=os.getenv("MAP_MODEL_INFERENCE_MODEL_SOURCE", "registry"),
        mlflow_config=os.getenv("MAP_MODEL_MLFLOW_CONFIG_PATH", pmm.DEFAULT_MLFLOW_CONFIG_PATH),
        registry_stage=os.getenv("MAP_MODEL_REGISTRY_STAGE", "Production"),
        registry_version_occurrence=os.getenv("MAP_MODEL_REGISTRY_VERSION_OCCURRENCE"),
        registry_version_decider=os.getenv("MAP_MODEL_REGISTRY_VERSION_DECIDER"),
        registry_version_ordered_matrix=os.getenv("MAP_MODEL_REGISTRY_VERSION_ORDERED_MATRIX"),
        registry_fallback_to_artifacts=_env_bool("MAP_MODEL_REGISTRY_FALLBACK_TO_ARTIFACTS", False),
        scoring_sql_path=os.getenv("MAP_MODEL_SCORING_SQL_PATH", pmm.DEFAULT_SCORING_SQL_PATH),
        db_connect_timeout_seconds=_env_int(
            "MAP_MODEL_DB_CONNECT_TIMEOUT_SECONDS",
            pmm.DEFAULT_DB_CONNECT_TIMEOUT_SECONDS,
        ),
        db_statement_timeout_ms=_env_int(
            "MAP_MODEL_DB_STATEMENT_TIMEOUT_MS",
            pmm.DEFAULT_DB_STATEMENT_TIMEOUT_MS,
        ),
        db_max_attempts=_env_int("MAP_MODEL_DB_MAX_ATTEMPTS", pmm.DEFAULT_DB_MAX_ATTEMPTS),
        db_retry_backoff_seconds=_env_float(
            "MAP_MODEL_DB_RETRY_BACKOFF_SECONDS",
            pmm.DEFAULT_DB_RETRY_BACKOFF_SECONDS,
        ),
        mlflow_probe_degraded_latency_seconds=_env_float(
            "MAP_MODEL_MLFLOW_PROBE_DEGRADED_LATENCY_SECONDS",
            1.5,
        ),
        mlflow_probe_degraded_error_rate=_env_float(
            "MAP_MODEL_MLFLOW_PROBE_DEGRADED_ERROR_RATE",
            0.2,
        ),
        mlflow_probe_error_rate_min_samples=_env_int(
            "MAP_MODEL_MLFLOW_PROBE_ERROR_RATE_MIN_SAMPLES",
            5,
        ),
        readiness_include_legacy_targets=_env_bool(
            "MAP_MODEL_READINESS_INCLUDE_LEGACY_TARGETS",
            False,
        ),
        team_pick_unordered_v2_model=os.getenv("MAP_MODEL_TEAM_PICK_UNORDERED_V2_MODEL"),
        team_pick_ordered_v2_model=os.getenv("MAP_MODEL_TEAM_PICK_ORDERED_V2_MODEL"),
        leftover_v2_model=os.getenv("MAP_MODEL_LEFTOVER_V2_MODEL"),
        registry_version_team_pick_unordered_v2=os.getenv("MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_UNORDERED_V2"),
        registry_version_team_pick_ordered_v2=os.getenv("MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_ORDERED_V2"),
        registry_version_leftover_v2=os.getenv("MAP_MODEL_REGISTRY_VERSION_LEFTOVER_V2"),
        registry_alias_team_pick_unordered_v2=os.getenv("MAP_MODEL_REGISTRY_ALIAS_TEAM_PICK_UNORDERED_V2"),
        registry_alias_team_pick_ordered_v2=os.getenv("MAP_MODEL_REGISTRY_ALIAS_TEAM_PICK_ORDERED_V2"),
        registry_alias_leftover_v2=os.getenv("MAP_MODEL_REGISTRY_ALIAS_LEFTOVER_V2"),
    )


def _base_args_from_settings(settings: ServiceSettings) -> argparse.Namespace:
    return argparse.Namespace(
        db_url=settings.db_url,
        db_expected_role=settings.db_expected_role,
        allow_legacy_db_env=settings.allow_legacy_db_env,
        artifacts_dir=settings.artifacts_dir,
        occurrence_model=settings.occurrence_model,
        decider_model=settings.decider_model,
        ordered_model=settings.ordered_model,
        report_path=settings.report_path,
        model_source=settings.model_source,
        mlflow_config=settings.mlflow_config,
        registry_stage=settings.registry_stage,
        registry_version_occurrence=settings.registry_version_occurrence,
        registry_version_decider=settings.registry_version_decider,
        registry_version_ordered_matrix=settings.registry_version_ordered_matrix,
        registry_version_team_pick_unordered_v2=settings.registry_version_team_pick_unordered_v2,
        registry_version_team_pick_ordered_v2=settings.registry_version_team_pick_ordered_v2,
        registry_version_leftover_v2=settings.registry_version_leftover_v2,
        registry_alias_team_pick_unordered_v2=settings.registry_alias_team_pick_unordered_v2,
        registry_alias_team_pick_ordered_v2=settings.registry_alias_team_pick_ordered_v2,
        registry_alias_leftover_v2=settings.registry_alias_leftover_v2,
        registry_fallback_to_artifacts=settings.registry_fallback_to_artifacts,
        scoring_sql_path=settings.scoring_sql_path,
        db_connect_timeout_seconds=settings.db_connect_timeout_seconds,
        db_statement_timeout_ms=settings.db_statement_timeout_ms,
        db_max_attempts=settings.db_max_attempts,
        db_retry_backoff_seconds=settings.db_retry_backoff_seconds,
        match_datetime="2026-03-01 18:00:00",
        best_of=3,
        match_format="Online",
        team_x_hltv_id=6665,
        team_y_hltv_id=4608,
        inference_mode="legacy",
        starting_team=None,
        output_json=None,
        output_csv=None,
    )


ACTIVE_V2_READINESS_TARGETS = (
    pmm.TEAM_PICK_UNORDERED_V2_TARGET,
    pmm.TEAM_PICK_ORDERED_V2_TARGET,
    pmm.LEFTOVER_V2_TARGET,
)


def _registry_readiness_modes(settings: ServiceSettings) -> tuple[str, ...]:
    if settings.readiness_include_legacy_targets:
        return ("legacy", "ordered")
    return ACTIVE_V2_READINESS_TARGETS


def _registry_check_name(mode: str, settings: ServiceSettings) -> str:
    if settings.readiness_include_legacy_targets:
        return "model_registry_ordered" if mode == "ordered" else "model_registry"
    return f"model_registry_{mode}"


def _load_readiness_training_reports(
    args: argparse.Namespace,
    *,
    settings: ServiceSettings,
    source: str,
) -> Dict[str, Any] | None:
    if source == "registry" and not settings.readiness_include_legacy_targets:
        first_report: Dict[str, Any] | None = None
        for target in ACTIVE_V2_READINESS_TARGETS:
            report = pmm.load_inference_report(args, target=target)
            if first_report is None:
                first_report = report
        return first_report

    report_path = pmm.resolve_report_path(args)
    return pmm.load_json(report_path)


def _mlflow_dependency_snapshot() -> Dict[str, Any]:
    dependencies = monitoring.metrics_snapshot().get("dependencies", {})
    if not isinstance(dependencies, dict):
        return {}
    snapshot = dependencies.get("mlflow_registry", {})
    return snapshot if isinstance(snapshot, dict) else {}


def _mlflow_dependency_status_from_snapshot(
    settings: ServiceSettings,
    snapshot: Dict[str, Any],
    latest_probe_latency_seconds: float,
    latest_probe_success: bool,
) -> tuple[str, List[str]]:
    if not latest_probe_success:
        return "unavailable", ["latest_probe_failed"]

    reasons: List[str] = []
    latency = snapshot.get("latency", {}) if isinstance(snapshot.get("latency", {}), dict) else {}
    p95_seconds = float(latency.get("p95_seconds", 0.0) or 0.0)
    error_rate = float(snapshot.get("error_rate", 0.0) or 0.0)
    checks_total = int(snapshot.get("checks_total", 0) or 0)

    if latest_probe_latency_seconds >= settings.mlflow_probe_degraded_latency_seconds:
        reasons.append("latest_probe_latency_high")
    if p95_seconds >= settings.mlflow_probe_degraded_latency_seconds:
        reasons.append("probe_latency_p95_high")
    if (
        checks_total >= settings.mlflow_probe_error_rate_min_samples
        and error_rate >= settings.mlflow_probe_degraded_error_rate
    ):
        reasons.append("probe_error_rate_high")

    if reasons:
        return "degraded", reasons
    return "ok", []


def collect_readiness_status(settings: ServiceSettings) -> Dict[str, Any]:
    LOGGER.info("Starting readiness check (model_source=%s)", settings.model_source)
    checks: Dict[str, str] = {}
    errors: List[Dict[str, Any]] = []
    dependencies: Dict[str, Dict[str, Any]] = {}
    args = _base_args_from_settings(settings)
    source = ""

    try:
        pmm._require_runtime_dependencies()
        checks["runtime_dependencies"] = "ok"
    except SystemExit as exc:
        errors.append({"code": "runtime_dependencies", "message": str(exc)})

    try:
        pmm.resolve_scoring_schema(args)
        checks["scoring_schema"] = "ok"
    except Exception as exc:
        errors.append({"code": "scoring_schema", "message": str(exc)})

    try:
        source = pmm.resolve_model_source(args)
        if source == "registry":
            probe_started = time.perf_counter()
            probe_mode = ""
            try:
                refs: Dict[str, Any] = {}
                for probe_mode in _registry_readiness_modes(settings):
                    probe_args = argparse.Namespace(**{**vars(args), "inference_mode": probe_mode})
                    refs.update(pmm.check_registry_readiness(probe_args))
                    checks[_registry_check_name(probe_mode, settings)] = "ok"
                if not settings.readiness_include_legacy_targets:
                    checks["model_registry"] = "ok"
                probe_latency_seconds = max(0.0, time.perf_counter() - probe_started)
                monitoring.record_dependency_probe(
                    dependency="mlflow_registry",
                    latency_seconds=probe_latency_seconds,
                    success=True,
                )
                dependency_snapshot = _mlflow_dependency_snapshot()
                dependency_status, reasons = _mlflow_dependency_status_from_snapshot(
                    settings=settings,
                    snapshot=dependency_snapshot,
                    latest_probe_latency_seconds=probe_latency_seconds,
                    latest_probe_success=True,
                )
                checks["mlflow_registry_dependency"] = dependency_status
                dependencies["mlflow"] = {
                    "status": dependency_status,
                    "reasons": reasons,
                    "latest_probe_latency_seconds": probe_latency_seconds,
                    "tracking": {
                        "checks_total": int(dependency_snapshot.get("checks_total", 0) or 0),
                        "checks_failed_total": int(dependency_snapshot.get("checks_failed_total", 0) or 0),
                        "error_rate": float(dependency_snapshot.get("error_rate", 0.0) or 0.0),
                        "consecutive_failures": int(dependency_snapshot.get("consecutive_failures", 0) or 0),
                    },
                    "registry_models": refs,
                }
            except pmm.RegistryLoadError as exc:
                probe_latency_seconds = max(0.0, time.perf_counter() - probe_started)
                monitoring.record_dependency_probe(
                    dependency="mlflow_registry",
                    latency_seconds=probe_latency_seconds,
                    success=False,
                    error_code="registry_probe_failed",
                    error_message=str(exc),
                )
                dependency_snapshot = _mlflow_dependency_snapshot()
                checks["mlflow_registry_dependency"] = "unavailable"
                dependencies["mlflow"] = {
                    "status": "unavailable",
                    "reasons": ["registry_probe_failed"],
                    "latest_probe_latency_seconds": probe_latency_seconds,
                    "last_error_message": str(exc),
                    "tracking": {
                        "checks_total": int(dependency_snapshot.get("checks_total", 0) or 0),
                        "checks_failed_total": int(dependency_snapshot.get("checks_failed_total", 0) or 0),
                        "error_rate": float(dependency_snapshot.get("error_rate", 0.0) or 0.0),
                        "consecutive_failures": int(dependency_snapshot.get("consecutive_failures", 0) or 0),
                    },
                }
                if settings.readiness_include_legacy_targets and probe_mode == "ordered":
                    errors.append({"code": "model_registry_ordered_unavailable", "message": str(exc)})
                else:
                    errors.append({"code": "model_registry_unavailable", "message": str(exc)})
        else:
            pmm.resolve_model_paths(args)
            checks["model_artifacts"] = "ok"
            checks["mlflow_registry_dependency"] = "not_configured"
            dependencies["mlflow"] = {
                "status": "not_configured",
                "reasons": ["model_source_artifacts"],
            }
    except Exception as exc:
        checks["mlflow_registry_dependency"] = "unknown"
        errors.append({"code": "model_source", "message": str(exc)})

    report_payload: Dict[str, Any] | None = None
    try:
        report_payload = _load_readiness_training_reports(args, settings=settings, source=source)
        checks["training_report"] = "ok"
    except Exception as exc:
        errors.append({"code": "training_report", "message": str(exc)})

    ordered_source_ready = (
        checks.get("model_artifacts") == "ok"
        or checks.get("model_registry_ordered") == "ok"
    )
    if report_payload is not None and ordered_source_ready:
        try:
            pmm.check_ordered_artifact_consistency(
                report=report_payload,
                args=args,
            )
            checks["ordered_active_map_consistency"] = "ok"
        except pmm.PredictionContractError as exc:
            errors.append({"code": exc.code, "message": exc.message})
            checks["ordered_active_map_consistency"] = "failed"
        except pmm.RegistryLoadError as exc:
            errors.append({"code": "model_registry_ordered_unavailable", "message": str(exc)})
            checks["ordered_active_map_consistency"] = "failed"
        except FileNotFoundError as exc:
            errors.append({"code": "ordered_model_artifact_missing", "message": str(exc)})
            checks["ordered_active_map_consistency"] = "failed"
        except ValueError as exc:
            errors.append({"code": "ordered_active_map_consistency", "message": str(exc)})
            checks["ordered_active_map_consistency"] = "failed"

    try:
        resolved_db_url = pmm.resolve_inference_db_url(args)
        policy = pmm.resolve_db_retry_policy(args)
        pmm.check_database_connectivity(resolved_db_url, policy)
        checks["database"] = "ok"
    except pmm.PredictionContractError as exc:
        errors.append({"code": exc.code, "message": exc.message})
    except Exception as exc:
        errors.append({"code": "database", "message": str(exc)})

    if errors:
        error_codes = [e.get("code") for e in errors]
        LOGGER.warning("Readiness check completed with %d error(s): codes=%s", len(errors), error_codes)
    else:
        LOGGER.info("Readiness check completed successfully.")
    return {
        "checks": checks,
        "errors": errors,
        "dependencies": dependencies,
    }


def _build_prediction_args(
    settings: ServiceSettings,
    request_payload: Dict[str, Any],
    *,
    inference_mode: str,
    starting_team: str | None = None,
) -> argparse.Namespace:
    return argparse.Namespace(
        db_url=settings.db_url,
        db_expected_role=settings.db_expected_role,
        allow_legacy_db_env=settings.allow_legacy_db_env,
        artifacts_dir=settings.artifacts_dir,
        occurrence_model=settings.occurrence_model,
        decider_model=settings.decider_model,
        ordered_model=settings.ordered_model,
        team_pick_unordered_v2_model=settings.team_pick_unordered_v2_model,
        team_pick_ordered_v2_model=settings.team_pick_ordered_v2_model,
        leftover_v2_model=settings.leftover_v2_model,
        report_path=settings.report_path,
        model_source=settings.model_source,
        mlflow_config=settings.mlflow_config,
        registry_stage=settings.registry_stage,
        registry_version_occurrence=settings.registry_version_occurrence,
        registry_version_decider=settings.registry_version_decider,
        registry_version_ordered_matrix=settings.registry_version_ordered_matrix,
        registry_version_team_pick_unordered_v2=settings.registry_version_team_pick_unordered_v2,
        registry_version_team_pick_ordered_v2=settings.registry_version_team_pick_ordered_v2,
        registry_version_leftover_v2=settings.registry_version_leftover_v2,
        registry_alias_team_pick_unordered_v2=settings.registry_alias_team_pick_unordered_v2,
        registry_alias_team_pick_ordered_v2=settings.registry_alias_team_pick_ordered_v2,
        registry_alias_leftover_v2=settings.registry_alias_leftover_v2,
        registry_fallback_to_artifacts=settings.registry_fallback_to_artifacts,
        scoring_sql_path=settings.scoring_sql_path,
        db_connect_timeout_seconds=settings.db_connect_timeout_seconds,
        db_statement_timeout_ms=settings.db_statement_timeout_ms,
        db_max_attempts=settings.db_max_attempts,
        db_retry_backoff_seconds=settings.db_retry_backoff_seconds,
        match_datetime=request_payload["match_datetime"],
        best_of=request_payload["best_of"],
        match_format=request_payload.get("match_format"),
        team_x_hltv_id=request_payload["team_x_hltv_id"],
        team_y_hltv_id=request_payload["team_y_hltv_id"],
        inference_mode=inference_mode,
        starting_team=starting_team,
        output_json=None,
        output_csv=None,
    )


def _run_prediction_request_with_http_errors(
    payload: Dict[str, Any],
    *,
    settings: ServiceSettings,
    started: float,
    validator: Callable[[Dict[str, Any]], Dict[str, Any]],
    inference_mode: str,
    store: MonitoringStore,
) -> Dict[str, Any]:
    try:
        request_payload = validator(payload)
    except pmm.PredictionContractError as exc:
        LOGGER.warning("Request payload validation failed: code=%s message=%s", exc.code, exc.message)
        store.record_request_result(
            latency_seconds=time.perf_counter() - started,
            success=False,
            error_code=exc.code,
        )
        raise HTTPException(status_code=422, detail=exc.to_dict()) from exc

    args = _build_prediction_args(
        settings,
        request_payload,
        inference_mode=inference_mode,
        starting_team=request_payload.get("starting_team"),
    )
    return _run_prediction_with_http_errors(args, started=started, store=store)


def _v2_target_for_mode(mode: str) -> str | None:
    if mode in {
        pmm.TEAM_PICK_UNORDERED_V2_TARGET,
        pmm.TEAM_PICK_ORDERED_V2_TARGET,
        pmm.LEFTOVER_V2_TARGET,
    }:
        return mode
    return None


def _prediction_count(response_payload: Dict[str, Any]) -> int:
    if isinstance(response_payload.get("predictions"), list):
        return len(response_payload["predictions"])
    if isinstance(response_payload.get("probability_matrix"), list):
        return len(response_payload["probability_matrix"])
    return 0


def _v2_model_metadata(args: argparse.Namespace, target: str, response_payload: Dict[str, Any]) -> Dict[str, Any]:
    source = pmm.resolve_model_source(args)
    metadata: Dict[str, Any] = {
        "target": target,
        "model_source": "mlflow_registry" if source == "registry" else "local_artifacts_debug",
        "prediction": {
            "status": response_payload.get("status", "ok"),
            "prediction_count": _prediction_count(response_payload),
        },
    }
    version_pins = pmm.resolve_registry_version_pins(args)
    alias_pins = pmm.resolve_registry_alias_pins(args)

    if source == "artifacts":
        override_attr = {
            pmm.TEAM_PICK_UNORDERED_V2_TARGET: "team_pick_unordered_v2_model",
            pmm.TEAM_PICK_ORDERED_V2_TARGET: "team_pick_ordered_v2_model",
            pmm.LEFTOVER_V2_TARGET: "leftover_v2_model",
        }[target]
        metadata["local_artifacts_debug"] = {
            "artifacts_dir": str(getattr(args, "artifacts_dir", "")),
            "model_path_override": getattr(args, override_attr, None),
        }
        return metadata

    metadata["registry_stage"] = str(getattr(args, "registry_stage", "Production"))
    metadata["requested_version"] = version_pins.get(target)
    metadata["requested_alias"] = alias_pins.get(target)
    if response_payload.get("status") == "not_applicable":
        return metadata

    refs = pmm.check_registry_readiness(args)
    ref = refs.get(target)
    if not isinstance(ref, dict):
        raise pmm.RegistryLoadError(
            f"MLflow registry reference for target '{target}' was not returned. "
            "Check registered_models configuration and the requested stage/version/alias."
        )
    metadata["registered_model_name"] = ref.get("registered_model_name")
    metadata["resolved_version"] = ref.get("resolved_version")
    metadata["current_stage"] = ref.get("current_stage")
    metadata["model_uri"] = ref.get("model_uri")
    return metadata


def _with_v2_metadata(args: argparse.Namespace, response_payload: Dict[str, Any]) -> Dict[str, Any]:
    target = _v2_target_for_mode(str(getattr(args, "inference_mode", "")))
    if target is None:
        return response_payload
    enriched = dict(response_payload)
    enriched["metadata"] = _v2_model_metadata(args, target, response_payload)
    return enriched


def _service_error_detail(code: str, message: str, args: argparse.Namespace) -> Dict[str, Any]:
    detail: Dict[str, Any] = {
        "code": code,
        "message": message,
        "details": {
            "model_source": str(getattr(args, "model_source", "")),
            "registry_stage": str(getattr(args, "registry_stage", "")),
            "inference_mode": str(getattr(args, "inference_mode", "")),
        },
    }
    if code == "model_registry_unavailable":
        detail["details"]["user_action"] = (
            "Check MLflow availability and the registered model mapping/version/alias for this v2 target."
        )
    elif code == "artifact_missing":
        detail["details"]["user_action"] = (
            "Local artifact mode is debug-only; provide the explicit v2 artifact path or use MLflow Production."
        )
    return detail


def _run_prediction_with_http_errors(
    args: argparse.Namespace, *, started: float, store: MonitoringStore
) -> Dict[str, Any]:
    try:
        _, _, response_payload = pmm.run_prediction(args)
        response_payload = _with_v2_metadata(args, response_payload)
        store.record_request_result(
            latency_seconds=time.perf_counter() - started,
            success=True,
        )
        return response_payload
    except pmm.PredictionContractError as exc:
        service_unavailable_codes = {
            "secret_retrieval_failed",
            "secret_rotation_failed",
            "db_role_validation_failed",
            "ordered_active_map_pool_missing",
            "ordered_model_domain_unavailable",
            "stale_model_report_deployment",
            "inactive_candidate_map_detected",
            "ordered_model_missing",
        }
        status_code = 503 if exc.code in service_unavailable_codes else 422
        LOGGER.warning(
            "Prediction request failed with contract error: code=%s status_code=%d",
            exc.code,
            status_code,
        )
        store.record_request_result(
            latency_seconds=time.perf_counter() - started,
            success=False,
            error_code=exc.code if status_code == 422 else "service_unavailable",
        )
        raise HTTPException(status_code=status_code, detail=exc.to_dict()) from exc
    except (pmm.DatabaseAccessError, FileNotFoundError, ValueError, pmm.RegistryLoadError) as exc:
        LOGGER.exception("Prediction request failed with unexpected error: %s", type(exc).__name__)
        error_code = "service_unavailable"
        if isinstance(exc, pmm.DatabaseAccessError):
            error_code = "database_unavailable"
        elif isinstance(exc, pmm.RegistryLoadError):
            error_code = "model_registry_unavailable"
            store.record_dependency_probe(
                dependency="mlflow_registry",
                latency_seconds=time.perf_counter() - started,
                success=False,
                error_code="registry_load_failed",
                error_message=str(exc),
            )
        elif isinstance(exc, FileNotFoundError):
            error_code = "artifact_missing"
        store.record_request_result(
            latency_seconds=time.perf_counter() - started,
            success=False,
            error_code=error_code,
        )
        detail_code = "service_unavailable"
        if isinstance(exc, pmm.RegistryLoadError):
            detail_code = "model_registry_unavailable"
        raise HTTPException(
            status_code=503,
            detail=_service_error_detail(detail_code, str(exc), args),
        ) from exc


def _raise_retired_model_family_http_error(
    mode_or_family: str, *, started: float, store: MonitoringStore
) -> None:
    payload = pmm.retired_model_family_error_payload(mode_or_family)
    store.record_request_result(
        latency_seconds=time.perf_counter() - started,
        success=False,
        error_code=payload["code"],
    )
    raise HTTPException(status_code=410, detail=payload)


def get_store() -> MonitoringStore:
    """FastAPI dependency provider for the monitoring store.

    Defaults to the module-level ``monitoring.STORE`` singleton, so
    production wiring is unchanged. Tests can substitute a test double via
    ``app.dependency_overrides[get_store] = lambda: fake_store`` without
    monkeypatching the module global.

    DI coverage: all monitoring interactions from request-scoring endpoints
    (success/error/db-error request recording, retired-family error
    recording, delayed-label ingestion, and Prometheus metrics export) are
    threaded through this dependency, so a ``get_store`` override observes
    all of them. The ``/ready`` readiness-check path is an intentional
    exception: it records registry-probe metrics directly to the
    module-level ``STORE``, bypassing this dependency.
    """
    return monitoring.STORE


app = FastAPI(title="CS Map Prediction Service", version="1.0.0")


@app.get("/health")
def health() -> Dict[str, str]:
    return {"status": "ok"}


@app.get("/ready")
def ready():
    status = collect_readiness_status(load_settings())
    if status["errors"]:
        return JSONResponse(
            status_code=503,
            content={
                "status": "not_ready",
                "checks": status["checks"],
                "errors": status["errors"],
                "dependencies": status.get("dependencies", {}),
            },
        )
    return {
        "status": "ready",
        "checks": status["checks"],
        "dependencies": status.get("dependencies", {}),
    }


@app.get("/metrics")
def metrics(store: MonitoringStore = Depends(get_store)) -> Dict[str, Any]:
    return store.snapshot()


@app.get("/metrics/prometheus")
def metrics_prometheus(store: MonitoringStore = Depends(get_store)) -> PlainTextResponse:
    return PlainTextResponse(
        monitoring.prometheus_exposition(store.snapshot()),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


@app.post("/monitoring/labels")
def ingest_delayed_label(
    payload: Dict[str, Any],
    store: MonitoringStore = Depends(get_store),
) -> Dict[str, Any]:
    request_payload = payload.get("request")
    if not isinstance(request_payload, dict):
        raise HTTPException(
            status_code=422,
            detail={
                "code": "invalid_input",
                "field": "request",
                "message": "request object is required.",
            },
        )

    try:
        normalized_request = pmm.validate_request_payload(request_payload)
    except pmm.PredictionContractError as exc:
        raise HTTPException(status_code=422, detail=exc.to_dict()) from exc

    actual_map = str(payload.get("actual_map", "")).strip()
    if not actual_map:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "invalid_input",
                "field": "actual_map",
                "message": "actual_map is required for delayed-label evaluation.",
            },
        )

    result = store.record_delayed_label(
        request_payload=normalized_request,
        actual_map=actual_map,
        observed_at=payload.get("observed_at"),
    )
    if not result.get("matched_prediction"):
        LOGGER.warning(
            "Delayed label ingestion: no matching prediction for request_key=%s",
            result.get("request_key"),
        )
        raise HTTPException(
            status_code=404,
            detail={
                "code": "prediction_not_found",
                "message": result.get("message", "No matching prediction found."),
                "request_key": result.get("request_key"),
            },
        )
    LOGGER.info("Delayed label ingested and matched: request_key=%s", result.get("request_key"))
    return {"status": "recorded", "result": result}


@app.post("/predict")
def predict(
    payload: Dict[str, Any],
    store: MonitoringStore = Depends(get_store),
) -> Dict[str, Any]:
    started = time.perf_counter()
    _raise_retired_model_family_http_error("legacy", started=started, store=store)


@app.post("/predict/ordered")
def predict_ordered(
    payload: Dict[str, Any],
    store: MonitoringStore = Depends(get_store),
) -> Dict[str, Any]:
    started = time.perf_counter()
    _raise_retired_model_family_http_error(pmm.ORDERED_TARGET, started=started, store=store)


@app.post("/predict/team-pick/unordered-v2")
def predict_team_pick_unordered_v2(
    payload: Dict[str, Any],
    store: MonitoringStore = Depends(get_store),
) -> Dict[str, Any]:
    started = time.perf_counter()
    settings = load_settings()
    return _run_prediction_request_with_http_errors(
        payload,
        settings=settings,
        started=started,
        validator=lambda request_payload: pmm.validate_team_pick_request_payload(
            request_payload,
            require_starting_team=False,
        ),
        inference_mode=pmm.TEAM_PICK_UNORDERED_V2_TARGET,
        store=store,
    )


@app.post("/predict/team-pick/ordered-v2")
def predict_team_pick_ordered_v2(
    payload: Dict[str, Any],
    store: MonitoringStore = Depends(get_store),
) -> Dict[str, Any]:
    started = time.perf_counter()
    settings = load_settings()
    return _run_prediction_request_with_http_errors(
        payload,
        settings=settings,
        started=started,
        validator=lambda request_payload: pmm.validate_team_pick_request_payload(
            request_payload,
            require_starting_team=True,
        ),
        inference_mode=pmm.TEAM_PICK_ORDERED_V2_TARGET,
        store=store,
    )


@app.post("/predict/leftover-v2")
def predict_leftover_v2(
    payload: Dict[str, Any],
    store: MonitoringStore = Depends(get_store),
) -> Dict[str, Any]:
    started = time.perf_counter()
    settings = load_settings()
    return _run_prediction_request_with_http_errors(
        payload,
        settings=settings,
        started=started,
        validator=pmm.validate_request_payload,
        inference_mode=pmm.LEFTOVER_V2_TARGET,
        store=store,
    )
