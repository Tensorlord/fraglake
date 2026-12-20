from __future__ import annotations

import importlib
import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Mapping, Optional

from _retry import RetryPolicy, env_float, env_int, retry_call
from mlflow_utils import (
    RUNTIME_PACKAGE_NAMES,
    collect_runtime_package_versions,
    is_transient_mlflow_error,
    load_mlflow_tracking_config,
    package_version_tag_key,
)

LOGGER = logging.getLogger(__name__)

# Bounded-attempts + exponential-backoff policy for MLflow registry client
# calls (get_model_version / get_latest_versions / transition_model_version_stage).
# Mirrors the DB retry pattern in predict_match_maps.py; env-overridable so
# operators can tune without a code change.
#
# Retry scope: every retry_call site below passes
# `should_retry=is_transient_mlflow_error` (mlflow_utils.py), NOT a blanket
# `retryable_exceptions=(Exception,)` -- deterministic/contract errors
# (missing version/mapping, bad stage, auth) fail on the first attempt, no
# backoff. See `is_transient_mlflow_error`'s docstring for the full
# transient-vs-deterministic classification.
#
# Idempotency: every write call in this module --
# `transition_model_version_stage`, `set_model_version_tag`,
# `set_registered_model_alias` -- is idempotent (re-issuing it with the same
# arguments converges to the same server-side state; promote/rollback here
# always pass `archive_existing_versions=True`, which is itself idempotent).
# There is no non-idempotent write in this module -- those (`register_model`
# / `start_run` / `log_model`) live in `mlflow_utils.py`'s `MlflowTracker`.
#
# Resolved lazily (not as a module-level constant): every public function in
# this module that reaches a retry_call() site calls
# mlflow_utils.load_mlflow_tracking_config(...) first (that function's
# first-use path loads the project .env), so evaluating this policy's env
# reads (MAP_MODEL_REGISTRY_RETRY_MAX_ATTEMPTS/_BACKOFF_SECONDS) at call time
# rather than at import time keeps them behind that same load, instead of
# racing it via import order (this module used to import mlflow_utils, whose
# own module-level load_project_env() call incidentally loaded .env before
# this constant was evaluated at import; mlflow_utils no longer loads .env at
# import, so evaluating this policy at import time here would silently read
# an unpopulated environment).
def _registry_retry_policy() -> RetryPolicy:
    return RetryPolicy(
        max_attempts=env_int("MAP_MODEL_REGISTRY_RETRY_MAX_ATTEMPTS", 3),
        backoff_seconds=env_float("MAP_MODEL_REGISTRY_RETRY_BACKOFF_SECONDS", 0.2),
    )


def _on_registry_retry_attempt(attempt: int, max_attempts: int, exc: BaseException) -> None:
    LOGGER.warning(
        "MLflow registry call failed (%s/%s): %s",
        attempt,
        max_attempts,
        exc,
    )


LEGACY_TARGETS = ("occurrence", "decider")
V2_TARGETS = (
    "team_pick_unordered_v2",
    "team_pick_ordered_v2",
    "leftover_v2",
)
V2_PROMOTION_REQUIRED_GATES = (
    "data_quality",
    "calibration",
    "rolling_backtest",
)
TARGETS = LEGACY_TARGETS + (
    *V2_TARGETS,
)
V2_PACKAGE_COMPATIBILITY_SEGMENTS = {
    "python": 2,
    "scikit-learn": 2,
    "numpy": 1,
    "pandas": 1,
    "mlflow": 1,
}


class RegistryLoadError(RuntimeError):
    """Raised when registry model resolution or loading fails."""


class RegistryReferencePolicyError(RegistryLoadError):
    """Raised when a pinned or aliased registry reference is stale or incomplete."""


class RegistryTransitionError(RuntimeError):
    """Raised when promotion or rollback transition validation fails."""


@dataclass(frozen=True)
class RegistryModelReference:
    target: str
    registered_model_name: str
    requested_stage: str
    resolved_version: str
    model_uri: str
    run_id: str
    current_stage: str
    tags: Dict[str, str]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _stage_name(stage: str) -> str:
    normalized = str(stage).strip()
    if not normalized:
        raise ValueError("Stage name cannot be empty.")
    return normalized[0].upper() + normalized[1:]


def _target_scope(target: str) -> tuple[str, ...]:
    if target == "all":
        return TARGETS
    if target not in TARGETS:
        raise ValueError(f"Unsupported target: {target}")
    return (target,)


def _normalize_targets(
    targets: Optional[Iterable[str]],
    *,
    registered_models: Mapping[str, str],
) -> tuple[str, ...]:
    selected = list(TARGETS if targets is None else targets)
    normalized: list[str] = []
    for target in selected:
        target_name = str(target).strip()
        if not target_name:
            continue
        if target_name not in normalized:
            normalized.append(target_name)
    if not normalized:
        raise RegistryLoadError("No targets were provided for registry model resolution.")

    missing = [target for target in normalized if not str(registered_models.get(target, "")).strip()]
    if missing:
        missing_fields = ", ".join(f"registered_models.{target}" for target in missing)
        missing_targets = ", ".join(missing)
        raise RegistryLoadError(
            f"Missing MLflow config model mapping for target(s): {missing_targets}. "
            f"Set {missing_fields} in the MLflow config."
        )
    return tuple(normalized)


def _import_mlflow() -> Any:
    try:
        return importlib.import_module("mlflow")
    except ImportError as exc:
        LOGGER.exception("Failed to import mlflow module for registry operations.")
        raise RegistryLoadError(
            "MLflow is required for registry operations. Install mlflow and retry."
        ) from exc


def _make_client(mlflow_module: Any, tracking_uri: str, registry_uri: Optional[str]) -> Any:
    mlflow_module.set_tracking_uri(tracking_uri)
    if registry_uri:
        mlflow_module.set_registry_uri(registry_uri)
    client_kwargs: Dict[str, Any] = {"tracking_uri": tracking_uri}
    if registry_uri:
        client_kwargs["registry_uri"] = registry_uri
    return mlflow_module.tracking.MlflowClient(**client_kwargs)


def _to_int_version(version: str) -> int:
    try:
        return int(str(version))
    except ValueError as exc:
        raise RegistryLoadError(f"Invalid model version value: {version!r}") from exc


def _extract_tags(model_version: Any) -> Dict[str, str]:
    raw_tags = getattr(model_version, "tags", {}) or {}
    if not isinstance(raw_tags, Mapping):
        return {}
    return {str(k): str(v) for k, v in raw_tags.items()}


def _version_prefix(version: str, segments: int) -> tuple[int, ...]:
    numeric = re.findall(r"\d+", str(version))
    if len(numeric) < segments:
        raise RegistryLoadError(f"Cannot parse package version value {version!r}.")
    return tuple(int(part) for part in numeric[:segments])


def validate_model_reference_package_compatibility(
    ref: RegistryModelReference,
    *,
    runtime_package_versions: Optional[Mapping[str, str]] = None,
) -> Dict[str, Any]:
    if ref.target not in V2_TARGETS:
        return {"status": "skipped", "reason": "non_v2_target"}

    runtime_versions = dict(runtime_package_versions or collect_runtime_package_versions())
    missing_tags: list[str] = []
    incompatible: list[Dict[str, str]] = []
    checked: list[Dict[str, str]] = []

    for package_name in RUNTIME_PACKAGE_NAMES:
        tag_key = package_version_tag_key(package_name)
        artifact_version = str(ref.tags.get(tag_key, "")).strip()
        runtime_version = str(runtime_versions.get(package_name, "")).strip()
        if not artifact_version:
            missing_tags.append(tag_key)
            continue
        if not runtime_version or runtime_version == "not_installed":
            incompatible.append(
                {
                    "package": package_name,
                    "tag": tag_key,
                    "artifact_version": artifact_version,
                    "runtime_version": runtime_version or "missing",
                    "policy": "runtime_package_available",
                }
            )
            continue
        segments = V2_PACKAGE_COMPATIBILITY_SEGMENTS.get(package_name, 1)
        if _version_prefix(artifact_version, segments) != _version_prefix(runtime_version, segments):
            incompatible.append(
                {
                    "package": package_name,
                    "tag": tag_key,
                    "artifact_version": artifact_version,
                    "runtime_version": runtime_version,
                    "policy": f"first_{segments}_version_segment_match",
                }
            )
        checked.append(
            {
                "package": package_name,
                "tag": tag_key,
                "artifact_version": artifact_version,
                "runtime_version": runtime_version,
            }
        )

    if missing_tags:
        raise RegistryLoadError(
            f"V2 model artifact metadata is missing package version tag(s) for target '{ref.target}' "
            f"at {ref.model_uri}: {', '.join(sorted(missing_tags))}. "
            "Retrain/register the model with current tooling so MLflow model-version tags include package metadata."
        )
    if incompatible:
        details = "; ".join(
            "{package} artifact={artifact_version} runtime={runtime_version} policy={policy}".format(**row)
            for row in incompatible
        )
        raise RegistryLoadError(
            f"V2 model artifact package versions are incompatible for target '{ref.target}' at {ref.model_uri}: "
            f"{details}. Use an environment compatible with the artifact or retrain/register the model."
        )

    return {"status": "pass", "checked": checked}


def _build_ref(target: str, model_name: str, requested_stage: str, model_version: Any) -> RegistryModelReference:
    resolved_version = str(getattr(model_version, "version", "")).strip()
    if not resolved_version:
        raise RegistryLoadError(f"Model version has no version identifier for {model_name}.")
    run_id = str(getattr(model_version, "run_id", "")).strip()
    current_stage = str(getattr(model_version, "current_stage", "")).strip()
    return RegistryModelReference(
        target=target,
        registered_model_name=model_name,
        requested_stage=requested_stage,
        resolved_version=resolved_version,
        model_uri=f"models:/{model_name}/{resolved_version}",
        run_id=run_id,
        current_stage=current_stage,
        tags=_extract_tags(model_version),
    )


def _latest_version_for_stage(client: Any, target: str, model_name: str, stage: str) -> Any:
    try:
        latest = retry_call(
            lambda: client.get_latest_versions(model_name, stages=[stage]),
            policy=_registry_retry_policy(),
            should_retry=is_transient_mlflow_error,
            on_attempt=_on_registry_retry_attempt,
        )
    except Exception as exc:
        LOGGER.exception(
            "Failed to resolve latest version for target=%s model=%s stage=%s",
            target,
            model_name,
            stage,
        )
        raise RegistryLoadError(
            f"Could not resolve MLflow registered model configured at registered_models.{target} "
            f"('{model_name}') for stage '{stage}'. Ensure the registered model exists and is available."
        ) from exc
    if not latest:
        raise RegistryLoadError(
            f"No versions found in stage '{stage}' for model '{model_name}' "
            f"configured at registered_models.{target}."
        )
    return sorted(latest, key=lambda mv: _to_int_version(str(mv.version)), reverse=True)[0]


def _registry_reference_env_name(target: str, reference_type: str) -> str:
    suffix = target.upper().replace("-", "_")
    return f"MAP_MODEL_REGISTRY_{reference_type.upper()}_{suffix}"


def _get_model_version_by_alias(client: Any, target: str, model_name: str, alias: str) -> Any:
    resolver = getattr(client, "get_model_version_by_alias", None)
    if resolver is None:
        raise RegistryReferencePolicyError(
            f"MLflow client cannot resolve alias pin for target '{target}' configured at "
            f"registered_models.{target} ('{model_name}'). Upgrade MLflow or use "
            f"{_registry_reference_env_name(target, 'version')} instead."
        )
    try:
        return resolver(name=model_name, alias=alias)
    except Exception as exc:
        LOGGER.exception(
            "Failed to resolve MLflow alias pin target=%s model=%s alias=%s",
            target,
            model_name,
            alias,
        )
        raise RegistryReferencePolicyError(
            f"Could not resolve MLflow alias pin for target '{target}' configured at "
            f"registered_models.{target} ('{model_name}') alias '{alias}'. "
            f"Set a valid alias or update {_registry_reference_env_name(target, 'alias')}."
        ) from exc


def _validate_reference_stage(
    *,
    target: str,
    model_name: str,
    requested_stage: str,
    model_version: Any,
    reference_label: str,
) -> None:
    current_stage = str(getattr(model_version, "current_stage", "")).strip()
    if current_stage == requested_stage:
        return
    version = str(getattr(model_version, "version", "")).strip() or "unknown"
    raise RegistryReferencePolicyError(
        f"Stale MLflow registry {reference_label} for target '{target}' configured at "
        f"registered_models.{target} ('{model_name}') version '{version}': "
        f"current_stage={current_stage!r}, expected={requested_stage!r}. "
        f"Promote the referenced version or update {_registry_reference_env_name(target, 'version')} / "
        f"{_registry_reference_env_name(target, 'alias')} before claiming {requested_stage} readiness."
    )


def resolve_model_references(
    *,
    mlflow_config_path: str,
    stage: str,
    version_pins: Optional[Mapping[str, str]] = None,
    alias_pins: Optional[Mapping[str, str]] = None,
    targets: Optional[Iterable[str]] = None,
) -> Dict[str, RegistryModelReference]:
    cfg = load_mlflow_tracking_config(mlflow_config_path)
    stage_name = _stage_name(stage)
    version_pins = version_pins or {}
    alias_pins = alias_pins or {}
    selected_targets = _normalize_targets(targets, registered_models=cfg.registered_models)
    LOGGER.info(
        "Resolving MLflow model references for targets=%s stage=%s",
        selected_targets,
        stage_name,
    )

    mlflow_module = _import_mlflow()
    client = _make_client(mlflow_module, cfg.tracking_uri, cfg.registry_uri)

    refs: Dict[str, RegistryModelReference] = {}
    for target in selected_targets:
        model_name = cfg.registered_models[target]
        pinned_version = str(version_pins.get(target, "")).strip()
        pinned_alias = str(alias_pins.get(target, "")).strip()
        if pinned_version and pinned_alias:
            alias_version = _get_model_version_by_alias(client, target, model_name, pinned_alias)
            alias_resolved_version = str(getattr(alias_version, "version", "")).strip()
            if alias_resolved_version != pinned_version:
                raise RegistryReferencePolicyError(
                    f"Stale MLflow registry alias pin for target '{target}' configured at "
                    f"registered_models.{target} ('{model_name}'): alias '{pinned_alias}' resolves to "
                    f"version '{alias_resolved_version}', but the version pin requests '{pinned_version}'. "
                    f"Update {_registry_reference_env_name(target, 'version')} or "
                    f"{_registry_reference_env_name(target, 'alias')} so they reference the same model version."
                )
            _validate_reference_stage(
                target=target,
                model_name=model_name,
                requested_stage=stage_name,
                model_version=alias_version,
                reference_label=f"alias pin '{pinned_alias}'",
            )
            model_version = alias_version
        elif pinned_version:
            try:
                model_version = retry_call(
                    lambda: client.get_model_version(name=model_name, version=pinned_version),
                    policy=_registry_retry_policy(),
                    should_retry=is_transient_mlflow_error,
                    on_attempt=_on_registry_retry_attempt,
                )
            except Exception as exc:
                raise RegistryLoadError(
                    f"Could not resolve MLflow registered model configured at registered_models.{target} "
                    f"('{model_name}') version '{pinned_version}'. Ensure the registered model version exists."
                ) from exc
            _validate_reference_stage(
                target=target,
                model_name=model_name,
                requested_stage=stage_name,
                model_version=model_version,
                reference_label=f"version pin '{pinned_version}'",
            )
        elif pinned_alias:
            model_version = _get_model_version_by_alias(client, target, model_name, pinned_alias)
            _validate_reference_stage(
                target=target,
                model_name=model_name,
                requested_stage=stage_name,
                model_version=model_version,
                reference_label=f"alias pin '{pinned_alias}'",
            )
        else:
            model_version = _latest_version_for_stage(client, target, model_name, stage_name)
        refs[target] = _build_ref(target, model_name, stage_name, model_version)
    LOGGER.info("Resolved MLflow model references for %d target(s).", len(refs))
    return refs


def load_models_from_registry(
    *,
    mlflow_config_path: str,
    stage: str,
    version_pins: Optional[Mapping[str, str]] = None,
    alias_pins: Optional[Mapping[str, str]] = None,
    targets: Optional[Iterable[str]] = None,
) -> tuple[Dict[str, Any], Dict[str, RegistryModelReference]]:
    cfg = load_mlflow_tracking_config(mlflow_config_path)
    mlflow_module = _import_mlflow()
    _make_client(mlflow_module, cfg.tracking_uri, cfg.registry_uri)
    refs = resolve_model_references(
        mlflow_config_path=mlflow_config_path,
        stage=stage,
        version_pins=version_pins,
        alias_pins=alias_pins,
        targets=targets,
    )

    sklearn_module = getattr(mlflow_module, "sklearn", None)
    if sklearn_module is None:
        raise RegistryLoadError("mlflow.sklearn is unavailable; cannot load sklearn models from registry.")

    models: Dict[str, Any] = {}
    runtime_package_versions = collect_runtime_package_versions()
    for target, ref in refs.items():
        validate_model_reference_package_compatibility(
            ref,
            runtime_package_versions=runtime_package_versions,
        )
        try:
            models[target] = sklearn_module.load_model(ref.model_uri)
        except Exception as exc:
            LOGGER.exception(
                "Failed to load target=%s from registry URI=%s",
                target,
                ref.model_uri,
            )
            raise RegistryLoadError(
                f"Failed to load target '{target}' from registry URI {ref.model_uri}: {exc}"
            ) from exc
    LOGGER.info("Loaded %d model(s) from MLflow registry.", len(models))
    return models, refs


def _list_model_versions(client: Any, model_name: str) -> Iterable[Any]:
    return client.search_model_versions(f"name='{model_name}'")


def _latest_production_version(client: Any, model_name: str) -> Optional[str]:
    latest = client.get_latest_versions(model_name, stages=["Production"])
    if not latest:
        return None
    return str(sorted(latest, key=lambda mv: _to_int_version(str(mv.version)), reverse=True)[0].version)


def _set_version_tags(client: Any, model_name: str, version: str, tags: Mapping[str, Any]) -> None:
    for key, value in tags.items():
        if value is None:
            continue
        client.set_model_version_tag(name=model_name, version=version, key=str(key), value=str(value))


def _set_registered_model_alias(
    client: Any,
    *,
    model_name: str,
    alias: Optional[str],
    version: str,
) -> None:
    alias_name = str(alias or "").strip()
    if not alias_name:
        return
    setter = getattr(client, "set_registered_model_alias", None)
    if setter is None:
        raise RegistryTransitionError(
            f"MLflow client cannot set alias {alias_name!r} for {model_name}; "
            "upgrade MLflow or run with an empty production alias."
        )
    setter(name=model_name, alias=alias_name, version=str(version))


def v2_gate_summary_from_release_bundle(release_bundle: Mapping[str, Any]) -> Dict[str, Any]:
    target = str(release_bundle.get("target", "")).strip()
    promotion_summary = release_bundle.get("promotion_summary", {})
    if not isinstance(promotion_summary, Mapping):
        raise RegistryTransitionError("v2 release bundle promotion_summary must be an object.")

    summary = dict(promotion_summary)
    summary["target"] = target
    candidate_model = release_bundle.get("candidate_model", {})
    if isinstance(candidate_model, Mapping):
        summary.setdefault("candidate_registered_model_name", candidate_model.get("registered_model_name"))
        summary.setdefault("candidate_registered_model_version", candidate_model.get("registered_model_version"))
        summary.setdefault("candidate_model_uri", candidate_model.get("model_uri"))
        summary.setdefault("candidate_run_id", candidate_model.get("run_id"))
    baseline_model = release_bundle.get("baseline_model", {})
    if isinstance(baseline_model, Mapping):
        summary.setdefault("previous_registered_model_version", baseline_model.get("registered_model_version"))
        summary.setdefault("previous_model_uri", baseline_model.get("model_uri"))
        summary.setdefault("previous_run_id", baseline_model.get("run_id"))
    return summary


def _validate_v2_promotion_target(target: str) -> str:
    target_name = str(target).strip()
    if target_name not in V2_TARGETS:
        raise RegistryTransitionError(
            f"V2 manual promotion only supports {list(V2_TARGETS)}; got {target_name!r}."
        )
    return target_name


def _validate_v2_promotion_request(
    *,
    target: str,
    registered_model_name: str,
    candidate_version: str,
    previous_version: str,
    gate_summary: Mapping[str, Any],
    approver_note: str,
) -> Dict[str, Any]:
    candidate = str(candidate_version).strip()
    previous = str(previous_version).strip()
    note = str(approver_note).strip()
    if not candidate:
        raise RegistryTransitionError("candidate_version is required for v2 promotion.")
    if not previous:
        raise RegistryTransitionError("previous_version is required for v2 promotion.")
    if candidate == previous:
        raise RegistryTransitionError("candidate_version must differ from previous_version for v2 promotion.")
    if not note:
        raise RegistryTransitionError("approver_note is required for v2 promotion.")
    if not isinstance(gate_summary, Mapping) or not gate_summary:
        raise RegistryTransitionError("gate_summary is required for v2 promotion.")

    summary_target = str(gate_summary.get("target", target)).strip()
    if summary_target and summary_target != target:
        raise RegistryTransitionError(
            f"Gate summary target {summary_target!r} does not match requested target {target!r}."
        )
    summary_model_name = str(gate_summary.get("candidate_registered_model_name", "")).strip()
    if summary_model_name and summary_model_name != registered_model_name:
        raise RegistryTransitionError(
            f"Gate summary model {summary_model_name!r} does not match registered model {registered_model_name!r}."
        )
    summary_candidate = str(gate_summary.get("candidate_registered_model_version", "")).strip()
    if not summary_candidate:
        raise RegistryTransitionError("Gate summary missing candidate_registered_model_version.")
    if summary_candidate != candidate:
        raise RegistryTransitionError(
            f"Gate summary candidate version {summary_candidate!r} does not match requested version {candidate!r}."
        )
    summary_previous = str(gate_summary.get("previous_registered_model_version", "")).strip()
    if summary_previous and summary_previous != previous:
        raise RegistryTransitionError(
            f"Gate summary previous version {summary_previous!r} does not match requested previous version {previous!r}."
        )

    expected_uri = f"models:/{registered_model_name}/{candidate}"
    summary_uri = str(gate_summary.get("candidate_model_uri", "")).strip()
    if summary_uri and summary_uri != expected_uri:
        raise RegistryTransitionError(
            f"Gate summary candidate URI {summary_uri!r} does not match expected URI {expected_uri!r}."
        )

    gate_decision = str(gate_summary.get("gate_decision", "")).strip().lower()
    recommendation = str(gate_summary.get("recommendation", "")).strip().lower()
    if gate_decision != "go" or recommendation == "do_not_promote":
        raise RegistryTransitionError(
            f"Refusing v2 promotion for {target}: gate_decision={gate_decision!r}, "
            f"recommendation={recommendation!r}."
        )
    failed_reasons = gate_summary.get("failed_reasons", [])
    if failed_reasons:
        raise RegistryTransitionError(f"Refusing v2 promotion for {target}: failed_reasons={failed_reasons}.")

    gate_status = gate_summary.get("gate_status", {})
    if not isinstance(gate_status, Mapping):
        raise RegistryTransitionError("Gate summary gate_status must be an object.")
    failed_gates = [gate for gate in V2_PROMOTION_REQUIRED_GATES if gate_status.get(gate) is not True]
    if gate_status.get("slice") is not True and gate_status.get("slices") is not True:
        failed_gates.append("slice")
    if failed_gates:
        raise RegistryTransitionError(
            f"Refusing v2 promotion for {target}: required gate(s) did not pass: {sorted(set(failed_gates))}."
        )

    return {
        "target": target,
        "candidate_version": candidate,
        "previous_version": previous,
        "gate_decision": gate_decision,
        "recommendation": recommendation,
        "gate_status": dict(gate_status),
        "candidate_run_id": str(gate_summary.get("candidate_run_id", "")).strip(),
        "approver_note": note,
    }


def promote_model(
    *,
    mlflow_config_path: str,
    target: str,
    from_stage: str = "Staging",
    to_stage: str = "Production",
    version: Optional[str] = None,
    actor: Optional[str] = None,
    reason: Optional[str] = None,
    dry_run: bool = False,
) -> list[Dict[str, Any]]:
    cfg = load_mlflow_tracking_config(mlflow_config_path)
    mlflow_module = _import_mlflow()
    client = _make_client(mlflow_module, cfg.tracking_uri, cfg.registry_uri)
    from_stage_name = _stage_name(from_stage)
    to_stage_name = _stage_name(to_stage)
    LOGGER.info(
        "Starting promote_model target=%s from_stage=%s to_stage=%s dry_run=%s",
        target,
        from_stage_name,
        to_stage_name,
        dry_run,
    )

    actions: list[Dict[str, Any]] = []
    for selected_target in _target_scope(target):
        model_name = cfg.registered_models[selected_target]
        version_to_promote = str(version or "").strip()
        if not version_to_promote:
            staged = _latest_version_for_stage(client, selected_target, model_name, from_stage_name)
            version_to_promote = str(staged.version)

        current = retry_call(
            lambda: client.get_model_version(name=model_name, version=version_to_promote),
            policy=_registry_retry_policy(),
            should_retry=is_transient_mlflow_error,
            on_attempt=_on_registry_retry_attempt,
        )
        current_stage = str(getattr(current, "current_stage", "")).strip()
        if current_stage != from_stage_name:
            raise RegistryTransitionError(
                f"Refusing promotion for {model_name} v{version_to_promote}: "
                f"current_stage={current_stage!r}, expected={from_stage_name!r}."
            )

        previous_production = _latest_production_version(client, model_name)
        audit_row = {
            "action": "promote",
            "target": selected_target,
            "registered_model_name": model_name,
            "version": version_to_promote,
            "from_stage": from_stage_name,
            "to_stage": to_stage_name,
            "previous_production_version": previous_production,
            "actor": actor or "unknown",
            "reason": reason or "",
            "timestamp_utc": _utc_now_iso(),
            "dry_run": bool(dry_run),
        }
        if dry_run:
            actions.append(audit_row)
            continue

        retry_call(
            lambda: client.transition_model_version_stage(
                name=model_name,
                version=version_to_promote,
                stage=to_stage_name,
                archive_existing_versions=True,
            ),
            policy=_registry_retry_policy(),
            should_retry=is_transient_mlflow_error,
            on_attempt=_on_registry_retry_attempt,
        )
        tags = {
            "last_transition_action": "promote",
            "promoted_at_utc": audit_row["timestamp_utc"],
            "promoted_by": audit_row["actor"],
            "promoted_reason": audit_row["reason"],
            "promoted_from_stage": from_stage_name,
            "promoted_to_stage": to_stage_name,
        }
        _set_version_tags(client, model_name, version_to_promote, tags)
        if previous_production and previous_production != version_to_promote:
            _set_version_tags(
                client,
                model_name,
                previous_production,
                {
                    "demoted_at_utc": audit_row["timestamp_utc"],
                    "demoted_by": audit_row["actor"],
                    "demoted_to_stage": "Archived",
                    "demoted_reason": f"Promoted version {version_to_promote}",
                },
            )
        actions.append(audit_row)
    LOGGER.info("Completed promote_model target=%s with %d action(s).", target, len(actions))
    return actions


def rollback_model(
    *,
    mlflow_config_path: str,
    target: str,
    restore_version: Optional[str] = None,
    actor: Optional[str] = None,
    reason: Optional[str] = None,
    dry_run: bool = False,
) -> list[Dict[str, Any]]:
    cfg = load_mlflow_tracking_config(mlflow_config_path)
    mlflow_module = _import_mlflow()
    client = _make_client(mlflow_module, cfg.tracking_uri, cfg.registry_uri)
    LOGGER.info("Starting rollback_model target=%s dry_run=%s", target, dry_run)

    actions: list[Dict[str, Any]] = []
    for selected_target in _target_scope(target):
        model_name = cfg.registered_models[selected_target]
        current_production = _latest_production_version(client, model_name)
        if not current_production:
            raise RegistryTransitionError(
                f"Cannot rollback {model_name}: no current Production version exists."
            )

        desired_restore = str(restore_version or "").strip()
        if desired_restore:
            if desired_restore == current_production:
                raise RegistryTransitionError(
                    f"Refusing rollback for {model_name}: restore version equals current production ({current_production})."
                )
            chosen_restore = desired_restore
        else:
            older_versions = sorted(
                (
                    str(mv.version)
                    for mv in _list_model_versions(client, model_name)
                    if _to_int_version(str(mv.version)) < _to_int_version(current_production)
                ),
                key=_to_int_version,
                reverse=True,
            )
            if not older_versions:
                raise RegistryTransitionError(
                    f"Cannot rollback {model_name}: no prior version exists before Production v{current_production}."
                )
            chosen_restore = older_versions[0]

        retry_call(
            lambda: client.get_model_version(name=model_name, version=chosen_restore),
            policy=_registry_retry_policy(),
            should_retry=is_transient_mlflow_error,
            on_attempt=_on_registry_retry_attempt,
        )
        audit_row = {
            "action": "rollback",
            "target": selected_target,
            "registered_model_name": model_name,
            "from_production_version": current_production,
            "restore_version": chosen_restore,
            "actor": actor or "unknown",
            "reason": reason or "",
            "timestamp_utc": _utc_now_iso(),
            "dry_run": bool(dry_run),
        }
        if dry_run:
            actions.append(audit_row)
            continue

        retry_call(
            lambda: client.transition_model_version_stage(
                name=model_name,
                version=chosen_restore,
                stage="Production",
                archive_existing_versions=True,
            ),
            policy=_registry_retry_policy(),
            should_retry=is_transient_mlflow_error,
            on_attempt=_on_registry_retry_attempt,
        )
        _set_version_tags(
            client,
            model_name,
            chosen_restore,
            {
                "last_transition_action": "rollback",
                "rolled_back_at_utc": audit_row["timestamp_utc"],
                "rolled_back_by": audit_row["actor"],
                "rollback_reason": audit_row["reason"],
                "rollback_from_version": current_production,
            },
        )
        _set_version_tags(
            client,
            model_name,
            current_production,
            {
                "rollback_replaced_by_version": chosen_restore,
                "rollback_replaced_at_utc": audit_row["timestamp_utc"],
            },
        )
        actions.append(audit_row)
    LOGGER.info("Completed rollback_model target=%s with %d action(s).", target, len(actions))
    return actions


def promote_v2_model(
    *,
    mlflow_config_path: str,
    target: str,
    candidate_version: str,
    previous_version: str,
    gate_summary: Mapping[str, Any],
    approver_note: str,
    actor: Optional[str] = None,
    candidate_stage: str = "Staging",
    production_stage: str = "Production",
    production_alias: Optional[str] = "production",
    dry_run: bool = False,
) -> list[Dict[str, Any]]:
    selected_target = _validate_v2_promotion_target(target)
    cfg = load_mlflow_tracking_config(mlflow_config_path)
    model_name = cfg.registered_models[selected_target]
    candidate_stage_name = _stage_name(candidate_stage)
    production_stage_name = _stage_name(production_stage)
    LOGGER.info(
        "Starting promote_v2_model target=%s candidate_version=%s previous_version=%s dry_run=%s",
        selected_target,
        candidate_version,
        previous_version,
        dry_run,
    )

    validation = _validate_v2_promotion_request(
        target=selected_target,
        registered_model_name=model_name,
        candidate_version=candidate_version,
        previous_version=previous_version,
        gate_summary=gate_summary,
        approver_note=approver_note,
    )
    candidate = validation["candidate_version"]
    previous = validation["previous_version"]

    timestamp = _utc_now_iso()
    audit_row = {
        "action": "promote_v2",
        "target": selected_target,
        "registered_model_name": model_name,
        "candidate_version": candidate,
        "previous_version": previous,
        "candidate_stage": candidate_stage_name,
        "production_stage": production_stage_name,
        "production_alias": str(production_alias or "").strip() or None,
        "gate_decision": validation["gate_decision"],
        "gate_status": validation["gate_status"],
        "candidate_run_id": validation["candidate_run_id"],
        "actor": actor or "unknown",
        "approver_note": validation["approver_note"],
        "timestamp_utc": timestamp,
        "dry_run": bool(dry_run),
    }
    if dry_run:
        return [audit_row]

    mlflow_module = _import_mlflow()
    client = _make_client(mlflow_module, cfg.tracking_uri, cfg.registry_uri)
    candidate_model = retry_call(
        lambda: client.get_model_version(name=model_name, version=candidate),
        policy=_registry_retry_policy(),
        should_retry=is_transient_mlflow_error,
        on_attempt=_on_registry_retry_attempt,
    )
    candidate_current_stage = str(getattr(candidate_model, "current_stage", "")).strip()
    if candidate_current_stage != candidate_stage_name:
        raise RegistryTransitionError(
            f"Refusing v2 promotion for {model_name} v{candidate}: "
            f"current_stage={candidate_current_stage!r}, expected={candidate_stage_name!r}."
        )

    previous_model = retry_call(
        lambda: client.get_model_version(name=model_name, version=previous),
        policy=_registry_retry_policy(),
        should_retry=is_transient_mlflow_error,
        on_attempt=_on_registry_retry_attempt,
    )
    previous_current_stage = str(getattr(previous_model, "current_stage", "")).strip()
    if previous_current_stage != production_stage_name:
        raise RegistryTransitionError(
            f"Refusing v2 promotion for {model_name} v{candidate}: previous version {previous} "
            f"has current_stage={previous_current_stage!r}, expected={production_stage_name!r}."
        )
    alias_name = str(production_alias or "").strip()
    if alias_name and getattr(client, "set_registered_model_alias", None) is None:
        raise RegistryTransitionError(
            f"MLflow client cannot set alias {alias_name!r} for {model_name}; "
            "upgrade MLflow or run with an empty production alias."
        )
    retry_call(
        lambda: client.transition_model_version_stage(
            name=model_name,
            version=candidate,
            stage=production_stage_name,
            archive_existing_versions=True,
        ),
        policy=_registry_retry_policy(),
        should_retry=is_transient_mlflow_error,
        on_attempt=_on_registry_retry_attempt,
    )
    _set_registered_model_alias(
        client,
        model_name=model_name,
        alias=alias_name,
        version=candidate,
    )
    _set_version_tags(
        client,
        model_name,
        candidate,
        {
            "last_transition_action": "promote_v2",
            "promoted_at_utc": timestamp,
            "promoted_by": audit_row["actor"],
            "promoted_approver_note": validation["approver_note"],
            "promoted_from_stage": candidate_stage_name,
            "promoted_to_stage": production_stage_name,
            "promoted_alias": audit_row["production_alias"],
            "promotion_previous_version": previous,
            "promotion_gate_decision": validation["gate_decision"],
            "promotion_gate_status_json": json.dumps(validation["gate_status"], sort_keys=True),
            "promotion_candidate_run_id": validation["candidate_run_id"],
        },
    )
    _set_version_tags(
        client,
        model_name,
        previous,
        {
            "demoted_at_utc": timestamp,
            "demoted_by": audit_row["actor"],
            "demoted_to_stage": "Archived",
            "demoted_reason": f"Promoted v2 version {candidate}",
            "demoted_restorable_version": previous,
        },
    )
    LOGGER.info("Completed promote_v2_model target=%s candidate_version=%s", selected_target, candidate)
    return [audit_row]


def rollback_v2_model(
    *,
    mlflow_config_path: str,
    target: str,
    current_version: str,
    restore_version: str,
    approver_note: str,
    actor: Optional[str] = None,
    production_stage: str = "Production",
    production_alias: Optional[str] = "production",
    dry_run: bool = False,
) -> list[Dict[str, Any]]:
    selected_target = _validate_v2_promotion_target(target)
    current = str(current_version).strip()
    restore = str(restore_version).strip()
    note = str(approver_note).strip()
    if not current:
        raise RegistryTransitionError("current_version is required for v2 rollback.")
    if not restore:
        raise RegistryTransitionError("restore_version is required for v2 rollback.")
    if current == restore:
        raise RegistryTransitionError("restore_version must differ from current_version for v2 rollback.")
    if not note:
        raise RegistryTransitionError("approver_note is required for v2 rollback.")

    cfg = load_mlflow_tracking_config(mlflow_config_path)
    model_name = cfg.registered_models[selected_target]
    production_stage_name = _stage_name(production_stage)
    LOGGER.info(
        "Starting rollback_v2_model target=%s current_version=%s restore_version=%s dry_run=%s",
        selected_target,
        current_version,
        restore_version,
        dry_run,
    )

    timestamp = _utc_now_iso()
    audit_row = {
        "action": "rollback_v2",
        "target": selected_target,
        "registered_model_name": model_name,
        "current_version": current,
        "restore_version": restore,
        "production_stage": production_stage_name,
        "production_alias": str(production_alias or "").strip() or None,
        "actor": actor or "unknown",
        "approver_note": note,
        "timestamp_utc": timestamp,
        "dry_run": bool(dry_run),
    }
    if dry_run:
        return [audit_row]

    mlflow_module = _import_mlflow()
    client = _make_client(mlflow_module, cfg.tracking_uri, cfg.registry_uri)
    current_model = retry_call(
        lambda: client.get_model_version(name=model_name, version=current),
        policy=_registry_retry_policy(),
        should_retry=is_transient_mlflow_error,
        on_attempt=_on_registry_retry_attempt,
    )
    current_stage = str(getattr(current_model, "current_stage", "")).strip()
    if current_stage != production_stage_name:
        raise RegistryTransitionError(
            f"Refusing v2 rollback for {model_name}: current version {current} "
            f"has current_stage={current_stage!r}, expected={production_stage_name!r}."
        )
    retry_call(
        lambda: client.get_model_version(name=model_name, version=restore),
        policy=_registry_retry_policy(),
        should_retry=is_transient_mlflow_error,
        on_attempt=_on_registry_retry_attempt,
    )
    alias_name = str(production_alias or "").strip()
    if alias_name and getattr(client, "set_registered_model_alias", None) is None:
        raise RegistryTransitionError(
            f"MLflow client cannot set alias {alias_name!r} for {model_name}; "
            "upgrade MLflow or run with an empty production alias."
        )
    retry_call(
        lambda: client.transition_model_version_stage(
            name=model_name,
            version=restore,
            stage=production_stage_name,
            archive_existing_versions=True,
        ),
        policy=_registry_retry_policy(),
        should_retry=is_transient_mlflow_error,
        on_attempt=_on_registry_retry_attempt,
    )
    _set_registered_model_alias(
        client,
        model_name=model_name,
        alias=alias_name,
        version=restore,
    )
    _set_version_tags(
        client,
        model_name,
        restore,
        {
            "last_transition_action": "rollback_v2",
            "rolled_back_at_utc": timestamp,
            "rolled_back_by": audit_row["actor"],
            "rollback_approver_note": note,
            "rollback_from_version": current,
            "rollback_alias": audit_row["production_alias"],
        },
    )
    _set_version_tags(
        client,
        model_name,
        current,
        {
            "rollback_replaced_by_version": restore,
            "rollback_replaced_at_utc": timestamp,
        },
    )
    LOGGER.info("Completed rollback_v2_model target=%s restore_version=%s", selected_target, restore)
    return [audit_row]
