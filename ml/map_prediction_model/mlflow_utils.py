from __future__ import annotations

import copy
import importlib
import importlib.metadata
import inspect
import json
import logging
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Mapping, Optional

from _retry import RetryPolicy, env_float, env_int, retry_call
from env_bootstrap import load_project_env

LOGGER = logging.getLogger(__name__)

# Bounded-attempts + exponential-backoff policy for MLflow tracking client
# calls (start_run / log_model / register_model / set_model_version_tag /
# transition_model_version_stage / set_registered_model_alias). Mirrors the
# DB retry pattern in predict_match_maps.py; env-overridable.
#
# Resolved lazily (not as a module-level constant) so its env reads
# (MAP_MODEL_MLFLOW_TRACKER_RETRY_MAX_ATTEMPTS/_BACKOFF_SECONDS) happen at
# call time, after load_mlflow_tracking_config() (this module's first-use
# path) has loaded the project .env -- never at import time, when .env may
# not yet be populated.
def _mlflow_tracker_retry_policy() -> RetryPolicy:
    return RetryPolicy(
        max_attempts=env_int("MAP_MODEL_MLFLOW_TRACKER_RETRY_MAX_ATTEMPTS", 3),
        backoff_seconds=env_float("MAP_MODEL_MLFLOW_TRACKER_RETRY_BACKOFF_SECONDS", 0.5),
    )


def _on_mlflow_tracker_retry_attempt(attempt: int, max_attempts: int, exc: BaseException) -> None:
    LOGGER.warning(
        "MLflow tracking client call failed (%s/%s): %s",
        attempt,
        max_attempts,
        exc,
    )


# ---------------------------------------------------------------------------
# Transient-vs-deterministic MLflow/registry error classification.
#
# `_retry.retry_call` is a generic bounded-attempts/backoff mechanism; which
# failures are actually worth retrying is a boundary-specific judgment call.
# At the MLflow tracking/registry client boundary (this module and
# `registry_loader.py`, 19 call sites total) we distinguish:
#
#   TRANSIENT (retry): the same call, unchanged, might succeed on a later
#   attempt because the failure reflects the *state of the channel*
#   (network blip, server momentarily overloaded/restarting/rate-limiting)
#   rather than the *content of the request*.
#
#   DETERMINISTIC / contract error (fail fast, no retry): the same call,
#   unchanged, fails identically every time because the failure reflects a
#   mismatch between the request and server-side state/policy (missing
#   model/version, bad stage name, unauthorized). Retrying such an error
#   only delays surfacing a real problem behind 3 attempts' worth of
#   backoff and noisy WARN logs.
#
# Classification is intentionally conservative: an MLflow error code this
# allowlist does not recognize is treated as NON-retryable. Fail-fast is the
# safer default at a model-registry boundary -- an unrecognized failure
# might be a bug or a genuinely non-idempotent-unsafe condition, and 3x
# retrying-in-the-dark is worse than surfacing it immediately.
# ---------------------------------------------------------------------------

_TRANSIENT_MLFLOW_ERROR_CODES = frozenset(
    {
        # Server/service momentarily unavailable -- the same request will
        # likely succeed once the server/service recovers.
        "TEMPORARILY_UNAVAILABLE",
        "SERVICE_UNDER_MAINTENANCE",
        "WORKSPACE_TEMPORARILY_UNAVAILABLE",
        # Timeout on an otherwise-valid request -- no reason to believe a
        # retry will fail identically.
        "DEADLINE_EXCEEDED",
        # Rate limiting / resource exhaustion -- backing off and retrying is
        # exactly the correct response.
        "RESOURCE_EXHAUSTED",
        "REQUEST_LIMIT_EXCEEDED",
        # Server aborted the operation (e.g. lost a race on a concurrent
        # mutation elsewhere) -- a property of server-side contention, not
        # of this request's content.
        "ABORTED",
    }
)

# Deliberately NOT retried (deterministic/contract errors -- documented here
# for reviewers; not consulted at runtime, `is_transient_mlflow_error`
# defaults to False for anything not in the allowlist above):
#   RESOURCE_DOES_NOT_EXIST / NOT_FOUND  -- missing model/version/mapping.
#   INVALID_PARAMETER_VALUE / BAD_REQUEST / MALFORMED_REQUEST -- bad stage
#     name or malformed request shape.
#   PERMISSION_DENIED / UNAUTHENTICATED / CUSTOMER_UNAUTHORIZED -- auth.
#   RESOURCE_ALREADY_EXISTS / RESOURCE_CONFLICT / INVALID_STATE.
#   Plain KeyError/ValueError raised by this codebase's own config/lookup
#     helpers (e.g. a missing registered_models.<target> mapping) -- these
#     are not MlflowException at all, have no .error_code, and correctly
#     fall through to the non-transient default below.


def is_transient_mlflow_error(exc: BaseException) -> bool:
    """Classify an MLflow/registry-boundary exception as transient or not.

    Used as the ``should_retry`` predicate for ``_retry.retry_call`` at
    every MLflow tracking-client call site in this module and every
    registry-client call site in ``registry_loader.py``. Returns True only
    for failures worth retrying; see the module-level comment above this
    function for the full classification rationale.
    """
    # Network-level failures from non-REST/artifact-store clients: no
    # response was ever obtained, so nothing about the *request content*
    # has been judged -- safe to retry. `ConnectionError`/`TimeoutError`
    # are stdlib `OSError` subclasses. Note: MLflow's REST transport wraps
    # its own network failures (`requests.Timeout`/`ConnectionError`) into
    # `MlflowException(error_code='INTERNAL_ERROR')` (classified
    # non-retryable here) AFTER already retrying them ~7x internally
    # (MLFLOW_HTTP_REQUEST_MAX_RETRIES). This raw-OSError branch catches
    # network errors from non-REST paths, not the wrapped REST errors.
    if isinstance(exc, (ConnectionError, TimeoutError, OSError)):
        return True

    # MLflow/REST transient conditions: `mlflow.exceptions.MlflowException`
    # (and its `RestException` subclass, raised for non-2xx REST responses)
    # expose `.error_code` as the string name of the corresponding
    # `mlflow.protos.databricks_pb2.ErrorCode` enum value. Duck-type on the
    # attribute rather than importing mlflow here, since this module (like
    # `registry_loader.py`) otherwise only imports `mlflow` lazily.
    #
    # This is not just an observed convention: `MlflowException.__init__`
    # (stable across mlflow's history, verified on 3.10.1) unconditionally
    # normalizes whatever `error_code` it is constructed with -- an int enum
    # value, or anything else -- to the string enum NAME via
    # `ErrorCode.Name(error_code)`, falling back to the string
    # `"INTERNAL_ERROR"` if that lookup fails. So every real
    # `MlflowException`/`RestException` instance has a `str` `.error_code`
    # *by construction*, not by coincidence; there is no supported mlflow
    # code path that produces an int (or other non-str) `.error_code` here.
    # If some other/future exception nonetheless exposes a non-str
    # `.error_code` (or none at all), the `isinstance(..., str)` guard below
    # makes this function return False -- fail-safe (non-retryable), never a
    # crash -- rather than attempt to normalize a form MlflowException itself
    # does not produce.
    error_code = getattr(exc, "error_code", None)
    if isinstance(error_code, str) and error_code in _TRANSIENT_MLFLOW_ERROR_CODES:
        return True

    return False


DEFAULT_MLFLOW_CONFIG: Dict[str, Any] = {
    "enabled": True,
    "tracking_uri": "http://mlflow:5000",
    "registry_uri": "http://mlflow:5000",
    "experiment_name": "cs_map_prediction_training",
    "run_name_prefix": "map_prediction_train",
    "registered_models": {
        "occurrence": "cs_map_prediction_occurrence",
        "decider": "cs_map_prediction_decider",
        "ordered_matrix": "cs_map_prediction_ordered_matrix",
        "team_pick_unordered_v2": "cs_map_prediction_team_pick_unordered_v2",
        "team_pick_ordered_v2": "cs_map_prediction_team_pick_ordered_v2",
        "leftover_v2": "cs_map_prediction_leftover_v2",
    },
    "post_registration": {
        "stage": None,
        "aliases": {},
    },
    "run_tags": {
        "project": "cs_map_prediction",
        "component": "training",
    },
}

RUNTIME_PACKAGE_NAMES = ("python", "scikit-learn", "numpy", "pandas", "mlflow")


def package_version_tag_key(package_name: str) -> str:
    normalized = str(package_name).strip().lower().replace("-", "_").replace(".", "_")
    return f"package_version_{normalized}"


def collect_runtime_package_versions(
    package_names: tuple[str, ...] = RUNTIME_PACKAGE_NAMES,
) -> Dict[str, str]:
    versions: Dict[str, str] = {}
    for package_name in package_names:
        if package_name == "python":
            versions[package_name] = ".".join(str(part) for part in sys.version_info[:3])
            continue
        try:
            versions[package_name] = importlib.metadata.version(package_name)
        except importlib.metadata.PackageNotFoundError:
            versions[package_name] = "not_installed"
    return versions


def package_version_tags(package_versions: Mapping[str, Any]) -> Dict[str, str]:
    return {
        package_version_tag_key(str(package_name)): str(version)
        for package_name, version in package_versions.items()
        if version is not None
    }


def _deep_merge_dicts(base: Dict[str, Any], overrides: Dict[str, Any]) -> Dict[str, Any]:
    merged = copy.deepcopy(base)
    for key, value in overrides.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge_dicts(merged[key], value)
        else:
            merged[key] = value
    return merged


def _load_yaml_or_json(content: str, source: str) -> Dict[str, Any]:
    try:
        import yaml  # type: ignore
    except ImportError:
        yaml = None

    parsed: Any
    if yaml is not None:
        parsed = yaml.safe_load(content)
    else:
        try:
            parsed = json.loads(content)
        except json.JSONDecodeError as exc:
            raise ValueError(
                "Missing dependency PyYAML and config is not JSON-compatible YAML. "
                f"Install pyyaml or use JSON-compatible YAML in {source}."
            ) from exc

    if parsed is None:
        return {}
    if not isinstance(parsed, dict):
        raise ValueError(f"MLflow config must be a mapping/object: {source}")
    return parsed


def _parse_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"Cannot parse boolean value: {value!r}")


def _coerce_tag_map(value: Any, field_name: str) -> Dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be a mapping/object")
    return {str(k): str(v) for k, v in value.items() if v is not None}


def _parse_env_json_map(name: str) -> Dict[str, str]:
    raw = os.getenv(name)
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Environment variable {name} must be a JSON object.") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Environment variable {name} must be a JSON object.")
    return {str(k): str(v) for k, v in parsed.items() if v is not None}


def _ensure_sqlite_parent(uri: str) -> None:
    prefix = "sqlite:///"
    if not uri.startswith(prefix):
        return
    path_text = uri[len(prefix) :]
    if not path_text:
        return
    if path_text == ":memory:":
        return
    db_path = Path(path_text)
    if not db_path.is_absolute():
        db_path = Path.cwd() / db_path
    db_path.parent.mkdir(parents=True, exist_ok=True)


def _configure_windows_utf8_stdio() -> None:
    if os.name != "nt":
        return
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except (OSError, ValueError):
            continue


@dataclass(frozen=True)
class MlflowTrackingConfig:
    enabled: bool
    tracking_uri: str
    registry_uri: Optional[str]
    experiment_name: str
    run_name_prefix: str
    registered_models: Dict[str, str]
    post_registration_stage: Optional[str]
    post_registration_aliases: Dict[str, str]
    run_tags: Dict[str, str]
    source_config_path: str


def load_mlflow_tracking_config(config_path: str) -> MlflowTrackingConfig:
    # First-use path: this is the entry point every caller (train_map1_model.py,
    # registry_loader.py, scripts/*) invokes before constructing an
    # MlflowTracker or reading any MAP_MODEL_MLFLOW_* env override below, so
    # loading the project .env here (rather than at module import) guarantees
    # env is populated before any env-backed value in this module is read.
    load_project_env()
    cfg_path = Path(config_path)
    if not cfg_path.exists():
        raise ValueError(f"MLflow config file not found: {cfg_path}")

    parsed = _load_yaml_or_json(cfg_path.read_text(encoding="utf-8"), str(cfg_path))
    merged = _deep_merge_dicts(DEFAULT_MLFLOW_CONFIG, parsed)

    if "MAP_MODEL_MLFLOW_ENABLED" in os.environ:
        merged["enabled"] = _parse_bool(os.getenv("MAP_MODEL_MLFLOW_ENABLED"))
    if os.getenv("MAP_MODEL_MLFLOW_TRACKING_URI"):
        merged["tracking_uri"] = os.getenv("MAP_MODEL_MLFLOW_TRACKING_URI")
    if os.getenv("MAP_MODEL_MLFLOW_REGISTRY_URI"):
        merged["registry_uri"] = os.getenv("MAP_MODEL_MLFLOW_REGISTRY_URI")
    if os.getenv("MAP_MODEL_MLFLOW_EXPERIMENT_NAME"):
        merged["experiment_name"] = os.getenv("MAP_MODEL_MLFLOW_EXPERIMENT_NAME")
    if os.getenv("MAP_MODEL_MLFLOW_RUN_NAME_PREFIX"):
        merged["run_name_prefix"] = os.getenv("MAP_MODEL_MLFLOW_RUN_NAME_PREFIX")

    if os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_OCCURRENCE"):
        merged.setdefault("registered_models", {})
        merged["registered_models"]["occurrence"] = os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_OCCURRENCE")
    if os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_DECIDER"):
        merged.setdefault("registered_models", {})
        merged["registered_models"]["decider"] = os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_DECIDER")
    if os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_ORDERED_MATRIX"):
        merged.setdefault("registered_models", {})
        merged["registered_models"]["ordered_matrix"] = os.getenv(
            "MAP_MODEL_MLFLOW_REGISTERED_MODEL_ORDERED_MATRIX"
        )
    if os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_UNORDERED_V2"):
        merged.setdefault("registered_models", {})
        merged["registered_models"]["team_pick_unordered_v2"] = os.getenv(
            "MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_UNORDERED_V2"
        )
    if os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_ORDERED_V2"):
        merged.setdefault("registered_models", {})
        merged["registered_models"]["team_pick_ordered_v2"] = os.getenv(
            "MAP_MODEL_MLFLOW_REGISTERED_MODEL_TEAM_PICK_ORDERED_V2"
        )
    if os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_LEFTOVER_V2"):
        merged.setdefault("registered_models", {})
        merged["registered_models"]["leftover_v2"] = os.getenv("MAP_MODEL_MLFLOW_REGISTERED_MODEL_LEFTOVER_V2")

    run_tags = _coerce_tag_map(merged.get("run_tags"), field_name="run_tags")
    run_tags.update(_parse_env_json_map("MAP_MODEL_MLFLOW_RUN_TAGS_JSON"))
    merged["run_tags"] = run_tags

    enabled = _parse_bool(merged.get("enabled", False))
    tracking_uri = str(merged.get("tracking_uri", "")).strip()
    registry_uri_raw = merged.get("registry_uri")
    registry_uri = None if registry_uri_raw in (None, "") else str(registry_uri_raw).strip()

    experiment_name = str(merged.get("experiment_name", "")).strip()
    run_name_prefix = str(merged.get("run_name_prefix", "")).strip()
    registered_models = merged.get("registered_models", {})
    if not isinstance(registered_models, dict):
        raise ValueError("registered_models must be a mapping/object")

    cleaned_model_names = {str(k): str(v).strip() for k, v in registered_models.items() if v is not None}
    for required_target in ("occurrence", "decider"):
        if not cleaned_model_names.get(required_target):
            raise ValueError(f"Missing registered_models.{required_target} in MLflow config")
    duplicate_model_targets: Dict[str, list[str]] = {}
    for target, model_name in cleaned_model_names.items():
        if not model_name:
            continue
        duplicate_model_targets.setdefault(model_name, []).append(target)
    collisions = {
        model_name: sorted(targets)
        for model_name, targets in duplicate_model_targets.items()
        if len(targets) > 1
    }
    if collisions:
        raise ValueError(f"Registered model names must be unique across targets: {collisions}")

    post_registration = merged.get("post_registration") or {}
    if not isinstance(post_registration, Mapping):
        raise ValueError("post_registration must be a mapping/object")
    post_registration_stage_raw = post_registration.get("stage", "Staging")
    post_registration_stage = (
        None
        if post_registration_stage_raw in (None, "")
        else str(post_registration_stage_raw).strip()
    )
    aliases_raw = post_registration.get("aliases") or {}
    if not isinstance(aliases_raw, Mapping):
        raise ValueError("post_registration.aliases must be a mapping/object")
    post_registration_aliases = {
        str(target): str(alias).strip()
        for target, alias in aliases_raw.items()
        if alias is not None and str(alias).strip()
    }

    if not tracking_uri:
        raise ValueError("MLflow tracking_uri must be set")
    if not experiment_name:
        raise ValueError("MLflow experiment_name must be set")
    if not run_name_prefix:
        raise ValueError("MLflow run_name_prefix must be set")

    return MlflowTrackingConfig(
        enabled=enabled,
        tracking_uri=tracking_uri,
        registry_uri=registry_uri,
        experiment_name=experiment_name,
        run_name_prefix=run_name_prefix,
        registered_models=cleaned_model_names,
        post_registration_stage=post_registration_stage,
        post_registration_aliases=post_registration_aliases,
        run_tags=run_tags,
        source_config_path=str(cfg_path.resolve()),
    )


class MlflowTracker:
    def __init__(
        self,
        config: MlflowTrackingConfig,
        run_name: str,
        run_tags: Optional[Mapping[str, Any]] = None,
    ) -> None:
        self.config = config
        self.enabled = config.enabled
        self.run_id: Optional[str] = None
        self._mlflow: Any = None
        self._active_run: Any = None

        if not self.enabled:
            return

        try:
            mlflow_module = importlib.import_module("mlflow")
        except ImportError as exc:
            raise RuntimeError(
                "MLflow tracking is enabled but mlflow is not installed. "
                "Install mlflow or disable tracking in config/env."
            ) from exc

        _ensure_sqlite_parent(config.tracking_uri)
        mlflow_module.set_tracking_uri(config.tracking_uri)
        if config.registry_uri:
            _ensure_sqlite_parent(config.registry_uri)
            mlflow_module.set_registry_uri(config.registry_uri)
        mlflow_module.set_experiment(config.experiment_name)

        merged_tags = dict(config.run_tags)
        if run_tags:
            merged_tags.update({str(k): str(v) for k, v in run_tags.items() if v is not None})
        merged_tags["mlflow_config_path"] = config.source_config_path

        # NON-IDEMPOTENT WRITE (at-least-once caveat): `start_run` creates a
        # new MLflow run server-side. If a transient failure occurs *after*
        # the server has created the run but *before* the success response
        # reaches us (a "lost response"), the retry issues a second
        # `start_run` call and orphans the first run. LOW harm: an orphaned
        # run carries no stage/alias and is never referenced by
        # `self.run_id` (we only keep the version that actually returned),
        # so it is never auto-promoted or otherwise treated as live -- it is
        # inert clutter in the MLflow tracking UI, not a correctness risk.
        active_run = retry_call(
            lambda: mlflow_module.start_run(run_name=run_name, tags=merged_tags),
            policy=_mlflow_tracker_retry_policy(),
            should_retry=is_transient_mlflow_error,
            on_attempt=_on_mlflow_tracker_retry_attempt,
        )
        self._mlflow = mlflow_module
        self._active_run = active_run
        self.run_id = str(active_run.info.run_id)

    def close(self, status: str = "FINISHED") -> None:
        if not self.enabled or self._mlflow is None or self._active_run is None:
            return
        _configure_windows_utf8_stdio()
        self._mlflow.end_run(status=status)
        self._active_run = None

    def registered_model_name_for_target(self, target: str) -> str:
        if target not in self.config.registered_models:
            raise KeyError(f"Target {target!r} missing from registered model mapping")
        return self.config.registered_models[target]

    def set_tags(self, tags: Mapping[str, Any]) -> None:
        if not self.enabled or self._mlflow is None:
            return
        normalized = {str(k): str(v) for k, v in tags.items() if v is not None}
        if normalized:
            self._mlflow.set_tags(normalized)

    def log_params(self, params: Mapping[str, Any]) -> None:
        if not self.enabled or self._mlflow is None:
            return
        # Batch all params into a single mlflow.log_params() REST call
        # instead of one log_param() round-trip per key. The recorded (key, coerced
        # value) pairs are identical; only the number of network calls changes.
        batched = {
            str(key): self._coerce_param_value(value)
            for key, value in params.items()
            if value is not None
        }
        if not batched:
            return
        # MLflow's log_params REST API enforces a hard cap of 100 params per
        # batch (mlflow.utils.validation.MAX_PARAMS_TAGS_PER_BATCH); a single
        # oversized call would raise. Chunk defensively into <=100-key calls.
        # Production run-param dicts are ~10-25 keys, so this is normally a
        # single chunk containing the full ``batched`` dict, unchanged from
        # before.
        items = list(batched.items())
        chunk_size = 100
        for start in range(0, len(items), chunk_size):
            self._mlflow.log_params(dict(items[start : start + chunk_size]))

    def log_metrics(self, metrics: Mapping[str, Any], prefix: str = "") -> None:
        if not self.enabled or self._mlflow is None:
            return
        flat: Dict[str, float] = {}
        self._flatten_metrics(metrics, prefix.rstrip("."), flat)
        if flat:
            self._mlflow.log_metrics(flat)

    def log_dict(self, payload: Mapping[str, Any], artifact_file: str) -> None:
        if not self.enabled or self._mlflow is None:
            return
        self._mlflow.log_dict(dict(payload), artifact_file)

    def log_artifact(self, local_path: str, artifact_path: Optional[str] = None) -> None:
        if not self.enabled or self._mlflow is None:
            return
        path = Path(local_path)
        if not path.exists():
            raise FileNotFoundError(f"Artifact path not found: {path}")
        if artifact_path:
            self._mlflow.log_artifact(str(path), artifact_path=artifact_path)
        else:
            self._mlflow.log_artifact(str(path))

    def register_model(
        self,
        *,
        model: Any,
        target: str,
        artifact_path: str,
        registered_model_name: str,
        version_tags: Optional[Mapping[str, Any]] = None,
    ) -> Dict[str, Any]:
        if not self.enabled or self._mlflow is None or self.run_id is None:
            return {}

        clean_artifact_path = artifact_path.strip("/")
        if not clean_artifact_path:
            raise ValueError("artifact_path must be a non-empty string")
        sklearn_module = getattr(self._mlflow, "sklearn", None)
        if sklearn_module is None:
            raise RuntimeError("mlflow.sklearn is unavailable; cannot log sklearn model")

        # MLflow 3 moved toward `name=` and rejects slash-delimited values in that field.
        # Keep backward compatibility for older clients that only support `artifact_path=`.
        log_model_path = clean_artifact_path
        log_model_params: Dict[str, inspect.Parameter] = {}
        try:
            log_model_params = dict(inspect.signature(sklearn_module.log_model).parameters)
        except (TypeError, ValueError):
            log_model_params = {}

        # NON-IDEMPOTENT WRITE (at-least-once caveat): `log_model` uploads a
        # model artifact under `self.run_id`. A lost-response transient
        # retry can leave a duplicate artifact logged under the same run.
        # LOW harm: only the URI returned by the call that actually
        # succeeds (`log_model_path`, below) is ever registered/referenced;
        # an orphaned duplicate upload is inert storage, not a correctness
        # risk (no stage/alias, never auto-promoted).
        if "name" in log_model_params:
            log_model_path = clean_artifact_path.replace("/", "_")
            retry_call(
                lambda: sklearn_module.log_model(sk_model=model, name=log_model_path),
                policy=_mlflow_tracker_retry_policy(),
                should_retry=is_transient_mlflow_error,
                on_attempt=_on_mlflow_tracker_retry_attempt,
            )
        else:
            retry_call(
                lambda: sklearn_module.log_model(sk_model=model, artifact_path=clean_artifact_path),
                policy=_mlflow_tracker_retry_policy(),
                should_retry=is_transient_mlflow_error,
                on_attempt=_on_mlflow_tracker_retry_attempt,
            )

        # NON-IDEMPOTENT WRITE (at-least-once caveat): `register_model`
        # mints a new registered-model VERSION every call. A lost-response
        # transient retry can orphan an extra version. LOW harm: the
        # orphaned version starts in "None"/unassigned stage with no alias,
        # is never referenced by `version` (below, taken from whichever call
        # actually returned), and is never auto-promoted -- it is inert
        # clutter in the model registry, not a correctness risk.
        source_model_uri = f"runs:/{self.run_id}/{log_model_path}"
        model_version = retry_call(
            lambda: self._mlflow.register_model(model_uri=source_model_uri, name=registered_model_name),
            policy=_mlflow_tracker_retry_policy(),
            should_retry=is_transient_mlflow_error,
            on_attempt=_on_mlflow_tracker_retry_attempt,
        )
        version = str(model_version.version)

        tags_to_set = {"target": target, "run_id": self.run_id}
        tags_to_set.update(package_version_tags(collect_runtime_package_versions()))
        if version_tags:
            tags_to_set.update({str(k): str(v) for k, v in version_tags.items() if v is not None})

        # `set_model_version_tag` (idempotent -- setting the same key/value
        # twice is a no-op), `transition_model_version_stage` (idempotent
        # here -- see registry_loader.py's promote/rollback sites for the
        # `archive_existing_versions=True` note; this post-registration call
        # uses `archive_existing_versions=False` and simply (re)sets the
        # version's stage) and `set_registered_model_alias` (idempotent --
        # reassigns the alias pointer) below are all safe to retry freely.
        client = self._mlflow.tracking.MlflowClient()
        for key, value in tags_to_set.items():
            retry_call(
                lambda key=key, value=value: client.set_model_version_tag(
                    name=registered_model_name, version=version, key=key, value=str(value)
                ),
                policy=_mlflow_tracker_retry_policy(),
                should_retry=is_transient_mlflow_error,
                on_attempt=_on_mlflow_tracker_retry_attempt,
            )

        review_stage = self.config.post_registration_stage
        if review_stage:
            transition_stage = getattr(client, "transition_model_version_stage", None)
            if transition_stage is None:
                raise RuntimeError(
                    "MLflow client does not support stage transitions; cannot assign "
                    f"post-registration review stage {review_stage!r} for {registered_model_name} v{version}."
                )
            retry_call(
                lambda: transition_stage(
                    name=registered_model_name,
                    version=version,
                    stage=review_stage,
                    archive_existing_versions=False,
                ),
                policy=_mlflow_tracker_retry_policy(),
                should_retry=is_transient_mlflow_error,
                on_attempt=_on_mlflow_tracker_retry_attempt,
            )

        review_alias = self.config.post_registration_aliases.get(target)
        if review_alias:
            set_alias = getattr(client, "set_registered_model_alias", None)
            if set_alias is None:
                raise RuntimeError(
                    "MLflow client does not support registered model aliases; cannot assign "
                    f"post-registration alias {review_alias!r} for {registered_model_name} v{version}."
                )
            retry_call(
                lambda: set_alias(name=registered_model_name, alias=review_alias, version=version),
                policy=_mlflow_tracker_retry_policy(),
                should_retry=is_transient_mlflow_error,
                on_attempt=_on_mlflow_tracker_retry_attempt,
            )

        return {
            "target": target,
            "registered_model_name": registered_model_name,
            "registered_model_version": version,
            "source_model_uri": source_model_uri,
            "model_uri": f"models:/{registered_model_name}/{version}",
            "run_id": self.run_id,
            "promotion_review": {
                "stage": review_stage,
                "alias": review_alias,
                "manual_promotion_required": True,
            },
        }

    def _flatten_metrics(self, payload: Mapping[str, Any], prefix: str, out: Dict[str, float]) -> None:
        for key, value in payload.items():
            metric_name = f"{prefix}.{key}" if prefix else str(key)
            if isinstance(value, Mapping):
                self._flatten_metrics(value, metric_name, out)
                continue

            metric_value = self._coerce_metric_value(value)
            if metric_value is None:
                continue
            out[metric_name] = metric_value

    @staticmethod
    def _coerce_param_value(value: Any) -> str:
        if isinstance(value, (list, tuple, set)):
            return ",".join(str(v) for v in value)
        if isinstance(value, dict):
            return json.dumps(value, sort_keys=True, separators=(",", ":"))
        return str(value)

    @staticmethod
    def _coerce_metric_value(value: Any) -> Optional[float]:
        if isinstance(value, bool):
            return float(int(value))
        if isinstance(value, (int, float)):
            as_float = float(value)
            if as_float != as_float:
                return None
            if as_float in (float("inf"), float("-inf")):
                return None
            return as_float
        return None
