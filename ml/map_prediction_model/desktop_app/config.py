"""Runtime configuration for the packaged desktop app."""

from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping


CONFIG_ENV_VAR = "CS_MAP_PREDICTOR_CONFIG"
SERVICE_URL_ENV_VAR = "CS_MAP_PREDICTOR_SERVICE_URL"
TIMEOUT_ENV_VAR = "CS_MAP_PREDICTOR_TIMEOUT_SECONDS"
LOCAL_ARTIFACT_DEBUG_ENV_VAR = "CS_MAP_PREDICTOR_ENABLE_LOCAL_ARTIFACTS_DEBUG"
BUILD_INFO_FILENAME = "desktop_build_info.json"


class DesktopConfigError(ValueError):
    """Raised when desktop runtime configuration is missing or invalid."""


@dataclass(frozen=True)
class BuildMetadata:
    version: str = "dev"
    commit: str = "unknown"
    build_time_utc: str = "unbuilt"

    @classmethod
    def load(cls) -> "BuildMetadata":
        candidates: list[Path] = []
        bundle_root = getattr(sys, "_MEIPASS", None)
        if bundle_root:
            candidates.append(Path(bundle_root) / BUILD_INFO_FILENAME)
        if getattr(sys, "frozen", False):
            candidates.append(Path(sys.executable).resolve().parent / BUILD_INFO_FILENAME)
        candidates.append(Path(__file__).resolve().with_name(BUILD_INFO_FILENAME))

        for candidate in candidates:
            if candidate.is_file():
                try:
                    payload = json.loads(candidate.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    continue
                return cls(
                    version=str(payload.get("version") or "unknown"),
                    commit=str(payload.get("commit") or "unknown"),
                    build_time_utc=str(payload.get("build_time_utc") or "unknown"),
                )

        return cls(
            version=os.getenv("CS_MAP_PREDICTOR_BUILD_VERSION", "dev"),
            commit=os.getenv("CS_MAP_PREDICTOR_BUILD_COMMIT", "unknown"),
            build_time_utc=os.getenv("CS_MAP_PREDICTOR_BUILD_TIME_UTC", "unbuilt"),
        )


@dataclass(frozen=True)
class DesktopRuntimeConfig:
    service_base_url: str = "http://127.0.0.1:8080"
    timeout_seconds: float = 10.0
    mlflow_tracking_uri: str | None = None
    mlflow_registry_uri: str | None = None
    registry_stage: str = "Production"
    database_url: str | None = None
    database_role: str | None = None
    allow_local_artifacts_debug: bool = False
    local_artifacts_dir: str | None = None
    extra_environment: Mapping[str, str] = field(default_factory=dict)
    config_path: Path | None = None

    def apply_environment(self) -> None:
        os.environ["MAP_MODEL_INFERENCE_MODEL_SOURCE"] = "registry"
        if self.mlflow_tracking_uri:
            os.environ["MAP_MODEL_MLFLOW_TRACKING_URI"] = self.mlflow_tracking_uri
        if self.mlflow_registry_uri:
            os.environ["MAP_MODEL_MLFLOW_REGISTRY_URI"] = self.mlflow_registry_uri
        if self.registry_stage:
            os.environ["MAP_MODEL_REGISTRY_STAGE"] = self.registry_stage
        if self.database_url:
            os.environ["MAP_MODEL_INFER_DB_URL"] = self.database_url
        if self.database_role:
            os.environ["MAP_MODEL_INFER_DB_ROLE"] = self.database_role
        for key, value in self.extra_environment.items():
            os.environ[str(key)] = str(value)

        debug_flag = _parse_bool(os.getenv(LOCAL_ARTIFACT_DEBUG_ENV_VAR), default=False)
        if self.allow_local_artifacts_debug and debug_flag:
            os.environ["MAP_MODEL_INFERENCE_MODEL_SOURCE"] = "artifacts"
            if self.local_artifacts_dir:
                os.environ["MAP_MODEL_ARTIFACTS_DIR"] = self.local_artifacts_dir


def load_runtime_config(
    *,
    config_path: str | Path | None = None,
    require_config: bool | None = None,
) -> DesktopRuntimeConfig:
    path = _resolve_config_path(config_path)
    if path is None:
        if require_config is None:
            require_config = bool(getattr(sys, "frozen", False))
        if require_config:
            locations = "; ".join(str(candidate) for candidate in default_config_locations())
            raise DesktopConfigError(
                f"Desktop app configuration was not found. Set {CONFIG_ENV_VAR} or create one of: {locations}."
            )
        payload: dict[str, Any] = {}
    else:
        payload = _load_json_object(path)

    config = _config_from_payload(payload, path)
    return _apply_env_overrides(config)


def default_config_locations() -> tuple[Path, ...]:
    locations: list[Path] = []
    if getattr(sys, "frozen", False):
        exe_dir = Path(sys.executable).resolve().parent
        locations.extend(
            [
                exe_dir / "desktop_app.config.json",
                exe_dir / "config" / "desktop_app.config.json",
            ]
        )
    appdata = os.getenv("APPDATA")
    if appdata:
        locations.append(Path(appdata) / "CSMapPredictor" / "desktop_app.config.json")
    locations.extend(
        [
            Path.cwd() / "desktop_app.config.json",
            Path(__file__).resolve().parents[1] / "desktop_app.config.json",
        ]
    )
    return tuple(dict.fromkeys(locations))


def _resolve_config_path(config_path: str | Path | None) -> Path | None:
    explicit_path = config_path or os.getenv(CONFIG_ENV_VAR)
    if explicit_path:
        path = Path(explicit_path).expanduser().resolve()
        if not path.is_file():
            raise DesktopConfigError(f"Desktop app configuration file does not exist: {path}")
        return path
    for candidate in default_config_locations():
        if candidate.is_file():
            return candidate
    return None


def _load_json_object(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise DesktopConfigError(f"Desktop app configuration is not valid JSON: {path}") from exc
    except OSError as exc:
        raise DesktopConfigError(f"Desktop app configuration could not be read: {path}") from exc
    if not isinstance(payload, dict):
        raise DesktopConfigError(f"Desktop app configuration must be a JSON object: {path}")
    return payload


def _config_from_payload(payload: Mapping[str, Any], path: Path | None) -> DesktopRuntimeConfig:
    service_base_url = str(payload.get("service_base_url", "http://127.0.0.1:8080")).strip()
    if not service_base_url:
        raise DesktopConfigError("service_base_url must be set in desktop app configuration.")

    timeout_seconds = _float_value(payload.get("timeout_seconds", 10.0), "timeout_seconds")
    if timeout_seconds <= 0:
        raise DesktopConfigError("timeout_seconds must be greater than zero.")

    extra_environment = payload.get("environment", {})
    if not isinstance(extra_environment, Mapping):
        raise DesktopConfigError("environment must be a JSON object when provided.")

    return DesktopRuntimeConfig(
        service_base_url=service_base_url,
        timeout_seconds=timeout_seconds,
        mlflow_tracking_uri=_optional_text(payload.get("mlflow_tracking_uri")),
        mlflow_registry_uri=_optional_text(payload.get("mlflow_registry_uri")),
        registry_stage=str(payload.get("registry_stage") or "Production").strip() or "Production",
        database_url=_optional_text(payload.get("database_url")),
        database_role=_optional_text(payload.get("database_role")),
        allow_local_artifacts_debug=_parse_bool(payload.get("allow_local_artifacts_debug"), default=False),
        local_artifacts_dir=_optional_text(payload.get("local_artifacts_dir")),
        extra_environment={str(key): str(value) for key, value in extra_environment.items()},
        config_path=path,
    )


def _apply_env_overrides(config: DesktopRuntimeConfig) -> DesktopRuntimeConfig:
    service_url = os.getenv(SERVICE_URL_ENV_VAR)
    timeout = os.getenv(TIMEOUT_ENV_VAR)
    return DesktopRuntimeConfig(
        service_base_url=service_url.strip() if service_url else config.service_base_url,
        timeout_seconds=_float_value(timeout, TIMEOUT_ENV_VAR) if timeout else config.timeout_seconds,
        mlflow_tracking_uri=os.getenv("MAP_MODEL_MLFLOW_TRACKING_URI") or config.mlflow_tracking_uri,
        mlflow_registry_uri=os.getenv("MAP_MODEL_MLFLOW_REGISTRY_URI") or config.mlflow_registry_uri,
        registry_stage=os.getenv("MAP_MODEL_REGISTRY_STAGE") or config.registry_stage,
        database_url=os.getenv("MAP_MODEL_INFER_DB_URL") or config.database_url,
        database_role=os.getenv("MAP_MODEL_INFER_DB_ROLE") or config.database_role,
        allow_local_artifacts_debug=config.allow_local_artifacts_debug,
        local_artifacts_dir=os.getenv("MAP_MODEL_ARTIFACTS_DIR") or config.local_artifacts_dir,
        extra_environment=config.extra_environment,
        config_path=config.config_path,
    )


def write_build_info(path: Path, *, version: str, commit: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": version,
        "commit": commit,
        "build_time_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
    }
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path


def _optional_text(value: Any) -> str | None:
    if value in (None, ""):
        return None
    text = str(value).strip()
    return text or None


def _float_value(value: Any, field_name: str) -> float:
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise DesktopConfigError(f"{field_name} must be a number.") from exc


def _parse_bool(value: Any, *, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    raise DesktopConfigError(f"Boolean value expected, got {value!r}.")
