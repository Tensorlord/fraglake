"""Secret resolution and DB least-privilege role validation helpers."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict
from urllib.parse import unquote, urlparse

from env_bootstrap import load_project_env

DEFAULT_INFERENCE_DB_ROLE = "map_model_infer_ro"
DEFAULT_TRAINING_DB_ROLE = "map_model_train_rw"
LEGACY_DB_URL_ENV_NAMES = ("MAP_MODEL_DATABASE_URL", "DATABASE_URL")


@dataclass(frozen=True)
class DBAccessResolution:
    workload: str
    db_url: str
    source: str
    expected_role: str


class SecretAccessError(ValueError):
    """Typed error for secret retrieval, secret rotation, and DB role checks."""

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


def _non_empty_env(name: str) -> str | None:
    value = os.getenv(name)
    if value is None:
        return None
    stripped = str(value).strip()
    if not stripped:
        return None
    return stripped


def _normalize_workload(workload: str) -> str:
    normalized = str(workload).strip().lower()
    if normalized not in {"infer", "train"}:
        raise ValueError(f"Unsupported workload: {workload!r}")
    return normalized


def _workload_prefix(workload: str) -> str:
    return "MAP_MODEL_INFER" if workload == "infer" else "MAP_MODEL_TRAIN"


def _default_expected_role(workload: str) -> str:
    if workload == "infer":
        return DEFAULT_INFERENCE_DB_ROLE
    return DEFAULT_TRAINING_DB_ROLE


def _ensure_valid_db_url(db_url: str, *, source: str, field: str) -> None:
    parsed = urlparse(db_url)
    if not parsed.scheme or not parsed.hostname:
        raise SecretAccessError(
            "secret_rotation_failed",
            "Resolved DB secret is malformed (missing scheme or hostname).",
            field=field,
            details={"source": source},
        )


def _read_secret_file(path: Path, *, field: str) -> str:
    try:
        content = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise SecretAccessError(
            "secret_retrieval_failed",
            f"Secret file does not exist: {path}",
            field=field,
        ) from exc
    except OSError as exc:
        raise SecretAccessError(
            "secret_retrieval_failed",
            f"Unable to read secret file: {path}",
            field=field,
            details={"os_error": str(exc)},
        ) from exc

    secret = content.strip()
    if not secret:
        raise SecretAccessError(
            "secret_rotation_failed",
            f"Secret file is empty: {path}",
            field=field,
        )
    return secret


def _resolve_provider_secret(prefix: str, *, field: str) -> tuple[str, str] | None:
    provider = _non_empty_env(f"{prefix}_DB_SECRET_PROVIDER")
    if not provider:
        return None

    provider_normalized = provider.strip().lower()
    if provider_normalized == "env":
        pointer_name = f"{prefix}_DB_URL_SECRET_ENV"
        secret_env_name = _non_empty_env(pointer_name)
        if not secret_env_name:
            raise SecretAccessError(
                "secret_retrieval_failed",
                f"{pointer_name} must point to an env var containing the DB URL secret.",
                field=pointer_name,
            )
        secret_value = _non_empty_env(secret_env_name)
        if not secret_value:
            raise SecretAccessError(
                "secret_retrieval_failed",
                f"Secret env var '{secret_env_name}' is missing or empty.",
                field=secret_env_name,
            )
        return secret_value, f"env:{secret_env_name}"

    if provider_normalized == "file":
        pointer_name = f"{prefix}_DB_URL_SECRET_FILE"
        secret_file = _non_empty_env(pointer_name)
        if not secret_file:
            raise SecretAccessError(
                "secret_retrieval_failed",
                f"{pointer_name} must point to a mounted secret file.",
                field=pointer_name,
            )
        return _read_secret_file(Path(secret_file), field=pointer_name), f"file:{secret_file}"

    raise SecretAccessError(
        "secret_retrieval_failed",
        f"Unsupported secret provider: {provider!r}. Supported providers: env, file.",
        field=f"{prefix}_DB_SECRET_PROVIDER",
    )


def resolve_workload_db_url(
    *,
    workload: str,
    explicit_db_url: str | None,
    allow_legacy_env: bool,
) -> tuple[str, str]:
    normalized_workload = _normalize_workload(workload)
    prefix = _workload_prefix(normalized_workload)
    field_name = f"{prefix}_DB_URL"

    explicit = str(explicit_db_url or "").strip()
    if explicit:
        _ensure_valid_db_url(explicit, source="cli", field="db_url")
        return explicit, "cli"

    direct_workload_secret = _non_empty_env(field_name)
    if direct_workload_secret:
        _ensure_valid_db_url(direct_workload_secret, source=field_name, field=field_name)
        return direct_workload_secret, field_name

    provider_resolution = _resolve_provider_secret(prefix, field=field_name)
    if provider_resolution is not None:
        secret_value, source = provider_resolution
        _ensure_valid_db_url(secret_value, source=source, field=field_name)
        return secret_value, source

    if allow_legacy_env:
        for env_name in LEGACY_DB_URL_ENV_NAMES:
            legacy_value = _non_empty_env(env_name)
            if legacy_value:
                _ensure_valid_db_url(legacy_value, source=env_name, field=env_name)
                return legacy_value, env_name

    expected_sources = [
        field_name,
        f"{prefix}_DB_SECRET_PROVIDER=env + {prefix}_DB_URL_SECRET_ENV",
        f"{prefix}_DB_SECRET_PROVIDER=file + {prefix}_DB_URL_SECRET_FILE",
    ]
    if allow_legacy_env:
        expected_sources.extend(list(LEGACY_DB_URL_ENV_NAMES))
    raise SecretAccessError(
        "secret_retrieval_failed",
        "Unable to resolve DB URL secret for workload.",
        field=field_name,
        details={"workload": normalized_workload, "expected_sources": expected_sources},
    )


def _resolve_expected_role(*, workload: str, explicit_expected_role: str | None) -> str:
    normalized_workload = _normalize_workload(workload)
    explicit = str(explicit_expected_role or "").strip()
    if explicit:
        return explicit
    env_name = f"{_workload_prefix(normalized_workload)}_DB_ROLE"
    env_value = _non_empty_env(env_name)
    if env_value:
        return env_value
    return _default_expected_role(normalized_workload)


def enforce_expected_db_role(
    *,
    workload: str,
    db_url: str,
    expected_role: str,
    source: str,
) -> None:
    normalized_workload = _normalize_workload(workload)
    role = str(expected_role or "").strip()
    if not role:
        return

    parsed = urlparse(db_url)
    actual_user = parsed.username
    if not actual_user:
        raise SecretAccessError(
            "db_role_validation_failed",
            "DB URL does not include a username for role validation.",
            field="db_url",
            details={
                "workload": normalized_workload,
                "expected_role": role,
                "source": source,
            },
        )
    resolved_user = unquote(actual_user)
    if resolved_user != role:
        raise SecretAccessError(
            "db_role_validation_failed",
            "Resolved DB URL role does not match least-privilege role for workload.",
            field="db_url",
            details={
                "workload": normalized_workload,
                "expected_role": role,
                "actual_role": resolved_user,
                "source": source,
            },
        )


def resolve_workload_db_access(
    *,
    workload: str,
    explicit_db_url: str | None,
    explicit_expected_role: str | None,
    allow_legacy_env: bool,
) -> DBAccessResolution:
    # First-use path: resolve_workload_db_access() is the single public entry
    # point every caller (predict_match_maps.py, train_map1_model.py, and
    # scripts/*) goes through to resolve a DB secret. Loading here (rather
    # than at module import) guarantees a project .env is populated before
    # any env-backed secret/role is read below, without forcing every
    # importer of this module to eagerly load .env at import time.
    load_project_env()
    normalized_workload = _normalize_workload(workload)
    db_url, source = resolve_workload_db_url(
        workload=normalized_workload,
        explicit_db_url=explicit_db_url,
        allow_legacy_env=allow_legacy_env,
    )
    expected_role = _resolve_expected_role(
        workload=normalized_workload,
        explicit_expected_role=explicit_expected_role,
    )
    enforce_expected_db_role(
        workload=normalized_workload,
        db_url=db_url,
        expected_role=expected_role,
        source=source,
    )
    return DBAccessResolution(
        workload=normalized_workload,
        db_url=db_url,
        source=source,
        expected_role=expected_role,
    )
