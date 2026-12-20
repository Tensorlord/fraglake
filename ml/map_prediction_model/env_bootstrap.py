"""Lightweight project .env loader for local CLI/service workflows."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

_LOADED = False
_LOADED_PATH: Optional[Path] = None


def _parse_bool(value: str) -> bool:
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    return True


def _override_default() -> bool:
    configured = os.getenv("MAP_MODEL_ENV_OVERRIDE")
    if configured is None:
        return True
    return _parse_bool(configured)


def _unquote(value: str) -> str:
    text = value.strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in {"'", '"'}:
        return text[1:-1]
    return text


def _apply_env_file(path: Path, *, override: bool) -> None:
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, raw_value = line.split("=", 1)
        env_key = key.strip()
        if not env_key:
            continue
        env_value = _unquote(raw_value)
        if override or env_key not in os.environ:
            os.environ[env_key] = env_value


def _default_env_candidates() -> list[Path]:
    project_dir = Path(__file__).resolve().parent
    repo_root = project_dir.parent
    return [
        repo_root / ".env",
        project_dir / ".env",
        project_dir / "config" / "runtime.env",
    ]


def load_project_env(*, override: bool | None = None, explicit_path: str | None = None) -> Optional[Path]:
    """Load environment variables once from project-local .env file(s)."""
    global _LOADED
    global _LOADED_PATH

    resolved_override = _override_default() if override is None else bool(override)

    if _LOADED and explicit_path is None and not resolved_override:
        return _LOADED_PATH

    candidates: list[Path] = []
    configured = str(explicit_path or os.getenv("MAP_MODEL_ENV_FILE", "")).strip()
    if configured:
        candidates.append(Path(configured).expanduser())
    candidates.extend(_default_env_candidates())

    for candidate in candidates:
        if not candidate.exists():
            continue
        _apply_env_file(candidate, override=resolved_override)
        _LOADED = True
        _LOADED_PATH = candidate.resolve()
        return _LOADED_PATH

    _LOADED = True
    _LOADED_PATH = None
    return None
