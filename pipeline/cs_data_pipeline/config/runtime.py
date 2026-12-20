"""Airflow-aware runtime configuration helpers.

Airflow Variables are the preferred runtime source for settings that may need
to change without recreating containers. Environment variables remain a local
development and non-Airflow fallback.
"""

from __future__ import annotations

import logging
import os
from typing import Optional

logger = logging.getLogger(__name__)

try:
    from airflow.models import Variable  # type: ignore
except (ImportError, ModuleNotFoundError):  # pragma: no cover - Airflow not installed in unit tests
    Variable = None  # type: ignore

try:  # Airflow 3.x SDK
    from airflow.sdk.exceptions import AirflowRuntimeError  # type: ignore
except (ImportError, ModuleNotFoundError):
    try:
        from airflow.exceptions import AirflowException as AirflowRuntimeError  # type: ignore
    except (ImportError, ModuleNotFoundError):  # pragma: no cover - outside Airflow
        AirflowRuntimeError = None  # type: ignore


# Shared fail-closed truthy spellings: only an explicit affirmative value opts
# in. Anything else -- unset, blank, a typo, or a look-alike like "enabled" --
# must resolve to False. Exported so call sites that need this exact
# allowlist (without `get_runtime_config`'s Airflow-Variable precedence, e.g.
# a rollback flag that must only ever be read from the environment) can reuse
# the literal set instead of redefining it.
TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on"})


def _is_missing_variable_error(exc: Exception) -> bool:
    return isinstance(exc, KeyError) or (
        AirflowRuntimeError is not None and isinstance(exc, AirflowRuntimeError)
    )


def _normalize_variable_value(value: object) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    logger.debug("Ignoring non-string Airflow Variable value: %r", value)
    return None


# A plain @lru_cache caches a TRANSIENT failure
# (metastore hiccup -> logged WARNING -> None) for the rest of the process
# lifetime, permanently falling back to a weaker channel (or refusing writes
# forever) even after Airflow recovers. Cache only successful, positively
# resolved values -- a None result (missing var, transient error, Airflow
# unavailable) is retried on the next call instead of sticking forever.
_variable_value_cache: dict[str, str] = {}


def get_airflow_variable(name: str) -> Optional[str]:
    """Return an Airflow Variable value, or ``None`` when absent/unavailable.

    Resolved via ``Variable.get()``, which walks Airflow's full secrets-
    backend search path -- on workers that includes ``EnvironmentVariablesBackend``,
    which reads ``os.environ["AIRFLOW_VAR_" + name.upper()]`` BEFORE ever
    touching the metastore. Do not use this for a signal that must be immune
    to a process's environment / a ``.env`` file (host identity, write-
    authority gates): the bronze writer's host role comes from a file
    (``local_bronze_writer_gate``).
    """
    if name in _variable_value_cache:
        return _variable_value_cache[name]
    if Variable is None:
        return None

    try:
        value = _normalize_variable_value(Variable.get(name, default_var=None))
    except TypeError:
        try:
            value = _normalize_variable_value(Variable.get(name))
        except Exception as exc:
            if _is_missing_variable_error(exc):
                return None
            logger.warning("Unexpected error reading Airflow Variable %s: %r", name, exc)
            return None
    except Exception as exc:
        if _is_missing_variable_error(exc):
            return None
        logger.warning("Unexpected error reading Airflow Variable %s: %r", name, exc)
        return None

    if value is not None:
        _variable_value_cache[name] = value
    return value


def clear_runtime_config_cache() -> None:
    """Clear cached Airflow Variable lookups in this process."""
    _variable_value_cache.clear()


def get_runtime_config(name: str, default: Optional[str] = None, *, allow_empty: bool = False) -> Optional[str]:
    """Resolve a runtime config value from Airflow Variable, env var, then default.

    Empty Airflow Variable values are ignored by default so an accidentally blank
    Variable does not erase a valid environment fallback. Pass ``allow_empty``
    when an empty string is a meaningful value.
    """
    value = get_airflow_variable(name)
    if value is not None and (allow_empty or str(value) != ""):
        return str(value)

    value = os.getenv(name)
    if value is not None and (allow_empty or value != ""):
        return value

    return default


def get_runtime_bool(name: str, default: bool = False) -> bool:
    value = get_runtime_config(name)
    if value is None:
        return default
    return str(value).strip().lower() in TRUTHY_ENV_VALUES


def get_runtime_int(name: str, default: int) -> int:
    value = get_runtime_config(name)
    if value is None:
        return default
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        logger.warning("Invalid integer for %s: %r. Falling back to %s.", name, value, default)
        return default


def get_runtime_float(name: str, default: float) -> float:
    value = get_runtime_config(name)
    if value is None:
        return default
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        logger.warning("Invalid float for %s: %r. Falling back to %s.", name, value, default)
        return default
