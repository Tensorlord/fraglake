"""Safe-to-relocate DB config/policy helpers for predict_match_maps.py.

Extracted from predict_match_maps.py as part of R7: pure code
motion. These functions are safe to relocate because none of them are
targeted by ``monkeypatch.setattr(pmm, "<symbol>", ...)`` in the test suite
(create_engine/text/validate_dataframe_against_schema/_maybe_set_statement_timeout
and the actual DB-executing functions -- fetch_scoring_features,
fetch_ordered_scoring_features, fetch_v2_scoring_features,
_execute_with_db_retry, check_database_connectivity -- remain in
predict_match_maps.py because moving them would break monkeypatch
transparency for those bare-patched names).
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List

from feature_contract import SCORING_FUNCTION_NAME, ColumnSchema, load_returns_table_schema
from security_secrets import SecretAccessError, resolve_workload_db_access

from schemas import (
    LEFTOVER_V2_TARGET,
    PredictionContractError,
    TEAM_PICK_ORDERED_V2_TARGET,
    TEAM_PICK_UNORDERED_V2_TARGET,
)


class DatabaseAccessError(RuntimeError):
    """Raised when database access fails after retry budget is exhausted."""


@dataclass(frozen=True)
class DBRetryPolicy:
    connect_timeout_seconds: int
    statement_timeout_ms: int
    max_attempts: int
    retry_backoff_seconds: float


def resolve_scoring_schema(
    args: Any,
    *,
    function_name: str = SCORING_FUNCTION_NAME,
) -> List[ColumnSchema]:
    return load_returns_table_schema(Path(args.scoring_sql_path), function_name=function_name)


def resolve_v2_scoring_schema(args: Any, target: str) -> List[ColumnSchema]:
    function_names = {
        TEAM_PICK_UNORDERED_V2_TARGET: "hltv_ml.f_team_pick_unordered_v2_scoring_features",
        TEAM_PICK_ORDERED_V2_TARGET: "hltv_ml.f_team_pick_ordered_v2_scoring_features",
        LEFTOVER_V2_TARGET: "hltv_ml.f_leftover_v2_scoring_features",
    }
    try:
        function_name = function_names[target]
    except KeyError as exc:
        raise ValueError(f"Unsupported v2 target '{target}'.") from exc
    return resolve_scoring_schema(args, function_name=function_name)


def resolve_db_retry_policy(args: Any) -> DBRetryPolicy:
    connect_timeout_seconds = int(args.db_connect_timeout_seconds)
    statement_timeout_ms = int(args.db_statement_timeout_ms)
    max_attempts = int(args.db_max_attempts)
    retry_backoff_seconds = float(args.db_retry_backoff_seconds)

    if connect_timeout_seconds <= 0:
        raise PredictionContractError(
            "invalid_input",
            "db_connect_timeout_seconds must be > 0.",
            field="db_connect_timeout_seconds",
        )
    if statement_timeout_ms <= 0:
        raise PredictionContractError(
            "invalid_input",
            "db_statement_timeout_ms must be > 0.",
            field="db_statement_timeout_ms",
        )
    if max_attempts <= 0:
        raise PredictionContractError(
            "invalid_input",
            "db_max_attempts must be > 0.",
            field="db_max_attempts",
        )
    if retry_backoff_seconds < 0.0:
        raise PredictionContractError(
            "invalid_input",
            "db_retry_backoff_seconds must be >= 0.",
            field="db_retry_backoff_seconds",
        )

    return DBRetryPolicy(
        connect_timeout_seconds=connect_timeout_seconds,
        statement_timeout_ms=statement_timeout_ms,
        max_attempts=max_attempts,
        retry_backoff_seconds=retry_backoff_seconds,
    )


def resolve_inference_db_url(args: Any) -> str:
    try:
        resolution = resolve_workload_db_access(
            workload="infer",
            explicit_db_url=getattr(args, "db_url", None),
            explicit_expected_role=getattr(args, "db_expected_role", None),
            allow_legacy_env=bool(getattr(args, "allow_legacy_db_env", False)),
        )
    except SecretAccessError as exc:
        raise PredictionContractError(
            exc.code,
            exc.message,
            field=exc.field or "db_url",
            details=exc.details,
        ) from exc

    args.db_url = resolution.db_url
    args.db_expected_role = resolution.expected_role
    return resolution.db_url


def _validate_base_args(args: Any) -> None:
    resolve_inference_db_url(args)
    if not Path(args.scoring_sql_path).exists():
        raise FileNotFoundError(f"--scoring-sql-path does not exist: {args.scoring_sql_path}")
    resolve_db_retry_policy(args)


def _build_engine_connect_args(db_url: str, connect_timeout_seconds: int) -> Dict[str, Any]:
    if db_url.lower().startswith("postgresql"):
        return {"connect_timeout": connect_timeout_seconds}
    return {}


def _retry_sleep(policy: DBRetryPolicy, attempt: int) -> None:
    if policy.retry_backoff_seconds <= 0.0:
        return
    delay = policy.retry_backoff_seconds * (2 ** max(attempt - 1, 0))
    time.sleep(delay)
