#!/usr/bin/env python3
"""Predict map occurrence and decider probabilities for a single match.

Inputs (CLI):
- match datetime
- best_of
- match format
- team X HLTV id
- team Y HLTV id

Flow:
1) fetch features from hltv_ml.f_map_prediction_scoring_features(...)
2) run trained occurrence model -> P(map occurs)
3) run trained decider model -> P(map is decider), normalized per match

Model I/O contract:
- Request and response shapes are explicitly defined via JSON-schema-like dicts.
- Runtime validation enforces schema and response invariants.

Module layout:
This module is now the orchestration core + facade for the map-prediction
CLI/service. Request/response contract schemas, constants, and pure
validation live in schemas.py; DB config/policy helpers live in db_client.py;
model/report resolution and contract-validation helpers live in
model_loader.py; the CLI entrypoint lives in cli.py. Everything from those
modules is re-exported here (explicit imports, not `import *`) so that
`predict_match_maps.<name>` keeps working for every name that was public
before the split -- including the names the test suite monkeypatches via
`monkeypatch.setattr(pmm, "<name>", ...)`.

The functions that remain defined in THIS file are exactly the ones that
either (a) are themselves monkeypatched that way, or (b) directly reference
(as an unqualified name) another symbol that is monkeypatched that way. Both
cases require staying in this module's own __dict__, because Python resolves
an unqualified name inside a function via that function's home module's
globals (fixed at `def` time), not via the caller's module. Moving such a
function elsewhere would make it silently stop observing the monkeypatch.
"""

from __future__ import annotations

import argparse
import logging
import tempfile
from pathlib import Path
from typing import Any, Callable, Dict, List, Sequence

from feature_contract import ColumnSchema, validate_dataframe_against_schema, validate_required_feature_columns
import monitoring
from registry_loader import RegistryLoadError, load_models_from_registry, resolve_model_references
from v2_config import V2_TARGET_NAMES

# --- Facade re-exports: domain names from the original source modules -------
# Import-transparency with the pre-split module surface:
# these DOMAIN-level names were on predict_match_maps's surface at the stack
# base and must keep resolving as `pmm.<name>` even though their using code
# moved into submodules. Re-imported here from the SAME source modules they
# came from pre-split, unchanged in value/identity. Purely
# re-exported (unused in this module's body) -> F401 suppressed.
from env_bootstrap import load_project_env  # noqa: F401
from feature_contract import (  # noqa: F401
    SCORING_FUNCTION_NAME,
    load_returns_table_schema,
)
from preprocessing import (  # noqa: F401
    preprocessing_contract_hash,
    validate_preprocessing_contract_shape,
)
from security_secrets import (  # noqa: F401
    DEFAULT_INFERENCE_DB_ROLE,
    SecretAccessError,
    resolve_workload_db_access,
)
from v2_config import V2_TEAM_PICK_TARGETS  # noqa: F401

try:
    import joblib
except ImportError:
    joblib = None

try:
    import numpy as np
except ImportError:
    np = None

try:
    import pandas as pd
except ImportError:
    pd = None

try:
    from sqlalchemy import create_engine, text
    from sqlalchemy.exc import SQLAlchemyError
except ImportError:
    create_engine = None
    text = None
    SQLAlchemyError = Exception

# --- Facade re-exports ------------------------------------------------
# schemas.py: request/response contract constants, schema dicts, the
# PredictionContractError type, and pure request/response validation.
from schemas import (  # noqa: F401 (re-exported for external/test use)
    DECIDER_SUM_TOLERANCE,
    DEFAULT_DB_CONNECT_TIMEOUT_SECONDS,
    DEFAULT_DB_MAX_ATTEMPTS,
    DEFAULT_DB_RETRY_BACKOFF_SECONDS,
    DEFAULT_DB_STATEMENT_TIMEOUT_MS,
    DEFAULT_MLFLOW_CONFIG_PATH,
    DEFAULT_SCORING_SQL_PATH,
    INFERENCE_MODES,
    LEFTOVER_V2_RESPONSE_SCHEMA,
    LEFTOVER_V2_TARGET,
    LEGACY_TARGETS,
    ORDERED_REQUEST_SCHEMA,
    ORDERED_STARTING_TEAMS,
    ORDERED_TARGET,
    REQUEST_SCHEMA,
    RETIRED_INFERENCE_MODES,
    RETIRED_MODEL_FAMILY_COMPATIBILITY_NOTE,
    RETIRED_MODEL_FAMILY_ERROR_CODE,
    RETIRED_MODEL_FAMILY_REPLACEMENT_MODES,
    RETIRED_MODEL_FAMILY_REPLACEMENT_ROUTES,
    TARGETS,
    TEAM_PICK_NOT_APPLICABLE_DETAIL_SCHEMA,
    TEAM_PICK_NOT_APPLICABLE_REASON,
    TEAM_PICK_NOT_APPLICABLE_RESPONSE_SCHEMA,
    TEAM_PICK_ORDERED_NOT_APPLICABLE_RESPONSE_SCHEMA,
    TEAM_PICK_ORDERED_RESPONSE_SCHEMA,
    TEAM_PICK_ORDERED_V2_TARGET,
    TEAM_PICK_RESPONSE_SCHEMA,
    TEAM_PICK_UNORDERED_V2_TARGET,
    TEAM_PICK_V2_TARGETS,
    V2_TARGETS,
    PredictionContractError,
    _assign_deterministic_rank,
    _assign_deterministic_rank_within_groups,
    _coerce_int,
    _contract_probability,
    _is_valid_number,
    _join_field,
    _resolve_starting_team_hltv_id,
    build_leftover_v2_response_payload,
    build_team_pick_not_applicable_response_payload,
    build_team_pick_response_payload,
    ensure_inference_mode_not_retired,
    normalize_decider_probability,
    normalize_probability_within_groups,
    resolve_inference_mode,
    retired_model_family_error,
    retired_model_family_error_payload,
    validate_leftover_v2_response_payload,
    validate_ordered_request_payload,
    validate_payload_against_schema,
    validate_request_payload,
    validate_team_pick_request_payload,
    validate_team_pick_response_payload,
)

# db_client.py: DB config/policy helpers safe to relocate (the actual
# DB-executing functions stay below -- see module docstring).
from db_client import (  # noqa: F401 (re-exported for external/test use)
    DatabaseAccessError,
    DBRetryPolicy,
    _build_engine_connect_args,
    _retry_sleep,
    _validate_base_args,
    resolve_db_retry_policy,
    resolve_inference_db_url,
    resolve_scoring_schema,
    resolve_v2_scoring_schema,
)

# model_loader.py: model/report path resolution and contract-validation
# helpers safe to relocate.
from model_loader import (  # noqa: F401 (re-exported for external/test use)
    NON_FEATURE_COLUMNS,
    _candidate_artifacts_dirs,
    _expected_preprocessing_contract,
    _extract_candidate_map_domain_from_ordered_model,
    _normalize_map_name_sequence,
    _normalize_metadata_contract_hash,
    _parse_feature_profile_payload,
    _report_contains_target,
    _report_payload_contains_target,
    _validate_model_preprocessing_contract,
    _validate_registry_model_contract_tags,
    expected_active_map_pool,
    expected_active_maps,
    expected_feature_columns,
    expected_feature_profile,
    filter_scoring_frame_by_active_maps,
    load_json,
    load_models_with_contract_validation,
    resolve_allowed_non_feature_columns,
    resolve_model_metadata_path,
    resolve_model_paths,
    resolve_model_source,
    resolve_ordered_model_path,
    resolve_registry_alias_pins,
    resolve_registry_targets_for_mode,
    resolve_registry_version_pins,
    validate_ordered_candidate_maps_match_active_pool,
    validate_ordered_model_active_map_alignment,
)

# cli.py: argument parsing, human-readable summaries, output writing, and
# the CLI entrypoint.
from cli import (  # noqa: F401 (re-exported for external/test use)
    _env_bool,
    _env_float,
    _env_int,
    main,
    maybe_write_outputs,
    parse_args,
    print_leftover_v2_summary,
    print_team_pick_summary,
)

LOGGER = logging.getLogger(__name__)


def _require_runtime_dependencies() -> None:
    missing: List[str] = []
    if joblib is None:
        missing.append("joblib")
    if np is None:
        missing.append("numpy")
    if pd is None:
        missing.append("pandas")
    if create_engine is None or text is None:
        missing.append("sqlalchemy")

    if missing:
        raise SystemExit(
            "Missing dependencies: "
            f"{', '.join(missing)}. Install with: "
            "pip install -r requirements.txt"
        )


def validate_legacy_args(args: argparse.Namespace) -> Dict[str, Any]:
    _validate_base_args(args)
    request_payload = validate_request_payload(
        {
            "match_datetime": args.match_datetime,
            "best_of": args.best_of,
            "match_format": args.match_format,
            "team_x_hltv_id": args.team_x_hltv_id,
            "team_y_hltv_id": args.team_y_hltv_id,
        }
    )
    args.match_datetime = request_payload["match_datetime"]
    args.best_of = request_payload["best_of"]
    args.match_format = request_payload.get("match_format")
    args.team_x_hltv_id = request_payload["team_x_hltv_id"]
    args.team_y_hltv_id = request_payload["team_y_hltv_id"]
    return request_payload


def validate_team_pick_unordered_v2_args(args: argparse.Namespace) -> Dict[str, Any]:
    request_payload = validate_team_pick_request_payload(
        {
            "match_datetime": args.match_datetime,
            "best_of": args.best_of,
            "match_format": args.match_format,
            "team_x_hltv_id": args.team_x_hltv_id,
            "team_y_hltv_id": args.team_y_hltv_id,
        },
        require_starting_team=False,
    )
    if int(request_payload["best_of"]) != 1:
        _validate_base_args(args)
    args.match_datetime = request_payload["match_datetime"]
    args.best_of = request_payload["best_of"]
    args.match_format = request_payload.get("match_format")
    args.team_x_hltv_id = request_payload["team_x_hltv_id"]
    args.team_y_hltv_id = request_payload["team_y_hltv_id"]
    return request_payload


def validate_team_pick_ordered_v2_args(args: argparse.Namespace) -> Dict[str, Any]:
    request_payload = validate_team_pick_request_payload(
        {
            "match_datetime": args.match_datetime,
            "best_of": args.best_of,
            "match_format": args.match_format,
            "team_x_hltv_id": args.team_x_hltv_id,
            "team_y_hltv_id": args.team_y_hltv_id,
            "starting_team": getattr(args, "starting_team", None),
        },
        require_starting_team=True,
    )
    if int(request_payload["best_of"]) != 1:
        _validate_base_args(args)
    args.match_datetime = request_payload["match_datetime"]
    args.best_of = request_payload["best_of"]
    args.match_format = request_payload.get("match_format")
    args.team_x_hltv_id = request_payload["team_x_hltv_id"]
    args.team_y_hltv_id = request_payload["team_y_hltv_id"]
    args.starting_team = request_payload["starting_team"]
    return request_payload


def validate_leftover_v2_args(args: argparse.Namespace) -> Dict[str, Any]:
    return validate_legacy_args(args)


def _maybe_set_statement_timeout(conn: Any, db_url: str, statement_timeout_ms: int) -> None:
    if db_url.lower().startswith("postgresql"):
        conn.execute(
            text("SET statement_timeout = :timeout_ms"),
            {"timeout_ms": statement_timeout_ms},
        )


def _execute_with_db_retry(
    policy: DBRetryPolicy,
    db_url: str,
    connect_timeout_seconds: int,
    statement_timeout_ms: int,
    run: Callable[[Any], Any],
    *,
    retryable_exceptions: tuple,
    on_retry: Callable[[int, int, Exception], None],
    exhausted_error: Callable[[int, int, int], "DatabaseAccessError"],
) -> Any:
    """Shared create_engine -> connect -> retry -> dispose skeleton.

    Runs ``run(conn)`` inside a fresh engine/connection for up to
    ``policy.max_attempts`` attempts, retrying only on
    ``retryable_exceptions``. ``engine.dispose()`` always runs in a
    ``finally`` block, once per attempt. ``on_retry`` is invoked after each
    retryable failure (including the final, exhausted one) so callers can
    emit their own per-function log message. Once the attempt budget is
    exhausted, raises the ``DatabaseAccessError`` produced by
    ``exhausted_error(max_attempts, connect_timeout_seconds,
    statement_timeout_ms)``, chained to the last underlying exception.

    Note: ``connect_timeout_seconds`` and ``statement_timeout_ms`` are
    passed explicitly (decoupled from policy dataclass field names) by design,
    allowing callers to derive or override these values independently.
    """
    last_error: Exception | None = None
    for attempt in range(1, policy.max_attempts + 1):
        engine = None
        try:
            engine = create_engine(
                db_url,
                pool_pre_ping=True,
                connect_args=_build_engine_connect_args(db_url, connect_timeout_seconds),
            )
            with engine.connect() as conn:
                _maybe_set_statement_timeout(conn, db_url, statement_timeout_ms)
                return run(conn)
        except retryable_exceptions as exc:
            last_error = exc
            on_retry(attempt, policy.max_attempts, exc)
            if attempt < policy.max_attempts:
                _retry_sleep(policy, attempt)
        finally:
            if engine is not None:
                engine.dispose()

    raise exhausted_error(policy.max_attempts, connect_timeout_seconds, statement_timeout_ms) from last_error


def fetch_scoring_features(args: argparse.Namespace, scoring_schema: Sequence[ColumnSchema]) -> pd.DataFrame:
    if text is None or create_engine is None or pd is None:
        raise ValueError("Missing runtime dependencies for feature fetch.")

    policy = resolve_db_retry_policy(args)

    sql = text(
        """
        SELECT *
        FROM hltv_ml.f_map_prediction_scoring_features(
          p_match_datetime => :match_datetime,
          p_best_of => :best_of,
          p_match_format => :match_format,
          p_team_x_hltv_id => :team_x,
          p_team_y_hltv_id => :team_y
        )
        ORDER BY candidate_map
        """
    )

    params = {
        "match_datetime": args.match_datetime,
        "best_of": args.best_of,
        "match_format": args.match_format,
        "team_x": args.team_x_hltv_id,
        "team_y": args.team_y_hltv_id,
    }

    def _run(conn: Any) -> pd.DataFrame:
        df = pd.read_sql(sql, conn, params=params)
        if df.empty:
            raise ValueError(
                "No rows returned from f_map_prediction_scoring_features. Check request inputs and SQL objects."
            )
        # Validation runs inside the open-connection block for locality, but is connection-independent.
        validate_dataframe_against_schema(df, schema=scoring_schema, context="Fetched scoring SQL frame")
        return df

    def _on_retry(attempt: int, max_attempts: int, exc: Exception) -> None:
        LOGGER.warning("Feature fetch failed (%s/%s): %s", attempt, max_attempts, exc)

    def _exhausted(max_attempts: int, connect_timeout_seconds: int, statement_timeout_ms: int) -> DatabaseAccessError:
        return DatabaseAccessError(
            "Failed to fetch scoring features after "
            f"{max_attempts} attempts (connect_timeout={connect_timeout_seconds}s, "
            f"statement_timeout={statement_timeout_ms}ms)."
        )

    return _execute_with_db_retry(
        policy,
        args.db_url,
        policy.connect_timeout_seconds,
        policy.statement_timeout_ms,
        _run,
        retryable_exceptions=(SQLAlchemyError, TimeoutError, OSError, ValueError),
        on_retry=_on_retry,
        exhausted_error=_exhausted,
    )


def fetch_ordered_scoring_features(args: argparse.Namespace, scoring_schema: Sequence[ColumnSchema]) -> pd.DataFrame:
    if text is None or create_engine is None or pd is None:
        raise ValueError("Missing runtime dependencies for feature fetch.")

    policy = resolve_db_retry_policy(args)
    starting_team_hltv_id = _resolve_starting_team_hltv_id(
        {
            "starting_team": args.starting_team,
            "team_x_hltv_id": args.team_x_hltv_id,
            "team_y_hltv_id": args.team_y_hltv_id,
        }
    )

    sql = text(
        """
        SELECT *
        FROM hltv_ml.f_map_prediction_ordered_scoring_features(
          p_match_datetime => :match_datetime,
          p_best_of => :best_of,
          p_match_format => :match_format,
          p_team_x_hltv_id => :team_x,
          p_team_y_hltv_id => :team_y,
          p_starting_team_hltv_id => :starting_team_hltv_id
        )
        ORDER BY order_slot, candidate_map
        """
    )

    params = {
        "match_datetime": args.match_datetime,
        "best_of": args.best_of,
        "match_format": args.match_format,
        "team_x": args.team_x_hltv_id,
        "team_y": args.team_y_hltv_id,
        "starting_team_hltv_id": starting_team_hltv_id,
    }

    def _run(conn: Any) -> pd.DataFrame:
        df = pd.read_sql(sql, conn, params=params)
        if df.empty:
            raise ValueError(
                "No rows returned from f_map_prediction_ordered_scoring_features. "
                "Check request inputs and SQL objects."
            )
        validate_dataframe_against_schema(df, schema=scoring_schema, context="Fetched ordered scoring SQL frame")
        return df

    def _on_retry(attempt: int, max_attempts: int, exc: Exception) -> None:
        LOGGER.warning("Ordered feature fetch failed (%s/%s): %s", attempt, max_attempts, exc)

    def _exhausted(max_attempts: int, connect_timeout_seconds: int, statement_timeout_ms: int) -> DatabaseAccessError:
        return DatabaseAccessError(
            "Failed to fetch ordered scoring features after "
            f"{max_attempts} attempts (connect_timeout={connect_timeout_seconds}s, "
            f"statement_timeout={statement_timeout_ms}ms)."
        )

    return _execute_with_db_retry(
        policy,
        args.db_url,
        policy.connect_timeout_seconds,
        policy.statement_timeout_ms,
        _run,
        retryable_exceptions=(SQLAlchemyError, TimeoutError, OSError, ValueError),
        on_retry=_on_retry,
        exhausted_error=_exhausted,
    )


def fetch_v2_scoring_features(
    args: argparse.Namespace,
    *,
    scoring_schema: Sequence[ColumnSchema],
    target: str,
) -> pd.DataFrame:
    if text is None or create_engine is None or pd is None:
        raise ValueError("Missing runtime dependencies for feature fetch.")

    policy = resolve_db_retry_policy(args)
    if target == TEAM_PICK_UNORDERED_V2_TARGET:
        sql_text = """
            SELECT *
            FROM hltv_ml.f_team_pick_unordered_v2_scoring_features(
              p_match_datetime => :match_datetime,
              p_best_of => :best_of,
              p_match_format => :match_format,
              p_team_x_hltv_id => :team_x,
              p_team_y_hltv_id => :team_y
            )
            ORDER BY team_role, candidate_map
            """
        starting_team_hltv_id = None
    elif target == TEAM_PICK_ORDERED_V2_TARGET:
        sql_text = """
            SELECT *
            FROM hltv_ml.f_team_pick_ordered_v2_scoring_features(
              p_match_datetime => :match_datetime,
              p_best_of => :best_of,
              p_match_format => :match_format,
              p_team_x_hltv_id => :team_x,
              p_team_y_hltv_id => :team_y,
              p_starting_team_hltv_id => :starting_team_hltv_id
            )
            ORDER BY team_role, candidate_map
            """
        starting_team_hltv_id = _resolve_starting_team_hltv_id(
            {
                "starting_team": getattr(args, "starting_team", None),
                "team_x_hltv_id": args.team_x_hltv_id,
                "team_y_hltv_id": args.team_y_hltv_id,
            }
        )
    elif target == LEFTOVER_V2_TARGET:
        sql_text = """
            SELECT *
            FROM hltv_ml.f_leftover_v2_scoring_features(
              p_match_datetime => :match_datetime,
              p_best_of => :best_of,
              p_match_format => :match_format,
              p_team_x_hltv_id => :team_x,
              p_team_y_hltv_id => :team_y
            )
            ORDER BY candidate_map
            """
        starting_team_hltv_id = None
    else:
        raise ValueError(f"Unsupported v2 target '{target}'.")

    params = {
        "match_datetime": args.match_datetime,
        "best_of": args.best_of,
        "match_format": args.match_format,
        "team_x": args.team_x_hltv_id,
        "team_y": args.team_y_hltv_id,
    }
    if starting_team_hltv_id is not None:
        params["starting_team_hltv_id"] = starting_team_hltv_id

    def _run(conn: Any) -> pd.DataFrame:
        df = pd.read_sql(text(sql_text), conn, params=params)
        if df.empty:
            raise ValueError(f"No rows returned from {target} scoring SQL function. Check request inputs and SQL objects.")
        validate_dataframe_against_schema(df, schema=scoring_schema, context=f"Fetched {target} scoring SQL frame")
        return df

    def _on_retry(attempt: int, max_attempts: int, exc: Exception) -> None:
        LOGGER.warning("V2 feature fetch failed for %s (%s/%s): %s", target, attempt, max_attempts, exc)

    def _exhausted(max_attempts: int, connect_timeout_seconds: int, statement_timeout_ms: int) -> DatabaseAccessError:
        return DatabaseAccessError(
            f"Failed to fetch {target} scoring features after "
            f"{max_attempts} attempts (connect_timeout={connect_timeout_seconds}s, "
            f"statement_timeout={statement_timeout_ms}ms)."
        )

    return _execute_with_db_retry(
        policy,
        args.db_url,
        policy.connect_timeout_seconds,
        policy.statement_timeout_ms,
        _run,
        retryable_exceptions=(SQLAlchemyError, TimeoutError, OSError, ValueError),
        on_retry=_on_retry,
        exhausted_error=_exhausted,
    )


def check_database_connectivity(db_url: str, retry_policy: DBRetryPolicy) -> None:
    if text is None or create_engine is None:
        raise DatabaseAccessError("SQLAlchemy is not available for DB readiness checks.")
    if not db_url:
        raise DatabaseAccessError(
            "DB URL is required for readiness checks. Configure MAP_MODEL_INFER_DB_URL or a configured secret provider."
        )

    def _run(conn: Any) -> None:
        conn.execute(text("SELECT 1"))
        return None

    def _on_retry(attempt: int, max_attempts: int, exc: Exception) -> None:
        LOGGER.warning("DB readiness probe failed (%s/%s): %s", attempt, max_attempts, exc)

    def _exhausted(max_attempts: int, connect_timeout_seconds: int, statement_timeout_ms: int) -> DatabaseAccessError:
        return DatabaseAccessError(
            "Database readiness check failed after "
            f"{max_attempts} attempts (connect_timeout={connect_timeout_seconds}s, "
            f"statement_timeout={statement_timeout_ms}ms)."
        )

    _execute_with_db_retry(
        retry_policy,
        db_url,
        retry_policy.connect_timeout_seconds,
        retry_policy.statement_timeout_ms,
        _run,
        retryable_exceptions=(SQLAlchemyError, TimeoutError, OSError),
        on_retry=_on_retry,
        exhausted_error=_exhausted,
    )


def resolve_ordered_model_paths_for_source(args: argparse.Namespace | None) -> Dict[str, Path]:
    if args is None:
        return {}

    source = resolve_model_source(args)
    model_paths: Dict[str, Path] = {}
    if source == "artifacts":
        model_paths[ORDERED_TARGET] = resolve_ordered_model_path(args)
    elif bool(getattr(args, "registry_fallback_to_artifacts", False)):
        try:
            model_paths[ORDERED_TARGET] = resolve_ordered_model_path(args)
        except FileNotFoundError as exc:
            LOGGER.info("Ordered artifact fallback path unavailable: %s", exc)
    return model_paths


def resolve_v2_model_path(args: argparse.Namespace, target: str) -> Path:
    override_attrs = {
        TEAM_PICK_UNORDERED_V2_TARGET: "team_pick_unordered_v2_model",
        TEAM_PICK_ORDERED_V2_TARGET: "team_pick_ordered_v2_model",
        LEFTOVER_V2_TARGET: "leftover_v2_model",
    }
    try:
        override_attr = override_attrs[target]
    except KeyError as exc:
        raise ValueError(f"Unsupported v2 target '{target}'.") from exc
    override = getattr(args, override_attr, None)
    if override:
        path = Path(override)
        if not path.exists():
            raise FileNotFoundError(f"Missing {target} model file: {path}")
        return path

    checked: list[Path] = []
    for artifacts_dir in _candidate_artifacts_dirs(args):
        path = artifacts_dir / f"map_model_{target}_best.joblib"
        checked.append(path)
        if path.exists():
            return path
    raise FileNotFoundError(
        f"Missing {target} model file. Checked: {[str(path) for path in checked]}"
    )


def resolve_report_path(args: argparse.Namespace, target: str | None = None) -> Path:
    report_override = getattr(args, "report_path", None)
    if report_override:
        path = Path(report_override)
        if not path.exists():
            raise FileNotFoundError(f"Missing training report: {path}")
        return path

    candidate_paths = [artifacts_dir / "training_report.json" for artifacts_dir in _candidate_artifacts_dirs(args)]
    existing_paths = [path for path in candidate_paths if path.exists()]
    if target is not None:
        for path in existing_paths:
            if _report_contains_target(path, target):
                return path
    if existing_paths:
        return existing_paths[0]
    raise FileNotFoundError(f"Missing training report. Checked: {[str(path) for path in candidate_paths]}")


def check_registry_readiness(args: argparse.Namespace) -> Dict[str, Any]:
    targets = resolve_registry_targets_for_mode(args)
    refs = resolve_model_references(
        mlflow_config_path=str(getattr(args, "mlflow_config", DEFAULT_MLFLOW_CONFIG_PATH)),
        stage=str(getattr(args, "registry_stage", "Production")),
        version_pins=resolve_registry_version_pins(args),
        alias_pins=resolve_registry_alias_pins(args),
        targets=targets,
    )
    return {
        target: {
            "registered_model_name": ref.registered_model_name,
            "resolved_version": ref.resolved_version,
            "current_stage": ref.current_stage,
            "model_uri": ref.model_uri,
        }
        for target, ref in refs.items()
    }


def _download_registry_training_report(args: argparse.Namespace, target: str, reason: str) -> Dict[str, Any]:
    try:
        refs = resolve_model_references(
            mlflow_config_path=str(getattr(args, "mlflow_config", DEFAULT_MLFLOW_CONFIG_PATH)),
            stage=str(getattr(args, "registry_stage", "Production")),
            version_pins=resolve_registry_version_pins(args),
            alias_pins=resolve_registry_alias_pins(args),
            targets=(target,),
        )
    except RegistryLoadError as exc:
        raise RegistryLoadError(
            f"Could not load training report for registry-backed target '{target}': {reason}. "
            "Registry reference resolution also failed, so the report could not be fetched from the model run."
        ) from exc

    ref = refs.get(target)
    run_id = str(getattr(ref, "run_id", "") if ref is not None else "").strip()
    model_uri = str(getattr(ref, "model_uri", "") if ref is not None else "").strip()
    if not run_id:
        raise RegistryLoadError(
            f"Could not load training report for registry-backed target '{target}' at {model_uri or 'unknown model URI'}: "
            "resolved registry reference has no run_id."
        )

    artifact_path = "reports/training_report.json"
    try:
        import mlflow

        client = mlflow.tracking.MlflowClient()
        with tempfile.TemporaryDirectory(prefix="map-model-registry-report-") as tmp_dir:
            downloaded = Path(client.download_artifacts(run_id, artifact_path, tmp_dir))
            report = load_json(downloaded)
    except Exception as exc:
        raise RegistryLoadError(
            f"Could not load training report for registry-backed target '{target}' at {model_uri}: "
            f"MLflow run '{run_id}' is missing or cannot download artifact '{artifact_path}'."
        ) from exc

    if not _report_payload_contains_target(report, target):
        raise RegistryLoadError(
            f"Downloaded registry training report for target '{target}' from {model_uri} run '{run_id}' "
            "does not contain the requested target metadata."
        )
    return report


def load_inference_report(args: argparse.Namespace, target: str | None = None) -> Dict[str, Any]:
    report_override = getattr(args, "report_path", None)
    try:
        report_path = resolve_report_path(args, target=target)
        report = load_json(report_path)
    except FileNotFoundError as exc:
        if (
            target in V2_TARGET_NAMES
            and not report_override
            and resolve_model_source(args) == "registry"
        ):
            return _download_registry_training_report(args, str(target), str(exc))
        raise

    if (
        target in V2_TARGET_NAMES
        and not report_override
        and resolve_model_source(args) == "registry"
        and not _report_payload_contains_target(report, str(target))
    ):
        return _download_registry_training_report(
            args,
            str(target),
            "local training report does not contain the requested v2 target metadata",
        )
    return report


def load_models_from_registry_with_contract_validation(
    *,
    report: Dict[str, Any],
    args: argparse.Namespace,
    targets: Sequence[str] = TARGETS,
) -> Dict[str, Any]:
    _require_runtime_dependencies()
    models, refs = load_models_from_registry(
        mlflow_config_path=str(getattr(args, "mlflow_config", DEFAULT_MLFLOW_CONFIG_PATH)),
        stage=str(getattr(args, "registry_stage", "Production")),
        version_pins=resolve_registry_version_pins(args),
        alias_pins=resolve_registry_alias_pins(args),
        targets=targets,
    )
    expected_feature_contract_hash = str(report.get("feature_contract", {}).get("feature_contract_hash", "")).strip()

    validated_models: Dict[str, Any] = {}
    for target in targets:
        if target not in refs:
            raise RegistryLoadError(f"Registry references do not contain target '{target}'.")
        if target not in models:
            raise RegistryLoadError(f"Registry models do not contain target '{target}'.")
        _, expected_preprocessing_hash = _expected_preprocessing_contract(report, target)
        expected_profile = expected_feature_profile(report, target)
        ref = refs[target]
        _validate_registry_model_contract_tags(
            target=target,
            model_uri=ref.model_uri,
            tags=ref.tags,
            expected_preprocessing_hash=expected_preprocessing_hash,
            expected_feature_contract_hash=expected_feature_contract_hash,
            expected_feature_profile_hash=(
                str(expected_profile.get("feature_profile_hash", "")).strip() if expected_profile is not None else ""
            ),
            expected_feature_profile_base=(
                str(expected_profile.get("base_profile", "")).strip() if expected_profile is not None else ""
            ),
        )
        validated_models[target] = models[target]
    return validated_models


def load_models_for_inference(
    *,
    report: Dict[str, Any],
    model_paths: Dict[str, Path],
    args: argparse.Namespace | None = None,
    targets: Sequence[str] = TARGETS,
) -> Dict[str, Any]:
    source = resolve_model_source(args) if args is not None else "artifacts"
    if source == "artifacts":
        return load_models_with_contract_validation(report, model_paths, targets=targets)

    try:
        return load_models_from_registry_with_contract_validation(report=report, args=args, targets=targets)
    except (RegistryLoadError, FileNotFoundError, ValueError) as exc:
        fallback_enabled = bool(getattr(args, "registry_fallback_to_artifacts", False))
        if not fallback_enabled:
            raise
        if not model_paths:
            raise ValueError(
                "Registry loading failed and local artifact fallback is unavailable. "
                "Provide artifact paths or disable fallback."
            ) from exc
        LOGGER.warning(
            "Registry model loading failed (%s). Falling back to local artifact models.",
            exc,
        )
        return load_models_with_contract_validation(report, model_paths, targets=targets)


def check_ordered_artifact_consistency(
    *,
    report: Dict[str, Any],
    args: argparse.Namespace | None = None,
    model_paths: Dict[str, Path] | None = None,
) -> Dict[str, Any]:
    resolved_paths = dict(model_paths or {})
    if not resolved_paths and args is not None:
        resolved_paths = resolve_ordered_model_paths_for_source(args)

    models = load_models_for_inference(
        report=report,
        model_paths=resolved_paths,
        args=args,
        targets=(ORDERED_TARGET,),
    )
    ordered_model = models.get(ORDERED_TARGET)
    if ordered_model is None:
        raise PredictionContractError(
            "ordered_model_missing",
            "Loaded inference models do not include ordered_matrix target.",
            field=ORDERED_TARGET,
        )
    return validate_ordered_model_active_map_alignment(
        report=report,
        ordered_model=ordered_model,
        target=ORDERED_TARGET,
    )


def build_model_matrix(
    df: pd.DataFrame,
    feature_columns: Sequence[str],
    scoring_schema: Sequence[ColumnSchema],
    allowed_non_feature_columns: Sequence[str],
    target: str,
) -> pd.DataFrame:
    # A scoring frame may be wider than the model's feature contract. Columns outside the
    # contract never reach the model (the matrix below selects the contract columns), so
    # the strict contract check runs on the contract columns the frame carries.
    contract_columns = set(feature_columns) | set(allowed_non_feature_columns)
    validate_required_feature_columns(
        actual_columns=[col for col in df.columns.tolist() if col in contract_columns],
        required_columns=list(feature_columns),
        allowed_non_feature_columns=allowed_non_feature_columns,
        context=f"{target} inference feature contract",
    )

    schema_by_name = {c.name: c for c in scoring_schema}
    missing_schema = [col for col in feature_columns if col not in schema_by_name]
    if missing_schema:
        raise ValueError(
            f"{target} feature contract references columns absent from scoring SQL schema: {missing_schema}"
        )

    feature_schema = [schema_by_name[col] for col in feature_columns]
    feature_df = df.loc[:, list(feature_columns)]
    validate_dataframe_against_schema(
        feature_df,
        schema=feature_schema,
        context=f"{target} feature dtype contract",
    )
    return feature_df


def _emit_missing_feature_metrics(target: str, matrix: pd.DataFrame) -> None:
    try:
        missing_cells = int(matrix.isna().sum().sum())
        observed_cells = int(matrix.shape[0] * matrix.shape[1])
        monitoring.record_missing_features(
            target=target,
            missing_cells=missing_cells,
            observed_cells=observed_cells,
        )
    except Exception as exc:  # pragma: no cover - monitoring must not break inference
        LOGGER.warning("Unable to emit missing-feature metrics for target '%s': %s", target, exc)


def predict_team_pick_v2(
    df: pd.DataFrame,
    report: Dict[str, Any],
    model_paths: Dict[str, Path],
    scoring_schema: Sequence[ColumnSchema],
    *,
    target: str,
    args: argparse.Namespace | None = None,
) -> pd.DataFrame:
    df = filter_scoring_frame_by_active_maps(df, report=report, target=target)

    models = load_models_for_inference(
        report=report,
        model_paths=model_paths,
        args=args,
        targets=(target,),
    )
    model = models[target]
    feature_columns = expected_feature_columns(report, target)
    allowed_non_feature_columns = resolve_allowed_non_feature_columns(report, scoring_schema)
    X = build_model_matrix(
        df=df,
        feature_columns=feature_columns,
        scoring_schema=scoring_schema,
        allowed_non_feature_columns=allowed_non_feature_columns,
        target=target,
    )
    _emit_missing_feature_metrics(target, X)

    probabilities_raw = model.predict_proba(X)[:, 1]
    if target == TEAM_PICK_ORDERED_V2_TARGET:
        if "team_role" not in df.columns:
            raise ValueError("Ordered team-pick v2 scoring frame must include team_role.")
        probabilities = normalize_probability_within_groups(probabilities_raw, df["team_role"].astype(str).tolist())
    else:
        probabilities = np.clip(np.asarray(probabilities_raw, dtype=float), a_min=0.0, a_max=1.0)

    out = pd.DataFrame(
        {
            "team_role": df["team_role"].astype(str),
            "candidate_map": df["candidate_map"].astype(str),
            "probability": probabilities,
            "probability_raw": probabilities_raw,
        }
    )
    out["probability"] = out["probability"].clip(lower=0.0, upper=1.0)
    _assign_deterministic_rank_within_groups(out, "probability", "rank", "team_role")
    return out.sort_values(["team_role", "rank", "candidate_map"], ascending=[True, True, True], kind="mergesort").reset_index(
        drop=True
    )


def predict_leftover_v2(
    df: pd.DataFrame,
    report: Dict[str, Any],
    model_paths: Dict[str, Path],
    scoring_schema: Sequence[ColumnSchema],
    *,
    args: argparse.Namespace | None = None,
) -> pd.DataFrame:
    df = filter_scoring_frame_by_active_maps(df, report=report, target=LEFTOVER_V2_TARGET)

    models = load_models_for_inference(
        report=report,
        model_paths=model_paths,
        args=args,
        targets=(LEFTOVER_V2_TARGET,),
    )
    model = models[LEFTOVER_V2_TARGET]
    feature_columns = expected_feature_columns(report, LEFTOVER_V2_TARGET)
    allowed_non_feature_columns = resolve_allowed_non_feature_columns(report, scoring_schema)
    X = build_model_matrix(
        df=df,
        feature_columns=feature_columns,
        scoring_schema=scoring_schema,
        allowed_non_feature_columns=allowed_non_feature_columns,
        target=LEFTOVER_V2_TARGET,
    )
    _emit_missing_feature_metrics(LEFTOVER_V2_TARGET, X)

    probabilities_raw = model.predict_proba(X)[:, 1]
    probabilities = normalize_decider_probability(probabilities_raw)
    out = pd.DataFrame(
        {
            "candidate_map": df["candidate_map"].astype(str),
            "probability": probabilities,
            "probability_raw": probabilities_raw,
        }
    )
    out["probability"] = out["probability"].clip(lower=0.0, upper=1.0)
    _assign_deterministic_rank(out, "probability", "rank")
    return out.sort_values(["rank", "candidate_map"], ascending=[True, True], kind="mergesort").reset_index(drop=True)


def run_team_pick_unordered_v2_prediction(args: argparse.Namespace) -> tuple[Dict[str, Any], pd.DataFrame, Dict[str, Any]]:
    request_payload = validate_team_pick_unordered_v2_args(args)
    if int(request_payload["best_of"]) == 1:
        prediction_df = pd.DataFrame(columns=["team_role", "candidate_map", "probability", "rank"])
        response_payload = build_team_pick_not_applicable_response_payload(request_payload)
        validate_team_pick_response_payload(
            response_payload,
            require_starting_team=False,
            require_probability_sums=False,
        )
        return request_payload, prediction_df, response_payload

    _require_runtime_dependencies()

    scoring_schema = resolve_v2_scoring_schema(args, TEAM_PICK_UNORDERED_V2_TARGET)
    source = resolve_model_source(args)
    model_paths: Dict[str, Path] = {}
    if source == "artifacts":
        model_paths[TEAM_PICK_UNORDERED_V2_TARGET] = resolve_v2_model_path(args, TEAM_PICK_UNORDERED_V2_TARGET)
    elif bool(getattr(args, "registry_fallback_to_artifacts", False)):
        try:
            model_paths[TEAM_PICK_UNORDERED_V2_TARGET] = resolve_v2_model_path(args, TEAM_PICK_UNORDERED_V2_TARGET)
        except FileNotFoundError as exc:
            LOGGER.info("V2 artifact fallback path unavailable for %s: %s", TEAM_PICK_UNORDERED_V2_TARGET, exc)

    report = load_inference_report(args, target=TEAM_PICK_UNORDERED_V2_TARGET)
    feature_df = fetch_v2_scoring_features(args, scoring_schema=scoring_schema, target=TEAM_PICK_UNORDERED_V2_TARGET)
    prediction_df = predict_team_pick_v2(
        feature_df,
        report,
        model_paths,
        scoring_schema,
        target=TEAM_PICK_UNORDERED_V2_TARGET,
        args=args,
    )
    response_payload = build_team_pick_response_payload(request_payload, prediction_df, include_probability_sums=False)
    validate_team_pick_response_payload(
        response_payload,
        require_starting_team=False,
        require_probability_sums=False,
    )
    return request_payload, prediction_df, response_payload


def run_team_pick_ordered_v2_prediction(args: argparse.Namespace) -> tuple[Dict[str, Any], pd.DataFrame, Dict[str, Any]]:
    request_payload = validate_team_pick_ordered_v2_args(args)
    if int(request_payload["best_of"]) == 1:
        prediction_df = pd.DataFrame(columns=["team_role", "candidate_map", "probability", "rank"])
        response_payload = build_team_pick_not_applicable_response_payload(request_payload)
        validate_team_pick_response_payload(
            response_payload,
            require_starting_team=True,
            require_probability_sums=True,
        )
        return request_payload, prediction_df, response_payload

    _require_runtime_dependencies()

    scoring_schema = resolve_v2_scoring_schema(args, TEAM_PICK_ORDERED_V2_TARGET)
    source = resolve_model_source(args)
    model_paths: Dict[str, Path] = {}
    if source == "artifacts":
        model_paths[TEAM_PICK_ORDERED_V2_TARGET] = resolve_v2_model_path(args, TEAM_PICK_ORDERED_V2_TARGET)
    elif bool(getattr(args, "registry_fallback_to_artifacts", False)):
        try:
            model_paths[TEAM_PICK_ORDERED_V2_TARGET] = resolve_v2_model_path(args, TEAM_PICK_ORDERED_V2_TARGET)
        except FileNotFoundError as exc:
            LOGGER.info("V2 artifact fallback path unavailable for %s: %s", TEAM_PICK_ORDERED_V2_TARGET, exc)

    report = load_inference_report(args, target=TEAM_PICK_ORDERED_V2_TARGET)
    feature_df = fetch_v2_scoring_features(args, scoring_schema=scoring_schema, target=TEAM_PICK_ORDERED_V2_TARGET)
    prediction_df = predict_team_pick_v2(
        feature_df,
        report,
        model_paths,
        scoring_schema,
        target=TEAM_PICK_ORDERED_V2_TARGET,
        args=args,
    )
    response_payload = build_team_pick_response_payload(request_payload, prediction_df, include_probability_sums=True)
    validate_team_pick_response_payload(
        response_payload,
        require_starting_team=True,
        require_probability_sums=True,
    )
    return request_payload, prediction_df, response_payload


def run_leftover_v2_prediction(args: argparse.Namespace) -> tuple[Dict[str, Any], pd.DataFrame, Dict[str, Any]]:
    request_payload = validate_leftover_v2_args(args)
    _require_runtime_dependencies()

    scoring_schema = resolve_v2_scoring_schema(args, LEFTOVER_V2_TARGET)
    source = resolve_model_source(args)
    model_paths: Dict[str, Path] = {}
    if source == "artifacts":
        model_paths[LEFTOVER_V2_TARGET] = resolve_v2_model_path(args, LEFTOVER_V2_TARGET)
    elif bool(getattr(args, "registry_fallback_to_artifacts", False)):
        try:
            model_paths[LEFTOVER_V2_TARGET] = resolve_v2_model_path(args, LEFTOVER_V2_TARGET)
        except FileNotFoundError as exc:
            LOGGER.info("V2 artifact fallback path unavailable for %s: %s", LEFTOVER_V2_TARGET, exc)

    report = load_inference_report(args, target=LEFTOVER_V2_TARGET)
    feature_df = fetch_v2_scoring_features(args, scoring_schema=scoring_schema, target=LEFTOVER_V2_TARGET)
    prediction_df = predict_leftover_v2(
        feature_df,
        report,
        model_paths,
        scoring_schema,
        args=args,
    )
    response_payload = build_leftover_v2_response_payload(request_payload, prediction_df)
    validate_leftover_v2_response_payload(response_payload)
    return request_payload, prediction_df, response_payload


def run_prediction(args: argparse.Namespace) -> tuple[Dict[str, Any], pd.DataFrame, Dict[str, Any]]:
    mode = resolve_inference_mode(args)
    LOGGER.info("Running prediction: mode=%s", mode)
    ensure_inference_mode_not_retired(mode)
    # NOTE: only the three live v2 inference modes can reach this point --
    # "legacy" and "ordered" are rejected above by ensure_inference_mode_not_retired,
    # and resolve_inference_mode() guarantees mode is one of INFERENCE_MODES.
    if mode == TEAM_PICK_UNORDERED_V2_TARGET:
        return run_team_pick_unordered_v2_prediction(args)
    if mode == TEAM_PICK_ORDERED_V2_TARGET:
        return run_team_pick_ordered_v2_prediction(args)
    if mode == LEFTOVER_V2_TARGET:
        return run_leftover_v2_prediction(args)
    raise AssertionError(f"Unreachable inference mode after retired-mode rejection: {mode!r}")


if __name__ == "__main__":
    main()
