"""CLI entrypoint for predict_match_maps: argument parsing, human-readable
summary printing, output writing, and main().

Extracted from predict_match_maps.py as part of R7: pure code
motion. main() calls back into predict_match_maps.py's run_prediction via a
lazy, qualified ``import predict_match_maps as pmm; pmm.run_prediction(args)``
inside the function body -- this avoids a module-level circular import
(predict_match_maps.py imports this module to re-export main/parse_args)
while still calling the exact same function object, and is always safe
regardless of monkeypatching because it is a qualified module-attribute
access, not an unqualified free-variable reference.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict

from env_bootstrap import load_project_env
from security_secrets import DEFAULT_INFERENCE_DB_ROLE

from db_client import DatabaseAccessError
from schemas import (
    DEFAULT_DB_CONNECT_TIMEOUT_SECONDS,
    DEFAULT_DB_MAX_ATTEMPTS,
    DEFAULT_DB_RETRY_BACKOFF_SECONDS,
    DEFAULT_DB_STATEMENT_TIMEOUT_MS,
    DEFAULT_MLFLOW_CONFIG_PATH,
    DEFAULT_SCORING_SQL_PATH,
    INFERENCE_MODES,
    LEFTOVER_V2_TARGET,
    TEAM_PICK_UNORDERED_V2_TARGET,
    TEAM_PICK_V2_TARGETS,
    PredictionContractError,
    resolve_inference_mode,
)

if TYPE_CHECKING:
    import pandas as pd

LOGGER = logging.getLogger(__name__)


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


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Predict map probabilities for one match")
    parser.add_argument(
        "--db-url",
        default=os.getenv("MAP_MODEL_INFER_DB_URL"),
        help="SQLAlchemy DB URL; defaults to MAP_MODEL_INFER_DB_URL.",
    )
    parser.add_argument(
        "--db-expected-role",
        default=os.getenv("MAP_MODEL_INFER_DB_ROLE", DEFAULT_INFERENCE_DB_ROLE),
        help=(
            "Expected least-privilege DB role username for inference. "
            f"Defaults to MAP_MODEL_INFER_DB_ROLE or '{DEFAULT_INFERENCE_DB_ROLE}'."
        ),
    )
    parser.add_argument(
        "--allow-legacy-db-env",
        action="store_true",
        default=_env_bool("MAP_MODEL_ALLOW_LEGACY_DB_ENV", False),
        help="Allow temporary MAP_MODEL_DATABASE_URL/DATABASE_URL fallback during rollback or emergency recovery.",
    )
    parser.add_argument(
        "--no-legacy-db-env",
        action="store_false",
        dest="allow_legacy_db_env",
        help="Disable MAP_MODEL_DATABASE_URL/DATABASE_URL fallback (strict mode, default).",
    )
    parser.add_argument(
        "--inference-mode",
        choices=list(INFERENCE_MODES),
        default=os.getenv("MAP_MODEL_INFERENCE_MODE", TEAM_PICK_UNORDERED_V2_TARGET),
        help="Inference contract mode: a v2 target name (default: team_pick_unordered_v2). Retired legacy/ordered modes remain selectable but are rejected.",
    )
    parser.add_argument("--match-datetime", default=None, help="Match datetime, e.g. '2026-03-01 18:00:00'")
    parser.add_argument("--best-of", default=None, help="Series format")
    parser.add_argument("--match-format", default=None, help="Match format, e.g. Online or LAN")
    parser.add_argument("--team-x-hltv-id", default=None, help="Team X HLTV id")
    parser.add_argument("--team-y-hltv-id", default=None, help="Team Y HLTV id")
    parser.add_argument(
        "--starting-team",
        default=os.getenv("MAP_MODEL_ORDERED_STARTING_TEAM"),
        help="Ordered mode only: must be one of {team_x, team_y}.",
    )

    parser.add_argument(
        "--artifacts-dir",
        default="./artifacts",
        help="Debug/test-only directory containing generated local model artifacts and training_report.json",
    )
    parser.add_argument("--occurrence-model", default=None, help="Optional path override for occurrence model")
    parser.add_argument("--decider-model", default=None, help="Optional path override for decider model")
    parser.add_argument(
        "--ordered-model",
        default=os.getenv("MAP_MODEL_ORDERED_MATRIX_MODEL"),
        help="Optional path override for ordered_matrix model.",
    )
    parser.add_argument(
        "--team-pick-unordered-v2-model",
        default=os.getenv("MAP_MODEL_TEAM_PICK_UNORDERED_V2_MODEL"),
        help="Optional path override for team_pick_unordered_v2 model.",
    )
    parser.add_argument(
        "--team-pick-ordered-v2-model",
        default=os.getenv("MAP_MODEL_TEAM_PICK_ORDERED_V2_MODEL"),
        help="Optional path override for team_pick_ordered_v2 model.",
    )
    parser.add_argument(
        "--leftover-v2-model",
        default=os.getenv("MAP_MODEL_LEFTOVER_V2_MODEL"),
        help="Optional path override for leftover_v2 model.",
    )
    parser.add_argument(
        "--report-path",
        default=None,
        help="Optional path override for a generated training_report.json contract file",
    )
    parser.add_argument(
        "--model-source",
        choices=["registry", "artifacts"],
        default=os.getenv("MAP_MODEL_INFERENCE_MODEL_SOURCE", "registry"),
        help="Model source strategy (default: registry).",
    )
    parser.add_argument(
        "--mlflow-config",
        default=os.getenv("MAP_MODEL_MLFLOW_CONFIG_PATH", DEFAULT_MLFLOW_CONFIG_PATH),
        help=f"Path to MLflow config file (default: {DEFAULT_MLFLOW_CONFIG_PATH})",
    )
    parser.add_argument(
        "--registry-stage",
        default=os.getenv("MAP_MODEL_REGISTRY_STAGE", "Production"),
        help="Registry stage to resolve models from when model-source=registry.",
    )
    parser.add_argument(
        "--registry-version-occurrence",
        default=os.getenv("MAP_MODEL_REGISTRY_VERSION_OCCURRENCE"),
        help="Optional pinned occurrence model version from registry.",
    )
    parser.add_argument(
        "--registry-version-decider",
        default=os.getenv("MAP_MODEL_REGISTRY_VERSION_DECIDER"),
        help="Optional pinned decider model version from registry.",
    )
    parser.add_argument(
        "--registry-version-ordered-matrix",
        default=os.getenv("MAP_MODEL_REGISTRY_VERSION_ORDERED_MATRIX"),
        help="Optional pinned ordered_matrix model version from registry.",
    )
    parser.add_argument(
        "--registry-version-team-pick-unordered-v2",
        default=os.getenv("MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_UNORDERED_V2"),
        help="Optional pinned team_pick_unordered_v2 model version from registry.",
    )
    parser.add_argument(
        "--registry-version-team-pick-ordered-v2",
        default=os.getenv("MAP_MODEL_REGISTRY_VERSION_TEAM_PICK_ORDERED_V2"),
        help="Optional pinned team_pick_ordered_v2 model version from registry.",
    )
    parser.add_argument(
        "--registry-version-leftover-v2",
        default=os.getenv("MAP_MODEL_REGISTRY_VERSION_LEFTOVER_V2"),
        help="Optional pinned leftover_v2 model version from registry.",
    )
    parser.add_argument(
        "--registry-alias-occurrence",
        default=os.getenv("MAP_MODEL_REGISTRY_ALIAS_OCCURRENCE"),
        help="Optional pinned occurrence model alias from registry.",
    )
    parser.add_argument(
        "--registry-alias-decider",
        default=os.getenv("MAP_MODEL_REGISTRY_ALIAS_DECIDER"),
        help="Optional pinned decider model alias from registry.",
    )
    parser.add_argument(
        "--registry-alias-ordered-matrix",
        default=os.getenv("MAP_MODEL_REGISTRY_ALIAS_ORDERED_MATRIX"),
        help="Optional pinned ordered_matrix model alias from registry.",
    )
    parser.add_argument(
        "--registry-alias-team-pick-unordered-v2",
        default=os.getenv("MAP_MODEL_REGISTRY_ALIAS_TEAM_PICK_UNORDERED_V2"),
        help="Optional pinned team_pick_unordered_v2 model alias from registry.",
    )
    parser.add_argument(
        "--registry-alias-team-pick-ordered-v2",
        default=os.getenv("MAP_MODEL_REGISTRY_ALIAS_TEAM_PICK_ORDERED_V2"),
        help="Optional pinned team_pick_ordered_v2 model alias from registry.",
    )
    parser.add_argument(
        "--registry-alias-leftover-v2",
        default=os.getenv("MAP_MODEL_REGISTRY_ALIAS_LEFTOVER_V2"),
        help="Optional pinned leftover_v2 model alias from registry.",
    )
    parser.add_argument(
        "--registry-fallback-to-artifacts",
        action="store_true",
        default=_env_bool("MAP_MODEL_REGISTRY_FALLBACK_TO_ARTIFACTS", False),
        help="Fallback to local artifacts when registry resolution/load fails (break-glass only).",
    )
    parser.add_argument(
        "--no-registry-fallback-to-artifacts",
        action="store_false",
        dest="registry_fallback_to_artifacts",
        help="Disable local artifact fallback when registry resolution/load fails.",
    )
    parser.add_argument(
        "--scoring-sql-path",
        default=DEFAULT_SCORING_SQL_PATH,
        help=f"Path to scoring SQL function definition (default: {DEFAULT_SCORING_SQL_PATH})",
    )

    parser.add_argument(
        "--db-connect-timeout-seconds",
        type=int,
        default=_env_int("MAP_MODEL_DB_CONNECT_TIMEOUT_SECONDS", DEFAULT_DB_CONNECT_TIMEOUT_SECONDS),
        help="DB connection timeout in seconds",
    )
    parser.add_argument(
        "--db-statement-timeout-ms",
        type=int,
        default=_env_int("MAP_MODEL_DB_STATEMENT_TIMEOUT_MS", DEFAULT_DB_STATEMENT_TIMEOUT_MS),
        help="DB statement timeout in milliseconds",
    )
    parser.add_argument(
        "--db-max-attempts",
        type=int,
        default=_env_int("MAP_MODEL_DB_MAX_ATTEMPTS", DEFAULT_DB_MAX_ATTEMPTS),
        help="Maximum retry attempts for DB calls",
    )
    parser.add_argument(
        "--db-retry-backoff-seconds",
        type=float,
        default=_env_float("MAP_MODEL_DB_RETRY_BACKOFF_SECONDS", DEFAULT_DB_RETRY_BACKOFF_SECONDS),
        help="Retry backoff base in seconds (exponential)",
    )

    parser.add_argument("--output-json", default=None, help="Optional output JSON path")
    parser.add_argument("--output-csv", default=None, help="Optional output CSV path")
    return parser.parse_args()


def print_team_pick_summary(request_payload: Dict[str, Any], out_df: pd.DataFrame) -> None:
    print("Match inputs")
    print(f"  datetime: {request_payload['match_datetime']}")
    print(f"  best_of: {request_payload['best_of']}")
    if "match_format" in request_payload:
        print(f"  format: {request_payload['match_format']}")
    print(f"  team_x_hltv_id: {request_payload['team_x_hltv_id']}")
    print(f"  team_y_hltv_id: {request_payload['team_y_hltv_id']}")
    if "starting_team" in request_payload:
        print(f"  starting_team: {request_payload['starting_team']}")
    print()

    if out_df.empty:
        print("Prediction status: not_applicable")
        return

    display = out_df.copy()
    for c in ("probability", "probability_raw"):
        display[c] = display[c].map(lambda x: f"{x:.4f}")

    print(display[["team_role", "candidate_map", "probability", "rank"]].to_string(index=False))
    print()
    if "starting_team" in request_payload:
        for team_role in sorted(out_df["team_role"].astype(str).unique().tolist()):
            raw_sum = float(out_df.loc[out_df["team_role"] == team_role, "probability"].sum())
            print(f"{team_role} probability sum: {raw_sum:.6f}")


def print_leftover_v2_summary(request_payload: Dict[str, Any], out_df: pd.DataFrame) -> None:
    print("Match inputs")
    print(f"  datetime: {request_payload['match_datetime']}")
    print(f"  best_of: {request_payload['best_of']}")
    if "match_format" in request_payload:
        print(f"  format: {request_payload['match_format']}")
    print(f"  team_x_hltv_id: {request_payload['team_x_hltv_id']}")
    print(f"  team_y_hltv_id: {request_payload['team_y_hltv_id']}")
    print()

    display = out_df.copy()
    for c in ("probability", "probability_raw"):
        display[c] = display[c].map(lambda x: f"{x:.4f}")

    print(display[["candidate_map", "probability", "rank"]].to_string(index=False))
    print()
    print(f"Sum probability: {out_df['probability'].sum():.6f}")


def maybe_write_outputs(
    response_payload: Dict[str, Any],
    out_df: pd.DataFrame,
    output_json: str | None,
    output_csv: str | None,
) -> None:
    if output_json:
        path = Path(output_json)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as f:
            json.dump(response_payload, f, indent=2)

    if output_csv:
        path = Path(output_csv)
        path.parent.mkdir(parents=True, exist_ok=True)
        out_df.to_csv(path, index=False)


def main() -> None:
    # First-use path: this is the CLI entrypoint, so it must load the
    # project .env before anything below reads env -- including
    # logging.basicConfig's MAP_MODEL_LOG_LEVEL read and, critically,
    # parse_args()'s argparse defaults (e.g. MAP_MODEL_INFERENCE_MODE),
    # which are computed at call time when parse_args() runs, not at
    # module import.
    load_project_env()
    logging.basicConfig(
        level=os.getenv("MAP_MODEL_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    LOGGER.info("Starting predict_match_maps CLI run.")
    import predict_match_maps as pmm

    try:
        args = parse_args()
        mode = resolve_inference_mode(args)
        request_payload, prediction_df, response_payload = pmm.run_prediction(args)
        # NOTE: only the three live v2 inference modes can reach this point --
        # run_prediction() raises before returning for "legacy"/"ordered".
        if mode in TEAM_PICK_V2_TARGETS:
            print_team_pick_summary(request_payload, prediction_df)
        elif mode == LEFTOVER_V2_TARGET:
            print_leftover_v2_summary(request_payload, prediction_df)
        else:
            raise AssertionError(f"Unreachable inference mode after retired-mode rejection: {mode!r}")
        maybe_write_outputs(response_payload, prediction_df, args.output_json, args.output_csv)
    except PredictionContractError as exc:
        LOGGER.exception("Prediction failed with contract error: code=%s", exc.code)
        print(json.dumps({"error": exc.to_dict()}, indent=2), file=sys.stderr)
        raise SystemExit(2) from exc
    except DatabaseAccessError as exc:
        LOGGER.exception("Prediction failed due to database access error.")
        print(
            json.dumps(
                {
                    "error": {
                        "code": "database_unavailable",
                        "message": str(exc),
                    }
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        raise SystemExit(3) from exc
    LOGGER.info("Completed predict_match_maps CLI run successfully.")
