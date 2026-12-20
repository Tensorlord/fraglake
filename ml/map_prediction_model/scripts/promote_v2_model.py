#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from env_bootstrap import load_project_env
from registry_loader import (
    RegistryTransitionError,
    V2_TARGETS,
    promote_v2_model,
    rollback_v2_model,
    v2_gate_summary_from_release_bundle,
)

DEFAULT_MLFLOW_CONFIG_PATH = str(PROJECT_DIR / "config" / "mlflow.yaml")
load_project_env()
DEFAULT_PRODUCTION_ALIAS = os.getenv("MAP_MODEL_REGISTRY_PRODUCTION_ALIAS", "production")


def _load_json(path: str) -> Dict[str, Any]:
    payload_path = Path(path)
    with payload_path.open("r", encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object in {payload_path}.")
    return payload


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Manually promote or roll back v2 map-prediction MLflow registry models."
    )
    parser.add_argument(
        "--mlflow-config",
        default=os.getenv("MAP_MODEL_MLFLOW_CONFIG_PATH", DEFAULT_MLFLOW_CONFIG_PATH),
        help=f"Path to MLflow config file (default: {DEFAULT_MLFLOW_CONFIG_PATH})",
    )
    parser.add_argument("--actor", default=os.getenv("MAP_MODEL_REGISTRY_ACTOR", "unknown"))
    parser.add_argument(
        "--production-stage",
        default="Production",
        help="Registry stage used by production inference (default: Production).",
    )
    parser.add_argument(
        "--production-alias",
        default=DEFAULT_PRODUCTION_ALIAS,
        help="Optional registry alias to move with production stage (default: production).",
    )
    parser.add_argument("--dry-run", action="store_true", help="Do not mutate registry; print planned actions.")

    subparsers = parser.add_subparsers(dest="command", required=True)
    promote = subparsers.add_parser("promote", help="Promote one v2 candidate after manual approval.")
    promote.add_argument("--target", required=True, choices=list(V2_TARGETS))
    promote.add_argument("--candidate-version", required=True)
    promote.add_argument("--previous-version", required=True)
    promote.add_argument(
        "--release-bundle",
        required=True,
        help="Path to reports/v2_release_bundles/<target>/report_bundle.json.",
    )
    promote.add_argument("--approver-note", required=True)
    promote.add_argument(
        "--candidate-stage",
        default="Staging",
        help="Expected source stage for the candidate version (default: Staging).",
    )

    rollback = subparsers.add_parser("rollback", help="Restore a prior v2 registry version.")
    rollback.add_argument("--target", required=True, choices=list(V2_TARGETS))
    rollback.add_argument("--current-version", required=True)
    rollback.add_argument("--restore-version", required=True)
    rollback.add_argument("--approver-note", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    actions: List[Dict[str, object]]
    try:
        if args.command == "promote":
            release_bundle = _load_json(args.release_bundle)
            gate_summary = v2_gate_summary_from_release_bundle(release_bundle)
            actions = promote_v2_model(
                mlflow_config_path=args.mlflow_config,
                target=args.target,
                candidate_version=args.candidate_version,
                previous_version=args.previous_version,
                gate_summary=gate_summary,
                approver_note=args.approver_note,
                actor=args.actor,
                candidate_stage=args.candidate_stage,
                production_stage=args.production_stage,
                production_alias=args.production_alias,
                dry_run=args.dry_run,
            )
        else:
            actions = rollback_v2_model(
                mlflow_config_path=args.mlflow_config,
                target=args.target,
                current_version=args.current_version,
                restore_version=args.restore_version,
                approver_note=args.approver_note,
                actor=args.actor,
                production_stage=args.production_stage,
                production_alias=args.production_alias,
                dry_run=args.dry_run,
            )
    except (RegistryTransitionError, ValueError, RuntimeError) as exc:
        print(
            json.dumps(
                {
                    "error": {
                        "code": f"v2_{args.command}_failed",
                        "message": str(exc),
                    }
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        raise SystemExit(2) from exc

    print(
        json.dumps(
            {
                "status": "ok",
                "action": args.command,
                "actions": actions,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
