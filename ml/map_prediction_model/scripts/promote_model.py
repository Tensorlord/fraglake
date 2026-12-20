#!/usr/bin/env python3
"""DEPRECATED (2026-07-08): v1 occurrence/decider registry promotion CLI.

Decision: DEPRECATE (not delete). A compat-confirmation search across ml/,
pipeline/, .github/, docs/runbooks, Makefiles, and compose/cron configs found
no live production caller of this script -- only test coverage
(tests/test_registry_scripts.py) and audit/planning docs describing the same
weaker-gate finding this deprecation acts on. See
scripts/DEPRECATION_DECISION_PROMOTE_ROLLBACK.md for the full compat-confirmation
record.

Live model families (team_pick_unordered_v2, team_pick_ordered_v2,
leftover_v2) are served by the gated `promote_v2_model.py` path, which
requires a release-bundle gate summary and an approver note instead of this
script's free-text `--reason`. This script remains fully functional during a
deprecation window; a follow-up task should schedule its removal once that
window elapses. Do not suppress or remove the deprecation notice below to
silence it in automation -- a caller that depends on this path is a signal to
migrate to `promote_v2_model.py`, not to quiet the warning.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import warnings
from pathlib import Path
from typing import Dict, List

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from env_bootstrap import load_project_env
from registry_loader import RegistryTransitionError, promote_model

DEFAULT_MLFLOW_CONFIG_PATH = str(PROJECT_DIR / "config" / "mlflow.yaml")
load_project_env()

V1_DEPRECATION_MESSAGE = (
    "DEPRECATED: scripts/promote_model.py (v1 occurrence/decider promotion) is "
    "deprecated and scheduled for removal after a deprecation window. It only "
    "requires a free-text --reason and is not gated. Live model families are "
    "promoted via the gated scripts/promote_v2_model.py path (requires "
    "--release-bundle gate summary and --approver-note)."
)


def warn_deprecated() -> None:
    """Emit a non-fatal deprecation notice. Does not change script behavior."""
    warnings.warn(V1_DEPRECATION_MESSAGE, DeprecationWarning, stacklevel=2)
    print(V1_DEPRECATION_MESSAGE, file=sys.stderr)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Promote registry model version(s) from Staging to Production with audit tags."
    )
    parser.add_argument(
        "--mlflow-config",
        default=os.getenv("MAP_MODEL_MLFLOW_CONFIG_PATH", DEFAULT_MLFLOW_CONFIG_PATH),
        help=f"Path to MLflow config file (default: {DEFAULT_MLFLOW_CONFIG_PATH})",
    )
    parser.add_argument(
        "--target",
        choices=["occurrence", "decider", "all"],
        default="all",
        help="Target model to promote (default: all).",
    )
    parser.add_argument(
        "--version-occurrence",
        default=os.getenv("MAP_MODEL_REGISTRY_VERSION_OCCURRENCE"),
        help="Explicit occurrence version to promote. Defaults to latest in --from-stage.",
    )
    parser.add_argument(
        "--version-decider",
        default=os.getenv("MAP_MODEL_REGISTRY_VERSION_DECIDER"),
        help="Explicit decider version to promote. Defaults to latest in --from-stage.",
    )
    parser.add_argument("--from-stage", default="Staging", help="Source stage (default: Staging).")
    parser.add_argument("--to-stage", default="Production", help="Target stage (default: Production).")
    parser.add_argument("--actor", default=os.getenv("MAP_MODEL_REGISTRY_ACTOR", "unknown"))
    parser.add_argument("--reason", required=True, help="Audit reason for promotion.")
    parser.add_argument("--dry-run", action="store_true", help="Do not mutate registry; print planned actions.")
    return parser.parse_args()


def _target_order(scope: str) -> List[str]:
    if scope == "all":
        return ["occurrence", "decider"]
    return [scope]


def main() -> None:
    warn_deprecated()
    args = parse_args()
    versions: Dict[str, str | None] = {
        "occurrence": args.version_occurrence,
        "decider": args.version_decider,
    }

    all_actions: List[Dict[str, object]] = []
    try:
        for target in _target_order(args.target):
            actions = promote_model(
                mlflow_config_path=args.mlflow_config,
                target=target,
                from_stage=args.from_stage,
                to_stage=args.to_stage,
                version=versions[target],
                actor=args.actor,
                reason=args.reason,
                dry_run=args.dry_run,
            )
            all_actions.extend(actions)
    except (RegistryTransitionError, ValueError, RuntimeError) as exc:
        print(
            json.dumps(
                {
                    "error": {
                        "code": "promotion_failed",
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
                "action": "promote",
                "actions": all_actions,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
