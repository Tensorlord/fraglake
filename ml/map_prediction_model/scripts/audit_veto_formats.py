#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from env_bootstrap import load_project_env
from security_secrets import resolve_workload_db_access
from train_map1_model import (
    DEFAULT_DATA_QUALITY_CONFIG,
    evaluate_veto_format_eligibility_gate,
    load_data_quality_thresholds,
    load_veto_format_audit_profile,
)


load_project_env()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Audit format-specific veto eligibility for leftover_v2 and team-pick_v2 experiments."
        )
    )
    parser.add_argument(
        "--db-url",
        default=None,
        help="Optional Postgres SQLAlchemy URL override.",
    )
    parser.add_argument(
        "--data-quality-config",
        default=str(DEFAULT_DATA_QUALITY_CONFIG),
        help=f"Path to data-quality config (default: {DEFAULT_DATA_QUALITY_CONFIG})",
    )
    parser.add_argument(
        "--output-path",
        default=None,
        help="Optional JSON output path.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    resolution = resolve_workload_db_access(
        workload="train",
        explicit_db_url=args.db_url,
        explicit_expected_role=None,
        allow_legacy_env=False,
    )
    thresholds = load_data_quality_thresholds(args.data_quality_config)
    audit_df = load_veto_format_audit_profile(resolution.db_url)
    violations, metrics = evaluate_veto_format_eligibility_gate(audit_df, thresholds)

    payload = {
        "audit_name": "veto_format_eligibility",
        "scope": "format_transfer_experiments",
        "diagnostics": metrics,
        "violations": violations,
    }
    rendered = json.dumps(payload, indent=2, sort_keys=True)

    if args.output_path:
        output_path = Path(args.output_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(rendered + "\n", encoding="utf-8")

    print(rendered)


if __name__ == "__main__":
    main()
