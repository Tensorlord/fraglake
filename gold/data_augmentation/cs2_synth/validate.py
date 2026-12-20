from __future__ import annotations

import argparse

from .dataset_validation import validate_output_path
from .writers import write_json_artifact


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m cs2_synth.validate",
        description="Validate a generated CS2 synthetic gold dataset.",
    )
    parser.add_argument("--input", required=True, help="Generated output directory.")
    parser.add_argument(
        "--report",
        default=None,
        help="Optional validation report path. Defaults to <input>/validation_report.json.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    report = validate_output_path(args.input)
    input_root = args.input.rstrip("/\\")
    report_path = args.report or f"{input_root}/validation_report.json"
    write_json_artifact(report_path, report.to_dict())
    print(f"validation_status={report.status}")
    print(f"hard_rule_failures={len(report.hard_failures)}")
    print(f"soft_rule_drift_warnings={len(report.soft_warnings)}")
    return 0 if report.passed else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
