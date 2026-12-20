"""Calibrate monitoring thresholds from first-week production baseline metrics."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from env_bootstrap import load_project_env

load_project_env()

DEFAULT_BASELINE_PATH = Path(__file__).resolve().parents[1] / "monitoring" / "first_week_baseline.json"
MISSING_FEATURE_RATE_CAP = 0.05
MISSING_FEATURE_RATE_FLOOR = 0.01
MISSING_FEATURE_RATE_MULTIPLIER = 1.2
DRIFT_CAP = 0.35
DRIFT_FLOOR = 0.10
DRIFT_ABSOLUTE_BUFFER = 0.02


def _bounded(value: float, floor: float, cap: float) -> float:
    return min(cap, max(floor, value))


def _rounded(value: float) -> float:
    return round(float(value), 3)


def _metric_p99(metrics: Dict[str, Any], metric_path: str) -> float:
    payload = metrics.get(metric_path, {})
    if not isinstance(payload, dict):
        raise ValueError(f"Baseline metric '{metric_path}' payload must be an object.")
    raw = payload.get("p99")
    if raw is None:
        raise ValueError(f"Baseline metric '{metric_path}' is missing required field 'p99'.")
    return float(raw)


def recommend_thresholds(baseline_payload: Dict[str, Any]) -> Dict[str, float]:
    metrics = baseline_payload.get("metrics", {})
    if not isinstance(metrics, dict):
        raise ValueError("Baseline payload must include object field 'metrics'.")

    missing_p99 = _metric_p99(metrics, "data_quality.missing_feature_rate")
    occ_drift_p99 = _metric_p99(metrics, "model_behavior.prediction_distribution_drift.p_occurrence.last")
    dec_drift_p99 = _metric_p99(metrics, "model_behavior.prediction_distribution_drift.p_decider.last")

    return {
        "data-missing-feature-rate": _rounded(
            _bounded(
                missing_p99 * MISSING_FEATURE_RATE_MULTIPLIER,
                floor=MISSING_FEATURE_RATE_FLOOR,
                cap=MISSING_FEATURE_RATE_CAP,
            )
        ),
        "model-p-occurrence-drift": _rounded(
            _bounded(occ_drift_p99 + DRIFT_ABSOLUTE_BUFFER, floor=DRIFT_FLOOR, cap=DRIFT_CAP)
        ),
        "model-p-decider-drift": _rounded(
            _bounded(dec_drift_p99 + DRIFT_ABSOLUTE_BUFFER, floor=DRIFT_FLOOR, cap=DRIFT_CAP)
        ),
    }


def build_report(baseline_payload: Dict[str, Any]) -> Dict[str, Any]:
    threshold_recommendations = recommend_thresholds(baseline_payload)
    baseline_window = baseline_payload.get("baseline_window_utc", {})
    samples = baseline_payload.get("samples", {})
    return {
        "calibration_method": {
            "data-missing-feature-rate": "clamp(p99 * 1.2, 0.01, 0.05)",
            "model-p-occurrence-drift": "clamp(p99 + 0.02, 0.10, 0.35)",
            "model-p-decider-drift": "clamp(p99 + 0.02, 0.10, 0.35)",
        },
        "baseline_window_utc": baseline_window,
        "samples": samples,
        "recommended_thresholds": threshold_recommendations,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Calibrate drift and missing-feature thresholds from baseline.")
    parser.add_argument(
        "--baseline-json",
        default=str(DEFAULT_BASELINE_PATH),
        help=f"Path to baseline summary JSON (default: {DEFAULT_BASELINE_PATH}).",
    )
    parser.add_argument("--output-json", default=None, help="Optional output path for calibration report JSON.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    payload = json.loads(Path(args.baseline_json).read_text(encoding="utf-8"))
    report = build_report(payload)
    serialized = json.dumps(report, indent=2, sort_keys=True)
    if args.output_json:
        Path(args.output_json).write_text(serialized + "\n", encoding="utf-8")
    else:
        print(serialized)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
