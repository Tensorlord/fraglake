from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import calibrate_monitoring_thresholds as calibration


def _baseline_payload() -> dict:
    return {
        "baseline_window_utc": {
            "start": "2026-03-01T00:00:00Z",
            "end": "2026-03-08T00:00:00Z",
        },
        "samples": {"metrics_snapshots": 2016, "predict_requests": 18423},
        "metrics": {
            "data_quality.missing_feature_rate": {"p99": 0.015},
            "model_behavior.prediction_distribution_drift.p_occurrence.last": {"p99": 0.136},
            "model_behavior.prediction_distribution_drift.p_decider.last": {"p99": 0.138},
        },
    }


def test_recommend_thresholds_uses_baseline_p99_rules() -> None:
    thresholds = calibration.recommend_thresholds(_baseline_payload())

    assert thresholds == {
        "data-missing-feature-rate": 0.018,
        "model-p-occurrence-drift": 0.156,
        "model-p-decider-drift": 0.158,
    }


def test_recommend_thresholds_applies_floor_and_cap() -> None:
    payload = _baseline_payload()
    payload["metrics"]["data_quality.missing_feature_rate"]["p99"] = 0.0
    payload["metrics"]["model_behavior.prediction_distribution_drift.p_occurrence.last"]["p99"] = 0.9
    payload["metrics"]["model_behavior.prediction_distribution_drift.p_decider.last"]["p99"] = -1.0

    thresholds = calibration.recommend_thresholds(payload)

    assert thresholds["data-missing-feature-rate"] == 0.01
    assert thresholds["model-p-occurrence-drift"] == 0.35
    assert thresholds["model-p-decider-drift"] == 0.1


def test_build_report_includes_metadata_and_recommendations() -> None:
    report = calibration.build_report(_baseline_payload())

    assert report["baseline_window_utc"]["start"] == "2026-03-01T00:00:00Z"
    assert report["samples"]["metrics_snapshots"] == 2016
    assert report["recommended_thresholds"]["model-p-decider-drift"] == 0.158
