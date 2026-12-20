"""Characterization test for Phase 3.8.

Pins the exact shape of the ``build_comparison_report`` evaluation dict for a
*failing*-gate combination (calibration gate fails while the primary-metric
gate passes for one of two targets). ``tests/test_retrain_job.py`` already
covers several fail combinations, but only via targeted field assertions
(e.g. ``report["targets"][t]["calibration"]["pass"] is False``); it does not
assert the *entire* emitted dict. This test captures the full dict verbatim
(captured against the pre-refactor implementation on origin/main) so that the
GateResult-reducer refactor in ``retrain_job.py`` is proven byte-identical
for a non-trivial fail case, not just the all-pass path.

Do not edit ``tests/test_retrain_job.py`` for this purpose (see task
non-goals) -- this lives in its own file instead.
"""
from __future__ import annotations

import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import retrain_job as rj


def _make_report(*, occ_metric: float, dec_metric: float, occ_ece: float, dec_ece: float) -> dict:
    return {
        "trained_at_utc": "2026-03-13T00:00:00Z",
        "train_view": "hltv_ml.v_map_prediction_training_features",
        "total_row_count": 1000,
        "mlflow": {
            "enabled": True,
            "run_id": "run-123",
            "run_name": "map_prediction_train_20260313T000000Z",
            "experiment_name": "cs_map_prediction_training",
            "tracking_uri": "http://mlflow:5000",
            "registry_uri": "http://mlflow:5000",
            "config_path": "/tmp/mlflow.yaml",
        },
        "evaluation": {"protocol": "rolling_time_window_backtest"},
        "targets": {
            "occurrence": {
                "target_spec": {"primary_metric": "binary_logloss"},
                "best_model": "rf",
                "best_model_test_primary_metric": occ_metric,
                "calibration": {"expected_calibration_error": occ_ece},
                "slice_metrics": {
                    "best_of": {
                        "metrics": {
                            "Bo3": {"binary_logloss": occ_metric},
                        }
                    }
                },
            },
            "decider": {
                "target_spec": {"primary_metric": "multiclass_logloss"},
                "best_model": "rf",
                "best_model_test_primary_metric": dec_metric,
                "calibration": {"expected_calibration_error": dec_ece},
                "slice_metrics": {
                    "best_of": {
                        "metrics": {
                            "Bo3": {"binary_logloss": dec_metric},
                        }
                    }
                },
            },
        },
    }


def _default_gates() -> dict:
    return {
        "targets": ["occurrence", "decider"],
        "primary_metric": {"min_relative_improvement": 0.0},
        "calibration": {"max_ece_increase": 0.01},
        "slice_metrics": {
            "critical_dimensions": ["best_of"],
            "metric": "binary_logloss",
            "max_metric_increase": 0.01,
            "max_regressed_slices": 0,
        },
    }


def test_build_comparison_report_calibration_fail_dict_shape_is_pinned() -> None:
    """Golden dict for: primary_metric gate passes, calibration gate fails.

    Captured against origin/main (pre-GateResult-refactor) via
    ``build_comparison_report`` with identical inputs, then diffed
    byte-for-byte against the post-refactor output. This test hardcodes that same golden output so any
    future regression in the reducer trips CI.
    """
    challenger = _make_report(occ_metric=0.40, dec_metric=0.60, occ_ece=0.20, dec_ece=0.04)
    production = _make_report(occ_metric=0.45, dec_metric=0.65, occ_ece=0.04, dec_ece=0.05)
    production_report_path = Path("map_prediction_model/reports/production_training_report.json")

    report = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=production_report_path,
        gates_config=_default_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    expected = {
        "generated_at_utc": "2026-03-13T10:00:00Z",
        "run_id": "20260313T100000Z",
        "config_snapshot": {"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        "scheduler": {"platform": "github_actions"},
        "challenger": {
            "trained_at_utc": "2026-03-13T00:00:00Z",
            "mlflow": {
                "enabled": True,
                "run_id": "run-123",
                "run_name": "map_prediction_train_20260313T000000Z",
                "experiment_name": "cs_map_prediction_training",
                "tracking_uri": "http://mlflow:5000",
                "registry_uri": "http://mlflow:5000",
                "config_path": "/tmp/mlflow.yaml",
                "registered_models": None,
            },
            "reproducibility": {
                "metadata_version": None,
                "training_data": None,
                "feature_schema": None,
                "package_versions": None,
                "mlflow": None,
            },
        },
        "production_baseline": {
            "available": True,
            "training_report_path": str(production_report_path.resolve()),
            "trained_at_utc": "2026-03-13T00:00:00Z",
            "mlflow": {
                "enabled": True,
                "run_id": "run-123",
                "run_name": "map_prediction_train_20260313T000000Z",
                "experiment_name": "cs_map_prediction_training",
                "tracking_uri": "http://mlflow:5000",
                "registry_uri": "http://mlflow:5000",
                "config_path": "/tmp/mlflow.yaml",
                "registered_models": None,
            },
            "reproducibility": {
                "metadata_version": None,
                "training_data": None,
                "feature_schema": None,
                "package_versions": None,
                "mlflow": None,
            },
        },
        "targets": {
            "occurrence": {
                "target": "occurrence",
                "baseline_available": True,
                "metric_name": "binary_logloss",
                "primary_metric": {
                    "challenger": 0.4,
                    "production": 0.45,
                    "absolute_delta": -0.04999999999999999,
                    "required_relative_improvement": 0.0,
                    "required_absolute_improvement": 0.0,
                    "pass": True,
                },
                "calibration_ece": {
                    "challenger": 0.2,
                    "production": 0.04,
                    "max_allowed_increase": 0.01,
                    "max_allowed_value": None,
                    "delta_check": {
                        "configured": True,
                        "observed": 0.2,
                        "threshold": 0.05,
                        "comparison": "challenger_ece <= production_ece + max_ece_increase",
                        "pass": False,
                    },
                    "absolute_check": {"configured": False, "pass": True},
                    "pass": False,
                },
                "calibration_max_error": {
                    "challenger": None,
                    "production": None,
                    "max_allowed_increase": None,
                    "max_allowed_value": None,
                    "delta_check": {"configured": False, "pass": True},
                    "absolute_check": {"configured": False, "pass": True},
                    "pass": True,
                },
                "calibration": {
                    "thresholds": {
                        "max_ece_increase": 0.01,
                        "max_ece": None,
                        "max_max_error_increase": None,
                        "max_max_error": None,
                    },
                    "pass": False,
                },
                "slice_guardrail": {
                    "metric": "binary_logloss",
                    "critical_dimensions": ["best_of"],
                    "max_metric_increase": 0.01,
                    "max_regressed_slices": 0,
                    "comparison": {
                        "compared_slice_count": 1,
                        "regressed_slice_count": 0,
                        "regressions": [],
                    },
                    "pass": True,
                },
                "data_quality": {"status": "skipped", "pass": True, "reason": "non_v2_target"},
                "rolling_backtest": {"status": "skipped", "pass": True, "reason": "non_v2_target"},
                "all_gates_pass": False,
                "registry_reference": {"status": "skipped", "reason": "non_v2_target"},
                "model_versions": {
                    "candidate": {"status": "skipped", "reason": "non_v2_target"},
                    "baseline": {"status": "skipped", "reason": "non_v2_target"},
                },
            },
            "decider": {
                "target": "decider",
                "baseline_available": True,
                "metric_name": "multiclass_logloss",
                "primary_metric": {
                    "challenger": 0.6,
                    "production": 0.65,
                    "absolute_delta": -0.050000000000000044,
                    "required_relative_improvement": 0.0,
                    "required_absolute_improvement": 0.0,
                    "pass": True,
                },
                "calibration_ece": {
                    "challenger": 0.04,
                    "production": 0.05,
                    "max_allowed_increase": 0.01,
                    "max_allowed_value": None,
                    "delta_check": {
                        "configured": True,
                        "observed": 0.04,
                        "threshold": 0.060000000000000005,
                        "comparison": "challenger_ece <= production_ece + max_ece_increase",
                        "pass": True,
                    },
                    "absolute_check": {"configured": False, "pass": True},
                    "pass": True,
                },
                "calibration_max_error": {
                    "challenger": None,
                    "production": None,
                    "max_allowed_increase": None,
                    "max_allowed_value": None,
                    "delta_check": {"configured": False, "pass": True},
                    "absolute_check": {"configured": False, "pass": True},
                    "pass": True,
                },
                "calibration": {
                    "thresholds": {
                        "max_ece_increase": 0.01,
                        "max_ece": None,
                        "max_max_error_increase": None,
                        "max_max_error": None,
                    },
                    "pass": True,
                },
                "slice_guardrail": {
                    "metric": "binary_logloss",
                    "critical_dimensions": ["best_of"],
                    "max_metric_increase": 0.01,
                    "max_regressed_slices": 0,
                    "comparison": {
                        "compared_slice_count": 1,
                        "regressed_slice_count": 0,
                        "regressions": [],
                    },
                    "pass": True,
                },
                "data_quality": {"status": "skipped", "pass": True, "reason": "non_v2_target"},
                "rolling_backtest": {"status": "skipped", "pass": True, "reason": "non_v2_target"},
                "all_gates_pass": True,
                "registry_reference": {"status": "skipped", "reason": "non_v2_target"},
                "model_versions": {
                    "candidate": {"status": "skipped", "reason": "non_v2_target"},
                    "baseline": {"status": "skipped", "reason": "non_v2_target"},
                },
            },
        },
        "go_no_go_fields": {
            "production_baseline_available": True,
            "all_targets_data_quality_pass": True,
            "all_targets_rolling_backtest_pass": True,
            "all_targets_primary_metric_pass": True,
            "all_targets_calibration_pass": False,
            "all_targets_slice_guardrail_pass": True,
            "all_targets_registry_reference_pass": True,
        },
        "promotion_recommendation": {
            "gate_decision": "no_go",
            "all_targets_pass": False,
            "evaluated_targets": ["occurrence", "decider"],
            "auto_promotion_allowed": False,
            "action": "do_not_promote",
            "requires_manual_approval": True,
        },
    }

    assert report == expected
