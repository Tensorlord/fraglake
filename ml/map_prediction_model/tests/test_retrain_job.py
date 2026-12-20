from __future__ import annotations

import builtins
import dis
import json
import types
from pathlib import Path
import subprocess
import sys

import re

import pytest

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


def _make_v2_report(*, target: str, metric: float, ece: float, max_error: float) -> dict:
    return {
        "trained_at_utc": "2026-03-13T00:00:00Z",
        "train_view": "hltv_ml.v_map_prediction_training_features",
        "total_row_count": 1000,
        "mlflow": {
            "enabled": True,
            "run_id": "run-v2",
            "run_name": "map_prediction_train_20260313T000000Z",
            "experiment_name": "cs_map_prediction_training",
            "tracking_uri": "http://mlflow:5000",
            "registry_uri": "http://mlflow:5000",
            "registered_models": {
                target: {
                    "registered_model_name": f"{target}_model",
                    "registered_model_version": "17",
                    "model_uri": f"models:/{target}_model/17",
                    "run_id": "run-v2",
                }
            },
        },
        "reproducibility": {
            "metadata_version": 1,
            "training_data": {
                "train_view": "hltv_ml.v_map_prediction_training_features",
                "time_column": "match_datetime",
                "window_start_utc": "2026-01-01T00:00:00+00:00",
                "window_end_utc": "2026-03-01T00:00:00+00:00",
                "row_count": 1000,
                "match_count": 100,
            },
            "feature_schema": {
                "feature_contract_hash": "feature-hash",
                "feature_profile_hash": "profile-hash",
                "feature_columns": ["best_of", "candidate_map"],
                "scoring_schema": [{"name": "best_of", "sql_type": "integer"}],
            },
            "package_versions": {
                "python": "3.12.0",
                "scikit-learn": "1.5.2",
                "numpy": "2.1.0",
                "pandas": "2.2.0",
                "mlflow": "3.0.0",
            },
        },
        "evaluation": {"protocol": "rolling_time_window_backtest"},
        "data_quality": {
            "global_metrics": {
                "freshness": {
                    "max_data_staleness_hours": 168.0,
                    "latest_match_datetime_utc": "2026-03-12T00:00:00+00:00",
                    "observed_data_staleness_hours": 24.0,
                }
            },
            "target_metrics": {
                target: {
                    "category_drift": {
                        "skipped": False,
                        "max_total_variation_distance": 0.25,
                        "max_new_category_rate": 0.05,
                        "columns": {
                            "candidate_map": {
                                "total_variation_distance": 0.10,
                                "new_category_rate": 0.00,
                            }
                        },
                    },
                    "v2_active_pool": {
                        "enabled": True,
                        "active_maps": ["ancient", "anubis", "dust", "inferno", "mirage", "nuke", "overpass"],
                        "observed_candidate_maps": ["ancient", "nuke"],
                        "unexpected_candidate_maps": [],
                        "unexpected_row_count": 0,
                        "unexpected_row_rate": 0.0,
                        "max_unexpected_row_rate": 0.0,
                        "legacy_row_count": 0,
                        "legacy_row_rate": 0.0,
                        "max_legacy_row_rate": 0.0,
                    },
                    "target_completeness": {
                        "passed": True,
                        "row_count": 1000,
                        "train_row_count": 800,
                        "test_row_count": 200,
                        "label_col": "is_v2_label",
                    }
                }
            }
        },
        "targets": {
            target: {
                "target_spec": {"primary_metric": "multiclass_logloss"},
                "row_count": 1000,
                "train_row_count": 800,
                "test_row_count": 200,
                "train_match_count": 80,
                "test_match_count": 20,
                "best_model": "gbt",
                "best_model_test_primary_metric": metric,
                "rolling_backtest_fold_count": 4,
                "rolling_backtest_windows": [{"fold_index": 0}, {"fold_index": 1}, {"fold_index": 2}, {"fold_index": 3}],
                "calibration": {
                    "expected_calibration_error": ece,
                    "max_calibration_error": max_error,
                },
                "slice_metrics": {
                    "best_of": {
                        "metrics": {
                            "Bo3": {"binary_logloss": metric},
                        }
                    }
                },
                "mlflow_registration": {
                    "registered_model_name": f"{target}_model",
                    "registered_model_version": "17",
                    "model_uri": f"models:/{target}_model/17",
                    "run_id": "run-v2",
                },
            }
        },
    }


def _make_all_v2_report(*, metric: float, ece: float, max_error: float) -> dict:
    targets = ["team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2"]
    report = _make_v2_report(target=targets[0], metric=metric, ece=ece, max_error=max_error)
    for target in targets[1:]:
        target_report = _make_v2_report(target=target, metric=metric, ece=ece, max_error=max_error)
        report["targets"][target] = target_report["targets"][target]
        report["mlflow"]["registered_models"][target] = target_report["mlflow"]["registered_models"][target]
        report["data_quality"]["target_metrics"][target] = target_report["data_quality"]["target_metrics"][target]
    return report


def _all_v2_gates() -> dict:
    targets = ["team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2"]
    return {
        "targets": targets,
        "primary_metric": {"min_relative_improvement": 0.0},
        "calibration": {
            "max_ece_increase": 0.005,
            "target_thresholds": {
                target: {"max_ece": 0.05, "max_max_error": 0.20}
                for target in targets
            },
        },
        "slice_metrics": {
            "critical_dimensions": ["best_of"],
            "metric": "binary_logloss",
            "max_metric_increase": 0.01,
            "max_regressed_slices": 0,
        },
    }


def test_merge_training_reports_preserves_v2_target_data_quality_profiles(tmp_path: Path) -> None:
    entries = []
    for target in ["team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2"]:
        report = _make_v2_report(target=target, metric=0.40, ece=0.041, max_error=0.18)
        report_path = tmp_path / f"{target}.json"
        report_path.write_text(json.dumps(report), encoding="utf-8")
        entries.append({"path": str(report_path), "report": report})

    merged = rj.merge_training_reports(entries)

    assert set(merged["targets"]) == {"team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2"}
    assert set(merged["data_quality"]["target_metrics"]) == set(merged["targets"])
    assert merged["data_quality"]["target_metrics"]["team_pick_ordered_v2"]["category_drift"]["skipped"] is False


def test_config_snapshot_hash_is_deterministic() -> None:
    config_a = {"b": 2, "a": {"x": 1, "y": 2}}
    config_b = {"a": {"y": 2, "x": 1}, "b": 2}

    assert rj.config_snapshot_hash(config_a) == rj.config_snapshot_hash(config_b)


def test_build_comparison_report_marks_go_when_all_gates_pass() -> None:
    challenger = _make_report(occ_metric=0.40, dec_metric=0.60, occ_ece=0.03, dec_ece=0.04)
    production = _make_report(occ_metric=0.45, dec_metric=0.65, occ_ece=0.04, dec_ece=0.05)

    report = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_default_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    assert report["go_no_go_fields"]["production_baseline_available"] is True
    assert report["promotion_recommendation"]["gate_decision"] == "go"
    assert report["promotion_recommendation"]["action"] == "manual_promotion_review_required"
    assert report["targets"]["occurrence"]["all_gates_pass"] is True
    assert report["targets"]["decider"]["all_gates_pass"] is True
    assert report["challenger"]["mlflow"]["run_id"] == "run-123"
    assert report["challenger"]["mlflow"]["tracking_uri"] == "http://mlflow:5000"


def test_build_comparison_report_marks_no_go_without_baseline() -> None:
    challenger = _make_report(occ_metric=0.40, dec_metric=0.60, occ_ece=0.03, dec_ece=0.04)

    report = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=None,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_default_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    assert report["go_no_go_fields"]["production_baseline_available"] is False
    assert report["promotion_recommendation"]["gate_decision"] == "no_go"
    assert report["promotion_recommendation"]["action"] == "do_not_promote"
    assert report["targets"]["occurrence"]["all_gates_pass"] is False


def test_build_comparison_report_applies_v2_ece_and_max_error_thresholds() -> None:
    target = "leftover_v2"
    challenger = _make_v2_report(target=target, metric=0.40, ece=0.041, max_error=0.18)
    production = _make_v2_report(target=target, metric=0.45, ece=0.040, max_error=0.17)
    gates = {
        "targets": [target],
        "primary_metric": {"min_relative_improvement": 0.0},
        "calibration": {
            "max_ece_increase": 0.005,
            "target_thresholds": {
                target: {
                    "max_ece": 0.05,
                    "max_max_error": 0.20,
                }
            },
        },
        "slice_metrics": {
            "critical_dimensions": ["best_of"],
            "metric": "binary_logloss",
            "max_metric_increase": 0.01,
            "max_regressed_slices": 0,
        },
    }

    report = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=gates,
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    target_gate = report["targets"][target]
    assert target_gate["calibration"]["pass"] is True
    assert target_gate["calibration"]["thresholds"]["max_max_error"] == 0.20
    assert target_gate["calibration_ece"]["max_allowed_value"] == 0.05
    assert target_gate["calibration_max_error"]["max_allowed_value"] == 0.20
    assert report["challenger"]["reproducibility"]["training_data"]["window_start_utc"] == "2026-01-01T00:00:00+00:00"


def test_build_comparison_report_blocks_v2_high_max_calibration_error() -> None:
    target = "leftover_v2"
    challenger = _make_v2_report(target=target, metric=0.40, ece=0.041, max_error=0.29)
    production = _make_v2_report(target=target, metric=0.45, ece=0.040, max_error=0.17)

    report = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config={
            "targets": [target],
            "primary_metric": {"min_relative_improvement": 0.0},
            "calibration": {
                "max_ece_increase": 0.005,
                "target_thresholds": {target: {"max_ece": 0.05, "max_max_error": 0.20}},
            },
            "slice_metrics": {
                "critical_dimensions": ["best_of"],
                "metric": "binary_logloss",
                "max_metric_increase": 0.01,
                "max_regressed_slices": 0,
            },
        },
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    assert report["targets"][target]["calibration"]["pass"] is False
    assert report["targets"][target]["calibration_max_error"]["absolute_check"]["pass"] is False
    assert report["promotion_recommendation"]["gate_decision"] == "no_go"


def test_build_comparison_report_includes_all_v2_targets_and_registry_references() -> None:
    challenger = _make_all_v2_report(metric=0.40, ece=0.041, max_error=0.18)
    production = _make_all_v2_report(metric=0.45, ece=0.040, max_error=0.17)

    report = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_all_v2_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    assert list(report["targets"]) == ["team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2"]
    assert report["go_no_go_fields"]["all_targets_registry_reference_pass"] is True
    assert report["promotion_recommendation"]["evaluated_targets"] == [
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
        "leftover_v2",
    ]
    assert report["promotion_recommendation"]["gate_decision"] == "go"
    for target in report["promotion_recommendation"]["evaluated_targets"]:
        assert report["targets"][target]["registry_reference"]["status"] == "pass"
        assert report["targets"][target]["registry_reference"]["registered_model_version"] == "17"


def test_build_comparison_report_blocks_v2_promotion_when_registry_reference_missing() -> None:
    challenger = _make_all_v2_report(metric=0.40, ece=0.041, max_error=0.18)
    production = _make_all_v2_report(metric=0.45, ece=0.040, max_error=0.17)
    challenger["targets"]["team_pick_ordered_v2"].pop("mlflow_registration")
    challenger["mlflow"]["registered_models"].pop("team_pick_ordered_v2")

    report = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_all_v2_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    assert report["targets"]["team_pick_ordered_v2"]["registry_reference"]["status"] == "fail"
    assert report["go_no_go_fields"]["all_targets_registry_reference_pass"] is False
    assert report["promotion_recommendation"]["gate_decision"] == "no_go"
    assert report["promotion_recommendation"]["action"] == "do_not_promote"


def test_build_comparison_report_blocks_v2_stale_label_status() -> None:
    challenger = _make_all_v2_report(metric=0.40, ece=0.041, max_error=0.18)
    production = _make_all_v2_report(metric=0.45, ece=0.040, max_error=0.17)
    freshness = challenger["data_quality"]["global_metrics"]["freshness"]
    freshness["latest_match_datetime_utc"] = "2026-02-20T00:00:00+00:00"
    freshness["observed_data_staleness_hours"] = 500.0

    comparison = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_all_v2_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    assert comparison["go_no_go_fields"]["all_targets_data_quality_pass"] is False
    assert comparison["promotion_recommendation"]["gate_decision"] == "no_go"
    for target in rj.RELEASE_GATE_V2_TARGETS:
        data_quality = comparison["targets"][target]["data_quality"]
        assert data_quality["checks"]["label_freshness"]["pass"] is False
        assert data_quality["checks"]["delayed_labels"]["status"] == "stale_or_missing"
        assert "label_freshness_stale" in data_quality["failures"]

    bundles = rj.build_v2_release_report_bundles(
        comparison_report=comparison,
        challenger_training_report=challenger,
        production_training_report=production,
    )
    for bundle in bundles.values():
        assert bundle["promotion_summary"]["gate_status"]["data_quality"] is False
        assert bundle["promotion_summary"]["gate_status"]["delayed_labels"] is False
        assert bundle["promotion_summary"]["delayed_label_status"]["status"] == "stale_or_missing"
        assert "data_quality:label_freshness_stale" in bundle["promotion_summary"]["failed_reasons"]


def test_build_comparison_report_blocks_v2_map_pool_mismatch_per_target() -> None:
    challenger = _make_all_v2_report(metric=0.40, ece=0.041, max_error=0.18)
    production = _make_all_v2_report(metric=0.45, ece=0.040, max_error=0.17)
    target = "team_pick_ordered_v2"
    active_pool = challenger["data_quality"]["target_metrics"][target]["v2_active_pool"]
    active_pool["observed_candidate_maps"] = ["ancient", "cache", "nuke"]
    active_pool["unexpected_candidate_maps"] = ["cache"]
    active_pool["unexpected_row_count"] = 3
    active_pool["unexpected_row_rate"] = 0.03

    comparison = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_all_v2_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    assert comparison["targets"][target]["data_quality"]["pass"] is False
    assert "active_map_pool_unexpected_rows" in comparison["targets"][target]["data_quality"]["failures"]
    assert comparison["targets"]["team_pick_unordered_v2"]["data_quality"]["pass"] is True
    assert comparison["targets"]["leftover_v2"]["data_quality"]["pass"] is True
    assert comparison["go_no_go_fields"]["all_targets_data_quality_pass"] is False

    bundles = rj.build_v2_release_report_bundles(
        comparison_report=comparison,
        challenger_training_report=challenger,
        production_training_report=production,
    )
    assert bundles[target]["promotion_summary"]["gate_decision"] == "no_go"
    assert "data_quality:active_map_pool_unexpected_rows" in bundles[target]["promotion_summary"]["failed_reasons"]
    assert bundles["team_pick_unordered_v2"]["promotion_summary"]["gate_status"]["data_quality"] is True


def test_build_and_write_v2_release_report_bundles_cover_all_targets(tmp_path: Path) -> None:
    challenger = _make_all_v2_report(metric=0.40, ece=0.041, max_error=0.18)
    production = _make_all_v2_report(metric=0.45, ece=0.040, max_error=0.17)

    comparison = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_all_v2_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    bundles = rj.build_v2_release_report_bundles(
        comparison_report=comparison,
        challenger_training_report=challenger,
        production_training_report=production,
    )
    assert set(bundles) == {"team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2"}
    for target, bundle in bundles.items():
        rj.validate_v2_release_bundle_schema(bundle)
        assert list(bundle.keys()) == list(rj.V2_RELEASE_BUNDLE_REQUIRED_KEYS) + ["data_quality_report"]
        assert bundle["target"] == target
        assert bundle["candidate_model"]["registered_model_version"] == "17"
        assert bundle["baseline_model"]["registered_model_version"] == "17"
        assert bundle["promotion_summary"]["candidate_registered_model_name"] == f"{target}_model"
        assert bundle["promotion_summary"]["candidate_registered_model_version"] == "17"
        assert bundle["promotion_summary"]["candidate_model_uri"] == f"models:/{target}_model/17"
        assert bundle["promotion_summary"]["candidate_run_id"] == "run-v2"
        assert bundle["promotion_summary"]["gate_decision"] == "go"
        assert bundle["promotion_summary"]["gate_status"]["data_quality"] is True
        assert bundle["promotion_summary"]["gate_status"]["rolling_backtest"] is True
        assert bundle["promotion_summary"]["gate_status"]["slice"] is True
        assert bundle["promotion_comparison"]["candidate_model_version"] == "17"
        assert bundle["promotion_comparison"]["current_production_or_baseline_version"] == "17"
        assert bundle["promotion_handoff"]["status"] == "already_current_no_op"
        assert bundle["promotion_handoff"]["action"] == "do_not_run_promote_v2_model"
        assert bundle["promotion_handoff"]["promote_command_allowed"] is False
        assert bundle["promotion_comparison"]["promotion_handoff"] == bundle["promotion_handoff"]

    paths = rj.write_v2_release_report_bundles(bundle_dir=tmp_path / "bundles", bundles=bundles)
    index = json.loads(Path(paths["index_path"]).read_text(encoding="utf-8"))
    assert index["schema_version"] == rj.V2_RELEASE_BUNDLE_SCHEMA_VERSION
    assert list(index["targets"]) == list(rj.RELEASE_GATE_V2_TARGETS)
    for target_paths in index["targets"].values():
        for indexed_path in target_paths.values():
            assert not Path(indexed_path).is_absolute()
            assert (tmp_path / "bundles" / indexed_path).exists()
    for target, target_paths in paths["targets"].items():
        assert Path(target_paths["report_bundle_json"]).exists()
        assert Path(target_paths["model_card_md"]).exists()
        assert Path(target_paths["backtest_report_json"]).exists()
        assert Path(target_paths["calibration_report_json"]).exists()
        assert Path(target_paths["slice_report_json"]).exists()
        assert Path(target_paths["promotion_comparison_json"]).exists()


def test_v2_release_bundle_schema_requires_promotion_handoff_object() -> None:
    challenger = _make_all_v2_report(metric=0.40, ece=0.041, max_error=0.18)
    production = _make_all_v2_report(metric=0.45, ece=0.040, max_error=0.17)

    comparison = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_all_v2_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )
    bundle = rj.build_v2_release_report_bundles(
        comparison_report=comparison,
        challenger_training_report=challenger,
        production_training_report=production,
    )["team_pick_ordered_v2"]

    missing = dict(bundle)
    missing.pop("promotion_handoff")
    with pytest.raises(ValueError, match="missing required top-level keys: \\['promotion_handoff'\\]"):
        rj.validate_v2_release_bundle_schema(missing)

    invalid = dict(bundle)
    invalid["promotion_handoff"] = "already_current_no_op"
    with pytest.raises(ValueError, match="section must be an object: promotion_handoff"):
        rj.validate_v2_release_bundle_schema(invalid)


def test_v2_release_bundle_handoff_allows_distinct_candidate_promotion() -> None:
    challenger = _make_all_v2_report(metric=0.40, ece=0.041, max_error=0.18)
    production = _make_all_v2_report(metric=0.45, ece=0.040, max_error=0.17)
    target = "team_pick_unordered_v2"
    production["mlflow"]["registered_models"][target]["registered_model_version"] = "16"
    production["mlflow"]["registered_models"][target]["model_uri"] = f"models:/{target}_model/16"
    production["targets"][target]["mlflow_registration"]["registered_model_version"] = "16"
    production["targets"][target]["mlflow_registration"]["model_uri"] = f"models:/{target}_model/16"

    comparison = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_all_v2_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    bundles = rj.build_v2_release_report_bundles(
        comparison_report=comparison,
        challenger_training_report=challenger,
        production_training_report=production,
    )

    handoff = bundles[target]["promotion_handoff"]
    assert handoff["status"] == "promotable_candidate"
    assert handoff["action"] == "manual_promotion_review_required"
    assert handoff["promote_command_allowed"] is True
    assert handoff["candidate_matches_current"] is False


def test_v2_release_bundle_failed_gate_blocks_recommendation_and_surfaces_reason() -> None:
    challenger = _make_all_v2_report(metric=0.40, ece=0.041, max_error=0.29)
    production = _make_all_v2_report(metric=0.45, ece=0.040, max_error=0.17)

    comparison = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_all_v2_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )

    assert comparison["promotion_recommendation"]["gate_decision"] == "no_go"
    assert comparison["go_no_go_fields"]["all_targets_calibration_pass"] is False

    bundles = rj.build_v2_release_report_bundles(
        comparison_report=comparison,
        challenger_training_report=challenger,
        production_training_report=production,
    )
    for bundle in bundles.values():
        assert bundle["promotion_summary"]["gate_decision"] == "no_go"
        assert bundle["promotion_summary"]["recommendation"] == "do_not_promote"
        assert "calibration_max_error_gate_failed" in bundle["promotion_summary"]["failed_reasons"]


def test_render_model_card_contains_recommendation_and_target_rows() -> None:
    challenger = _make_report(occ_metric=0.40, dec_metric=0.60, occ_ece=0.03, dec_ece=0.04)
    production = _make_report(occ_metric=0.45, dec_metric=0.65, occ_ece=0.04, dec_ece=0.05)

    comparison = rj.build_comparison_report(
        generated_at_utc="2026-03-13T10:00:00Z",
        run_id="20260313T100000Z",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        scheduler={"platform": "github_actions"},
        challenger_training_report=challenger,
        production_training_report=production,
        production_report_path=Path("map_prediction_model/reports/production_training_report.json"),
        gates_config=_default_gates(),
        promotion_policy={"auto_promotion_allowed": False, "requires_manual_approval": True},
    )
    card = rj.render_model_card(
        comparison_report=comparison,
        challenger_training_report=challenger,
        run_command=["python", "train_map1_model.py"],
    )

    assert "# Map Prediction Model Card" in card
    assert "gate_decision" in card
    assert "| occurrence | binary_logloss |" in card
    assert "| decider | multiclass_logloss |" in card
    assert "mlflow_run_id" in card
    assert "http://mlflow:5000" in card


def test_materialize_experiment_matrix_builds_cartesian_product() -> None:
    matrix = rj.materialize_experiment_matrix(
        config={
            "experiment_matrix": {
                "enabled": True,
                "feature_profiles": ["full", "veto_only_core"],
                "hyperparameter_sets": {
                    "logit": [
                        {"name": "baseline", "params": {}},
                        {"name": "ridge-lite", "params": {"C": 0.5}},
                    ],
                    "rf": [
                        {"name": "baseline", "params": {"n_estimators": 500}},
                    ],
                },
            }
        },
        training_args={
            "targets": "occurrence,decider",
            "models": "logit,rf",
        },
    )

    assert matrix is not None
    assert len(matrix["combinations"]) == 12
    first = matrix["combinations"][0]
    assert first["target"] == "occurrence"
    assert first["model"] == "logit"
    assert first["hparam_set"] == "baseline"
    assert first["feature_profile"] == "full"


def test_build_experiment_run_tags_includes_required_dimensions() -> None:
    tags = rj.build_experiment_run_tags(
        run_id="matrix-20260413",
        combo_id="combo-1",
        target="occurrence",
        model="logit",
        hparam_set="ridge-lite",
        hparams={"C": 0.5},
        feature_profile="veto_only_core",
        weighting_regime="balanced_best_of",
    )

    assert tags["target"] == "occurrence"
    assert tags["model"] == "logit"
    assert tags["hparam_set"] == "ridge-lite"
    assert tags["feature_profile"] == "veto_only_core"
    assert tags["weighting_regime"] == "balanced_best_of"
    assert tags["hparams"] == '{"C":0.5}'


def test_materialize_experiment_matrix_includes_weighting_regime_dimension() -> None:
    matrix = rj.materialize_experiment_matrix(
        config={
            "experiment_matrix": {
                "enabled": True,
                "targets": ["leftover_v2"],
                "models": ["gbt"],
                "feature_profiles": ["full", "no_match_format"],
                "weighting_regimes": ["uniform", "balanced_best_of"],
                "hyperparameter_sets": {
                    "gbt": [
                        {"name": "baseline", "params": {"max_depth": 6}},
                    ],
                },
            }
        },
        training_args={},
    )

    assert matrix is not None
    assert matrix["weighting_regimes"] == ["uniform", "balanced_best_of"]
    assert len(matrix["combinations"]) == 4
    assert {combo["weighting_regime"] for combo in matrix["combinations"]} == {"uniform", "balanced_best_of"}


def test_build_experiment_matrix_report_ranks_champions_by_target() -> None:
    report = rj.build_experiment_matrix_report(
        generated_at_utc="2026-04-13T10:00:00Z",
        run_id="matrix-1",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        matrix_definition={
            "targets": ["occurrence"],
            "models": ["logit", "rf"],
            "feature_profiles": [{"name": "full"}],
            "weighting_regimes": ["uniform", "balanced_best_of"],
            "hyperparameter_sets": {"logit": [{"name": "baseline"}], "rf": [{"name": "baseline"}]},
            "max_combinations": 8,
            "combinations": [{}, {}],
        },
        results=[
            {
                "combo_id": "occurrence-logit",
                "target": "occurrence",
                "model": "logit",
                "hparam_set": "baseline",
                "feature_profile": "full",
                "weighting_regime": "uniform",
                "primary_metric_name": "binary_logloss",
                "primary_metric_value": 0.42,
                "mlflow": {"run_id": "run-1"},
            },
            {
                "combo_id": "occurrence-rf",
                "target": "occurrence",
                "model": "rf",
                "hparam_set": "baseline",
                "feature_profile": "full",
                "weighting_regime": "balanced_best_of",
                "primary_metric_name": "binary_logloss",
                "primary_metric_value": 0.39,
                "mlflow": {"run_id": "run-2"},
            },
        ],
    )

    assert report["champions_by_target"]["occurrence"]["combo_id"] == "occurrence-rf"
    assert report["champions_by_target"]["occurrence"]["weighting_regime"] == "balanced_best_of"
    assert report["rankings_by_target"]["occurrence"][0]["mlflow_run_id"] == "run-2"


def test_build_format_transfer_decision_report_answers_viability_and_low_confidence(tmp_path: Path) -> None:
    def _write_training_report(
        *,
        combo_id: str,
        target: str,
        metric: float,
        feature_profile: str,
        weighting_regime: str,
        bo1_metric: float | None,
        bo1_rows: int | None,
        bo3_metric: float,
        bo3_rows: int,
        bo5_metric: float,
        bo5_rows: int,
        calibration_ece: float,
    ) -> str:
        target_slices = {
            "Bo3": {
                "binary_logloss": bo3_metric,
                "row_count": bo3_rows,
                "positive_count": max(1, bo3_rows // 3),
                "positive_rate": 0.33,
            },
            "Bo5": {
                "binary_logloss": bo5_metric,
                "row_count": bo5_rows,
                "positive_count": max(1, bo5_rows // 3),
                "positive_rate": 0.33,
            },
        }
        if bo1_metric is not None and bo1_rows is not None:
            target_slices["Bo1"] = {
                "binary_logloss": bo1_metric,
                "row_count": bo1_rows,
                "positive_count": max(1, bo1_rows // 3),
                "positive_rate": 0.33,
            }

        training_report = {
            "trained_at_utc": "2026-04-13T10:00:00Z",
            "train_view": "hltv_ml.v_map_prediction_training_features",
            "total_row_count": 1000,
            "feature_profile": {
                "base_profile": feature_profile,
                "feature_profile_hash": f"hash-{feature_profile}",
            },
            "sample_weighting": {
                "regime": weighting_regime,
            },
            "evaluation": {
                "protocol": "rolling_time_window_backtest",
                "backtest_config": {
                    "slice_min_samples": 50,
                    "min_test_matches": 60,
                },
            },
            "targets": {
                target: {
                    "target_spec": {"primary_metric": "multiclass_logloss"},
                    "best_model": "gbt",
                    "best_model_test_primary_metric": metric,
                    "rolling_backtest_fold_count": 4,
                    "rolling_backtest_windows": [{"fold_index": 0}],
                    "calibration": {"expected_calibration_error": calibration_ece},
                    "slice_metrics": {
                        "best_of": {
                            "min_samples_per_slice": 50,
                            "metrics": target_slices,
                        },
                        "candidate_map": {
                            "metrics": {
                                "Ancient": {
                                    "binary_logloss": metric + 0.01,
                                    "row_count": 140,
                                    "positive_count": 40,
                                    "positive_rate": 0.29,
                                },
                                "Nuke": {
                                    "binary_logloss": metric + 0.02,
                                    "row_count": 90,
                                    "positive_count": 25,
                                    "positive_rate": 0.28,
                                },
                            }
                        },
                    },
                }
            },
        }
        path = tmp_path / f"{combo_id}.json"
        path.write_text(json.dumps(training_report), encoding="utf-8")
        return str(path)

    matrix_report = rj.build_experiment_matrix_report(
        generated_at_utc="2026-04-13T10:00:00Z",
        run_id="matrix-1",
        config_snapshot={"path": "/tmp/config_snapshot.json", "sha256": "abc123"},
        matrix_definition={
            "targets": ["leftover_v2", "team_pick_ordered_v2"],
            "models": ["gbt"],
            "feature_profiles": [{"name": "full"}, {"name": "no_match_format"}],
            "weighting_regimes": ["uniform", "balanced_best_of"],
            "hyperparameter_sets": {"gbt": [{"name": "baseline"}]},
            "max_combinations": 4,
            "combinations": [{}, {}, {}, {}],
        },
        results=[
            {
                "combo_id": "leftover-uniform-full",
                "target": "leftover_v2",
                "model": "gbt",
                "hparam_set": "baseline",
                "feature_profile": "full",
                "weighting_regime": "uniform",
                "primary_metric_name": "multiclass_logloss",
                "primary_metric_value": 0.39,
                "training_report_path": _write_training_report(
                    combo_id="leftover-uniform-full",
                    target="leftover_v2",
                    metric=0.39,
                    feature_profile="full",
                    weighting_regime="uniform",
                    bo1_metric=0.41,
                    bo1_rows=150,
                    bo3_metric=0.39,
                    bo3_rows=320,
                    bo5_metric=0.44,
                    bo5_rows=140,
                    calibration_ece=0.040,
                ),
                "mlflow": {"run_id": "run-leftover-uniform-full"},
            },
            {
                "combo_id": "leftover-balanced-full",
                "target": "leftover_v2",
                "model": "gbt",
                "hparam_set": "baseline",
                "feature_profile": "full",
                "weighting_regime": "balanced_best_of",
                "primary_metric_name": "multiclass_logloss",
                "primary_metric_value": 0.36,
                "training_report_path": _write_training_report(
                    combo_id="leftover-balanced-full",
                    target="leftover_v2",
                    metric=0.36,
                    feature_profile="full",
                    weighting_regime="balanced_best_of",
                    bo1_metric=0.37,
                    bo1_rows=160,
                    bo3_metric=0.38,
                    bo3_rows=300,
                    bo5_metric=0.42,
                    bo5_rows=80,
                    calibration_ece=0.034,
                ),
                "mlflow": {"run_id": "run-leftover-balanced-full"},
            },
            {
                "combo_id": "leftover-balanced-no-format",
                "target": "leftover_v2",
                "model": "gbt",
                "hparam_set": "baseline",
                "feature_profile": "no_match_format",
                "weighting_regime": "balanced_best_of",
                "primary_metric_name": "multiclass_logloss",
                "primary_metric_value": 0.38,
                "training_report_path": _write_training_report(
                    combo_id="leftover-balanced-no-format",
                    target="leftover_v2",
                    metric=0.38,
                    feature_profile="no_match_format",
                    weighting_regime="balanced_best_of",
                    bo1_metric=0.39,
                    bo1_rows=160,
                    bo3_metric=0.39,
                    bo3_rows=300,
                    bo5_metric=0.43,
                    bo5_rows=80,
                    calibration_ece=0.036,
                ),
                "mlflow": {"run_id": "run-leftover-balanced-no-format"},
            },
            {
                "combo_id": "team-pick-uniform-full",
                "target": "team_pick_ordered_v2",
                "model": "gbt",
                "hparam_set": "baseline",
                "feature_profile": "full",
                "weighting_regime": "uniform",
                "primary_metric_name": "multiclass_logloss",
                "primary_metric_value": 0.44,
                "training_report_path": _write_training_report(
                    combo_id="team-pick-uniform-full",
                    target="team_pick_ordered_v2",
                    metric=0.44,
                    feature_profile="full",
                    weighting_regime="uniform",
                    bo1_metric=None,
                    bo1_rows=None,
                    bo3_metric=0.43,
                    bo3_rows=240,
                    bo5_metric=0.47,
                    bo5_rows=130,
                    calibration_ece=0.041,
                ),
                "mlflow": {"run_id": "run-team-pick-uniform-full"},
            },
            {
                "combo_id": "team-pick-balanced-full",
                "target": "team_pick_ordered_v2",
                "model": "gbt",
                "hparam_set": "baseline",
                "feature_profile": "full",
                "weighting_regime": "balanced_best_of",
                "primary_metric_name": "multiclass_logloss",
                "primary_metric_value": 0.40,
                "training_report_path": _write_training_report(
                    combo_id="team-pick-balanced-full",
                    target="team_pick_ordered_v2",
                    metric=0.40,
                    feature_profile="full",
                    weighting_regime="balanced_best_of",
                    bo1_metric=None,
                    bo1_rows=None,
                    bo3_metric=0.41,
                    bo3_rows=220,
                    bo5_metric=0.48,
                    bo5_rows=70,
                    calibration_ece=0.039,
                ),
                "mlflow": {"run_id": "run-team-pick-balanced-full"},
            },
            {
                "combo_id": "team-pick-balanced-no-format",
                "target": "team_pick_ordered_v2",
                "model": "gbt",
                "hparam_set": "baseline",
                "feature_profile": "no_match_format",
                "weighting_regime": "balanced_best_of",
                "primary_metric_name": "multiclass_logloss",
                "primary_metric_value": 0.41,
                "training_report_path": _write_training_report(
                    combo_id="team-pick-balanced-no-format",
                    target="team_pick_ordered_v2",
                    metric=0.41,
                    feature_profile="no_match_format",
                    weighting_regime="balanced_best_of",
                    bo1_metric=None,
                    bo1_rows=None,
                    bo3_metric=0.42,
                    bo3_rows=220,
                    bo5_metric=0.49,
                    bo5_rows=70,
                    calibration_ece=0.040,
                ),
                "mlflow": {"run_id": "run-team-pick-balanced-no-format"},
            },
        ],
    )

    report = rj.build_format_transfer_decision_report(matrix_report=matrix_report)
    markdown = rj.render_format_transfer_decision_markdown(report)

    assert report["targets"]["leftover_v2"]["decision"]["status"] == "provisional"
    assert report["targets"]["leftover_v2"]["decision"]["bo1_vs_bo3_dominated_baseline"] == "improves"
    assert report["targets"]["leftover_v2"]["decision"]["bo5_vs_bo3_dominated_baseline"] == "improves"
    assert report["targets"]["leftover_v2"]["best_of_slices"]["slices"]["Bo5"]["confidence"] == "low"
    assert report["targets"]["leftover_v2"]["match_format_effect"]["status"] == "improves"
    assert report["targets"]["team_pick_ordered_v2"]["decision"]["status"] == "provisional"
    assert report["targets"]["team_pick_ordered_v2"]["decision"]["bo5_vs_bo3_dominated_baseline"] == "harms"
    assert report["targets"]["team_pick_ordered_v2"]["decision"]["bo1_vs_bo3_dominated_baseline"] == "not_applicable"
    assert report["targets"]["team_pick_ordered_v2"]["decision"]["low_confidence_formats"] == ["Bo5"]
    assert "# Format-Transfer Decision Report" in markdown
    assert "leftover_v2" in markdown
    assert "team_pick_ordered_v2" in markdown


def test_build_training_command_omits_empty_feature_flags() -> None:
    command = rj.build_training_command(
        training_config={
            "args": {
                "targets": "occurrence",
                "models": "logit",
                "include_features": [],
                "exclude_features": [],
                "model_hyperparams_json": {"logit": {"C": 0.5}},
            }
        },
        output_dir=Path("artifacts"),
        reports_dir=Path("reports"),
    )

    assert "--include-features" not in command
    assert "--exclude-features" not in command
    assert "--model-hyperparams-json" in command
    assert command[command.index("--model-hyperparams-json") + 1] == '{"logit":{"C":0.5}}'


def test_retraining_config_dry_run_materializes_three_v2_target_commands(tmp_path: Path) -> None:
    source_config_path = (Path(__file__).resolve().parents[1] / "config" / "retraining.yaml").resolve()
    config = rj.load_retraining_config(str(source_config_path))
    config["reports"] = dict(config.get("reports") or {})
    config["reports"]["run_history_dir"] = str(tmp_path / "retraining_runs")
    config_path = tmp_path / "retraining.yaml"
    config_path.write_text(json.dumps(config), encoding="utf-8")

    result = rj.run_retraining_job(
        config_path=str(config_path),
        run_id="v2-dry-run",
        skip_training=False,
        dry_run=True,
    )

    plan = json.loads(Path(result["training_command_plan_path"]).read_text(encoding="utf-8"))
    target_commands = {
        run["name"]: run["command"][run["command"].index("--targets") + 1]
        for run in plan["training_runs"]
    }

    assert target_commands == {
        "team-pick-unordered-v2": "team_pick_unordered_v2",
        "team-pick-ordered-v2": "team_pick_ordered_v2",
        "leftover-v2": "leftover_v2",
    }
    for run in plan["training_runs"]:
        command = run["command"]
        assert "--mlflow-config" in command
        assert command[command.index("--models") + 1] == "logit,rf,gbt"
    assert config["promotion_gates"]["targets"] == [
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
        "leftover_v2",
    ]


def test_active_retraining_defaults_are_v2_only() -> None:
    assert rj.DEFAULT_TARGETS == (
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
        "leftover_v2",
    )
    assert set(rj.DEFAULT_TARGETS).isdisjoint(rj.RETIRED_RETRAINING_TARGETS)

    source_config_path = (Path(__file__).resolve().parents[1] / "config" / "retraining.yaml").resolve()
    config = rj.load_retraining_config(str(source_config_path))
    rj.validate_active_retraining_config(config)

    run_specs = rj.materialize_training_run_specs(config["training"])
    active_targets = [
        run["args"]["targets"]
        for run in run_specs
    ]
    assert active_targets == [
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
        "leftover_v2",
    ]
    assert set(config["promotion_gates"]["targets"]) == set(rj.DEFAULT_TARGETS)


def test_active_retraining_config_rejects_retired_targets() -> None:
    config = {
        "training": {
            "args": {"models": "logit"},
            "runs": [
                {"name": "occurrence", "args": {"targets": "occurrence"}},
                {"name": "team_pick_ordered_v2", "args": {"targets": "team_pick_ordered_v2"}},
                {"name": "leftover_v2", "args": {"targets": "leftover_v2"}},
            ],
        },
        "promotion_gates": {
            "targets": ["team_pick_unordered_v2", "team_pick_ordered_v2", "leftover_v2"],
        },
    }

    with pytest.raises(ValueError, match="retired retraining targets"):
        rj.validate_active_retraining_config(config)


def test_retraining_single_target_dry_run_filters_plan_and_records_metadata(tmp_path: Path) -> None:
    source_config_path = (Path(__file__).resolve().parents[1] / "config" / "retraining.yaml").resolve()
    config = rj.load_retraining_config(str(source_config_path))
    config["reports"] = dict(config.get("reports") or {})
    config["reports"]["run_history_dir"] = str(tmp_path / "retraining_runs")
    config_path = tmp_path / "retraining.yaml"
    config_path.write_text(json.dumps(config), encoding="utf-8")

    result = rj.run_retraining_job(
        config_path=str(config_path),
        run_id="single-target-dry-run",
        skip_training=False,
        dry_run=True,
        target="leftover_v2",
        trigger_reason="backfill",
        backfill_window_start_utc="2026-05-01T00:00:00Z",
        backfill_window_end_utc="2026-05-08T00:00:00Z",
        map_pool_change_id="map-pool-2026-05",
        incident_id="INC-123",
        operator_note="fixture-safe dry run",
    )

    plan = json.loads(Path(result["training_command_plan_path"]).read_text(encoding="utf-8"))
    assert len(plan["training_runs"]) == 1
    run = plan["training_runs"][0]
    assert run["name"] == "leftover-v2"
    assert run["command"][run["command"].index("--targets") + 1] == "leftover_v2"

    tags = json.loads(run["env"]["MAP_MODEL_MLFLOW_RUN_TAGS_JSON"])
    assert tags["retraining_target_selector"] == "leftover_v2"
    assert tags["retraining_trigger_reason"] == "backfill"
    assert tags["backfill_window_start_utc"] == "2026-05-01T00:00:00Z"
    assert tags["backfill_window_end_utc"] == "2026-05-08T00:00:00Z"
    assert tags["map_pool_change_id"] == "map-pool-2026-05"
    assert tags["incident_id"] == "INC-123"

    snapshot = json.loads(Path(result["config_snapshot_path"]).read_text(encoding="utf-8"))
    assert snapshot["config"]["operation"]["retraining_target_selector"] == "leftover_v2"
    assert snapshot["config"]["promotion_gates"]["targets"] == ["leftover_v2"]


def test_retraining_manual_backfill_requires_valid_utc_window() -> None:
    with pytest.raises(ValueError, match="both backfill window start and end"):
        rj.build_retraining_operation_metadata(
            target_selector="team_pick_ordered_v2",
            trigger_reason="backfill",
            backfill_window_start_utc="2026-05-01T00:00:00Z",
            backfill_window_end_utc=None,
            map_pool_change_id=None,
            incident_id=None,
            operator_note=None,
        )

    with pytest.raises(ValueError, match="UTC timezone offset"):
        rj.build_retraining_operation_metadata(
            target_selector="team_pick_ordered_v2",
            trigger_reason="backfill",
            backfill_window_start_utc="2026-05-01T00:00:00",
            backfill_window_end_utc="2026-05-08T00:00:00Z",
            map_pool_change_id=None,
            incident_id=None,
            operator_note=None,
        )


def test_retraining_workflow_is_manual_break_glass_and_schedule_lives_in_airflow_dag() -> None:
    # The GH workflow is retired to a manual workflow_dispatch break-glass path.
    # The weekly schedule was REMOVED from this workflow; it now lives in the Airflow DAG
    # (airflow/dags/map_prediction_retraining_dag.py). Assert that reality here.
    # The workflow lives in the monorepo's .github/ (one level above ml/).
    workflow_path = Path(__file__).resolve().parents[3] / ".github" / "workflows" / "map_prediction_retraining.yml"
    workflow = rj._load_yaml_or_json(workflow_path.read_text(encoding="utf-8"), str(workflow_path))
    workflow_on = workflow.get("on") or workflow.get(True)

    # The weekly cron was retired from GH Actions; schedule must NOT appear here.
    assert "schedule" not in workflow_on, (
        "GH workflow must not have a schedule trigger — cron moved to the Airflow DAG"
    )
    # The Airflow DAG that now owns the schedule must exist.
    airflow_dag_path = Path(__file__).resolve().parents[2] / "airflow" / "dags" / "map_prediction_retraining_dag.py"
    assert airflow_dag_path.exists(), f"Airflow retraining DAG not found at {airflow_dag_path}"
    airflow_dag_src = airflow_dag_path.read_text(encoding="utf-8")
    assert "schedule=" in airflow_dag_src, "Airflow DAG must declare a schedule= parameter"
    # Confirm a cron-shaped (5-field) schedule value exists in the DAG source — value-agnostic,
    # so the exact cron can change (e.g. 04:00→08:00) without breaking this test.
    assert re.search(r"""["']\s*\S+\s+\S+\s+\S+\s+\S+\s+\S+\s*["']""", airflow_dag_src), (
        "Airflow DAG must contain a quoted 5-field cron string (e.g. '0 4 * * 1')"
    )

    dispatch_inputs = workflow_on["workflow_dispatch"]["inputs"]
    assert dispatch_inputs["target"]["options"] == [
        "all_v2",
        "team_pick_unordered_v2",
        "team_pick_ordered_v2",
        "leftover_v2",
    ]
    assert dispatch_inputs["trigger_reason"]["options"] == [
        "backfill",
        "map_pool_change",
        "incident",
    ]
    run_step = next(
        step
        for step in workflow["jobs"]["retraining"]["steps"]
        if step["name"] == "Run scheduled retraining job"
    )
    assert "--target \"$RETRAIN_TARGET\"" in run_step["run"]
    assert "--trigger-reason \"$RETRAIN_TRIGGER_REASON\"" in run_step["run"]
    assert run_step["env"]["RETRAIN_TARGET"] == "${{ github.event_name == 'workflow_dispatch' && inputs.target || 'all_v2' }}"


def test_run_retraining_job_matrix_config_materializes_runs_without_empty_feature_args(
    tmp_path: Path,
    monkeypatch,
) -> None:
    config_path = (Path(__file__).resolve().parents[1] / "config" / "retraining_experiment_matrix.yaml").resolve()
    config = rj.load_retraining_config(str(config_path))
    config["reports"] = {
        "run_history_dir": str(tmp_path / "retraining_runs"),
        "experiment_matrix_summary_path": str(tmp_path / "experiment_matrix_summary.json"),
        "format_transfer_decision_report_path": str(tmp_path / "format_transfer_decision_report.json"),
        "format_transfer_decision_markdown_path": str(tmp_path / "format_transfer_decision_report.md"),
    }

    captured_commands: list[list[str]] = []
    captured_tags: list[dict[str, str]] = []

    def _fake_load_retraining_config(path: str) -> dict:
        assert Path(path).resolve() == config_path
        return config

    def _fake_execute_training_command(*, command: list[str], env: dict[str, str], cwd: Path) -> subprocess.CompletedProcess[str]:
        assert cwd == rj.REPO_ROOT
        assert "--include-features" not in command
        assert "--exclude-features" not in command
        assert env["MAP_MODEL_MLFLOW_EXPERIMENT_NAME"] == "cs_map_prediction_format_transfer_experiments"

        captured_commands.append(list(command))
        tags = json.loads(env["MAP_MODEL_MLFLOW_RUN_TAGS_JSON"])
        captured_tags.append(tags)

        output_dir = Path(command[command.index("--output-dir") + 1])
        reports_dir = Path(command[command.index("--reports-dir") + 1])
        target = command[command.index("--targets") + 1]
        model = command[command.index("--models") + 1]
        feature_profile = command[command.index("--feature-profile") + 1] if "--feature-profile" in command else "full"
        weighting_regime = command[command.index("--sample-weighting-regime") + 1]

        primary_metric_name = "multiclass_logloss"
        base_metric = {"logit": 0.42, "rf": 0.39, "gbt": 0.37}[model]
        primary_metric_value = base_metric - (0.01 if weighting_regime == "balanced_best_of" else 0.0)
        training_report = {
            "trained_at_utc": "2026-04-13T10:00:00Z",
            "train_view": "hltv_ml.v_map_prediction_training_features",
            "total_row_count": 1000,
            "feature_profile": {
                "base_profile": feature_profile,
                "feature_profile_hash": f"hash-{feature_profile}",
            },
            "sample_weighting": {
                "regime": weighting_regime,
            },
            "mlflow": {
                "enabled": True,
                "run_id": f"{target}-{model}-run",
                "run_name": f"{target}-{model}",
                "experiment_name": env["MAP_MODEL_MLFLOW_EXPERIMENT_NAME"],
            },
            "targets": {
                target: {
                    "target_spec": {"primary_metric": primary_metric_name},
                    "best_model": model,
                    "best_model_test_primary_metric": primary_metric_value,
                    "calibration": {"expected_calibration_error": 0.03},
                    "slice_metrics": {"best_of": {"metrics": {"Bo3": {"binary_logloss": primary_metric_value}}}},
                }
            },
        }
        (output_dir / "training_report.json").write_text(json.dumps(training_report), encoding="utf-8")
        (reports_dir / "training_metrics.json").write_text("{}", encoding="utf-8")
        return subprocess.CompletedProcess(command, 0, stdout="ok", stderr="")

    monkeypatch.setattr(rj, "load_retraining_config", _fake_load_retraining_config)
    monkeypatch.setattr(rj, "execute_training_command", _fake_execute_training_command)

    result = rj.run_retraining_job(config_path=str(config_path), run_id="matrix-smoke", skip_training=False)

    matrix_runs_dir = tmp_path / "retraining_runs" / "matrix-smoke" / "matrix_runs"
    first_combo_dir = sorted(matrix_runs_dir.iterdir())[0]
    summary_report = json.loads(Path(result["experiment_matrix_summary_path"]).read_text(encoding="utf-8"))
    decision_report = json.loads(Path(result["format_transfer_decision_report_path"]).read_text(encoding="utf-8"))

    assert len(captured_commands) == 60
    assert matrix_runs_dir.is_dir()
    assert (first_combo_dir / "training_artifacts" / "training_report.json").exists()
    assert (first_combo_dir / "training_reports").is_dir()
    assert set(captured_tags[0]) >= {"target", "model", "hparam_set", "hparams", "feature_profile", "weighting_regime"}
    assert captured_tags[0]["task_lineage"] == "map-prediction-format-transfer"
    assert captured_tags[0]["task_scope"] == "format_transfer_experiments"
    assert captured_tags[0]["source_train_view"] == "hltv_ml.v_map_prediction_training_features"
    assert captured_tags[0]["source_inference_required"] == "team1_hltv_id,team2_hltv_id,best_of"
    assert captured_tags[0]["source_inference_optional"] == "match_format"
    assert summary_report["matrix_definition"]["models"] == ["logit", "rf", "gbt"]
    assert summary_report["matrix_definition"]["weighting_regimes"] == ["uniform", "balanced_best_of"]
    assert summary_report["results"][0]["mlflow"]["experiment_name"] == "cs_map_prediction_format_transfer_experiments"
    assert summary_report["champions_by_target"]["leftover_v2"]["model"] == "gbt"
    assert summary_report["champions_by_target"]["leftover_v2"]["weighting_regime"] == "balanced_best_of"
    assert summary_report["champions_by_target"]["team_pick_ordered_v2"]["model"] == "gbt"
    assert summary_report["champions_by_target"]["team_pick_unordered_v2"]["model"] == "gbt"
    assert Path(result["format_transfer_decision_report_path"]).resolve() == (
        tmp_path / "format_transfer_decision_report.json"
    ).resolve()
    assert Path(result["format_transfer_decision_markdown_path"]).resolve() == (
        tmp_path / "format_transfer_decision_report.md"
    ).resolve()
    assert Path(result["format_transfer_decision_markdown_path"]).exists()
    assert decision_report["targets"]["leftover_v2"]["champion"]["combo_id"]


def _global_names_loaded(code: types.CodeType) -> set[str]:
    """Every name a code object (and its nested code objects) reads via LOAD_GLOBAL.

    Restricting to the LOAD_GLOBAL opcode (rather than the whole of
    ``co_names``) excludes attribute/method names, so what remains is exactly
    the set of module-global references that must resolve in the defining
    module's namespace at call time. Nested code objects (generator
    expressions, etc.) are walked recursively.
    """
    names: set[str] = set()
    for instr in dis.get_instructions(code):
        if instr.opname == "LOAD_GLOBAL":
            names.add(instr.argval)
    for const in code.co_consts:
        if isinstance(const, types.CodeType):
            names |= _global_names_loaded(const)
    return names


def test_orchestrator_global_reexports_are_complete() -> None:
    """Every global the package orchestrators load must resolve in the package namespace.

    Regression guard for the package split. ``run_retraining_job`` and
    ``run_experiment_matrix_job`` stay defined in ``retrain_job/__init__.py``,
    so every global name they reference -- including constants/helpers whose
    definitions moved into sibling modules (constants.py, plan.py, gates.py,
    bundle.py, ...) -- must be re-imported into ``__init__``'s namespace (the
    orchestrators' ``__globals__``). A missing re-export raises ``NameError``
    only on the live code path; because every ``run_retraining_job`` test is
    ``dry_run=True`` or the matrix path, the full non-dry/non-matrix branch had
    no coverage. This static guard pins ALL such gaps at once. It went red on
    the ``DEFAULT_V2_RELEASE_BUNDLE_DIR`` omission before the fix.
    """
    for orchestrator in (rj.run_retraining_job, rj.run_experiment_matrix_job):
        loaded = _global_names_loaded(orchestrator.__code__)
        missing = sorted(
            name
            for name in loaded
            if name not in rj.__dict__ and not hasattr(builtins, name)
        )
        assert not missing, (
            f"{orchestrator.__name__} references global name(s) absent from the "
            f"retrain_job package namespace (re-export gap): {missing}"
        )


def test_run_retraining_job_full_nondry_path_writes_v2_release_bundles(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Drive the real run_retraining_job on a non-dry, non-matrix config end-to-end.

    This exercises the branch the dry-run/matrix tests never reach: it runs past
    the v2-release-bundle-dir resolution (the line that referenced
    ``DEFAULT_V2_RELEASE_BUNDLE_DIR`` and raised ``NameError`` on the re-export
    gap) and writes the report bundles -- the exact path the live Airflow
    ``retrain`` DockerOperator runs (no ``--dry-run``). Only the heavy I/O
    helpers (config load + training subprocess) are stubbed; the merge /
    comparison / bundle builders and writers all execute for real.
    """
    source_config_path = (Path(__file__).resolve().parents[1] / "config" / "retraining.yaml").resolve()
    config = rj.load_retraining_config(str(source_config_path))
    config["reports"] = {
        "run_history_dir": str(tmp_path / "retraining_runs"),
        "model_card_path": str(tmp_path / "model_card.md"),
        "comparison_report_path": str(tmp_path / "challenger_vs_prod.json"),
        "v2_release_bundle_dir": str(tmp_path / "v2_release_bundles"),
    }
    # Keep the run hermetic: point the production baseline at a nonexistent file
    # so no real report is loaded and no repo path is written.
    config["baselines"] = {"production_training_report_path": str(tmp_path / "no_such_production_report.json")}

    config_path = tmp_path / "retraining.yaml"
    config_path.write_text(json.dumps(config), encoding="utf-8")

    def _fake_load_retraining_config(path: str) -> dict:
        assert Path(path).resolve() == config_path.resolve()
        return config

    def _fake_execute_training_command(*, command, env, cwd) -> subprocess.CompletedProcess:
        output_dir = Path(command[command.index("--output-dir") + 1])
        target = command[command.index("--targets") + 1]
        training_report = {
            "trained_at_utc": "2026-05-18T04:00:00Z",
            "train_view": f"hltv_ml.v_map_prediction_training_features__{target}",
            "total_row_count": 1000,
            "mlflow": {
                "enabled": True,
                "run_id": f"{target}-run",
                "run_name": f"map_prediction_train_{target}",
                "experiment_name": "cs_map_prediction_training",
            },
            "evaluation": {"protocol": "rolling_time_window_backtest"},
            "targets": {
                target: {
                    "target_spec": {"primary_metric": "binary_logloss"},
                    "best_model": "gbt",
                    "best_model_test_primary_metric": 0.38,
                    "calibration": {"expected_calibration_error": 0.03},
                    "rolling_backtest_fold_count": 3,
                    "rolling_backtest_windows": [{"train": 600, "test": 120}],
                    "slice_metrics": {"best_of": {"metrics": {"Bo3": {"binary_logloss": 0.38}}}},
                }
            },
        }
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "training_report.json").write_text(json.dumps(training_report), encoding="utf-8")
        return subprocess.CompletedProcess(command, 0, stdout="ok", stderr="")

    monkeypatch.setattr(rj, "load_retraining_config", _fake_load_retraining_config)
    monkeypatch.setattr(rj, "execute_training_command", _fake_execute_training_command)

    # Must NOT raise NameError at the v2-release-bundle-dir resolution.
    result = rj.run_retraining_job(
        config_path=str(config_path),
        run_id="full-nondry",
        skip_training=False,
        dry_run=False,
        target=rj.ALL_V2_TARGET_SELECTOR,
        trigger_reason="scheduled",
    )

    index_path = Path(result["v2_release_bundle_index_path"])
    assert index_path.exists()
    index = json.loads(index_path.read_text(encoding="utf-8"))
    assert set(index["targets"]) == set(rj.RELEASE_GATE_V2_TARGETS)
    # Each target's report_bundle.json is on disk -- what downstream parse_handoff reads.
    for target in rj.RELEASE_GATE_V2_TARGETS:
        assert (tmp_path / "v2_release_bundles" / target / "report_bundle.json").exists()
