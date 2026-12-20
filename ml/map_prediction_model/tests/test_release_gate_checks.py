from __future__ import annotations

import json
from pathlib import Path
import sys

import pytest


SCRIPT_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import check_release_gates as gates


def _base_training_report() -> dict:
    return {
        "targets": {
            "occurrence": {
                "target_spec": {"primary_metric": "binary_logloss"},
                "best_model": "rf",
                "models": [
                    {"model": "logit", "test": {"binary_logloss": 0.55}},
                    {"model": "rf", "test": {"binary_logloss": 0.50}},
                ],
            },
            "decider": {
                "target_spec": {"primary_metric": "multiclass_logloss"},
                "best_model": "rf",
                "models": [
                    {"model": "logit", "test": {"multiclass_logloss": 1.90}},
                    {"model": "rf", "test": {"multiclass_logloss": 1.80}},
                ],
            },
        },
        "data_quality": {
            "target_metrics": {
                "occurrence": {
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
                    }
                },
                "decider": {
                    "category_drift": {
                        "skipped": False,
                        "max_total_variation_distance": 0.25,
                        "max_new_category_rate": 0.05,
                        "columns": {
                            "candidate_map": {
                                "total_variation_distance": 0.11,
                                "new_category_rate": 0.00,
                            }
                        },
                    }
                },
            }
        },
    }


def _base_backtest_summary() -> dict:
    stable_temporal = {
        "eligible_month_count": 3,
        "stability_summary": {
            "status": "ok",
            "row_binary_logloss_range": 0.08,
            "max_adjacent_map_share_shift_tvd": 0.12,
        },
    }
    return {
        "targets": {
            "occurrence": {"temporal_stability": dict(stable_temporal)},
            "decider": {"temporal_stability": dict(stable_temporal)},
        }
    }


def _add_v2_target(report: dict, *, target: str, ece: float, max_error: float, version: str) -> None:
    report["targets"][target] = {
        "target_spec": {"primary_metric": "multiclass_logloss"},
        "best_model": "gbt",
        "models": [
            {"model": "logit", "test": {"multiclass_logloss": 0.45}},
            {"model": "gbt", "test": {"multiclass_logloss": 0.40}},
        ],
        "calibration": {
            "expected_calibration_error": ece,
            "max_calibration_error": max_error,
        },
        "mlflow_registration": {
            "registered_model_name": f"{target}_model",
            "registered_model_version": version,
            "model_uri": f"models:/{target}_model/{version}",
            "run_id": f"run-{target}",
        },
    }


def _v2_training_report(*, ece: float, max_error: float) -> dict:
    report = _base_training_report()
    report["reproducibility"] = {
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
    }
    _add_v2_target(report, target="leftover_v2", ece=ece, max_error=max_error, version="7")
    return report


def _all_v2_training_report(*, ece: float = 0.041, max_error: float = 0.18) -> dict:
    report = _v2_training_report(ece=ece, max_error=max_error)
    _add_v2_target(report, target="team_pick_unordered_v2", ece=ece, max_error=max_error, version="8")
    _add_v2_target(report, target="team_pick_ordered_v2", ece=ece, max_error=max_error, version="9")
    return report


def test_evaluate_release_gates_passes_when_benchmark_and_drift_pass() -> None:
    result = gates.evaluate_release_gates(
        training_report=_base_training_report(),
        backtest_summary=_base_backtest_summary(),
    )
    assert result["status"] == "pass"
    assert result["gates"]["benchmark"]["status"] == "pass"
    assert result["gates"]["drift"]["status"] == "pass"
    assert result["gates"]["temporal"]["status"] == "pass"
    assert not result["failures"]


def test_evaluate_release_gates_fails_on_benchmark_regression() -> None:
    report = _base_training_report()
    report["targets"]["occurrence"]["models"][1]["test"]["binary_logloss"] = 0.60

    result = gates.evaluate_release_gates(
        training_report=report,
        backtest_summary=_base_backtest_summary(),
    )
    assert result["status"] == "fail"
    assert result["gates"]["benchmark"]["status"] == "fail"
    assert "occurrence" in "\n".join(result["failures"])


def test_evaluate_release_gates_fails_on_drift_violation() -> None:
    report = _base_training_report()
    report["data_quality"]["target_metrics"]["decider"]["category_drift"]["columns"]["candidate_map"][
        "total_variation_distance"
    ] = 0.40

    result = gates.evaluate_release_gates(
        training_report=report,
        backtest_summary=_base_backtest_summary(),
    )
    assert result["status"] == "fail"
    assert result["gates"]["drift"]["status"] == "fail"
    assert "decider.candidate_map" in "\n".join(result["failures"])


def test_evaluate_release_gates_fails_on_joint_temporal_instability() -> None:
    backtest_summary = _base_backtest_summary()
    backtest_summary["targets"]["decider"]["temporal_stability"]["stability_summary"] = {
        "status": "ok",
        "row_binary_logloss_range": 0.32,
        "max_adjacent_map_share_shift_tvd": 0.41,
    }

    result = gates.evaluate_release_gates(
        training_report=_base_training_report(),
        backtest_summary=backtest_summary,
    )

    assert result["status"] == "fail"
    assert result["gates"]["temporal"]["status"] == "fail"
    assert "decider: temporal instability exceeded joint thresholds" in "\n".join(result["failures"])


def test_evaluate_release_gates_does_not_fail_sparse_temporal_history() -> None:
    backtest_summary = _base_backtest_summary()
    backtest_summary["targets"]["occurrence"]["temporal_stability"] = {
        "eligible_month_count": 2,
        "stability_summary": {"status": "insufficient_history"},
    }

    result = gates.evaluate_release_gates(
        training_report=_base_training_report(),
        backtest_summary=backtest_summary,
    )

    assert result["status"] == "pass"
    temporal_checks = result["gates"]["temporal"]["checks"]
    assert any(check["status"] == "insufficient_history" for check in temporal_checks)


def test_evaluate_release_gates_passes_v2_calibration_and_metadata_gate() -> None:
    result = gates.evaluate_release_gates(
        training_report=_v2_training_report(ece=0.041, max_error=0.18),
        backtest_summary=_base_backtest_summary(),
        v2_targets=["leftover_v2"],
        v2_calibration_thresholds={"leftover_v2": {"max_ece": 0.05, "max_max_error": 0.20}},
    )

    assert result["status"] == "pass"
    assert result["gates"]["v2_calibration"]["status"] == "pass"
    assert result["gates"]["v2_artifact_metadata"]["status"] == "pass"
    assert result["gates"]["v2_calibration"]["checks"][0]["max_max_error"] == 0.20


def test_evaluate_release_gates_includes_all_configured_v2_targets() -> None:
    result = gates.evaluate_release_gates(
        training_report=_all_v2_training_report(),
        backtest_summary=_base_backtest_summary(),
        v2_targets=list(gates.V2_TARGETS),
        v2_calibration_thresholds={
            target: {"max_ece": 0.05, "max_max_error": 0.20}
            for target in gates.V2_TARGETS
        },
    )

    assert result["status"] == "pass"
    assert {check["target"] for check in result["gates"]["v2_calibration"]["checks"]} == set(gates.V2_TARGETS)
    assert {check["target"] for check in result["gates"]["v2_artifact_metadata"]["checks"]} == set(gates.V2_TARGETS)


def test_evaluate_release_gates_fails_when_configured_v2_target_is_missing() -> None:
    result = gates.evaluate_release_gates(
        training_report=_v2_training_report(ece=0.041, max_error=0.18),
        backtest_summary=_base_backtest_summary(),
        v2_targets=list(gates.V2_TARGETS),
    )

    assert result["status"] == "fail"
    assert "Missing target payload: team_pick_unordered_v2" in "\n".join(result["failures"])
    assert "Missing target payload: team_pick_ordered_v2" in "\n".join(result["failures"])


def test_evaluate_release_gates_rejects_unknown_v2_gate_target() -> None:
    with pytest.raises(ValueError, match="Unsupported v2 release-gate target"):
        gates.evaluate_release_gates(
            training_report=_all_v2_training_report(),
            backtest_summary=_base_backtest_summary(),
            v2_targets=["leftover_v2", "ordered_matrix"],
        )


def test_evaluate_release_gates_fails_v2_calibration_max_error_violation() -> None:
    result = gates.evaluate_release_gates(
        training_report=_v2_training_report(ece=0.041, max_error=0.29),
        backtest_summary=_base_backtest_summary(),
        v2_targets=["leftover_v2"],
        v2_calibration_thresholds={"leftover_v2": {"max_ece": 0.05, "max_max_error": 0.20}},
    )

    assert result["status"] == "fail"
    assert result["gates"]["v2_calibration"]["status"] == "fail"
    assert "leftover_v2: calibration exceeds thresholds" in "\n".join(result["failures"])


def test_evaluate_release_gates_fails_v2_missing_reproducibility_metadata() -> None:
    report = _v2_training_report(ece=0.041, max_error=0.18)
    report.pop("reproducibility")

    result = gates.evaluate_release_gates(
        training_report=report,
        backtest_summary=_base_backtest_summary(),
        v2_targets=["leftover_v2"],
    )

    assert result["status"] == "fail"
    assert result["gates"]["v2_artifact_metadata"]["status"] == "fail"
    assert "Missing reproducibility.training_data fields" in "\n".join(result["failures"])


def test_main_writes_output_and_exits_nonzero_for_failed_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    report = _base_training_report()
    report["targets"]["decider"]["models"][1]["test"]["multiclass_logloss"] = 2.20
    backtest_summary = _base_backtest_summary()

    training_report_path = tmp_path / "training_report.json"
    backtest_summary_path = tmp_path / "backtest_summary.json"
    output_path = tmp_path / "release_gate_results.json"
    training_report_path.write_text(json.dumps(report), encoding="utf-8")
    backtest_summary_path.write_text(json.dumps(backtest_summary), encoding="utf-8")

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "check_release_gates.py",
            "--training-report",
            str(training_report_path),
            "--backtest-summary",
            str(backtest_summary_path),
            "--output",
            str(output_path),
        ],
    )

    with pytest.raises(SystemExit) as exc:
        gates.main()

    assert exc.value.code == 2
    payload = json.loads(output_path.read_text(encoding="utf-8"))
    assert payload["status"] == "fail"


# --- Popularity baseline gate -----------------------------------
def _baseline_comparison(*, baseline_name: str, model_metric: float, baseline_metric: float) -> dict:
    # Mirror train_map1_model.build_baseline_comparison output for lower-is-better metric.
    beats = model_metric < baseline_metric
    return {
        "baseline_name": baseline_name,
        "primary_metric": "multiclass_logloss",
        "model_metric": model_metric,
        "baseline_metric": baseline_metric,
        "beats_baseline": beats,
        "improvement_margin": baseline_metric - model_metric,
        "lower_is_better": True,
        "require_beat_baseline": False,
    }


def _backtest_summary_with_popularity(*, model_beats: bool) -> dict:
    summary = _base_backtest_summary()
    # model metric better (lower) than baseline iff model_beats.
    model_metric = 0.40 if model_beats else 0.60
    summary["targets"]["leftover_v2"] = {
        "baseline_comparisons": {
            "popularity_leftover": _baseline_comparison(
                baseline_name="popularity_leftover",
                model_metric=model_metric,
                baseline_metric=0.50,
            )
        }
    }
    summary["targets"]["team_pick_unordered_v2"] = {
        "baseline_comparisons": {
            "popularity_global": _baseline_comparison(
                baseline_name="popularity_global",
                model_metric=model_metric,
                baseline_metric=0.50,
            ),
            "popularity_team_role": _baseline_comparison(
                baseline_name="popularity_team_role",
                model_metric=model_metric,
                baseline_metric=0.50,
            ),
        }
    }
    return summary


def test_popularity_gate_records_delta_and_passes_when_model_beats() -> None:
    gate = gates.evaluate_popularity_baseline_gate(
        _backtest_summary_with_popularity(model_beats=True),
        target_names=["leftover_v2", "team_pick_unordered_v2"],
    )
    assert gate["status"] == "pass"
    assert len(gate["checks"]) == 3
    assert all(check["beats_baseline"] for check in gate["checks"])
    assert all(check["improvement_margin"] > 0 for check in gate["checks"])


def test_popularity_gate_surfaces_gap_without_failing_by_default() -> None:
    gate = gates.evaluate_popularity_baseline_gate(
        _backtest_summary_with_popularity(model_beats=False),
        target_names=["leftover_v2"],
    )
    # Default: report-only. Gap surfaced as below_baseline + informational, not a failure.
    assert gate["status"] == "pass"
    assert gate["failures"] == []
    assert gate["checks"][0]["status"] == "below_baseline"
    assert gate["checks"][0]["improvement_margin"] < 0
    assert any("did not beat" in msg for msg in gate["informational"])


def test_popularity_gate_fails_when_require_beat_set() -> None:
    gate = gates.evaluate_popularity_baseline_gate(
        _backtest_summary_with_popularity(model_beats=False),
        target_names=["leftover_v2"],
        require_beat=True,
    )
    assert gate["status"] == "fail"
    assert any("did not beat" in msg for msg in gate["failures"])
    assert gate["checks"][0]["status"] == "fail"


def test_release_gates_include_popularity_gate_and_honor_require_beat() -> None:
    report = _all_v2_training_report()
    backtest = _backtest_summary_with_popularity(model_beats=False)

    # Default: popularity shortfall does not fail the overall release gate.
    result = gates.evaluate_release_gates(
        training_report=report,
        backtest_summary=backtest,
        v2_targets=list(gates.V2_TARGETS),
        v2_calibration_thresholds={t: {"max_ece": 0.05, "max_max_error": 0.20} for t in gates.V2_TARGETS},
    )
    assert "popularity_baseline" in result["gates"]
    assert result["gates"]["popularity_baseline"]["status"] == "pass"

    # require_beat -> the shortfall fails the overall gate.
    result_strict = gates.evaluate_release_gates(
        training_report=report,
        backtest_summary=backtest,
        v2_targets=list(gates.V2_TARGETS),
        v2_calibration_thresholds={t: {"max_ece": 0.05, "max_max_error": 0.20} for t in gates.V2_TARGETS},
        require_beat_popularity_baseline=True,
    )
    assert result_strict["gates"]["popularity_baseline"]["status"] == "fail"
    assert result_strict["status"] == "fail"


def test_popularity_gate_handles_missing_backtest_summary() -> None:
    gate = gates.evaluate_popularity_baseline_gate(None, target_names=list(gates.V2_TARGETS))
    assert gate["status"] == "pass"
    assert gate["failures"] == []
