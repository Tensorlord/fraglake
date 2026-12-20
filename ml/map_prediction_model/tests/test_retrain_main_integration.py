"""Phase B integration tests (H2, S1) driving the real ``main()``.

These reuse the hermetic golden harness (``test_train_map1_main_golden``) — the
existing ``--training-frame-parquet`` bypass + a recording MLflow tracker double
+ monkeypatched veto-profile loaders — so there is NO database, NO real MLflow,
and only a tiny synthetic in-memory frame is fit. Machine-safe by construction.
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Dict, List

import pytest

_TESTS_DIR = Path(__file__).resolve().parent
if str(_TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(_TESTS_DIR))

import test_train_map1_main_golden as golden  # noqa: E402

tmm = golden.tmm


def _fold_train_nodes(report: Dict[str, Any], target: str = "occurrence") -> List[Any]:
    """Every per-fold backtest ``train`` node for the (single) model in the report."""
    models = report["targets"][target]["models"]
    nodes: List[Any] = []
    for model in models:
        for fold in model["backtest"]["fold_metrics"]:
            nodes.append(fold["train"])
    return nodes


def _selection_fingerprint(report: Dict[str, Any], target: str = "occurrence") -> Dict[str, Any]:
    """The model-selection + TEST-side surface that H2 must leave byte-identical."""
    node = report["targets"][target]
    models = node["models"]
    return {
        "best_model": node["best_model"],
        "best_model_test_primary_metric": node["best_model_test_primary_metric"],
        "aggregate_tests": [m["backtest"]["aggregate_test"] for m in models],
        "fold_tests": [
            [f["test"] for f in m["backtest"]["fold_metrics"]] for m in models
        ],
    }


def test_h2_report_reversible_and_selection_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end proof of the H2 gate through the real training pipeline:

    * With the flag OFF (default) every per-fold backtest ``train`` node is
      absent (None).
    * With the flag ON every per-fold ``train`` node is present (a dict) — i.e.
      the prior report is restored exactly.
    * Across BOTH runs the model-selection + TEST-side surface (best_model,
      best_model_test_primary_metric, per-fold + aggregate TEST metrics) is
      byte-identical: only the report-only train diagnostics differ.
    """
    # Default is OFF.
    assert tmm.COMPUTE_BACKTEST_TRAIN_METRICS is False

    # --- Run 1: default (OFF) ---
    report_off, _ = golden._run_main_and_collect(tmp_path / "off", monkeypatch)
    off_train_nodes = _fold_train_nodes(report_off)
    assert off_train_nodes, "expected at least one per-fold train node"
    assert all(node is None for node in off_train_nodes), off_train_nodes

    # --- Run 2: flag ON (restores the prior report) ---
    monkeypatch.setattr(tmm, "COMPUTE_BACKTEST_TRAIN_METRICS", True)
    report_on, _ = golden._run_main_and_collect(tmp_path / "on", monkeypatch)
    on_train_nodes = _fold_train_nodes(report_on)
    assert on_train_nodes and all(isinstance(node, dict) for node in on_train_nodes), on_train_nodes
    # Each restored train node carries the same binary-metric keys as the test node.
    for node in on_train_nodes:
        assert "binary_logloss" in node

    # --- Selection + TEST-side surface identical across OFF and ON ---
    assert _selection_fingerprint(report_off) == _selection_fingerprint(report_on)


# ---------------------------------------------------------------------------
# S1 — full-fit only the WINNING family.
# ---------------------------------------------------------------------------
def _run_two_model_main(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Dict[str, Any], Path, List[str]]:
    """Run the real main() with TWO model families (logit + rf) over the hermetic
    synthetic occurrence frame, spying on train_full_model to record which family
    is actually full-fit. Returns (report, output_dir, full_fit_model_names)."""
    import json

    tmp_path.mkdir(parents=True, exist_ok=True)
    output_dir = tmp_path / "artifacts"
    reports_dir = tmp_path / "reports"
    parquet_path = tmp_path / "train.parquet"

    golden._build_occurrence_training_frame().to_parquet(parquet_path, index=False)

    full_fit_model_names: List[str] = []
    real_train_full_model = tmm.train_full_model

    def _spy_train_full_model(*args: Any, **kwargs: Any):
        full_fit_model_names.append(str(kwargs.get("model_name", args[0] if args else "")))
        return real_train_full_model(*args, **kwargs)

    monkeypatch.setattr(tmm, "MlflowTracker", golden._RecordingTracker)
    monkeypatch.setattr(
        tmm,
        "load_veto_action_profile",
        lambda db_url: __import__("pandas").DataFrame(
            {"action_type_l": ["removed", "picked", "left_over"], "rows": [10, 10, 10]}
        ),
    )
    monkeypatch.setattr(
        tmm,
        "load_veto_format_audit_profile",
        lambda db_url: __import__("pandas").DataFrame(
            columns=[
                "match_key", "best_of", "match_format", "veto_step_count", "ban_step_count",
                "pick_step_count", "leftover_step_count", "malformed_step_count",
                "observed_action_template", "expected_action_template", "exclusion_reason",
                "is_trainable_veto_match",
            ]
        ),
    )
    monkeypatch.setattr(tmm, "train_full_model", _spy_train_full_model)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "train_map1_model.py",
            "--db-url", "postgresql://map_model_train_rw@localhost/fake_unused_db",
            "--training-frame-parquet", str(parquet_path),
            "--output-dir", str(output_dir),
            "--reports-dir", str(reports_dir),
            "--targets", "occurrence",
            "--models", "logit,rf",
            "--test-fraction", "0.2",
            "--min-test-matches", "5",
            "--backtest-train-window-matches", "20",
            "--backtest-test-window-matches", "10",
            "--backtest-stride-matches", "10",
            "--backtest-min-train-matches", "10",
            "--backtest-min-test-matches", "5",
            "--slice-min-samples", "5",
            "--calibration-bins", "5",
        ],
    )

    tmm.main()
    report = json.loads((output_dir / "training_report.json").read_text(encoding="utf-8"))
    return report, output_dir, full_fit_model_names


def _winner_from_test_nodes(report: Dict[str, Any], target: str = "occurrence") -> str:
    """Independently recompute the winner purely from the rolling-backtest TEST
    nodes (lowest binary_logloss), to prove selection is TEST-driven and does not
    depend on any full-fit output that S1 removed."""
    node = report["targets"][target]
    metric = node["target_spec"]["primary_metric"]
    ranked = sorted(
        node["models"],
        key=lambda m: float(m["backtest"]["aggregate_test"][metric]),
    )
    return str(ranked[0]["model"])


def test_s1_full_fits_only_the_winning_family(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    report, output_dir, full_fit_model_names = _run_two_model_main(tmp_path, monkeypatch)

    node = report["targets"]["occurrence"]
    best_model = str(node["best_model"])
    model_keys = [str(m["model"]) for m in node["models"]]
    assert set(model_keys) == {"logit", "rf"}, model_keys
    loser_keys = [k for k in model_keys if k != best_model]
    assert loser_keys, "test requires at least one loser family"

    # (1) The winner selected in the report matches the TEST-node-only winner:
    # dropping loser full-fits did not change selection.
    assert best_model == _winner_from_test_nodes(report)

    # (2) train_full_model was called EXACTLY once — only the winning family was
    # full-fit (previously it was called once per family).
    assert full_fit_model_names == [best_model], full_fit_model_names

    # (3) Artifacts: the winner candidate + the best model exist; loser candidate
    # artifacts (and their metadata) are absent.
    assert (output_dir / f"map_model_occurrence_{best_model}.joblib").exists()
    assert (output_dir / "map_model_occurrence_best.joblib").exists()
    for loser in loser_keys:
        assert not (output_dir / f"map_model_occurrence_{loser}.joblib").exists()
        assert not (output_dir / f"map_model_occurrence_{loser}.metadata.json").exists()

    # (4) Report contract: the winner keeps its full_train node + feature_info; the
    # losers' full_train node stays None and their feature_info entry is gone. Their
    # backtest TEST metrics remain (model comparison preserved).
    models_by_key = {str(m["model"]): m for m in node["models"]}
    assert isinstance(models_by_key[best_model]["train"], dict)
    for loser in loser_keys:
        assert models_by_key[loser]["train"] is None
        assert models_by_key[loser]["backtest"]["aggregate_test"]  # TEST metrics kept
    assert set(node["feature_info"].keys()) == {best_model}
