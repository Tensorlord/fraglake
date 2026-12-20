"""P0.5 characterization golden for train_map1_model.main().

P0 plan: this golden pins TODAY's behavior of
main() so that the upcoming behavior-preserving refactors (wrap the
training body in try/finally; decompose main() into phase functions)
have a regression net. It intentionally does NOT touch main() itself.

The golden asserts two things about a real, in-process main() invocation:

1. The STRUCTURE (keys, nesting, value TYPES, and list lengths) of the
   emitted ``training_report.json`` -- not float-exact metric values, which
   legitimately vary run to run (model fits, calibration, backtest metrics).
   Every scalar leaf is replaced by its Python type name before comparison,
   so the golden is sensitive to a changed report shape (renamed/added/
   removed keys, a list becoming a dict, a fold count changing, etc.) but
   tolerant of float noise, timestamps, and other legitimately-varying
   scalar content.
2. The MLflow tracker CALL SEQUENCE (method name + argument shape, e.g.
   sorted param/metric keys, artifact_path, prefix) recorded by a tracker
   double substituted for ``train_map1_model.MlflowTracker``. This pins the
   ORDER and SHAPE of tracker interactions across the training run.

Hermetic-by-construction:
  * No real MLflow / DB execution. ``train_map1_model.MlflowTracker`` is
    replaced by an in-process recording double (``_RecordingTracker``); it
    never imports or touches the real ``mlflow`` package.
  * No real DB query. The training frame is supplied via the EXISTING
    ``--training-frame-parquet`` bypass path (see
    ``tests/test_materialized_veto_training.py::test_load_training_frame_reads_parquet``
    for the same mechanism already exercised elsewhere in this suite) using
    a small in-memory synthetic frame (mirrors the
    ``tests/test_evaluation.py::_synthetic_training_frame`` pattern already
    used in this test dir) -- this is the smallest existing fixture PATH for
    driving main() without a live Postgres/MLflow dependency.
  * The two remaining DB-touching helpers invoked by the global data-quality
    gates (``load_veto_action_profile`` / ``load_veto_format_audit_profile``)
    are monkeypatched to return small deterministic in-memory frames.
  * A single target ("occurrence") and a single fast model ("logit") are
    requested to keep the run fast and the report shape minimal.

This test does NOT modify main() and does NOT
modify any existing test/fixture file.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import train_map1_model as tmm  # noqa: E402

GOLDEN_PATH = Path(__file__).resolve().parent / "fixtures" / "train_map1_main_golden.json"

N_MATCHES = 50
CANDIDATE_MAPS = ("Nuke", "Mirage", "Inferno")

# Per-row random feature columns required by the DEFAULT scoring contract
# (hltv_ml.f_map_prediction_scoring_features, see
# 05_map_prediction_scoring_function_alias.sql). resolve_feature_contract()
# requires every scoring-schema column to be present in the training frame.
_XY_RATE_FEATURES = (
    "ban_rate_all",
    "pick_rate_all",
    "first_ban_rate_all",
    "second_ban_rate_all",
    "first_pick_rate_all",
    "avg_ban_sequence_all",
    "avg_pick_sequence_all",
    "ban_rate_90d",
    "pick_rate_90d",
    "series_wr_when_map_played_all",
    "series_wr_when_map_played_180d",
    "win_rate_30d",
    "win_rate_90d",
    "days_since_last_match",
)


def _build_occurrence_training_frame(n_matches: int = N_MATCHES) -> pd.DataFrame:
    """Smallest synthetic in-memory frame that satisfies the default scoring
    contract for the 'occurrence' target, fed to main() via the existing
    --training-frame-parquet bypass (no real DB/view query).

    Match timestamps are anchored close to "now" (within minutes) rather than
    spread across many days: the freshness data-quality gate compares the
    latest match_datetime to the real wall-clock "now" (main() does not
    thread a fixed reference time through to it), and a tight window keeps
    the temporal-stability month-bucketing deterministic (single month)
    instead of depending on where in the calendar month the test happens to
    run.
    """
    rng = np.random.default_rng(20260707)
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    rows: list[dict[str, Any]] = []
    for i in range(n_matches):
        match_key = f"golden_m_{i:03d}"
        match_dt = now - pd.Timedelta(minutes=3 * (n_matches - 1 - i) + 1)
        best_of = [1, 3, 5][i % 3]
        match_format = "LAN" if i % 2 == 0 else "Online"
        team_x = 1000 + (i % 20)
        team_y = 2000 + (i % 25)
        positive_idx = i % len(CANDIDATE_MAPS)
        for j, candidate_map in enumerate(CANDIDATE_MAPS):
            row: dict[str, Any] = {
                "match_key": match_key,
                "match_datetime": match_dt,
                "best_of": best_of,
                "match_format": match_format,
                "team_x_hltv_id": team_x,
                "team_y_hltv_id": team_y,
                "candidate_map": candidate_map,
                "is_map_occurrence_label": 1 if j == positive_idx else 0,
            }
            for prefix in ("x_", "y_"):
                for feat in _XY_RATE_FEATURES:
                    row[f"{prefix}{feat}"] = float(rng.uniform(0.0, 1.0))
            row["x_rank_asof"] = int(rng.integers(1, 40))
            row["y_rank_asof"] = int(rng.integers(1, 40))
            row["rank_diff_x_minus_y"] = row["x_rank_asof"] - row["y_rank_asof"]
            row["x_points_asof"] = int(rng.integers(0, 5000))
            row["y_points_asof"] = int(rng.integers(0, 5000))
            row["points_diff_x_minus_y"] = row["x_points_asof"] - row["y_points_asof"]
            row["h2h_match_count_all"] = int(rng.integers(0, 10))
            row["h2h_x_win_rate_all"] = float(rng.uniform(0.0, 1.0))
            row["h2h_candidate_map_count_all"] = int(rng.integers(0, 5))
            row["h2h_x_win_rate_candidate_map_all"] = float(rng.uniform(0.0, 1.0))
            row["x_pick_minus_y_ban_all"] = float(rng.uniform(-1.0, 1.0))
            row["y_pick_minus_x_ban_all"] = float(rng.uniform(-1.0, 1.0))
            row["x_avg_pick_sequence_minus_y_avg_pick_sequence"] = float(rng.uniform(-1.0, 1.0))
            row["x_avg_ban_sequence_minus_y_avg_ban_sequence"] = float(rng.uniform(-1.0, 1.0))
            row["x_series_wr_minus_y_series_wr_when_map_played_all"] = float(rng.uniform(-1.0, 1.0))
            row["x_win_rate_30d_minus_y_win_rate_30d"] = float(rng.uniform(-1.0, 1.0))
            rows.append(row)
    return pd.DataFrame(rows)


class _RecordingTracker:
    """Tracker double substituted for train_map1_model.MlflowTracker.

    Records the ordered sequence of tracker interactions (method + argument
    shape) without touching a real MLflow backend. ``enabled`` is fixed to
    False so main()'s ``tracker.enabled``-gated branches (model registration)
    are skipped deterministically, independent of the mlflow.yaml config
    content.
    """

    def __init__(self, config: Any, run_name: str, run_tags: Any = None) -> None:
        self.config = config
        self.enabled = False
        self.run_id = "golden-run-id"
        self.calls: list[dict[str, Any]] = []
        self.calls.append(
            {
                "method": "__init__",
                "run_tags_keys": sorted(dict(run_tags or {}).keys()),
            }
        )

    def log_params(self, params: Any) -> None:
        self.calls.append({"method": "log_params", "keys": sorted(params.keys())})

    def set_tags(self, tags: Any) -> None:
        self.calls.append({"method": "set_tags", "keys": sorted(tags.keys())})

    def log_metrics(self, metrics: Any, prefix: str = "") -> None:
        self.calls.append({"method": "log_metrics", "prefix": prefix, "keys": sorted(metrics.keys())})

    def log_artifact(self, local_path: str, artifact_path: str | None = None) -> None:
        self.calls.append(
            {
                "method": "log_artifact",
                "artifact_path": artifact_path,
                "filename": Path(local_path).name,
            }
        )

    def register_model(
        self,
        *,
        model: Any,
        target: str,
        artifact_path: str,
        registered_model_name: str,
        version_tags: Any = None,
    ) -> dict:
        self.calls.append(
            {
                "method": "register_model",
                "target": target,
                "artifact_path": artifact_path,
                "registered_model_name": registered_model_name,
            }
        )
        return {}

    def close(self, status: str = "FINISHED") -> None:
        self.calls.append({"method": "close", "status": status})


# --- Date-invariant blinding of temporal_stability -----
#
# evaluation.compute_temporal_stability_diagnostics() buckets prediction
# rows by literal calendar month ("YYYY-MM") and picks a stability_summary
# BRANCH based on how many distinct months turned up eligible. Both of
# those are legitimate, intentional RUNTIME DATA that varies with the
# wall-clock date the test happens to execute on (main() computes "now"
# internally; nothing in this test can pin it):
#   * `months` is keyed by the actual calendar month(s) observed, and can
#     have 1 or 2 entries depending on whether the synthetic frame's tight
#     time window straddles a UTC month boundary.
#   * `skipped_months` / `month_over_month_map_share_shift` cardinality
#     (0 vs 1+ entries) is likewise a direct function of that boundary
#     straddle.
#   * `stability_summary.status` is "insufficient_history" with <2 eligible
#     months (the overwhelming common case) or "ok" (a 10-key payload) with
#     >=2 -- a different branch, not just different values.
#
# If `_shape()` fingerprinted these verbatim, the golden would depend on
# WHEN in the calendar it was generated / re-run (self-destructs across a
# month boundary, and even flips within the same month near a boundary
# straddle). `_canonicalize_temporal_stability()` below blinds exactly
# those three calendar-driven axes -- but only after verifying every
# present entry conforms EXACTLY to one of the known-good shapes, so any
# OTHER structural change (an added/removed/retyped field anywhere in this
# subtree, or a stability_summary branch nobody has ever seen) still shows
# up as a distinct, unblinded value that fails the golden comparison.

_CANDIDATE_MAP_SHARE_SHAPE = {"Inferno": "float", "Mirage": "float", "Nuke": "float"}

_TEMPORAL_MONTH_ENTRY_SHAPE = {
    "actual_positive_map_share": _CANDIDATE_MAP_SHARE_SHAPE,
    "average_precision": "float",
    "binary_logloss": "float",
    "map_share_prediction_gap_tvd": "float",
    "positive_rate": "float",
    "predicted_positive_map_share": _CANDIDATE_MAP_SHARE_SHAPE,
    "roc_auc": "float",
    "row_brier": "float",
    "row_count": "float",
}
# A month entry gains `prior_month_map_share_shift_tvd` iff it is not the
# chronologically-first eligible month -- itself a boundary-straddle
# artifact, so both variants are accepted.
_TEMPORAL_MONTH_ENTRY_SHAPE_WITH_PRIOR = {
    **_TEMPORAL_MONTH_ENTRY_SHAPE,
    "prior_month_map_share_shift_tvd": "float",
}
_TEMPORAL_SKIPPED_MONTH_ENTRY_SHAPE = {"month": "str", "row_count": "int", "reason": "str"}
_TEMPORAL_MONTH_OVER_MONTH_ENTRY_SHAPE = {
    "from_month": "str",
    "to_month": "str",
    "map_share_shift_tvd": "float",
}
_TEMPORAL_STABILITY_SUMMARY_SHAPES = {
    "ok": {
        "status": "str",
        "row_binary_logloss_mean": "float",
        "row_binary_logloss_std": "float",
        "row_binary_logloss_range": "float",
        "row_brier_mean": "float",
        "row_brier_std": "float",
        "row_brier_range": "float",
        "mean_map_share_prediction_gap_tvd": "float",
        "max_map_share_prediction_gap_tvd": "float",
        "mean_adjacent_map_share_shift_tvd": "float",
        "max_adjacent_map_share_shift_tvd": "float",
    },
    "insufficient_history": {"status": "str", "reason": "str"},
}


def _canonicalize_temporal_stability(node: Any) -> Any:
    """Blind the calendar-month-driven axes of a `temporal_stability` report
    node while remaining fully sensitive to every other structural change
    in it. See the block comment above for the full rationale.

    Each of `months` / `skipped_months` / `month_over_month_map_share_shift`
    / `stability_summary` is only replaced by a fixed `"<BLINDED:...>"`
    sentinel when every entry present conforms EXACTLY to a known-good
    shape; otherwise it falls through to the normal (calendar-sensitive)
    `_shape()` output, which will differ from the golden's blinded
    sentinel and correctly fail the comparison.
    """
    if not isinstance(node, dict):
        return _shape(node)

    result: dict[str, Any] = {}
    for key in sorted(node.keys(), key=str):
        value = node[key]
        if (
            key == "months"
            and isinstance(value, dict)
            and all(
                _shape(v) in (_TEMPORAL_MONTH_ENTRY_SHAPE, _TEMPORAL_MONTH_ENTRY_SHAPE_WITH_PRIOR)
                for v in value.values()
            )
        ):
            result[key] = "<BLINDED:months>"
        elif (
            key == "skipped_months"
            and isinstance(value, list)
            and all(_shape(v) == _TEMPORAL_SKIPPED_MONTH_ENTRY_SHAPE for v in value)
        ):
            result[key] = "<BLINDED:skipped_months>"
        elif (
            key == "month_over_month_map_share_shift"
            and isinstance(value, list)
            and all(_shape(v) == _TEMPORAL_MONTH_OVER_MONTH_ENTRY_SHAPE for v in value)
        ):
            result[key] = "<BLINDED:month_over_month_map_share_shift>"
        elif (
            key == "stability_summary"
            and isinstance(value, dict)
            and isinstance(value.get("status"), str)
            and _TEMPORAL_STABILITY_SUMMARY_SHAPES.get(value["status"]) == _shape(value)
        ):
            result[key] = "<BLINDED:stability_summary>"
        else:
            result[key] = _shape(value)
    return result


def _shape(value: Any) -> Any:
    """Recursively replace scalar leaves with their type name, preserving
    dict keys (sorted) and list length/order.

    This yields a STRUCTURE-only fingerprint: sensitive to a changed key
    set, changed nesting, a list<->dict/scalar swap, or a changed list
    length, but blind to the exact float/int/str value carried by any
    single leaf (timestamps, metric values, hashes, run ids, etc.).

    EXCEPTION: any dict value found under a literal key named
    "temporal_stability" is routed through `_canonicalize_temporal_stability()`
    instead, which additionally blinds the calendar-month-driven axes of
    that specific subtree (see the block comment above) so the golden is
    invariant to the wall-clock date/time the test runs at.
    """
    if isinstance(value, dict):
        return {
            str(k): (
                _canonicalize_temporal_stability(value[k])
                if str(k) == "temporal_stability"
                else _shape(value[k])
            )
            for k in sorted(value.keys(), key=str)
        }
    if isinstance(value, list):
        return [_shape(v) for v in value]
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "str"
    return type(value).__name__


def _run_main_and_collect(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[dict, list[dict]]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    output_dir = tmp_path / "artifacts"
    reports_dir = tmp_path / "reports"
    parquet_path = tmp_path / "train.parquet"

    df = _build_occurrence_training_frame()
    df.to_parquet(parquet_path, index=False)

    tracker_holder: dict[str, _RecordingTracker] = {}

    def _tracker_factory(*args: Any, **kwargs: Any) -> _RecordingTracker:
        tracker = _RecordingTracker(*args, **kwargs)
        tracker_holder["tracker"] = tracker
        return tracker

    def _fake_veto_action_profile(db_url: str) -> pd.DataFrame:
        return pd.DataFrame({"action_type_l": ["removed", "picked", "left_over"], "rows": [10, 10, 10]})

    def _fake_veto_format_audit_profile(db_url: str) -> pd.DataFrame:
        columns = [
            "match_key",
            "best_of",
            "match_format",
            "veto_step_count",
            "ban_step_count",
            "pick_step_count",
            "leftover_step_count",
            "malformed_step_count",
            "observed_action_template",
            "expected_action_template",
            "exclusion_reason",
            "is_trainable_veto_match",
        ]
        return pd.DataFrame(columns=columns)

    monkeypatch.setattr(tmm, "MlflowTracker", _tracker_factory)
    monkeypatch.setattr(tmm, "load_veto_action_profile", _fake_veto_action_profile)
    monkeypatch.setattr(tmm, "load_veto_format_audit_profile", _fake_veto_format_audit_profile)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "train_map1_model.py",
            "--db-url",
            "postgresql://map_model_train_rw@localhost/fake_unused_db",
            "--training-frame-parquet",
            str(parquet_path),
            "--output-dir",
            str(output_dir),
            "--reports-dir",
            str(reports_dir),
            "--targets",
            "occurrence",
            "--models",
            "logit",
            "--test-fraction",
            "0.2",
            "--min-test-matches",
            "5",
            "--backtest-train-window-matches",
            "20",
            "--backtest-test-window-matches",
            "10",
            "--backtest-stride-matches",
            "10",
            "--backtest-min-train-matches",
            "10",
            "--backtest-min-test-matches",
            "5",
            "--slice-min-samples",
            "5",
            "--calibration-bins",
            "5",
        ],
    )

    tmm.main()

    report_path = output_dir / "training_report.json"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    tracker = tracker_holder["tracker"]
    return report, tracker.calls


def test_main_training_report_shape_and_tracker_sequence_golden(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # NOTE (relevant to the main() decomposition): this golden does NOT exercise the
    # `register_model` branch. `_RecordingTracker.enabled` is hard-pinned to
    # False (see its docstring above) specifically so main()'s
    # `tracker.enabled`-gated registration branch never fires -- that keeps
    # this golden deterministic, but it also means a green run here says
    # nothing about the shape/call-sequence of model registration. Do not
    # read a passing golden as coverage of that branch.
    report, tracker_calls = _run_main_and_collect(tmp_path, monkeypatch)

    golden = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))

    report_shape = _shape(report)
    assert report_shape == golden["training_report_shape"], (
        "training_report.json STRUCTURE (keys/shape) drifted from the P0.5 golden. "
        "If this is an intentional refactor, regenerate "
        "tests/fixtures/train_map1_main_golden.json and review the diff carefully."
    )

    assert tracker_calls == golden["tracker_calls"], (
        "MLflow tracker call SEQUENCE drifted from the P0.5 golden. "
        "If this is an intentional refactor, regenerate "
        "tests/fixtures/train_map1_main_golden.json and review the diff carefully."
    )


def test_main_training_report_shape_is_reproducible_across_two_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same-process determinism guard: two independent main() invocations
    against equivalent fixtures/config must yield an identical report SHAPE
    and tracker call sequence (modulo the timestamp/hash/float leaves that
    _shape() already blinds out)."""
    report_a, calls_a = _run_main_and_collect(tmp_path / "run_a", monkeypatch)
    report_b, calls_b = _run_main_and_collect(tmp_path / "run_b", monkeypatch)

    assert _shape(report_a) == _shape(report_b)
    assert calls_a == calls_b
