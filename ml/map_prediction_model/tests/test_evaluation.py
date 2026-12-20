from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import evaluation as ev


def _synthetic_training_frame(match_count: int = 48) -> pd.DataFrame:
    rows = []
    base = pd.Timestamp("2025-01-01 12:00:00")
    maps = ["Nuke", "Mirage", "Inferno"]
    for i in range(match_count):
        match_key = f"m_{i:03d}"
        match_dt = base + pd.Timedelta(days=i)
        best_of = [1, 3, 5][i % 3]
        match_format = "LAN" if i % 2 == 0 else "Online"
        x_rank = (i % 40) + 1
        y_rank = ((i + 7) % 60) + 1
        positive_idx = i % len(maps)
        for j, candidate_map in enumerate(maps):
            rows.append(
                {
                    "match_key": match_key,
                    "match_datetime": match_dt,
                    "candidate_map": candidate_map,
                    "best_of": best_of,
                    "match_format": match_format,
                    "x_rank_asof": x_rank,
                    "y_rank_asof": y_rank,
                    "is_map_occurrence_label": 1 if j == positive_idx else 0,
                }
            )
    return pd.DataFrame(rows)


def test_build_rolling_backtest_folds_and_split_frame() -> None:
    df = _synthetic_training_frame()
    folds = ev.build_rolling_backtest_folds(
        df,
        group_col="match_key",
        time_col="match_datetime",
        config=ev.RollingWindowConfig(
            train_window_matches=16,
            test_window_matches=8,
            stride_matches=8,
            min_train_matches=12,
            min_test_matches=6,
        ),
    )

    assert len(folds) >= 2
    assert folds[0].train_match_count == 16
    assert folds[0].test_match_count == 8

    split = ev.split_frame_by_fold(df, group_col="match_key", fold=folds[0])
    assert split["train_df"]["match_key"].nunique() == 16
    assert split["test_df"]["match_key"].nunique() == 8


def test_compute_slice_metrics_and_calibration() -> None:
    df = _synthetic_training_frame(match_count=60)
    probs = np.linspace(0.05, 0.95, len(df))
    pred_rows = df.rename(columns={"is_map_occurrence_label": "y_true"}).copy()
    pred_rows["y_prob"] = probs

    slices = ev.compute_slice_metrics(pred_rows, min_samples_per_slice=20)
    assert "Bo1" in slices["best_of"]["metrics"]
    assert "LAN" in slices["match_format"]["metrics"]
    assert "Nuke" in slices["candidate_map"]["metrics"]
    assert len(slices["team_tier"]["metrics"]) >= 1
    assert slices["best_of"]["metrics"]["Bo1"]["row_count"] > 0
    assert slices["best_of"]["metrics"]["Bo1"]["positive_count"] >= 0
    assert 0.0 <= slices["best_of"]["metrics"]["Bo1"]["positive_rate"] <= 1.0

    calibration = ev.compute_calibration_metrics(
        pred_rows["y_true"].to_numpy(dtype=int),
        pred_rows["y_prob"].to_numpy(dtype=float),
        n_bins=10,
    )
    assert calibration["bin_count"] == 10
    assert 0.0 <= calibration["expected_calibration_error"] <= 1.0
    assert len(calibration["bins"]) == 10


def test_compute_slice_metrics_supports_extra_dimensions() -> None:
    df = _synthetic_training_frame(match_count=60)
    probs = np.linspace(0.05, 0.95, len(df))
    pred_rows = df.rename(columns={"is_map_occurrence_label": "y_true"}).copy()
    pred_rows["y_prob"] = probs
    pred_rows["team_role"] = np.where(np.arange(len(pred_rows)) % 2 == 0, "team_x", "team_y")

    slices = ev.compute_slice_metrics(
        pred_rows,
        min_samples_per_slice=20,
        extra_dimensions={"team_role": "team_role"},
    )

    assert sorted(slices["team_role"]["metrics"]) == ["team_x", "team_y"]


def test_write_backtest_artifacts(tmp_path: Path) -> None:
    summary = {
        "generated_at_utc": "2026-03-12T00:00:00+00:00",
        "config": {"calibration_bins": 10},
        "targets": {
            "occurrence": {
                "calibration": {
                    "expected_calibration_error": 0.03,
                    "bins": [
                        {"mean_pred": 0.2, "observed_rate": 0.25},
                        {"mean_pred": 0.7, "observed_rate": 0.68},
                    ],
                }
            }
        },
    }

    paths = ev.write_backtest_artifacts(tmp_path, summary)

    assert Path(paths["backtest_summary_json"]).exists()
    assert Path(paths["reliability_plot_json"]).exists()
    svg_path = Path(paths["reliability_plot_svg"])
    assert svg_path.exists()
    assert "<svg" in svg_path.read_text(encoding="utf-8")


def test_compute_temporal_stability_diagnostics_reports_monthly_map_share_slices() -> None:
    rows = []
    base = pd.Timestamp("2025-01-01 12:00:00")
    for month_index, maps in enumerate(
        (
            ["Nuke"] * 12 + ["Mirage"] * 8,
            ["Nuke"] * 5 + ["Mirage"] * 15,
            ["Inferno"] * 10 + ["Mirage"] * 10,
        )
    ):
        for row_index, actual_map in enumerate(maps):
            match_dt = base + pd.DateOffset(months=month_index, days=row_index)
            for candidate_map in ("Nuke", "Mirage", "Inferno"):
                rows.append(
                    {
                        "match_datetime": match_dt,
                        "candidate_map": candidate_map,
                        "y_true": 1 if candidate_map == actual_map else 0,
                        "y_prob": 0.8 if candidate_map == actual_map else 0.1,
                        "best_of": 3,
                        "match_format": "LAN",
                    }
                )
    prediction_rows = pd.DataFrame(rows)

    diagnostics = ev.compute_temporal_stability_diagnostics(
        prediction_rows,
        min_samples_per_month=20,
    )

    assert diagnostics["eligible_month_count"] == 3
    assert sorted(diagnostics["months"]) == ["2025-01", "2025-02", "2025-03"]
    january = diagnostics["months"]["2025-01"]
    assert january["actual_positive_map_share"]["Nuke"] == 0.6
    assert "map_share_prediction_gap_tvd" in january
    assert diagnostics["stability_summary"]["max_adjacent_map_share_shift_tvd"] > 0.0


def test_compute_temporal_stability_diagnostics_skips_sparse_months() -> None:
    prediction_rows = pd.DataFrame(
        {
            "match_datetime": pd.to_datetime(
                [
                    "2025-01-01",
                    "2025-01-02",
                    "2025-02-01",
                    "2025-02-02",
                    "2025-02-03",
                    "2025-02-04",
                ]
            ),
            "candidate_map": ["Nuke", "Mirage", "Nuke", "Mirage", "Nuke", "Mirage"],
            "y_true": [1, 0, 1, 0, 0, 1],
            "y_prob": [0.8, 0.2, 0.7, 0.3, 0.4, 0.6],
            "best_of": [3, 3, 3, 3, 3, 3],
            "match_format": ["LAN", "LAN", "LAN", "LAN", "LAN", "LAN"],
        }
    )

    diagnostics = ev.compute_temporal_stability_diagnostics(
        prediction_rows,
        min_samples_per_month=3,
    )

    assert diagnostics["eligible_month_count"] == 1
    assert diagnostics["skipped_months"] == [{"month": "2025-01", "row_count": 2, "reason": "insufficient_rows"}]
    assert diagnostics["stability_summary"]["status"] == "insufficient_history"


# Guarantee probability calibration by construction for the binary
# unordered_v2 path so it no longer depends on the winning model being
# uncalibrated-by-default (gbt). These tests assert the wrapper is applied for
# the binary v2 target across ALL candidate models (incl. the class-weighted
# logit/rf), and that out-of-scope targets are left untouched.
import train_map1_model as tm  # noqa: E402
from sklearn.calibration import CalibratedClassifierCV  # noqa: E402


def _calibration_helper_columns():
    return ["candidate_map", "best_of"], ["x_rank_asof"]


def test_build_pipeline_calibrates_binary_unordered_v2_for_every_model() -> None:
    spec = tm.TARGET_SPECS["team_pick_unordered_v2"]
    assert spec.mode == "binary"
    assert spec.calibrate is True
    cat, num = _calibration_helper_columns()
    calibrate = spec.mode == "binary" and spec.calibrate
    for model_name in ("logit", "rf", "gbt"):
        pipeline = tm.build_pipeline(
            model_name=model_name,
            categorical_columns=cat,
            numeric_columns=num,
            random_state=0,
            calibrate=calibrate,
        )
        assert isinstance(pipeline, CalibratedClassifierCV), model_name
        # Time-aware, leakage-safe CV is enforced by construction.
        from sklearn.model_selection import TimeSeriesSplit

        assert isinstance(pipeline.cv, TimeSeriesSplit)
        assert pipeline.method == tm.CALIBRATION_METHOD
        assert hasattr(pipeline, "predict_proba")


def test_build_pipeline_leaves_out_of_scope_targets_uncalibrated() -> None:
    cat, num = _calibration_helper_columns()
    from sklearn.pipeline import Pipeline as SkPipeline

    # v1 occurrence binary target: explicitly out of scope, stays raw.
    occ = tm.TARGET_SPECS["occurrence"]
    assert occ.mode == "binary" and occ.calibrate is False
    occ_pipeline = tm.build_pipeline(
        model_name="logit",
        categorical_columns=cat,
        numeric_columns=num,
        random_state=0,
        calibrate=(occ.mode == "binary" and occ.calibrate),
    )
    assert isinstance(occ_pipeline, SkPipeline)
    assert not isinstance(occ_pipeline, CalibratedClassifierCV)

    # group_multiclass v2 targets are calibrated via group-normalization and must
    # NOT be wrapped (they never request calibration regardless of the flag).
    for target in ("team_pick_ordered_v2", "leftover_v2"):
        spec = tm.TARGET_SPECS[target]
        assert spec.mode == "group_multiclass"
        pipeline = tm.build_pipeline(
            model_name="logit",
            categorical_columns=cat,
            numeric_columns=num,
            random_state=0,
            calibrate=(spec.mode == "binary" and spec.calibrate),
        )
        assert isinstance(pipeline, SkPipeline)
        assert not isinstance(pipeline, CalibratedClassifierCV)


# ---------------------------------------------------------------------------
# Match-aware calibration split + calibration BEHAVIOR.
# ---------------------------------------------------------------------------


def _expected_calibration_error(
    y_true: np.ndarray, prob: np.ndarray, n_bins: int = 10
) -> float:
    """Self-contained ECE (equal-width bins) so the test does not depend on the
    evaluation module's binning details."""
    y_true = y_true.astype(float)
    prob = np.clip(prob.astype(float), 0.0, 1.0)
    edges = np.linspace(0.0, 1.0, n_bins + 1)
    ece = 0.0
    n = len(prob)
    for b in range(n_bins):
        lo, hi = edges[b], edges[b + 1]
        mask = (prob > lo) & (prob <= hi) if b > 0 else (prob >= lo) & (prob <= hi)
        if not mask.any():
            continue
        conf = float(prob[mask].mean())
        acc = float(y_true[mask].mean())
        ece += (mask.sum() / n) * abs(conf - acc)
    return ece


def test_build_match_aware_calibration_splits_no_match_straddles_a_fold() -> None:
    # 60 matches, each with a variable number of contiguous candidate-map rows
    # (12-14), mirroring the real frame's [match_datetime, match_key, candidate_map]
    # ordering. Proof: for every (train_idx, calib_idx) fold, no match_key appears in
    # both portions, AND every match is wholly inside exactly one contiguous block.
    rng = np.random.default_rng(7)
    groups = []
    for m in range(60):
        rows_in_match = int(rng.integers(12, 15))  # 12, 13, or 14
        groups.extend([f"m_{m:03d}"] * rows_in_match)
    groups_arr = np.asarray(groups, dtype=object)

    splits = tm.build_match_aware_calibration_splits(
        groups_arr, n_splits=tm.CALIBRATION_CV_SPLITS
    )

    assert len(splits) == tm.CALIBRATION_CV_SPLITS
    seen_calib = []
    for train_idx, calib_idx in splits:
        train_matches = set(groups_arr[train_idx].tolist())
        calib_matches = set(groups_arr[calib_idx].tolist())
        # No match may appear in both the base-train and calibration portions.
        assert train_matches.isdisjoint(calib_matches)
        # Expanding window: train precedes calib in time (lower row indices).
        assert train_idx.max() < calib_idx.min()
        seen_calib.append(calib_matches)

    # For each match, ALL of its rows must land in the same fold portion: verify no
    # match is split across the row-index boundaries the folds were built from.
    for train_idx, calib_idx in splits:
        for idx_set in (set(train_idx.tolist()), set(calib_idx.tolist())):
            for match_key in {groups_arr[i] for i in idx_set}:
                match_rows = set(np.flatnonzero(groups_arr == match_key).tolist())
                # Every row of this match that is present must be fully contained.
                in_portion = match_rows & idx_set
                if in_portion:
                    assert in_portion == match_rows, (
                        f"match {match_key} straddles a fold boundary"
                    )


def test_match_aware_split_falls_back_safely_when_groups_absent() -> None:
    # When no group column is available, build_pipeline must fall back to a plain
    # TimeSeriesSplit (still time-safe) rather than failing.
    from sklearn.model_selection import TimeSeriesSplit

    cat, num = _calibration_helper_columns()
    pipeline = tm.build_pipeline(
        model_name="logit",
        categorical_columns=cat,
        numeric_columns=num,
        random_state=0,
        calibrate=True,
        calibration_groups=None,
    )
    assert isinstance(pipeline.cv, TimeSeriesSplit)


def _miscalibrated_binary_frame(n_matches: int = 160, seed: int = 13):
    """Generate a binary-target frame with a KNOWN miscalibration.

    A near-separating numeric feature drives the label, but the label carries a fixed
    noise/flip rate, so a flexible learner (gbt) becomes OVER-CONFIDENT out-of-sample:
    it pushes scores to 0/1 while the true conditional rate is only ~(1 - flip_rate).
    Isotonic calibration should pull those extreme scores back toward the empirical
    rate, lowering ECE on held-out matches. Rows are grouped into matches and
    time-ordered. Returns (df, feature_columns, group_array)."""
    rng = np.random.default_rng(seed)
    base = pd.Timestamp("2025-01-01 12:00:00")
    flip_rate = 0.25
    rows = []
    for m in range(n_matches):
        rows_in_match = int(rng.integers(12, 15))
        match_dt = base + pd.Timedelta(days=m)
        signal = rng.normal(0.0, 1.0, size=rows_in_match)
        clean = (signal > 0.0).astype(int)
        flips = rng.uniform(size=rows_in_match) < flip_rate
        y = np.where(flips, 1 - clean, clean)
        for r in range(rows_in_match):
            rows.append(
                {
                    "match_key": f"m_{m:03d}",
                    "match_datetime": match_dt,
                    "candidate_map": ["Nuke", "Mirage", "Inferno"][r % 3],
                    "best_of": 3,
                    "signal": float(signal[r]),
                    "label": int(y[r]),
                }
            )
    df = pd.DataFrame(rows)
    return df, ["signal"], df["match_key"].to_numpy()


def test_calibrated_pipeline_improves_calibration_on_synthetic_data() -> None:
    # Fit RAW vs MATCH-AWARE calibrated pipelines on the SAME training matches, then
    # evaluate ECE on a HELD-OUT block of later matches (where the raw learner's
    # out-of-sample over-confidence is visible). Assert calibration improves ECE.
    # Deterministic (fixed seed).
    df, feature_cols, _ = _miscalibrated_binary_frame()
    # Time-ordered match split: first 75% of matches train, last 25% held out.
    matches = list(dict.fromkeys(df["match_key"].tolist()))
    cut = int(len(matches) * 0.75)
    train_matches = set(matches[:cut])
    train_df = df[df["match_key"].isin(train_matches)].reset_index(drop=True)
    test_df = df[~df["match_key"].isin(train_matches)].reset_index(drop=True)

    X_tr = train_df.loc[:, feature_cols].copy()
    y_tr = train_df["label"].astype(int)
    X_te = test_df.loc[:, feature_cols].copy()
    y_te = test_df["label"].astype(int).to_numpy()
    groups_tr = train_df["match_key"].to_numpy()

    raw = tm.build_pipeline(
        model_name="gbt",
        categorical_columns=[],
        numeric_columns=feature_cols,
        random_state=0,
        calibrate=False,
    )
    raw.fit(X_tr, y_tr)
    raw_prob = raw.predict_proba(X_te)[:, 1]
    raw_ece = _expected_calibration_error(y_te, raw_prob)

    calibrated = tm.build_pipeline(
        model_name="gbt",
        categorical_columns=[],
        numeric_columns=feature_cols,
        random_state=0,
        calibrate=True,
        calibration_groups=groups_tr,
    )
    calibrated.fit(X_tr, y_tr)
    cal_prob = calibrated.predict_proba(X_te)[:, 1]
    cal_ece = _expected_calibration_error(y_te, cal_prob)

    # The calibrated pipeline must still expose predict_proba and yield valid probs.
    assert cal_prob.shape == raw_prob.shape
    assert np.all((cal_prob >= 0.0) & (cal_prob <= 1.0))
    # Behavior assertion: calibration strictly improves held-out ECE here, and the
    # calibrated scores are less extreme (pulled toward the base rate) than raw.
    assert cal_ece < raw_ece, f"cal_ece={cal_ece} raw_ece={raw_ece}"
    raw_extremity = float(np.mean(np.abs(raw_prob - 0.5)))
    cal_extremity = float(np.mean(np.abs(cal_prob - 0.5)))
    assert cal_extremity < raw_extremity


def test_calibrated_pipeline_fit_predict_with_sample_weight() -> None:
    # HARD CONSTRAINT: sample_weight must still route through clf__sample_weight on
    # the match-aware calibrated pipeline (class-weighted regime path).
    df, feature_cols, groups = _miscalibrated_binary_frame(n_matches=60, seed=5)
    X = df.loc[:, feature_cols].copy()
    y = df["label"].astype(int)
    sample_weight = np.linspace(0.5, 1.5, len(df))

    calibrated = tm.build_pipeline(
        model_name="logit",
        categorical_columns=[],
        numeric_columns=feature_cols,
        random_state=0,
        calibrate=True,
        calibration_groups=groups,
    )
    # Mirrors fit_pipeline's routing: CalibratedClassifierCV forwards clf__sample_weight
    # to the wrapped pipeline's clf step.
    calibrated.fit(X, y, clf__sample_weight=sample_weight)
    prob = calibrated.predict_proba(X)[:, 1]
    assert prob.shape == (len(df),)
    assert np.all((prob >= 0.0) & (prob <= 1.0))
# --- Per-map popularity baseline builders -----------------------
import train_map1_model as tmm  # noqa: E402


def test_team_pick_unordered_popularity_baseline_reflects_global_pick_frequency() -> None:
    # Binary target -> per-row prob is the per-map historical pick rate.
    target_spec = tmm.TARGET_SPECS["team_pick_unordered_v2"]
    train_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2", "m2", "m3", "m3"],
            "team_role": ["team_x", "team_y", "team_x", "team_y", "team_x", "team_y"],
            "candidate_map": ["mirage", "nuke", "mirage", "nuke", "mirage", "nuke"],
            # mirage picked 3/3 times, nuke 0/3.
            "is_team_pick_unordered_label": [1, 0, 1, 0, 1, 0],
        }
    )
    score_df = pd.DataFrame(
        {
            "match_key": ["m4", "m4"],
            "team_role": ["team_x", "team_y"],
            "candidate_map": ["mirage", "nuke"],
            "is_team_pick_unordered_label": [1, 0],
        }
    )

    prob = tmm.build_team_pick_popularity_baseline_probabilities(
        train_df, score_df, target_spec=target_spec, condition_on_team_role=False
    )
    # Binary: probabilities are not group-normalized; mirage rate ~1, nuke ~0.
    assert prob[0] > prob[1]
    assert prob[0] == pytest.approx(1.0, abs=1e-6)
    assert prob[1] == pytest.approx(0.0, abs=1e-6)


def test_team_pick_unordered_popularity_team_role_variant_conditions_on_role() -> None:
    # per-(team_role, map) variant differs from global when roles differ.
    target_spec = tmm.TARGET_SPECS["team_pick_unordered_v2"]
    train_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2", "m2"],
            "team_role": ["team_x", "team_x", "team_y", "team_y"],
            "candidate_map": ["mirage", "nuke", "mirage", "nuke"],
            # team_x always picks mirage; team_y always picks nuke.
            "is_team_pick_unordered_label": [1, 0, 0, 1],
        }
    )
    score_df = pd.DataFrame(
        {
            "match_key": ["m3", "m3", "m3", "m3"],
            "team_role": ["team_x", "team_x", "team_y", "team_y"],
            "candidate_map": ["mirage", "nuke", "mirage", "nuke"],
            "is_team_pick_unordered_label": [1, 0, 0, 1],
        }
    )

    prob = tmm.build_team_pick_popularity_baseline_probabilities(
        train_df, score_df, target_spec=target_spec, condition_on_team_role=True
    )
    # team_x mirage high, team_x nuke low; team_y nuke high, team_y mirage low.
    assert prob[0] == pytest.approx(1.0, abs=1e-6)
    assert prob[1] == pytest.approx(0.0, abs=1e-6)
    assert prob[2] == pytest.approx(0.0, abs=1e-6)
    assert prob[3] == pytest.approx(1.0, abs=1e-6)


def test_team_pick_ordered_popularity_baseline_group_normalizes() -> None:
    # group_multiclass target -> probs sum to 1 within group, prefer frequent map.
    target_spec = tmm.TARGET_SPECS["team_pick_ordered_v2"]
    train_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2", "m2", "m3", "m3"],
            "team_role": ["team_x"] * 6,
            "candidate_map": ["mirage", "nuke", "mirage", "nuke", "mirage", "nuke"],
            "is_team_pick_ordered_label": [1, 0, 1, 0, 0, 1],
        }
    )
    score_df = pd.DataFrame(
        {
            "match_key": ["m4", "m4"],
            "team_role": ["team_x", "team_x"],
            "candidate_map": ["mirage", "nuke"],
            "is_team_pick_ordered_label": [1, 0],
        }
    )

    prob = tmm.build_team_pick_popularity_baseline_probabilities(
        train_df, score_df, target_spec=target_spec, condition_on_team_role=False
    )
    assert prob.sum() == pytest.approx(1.0, abs=1e-9)
    assert prob[0] > prob[1]


def test_leftover_popularity_baseline_prefers_frequent_leftover_map() -> None:
    # Per-map leftover frequency, group-normalized within match_key.
    target_spec = tmm.TARGET_SPECS["leftover_v2"]
    train_df = pd.DataFrame(
        {
            "match_key": ["m1", "m1", "m2", "m2", "m3", "m3"],
            "candidate_map": ["ancient", "vertigo", "ancient", "vertigo", "ancient", "vertigo"],
            # ancient is leftover 2/3 matches; vertigo 1/3.
            "is_leftover_label": [1, 0, 1, 0, 0, 1],
        }
    )
    score_df = pd.DataFrame(
        {
            "match_key": ["m4", "m4"],
            "candidate_map": ["ancient", "vertigo"],
            "is_leftover_label": [1, 0],
        }
    )

    prob = tmm.build_leftover_popularity_baseline_probabilities(
        train_df, score_df, target_spec=target_spec
    )
    assert prob.sum() == pytest.approx(1.0, abs=1e-9)
    assert prob[0] > prob[1]


# --- Backtest-fold calibration gate + RandomForest cap ------------
from sklearn.pipeline import Pipeline as _SkPipeline  # noqa: E402


def test_backtest_path_pipeline_is_uncalibrated_base_pipeline() -> None:
    # The BACKTEST path passes calibrate=CALIBRATE_BACKTEST_FOLDS
    # (default False), so even for the in-scope binary target it must return the
    # raw base pipeline, NOT a CalibratedClassifierCV. Model selection runs on this
    # uncalibrated basis for every model family.
    assert tm.CALIBRATE_BACKTEST_FOLDS is False
    spec = tm.TARGET_SPECS["team_pick_unordered_v2"]
    assert spec.mode == "binary" and spec.calibrate is True
    cat, num = _calibration_helper_columns()
    # Mirror train_and_evaluate's gated flag exactly.
    backtest_calibrate = (
        tm.CALIBRATE_BACKTEST_FOLDS and spec.mode == "binary" and spec.calibrate
    )
    assert backtest_calibrate is False
    for model_name in ("logit", "rf", "gbt"):
        pipeline = tm.build_pipeline(
            model_name=model_name,
            categorical_columns=cat,
            numeric_columns=num,
            random_state=0,
            calibrate=backtest_calibrate,
        )
        assert isinstance(pipeline, _SkPipeline), model_name
        assert not isinstance(pipeline, CalibratedClassifierCV), model_name


def test_final_model_path_calibrates_binary_target() -> None:
    # The FINAL-model path (train_full_model) keeps the existing
    # behavior — calibrate when the target is binary AND target_spec.calibrate,
    # independent of CALIBRATE_BACKTEST_FOLDS. So the served binary model is still
    # wrapped in CalibratedClassifierCV.
    spec = tm.TARGET_SPECS["team_pick_unordered_v2"]
    final_calibrate = spec.mode == "binary" and spec.calibrate
    assert final_calibrate is True
    cat, num = _calibration_helper_columns()
    for model_name in ("logit", "rf", "gbt"):
        pipeline = tm.build_pipeline(
            model_name=model_name,
            categorical_columns=cat,
            numeric_columns=num,
            random_state=0,
            calibrate=final_calibrate,
        )
        assert isinstance(pipeline, CalibratedClassifierCV), model_name


def test_backtest_calibration_gate_is_reversible() -> None:
    # Flipping CALIBRATE_BACKTEST_FOLDS=True restores per-fold
    # calibration for the binary target (the gated path is preserved, not deleted).
    spec = tm.TARGET_SPECS["team_pick_unordered_v2"]
    cat, num = _calibration_helper_columns()
    original = tm.CALIBRATE_BACKTEST_FOLDS
    try:
        tm.CALIBRATE_BACKTEST_FOLDS = True
        gated = (
            tm.CALIBRATE_BACKTEST_FOLDS and spec.mode == "binary" and spec.calibrate
        )
        assert gated is True
        pipeline = tm.build_pipeline(
            model_name="rf",
            categorical_columns=cat,
            numeric_columns=num,
            random_state=0,
            calibrate=gated,
        )
        assert isinstance(pipeline, CalibratedClassifierCV)
    finally:
        tm.CALIBRATE_BACKTEST_FOLDS = original


def test_random_forest_hyperparameters_are_capped() -> None:
    # RF capped to 250 trees + max_features='sqrt' (max_depth held at 14)
    # to roughly halve the cost of the dominant estimator.
    rf = tm.MODEL_DEFAULT_HYPERPARAMETERS["rf"]
    assert rf["n_estimators"] == 250
    assert rf["max_features"] == "sqrt"
    assert rf["max_depth"] == 14
    # The resolved hyperparameters (what actually reaches RandomForestClassifier)
    # carry the cap through unchanged.
    resolved = tm.resolve_model_hyperparameters("rf", random_state=0)
    assert resolved["n_estimators"] == 250
    assert resolved["max_features"] == "sqrt"


# ---------------------------------------------------------------------------
# Fix 1: non-tautology test that exercises the REAL train_and_evaluate
# path and verifies both that the backtest fold estimator is uncalibrated AND that
# the _calibrate_override path (used by the winner-only ECE re-run) produces
# a CalibratedClassifierCV with genuinely different predicted probabilities.
# ---------------------------------------------------------------------------


def _make_binary_split(n_train_matches: int = 80, n_test_matches: int = 30, seed: int = 7):
    """Return a (SplitData, feature_columns, TargetSpec) triple for a minimal
    binary target.  Uses _miscalibrated_binary_frame as the data source so the
    fixture is deterministic and reuses an already-tested helper.
    """
    total = n_train_matches + n_test_matches
    df, feature_cols, _ = _miscalibrated_binary_frame(n_matches=total, seed=seed)
    matches = list(dict.fromkeys(df["match_key"].tolist()))
    train_matches = set(matches[:n_train_matches])
    train_df = df[df["match_key"].isin(train_matches)].reset_index(drop=True)
    test_df = df[~df["match_key"].isin(train_matches)].reset_index(drop=True)
    split = tm.SplitData(train_df=train_df, test_df=test_df)
    # Minimal TargetSpec that matches the frame's label column and is binary+calibrate.
    spec = tm.TargetSpec(
        name="test_binary",
        label_col="label",
        mode="binary",
        primary_metric="binary_logloss",
        group_cols=("match_key",),
        calibrate=True,
    )
    return split, feature_cols, spec


def test_train_and_evaluate_backtest_fold_estimator_is_uncalibrated() -> None:
    """Fix 1 (non-tautology): call the REAL train_and_evaluate on a
    synthetic fold and assert the returned pipeline is the uncalibrated base
    Pipeline (not CalibratedClassifierCV) when CALIBRATE_BACKTEST_FOLDS is
    False.  This catches a regression where train_and_evaluate stops consulting
    the flag."""
    assert tm.CALIBRATE_BACKTEST_FOLDS is False
    split, feature_cols, spec = _make_binary_split()
    pipeline, metrics, _, _, _, _ = tm.train_and_evaluate(
        model_name="logit",
        split=split,
        target_spec=spec,
        random_state=42,
        feature_columns=feature_cols,
    )
    # The returned estimator must be the raw base Pipeline (not calibrated).
    assert isinstance(pipeline, _SkPipeline), type(pipeline)
    assert not isinstance(pipeline, CalibratedClassifierCV), (
        "train_and_evaluate returned a CalibratedClassifierCV even with "
        "CALIBRATE_BACKTEST_FOLDS=False — gate is not respected."
    )
    # Metrics for a binary fold must contain binary_logloss.
    assert "binary_logloss" in metrics.get("test", {}), metrics


def test_train_and_evaluate_calibrate_override_forces_calibrated_pipeline() -> None:
    """Fix 1: when _calibrate_override=True the REAL train_and_evaluate
    returns a CalibratedClassifierCV (the winner-only ECE re-run path) AND the
    predicted probabilities differ from the uncalibrated fold, confirming the
    calibrator actually fires."""
    split, feature_cols, spec = _make_binary_split()
    # Uncalibrated run.
    raw_pipeline, _, _, _, _, _ = tm.train_and_evaluate(
        model_name="logit",
        split=split,
        target_spec=spec,
        random_state=42,
        feature_columns=feature_cols,
    )
    assert not isinstance(raw_pipeline, CalibratedClassifierCV)
    raw_prob = raw_pipeline.predict_proba(split.test_df[feature_cols])[:, 1]

    # Calibrated override run (Fix 1 path — winner-only ECE sourcing).
    cal_pipeline, _, _, _, _, _ = tm.train_and_evaluate(
        model_name="logit",
        split=split,
        target_spec=spec,
        random_state=42,
        feature_columns=feature_cols,
        _calibrate_override=True,
    )
    assert isinstance(cal_pipeline, CalibratedClassifierCV), (
        "_calibrate_override=True did not produce a CalibratedClassifierCV — "
        "Fix 1 winner-only ECE re-run path is broken."
    )
    cal_prob = cal_pipeline.predict_proba(split.test_df[feature_cols])[:, 1]

    # The calibrated probabilities must differ from the raw ones (calibrator fires).
    assert not np.allclose(raw_prob, cal_prob, atol=1e-6), (
        "Calibrated and uncalibrated fold predictions are identical — "
        "the CalibratedClassifierCV wrapper is not having any effect."
    )
    # Both must be valid probabilities.
    assert np.all((cal_prob >= 0.0) & (cal_prob <= 1.0))
    assert np.all((raw_prob >= 0.0) & (raw_prob <= 1.0))


# ---------------------------------------------------------------------------
# Nit 1: regression guard for resolve_gated_calibration_arrays.
# Verifies that:
#   (a) binary + calibrate=True + calibrate_backtest_folds=False → returned
#       y_prob comes from the CALIBRATED winner re-run and DIFFERS from the
#       uncalibrated best_prediction_rows y_prob.  This is the blocker-
#       regression guard: if the helper stops sourcing calibrated predictions
#       for the gate ECE this assertion fails.
#   (b) calibrate_backtest_folds=True (or non-binary / calibrate=False) →
#       helper returns the passthrough best_prediction_rows arrays unchanged.
# ---------------------------------------------------------------------------


def _build_folds_and_splits(df: pd.DataFrame, feature_cols: list) -> tuple:
    """Build a small set of rolling folds + fold_splits dict from a binary frame.

    Returns (folds, fold_splits, best_prediction_rows) where best_prediction_rows
    is a DataFrame with y_true/y_prob columns from uncalibrated fold predictions
    (mirrors what main() feeds into resolve_gated_calibration_arrays).
    """
    spec = tm.TargetSpec(
        name="test_binary_gate",
        label_col="label",
        mode="binary",
        primary_metric="binary_logloss",
        group_cols=("match_key",),
        calibrate=True,
    )
    folds = ev.build_rolling_backtest_folds(
        df,
        group_col="match_key",
        time_col="match_datetime",
        config=ev.RollingWindowConfig(
            train_window_matches=40,
            test_window_matches=15,
            stride_matches=15,
            min_train_matches=30,
            min_test_matches=10,
        ),
    )
    fold_splits = {}
    uncal_pred_rows = []
    for fold in folds:
        frames = ev.split_frame_by_fold(df, group_col="match_key", fold=fold)
        fsplit = tm.SplitData(train_df=frames["train_df"], test_df=frames["test_df"])
        fold_splits[int(fold.fold_index)] = fsplit
        pipeline, _, _, _, _, _ = tm.train_and_evaluate(
            model_name="logit",
            split=fsplit,
            target_spec=spec,
            random_state=42,
            feature_columns=feature_cols,
        )
        raw_prob = pipeline.predict_proba(fsplit.test_df[list(feature_cols)])[:, 1]
        pred_df = fsplit.test_df[[spec.label_col]].copy()
        pred_df["y_true"] = pred_df[spec.label_col].astype(int)
        pred_df["y_prob"] = raw_prob
        uncal_pred_rows.append(pred_df[["y_true", "y_prob"]])
    best_prediction_rows = pd.concat(uncal_pred_rows, ignore_index=True)
    return folds, fold_splits, best_prediction_rows, spec


def test_resolve_gated_calibration_arrays_binary_flag_off_returns_calibrated() -> None:
    """Nit 1 (blocker-regression guard): when calibrate_backtest_folds=False
    and the target is binary+calibrate, the helper must return y_prob from the CALIBRATED
    winner re-run, which MUST differ from the uncalibrated best_prediction_rows y_prob.

    If this test fails it means the gate ECE is being computed from uncalibrated
    predictions — the original blocker has silently regressed.
    """
    df, feature_cols, _ = _miscalibrated_binary_frame(n_matches=160, seed=42)
    folds, fold_splits, best_prediction_rows, spec = _build_folds_and_splits(df, feature_cols)

    best_variant_key = "logit_default"
    model_variants_by_key = {
        best_variant_key: tm.ModelTrainingVariant(
            key=best_variant_key,
            model_name="logit",
            feature_columns=list(feature_cols),
            feature_variant="default",
        )
    }

    # (a) binary + calibrate=True + calibrate_backtest_folds=False → CALIBRATED path.
    cal_y_true, cal_y_prob = tm.resolve_gated_calibration_arrays(
        target_spec=spec,
        best_name=best_variant_key,
        model_variants_by_key=model_variants_by_key,
        model_hyperparameters_by_model={},
        folds=folds,
        fold_splits=fold_splits,
        best_prediction_rows=best_prediction_rows,
        random_state=42,
        sample_weighting_regime="uniform",
        calibrate_backtest_folds=False,
    )
    uncal_y_prob = best_prediction_rows["y_prob"].to_numpy(dtype=float)
    uncal_y_true = best_prediction_rows["y_true"].to_numpy(dtype=int)

    # Arrays must have the same length (same test rows across all folds).
    assert len(cal_y_true) == len(uncal_y_true), (
        f"y_true length mismatch: calibrated={len(cal_y_true)} uncalibrated={len(uncal_y_true)}"
    )
    # The CALIBRATED y_prob must differ from the uncalibrated one — this is the guard.
    assert not np.allclose(cal_y_prob, uncal_y_prob, atol=1e-9), (
        "resolve_gated_calibration_arrays (binary, flag-off) returned y_prob identical "
        "to uncalibrated best_prediction_rows — gate ECE is NOT from calibrated predictions. "
        "The earlier blocker (uncalibrated ECE gate) has silently regressed."
    )
    # Both must be valid probabilities.
    assert np.all((cal_y_prob >= 0.0) & (cal_y_prob <= 1.0))


def test_resolve_gated_calibration_arrays_passthrough_branches() -> None:
    """Nit 1: verify the passthrough branch returns best_prediction_rows
    arrays byte-for-byte unchanged under two conditions:
      - calibrate_backtest_folds=True  (even for binary+calibrate spec)
      - non-binary target spec (mode != 'binary')
    """
    df, feature_cols, _ = _miscalibrated_binary_frame(n_matches=160, seed=42)
    folds, fold_splits, best_prediction_rows, spec = _build_folds_and_splits(df, feature_cols)

    best_variant_key = "logit_default"
    model_variants_by_key = {
        best_variant_key: tm.ModelTrainingVariant(
            key=best_variant_key,
            model_name="logit",
            feature_columns=list(feature_cols),
            feature_variant="default",
        )
    }

    common_kwargs = dict(
        target_spec=spec,
        best_name=best_variant_key,
        model_variants_by_key=model_variants_by_key,
        model_hyperparameters_by_model={},
        folds=folds,
        fold_splits=fold_splits,
        best_prediction_rows=best_prediction_rows,
        random_state=42,
        sample_weighting_regime="uniform",
    )

    # (b1) calibrate_backtest_folds=True → passthrough regardless of spec.
    pt_y_true, pt_y_prob = tm.resolve_gated_calibration_arrays(
        **common_kwargs, calibrate_backtest_folds=True
    )
    np.testing.assert_array_equal(pt_y_true, best_prediction_rows["y_true"].to_numpy(dtype=int))
    np.testing.assert_array_equal(pt_y_prob, best_prediction_rows["y_prob"].to_numpy(dtype=float))

    # (b2) non-binary spec (calibrate=False) → passthrough.
    non_binary_spec = tm.TargetSpec(
        name="test_non_binary",
        label_col="label",
        mode="binary",
        primary_metric="binary_logloss",
        group_cols=("match_key",),
        calibrate=False,  # calibrate=False → passthrough
    )
    pt2_y_true, pt2_y_prob = tm.resolve_gated_calibration_arrays(
        **{**common_kwargs, "target_spec": non_binary_spec},
        calibrate_backtest_folds=False,
    )
    np.testing.assert_array_equal(pt2_y_true, best_prediction_rows["y_true"].to_numpy(dtype=int))
    np.testing.assert_array_equal(pt2_y_prob, best_prediction_rows["y_prob"].to_numpy(dtype=float))
