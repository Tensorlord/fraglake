"""Phase A: bit-identity regression net for the retrain performance
refactor (train_map1_model / evaluation / mlflow_utils).

Every test here pins that a hot-path optimization produces output identical to a
local reference reimplementation of the ORIGINAL logic, on tiny in-memory frames.
No database, no MLflow server, no full retrain — machine-safe by construction.

Covered: H1 (train_and_evaluate returns the reused test probs), H3 (fit-only
helper yields the same fitted pipeline), H5 (single shared grouper), H6 (vectorized
baseline builders), H8 (subset-first prediction frame), H10 (candidate-map
normalization is a direct call; the attrs-cache was reverted -- see the
multi-fold concat crash regression), O1 (vectorized team-tier bucketing),
O2 (vectorized month bucket), O5 (vectorized calibration-split boundaries).
"""
from pathlib import Path
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import evaluation as ev  # noqa: E402
import train_map1_model as tm  # noqa: E402


# ---------------------------------------------------------------------------
# Synthetic fixtures
# ---------------------------------------------------------------------------
def _binary_split(n_train_matches: int = 40, n_test_matches: int = 12, seed: int = 11):
    rng = np.random.default_rng(seed)
    base = pd.Timestamp("2025-03-01 12:00:00")
    rows = []
    total = n_train_matches + n_test_matches
    for m in range(total):
        k = int(rng.integers(10, 13))
        dt = base + pd.Timedelta(days=m)
        signal = rng.normal(0.0, 1.0, size=k)
        clean = (signal > 0.0).astype(int)
        flips = rng.uniform(size=k) < 0.2
        y = np.where(flips, 1 - clean, clean)
        for r in range(k):
            rows.append(
                {
                    "match_key": f"m_{m:03d}",
                    "match_datetime": dt,
                    "candidate_map": ["Nuke", "Mirage", "Inferno"][r % 3],
                    "best_of": 3,
                    "signal": float(signal[r]),
                    "label": int(y[r]),
                }
            )
    df = pd.DataFrame(rows)
    matches = list(dict.fromkeys(df["match_key"].tolist()))
    tr = set(matches[:n_train_matches])
    train_df = df[df["match_key"].isin(tr)].reset_index(drop=True)
    test_df = df[~df["match_key"].isin(tr)].reset_index(drop=True)
    spec = tm.TargetSpec(
        name="test_binary",
        label_col="label",
        mode="binary",
        primary_metric="binary_logloss",
        group_cols=("match_key",),
        calibrate=True,
    )
    return tm.SplitData(train_df=train_df, test_df=test_df), ["signal"], spec


def _group_multiclass_frame(n_matches: int = 60, seed: int = 5) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    base = pd.Timestamp("2025-02-01 12:00:00")
    maps = ["Nuke", "Mirage", "Inferno", "Ancient"]
    rows = []
    for m in range(n_matches):
        dt = base + pd.Timedelta(days=m)
        signal = rng.normal(0.0, 1.0, size=len(maps))
        positive = int(np.argmax(signal))
        for j, cmap in enumerate(maps):
            rows.append(
                {
                    "match_key": f"g_{m:03d}",
                    "match_datetime": dt,
                    "candidate_map": cmap,
                    "signal": float(signal[j]),
                    "is_pick": 1 if j == positive else 0,
                }
            )
    return pd.DataFrame(rows)


def _group_multiclass_split(seed: int = 5):
    df = _group_multiclass_frame(seed=seed)
    matches = list(dict.fromkeys(df["match_key"].tolist()))
    tr = set(matches[:45])
    train_df = df[df["match_key"].isin(tr)].reset_index(drop=True)
    test_df = df[~df["match_key"].isin(tr)].reset_index(drop=True)
    spec = tm.TargetSpec(
        name="test_gmc",
        label_col="is_pick",
        mode="group_multiclass",
        primary_metric="multiclass_logloss",
        group_cols=("match_key",),
        calibrate=False,
    )
    return tm.SplitData(train_df=train_df, test_df=test_df), ["signal"], spec


# ---------------------------------------------------------------------------
# H1 — train_and_evaluate returns the reusable normalized test probabilities
# ---------------------------------------------------------------------------
def test_h1_reused_test_prob_matches_fresh_predict_binary() -> None:
    split, feat, spec = _binary_split()
    pipeline, _, _, _, _, reused = tm.train_and_evaluate(
        model_name="logit", split=split, target_spec=spec, random_state=3, feature_columns=feat
    )
    fresh = tm.predict_target_probabilities(pipeline, split.test_df, target_spec=spec, feature_columns=feat)
    np.testing.assert_array_equal(reused, fresh)


def test_h1_reused_test_prob_matches_fresh_predict_group_multiclass() -> None:
    split, feat, spec = _group_multiclass_split()
    pipeline, _, _, _, _, reused = tm.train_and_evaluate(
        model_name="logit", split=split, target_spec=spec, random_state=3, feature_columns=feat
    )
    fresh = tm.predict_target_probabilities(pipeline, split.test_df, target_spec=spec, feature_columns=feat)
    np.testing.assert_array_equal(reused, fresh)


# ---------------------------------------------------------------------------
# H3 — fit-only helper yields the same fitted pipeline as train_and_evaluate
# ---------------------------------------------------------------------------
def test_h3_fit_only_helper_matches_train_and_evaluate_calibrated() -> None:
    split, feat, spec = _binary_split()
    # train_and_evaluate with calibration forced on (the winner-only ECE path).
    _, _, _, _, _, te_prob = tm.train_and_evaluate(
        model_name="logit",
        split=split,
        target_spec=spec,
        random_state=9,
        feature_columns=feat,
        _calibrate_override=True,
    )
    fit_only_pipe, _ = tm._fit_fold_pipeline(
        model_name="logit",
        split=split,
        target_spec=spec,
        random_state=9,
        feature_columns=feat,
        model_hyperparameters=None,
        _calibrate_override=True,
    )
    helper_prob = tm.predict_target_probabilities(
        fit_only_pipe, split.test_df, target_spec=spec, feature_columns=feat
    )
    np.testing.assert_array_equal(helper_prob, te_prob)


# ---------------------------------------------------------------------------
# H5 — normalize_group_probabilities (shared grouper) vs naive per-pass groupby
# ---------------------------------------------------------------------------
def _ref_normalize_group_probabilities(df, raw, group_cols, availability_mask_col=None):
    out = pd.Series(raw, index=df.index, dtype=float).clip(lower=0.0)
    gk = tm._groupby_keys(df, group_cols)
    group_cnt = out.groupby(gk).transform("count").astype(float)
    if availability_mask_col:
        availability = df[availability_mask_col].fillna(0).astype(float).clip(lower=0.0, upper=1.0)
        out = out * availability
        available_count = availability.groupby(gk).transform("sum")
    else:
        availability = None
        available_count = None
    group_sum = out.groupby(gk).transform("sum")
    if availability is not None and available_count is not None:
        safe = np.where(
            group_sum.to_numpy() > 0.0,
            out.to_numpy() / group_sum.to_numpy(),
            np.where(
                available_count.to_numpy() > 0.0,
                availability.to_numpy() / available_count.to_numpy(),
                1.0 / group_cnt.to_numpy(),
            ),
        )
    else:
        safe = np.where(group_sum.to_numpy() > 0.0, out.to_numpy() / group_sum.to_numpy(), 1.0 / group_cnt.to_numpy())
    safe_series = pd.Series(safe, index=df.index)
    renorm = safe_series.groupby(gk).transform("sum")
    return (safe_series / renorm).to_numpy()


def test_h5_normalize_single_key() -> None:
    df = _group_multiclass_frame(n_matches=20, seed=2)
    rng = np.random.default_rng(1)
    raw = rng.uniform(0.0, 1.0, size=len(df))
    got = tm.normalize_group_probabilities(df, raw, group_cols=("match_key",))
    ref = _ref_normalize_group_probabilities(df, raw, ("match_key",))
    np.testing.assert_array_equal(got, ref)


def test_h5_normalize_with_availability_mask() -> None:
    df = _group_multiclass_frame(n_matches=15, seed=8).copy()
    rng = np.random.default_rng(4)
    df["is_candidate_available"] = (rng.uniform(size=len(df)) > 0.3).astype(int)
    raw = rng.uniform(0.0, 1.0, size=len(df))
    got = tm.normalize_group_probabilities(
        df, raw, group_cols=("match_key",), availability_mask_col="is_candidate_available"
    )
    ref = _ref_normalize_group_probabilities(
        df, raw, ("match_key",), availability_mask_col="is_candidate_available"
    )
    np.testing.assert_array_equal(got, ref)


def test_h5_normalize_multi_key() -> None:
    df = _group_multiclass_frame(n_matches=12, seed=6).copy()
    df["team_role"] = np.where(np.arange(len(df)) % 2 == 0, "a", "b")
    rng = np.random.default_rng(3)
    raw = rng.uniform(0.0, 1.0, size=len(df))
    got = tm.normalize_group_probabilities(df, raw, group_cols=("match_key", "team_role"))
    ref = _ref_normalize_group_probabilities(df, raw, ("match_key", "team_role"))
    np.testing.assert_array_equal(got, ref)


# ---------------------------------------------------------------------------
# H6 — vectorized baseline builders vs loop reference
# ---------------------------------------------------------------------------
def _ordered_v2_frame(seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    base = pd.Timestamp("2025-04-01 12:00:00")
    maps = ["Nuke", "Mirage", "Inferno"]
    rows = []
    for m in range(30):
        dt = base + pd.Timedelta(days=m)
        positive = int(rng.integers(0, len(maps)))
        for j, cmap in enumerate(maps):
            rows.append(
                {
                    "match_key": f"o_{m:03d}",
                    "match_datetime": dt,
                    "candidate_map": cmap,
                    "order_slot": m % 4,
                    "veto_step_index": m % 5,
                    "next_action": ["pick", "ban"][m % 2],
                    "next_actor_role": ["home", "away"][m % 2],
                    "team_role": ["home", "away"][j % 2],
                    "is_candidate_available": 1,
                    "label": 1 if j == positive else 0,
                }
            )
    return pd.DataFrame(rows)


def _ref_ordered_slot(train_df, score_df, spec, alpha):
    train_maps = tm._normalized_candidate_map(train_df["candidate_map"])
    score_maps = tm._normalized_candidate_map(score_df["candidate_map"])
    train_slots = train_df["order_slot"].astype(int)
    score_slots = score_df["order_slot"].astype(int)
    train_labels = train_df[spec.label_col].astype(int)
    pc = (
        pd.DataFrame({"order_slot": train_slots, "candidate_map": train_maps, "label": train_labels})
        .loc[lambda d: d["label"] == 1]
        .groupby(["order_slot", "candidate_map"], dropna=False)
        .size()
        .astype(float)
    )
    baseline_raw = np.full(len(score_df), float(alpha), dtype=float)
    for idx, (slot, cmap) in enumerate(zip(score_slots.tolist(), score_maps.tolist(), strict=False)):
        baseline_raw[idx] += float(pc.get((slot, cmap), 0.0))
    return tm.normalize_group_probabilities(score_df, baseline_raw, group_cols=spec.group_cols)


def test_h6_ordered_slot_frequency_baseline() -> None:
    df = _ordered_v2_frame()
    spec = tm.TargetSpec(
        name="ordered_slot", label_col="label", mode="group_multiclass",
        primary_metric="multiclass_logloss", group_cols=("match_key",), calibrate=False,
    )
    train_df = df.iloc[:60].reset_index(drop=True)
    score_df = df.iloc[60:].reset_index(drop=True)
    got = tm.build_ordered_slot_frequency_baseline_probabilities(
        train_df, score_df, target_spec=spec, laplace_alpha=0.5
    )
    ref = _ref_ordered_slot(train_df, score_df, spec, 0.5)
    np.testing.assert_array_equal(got, ref)


def _ref_ordered_v2_step(train_df, score_df, spec, alpha):
    train_labels = train_df[spec.label_col].astype(int)
    train_maps = tm._normalized_candidate_map(train_df["candidate_map"])
    score_maps = tm._normalized_candidate_map(score_df["candidate_map"])
    train_steps = train_df["veto_step_index"].astype(int)
    score_steps = score_df["veto_step_index"].astype(int)
    train_actions = train_df["next_action"].astype("string").fillna("").str.strip().str.lower()
    score_actions = score_df["next_action"].astype("string").fillna("").str.strip().str.lower()
    train_roles = train_df["next_actor_role"].astype("string").fillna("").str.strip().str.lower()
    score_roles = score_df["next_actor_role"].astype("string").fillna("").str.strip().str.lower()
    pc = (
        pd.DataFrame(
            {
                "veto_step_index": train_steps,
                "next_action": train_actions,
                "next_actor_role": train_roles,
                "candidate_map": train_maps,
                "label": train_labels,
            }
        )
        .loc[lambda d: d["label"] == 1]
        .groupby(["veto_step_index", "next_action", "next_actor_role", "candidate_map"], dropna=False)
        .size()
        .astype(float)
    )
    baseline_raw = np.full(len(score_df), float(alpha), dtype=float)
    for idx, (step, action, role, cmap) in enumerate(
        zip(score_steps.tolist(), score_actions.tolist(), score_roles.tolist(), score_maps.tolist(), strict=False)
    ):
        baseline_raw[idx] += float(pc.get((step, action, role, cmap), 0.0))
    return tm.normalize_group_probabilities(
        score_df, baseline_raw, group_cols=spec.group_cols,
        availability_mask_col=tm.resolve_group_multiclass_availability_mask_col(spec, score_df),
    )


def test_h6_ordered_v2_step_frequency_baseline() -> None:
    df = _ordered_v2_frame()
    spec = tm.TargetSpec(
        name="ordered_v2", label_col="label", mode="group_multiclass",
        primary_metric="multiclass_logloss", group_cols=("match_key",), calibrate=False,
    )
    train_df = df.iloc[:60].reset_index(drop=True)
    score_df = df.iloc[60:].reset_index(drop=True)
    got = tm.build_ordered_v2_step_frequency_baseline_probabilities(
        train_df, score_df, target_spec=spec, laplace_alpha=0.5
    )
    ref = _ref_ordered_v2_step(train_df, score_df, spec, 0.5)
    np.testing.assert_array_equal(got, ref)


def _binary_pick_frame(seed: int = 12) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    maps = ["Nuke", "Mirage", "Inferno", "Ancient"]
    rows = []
    for m in range(50):
        for cmap in maps:
            rows.append(
                {
                    "match_key": f"b_{m:03d}",
                    "candidate_map": cmap,
                    "team_role": ["home", "away"][m % 2],
                    "label": int(rng.uniform() < 0.4),
                }
            )
    return pd.DataFrame(rows)


def _ref_team_pick_popularity(train_df, score_df, spec, condition_on_team_role):
    rate, global_rate = tm._map_positive_frequency(
        train_df, label_col=spec.label_col, condition_on_team_role=condition_on_team_role
    )
    score_maps = tm._normalized_candidate_map(score_df["candidate_map"])
    baseline_raw = np.full(len(score_df), float(global_rate), dtype=float)
    if condition_on_team_role:
        score_roles = tm._team_role_series(score_df)
        for idx, (role, cmap) in enumerate(zip(score_roles.tolist(), score_maps.tolist(), strict=False)):
            value = rate.get((role, cmap))
            if value is not None and not pd.isna(value):
                baseline_raw[idx] = float(value)
    else:
        for idx, cmap in enumerate(score_maps.tolist()):
            value = rate.get(cmap)
            if value is not None and not pd.isna(value):
                baseline_raw[idx] = float(value)
    return np.clip(baseline_raw, 1e-12, 1 - 1e-12)


def test_h6_team_pick_popularity_baseline_global_and_team_role() -> None:
    df = _binary_pick_frame()
    spec = tm.TargetSpec(
        name="team_pick_unordered_v2", label_col="label", mode="binary",
        primary_metric="binary_logloss", group_cols=("match_key",), calibrate=True,
    )
    train_df = df.iloc[:120].reset_index(drop=True)
    score_df = df.iloc[120:].reset_index(drop=True)
    for cond in (False, True):
        got = tm.build_team_pick_popularity_baseline_probabilities(
            train_df, score_df, target_spec=spec, condition_on_team_role=cond
        )
        ref = _ref_team_pick_popularity(train_df, score_df, spec, cond)
        np.testing.assert_array_equal(got, ref)


def test_h6_leftover_popularity_baseline() -> None:
    df = _binary_pick_frame(seed=21)
    spec = tm.TargetSpec(
        name="leftover_v2", label_col="label", mode="binary",
        primary_metric="binary_logloss", group_cols=("match_key",), calibrate=True,
    )
    train_df = df.iloc[:120].reset_index(drop=True)
    score_df = df.iloc[120:].reset_index(drop=True)
    got = tm.build_leftover_popularity_baseline_probabilities(train_df, score_df, target_spec=spec)
    ref = _ref_team_pick_popularity(train_df, score_df, spec, condition_on_team_role=False)
    np.testing.assert_array_equal(got, ref)


# ---------------------------------------------------------------------------
# H8 — subset-first prediction frame vs old full-copy-then-subset reference
# ---------------------------------------------------------------------------
def _ref_build_fold_prediction_frame(test_df, target_spec, target_name, test_prob, fold_index):
    pred_df = test_df.copy()
    pred_df["y_true"] = pred_df[target_spec.label_col].astype(int)
    pred_df["y_prob"] = test_prob
    pred_df["fold_index"] = int(fold_index)
    for col in ("best_of", "match_format", "candidate_map", "x_rank_asof", "y_rank_asof", "team_role", "starting_team_side"):
        if col not in pred_df.columns:
            pred_df[col] = np.nan
    slice_dimension_map = tm.resolve_target_slice_dimensions(target_name, pred_df)
    return pred_df[
        [
            tm.GROUP_COL, tm.TIME_COL, "best_of", "match_format", "candidate_map",
            "x_rank_asof", "y_rank_asof", "team_role", "starting_team_side",
            "y_true", "y_prob", "fold_index",
            *[c for c in slice_dimension_map.values() if c not in {"team_role", "starting_team_side"}],
        ]
    ].copy()


def _pred_source_frame(with_optional: bool) -> pd.DataFrame:
    rng = np.random.default_rng(2)
    rows = []
    for m in range(8):
        for cmap in ["Nuke", "Mirage"]:
            row = {
                tm.GROUP_COL: f"p_{m:02d}",
                tm.TIME_COL: pd.Timestamp("2025-05-01") + pd.Timedelta(days=m),
                "candidate_map": cmap,
                "label": int(rng.uniform() < 0.5),
                # padding columns to emulate the ~100-col frame being subset away
                "junk_a": rng.normal(),
                "junk_b": "x",
            }
            if with_optional:
                row.update(
                    {
                        "best_of": 3,
                        "match_format": "LAN",
                        "x_rank_asof": (m % 40) + 1,
                        "y_rank_asof": (m % 30) + 1,
                        "team_role": ["home", "away"][m % 2],
                        "starting_team_side": ["ct", "t"][m % 2],
                    }
                )
            rows.append(row)
    return pd.DataFrame(rows)


def test_h8_build_fold_prediction_frame_generic_target() -> None:
    df = _pred_source_frame(with_optional=False)  # optional cols absent -> NaN-filled
    spec = tm.TargetSpec(
        name="occurrence", label_col="label", mode="binary",
        primary_metric="binary_logloss", group_cols=("match_key",), calibrate=True,
    )
    prob = np.linspace(0.1, 0.9, len(df))
    got = tm.build_fold_prediction_frame(df, target_spec=spec, target_name="occurrence", test_prob=prob, fold_index=2)
    ref = _ref_build_fold_prediction_frame(df, spec, "occurrence", prob, 2)
    pd.testing.assert_frame_equal(got.reset_index(drop=True), ref.reset_index(drop=True))


def test_h8_build_fold_prediction_frame_ordered_and_leftover_slice_dims() -> None:
    df = _pred_source_frame(with_optional=True)
    prob = np.linspace(0.2, 0.8, len(df))
    for target_name in ("team_pick_ordered_v2", "leftover_v2"):
        spec = tm.TargetSpec(
            name=target_name, label_col="label", mode="binary",
            primary_metric="binary_logloss", group_cols=("match_key",), calibrate=True,
        )
        got = tm.build_fold_prediction_frame(df, target_spec=spec, target_name=target_name, test_prob=prob, fold_index=1)
        ref = _ref_build_fold_prediction_frame(df, spec, target_name, prob, 1)
        pd.testing.assert_frame_equal(got.reset_index(drop=True), ref.reset_index(drop=True))


# ---------------------------------------------------------------------------
# H10 — candidate-map normalization is a direct (uncached) call, and the
# attrs-memoizing helper/footgun has been removed.
# ---------------------------------------------------------------------------
def test_h10_normalized_candidate_map_direct_and_footgun_removed() -> None:
    df = pd.DataFrame({"candidate_map": ["  Nuke ", "MIRAGE", None, "inferno", ""]})
    normalized = tm._normalized_candidate_map(df["candidate_map"])
    # bit-identical normalization (strip + lower + NaN->"") preserved.
    assert normalized.tolist() == ["nuke", "mirage", "", "inferno", ""]
    # The reverted H10 attrs-cache helper and its cache-key constant are gone,
    # and computing the normalization must never write anything into df.attrs
    # (the pandas footgun that propagated across .copy()/concat and crashed
    # __finalize__ on the multi-fold backtest concat).
    assert not hasattr(tm, "_normalized_candidate_map_cached")
    assert not hasattr(tm, "_CANDIDATE_MAP_NORM_CACHE_KEY")
    assert df.attrs == {}


# ---------------------------------------------------------------------------
# H10 regression — the multi-fold backtest concat must not crash.
#
# This is the gap that let the H10 attrs-cache bug ship: the bit-identity
# tests never exercised a multi-fold ``pd.concat`` of prediction frames. Under
# the old code, each baseline call memoized a per-fold-indexed Series into
# ``test_df.attrs``; ``build_fold_prediction_frame``'s ``.loc[...].copy()``
# propagated it onto the prediction frame; and ``pd.concat``'s ``__finalize__``
# compared the frames' ``.attrs`` dicts for equality -- comparing two Series
# with mismatched fold index labels raised
# ``ValueError: Can only compare identically-labeled Series objects``.
# ---------------------------------------------------------------------------
def _multifold_leftover_frame() -> pd.DataFrame:
    rows = []
    maps = ["Nuke", "Mirage", "Inferno", "Ancient"]
    for m in range(12):
        for cmap in maps:
            rows.append(
                {
                    tm.GROUP_COL: f"mm_{m:03d}",
                    tm.TIME_COL: pd.Timestamp("2025-05-01") + pd.Timedelta(days=m),
                    "candidate_map": cmap,
                    "team_role": ["home", "away"][m % 2],
                    "label": int((m + len(cmap)) % 2 == 0),
                }
            )
    return pd.DataFrame(rows)


def test_h10_multifold_backtest_concat_does_not_crash() -> None:
    """Reproduce the exact ``run_backtest_phase`` per-model path on a tiny
    synthetic multi-fold frame: baseline over each fold's test frame ->
    ``build_fold_prediction_frame`` -> ``pd.concat(..., ignore_index=True)``.

    Uses the PRODUCTION functions and the identical concat call the backtest
    uses (train_map1_model.py run_backtest_phase). Fold test frames retain their
    ORIGINAL (non-reset) index labels -- exactly like ``split_frame_by_fold``'s
    ``df.loc[mask].copy()`` -- so under the old H10 code the cached Series
    carried mismatched labels across folds and the concat raised
    ``ValueError: Can only compare identically-labeled Series objects``.
    """
    spec = tm.TargetSpec(
        name="leftover_v2", label_col="label", mode="binary",
        primary_metric="binary_logloss", group_cols=(tm.GROUP_COL,), calibrate=True,
    )
    full = _multifold_leftover_frame()
    keys = list(dict.fromkeys(full[tm.GROUP_COL].tolist()))
    fold_defs = [
        (keys[:4], keys[4:8]),   # fold 0
        (keys[:8], keys[8:12]),  # fold 1
    ]

    fold_prediction_rows: list[pd.DataFrame] = []
    per_fold_probs: list[np.ndarray] = []
    fold_index_label_sets = []
    for fi, (train_keys, test_keys) in enumerate(fold_defs):
        train_df = full.loc[full[tm.GROUP_COL].isin(train_keys)].copy()
        test_df = full.loc[full[tm.GROUP_COL].isin(test_keys)].copy()
        fold_index_label_sets.append(set(test_df.index))
        test_prob = tm.build_leftover_popularity_baseline_probabilities(
            train_df, test_df, target_spec=spec
        )
        pred = tm.build_fold_prediction_frame(
            test_df, target_spec=spec, target_name="leftover_v2",
            test_prob=test_prob, fold_index=fi,
        )
        fold_prediction_rows.append(pred)
        per_fold_probs.append(np.asarray(test_prob))

    # Precondition: folds carry DIFFERENT index labels -- the exact trigger for
    # the ``Can only compare identically-labeled Series objects`` crash.
    assert fold_index_label_sets[0].isdisjoint(fold_index_label_sets[1])

    # The exact call site from run_backtest_phase. Must NOT raise post-fix.
    combined = pd.concat(fold_prediction_rows, ignore_index=True)

    # No stale attrs cache reached the fold frames or the combined frame.
    assert "_candidate_map_norm" not in combined.attrs
    for pred in fold_prediction_rows:
        assert "_candidate_map_norm" not in pred.attrs

    # Values are correct: y_prob preserves fold order bit-identically, and
    # fold_index is stamped per fold.
    assert len(combined) == sum(len(p) for p in fold_prediction_rows)
    np.testing.assert_array_equal(
        combined["y_prob"].to_numpy(), np.concatenate(per_fold_probs)
    )
    assert list(combined["fold_index"]) == (
        [0] * len(per_fold_probs[0]) + [1] * len(per_fold_probs[1])
    )


# ---------------------------------------------------------------------------
# O1 — vectorized team-tier bucketing vs derive_team_tier_bucket
# ---------------------------------------------------------------------------
def test_o1_team_tier_bucketing_matches_scalar() -> None:
    xr = [5, 15, 40, 60, None, np.nan, -3, 0, "12", "bad", 10, 50.0, 21, 36]
    yr = [np.nan, 25, 30, None, None, 8, 100, 5, 3, 7, 200, 51, 999, 40]
    work = pd.DataFrame(
        {
            "y_true": [0] * len(xr),
            "y_prob": [0.5] * len(xr),
            "best_of": [3] * len(xr),
            "match_format": ["LAN"] * len(xr),
            "candidate_map": ["Nuke"] * len(xr),
            "x_rank_asof": xr,
            "y_rank_asof": yr,
        }
    )
    best = np.fmin(ev._rank_column_to_float(work["x_rank_asof"]), ev._rank_column_to_float(work["y_rank_asof"]))
    vectorized = np.select(
        [best <= 10.0, best <= 20.0, best <= 35.0, best <= 50.0, best > 50.0],
        ["tier_s_top10", "tier_a_11_20", "tier_b_21_35", "tier_c_36_50", "tier_d_51_plus"],
        default="tier_unknown_unranked",
    )
    scalar = [ev.derive_team_tier_bucket(a, b) for a, b in zip(xr, yr)]
    assert list(vectorized) == scalar


def test_o1_compute_slice_metrics_team_tier_keys_end_to_end() -> None:
    n = 60
    rng = np.random.default_rng(9)
    work = pd.DataFrame(
        {
            "y_true": rng.integers(0, 2, size=n),
            "y_prob": rng.uniform(size=n),
            "best_of": 3,
            "match_format": "LAN",
            "candidate_map": "Nuke",
            "x_rank_asof": rng.integers(1, 60, size=n),
            "y_rank_asof": rng.integers(1, 60, size=n),
        }
    )
    out = ev.compute_slice_metrics(work, min_samples_per_slice=1)
    expected_buckets = {
        ev.derive_team_tier_bucket(x, y) for x, y in zip(work["x_rank_asof"], work["y_rank_asof"])
    }
    assert set(out["team_tier"]["metrics"].keys()) == expected_buckets


# ---------------------------------------------------------------------------
# O2 — vectorized month bucket vs _normalize_month_bucket
# ---------------------------------------------------------------------------
def test_o2_month_bucketing_matches_scalar() -> None:
    rows = []
    for i in range(40):
        rows.append(
            {
                "match_datetime": pd.Timestamp("2025-01-15 06:00:00", tz="UTC") + pd.Timedelta(days=i * 9),
                "candidate_map": "Nuke",
                "y_true": i % 2,
                "y_prob": 0.5,
            }
        )
    df = pd.DataFrame(rows)
    out = ev.compute_temporal_stability_diagnostics(df, min_samples_per_month=1)
    converted = pd.to_datetime(df["match_datetime"], errors="coerce", utc=True)
    expected_months = sorted({ev._normalize_month_bucket(v) for v in converted})
    assert sorted(out["months"].keys()) == expected_months


# ---------------------------------------------------------------------------
# O5 — vectorized run-boundary scan vs the original Python loop
# ---------------------------------------------------------------------------
def _ref_run_starts(group_arr):
    n = len(group_arr)
    rs = [0]
    for i in range(1, n):
        if group_arr[i] != group_arr[i - 1]:
            rs.append(i)
    rs.append(n)
    return rs


def test_o5_run_boundary_scan_matches_loop() -> None:
    cases = [
        ["a", "a", "b", "c", "c", "c"],
        [1, 1, 1, 2, 3, 3, 3],
        ["x", "y", "x", "x"],
        [5, 5],
        ["only"] * 4,
        [f"m_{i // 3:02d}" for i in range(30)],
    ]
    for case in cases:
        arr = np.asarray(case, dtype=object)
        change_points = (np.flatnonzero(arr[1:] != arr[:-1]) + 1).tolist()
        vectorized = [0, *change_points, len(arr)]
        assert vectorized == _ref_run_starts(arr)


def test_o5_calibration_splits_still_valid() -> None:
    groups = np.asarray([f"m_{i // 3:03d}" for i in range(90)], dtype=object)
    splits = tm.build_match_aware_calibration_splits(groups, n_splits=3)
    assert len(splits) == 3
    for train_idx, calib_idx in splits:
        assert train_idx.size > 0 and calib_idx.size > 0
        # expanding window: train precedes calib, no overlap
        assert train_idx.max() < calib_idx.min()


def _reference_calibration_splits_via_loop(
    group_arr: np.ndarray, n_splits: int
) -> list:
    """Reimplements build_match_aware_calibration_splits' match-block
    partitioning using the ORIGINAL, pre-O5 Python-loop boundary scan
    (``_ref_run_starts``) in place of the vectorized ``np.flatnonzero`` scan.
    Everything downstream of the run-boundary detection (chunk bounds, row
    range extraction) is copied verbatim from train_map1_model.py so this is
    an apples-to-apples comparison isolated to the O5 optimization itself.
    """
    run_starts = _ref_run_starts(group_arr)
    match_blocks = [(run_starts[i], run_starts[i + 1]) for i in range(len(run_starts) - 1)]
    n_matches = len(match_blocks)
    n_chunks = n_splits + 1
    bounds = np.linspace(0, n_matches, n_chunks + 1).astype(int)
    for k in range(1, len(bounds)):
        if bounds[k] <= bounds[k - 1]:
            bounds[k] = bounds[k - 1] + 1
    if bounds[-1] != n_matches:
        bounds[-1] = n_matches

    def _rows_for_match_range(m_start: int, m_stop: int) -> np.ndarray:
        if m_stop <= m_start:
            return np.empty(0, dtype=np.int64)
        row_start = match_blocks[m_start][0]
        row_stop = match_blocks[m_stop - 1][1]
        return np.arange(row_start, row_stop, dtype=np.int64)

    splits = []
    for i in range(1, n_chunks):
        train_idx = _rows_for_match_range(0, bounds[i])
        calib_idx = _rows_for_match_range(bounds[i], bounds[i + 1])
        splits.append((train_idx, calib_idx))
    return splits


def test_o5_build_match_aware_calibration_splits_bit_identical_to_loop_reference() -> None:
    """Drives the PRODUCTION build_match_aware_calibration_splits (which uses
    the O5 vectorized boundary scan internally) and asserts its output
    is bit-identical, per split, to a reference implementation that uses the
    original Python-loop boundary scan -- not just "valid" per generic
    properties, but exactly equal index-for-index.
    """
    cases = [
        (np.asarray([f"m_{i // 3:03d}" for i in range(90)], dtype=object), 3),
        (np.asarray([f"m_{i // 2:03d}" for i in range(40)], dtype=object), 4),
        (np.asarray(["a", "a", "b", "c", "c", "c", "d", "e", "e"], dtype=object), 2),
    ]
    for group_arr, n_splits in cases:
        actual = tm.build_match_aware_calibration_splits(group_arr, n_splits=n_splits)
        expected = _reference_calibration_splits_via_loop(group_arr, n_splits=n_splits)
        assert len(actual) == len(expected) == n_splits
        for (a_train, a_calib), (e_train, e_calib) in zip(actual, expected):
            np.testing.assert_array_equal(a_train, e_train)
            np.testing.assert_array_equal(a_calib, e_calib)


# ---------------------------------------------------------------------------
# H4 — evaluate_group_multiclass: bit-identical vectorization of the former
# per-group Python loop. The parity net below reimplements the ORIGINAL
# pre-H4 loop verbatim and asserts, on tie-heavy synthetic frames, that
# the production function reproduces it EXACTLY (top1, top2, logloss, brier,
# skipped/valid counts). Ties are the crux: the production code preserves the
# exact ``np.argsort(-p)`` tie-break, so top-1/top-2 never flip on tied
# probabilities (uniform baselines / clip-floored probabilities).
# ---------------------------------------------------------------------------
def _ref_evaluate_group_multiclass(df, label_col, normalized_prob, group_cols):
    """Verbatim copy of the ORIGINAL evaluate_group_multiclass Python-loop body
    (pre-H4). Kept here as the bit-identity reference oracle."""
    resolved_group_cols = tm._validate_group_columns(df, group_cols)
    eval_df = df[[*resolved_group_cols, "candidate_map", label_col]].copy()
    eval_df["p"] = normalized_prob

    n_groups = 0
    n_top1 = 0
    n_top2 = 0
    logloss_sum = 0.0
    skipped = 0

    for _, g in eval_df.groupby(list(resolved_group_cols)):
        g2 = g.sort_values("candidate_map")
        y = g2[label_col].to_numpy()
        p = np.clip(g2["p"].to_numpy(), 1e-12, 1.0)

        if y.sum() != 1:
            skipped += 1
            continue

        true_idx = int(np.argmax(y))
        n_groups += 1

        logloss_sum += -float(np.log(p[true_idx]))

        rank_idx = np.argsort(-p)
        if int(rank_idx[0]) == true_idx:
            n_top1 += 1
        if true_idx in rank_idx[:2]:
            n_top2 += 1

    if n_groups == 0:
        raise ValueError("No valid match groups found for group-multiclass evaluation.")

    row_brier = float(np.mean((eval_df[label_col].to_numpy() - eval_df["p"].to_numpy()) ** 2))

    return {
        "valid_groups": float(n_groups),
        "valid_matches": float(n_groups),
        "skipped_matches": float(skipped),
        "multiclass_logloss": logloss_sum / n_groups,
        "top1_accuracy": n_top1 / n_groups,
        "top2_hit_rate": n_top2 / n_groups,
        "row_brier": row_brier,
    }


def _gmc_eval_frame_with_ties() -> tuple:
    """Hand-built multi-group frame whose probability vectors deliberately hit
    every tie regime that matters for the argsort tie-break, plus the skip gate.

    Returns (df, prob) where ``prob`` is the pre-normalized per-row probability
    array in df row order (evaluate_group_multiclass consumes it positionally).
    """
    rows: list[dict] = []
    prob: list[float] = []

    def add(group, cmap, label, p):
        rows.append({"match_key": group, "candidate_map": cmap, "is_pick": label})
        prob.append(p)

    # g0: unique max on the true candidate -> top1 & top2 True.
    add("g0", "Nuke", 1, 0.70)
    add("g0", "Mirage", 0, 0.20)
    add("g0", "Inferno", 0, 0.10)
    # g1: uniform probabilities (ALL tied) -> top1/top2 decided purely by the
    # argsort tie-break; must match the reference exactly.
    add("g1", "Ancient", 0, 0.25)
    add("g1", "Nuke", 1, 0.25)
    add("g1", "Mirage", 0, 0.25)
    add("g1", "Inferno", 0, 0.25)
    # g2: true candidate TIED for the max with one other -> top1 depends entirely
    # on the argsort tie order.
    add("g2", "Mirage", 0, 0.10)
    add("g2", "Nuke", 1, 0.45)
    add("g2", "Inferno", 0, 0.45)
    # g3: true candidate tied for 2nd/3rd; not the max.
    add("g3", "Nuke", 0, 0.50)
    add("g3", "Mirage", 1, 0.25)
    add("g3", "Inferno", 0, 0.25)
    # g4: clip-floor ties -- two zeros collapse to 1e-12 after the clip.
    add("g4", "Ancient", 0, 0.0)
    add("g4", "Nuke", 1, 0.0)
    add("g4", "Mirage", 0, 1.0)
    # g5: SKIPPED -- zero positives (label sum 0 != 1).
    add("g5", "Nuke", 0, 0.4)
    add("g5", "Mirage", 0, 0.6)
    # g6: SKIPPED -- two positives (label sum 2 != 1).
    add("g6", "Nuke", 1, 0.5)
    add("g6", "Mirage", 1, 0.5)
    # g7: single-candidate group.
    add("g7", "Vertigo", 1, 0.9)
    return pd.DataFrame(rows), np.asarray(prob, dtype=float)


def test_h4_evaluate_group_multiclass_bit_identical_on_ties() -> None:
    df, prob = _gmc_eval_frame_with_ties()
    got = tm.evaluate_group_multiclass(df, "is_pick", prob, group_cols=("match_key",))
    ref = _ref_evaluate_group_multiclass(df, "is_pick", prob, group_cols=("match_key",))
    assert got.keys() == ref.keys()
    for key in ref:
        # Exact equality (including the float metrics) -- bit-identity is required.
        assert got[key] == ref[key], (key, got[key], ref[key])
    # Sanity: the frame really did exercise skips and multiple groups.
    assert ref["skipped_matches"] == 2.0
    assert ref["valid_groups"] == 6.0


def test_h4_evaluate_group_multiclass_multikey_and_shuffled_input() -> None:
    """Multi group-key columns AND a randomly permuted input row order: the
    production function must still reproduce the reference exactly (it sorts
    internally, so input order is irrelevant to the result)."""
    df, prob = _gmc_eval_frame_with_ties()
    df = df.copy()
    df["team_role"] = np.where(np.arange(len(df)) % 2 == 0, "home", "away")
    rng = np.random.default_rng(99)
    perm = rng.permutation(len(df))
    df_shuf = df.iloc[perm].reset_index(drop=True)
    prob_shuf = prob[perm]
    got = tm.evaluate_group_multiclass(df_shuf, "is_pick", prob_shuf, group_cols=("match_key", "team_role"))
    ref = _ref_evaluate_group_multiclass(df_shuf, "is_pick", prob_shuf, group_cols=("match_key", "team_role"))
    for key in ref:
        assert got[key] == ref[key], (key, got[key], ref[key])


def test_h4_evaluate_group_multiclass_fuzz_tie_heavy() -> None:
    """Randomized fuzz over many tie-heavy frames: probabilities are drawn from
    a tiny discrete set so exact ties (and thus argsort tie-break sensitivity)
    are frequent. Every draw must be bit-identical to the reference loop."""
    tie_vals = np.asarray([0.0, 0.2, 0.2, 0.5, 0.5, 0.5, 1.0], dtype=float)
    rng = np.random.default_rng(2026)
    for trial in range(400):
        n_groups = int(rng.integers(3, 9))
        rows: list[dict] = []
        probs: list[float] = []
        for gi in range(n_groups):
            k = int(rng.integers(1, 6))  # 1..5 candidate maps
            # positive count: mostly exactly 1 (valid), occasionally 0 or 2 (skipped)
            pos_choice = int(rng.integers(0, 6))
            labels = [0] * k
            if pos_choice <= 3 and k >= 1:
                labels[int(rng.integers(0, k))] = 1
            elif pos_choice == 4 and k >= 2:
                idxs = rng.choice(k, size=2, replace=False)
                for j in idxs:
                    labels[int(j)] = 1
            # else: all zeros (skipped)
            maps = [f"map_{j}" for j in range(k)]
            for j in range(k):
                rows.append({"match_key": f"gg_{gi:02d}", "candidate_map": maps[j], "is_pick": labels[j]})
                probs.append(float(rng.choice(tie_vals)))
        df = pd.DataFrame(rows)
        prob = np.asarray(probs, dtype=float)
        try:
            ref = _ref_evaluate_group_multiclass(df, "is_pick", prob, group_cols=("match_key",))
        except ValueError:
            # No valid group in this draw -> production must raise identically.
            import pytest as _pytest

            with _pytest.raises(ValueError):
                tm.evaluate_group_multiclass(df, "is_pick", prob, group_cols=("match_key",))
            continue
        got = tm.evaluate_group_multiclass(df, "is_pick", prob, group_cols=("match_key",))
        for key in ref:
            assert got[key] == ref[key], (trial, key, got[key], ref[key])


def test_h4_evaluate_group_multiclass_nan_secondary_key_matches_dropna_oracle() -> None:
    """Fix regression: a NaN in a NON-LEADING (secondary) group
    key used to survive into the sorted ``ordered`` frame while ``group_sizes``
    (built from a ``dropna=True`` groupby) silently excluded it -- shifting the
    contiguous block-walk and mis-assigning the NaN-group's rows into the
    FOLLOWING real group. Here ``match_key`` is the primary key (never NaN) and
    ``team_role`` is the secondary key, NaN for one sub-group. The reference
    oracle's plain ``eval_df.groupby([...])`` call is ``dropna=True`` by pandas
    default, so it drops the NaN-team_role rows entirely -- production must match
    that exactly: those rows contribute to no group (not scored, not skipped).
    """
    rows: list[dict] = []
    prob: list[float] = []

    def add(mk, tr, cmap, label, p):
        rows.append({"match_key": mk, "team_role": tr, "candidate_map": cmap, "is_pick": label})
        prob.append(p)

    # m1/away: valid group, sorts BEFORE the NaN sub-group ("away" < NaN).
    add("m1", "away", "Nuke", 1, 0.7)
    add("m1", "away", "Mirage", 0, 0.2)
    add("m1", "away", "Inferno", 0, 0.1)
    # m1/NaN secondary key: label sum is ALSO 1 (would look "valid" if wrongly
    # folded into the next group) -- must be fully excluded, not scored at all.
    add("m1", np.nan, "Ancient", 1, 0.6)
    add("m1", np.nan, "Overpass", 0, 0.4)
    # m1/home: valid group, sorts AFTER the NaN sub-group's key position.
    add("m1", "home", "Nuke", 0, 0.1)
    add("m1", "home", "Mirage", 1, 0.6)
    add("m1", "home", "Inferno", 0, 0.3)
    # m2/away: valid group -- this is the one the pre-fix bug mis-fed with the
    # m1/NaN rows' probabilities via the shifted block-walk.
    add("m2", "away", "Nuke", 1, 0.9)
    add("m2", "away", "Mirage", 0, 0.1)

    df = pd.DataFrame(rows)
    prob = np.asarray(prob, dtype=float)

    got = tm.evaluate_group_multiclass(df, "is_pick", prob, group_cols=("match_key", "team_role"))
    ref = _ref_evaluate_group_multiclass(df, "is_pick", prob, group_cols=("match_key", "team_role"))
    assert got.keys() == ref.keys()
    for key in ref:
        assert got[key] == ref[key], (key, got[key], ref[key])
    # Sanity: the NaN sub-group is fully excluded (3 real groups, none skipped --
    # not 4 groups and not a spurious skip).
    assert ref["valid_groups"] == 3.0
    assert ref["skipped_matches"] == 0.0


def test_h4_evaluate_group_multiclass_fuzz_nan_secondary_key() -> None:
    """Randomized fuzz variant of the tie-heavy fuzz test above, but with a
    two-column group key (``match_key``, ``team_role``) where a fraction of rows
    have their SECONDARY key (``team_role``) set to NaN. Every draw must match
    the ``dropna=True`` reference oracle exactly -- this is the regime the H4
    MINOR fix (dropping NaN-group rows before the sort/block-walk) targets.
    """
    tie_vals = np.asarray([0.0, 0.2, 0.2, 0.5, 0.5, 0.5, 1.0], dtype=float)
    rng = np.random.default_rng(4202)
    for trial in range(500):
        n_groups = int(rng.integers(3, 9))
        rows: list[dict] = []
        probs: list[float] = []
        for gi in range(n_groups):
            k = int(rng.integers(1, 6))  # 1..5 candidate maps
            pos_choice = int(rng.integers(0, 6))
            labels = [0] * k
            if pos_choice <= 3 and k >= 1:
                labels[int(rng.integers(0, k))] = 1
            elif pos_choice == 4 and k >= 2:
                idxs = rng.choice(k, size=2, replace=False)
                for j in idxs:
                    labels[int(j)] = 1
            # else: all zeros (skipped)
            maps = [f"map_{j}" for j in range(k)]
            # ~25% of the time, this whole (match_key, candidate_map) sub-group's
            # team_role is NaN -- exercising a NaN SECONDARY key, not primary.
            team_role = np.nan if rng.random() < 0.25 else ("home" if gi % 2 == 0 else "away")
            for j in range(k):
                rows.append(
                    {
                        "match_key": f"gg_{gi:02d}",
                        "team_role": team_role,
                        "candidate_map": maps[j],
                        "is_pick": labels[j],
                    }
                )
                probs.append(float(rng.choice(tie_vals)))
        df = pd.DataFrame(rows)
        prob = np.asarray(probs, dtype=float)
        group_cols = ("match_key", "team_role")
        try:
            ref = _ref_evaluate_group_multiclass(df, "is_pick", prob, group_cols=group_cols)
        except ValueError:
            import pytest as _pytest

            with _pytest.raises(ValueError):
                tm.evaluate_group_multiclass(df, "is_pick", prob, group_cols=group_cols)
            continue
        got = tm.evaluate_group_multiclass(df, "is_pick", prob, group_cols=group_cols)
        for key in ref:
            assert got[key] == ref[key], (trial, key, got[key], ref[key])


# ---------------------------------------------------------------------------
# H2 — gate the per-fold TRAIN-side predict + metrics behind a config flag.
# With the gate ON the fold metrics carry the train diagnostics (bit-identical
# to today); with it OFF the train node is absent (None) while the TEST-side
# metrics and the reused normalized test-prob array are byte-identical -- so
# model selection (which reads the TEST node only) and the shipped model are
# unaffected. Default is OFF (nothing consumes the per-fold backtest train node).
# ---------------------------------------------------------------------------
def test_h2_backtest_train_metrics_flag_defaults_off() -> None:
    assert tm.COMPUTE_BACKTEST_TRAIN_METRICS is False


def test_h2_train_side_metrics_gate_binary_test_side_identical() -> None:
    split, feat, spec = _binary_split()
    _, m_on, _, _, _, prob_on = tm.train_and_evaluate(
        model_name="logit", split=split, target_spec=spec, random_state=7,
        feature_columns=feat, compute_train_side_metrics=True,
    )
    _, m_off, _, _, _, prob_off = tm.train_and_evaluate(
        model_name="logit", split=split, target_spec=spec, random_state=7,
        feature_columns=feat, compute_train_side_metrics=False,
    )
    # ON: train diagnostics present; OFF: absent.
    assert isinstance(m_on["train"], dict) and "binary_logloss" in m_on["train"]
    assert m_off["train"] is None
    # TEST node + reused normalized test-prob array are byte-identical either way,
    # so choose_best (which reads only the TEST node) selects identically.
    assert m_on["test"] == m_off["test"]
    np.testing.assert_array_equal(prob_on, prob_off)


def test_h2_train_side_metrics_gate_group_multiclass_test_side_identical() -> None:
    split, feat, spec = _group_multiclass_split()
    _, m_on, _, _, _, prob_on = tm.train_and_evaluate(
        model_name="logit", split=split, target_spec=spec, random_state=7,
        feature_columns=feat, compute_train_side_metrics=True,
    )
    _, m_off, _, _, _, prob_off = tm.train_and_evaluate(
        model_name="logit", split=split, target_spec=spec, random_state=7,
        feature_columns=feat, compute_train_side_metrics=False,
    )
    assert isinstance(m_on["train"], dict) and "multiclass_logloss" in m_on["train"]
    assert m_off["train"] is None
    assert m_on["test"] == m_off["test"]
    np.testing.assert_array_equal(prob_on, prob_off)


def test_h2_default_call_still_computes_train_metrics() -> None:
    # Direct callers (experiment scripts, other tests) must keep the train node:
    # the parameter defaults to True even though the backtest loop threads OFF.
    split, feat, spec = _binary_split()
    _, metrics, _, _, _, _ = tm.train_and_evaluate(
        model_name="logit", split=split, target_spec=spec, random_state=7,
        feature_columns=feat,
    )
    assert isinstance(metrics["train"], dict)
    assert "binary_logloss" in metrics["train"]
